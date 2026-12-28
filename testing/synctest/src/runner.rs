//! Runs the tests of a `.synctest` file. Each run of a test gets its own sync server and its
//! own client directories. A test with an `interleave` block runs once per schedule.

use crate::driver::{Client, IoKind, Output, Poll, SyncStep, Task};
use crate::parser::{
    Command, DEFAULT_CONNECTION, Expect, InitOptions, Item, Runner, Step, Target, Test,
    command_name, skip_reason,
};
use crate::server::SyncServer;
use std::any::Any;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use turso_core::{Buffer, Completion, IO, OpenFlags};
use turso_sdk_kit::rsapi::TursoConnection;

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub tursodb: PathBuf,
    /// Longest time one step can take before the test fails.
    pub step_timeout: Duration,
    /// Keep the test directory (server log and databases) of a failed test.
    pub keep_failed: bool,
    /// Largest number of schedules to run for a test with an `interleave` block.
    pub max_schedules: usize,
    /// Seed of the PCT scheduler.
    pub seed: u64,
    /// Depth of the PCT scheduler: the number of forced task switches is one less.
    pub pct_depth: usize,
    /// Run only this schedule, as shuttle printed it for a failed run.
    pub replay: Option<String>,
    pub io: IoKind,
    /// The program that runs the client steps.
    pub runner: Runner,
    /// The command of the driver process, for a runner other than `rust`.
    pub driver: Vec<String>,
}

#[derive(Debug)]
pub enum Outcome {
    /// The note tells how many schedules ran, for a test with an `interleave` block.
    Passed(Option<String>),
    /// The test has `@issue` and the issue reproduces. The note tells where.
    KnownIssue(String),
    Skipped(String),
    Failed(String),
}

/// Why a run of a test stopped before its end.
pub(crate) struct Failure {
    pub(crate) kind: FailureKind,
    pub(crate) message: String,
    /// The `current` blocks of the item that failed.
    current: Option<Expect>,
}

pub(crate) enum FailureKind {
    /// An error in the test, such as a `wait` for a task that does not run.
    Test,
    /// The result of a step does not match its `expect`, or a step without `expect` failed.
    Mismatch(Output),
    /// The sync server, the client code or a driver crashed.
    Crash,
    /// A step did not finish in the step timeout.
    Hang,
}

impl Failure {
    pub(crate) fn new(kind: FailureKind, message: String) -> Self {
        Self {
            kind,
            message,
            current: None,
        }
    }

    /// Takes the `current` blocks of the item that failed.
    pub(crate) fn set_current(&mut self, item: &Item) {
        self.current = match item {
            Item::Step(step) => step.current.clone(),
            Item::Wait { current, .. } => current.clone(),
            Item::Advance { .. } | Item::Cancel { .. } | Item::Interleave { .. } => None,
        };
    }
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Failure::new(FailureKind::Test, message)
    }
}

/// The end of one run of a test.
enum RunEnd {
    Passed,
    /// The issue of an `@issue` test reproduces.
    KnownIssue(String),
    Failed(String),
}

/// Runs the test. A test with `@skip` runs too: it must fail. When it passes, the outcome is a
/// failure, so that nobody forgets to remove the `@skip` after a fix. The same applies to a
/// test with `@issue`: it must reproduce the issue.
pub fn run_test(test: &Test, options: &RunOptions) -> Outcome {
    let outcome = run_test_body(test, options);
    if let (Some(issue), Outcome::Passed(_)) = (test.issue, &outcome) {
        return Outcome::Failed(format!(
            "issue #{issue} fixed: remove `@issue` and move the test to testing/synctest/tests/"
        ));
    }
    let Some(reason) = skip_reason(&test.skips, options.runner) else {
        return outcome;
    };
    match outcome {
        Outcome::Failed(_) | Outcome::Skipped(_) => Outcome::Skipped(reason.to_string()),
        Outcome::Passed(_) | Outcome::KnownIssue(_) => {
            Outcome::Failed(format!("the test passes now: remove `@skip \"{reason}\"`"))
        }
    }
}

fn run_test_body(test: &Test, options: &RunOptions) -> Outcome {
    let interleaves = test
        .items
        .iter()
        .any(|item| matches!(item, Item::Interleave { .. }));
    if options.runner != Runner::Rust {
        if let Some(step) = rust_only_step(test) {
            return Outcome::Skipped(format!("{step} needs the rust runner"));
        }
        // The driver picks the order of the tasks: a second run is not a new schedule.
        return match run_in_new_dir(test, options) {
            RunEnd::Passed => {
                Outcome::Passed(interleaves.then(|| "1 run, order of the driver".to_string()))
            }
            RunEnd::KnownIssue(note) => Outcome::KnownIssue(note),
            RunEnd::Failed(message) => Outcome::Failed(message),
        };
    }
    if !interleaves {
        return match run_in_new_dir(test, options) {
            RunEnd::Passed => Outcome::Passed(None),
            RunEnd::KnownIssue(note) => Outcome::KnownIssue(note),
            RunEnd::Failed(message) => Outcome::Failed(message),
        };
    }
    // Shuttle runs the test many times and picks the order of the tasks of the
    // `interleave` block in each run. A failed run panics; shuttle adds the schedule to the
    // panic message. A run that reproduces the issue of an `@issue` test panics too, to stop
    // the other runs: `known` then holds its note.
    let (shared_test, shared_options) = (Arc::new(test.clone()), Arc::new(options.clone()));
    let known = Arc::new(Mutex::new(None));
    let body = {
        let known = known.clone();
        move || match run_in_new_dir(&shared_test, &shared_options) {
            RunEnd::Passed => {}
            RunEnd::KnownIssue(note) => {
                *known.lock().unwrap() = Some(note);
                panic!("the issue reproduces");
            }
            RunEnd::Failed(message) => panic!("{message}"),
        }
    };
    let mut config = shuttle::Config::new();
    // Shuttle threads run the database code, which needs more than the default stack. The
    // `generator` crate under shuttle counts the size in words: 4 Mi words is 32 MiB.
    config.stack_size = 4 << 20;
    // A failing schedule can be long: write it to a file, and print the path.
    config.failure_persistence = shuttle::FailurePersistence::File(Some(std::env::temp_dir()));
    let result = catch_unwind(AssertUnwindSafe(|| match &options.replay {
        Some(schedule) => {
            let scheduler = if Path::new(schedule).exists() {
                shuttle::scheduler::ReplayScheduler::new_from_file(schedule)
                    .expect("cannot read the schedule file")
            } else {
                shuttle::scheduler::ReplayScheduler::new_from_encoded(schedule)
            };
            shuttle::Runner::new(scheduler, config).run(body)
        }
        None => {
            let scheduler = shuttle::scheduler::PctScheduler::new_from_seed(
                options.seed,
                options.pct_depth,
                options.max_schedules,
            );
            shuttle::Runner::new(scheduler, config).run(body)
        }
    }));
    match result {
        Ok(runs) => Outcome::Passed(Some(format!("{runs} schedule(s)"))),
        Err(payload) => match known.lock().unwrap().take() {
            Some(note) => Outcome::KnownIssue(note),
            None => Outcome::Failed(panic_message(payload.as_ref())),
        },
    }
}

/// Returns the first item of the test that only the rust runner can run.
fn rust_only_step(test: &Test) -> Option<&'static str> {
    test.items.iter().find_map(|item| match item {
        Item::Advance { .. } => Some("`step`"),
        Item::Cancel { .. } => Some("`cancel`"),
        Item::Step(step) => match &step.command {
            Command::Backup(_) => Some("`backup`"),
            Command::Restore(_) => Some("`restore`"),
            Command::Init(options) if options.from.is_some() => Some("`init from`"),
            Command::Init(options)
                if options.pull_bytes_threshold.is_some() || options.partial.is_some() =>
            {
                Some("a sync option of `init`")
            }
            _ => None,
        },
        Item::Wait { .. } | Item::Interleave { .. } => None,
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "the test panicked".to_string())
}

fn run_in_new_dir(test: &Test, options: &RunOptions) -> RunEnd {
    let dir = match tempfile::Builder::new().prefix("synctest-").tempdir() {
        Ok(dir) => dir,
        Err(error) => return RunEnd::Failed(format!("failed to create a directory: {error}")),
    };
    let result = match options.runner {
        Runner::Rust => run_once(test, options, dir.path()),
        Runner::Js | Runner::Go => crate::external::run_once(test, options, dir.path()),
    };
    let end = match (result, test.issue) {
        (Ok(()), _) => RunEnd::Passed,
        (Err(failure), None) => RunEnd::Failed(failure.message),
        (Err(failure), Some(issue)) => judge_issue(issue, options.runner, failure),
    };
    match end {
        RunEnd::Failed(message) if options.keep_failed => {
            let path = dir.keep();
            RunEnd::Failed(format!(
                "{message}\n  databases and server.log kept in {}",
                path.display()
            ))
        }
        end => end,
    }
}

/// Decides if the failure of a run of an `@issue` test is the issue: a result that matches a
/// `current` block of the failed step (or any result when the step has no `current` block
/// for the runner), or a crash or a hang that no `current` block contradicts.
fn judge_issue(issue: u64, runner: Runner, failure: Failure) -> RunEnd {
    let first_line = failure.message.lines().next().unwrap_or_default();
    let reproduces = RunEnd::KnownIssue(format!("#{issue} reproduces: {first_line}"));
    let current = failure.current.as_ref().and_then(|c| c.for_runner(runner));
    let records = |wanted: &Expect| match &current {
        Some(Expect::AnyOf(all)) => all.contains(wanted),
        Some(other) => other == wanted,
        None => false,
    };
    match failure.kind {
        FailureKind::Test => RunEnd::Failed(failure.message),
        FailureKind::Mismatch(_) if current.is_none() => reproduces,
        FailureKind::Mismatch(output) => match check_resolved(&current, output) {
            Ok(()) => reproduces,
            Err(why) => RunEnd::Failed(format!(
                "{}\n  the result does not match the recorded `current` answer of issue #{issue} \
                 either:\n{why}",
                failure.message
            )),
        },
        FailureKind::Crash if records(&Expect::Hang) && !records(&Expect::Crash) => {
            RunEnd::Failed(format!(
                "{}\n  issue #{issue} records `current hang`, not a crash",
                failure.message
            ))
        }
        FailureKind::Hang if records(&Expect::Crash) && !records(&Expect::Hang) => {
            RunEnd::Failed(format!(
                "{}\n  issue #{issue} records `current crash`, not a hang",
                failure.message
            ))
        }
        FailureKind::Crash | FailureKind::Hang => reproduces,
    }
}

fn run_once(test: &Test, options: &RunOptions, dir: &Path) -> Result<(), Failure> {
    let mut server = SyncServer::start(&options.tursodb, &dir.join("server.db"))
        .map_err(|error| format!("{error:#}"))?;
    let mut env = Env {
        tasks: HashMap::new(),
        clients: HashMap::new(),
        port: server.port(),
        dir: dir.to_path_buf(),
        test_dir: test.dir.clone(),
        timeout: options.step_timeout,
        io: options.io,
        files: HashMap::new(),
        backups: HashMap::new(),
    };
    let mut result = Ok(());
    for item in &test.items {
        let ran = catch_unwind(AssertUnwindSafe(|| env.run_item(item))).unwrap_or_else(|payload| {
            Err(Failure::new(
                FailureKind::Crash,
                format!(
                    "line {}: the client code panicked: {}",
                    item_line(item),
                    panic_message(payload.as_ref())
                ),
            ))
        });
        if let Err(mut failure) = ran {
            failure.set_current(item);
            result = Err(failure);
            break;
        }
    }
    if result.is_ok()
        && let Some((name, task)) = env.tasks.iter().min_by_key(|(_, task)| task.line)
    {
        result = Err(format!("line {}: task `{name}` has no `wait {name}`", task.line).into());
    }
    let closed = catch_unwind(AssertUnwindSafe(move || drop(env)));
    if let (Ok(()), Err(payload)) = (&result, closed) {
        result = Err(Failure::new(
            FailureKind::Crash,
            format!(
                "closing the clients panicked: {}",
                panic_message(payload.as_ref())
            ),
        ));
    }
    if let Err(failure) = &mut result
        && let Some(status) = server.exit_status()
    {
        failure.kind = FailureKind::Crash;
        failure.message = format!("{}\n  the sync server exited: {status}", failure.message);
    }
    result
}

fn item_line(item: &Item) -> usize {
    match item {
        Item::Step(step) => step.line,
        Item::Advance { line, .. }
        | Item::Wait { line, .. }
        | Item::Cancel { line, .. }
        | Item::Interleave { line, .. } => *line,
    }
}

struct Env {
    tasks: HashMap<String, TaskState>,
    clients: HashMap<String, ClientState>,
    port: u16,
    dir: PathBuf,
    /// The directory of the test file.
    test_dir: PathBuf,
    timeout: Duration,
    io: IoKind,
    /// The database IO of each client. It holds the files of the client across `reopen`.
    files: HashMap<String, Arc<dyn IO>>,
    /// The backups that `backup` made, by name.
    backups: HashMap<String, Backup>,
}

/// The local files of a client, as `backup` copied them.
struct Backup {
    client: String,
    files: Vec<BackupFile>,
}

struct BackupFile {
    path: String,
    /// The file is in the memory IO of the client, not on the disk.
    in_memory: bool,
    data: Vec<u8>,
}

struct ClientState {
    client: Client,
    connections: HashMap<String, Arc<TursoConnection>>,
}

struct TaskState {
    task: Task,
    result: Option<Output>,
    /// Line of the step that started the task.
    line: usize,
    /// Number of polls so far.
    polls: usize,
    /// The client and connection of the task.
    client: String,
    connection: Option<String>,
}

/// Moves a value into a shuttle thread. Shuttle runs all its threads on the thread that
/// runs the test, one at a time, so the value never moves to another OS thread.
struct OneThread<T>(T);

// SAFETY: see the comment on `OneThread`.
unsafe impl<T> Send for OneThread<T> {}

impl TaskState {
    fn poll(&mut self) {
        if self.result.is_some() {
            return;
        }
        self.polls += 1;
        tracing::info!(
            "synctest: poll {} of the task from line {}",
            self.polls,
            self.line
        );
        if let Poll::Ready(output) = self.task.poll() {
            tracing::info!(
                "synctest: the task from line {} ended: {output:?}",
                self.line
            );
            self.result = Some(output);
        }
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        // Tasks hold statements and connections: release them before the connections.
        self.tasks.clear();
        for (_, state) in self.clients.drain() {
            close_connections(state);
        }
    }
}

fn close_connections(state: ClientState) {
    for (_, connection) in state.connections {
        let _ = connection.close();
    }
}

impl Env {
    fn run_item(&mut self, item: &Item) -> Result<(), Failure> {
        match item {
            Item::Step(step) => match &step.task {
                None => {
                    tracing::info!("synctest: line {}: {}", step.line, describe_step(step));
                    let output = self.run_step(step)?;
                    check(
                        Runner::Rust,
                        &step.expect,
                        output,
                        step.line,
                        &describe_step(step),
                    )
                }
                Some(name) => {
                    self.start_task(name, step)?;
                    self.tasks.get_mut(name).unwrap().poll();
                    Ok(())
                }
            },
            Item::Advance { line, task, count } => {
                let state = self.task(task, *line)?;
                for _ in 0..*count {
                    state.poll();
                }
                Ok(())
            }
            Item::Wait {
                line, task, expect, ..
            } => {
                let timeout = self.timeout;
                let state = self.task(task, *line)?;
                let deadline = Instant::now() + timeout;
                while state.result.is_none() {
                    if Instant::now() > deadline {
                        return Err(Failure::new(
                            FailureKind::Hang,
                            format!("line {line}: task `{task}` did not finish in {timeout:?}"),
                        ));
                    }
                    state.poll();
                }
                let output = self.tasks.remove(task).unwrap().result.unwrap();
                check(Runner::Rust, expect, output, *line, &format!("wait {task}"))
            }
            Item::Cancel { line, task } => {
                // Dropping the task abandons its operation, as an SDK does when the caller
                // drops a future.
                self.tasks
                    .remove(task)
                    .ok_or_else(|| format!("line {line}: no running task `{task}`"))?;
                Ok(())
            }
            Item::Interleave { line, steps } => {
                for step in steps {
                    self.start_task(step.task.as_ref().unwrap(), step)?;
                }
                let deadline = Instant::now() + self.timeout;
                let threads: Vec<_> = steps
                    .iter()
                    .map(|step| {
                        let name = step.task.clone().unwrap();
                        let state = OneThread(self.tasks.remove(&name).unwrap());
                        shuttle::thread::spawn(move || {
                            let mut state = state;
                            // Catch a panic here: a panic that leaves a shuttle thread stops
                            // all the runs, and the runner cannot tell it from a failed run.
                            let polled = catch_unwind(AssertUnwindSafe(|| {
                                while state.0.result.is_none() && Instant::now() <= deadline {
                                    state.0.poll();
                                    // `sleep` is a plain switch point. `yield_now` makes the
                                    // PCT scheduler lower the priority of the task, so it
                                    // switches to another task. Do that only at every 64th
                                    // poll: then a task that waits for a lock (busy wait) lets
                                    // the lock holder run, and the other polls keep the order
                                    // that PCT picks.
                                    if state.0.polls % 64 == 0 {
                                        shuttle::thread::yield_now();
                                    } else {
                                        shuttle::thread::sleep(Duration::ZERO);
                                    }
                                }
                            }));
                            let panic = polled.err().map(|payload| panic_message(payload.as_ref()));
                            OneThread((name, state.0, panic))
                        })
                    })
                    .collect();
                let mut panics = Vec::new();
                for thread in threads {
                    let (name, state, panic) = thread.join().expect("a task thread panicked").0;
                    if let Some(panic) = panic {
                        panics.push(format!("task `{name}` panicked: {panic}"));
                    }
                    self.tasks.insert(name, state);
                }
                if !panics.is_empty() {
                    return Err(Failure::new(
                        FailureKind::Crash,
                        format!("line {line}: {}", panics.join("; ")),
                    ));
                }
                if steps
                    .iter()
                    .any(|step| self.tasks[step.task.as_ref().unwrap()].result.is_none())
                {
                    return Err(Failure::new(
                        FailureKind::Hang,
                        format!(
                            "line {line}: the tasks did not finish in {:?}",
                            self.timeout
                        ),
                    ));
                }
                Ok(())
            }
        }
    }

    fn task(&mut self, name: &str, line: usize) -> Result<&mut TaskState, String> {
        self.tasks
            .get_mut(name)
            .ok_or_else(|| format!("line {line}: no running task `{name}`"))
    }

    fn start_task(&mut self, name: &str, step: &Step) -> Result<(), String> {
        if let Some(task) = self.tasks.get(name) {
            return Err(format!(
                "line {}: task `{name}` from line {} is still running: add `wait {name}` first",
                step.line, task.line
            ));
        }
        let (task, client, connection) = self
            .make_task(step)
            .map_err(|message| step_error(step.line, &describe_step(step), message))?;
        self.tasks.insert(
            name.to_string(),
            TaskState {
                task,
                result: None,
                line: step.line,
                polls: 0,
                client,
                connection,
            },
        );
        Ok(())
    }

    /// Runs a step that is not a task. An `Err` tells that the step did not finish in time.
    fn run_step(&mut self, step: &Step) -> Result<Output, Failure> {
        let Target::Client { client, connection } = &step.target else {
            let Command::Exec(sql) = &step.command else {
                unreachable!("the parser allows only `exec` on the server");
            };
            return Ok(crate::pipeline::execute(self.port, sql, self.timeout)
                .map_err(|e| format!("{e:#}")));
        };
        Ok(match &step.command {
            Command::Init(options) => self.init(client, options),
            Command::Reopen => self.reopen(client),
            Command::Close => self.close(client, connection),
            Command::Backup(name) => self.backup(client, name),
            Command::Restore(name) => self.restore(client, name),
            _ => {
                let mut task = match self.make_task(step) {
                    Ok((task, _, _)) => task,
                    Err(error) => return Ok(Err(error)),
                };
                let deadline = Instant::now() + self.timeout;
                loop {
                    if let Poll::Ready(output) = task.poll() {
                        break output;
                    }
                    if Instant::now() > deadline {
                        return Err(Failure::new(
                            FailureKind::Hang,
                            step_error(
                                step.line,
                                &describe_step(step),
                                format!("  step did not finish in {:?}", self.timeout),
                            ),
                        ));
                    }
                }
            }
        })
    }

    fn init(&mut self, client: &str, options: &InitOptions) -> Output {
        if self.clients.contains_key(client) {
            return Err(format!("client `{client}` is already open"));
        }
        let path = self.dir.join(format!("{client}.db"));
        let path = path.to_string_lossy();
        if let Some(from) = &options.from {
            let io = self.client_io(client)?;
            let source = self.test_dir.join(from);
            let wal = PathBuf::from(format!("{}-wal", source.display()));
            let read = |file: &Path| {
                std::fs::read(file).map_err(|e| format!("cannot read {}: {e}", file.display()))
            };
            write_file(&io, &path, read(&source)?)?;
            if wal.exists() {
                write_file(&io, &format!("{path}-wal"), read(&wal)?)?;
            }
        }
        self.open_client(client, &path, options)
    }

    fn reopen(&mut self, client: &str) -> Output {
        let state = self.client(client)?;
        let (path, options) = (state.client.path.clone(), state.client.options.clone());
        self.check_no_task(client, None)?;
        close_connections(self.clients.remove(client).unwrap());
        self.open_client(client, &path, &options)
    }

    fn close(&mut self, client: &str, connection: &str) -> Output {
        self.check_no_task(client, Some(connection))?;
        let connection = self
            .client(client)?
            .connections
            .remove(connection)
            .ok_or_else(|| format!("connection `{client}.{connection}` is not open"))?;
        connection.close().map_err(|e| e.to_string())?;
        Ok(Vec::new())
    }

    /// Closes the client, copies its local files to the backup, then opens the client again.
    fn backup(&mut self, client: &str, name: &str) -> Output {
        let state = self.client(client)?;
        let (path, options) = (state.client.path.clone(), state.client.options.clone());
        self.check_no_task(client, None)?;
        close_connections(self.clients.remove(client).unwrap());
        let io = self.client_io(client)?;
        let mut files = Vec::new();
        for file in turso_sync_engine::database_sync_engine::sync_database_file_paths(&path) {
            if io.is_memory()
                && let Some(data) = read_file(&io, &file)?
            {
                files.push(BackupFile {
                    path: file.clone(),
                    in_memory: true,
                    data,
                });
            }
            if let Ok(data) = std::fs::read(&file) {
                files.push(BackupFile {
                    path: file,
                    in_memory: false,
                    data,
                });
            }
        }
        self.backups.insert(
            name.to_string(),
            Backup {
                client: client.to_string(),
                files,
            },
        );
        self.open_client(client, &path, &options)
    }

    /// Closes the client, replaces its local files with the backup, then opens the client
    /// again.
    fn restore(&mut self, client: &str, name: &str) -> Output {
        let backup = self
            .backups
            .get(name)
            .ok_or_else(|| format!("no backup `{name}`"))?;
        if backup.client != client {
            return Err(format!(
                "backup `{name}` holds the files of client `{}`",
                backup.client
            ));
        }
        let state = self.client(client)?;
        let (path, options) = (state.client.path.clone(), state.client.options.clone());
        self.check_no_task(client, None)?;
        close_connections(self.clients.remove(client).unwrap());
        let io = self.client_io(client)?;
        for file in turso_sync_engine::database_sync_engine::sync_database_file_paths(&path) {
            if io.is_memory() {
                io.remove_file(&file).map_err(|e| e.to_string())?;
            }
            match std::fs::remove_file(&file) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(format!("cannot remove {file}: {error}"));
                }
                _ => {}
            }
        }
        for file in &self.backups[name].files {
            if file.in_memory {
                write_file(&io, &file.path, file.data.clone())?;
            } else {
                std::fs::write(&file.path, &file.data)
                    .map_err(|e| format!("cannot write {}: {e}", file.path))?;
            }
        }
        self.open_client(client, &path, &options)
    }

    /// Returns the database IO of the client. Creates it at the first use.
    fn client_io(&mut self, name: &str) -> Result<Arc<dyn IO>, String> {
        if let Some(io) = self.files.get(name) {
            return Ok(io.clone());
        }
        let io = self.io.create().map_err(|e| format!("{e:#}"))?;
        self.files.insert(name.to_string(), io.clone());
        Ok(io)
    }

    fn open_client(&mut self, name: &str, path: &str, options: &InitOptions) -> Output {
        let core_io = self.client_io(name)?;
        let client = Client::open(path, name, self.port, self.timeout, core_io, options)
            .map_err(|e| format!("failed to open client `{name}`: {e:#}"))?;
        self.clients.insert(
            name.to_string(),
            ClientState {
                client,
                connections: HashMap::new(),
            },
        );
        Ok(Vec::new())
    }

    /// Makes the task of a step that runs on a client. Returns the task, its client and its
    /// connection.
    fn make_task(&mut self, step: &Step) -> Result<(Task, String, Option<String>), String> {
        let Target::Client { client, connection } = &step.target else {
            return Err("only client steps can run as tasks".to_string());
        };
        let plan: &[SyncStep] = match &step.command {
            Command::Exec(sql) => {
                self.check_no_task(client, Some(connection))?;
                let state = self.client(client)?;
                if !state.connections.contains_key(connection) {
                    let opened = state.client.connect().map_err(|e| format!("{e:#}"))?;
                    state.connections.insert(connection.clone(), opened);
                }
                let task = Task::statements(state.connections[connection].clone(), sql);
                return Ok((task, client.clone(), Some(connection.clone())));
            }
            Command::Pull => &[SyncStep::Pull],
            Command::Push => &[SyncStep::Push],
            Command::Sync => &[SyncStep::Push, SyncStep::Pull],
            Command::Checkpoint => &[SyncStep::Checkpoint],
            Command::Init(_)
            | Command::Reopen
            | Command::Close
            | Command::Backup(_)
            | Command::Restore(_) => {
                unreachable!("the parser does not allow these as tasks")
            }
        };
        let task = self.client(client)?.client.operation(plan);
        Ok((task, client.clone(), None))
    }

    fn client(&mut self, name: &str) -> Result<&mut ClientState, String> {
        self.clients
            .get_mut(name)
            .ok_or_else(|| format!("client `{name}` is not open: run `{name} init` first"))
    }

    /// Fails if a running task uses the connection (or, without a connection, the client).
    fn check_no_task(&self, client: &str, connection: Option<&str>) -> Result<(), String> {
        for (name, task) in &self.tasks {
            let same = task.client == client
                && (connection.is_none() || task.connection.as_deref() == connection);
            if same && task.result.is_none() {
                return Err(format!(
                    "task `{name}` from line {} still runs on this {}",
                    task.line,
                    if connection.is_some() {
                        "connection"
                    } else {
                        "client"
                    }
                ));
            }
        }
        Ok(())
    }
}

/// Reads a whole file of the IO. `None` when the file does not exist.
fn read_file(io: &Arc<dyn IO>, path: &str) -> Result<Option<Vec<u8>>, String> {
    let file = match io.open_file(path, OpenFlags::None, false) {
        Ok(file) => file,
        Err(_) => return Ok(None),
    };
    let size = file.size().map_err(|e| e.to_string())? as usize;
    let data = Arc::new(Mutex::new(Vec::new()));
    let completion = {
        let data = data.clone();
        Completion::new_read(
            Arc::new(Buffer::new(vec![0; size])),
            move |result| match result {
                Ok((buffer, read)) => {
                    data.lock()
                        .unwrap()
                        .extend_from_slice(&buffer.as_slice()[..read as usize]);
                    None
                }
                Err(error) => Some(error),
            },
        )
    };
    let completion = file.pread(0, completion).map_err(|e| e.to_string())?;
    finish(io, &completion, path)?;
    let data = std::mem::take(&mut *data.lock().unwrap());
    Ok(Some(data))
}

/// Writes a whole file of the IO. The file must not exist or must not be longer.
fn write_file(io: &Arc<dyn IO>, path: &str, data: Vec<u8>) -> Result<(), String> {
    let file = io
        .open_file(path, OpenFlags::Create, false)
        .map_err(|e| format!("cannot open {path}: {e}"))?;
    let completion = file
        .pwrite(
            0,
            Arc::new(Buffer::new(data)),
            Completion::new_write(|_| {}),
        )
        .map_err(|e| format!("cannot write {path}: {e}"))?;
    finish(io, &completion, path)
}

fn finish(io: &Arc<dyn IO>, completion: &Completion, path: &str) -> Result<(), String> {
    while !completion.finished() {
        io.step().map_err(|e| e.to_string())?;
    }
    match completion.get_error() {
        Some(error) => Err(format!("IO error on {path}: {error}")),
        None => Ok(()),
    }
}

pub(crate) fn step_error(line: usize, description: &str, message: String) -> String {
    format!("line {line}: {description}\n{message}")
}

/// Checks the result of a step against the alternatives of `expect` that apply to the runner.
pub(crate) fn check(
    runner: Runner,
    expect: &Option<Expect>,
    output: Output,
    line: usize,
    description: &str,
) -> Result<(), Failure> {
    check_resolved(
        &expect.as_ref().and_then(|e| e.for_runner(runner)),
        output.clone(),
    )
    .map_err(|message| {
        Failure::new(
            FailureKind::Mismatch(output),
            step_error(line, description, message),
        )
    })
}

fn check_resolved(expect: &Option<Expect>, output: Output) -> Result<(), String> {
    if let Some(Expect::AnyOf(all)) = expect {
        let mut failures = Vec::new();
        for alternative in all {
            match check_resolved(&Some(alternative.clone()), output.clone()) {
                Ok(()) => return Ok(()),
                Err(message) => failures.push(message),
            }
        }
        return Err(format!(
            "  no alternative matches:\n{}",
            failures.join("\n  or\n")
        ));
    }
    match (expect, output) {
        (Some(Expect::AnyOf(_)), _) => unreachable!("handled above"),
        (Some(Expect::Only { .. }), _) => unreachable!("`for_runner` removes the runner tags"),
        (Some(Expect::Crash), _) => Err("  the step did not crash".to_string()),
        (Some(Expect::Hang), _) => Err("  the step did not hang".to_string()),
        (None, Ok(_)) => Ok(()),
        (None, Err(error)) => Err(format!("  unexpected error: {error}")),
        (Some(Expect::Error(_)), Ok(rows)) => Err(format!(
            "  expected an error, got {} row(s){}",
            rows.len(),
            format_rows(&rows)
        )),
        (Some(Expect::Error(pattern)), Err(error)) => match pattern {
            None => Ok(()),
            Some(pattern) => {
                let regex = regex::Regex::new(&format!("(?i){pattern}"))
                    .map_err(|e| format!("  invalid error pattern: {e}"))?;
                if regex.is_match(&error) {
                    Ok(())
                } else {
                    Err(format!(
                        "  error does not match `{pattern}`\n  actual error: {error}"
                    ))
                }
            }
        },
        (Some(Expect::Rows { .. }), Err(error)) => Err(format!("  unexpected error: {error}")),
        (Some(Expect::Rows { rows, unordered }), Ok(actual)) => {
            let (mut expected, mut actual) = (rows.clone(), actual);
            if *unordered {
                expected.sort();
                actual.sort();
            }
            if expected == actual {
                Ok(())
            } else {
                let expected = expected.join("\n") + "\n";
                let actual = actual.join("\n") + "\n";
                let diff = similar::TextDiff::from_lines(&expected, &actual)
                    .unified_diff()
                    .header("expected", "actual")
                    .to_string();
                Err(format!("  rows differ:\n{diff}"))
            }
        }
    }
}

fn format_rows(rows: &[String]) -> String {
    rows.iter().map(|row| format!("\n    {row}")).collect()
}

pub(crate) fn describe_step(step: &Step) -> String {
    let target = match &step.target {
        Target::Server => "server".to_string(),
        Target::Client { client, connection } if connection == DEFAULT_CONNECTION => client.clone(),
        Target::Client { client, connection } => format!("{client}.{connection}"),
    };
    let command = match &step.command {
        Command::Exec(sql) => format!("exec {}", sql.replace('\n', " ")),
        other => command_name(other).to_string(),
    };
    match &step.task {
        Some(task) => format!("{target} {command} &{task}"),
        None => format!("{target} {command}"),
    }
}

/// Formats a REAL the way the sqltest runner does: whole numbers keep `.0`.
pub(crate) fn format_real(f: f64) -> String {
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e15 {
        format!("{f:.1}")
    } else {
        f.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(rows: &[&str]) -> Expect {
        Expect::Rows {
            rows: rows.iter().map(|r| r.to_string()).collect(),
            unordered: false,
        }
    }

    fn judge(kind: FailureKind, current: Option<Expect>) -> RunEnd {
        let mut failure = Failure::new(kind, "line 3: a pull\n  details".to_string());
        failure.current = current;
        judge_issue(7, Runner::Rust, failure)
    }

    fn mismatch(output: &[&str]) -> FailureKind {
        FailureKind::Mismatch(Ok(output.iter().map(|r| r.to_string()).collect()))
    }

    #[test]
    fn judges_issue_runs() {
        let known = |end: RunEnd| match end {
            RunEnd::KnownIssue(note) => note,
            RunEnd::Passed => panic!("passed"),
            RunEnd::Failed(message) => panic!("failed: {message}"),
        };
        let failed = |end: RunEnd| match end {
            RunEnd::Failed(message) => message,
            RunEnd::Passed => panic!("passed"),
            RunEnd::KnownIssue(note) => panic!("known issue: {note}"),
        };
        assert_eq!(
            known(judge(mismatch(&["1"]), Some(rows(&["1"])))),
            "#7 reproduces: line 3: a pull"
        );
        known(judge(mismatch(&["1"]), None));
        known(judge(
            mismatch(&["1"]),
            Some(Expect::Only {
                runners: vec![Runner::Js],
                expect: Box::new(rows(&["2"])),
            }),
        ));
        let message = failed(judge(mismatch(&["1"]), Some(rows(&["2"]))));
        assert!(
            message.contains("does not match the recorded `current` answer of issue #7"),
            "{message}"
        );
        assert!(failed(judge(mismatch(&["1"]), Some(Expect::Crash))).contains("did not crash"));
        known(judge(FailureKind::Crash, None));
        known(judge(FailureKind::Crash, Some(rows(&["1"]))));
        known(judge(
            FailureKind::Crash,
            Some(Expect::AnyOf(vec![Expect::Hang, Expect::Crash])),
        ));
        assert!(failed(judge(FailureKind::Crash, Some(Expect::Hang))).contains("not a crash"));
        known(judge(FailureKind::Hang, Some(Expect::Hang)));
        assert!(failed(judge(FailureKind::Hang, Some(Expect::Crash))).contains("not a hang"));
        failed(judge(FailureKind::Test, None));
    }
}
