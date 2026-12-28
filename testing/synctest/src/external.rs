//! Runs the client steps of a test through driver processes: one process for each client,
//! which uses the sync API of an SDK in another language. See `drivers/PROTOCOL.md`.
//!
//! The runner sends one request at a time and waits for its response. A task is a `spawn`
//! request: the driver runs it in the background until the `wait` request. The driver, not
//! the runner, thus picks the order of the tasks, and an `interleave` block runs only once.

use crate::driver::Output;
use crate::parser::{Command, Item, Runner, Step, Target, Test};
use crate::runner::{
    Failure, FailureKind, RunOptions, check, describe_step, format_real, step_error,
};
use serde_json::{Value as Json, json};
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

/// Runs one test through drivers. A test with an `interleave` block runs once.
pub(crate) fn run_once(test: &Test, options: &RunOptions, dir: &Path) -> Result<(), Failure> {
    let mut server = crate::server::SyncServer::start(&options.tursodb, &dir.join("server.db"))
        .map_err(|error| format!("{error:#}"))?;
    let mut env = Env {
        runner: options.runner,
        command: &options.driver,
        port: server.port(),
        dir,
        timeout: options.step_timeout,
        clients: HashMap::new(),
        tasks: HashMap::new(),
    };
    for item in &test.items {
        if let Err(mut failure) = env.run_item(item) {
            failure.set_current(item);
            if let Some(status) = server.exit_status() {
                failure.kind = FailureKind::Crash;
                failure.message =
                    format!("{}\n  the sync server exited: {status}", failure.message);
            }
            return Err(failure);
        }
    }
    if let Some((name, task)) = env.tasks.iter().min_by_key(|(_, task)| task.line) {
        return Err(format!("line {}: task `{name}` has no `wait {name}`", task.line).into());
    }
    Ok(())
}

struct Env<'a> {
    runner: Runner,
    command: &'a [String],
    port: u16,
    dir: &'a Path,
    timeout: Duration,
    clients: HashMap<String, ClientState>,
    tasks: HashMap<String, TaskState>,
}

struct ClientState {
    driver: Driver,
    /// The connections that an `exec` used since the client opened.
    connections: HashSet<String>,
}

struct TaskState {
    client: String,
    /// Line of the step that started the task.
    line: usize,
    /// The result, when the runner already waited for the task (at the end of an
    /// `interleave` block).
    result: Option<Output>,
}

impl Env<'_> {
    fn run_item(&mut self, item: &Item) -> Result<(), Failure> {
        match item {
            Item::Step(step) => match &step.task {
                None => {
                    let output = self.run_step(step).map_err(|mut failure| {
                        failure.message =
                            step_error(step.line, &describe_step(step), failure.message);
                        failure
                    })?;
                    check(
                        self.runner,
                        &step.expect,
                        output,
                        step.line,
                        &describe_step(step),
                    )
                }
                Some(name) => self.spawn(name, step),
            },
            Item::Advance { line, .. } | Item::Cancel { line, .. } => {
                unreachable!("line {line}: the runner skips a test with this item")
            }
            Item::Wait {
                line, task, expect, ..
            } => {
                let output = self.wait(task, *line)?;
                check(self.runner, expect, output, *line, &format!("wait {task}"))
            }
            Item::Interleave { line, steps } => {
                for step in steps {
                    self.spawn(step.task.as_ref().unwrap(), step)?;
                }
                // The rust runner runs the tasks of the block to their ends at the end of the
                // block. Do the same: the steps after the block see the effects of the tasks.
                for step in steps {
                    let name = step.task.as_ref().unwrap();
                    let output = self.wait(name, *line)?;
                    let Target::Client { client, .. } = &step.target else {
                        unreachable!("only client steps can run as tasks");
                    };
                    self.tasks.insert(
                        name.clone(),
                        TaskState {
                            client: client.clone(),
                            line: step.line,
                            result: Some(output),
                        },
                    );
                }
                Ok(())
            }
        }
    }

    fn spawn(&mut self, name: &str, step: &Step) -> Result<(), Failure> {
        if let Some(task) = self.tasks.get(name) {
            return Err(format!(
                "line {}: task `{name}` from line {} is still running: add `wait {name}` first",
                step.line, task.line
            )
            .into());
        }
        let fail = |message| step_error(step.line, &describe_step(step), message);
        let Target::Client { client, .. } = &step.target else {
            return Err(fail("only client steps can run as tasks".to_string()).into());
        };
        let op = match self.operation(step).map_err(fail)? {
            Ok(op) => op,
            Err(error) => return Err(fail(format!("  unexpected error: {error}")).into()),
        };
        let state = self.clients.get_mut(client).unwrap();
        match state
            .driver
            .request(json!({"cmd": "spawn", "task": name, "op": op}))
            .map_err(|mut failure| {
                failure.message = fail(failure.message);
                failure
            })? {
            Ok(_) => {}
            Err(error) => return Err(fail(format!("  unexpected error: {error}")).into()),
        }
        self.tasks.insert(
            name.to_string(),
            TaskState {
                client: client.clone(),
                line: step.line,
                result: None,
            },
        );
        Ok(())
    }

    /// Waits for the task to end and removes it. Returns its result.
    fn wait(&mut self, name: &str, line: usize) -> Result<Output, Failure> {
        let task = self
            .tasks
            .remove(name)
            .ok_or_else(|| format!("line {line}: no running task `{name}`"))?;
        if let Some(result) = task.result {
            return Ok(result);
        }
        let state = self.clients.get_mut(&task.client).ok_or_else(|| {
            format!(
                "line {line}: client `{}` of task `{name}` is closed",
                task.client
            )
        })?;
        state
            .driver
            .request(json!({"cmd": "wait", "task": name}))
            .map_err(|mut failure| {
                failure.message = step_error(line, &format!("wait {name}"), failure.message);
                failure
            })
    }

    /// Runs a step that is not a task. An `Err` tells that a driver is broken.
    fn run_step(&mut self, step: &Step) -> Result<Output, Failure> {
        let Target::Client { client, connection } = &step.target else {
            let Command::Exec(sql) = &step.command else {
                unreachable!("the parser allows only `exec` on the server");
            };
            return Ok(crate::pipeline::execute(self.port, sql, self.timeout)
                .map_err(|e| format!("{e:#}")));
        };
        match &step.command {
            Command::Init(options) => {
                if self.clients.contains_key(client) {
                    return Ok(Err(format!("client `{client}` is already open")));
                }
                let mut driver = Driver::start(self.command, client, self.dir, self.timeout)?;
                let path = self.dir.join(format!("{client}.db"));
                let output = driver.request(json!({
                    "cmd": "open",
                    "path": path.to_string_lossy(),
                    "url": format!("http://127.0.0.1:{}", self.port),
                    "client_name": client,
                    "ungated": options.ungated,
                }))?;
                if let Err(error) = output {
                    return Ok(Err(format!("failed to open client `{client}`: {error}")));
                }
                self.clients.insert(
                    client.clone(),
                    ClientState {
                        driver,
                        connections: HashSet::new(),
                    },
                );
                Ok(Ok(Vec::new()))
            }
            Command::Close => {
                let Some(state) = self.clients.get_mut(client) else {
                    return Ok(Err(not_open(client)));
                };
                if !state.connections.contains(connection) {
                    return Ok(Err(format!(
                        "connection `{client}.{connection}` is not open"
                    )));
                }
                let output = state
                    .driver
                    .request(json!({"cmd": "close", "conn": connection}))?;
                state.connections.remove(connection);
                Ok(output)
            }
            _ => {
                let op = match self.operation(step)? {
                    Ok(op) => op,
                    Err(error) => return Ok(Err(error)),
                };
                let state = self.clients.get_mut(client).unwrap();
                let output = state.driver.request(op)?;
                if step.command == Command::Reopen {
                    state.connections.clear();
                }
                Ok(output)
            }
        }
    }

    /// Makes the request of a client step (not `init` and not `close`). The inner `Err` is
    /// the result of the step when the request cannot be made.
    fn operation(&mut self, step: &Step) -> Result<Result<Json, String>, String> {
        let Target::Client { client, connection } = &step.target else {
            unreachable!("only client steps have operations");
        };
        let Some(state) = self.clients.get_mut(client) else {
            return Ok(Err(not_open(client)));
        };
        Ok(Ok(match &step.command {
            Command::Exec(sql) => {
                let statements = match split_statements(sql) {
                    Ok(statements) => statements,
                    Err(error) => return Ok(Err(error)),
                };
                state.connections.insert(connection.clone());
                json!({"cmd": "exec", "conn": connection, "stmts": statements})
            }
            Command::Pull => json!({"cmd": "pull"}),
            Command::Push => json!({"cmd": "push"}),
            Command::Sync => json!({"cmd": "sync"}),
            Command::Checkpoint => json!({"cmd": "checkpoint"}),
            Command::Reopen => json!({"cmd": "reopen"}),
            Command::Init(_) | Command::Close => {
                unreachable!("`init` and `close` have their own requests")
            }
            Command::Backup(_) | Command::Restore(_) => {
                unreachable!("the runner skips a test with `backup` or `restore`")
            }
        }))
    }
}

fn not_open(client: &str) -> String {
    format!("client `{client}` is not open: run `{client} init` first")
}

/// A driver process of one client.
struct Driver {
    name: String,
    child: Child,
    stdin: Option<ChildStdin>,
    /// The lines that the driver writes to stdout.
    lines: Receiver<String>,
    next_id: u64,
    stderr_path: PathBuf,
    timeout: Duration,
}

impl Driver {
    fn start(
        command: &[String],
        name: &str,
        dir: &Path,
        timeout: Duration,
    ) -> Result<Self, String> {
        let (program, args) = command
            .split_first()
            .ok_or_else(|| "the driver command is empty".to_string())?;
        let stderr_path = dir.join(format!("{name}.driver.log"));
        let stderr = std::fs::File::create(&stderr_path)
            .map_err(|e| format!("failed to create {}: {e}", stderr_path.display()))?;
        let mut child = std::process::Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .spawn()
            .map_err(|e| format!("failed to start the driver `{}`: {e}", command.join(" ")))?;
        let stdout = child.stdout.take().unwrap();
        let (sender, lines) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            name: name.to_string(),
            stdin: child.stdin.take(),
            child,
            lines,
            next_id: 0,
            stderr_path,
            timeout,
        })
    }

    /// Sends a request and returns the result that the driver gives. An `Err` tells that
    /// the driver is broken: it exited, wrote a bad response or did not respond in time.
    fn request(&mut self, mut request: Json) -> Result<Output, Failure> {
        self.next_id += 1;
        let id = self.next_id;
        request["id"] = json!(id);
        let line = request.to_string();
        tracing::info!("synctest: driver `{}` <- {line}", self.name);
        let written = match self.stdin.as_mut() {
            Some(stdin) => writeln!(stdin, "{line}").and_then(|()| stdin.flush()),
            None => Ok(()),
        };
        if let Err(error) = written {
            return Err(self.broken(&format!("cannot write a request: {error}")));
        }
        let deadline = Instant::now() + self.timeout;
        let line = loop {
            match self
                .lines
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            {
                Ok(line) if line.trim().is_empty() => continue,
                Ok(line) => break line,
                Err(RecvTimeoutError::Timeout) => {
                    let mut failure =
                        self.broken(&format!("no response to `{request}` in {:?}", self.timeout));
                    failure.kind = FailureKind::Hang;
                    return Err(failure);
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(
                        self.broken(&format!("stdout ended before the response to `{request}`"))
                    );
                }
            }
        };
        tracing::info!("synctest: driver `{}` -> {line}", self.name);
        let response: Json = serde_json::from_str(&line)
            .map_err(|e| self.broken(&format!("bad response `{line}`: {e}")))?;
        if response["id"].as_u64() != Some(id) {
            return Err(self.broken(&format!("expected a response with id {id}, got `{line}`")));
        }
        match response["ok"].as_bool() {
            Some(true) => {}
            Some(false) => {
                return Ok(Err(response["error"]
                    .as_str()
                    .map_or_else(|| response["error"].to_string(), str::to_string)));
            }
            None => return Err(self.broken(&format!("response has no `ok`: `{line}`"))),
        }
        let rows = match &response["rows"] {
            Json::Null => return Ok(Ok(Vec::new())),
            Json::Array(rows) => rows,
            _ => return Err(self.broken(&format!("`rows` is not an array: `{line}`"))),
        };
        let mut formatted = Vec::new();
        for row in rows {
            let values = row
                .as_array()
                .ok_or_else(|| self.broken(&format!("a row is not an array: `{line}`")))?
                .iter()
                .map(format_value)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| self.broken(&format!("{e} in `{line}`")))?;
            formatted.push(values.join("|"));
        }
        Ok(Ok(formatted))
    }

    /// Describes a broken driver, with its exit status and the end of its stderr.
    fn broken(&mut self, message: &str) -> Failure {
        let status = match self.child.try_wait() {
            Ok(Some(status)) => format!(" (driver exited: {status})"),
            _ => String::new(),
        };
        let stderr = std::fs::read_to_string(&self.stderr_path).unwrap_or_default();
        let lines: Vec<&str> = stderr.lines().collect();
        let tail = lines[lines.len().saturating_sub(20)..].join("\n    ");
        Failure::new(
            FailureKind::Crash,
            format!(
                "driver of client `{}`: {message}{status}\n  end of stderr ({}.driver.log):\n    {tail}",
                self.name, self.name
            ),
        )
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        // The driver ends when its stdin closes. Kill it if it does not.
        drop(self.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if !matches!(self.child.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Formats a value of the protocol as `driver::format_value` formats a database value.
fn format_value(value: &Json) -> Result<String, String> {
    let bad = || format!("bad value `{value}`");
    match value {
        Json::Null => Ok(String::new()),
        Json::Bool(b) => Ok(b.to_string()),
        Json::Object(map) if map.len() == 1 => {
            let (kind, inner) = map.iter().next().unwrap();
            match (kind.as_str(), inner) {
                ("i", Json::String(i)) => {
                    i.parse::<i64>().map(|i| i.to_string()).map_err(|_| bad())
                }
                ("f", Json::Number(f)) => f.as_f64().map(format_real).ok_or_else(bad),
                ("t", Json::String(t)) => Ok(t.clone()),
                ("b", Json::String(b)) => crate::pipeline::decode_base64(b)
                    .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
                    .map_err(|_| bad()),
                _ => Err(bad()),
            }
        }
        _ => Err(bad()),
    }
}

/// Splits SQL into statements, as `prepare_first` does.
fn split_statements(sql: &str) -> Result<Vec<String>, String> {
    let mut statements = Vec::new();
    let mut rest = sql;
    loop {
        let mut parser = turso_parser::parser::Parser::new(rest.as_bytes());
        match parser.next_cmd() {
            Ok(Some(_)) => {}
            Ok(None) => return Ok(statements),
            Err(error) => return Err(format!("{error}")),
        }
        let offset = parser.offset();
        statements.push(rest[..offset].trim().to_string());
        rest = &rest[offset..];
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_statements() {
        assert_eq!(
            split_statements("BEGIN;\nINSERT INTO t VALUES (1, 'a;b');\n-- c\nCOMMIT;").unwrap(),
            // A comment stays with the statement before it, as with `prepare_first`.
            vec![
                "BEGIN;",
                "INSERT INTO t VALUES (1, 'a;b');\n-- c",
                "COMMIT;"
            ]
        );
        assert_eq!(
            split_statements(
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n  INSERT INTO u VALUES (1);\nEND;\nSELECT 1;"
            )
            .unwrap()
            .len(),
            2
        );
        assert!(split_statements("SELEC 1;").is_err());
    }

    #[test]
    fn formats_values_as_the_rust_runner() {
        let row: Vec<String> = [
            json!(null),
            json!({"i": "-42"}),
            json!({"f": 1.0}),
            json!({"f": 1.5}),
            json!({"t": "x"}),
            json!({"b": "aGk="}),
            json!(true),
        ]
        .iter()
        .map(|v| format_value(v).unwrap())
        .collect();
        assert_eq!(row, vec!["", "-42", "1.0", "1.5", "x", "hi", "true"]);
        assert!(format_value(&json!({"i": 1})).is_err());
    }
}
