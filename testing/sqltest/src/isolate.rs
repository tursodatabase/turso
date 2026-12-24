//! `sqltest run --isolate`: each test file runs in a child process, so that a
//! crash or a hang of one file does not stop the other files.
//!
//! The child is the same binary with `--isolate-child`. It writes one JSON line
//! for each test that it selected before any test runs, one line for each
//! result, and a last line when the run is complete. The parent reads these
//! lines after the child stops, and makes a failed result for each selected
//! test that has no result.

use crate::backends::BackendError;
use crate::output::OutputFormat;
use crate::parser::ast::{DatabaseConfig, DatabaseLocation};
use crate::runner::{FileResult, LoadedTests, TestOutcome, TestResult};
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::process::Command;

/// The number of stderr lines of a child that a failed result shows.
const STDERR_TAIL_LINES: usize = 20;

/// One line that a child writes to stdout.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ChildLine {
    /// A test that the child selected, before any test runs
    Planned {
        name: String,
        database: DatabaseConfig,
    },
    /// The result of one test
    Result(TestResult),
    /// The child completed the run and wrote all results
    Done,
}

/// How a child stopped before it completed the run.
enum ChildEnd {
    /// The parent killed the child after this time
    Timeout(Duration),
    /// The child exited or a signal killed it
    Exited(ExitStatus),
}

/// The options of an isolated run.
pub(crate) struct IsolatedRun {
    /// The arguments of `run` for each child, without the test file
    pub(crate) child_args: Vec<OsString>,
    /// The maximum number of children that run at the same time
    pub(crate) jobs: usize,
    /// The time after which the parent kills a child
    pub(crate) timeout: Duration,
    /// Start no new child after a failed test or an error
    pub(crate) fail_fast: bool,
}

/// Run each loaded file in a child process, and write the results to `output`.
pub(crate) async fn run_isolated(
    loaded: LoadedTests,
    run: IsolatedRun,
    output: &mut dyn OutputFormat,
) -> Result<Vec<FileResult>, BackendError> {
    let exe = std::env::current_exe().map_err(|e| {
        BackendError::Execute(format!(
            "--isolate cannot find the path of the runner binary: {e}"
        ))
    })?;
    for error in &loaded.errors {
        for result in &error.results {
            output.write_test(result);
        }
    }
    output.flush();
    let mut all_results = loaded.errors;
    if run.fail_fast && !all_results.is_empty() {
        return Ok(all_results);
    }

    let mut children = stream::iter(loaded.files.iter().map(|(path, _)| path))
        .map(|path| run_child(&exe, &run, path))
        .buffer_unordered(run.jobs.max(1));
    while let Some(file_result) = children.next().await {
        let file_result = file_result?;
        for result in &file_result.results {
            output.write_test(result);
        }
        output.flush();
        let stop = run.fail_fast
            && file_result
                .results
                .iter()
                .any(|result| result.outcome.is_failed() || result.outcome.is_error());
        all_results.push(file_result);
        if stop {
            // Dropping the stream kills the running children.
            break;
        }
    }
    Ok(all_results)
}

/// Run one test file in a child process and return its results.
async fn run_child(exe: &Path, run: &IsolatedRun, path: &Path) -> Result<FileResult, BackendError> {
    let start = Instant::now();
    let mut command = Command::new(exe);
    command
        .arg("run")
        .arg(path)
        .args(&run.child_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // The child gets its own process group, so that the parent can stop the
    // processes that the child started, for example tursodb.
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command
        .spawn()
        .map_err(|e| BackendError::Execute(format!("cannot start {}: {e}", exe.display())))?;
    let mut group = ProcessGroup(child.id());
    let stdout = read_all(child.stdout.take().expect("stdout is piped"));
    let stderr = read_all(child.stderr.take().expect("stderr is piped"));
    let end = match tokio::time::timeout(run.timeout, child.wait()).await {
        Ok(status) => ChildEnd::Exited(status.map_err(|e| {
            BackendError::Execute(format!(
                "cannot wait for the child of {}: {e}",
                path.display()
            ))
        })?),
        Err(_) => {
            group.kill();
            // The child can exit after the timeout and before the kill.
            let _ = child.kill().await;
            ChildEnd::Timeout(run.timeout)
        }
    };
    match &end {
        // The child stopped its processes.
        ChildEnd::Exited(status) if status.code().is_some() => group.0 = None,
        _ => group.kill(),
    }
    let stdout = stdout.await.expect("the stdout reader does not panic");
    let stderr = stderr.await.expect("the stderr reader does not panic");

    let mut planned = Vec::new();
    let mut results = Vec::new();
    let mut done = false;
    // A line that is not JSON is output of the engine, not of the runner.
    for line in String::from_utf8_lossy(&stdout).lines() {
        match serde_json::from_str::<ChildLine>(line) {
            Ok(ChildLine::Planned { name, database }) => planned.push((name, database)),
            Ok(ChildLine::Result(result)) => results.push(result),
            Ok(ChildLine::Done) => done = true,
            Err(_) => {}
        }
    }
    if !done {
        for result in &results {
            if let Some(index) = planned
                .iter()
                .position(|(name, database)| *name == result.name && *database == result.database)
            {
                planned.swap_remove(index);
            }
        }
        results.extend(unfinished_results(
            path,
            planned,
            &end,
            &stderr,
            start.elapsed(),
        ));
    }
    Ok(FileResult {
        file: path.to_path_buf(),
        results,
        duration: start.elapsed(),
    })
}

/// The process group of a child, which has the id of the child. Dropping it
/// kills the processes of the group, for example when the parent stops the
/// run after a failed test.
struct ProcessGroup(Option<u32>);

impl ProcessGroup {
    fn kill(&mut self) {
        #[cfg(unix)]
        if let Some(id) = self.0.take() {
            // The group is empty when the processes stopped already.
            let _ = std::process::Command::new("kill")
                .args(["-KILL", "--", &format!("-{id}")])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Read a pipe to its end in a separate task, so that a full pipe does not
/// block the child.
fn read_all(
    mut pipe: impl tokio::io::AsyncRead + Unpin + Send + 'static,
) -> tokio::task::JoinHandle<Vec<u8>> {
    tokio::spawn(async move {
        let mut bytes = Vec::new();
        // A read error only makes the output shorter.
        let _ = pipe.read_to_end(&mut bytes).await;
        bytes
    })
}

/// The results of a file whose child stopped before it completed the run:
/// a failed result for each test in `missing`, or one failed result for the
/// file when `missing` is empty. The reason tells how the child stopped and
/// shows the last lines of its stderr.
fn unfinished_results(
    file: &Path,
    missing: Vec<(String, DatabaseConfig)>,
    end: &ChildEnd,
    stderr: &[u8],
    duration: Duration,
) -> Vec<TestResult> {
    let cause = match end {
        ChildEnd::Timeout(timeout) => format!("timeout after {}s", timeout.as_secs()),
        ChildEnd::Exited(status) => describe_exit(status),
    };
    let stderr = String::from_utf8_lossy(stderr);
    let lines: Vec<&str> = stderr.lines().collect();
    let tail = lines[lines.len().saturating_sub(STDERR_TAIL_LINES)..].join("\n");
    let reason = if tail.is_empty() {
        cause
    } else {
        format!("{cause}\nlast lines of stderr:\n{tail}")
    };
    let missing = if missing.is_empty() {
        vec![(
            "(process)".to_string(),
            DatabaseConfig {
                location: DatabaseLocation::Memory,
                readonly: false,
            },
        )]
    } else {
        missing
    };
    missing
        .into_iter()
        .map(|(name, database)| TestResult {
            name,
            file: PathBuf::from(file),
            database,
            outcome: TestOutcome::Failed {
                reason: reason.clone(),
            },
            duration,
        })
        .collect()
}

fn describe_exit(status: &ExitStatus) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return format!("process killed by signal {signal}");
        }
    }
    match status.code() {
        Some(code) => format!("process exited with code {code} before the run completed"),
        None => format!("process ended with {status} before the run completed"),
    }
}
