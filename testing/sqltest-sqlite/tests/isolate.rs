//! `sqltest run --isolate` runs each file in a child process. A crash or a hang
//! of one file fails the tests of that file and does not stop the run.

use std::process::Command;

const PASSES: &str = r#"
@database :memory:

test passes-1 {
    SELECT 1;
}
expect {
    1
}

test passes-2 {
    SELECT 2;
}
expect {
    2
}
"#;

const ABORTS: &str = r#"
@database :memory:

test aborts {
    SELECT 'sqltest-debug-abort';
}
expect {
    sqltest-debug-abort
}
"#;

const HANGS: &str = r#"
@database :memory:

test hangs {
    SELECT 'sqltest-debug-hang';
}
expect {
    sqltest-debug-hang
}
"#;

#[cfg(unix)]
#[test]
fn isolate_fails_the_tests_of_a_crashed_or_hung_file_and_runs_the_other_files() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("passes.sqltest"), PASSES).unwrap();
    std::fs::write(dir.path().join("aborts.sqltest"), ABORTS).unwrap();
    std::fs::write(dir.path().join("hangs.sqltest"), HANGS).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sqltest"))
        .args(["run", "--isolate", "--timeout", "2", "-o", "json"])
        .arg(dir.path())
        .env("SQLTEST_DEBUG_FAULTS", "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(1), "stdout:\n{stdout}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    let summary = &report["summary"];
    assert_eq!(summary["total"], 4, "{summary}");
    assert_eq!(summary["passed"], 2, "{summary}");
    assert_eq!(summary["failed"], 2, "{summary}");

    let result = |name: &str| {
        report["files"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|file| file["results"].as_array().unwrap())
            .find(|result| result["name"] == name)
            .unwrap_or_else(|| panic!("no result for {name}: {report}"))
            .clone()
    };
    assert_eq!(result("passes-1")["outcome"], "passed");
    assert_eq!(result("passes-2")["outcome"], "passed");
    let aborts = result("aborts");
    assert_eq!(aborts["outcome"], "failed");
    assert!(
        aborts["reason"]
            .as_str()
            .unwrap()
            .starts_with("process killed by signal 6"),
        "{aborts}"
    );
    let hangs = result("hangs");
    assert_eq!(hangs["outcome"], "failed");
    assert!(
        hangs["reason"]
            .as_str()
            .unwrap()
            .starts_with("timeout after 2s"),
        "{hangs}"
    );
}

const ISSUE_ABORTS: &str = r#"
@database :memory:

@issue 1
test issue-aborts {
    SELECT 'sqltest-debug-abort';
}
expect {
    sqltest-debug-abort
}
"#;

const ISSUE_HANGS: &str = r#"
@database :memory:

@issue 2
test issue-hangs {
    SELECT 'sqltest-debug-hang';
}
expect {
    sqltest-debug-hang
}
"#;

const ISSUE_ABORTS_WITH_RECORDED_ANSWER: &str = r#"
@database :memory:

@issue 3
test issue-aborts-recorded {
    SELECT 'sqltest-debug-abort';
}
expect {
    sqltest-debug-abort
}
expect @rust {
    wrong
}
"#;

#[cfg(unix)]
#[test]
fn isolate_counts_a_crash_or_hang_of_an_issue_test_as_a_reproduction() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("issue-aborts.sqltest"), ISSUE_ABORTS).unwrap();
    std::fs::write(dir.path().join("issue-hangs.sqltest"), ISSUE_HANGS).unwrap();
    std::fs::write(
        dir.path().join("issue-aborts-recorded.sqltest"),
        ISSUE_ABORTS_WITH_RECORDED_ANSWER,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sqltest"))
        .args(["run", "--isolate", "--timeout", "2", "-o", "json"])
        .arg(dir.path())
        .env("SQLTEST_DEBUG_FAULTS", "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    // A crash of a test with a recorded wrong answer is a new behavior: it fails.
    assert_eq!(output.status.code(), Some(1), "stdout:\n{stdout}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    let outcome = |name: &str| {
        report["files"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|file| file["results"].as_array().unwrap())
            .find(|result| result["name"] == name)
            .unwrap_or_else(|| panic!("no result for {name}: {report}"))["outcome"]
            .clone()
    };
    assert_eq!(outcome("issue-aborts"), "known_issue");
    assert_eq!(outcome("issue-hangs"), "known_issue");
    assert_eq!(outcome("issue-aborts-recorded"), "failed");
}

const ISSUE_ABORTS_AND_ISSUE_FIXED: &str = r#"
@database :memory:

@issue 1
test a-crashes {
    SELECT 'sqltest-debug-abort';
}
expect {
    sqltest-debug-abort
}

@issue 2
test b-fixed {
    SELECT 1;
}
expect {
    1
}
"#;

#[cfg(unix)]
#[test]
fn isolate_does_not_count_a_test_that_did_not_start_as_a_reproduction() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(
        dir.path().join("mask.sqltest"),
        ISSUE_ABORTS_AND_ISSUE_FIXED,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sqltest"))
        .args(["run", "--isolate", "--jobs", "4", "-o", "json"])
        .arg(dir.path())
        .env("SQLTEST_DEBUG_FAULTS", "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(1), "stdout:\n{stdout}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    let result = |name: &str| {
        report["files"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|file| file["results"].as_array().unwrap())
            .find(|result| result["name"] == name)
            .unwrap_or_else(|| panic!("no result for {name}: {report}"))
            .clone()
    };
    assert_eq!(result("a-crashes")["outcome"], "known_issue");
    // The child runs one test at a time: b-fixed ran before the crash and
    // fails as fixed, or it did not start and fails as not run.
    let fixed = result("b-fixed");
    assert_eq!(fixed["outcome"], "failed", "{fixed}");
    let reason = fixed["reason"].as_str().unwrap();
    assert!(
        reason.starts_with("issue #2 fixed")
            || reason.starts_with(
                "did not run: the process ended during test a-crashes: process killed by signal 6"
            ),
        "{fixed}"
    );
}

/// An engine that starts a process, which keeps running, and then aborts the
/// runner process that started the engine.
const ENGINE_ABORTS_ITS_RUNNER: &str = r#"#!/bin/sh
sleep 1000 >/dev/null 2>&1 &
echo $! > "$SQLTEST_TEST_PID_FILE"
kill -ABRT $PPID
sleep 5
"#;

#[cfg(unix)]
#[test]
fn isolate_kills_the_processes_that_a_crashed_child_started() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("passes.sqltest"), PASSES).unwrap();
    let engine = dir.path().join("engine.sh");
    std::fs::write(&engine, ENGINE_ABORTS_ITS_RUNNER).unwrap();
    std::fs::set_permissions(&engine, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pid_file = dir.path().join("engine.pid");

    let output = Command::new(env!("CARGO_BIN_EXE_sqltest"))
        .args(["run", "--isolate", "--jobs", "1", "--timeout", "30"])
        .args(["--backend", "cli", "--binary"])
        .arg(&engine)
        .arg(dir.path().join("passes.sqltest"))
        .env("SQLTEST_TEST_PID_FILE", &pid_file)
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "stdout:\n{}",
        String::from_utf8_lossy(&output.stdout)
    );

    let pid = std::fs::read_to_string(&pid_file).unwrap();
    let pid = pid.trim();
    let alive = || {
        Command::new("kill")
            .args(["-0", pid])
            .status()
            .unwrap()
            .success()
    };
    let mut still_alive = alive();
    for _ in 0..50 {
        if !still_alive {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        still_alive = alive();
    }
    let _ = Command::new("kill").args(["-KILL", pid]).status();
    assert!(!still_alive, "process {pid} of the engine still runs");
}

const CRASH_RECORDED_AND_ABORTS: &str = r#"
@database :memory:

@issue 10
test crash-aborts {
    SELECT 'sqltest-debug-abort';
}
expect {
    sqltest-debug-abort
}
expect @rust crash
"#;

const CRASH_RECORDED_AND_WRONG_ANSWER: &str = r#"
@database :memory:

@issue 11
test crash-wrong-answer {
    SELECT 2;
}
expect {
    1
}
expect @rust crash
"#;

const HANG_RECORDED_AND_HANGS: &str = r#"
@database :memory:

@issue 12
test hang-hangs {
    SELECT 'sqltest-debug-hang';
}
expect {
    sqltest-debug-hang
}
expect @rust hang
"#;

const CRASH_RECORDED_AND_HANGS: &str = r#"
@database :memory:

@issue 13
test crash-hangs {
    SELECT 'sqltest-debug-hang';
}
expect {
    sqltest-debug-hang
}
expect @rust crash
"#;

/// A plain test that aborts only in the child process of an isolated run, so
/// that it passes only when it runs in the runner process.
const PLAIN_IN_THE_RUNNER: &str = r#"
@database :memory:

test plain {
    SELECT 'sqltest-debug-abort-in-child';
}
expect {
    sqltest-debug-abort-in-child
}
"#;

#[cfg(unix)]
#[test]
fn a_file_with_a_crash_or_hang_block_runs_in_its_own_process_without_isolate() {
    let dir = tempfile::TempDir::new().unwrap();
    for (name, content) in [
        ("a-crash-aborts.sqltest", CRASH_RECORDED_AND_ABORTS),
        (
            "b-crash-wrong-answer.sqltest",
            CRASH_RECORDED_AND_WRONG_ANSWER,
        ),
        ("c-hang-hangs.sqltest", HANG_RECORDED_AND_HANGS),
        ("d-crash-hangs.sqltest", CRASH_RECORDED_AND_HANGS),
        ("e-plain.sqltest", PLAIN_IN_THE_RUNNER),
    ] {
        std::fs::write(dir.path().join(name), content).unwrap();
    }

    let output = Command::new(env!("CARGO_BIN_EXE_sqltest"))
        .args(["run", "--timeout", "2", "-o", "json"])
        .arg(dir.path())
        .env("SQLTEST_DEBUG_FAULTS", "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(1), "stdout:\n{stdout}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    let summary = &report["summary"];
    assert_eq!(summary["total"], 5, "{summary}");
    assert_eq!(summary["passed"], 3, "{summary}");
    assert_eq!(summary["failed"], 2, "{summary}");
    let result = |name: &str| {
        report["files"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|file| file["results"].as_array().unwrap())
            .find(|result| result["name"] == name)
            .unwrap_or_else(|| panic!("no result for {name}: {report}"))
            .clone()
    };
    assert_eq!(result("crash-aborts")["outcome"], "known_issue");
    assert_eq!(result("hang-hangs")["outcome"], "known_issue");
    assert_eq!(result("plain")["outcome"], "passed");
    let failure = |name: &str, expected: &str| {
        let result = result(name);
        assert_eq!(result["outcome"], "failed", "{result}");
        let reason = result["reason"].as_str().unwrap();
        assert!(reason.starts_with(expected), "{result}");
    };
    failure(
        "crash-wrong-answer",
        "issue #11: expected a crash, rust returns 2",
    );
    failure(
        "crash-hangs",
        "issue #13: expected a crash, got a hang: timeout after 2s",
    );
}

#[cfg(unix)]
#[test]
fn a_recorded_crash_reproduces_without_isolate_and_without_timeout() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("a.sqltest"), CRASH_RECORDED_AND_ABORTS).unwrap();
    std::fs::write(dir.path().join("b.sqltest"), PLAIN_IN_THE_RUNNER).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sqltest"))
        .args(["run", "-o", "json"])
        .arg(dir.path())
        .env("SQLTEST_DEBUG_FAULTS", "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(0), "stdout:\n{stdout}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["summary"]["total"], 2, "{report}");
    assert_eq!(report["summary"]["passed"], 2, "{report}");
}
