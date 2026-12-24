//! Runs the stress server and the test commands as processes, as the
//! containers of Antithesis do.
#![cfg(not(shuttle))]

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};

const TURSO_STRESS: &str = env!("CARGO_BIN_EXE_turso_stress");

/// A server process. The test stops the process when it drops this value.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        // The process can be gone already.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn the_test_commands_run_on_a_server_process_that_stops_and_starts_again() {
    let dir = tempfile::tempdir().unwrap();
    // The server makes the directory of the database.
    let db_file = dir.path().join("data").join("stress.db");
    let address = free_address();
    let mut server = start_server(&db_file, &address);

    // A command that runs before the setup has nothing to do.
    let early = run(&address, &["query"]);
    assert!(early.contains("the server has no database"), "{early}");
    // A timeline without a database tests nothing, so its check must not
    // look like a check that found no problem.
    let check = client(&address, &["eventually-check"]).output().unwrap();
    assert!(!check.status.success(), "{}", stdout(&check));
    let stderr = String::from_utf8_lossy(&check.stderr);
    assert!(stderr.contains("found no database"), "{stderr}");

    run(&address, &["setup", "--tx-mode", "concurrent"]);
    for command in [
        "query",
        "interactive-transaction",
        "read-transaction",
        "hot-rows",
        "large-values",
        "savepoints",
        "checkpoint",
        "integrity-check",
        "reopen",
        "sqlite-integrity-check",
    ] {
        let output = run(&address, &[command]);
        assert!(output.contains(": done"), "{command}: {output}");
    }

    // The command stops the server, then it waits for a new server and makes
    // sure that the database has no damage.
    let crash = client(&address, &["crash-server"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let status = server.0.wait().unwrap();
    assert_eq!(status.code(), Some(1), "the server stops on request");
    server = start_server(&db_file, &address);
    let crash = crash.wait_with_output().unwrap();
    assert!(crash.status.success(), "{}", stdout(&crash));
    assert!(stdout(&crash).contains(": done"), "{}", stdout(&crash));

    // The new server continues with the database and the mode of the first
    // server. A second setup changes only the mode.
    run(&address, &["interactive-transaction"]);
    run(&address, &["setup", "--tx-mode", "sqlite"]);
    run(&address, &["interactive-transaction"]);
    let check = run(&address, &["eventually-check"]);
    assert!(check.contains("stress_transaction_finished"), "{check}");

    let sql_log = std::fs::read_to_string(format!("{}.sql", db_file.display())).unwrap();
    assert!(sql_log.contains("PRAGMA journal_mode = mvcc"), "{sql_log}");
    assert!(sql_log.contains("PRAGMA journal_mode = wal"), "{sql_log}");
    assert!(
        sql_log.contains("-- SQLite: PRAGMA integrity_check"),
        "{sql_log}"
    );
    drop(server);
}

#[test]
fn a_server_process_makes_a_memory_database_again_after_a_stop() {
    let dir = tempfile::tempdir().unwrap();
    let db_file = dir.path().join("stress.db");
    let address = free_address();
    let server = start_server(&db_file, &address);
    run(&address, &["setup", "--vfs", "memory_yield"]);
    let output = run(&address, &["interactive-transaction"]);
    assert!(output.contains(": done"), "{output}");

    // The database was in the memory of the process that stops here.
    drop(server);
    let server = start_server(&db_file, &address);

    // The new process has the tables again. Thus the commands continue to
    // work, and the check after the faults has a database.
    let output = run(&address, &["interactive-transaction"]);
    assert!(output.contains(": done"), "{output}");
    let check = run(&address, &["eventually-check"]);
    assert!(check.contains(": done"), "{check}");
    drop(server);
}

#[test]
fn only_the_commands_that_need_the_server_fail_without_it() {
    let address = free_address();
    let timeout = ["--connect-timeout", "1"];

    // A fault can stop the server while the parallel commands run, and that
    // is not a failure of the test.
    let query = client(&address, &timeout).arg("query").output().unwrap();
    assert!(query.status.success(), "{}", stdout(&query));
    assert!(stdout(&query).contains("stopped"), "{}", stdout(&query));

    // The container waits for the server with a ping. A timeline without a
    // setup tests nothing. After the faults stop, the server must answer.
    for command in ["ping", "setup", "eventually-check"] {
        let output = client(&address, &timeout).arg(command).output().unwrap();
        assert!(!output.status.success(), "{command}: {}", stdout(&output));
    }
}

fn start_server(db_file: &Path, address: &str) -> Server {
    let child = Command::new(TURSO_STRESS)
        .args(["server", "--listen", address, "--db-file"])
        .arg(db_file)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    Server(child)
}

/// Run a test command to its end, and make sure that it does not fail.
fn run(address: &str, args: &[&str]) -> String {
    let output = client(address, args).output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(output.status.success(), "{args:?} failed: {stdout}");
    stdout
}

fn client(address: &str, args: &[&str]) -> Command {
    let mut command = Command::new(TURSO_STRESS);
    command.args(["client", "--server", address]).args(args);
    // The tests read `info` events in the output of the commands. The
    // environment of the test can have a filter that hides them.
    command.env("RUST_LOG", "info");
    command
}

/// Give an address on which no process listens.
fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}
