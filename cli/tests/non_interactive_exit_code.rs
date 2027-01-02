use std::io::Write;
use std::process::{Command, Output, Stdio};

// ---------------------------------------------------------------------------
// A. SQL argument mode
// ---------------------------------------------------------------------------

/// A1: Success path returns 0
#[test]
fn sql_argument_returns_exit_code_zero_on_success() {
    let status = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg("select 'one'; select 'two';")
        .status()
        .expect("failed to run tursodb");

    assert_eq!(status.code(), Some(0));
}

/// A2: Parse/prepare failure returns non-zero
#[test]
fn sql_argument_returns_exit_code_one_on_query_failure() {
    let status = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg("select 'one'; select * from t; select 'two';")
        .status()
        .expect("failed to run tursodb");

    assert_eq!(status.code(), Some(1));
}

/// A3: Fail-fast on parse/prepare failure — statements after error do not execute
#[test]
fn sql_argument_stops_execution_after_first_error() {
    let output = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg("select 'one'; select * from t; select 'two';")
        .output()
        .expect("failed to run tursodb");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("one"), "first query should execute");
    assert!(
        !stdout.contains("two"),
        "query after error should not execute"
    );
    assert_eq!(output.status.code(), Some(1));
}

/// A4: Runtime/step failure (constraint violation) returns non-zero
#[test]
fn sql_argument_runtime_error_returns_nonzero() {
    let sql = "create table t(x integer primary key); \
               insert into t values(1); \
               insert into t values(1); \
               select 'after';";
    let status = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg(sql)
        .status()
        .expect("failed to run tursodb");

    assert_eq!(status.code(), Some(1));
}

/// A5: Fail-fast on runtime/step failure — statements after constraint violation do not execute
#[test]
fn sql_argument_runtime_error_stops_execution() {
    let sql = "create table t(x integer primary key); \
               insert into t values(1); \
               insert into t values(1); \
               select 'after';";
    let output = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg(sql)
        .output()
        .expect("failed to run tursodb");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !stdout.contains("after"),
        "query after runtime error should not execute"
    );
    assert_eq!(output.status.code(), Some(1));
}

/// A6: Syntax error returns non-zero
#[test]
fn sql_argument_syntax_error_returns_nonzero() {
    let status = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg("select from;")
        .status()
        .expect("failed to run tursodb");

    assert_eq!(status.code(), Some(1));
}

/// A7: Empty SQL string returns 0
#[test]
fn sql_argument_empty_string_returns_zero() {
    let status = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg("")
        .status()
        .expect("failed to run tursodb");

    assert_eq!(status.code(), Some(0));
}

/// A8: sqlite_dbpage updates require unsafe testing mode
#[test]
fn sqlite_dbpage_update_requires_unsafe_testing() {
    let sql = "create table t(x); update sqlite_dbpage set data = data where pgno = 1; select 'after_update';";
    let output = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .arg(sql)
        .output()
        .expect("failed to run tursodb");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !stdout.contains("after_update"),
        "query after sqlite_dbpage update should not execute without unsafe testing"
    );
    assert_eq!(output.status.code(), Some(1));
}

/// A9: sqlite_dbpage updates succeed with unsafe testing mode
#[test]
fn sqlite_dbpage_update_allows_unsafe_testing() {
    let sql = "create table t(x); update sqlite_dbpage set data = data where pgno = 1; select 'after_update';";
    let output = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg("--unsafe-testing")
        .arg(":memory:")
        .arg(sql)
        .output()
        .expect("failed to run tursodb");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("after_update"),
        "expected query after update to run"
    );
    assert_eq!(output.status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// B. Piped stdin mode
// ---------------------------------------------------------------------------

fn run_cli_with_piped_input(input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to run tursodb");

    child
        .stdin
        .take()
        .expect("piped stdin must be available")
        .write_all(input)
        .expect("failed to write CLI input");

    child.wait_with_output().expect("failed to wait")
}

/// B8: Success path returns 0
#[test]
fn piped_stdin_returns_exit_code_zero_on_success() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("failed to run tursodb");

    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"select 1;\n").unwrap();
    drop(stdin);

    let status = child.wait().expect("failed to wait");
    assert_eq!(status.code(), Some(0));
}

/// B9: Parse/prepare failure returns non-zero
#[test]
fn piped_stdin_returns_exit_code_one_on_query_failure() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("failed to run tursodb");

    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"select * from nonexistent;\n").unwrap();
    drop(stdin);

    let status = child.wait().expect("failed to wait");
    assert_eq!(status.code(), Some(1));
}

/// B10: Fail-fast in piped multi-statement failure
#[test]
fn piped_stdin_stops_execution_after_first_error() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("failed to run tursodb");

    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(b"select 'one'; select * from missing; select 'two';\n")
        .unwrap();
    drop(stdin);

    let output = child.wait_with_output().expect("failed to wait");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("one"), "first query should execute");
    assert!(
        !stdout.contains("two"),
        "query after error should not execute"
    );
    assert_eq!(output.status.code(), Some(1));
}

/// B11: Runtime/step failure in piped mode returns non-zero
#[test]
fn piped_stdin_runtime_error_returns_nonzero() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("failed to run tursodb");

    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(
            b"create table t(x integer primary key);\n\
              insert into t values(1);\n\
              insert into t values(1);\n",
        )
        .unwrap();
    drop(stdin);

    let status = child.wait().expect("failed to wait");
    assert_eq!(status.code(), Some(1));
}

/// C1: .read handles multi-line CREATE TRIGGER correctly
#[test]
fn dot_read_handles_trigger_statements() {
    let sql = "\
CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT);\n\
CREATE TABLE log(msg TEXT);\n\
CREATE TRIGGER tr1 AFTER INSERT ON t BEGIN\n\
    INSERT INTO log VALUES ('inserted ' || NEW.val);\n\
END;\n\
INSERT INTO t VALUES (1, 'hello');\n\
SELECT msg FROM log;\n";

    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-read-trigger-")
        .tempdir()
        .expect("failed to create temp dir");
    let sql_path = temp_dir.path().join("trigger.sql");
    std::fs::write(&sql_path, sql).expect("failed to write sql file");

    let script = format!(".read \"{}\"\n", sql_path.display());
    let output = run_cli_with_piped_input(script.as_bytes());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !stderr.contains("incomplete input"),
        "trigger should not produce parse errors, stderr: {stderr}"
    );
    assert!(
        !stderr.contains("no such column"),
        "NEW.val should be resolved inside trigger, stderr: {stderr}"
    );
    assert!(
        stdout.contains("inserted hello"),
        "trigger should fire and insert into log, stdout: {stdout}"
    );
}

#[test]
fn dot_read_handles_quoted_path_with_spaces() {
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-read-")
        .tempdir()
        .expect("failed to create temp dir");
    let sql_path = temp_dir.path().join("input with spaces.sql");
    std::fs::write(&sql_path, "SELECT 'read succeeded';\n").expect("failed to write sql file");

    let script = format!(".read \"{}\"\n", sql_path.display());
    let output = run_cli_with_piped_input(script.as_bytes());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(0), "stderr: {stderr}");
    assert!(stdout.contains("read succeeded"), "stdout: {stdout}");
}

#[test]
fn dot_open_handles_quoted_path_with_spaces() {
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-open-")
        .tempdir()
        .expect("failed to create temp dir");
    let db_path = temp_dir.path().join("database with spaces.db");

    let script = format!(
        ".open \"{}\"\nCREATE TABLE t(value TEXT);\nINSERT INTO t VALUES ('open succeeded');\nSELECT value FROM t;\n",
        db_path.display()
    );
    let output = run_cli_with_piped_input(script.as_bytes());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(0), "stderr: {stderr}");
    assert!(stdout.contains("open succeeded"), "stdout: {stdout}");
}

/// `.open` releases the current database before it opens the new one. A
/// read-only shell can then open the same file read-write and write to it,
/// as in sqlite3.
#[test]
fn dot_open_reopens_a_read_only_database_read_write() {
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-open-")
        .tempdir()
        .expect("failed to create temp dir");
    let db_path = temp_dir.path().join("reopen.db");
    let setup = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(&db_path)
        .arg("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
        .output()
        .expect("failed to run tursodb");
    assert_eq!(setup.status.code(), Some(0), "{setup:?}");

    let script = format!(
        ".open \"{}\"\nINSERT INTO t VALUES (2);\nSELECT 'rows=' || count(*) FROM t;\n",
        db_path.display()
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg("--readonly")
        .arg(&db_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to run tursodb");
    child
        .stdin
        .take()
        .expect("piped stdin must be available")
        .write_all(script.as_bytes())
        .expect("failed to write CLI input");
    let output = child.wait_with_output().expect("failed to wait");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        stdout.contains("rows=2"),
        "stdout: {stdout}\nstderr: {stderr}"
    );
}

/// `.open` reads a database URI the same way as the database argument of
/// tursodb: the query selects the cipher and the key, and it is not a part
/// of the file name. In the `path?key=value` form, a `#` or `%` before the
/// query is a part of the file name.
#[test]
fn dot_open_applies_encryption_uri_parameters() {
    let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
    let query = format!("cipher=aegis256&hexkey={hexkey}");
    let marker = "plaintext-marker";
    // The name that .open gets before the query, the file that .open must
    // create, and the path of that file in a `file:` URI.
    for (name, file_name, uri_path) in [
        ("file:secret.db", "secret.db", "secret.db"),
        ("secret.db", "secret.db", "secret.db"),
        ("notes#2.db", "notes#2.db", "notes%232.db"),
        ("100%41.db", "100%41.db", "100%2541.db"),
    ] {
        let name = format!("{name}?{query}");
        let temp_dir = tempfile::Builder::new()
            .prefix("turso-dot-open-uri-")
            .tempdir()
            .expect("failed to create temp dir");
        let dir = temp_dir.path();

        let script = format!(
            ".open \"{name}\"\nCREATE TABLE t(v TEXT);\nINSERT INTO t VALUES ('{marker}');\n"
        );
        let output = run_cli_in_dir(dir, &["--experimental-encryption"], &script);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{name}: stdout: {stdout} stderr: {stderr}"
        );

        let file_names: Vec<String> = std::fs::read_dir(dir)
            .expect("failed to list temp dir")
            .map(|entry| {
                let entry = entry.expect("failed to read dir entry");
                entry.file_name().to_string_lossy().into_owned()
            })
            .collect();
        assert!(
            file_names
                .iter()
                .all(|file_name| !file_name.contains("hexkey")),
            "{name}: a file name holds the URI query and the key: {file_names:?}"
        );
        for file_name in &file_names {
            let contents = std::fs::read(dir.join(file_name)).expect("failed to read file");
            assert!(
                !contents
                    .windows(marker.len())
                    .any(|window| window == marker.as_bytes()),
                "{name}: {file_name} holds the row in plaintext"
            );
        }
        let db = std::fs::read(dir.join(file_name))
            .unwrap_or_else(|e| panic!("{name}: failed to read {file_name}: {e}: {file_names:?}"));
        assert!(
            db.len() >= 16 && &db[..16] != b"SQLite format 3\0",
            "{name}: {file_name} does not start with an encrypted header"
        );

        let uri = format!("file:{uri_path}?{query}");
        let output = run_cli_in_dir(
            dir,
            &[
                "--experimental-encryption",
                "-m",
                "list",
                &uri,
                "SELECT v FROM t;",
            ],
            "",
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stdout.lines().collect::<Vec<_>>(),
            vec![marker],
            "{name}: stderr: {stderr}"
        );
    }
}

/// `.open` reports a URI with incorrect encryption parameters, and it does
/// not create a file.
#[test]
fn dot_open_reports_invalid_encryption_uri() {
    let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
    for (args, name, error) in [
        (
            &["--experimental-encryption", "-m", "list"][..],
            "file:secret.db?cipher=aegis256".to_string(),
            "hexkey is required when cipher is provided",
        ),
        (
            &["-m", "list"][..],
            format!("file:secret.db?cipher=aegis256&hexkey={hexkey}"),
            "encryption is an opt in feature",
        ),
    ] {
        let temp_dir = tempfile::Builder::new()
            .prefix("turso-dot-open-bad-uri-")
            .tempdir()
            .expect("failed to create temp dir");
        let dir = temp_dir.path();

        let output = run_cli_in_dir(dir, args, &format!(".open \"{name}\"\n"));
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stdout.lines().any(|line| line == error),
            "{name}: stdout: {stdout} stderr: {stderr}"
        );
        let entries: Vec<_> = std::fs::read_dir(dir)
            .expect("failed to list temp dir")
            .collect();
        assert!(entries.is_empty(), "{name}: .open created {entries:?}");
    }
}

/// `.open` does not accept a VFS argument together with a URI. The shell
/// keeps the database that is open, and no file is created.
#[test]
fn dot_open_rejects_vfs_argument_with_database_uri() {
    let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-open-uri-vfs-")
        .tempdir()
        .expect("failed to create temp dir");
    let dir = temp_dir.path();

    let script = format!(
        ".open \"file:secret.db?cipher=aegis256&hexkey={hexkey}\" syscall\nSELECT 'still open';\n"
    );
    let output = run_cli_in_dir(dir, &["--experimental-encryption", "-m", "list"], &script);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        vec![
            "a VFS argument cannot be used with a database URI",
            "still open"
        ],
        "stderr: {stderr}"
    );
    let entries: Vec<_> = std::fs::read_dir(dir)
        .expect("failed to list temp dir")
        .collect();
    assert!(entries.is_empty(), ".open created {entries:?}");
}

/// `.open` with a VFS argument opens a plain path with that VFS.
#[test]
fn dot_open_with_vfs_argument_opens_plain_path() {
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-open-vfs-")
        .tempdir()
        .expect("failed to create temp dir");
    let dir = temp_dir.path();

    let script = ".open plain.db memory\nCREATE TABLE t(v TEXT);\nINSERT INTO t VALUES ('memory vfs');\nSELECT v FROM t;\n";
    let output = run_cli_in_dir(dir, &["-m", "list"], script);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        vec!["memory vfs"],
        "stderr: {stderr}"
    );
    let entries: Vec<_> = std::fs::read_dir(dir)
        .expect("failed to list temp dir")
        .collect();
    assert!(entries.is_empty(), "the memory VFS created {entries:?}");
}

/// `.clone` reads a database URI as `.open` does: the query selects the
/// cipher and the key of the copy, and it is not a part of the file name.
#[test]
fn dot_clone_applies_encryption_uri_parameters() {
    let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
    let query = format!("cipher=aegis256&hexkey={hexkey}");
    let marker = "plaintext-marker";
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-clone-uri-")
        .tempdir()
        .expect("failed to create temp dir");
    let dir = temp_dir.path();

    // The name that .clone gets, and the file that .clone must create.
    let clones = [
        (format!("file:c.db?{query}"), "c.db"),
        (format!("c2.db?{query}"), "c2.db"),
    ];
    let mut script = format!(
        ".open \"file:s.db?{query}\"\nCREATE TABLE t(v TEXT);\nINSERT INTO t VALUES ('{marker}');\n"
    );
    for (name, _) in &clones {
        script.push_str(&format!(".clone \"{name}\"\n"));
    }
    let output = run_cli_in_dir(dir, &["--experimental-encryption"], &script);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(0),
        "stdout: {stdout} stderr: {stderr}"
    );
    assert!(
        !stdout.contains(hexkey) && !stderr.contains(hexkey),
        "a message shows the key: stdout: {stdout} stderr: {stderr}"
    );

    let file_names = file_names(dir);
    assert!(
        file_names
            .iter()
            .all(|file_name| !file_name.contains("hexkey")),
        "a file name holds the URI query and the key: {file_names:?}"
    );
    for file_name in &file_names {
        let contents = std::fs::read(dir.join(file_name)).expect("failed to read file");
        assert!(
            !contents
                .windows(marker.len())
                .any(|window| window == marker.as_bytes()),
            "{file_name} holds the row in plaintext"
        );
    }
    for (_, file_name) in &clones {
        let db = std::fs::read(dir.join(file_name))
            .unwrap_or_else(|e| panic!("failed to read {file_name}: {e}: {file_names:?}"));
        assert!(
            db.len() >= 16 && &db[..16] != b"SQLite format 3\0",
            "{file_name} does not start with an encrypted header"
        );

        let uri = format!("file:{file_name}?{query}");
        let output = run_cli_in_dir(
            dir,
            &[
                "--experimental-encryption",
                "-m",
                "list",
                &uri,
                "SELECT v FROM t;",
            ],
            "",
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stdout.lines().collect::<Vec<_>>(),
            vec![marker],
            "{file_name}: stderr: {stderr}"
        );
    }
}

/// `.clone` does not write into an existing database. For a URI, it checks
/// the file that the URI names before it opens the URI, because an open can
/// change an existing database: an open for writing changes a database in
/// rollback journal mode to WAL mode.
#[test]
fn dot_clone_refuses_existing_database_named_by_uri() {
    let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-clone-existing-")
        .tempdir()
        .expect("failed to create temp dir");
    let dir = temp_dir.path();

    let output = run_cli_in_dir(
        dir,
        &["dest.db"],
        "CREATE TABLE t(v TEXT);\nINSERT INTO t VALUES ('existing');\n",
    );
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    // Put the database in rollback journal mode: set the file format
    // version bytes 18 and 19 of the header to 1, and remove the empty WAL
    // file. An open for writing sets these bytes to 2 and creates a WAL file.
    let _ = std::fs::remove_file(dir.join("dest.db-wal"));
    let mut db = std::fs::read(dir.join("dest.db")).expect("failed to read dest.db");
    db[18] = 1;
    db[19] = 1;
    std::fs::write(dir.join("dest.db"), &db).expect("failed to write dest.db");

    let names = [
        format!("file:dest.db?cipher=aegis256&hexkey={hexkey}"),
        format!("dest.db?cipher=aegis256&hexkey={hexkey}"),
        "file:dest.db".to_string(),
        "dest.db?mode=rwc".to_string(),
        "dest.db".to_string(),
    ];
    let script: String = names
        .iter()
        .map(|name| format!(".clone \"{name}\"\n"))
        .collect();
    let output = run_cli_in_dir(dir, &["--experimental-encryption", "-m", "list"], &script);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        vec!["Refusing to overwrite existing file: dest.db"; names.len()],
        "stderr: {stderr}"
    );
    assert_eq!(file_names(dir), vec!["dest.db"]);
    assert!(
        std::fs::read(dir.join("dest.db")).expect("failed to read dest.db") == db,
        "the existing database changed"
    );
}

/// `.clone` reports a URI with incorrect encryption parameters. The open can
/// leave empty files, but no file name comes from the parameters, and no
/// message shows the key.
#[test]
fn dot_clone_reports_invalid_encryption_uri() {
    let hexkey = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
    for (args, name, error) in [
        (
            &["--experimental-encryption", "-m", "list"][..],
            "file:c.db?cipher=aegis256".to_string(),
            "hexkey is required when cipher is provided",
        ),
        (
            // The open can create the database file before it reads the key.
            &["--experimental-encryption", "-m", "list"][..],
            "c.db?cipher=aegis256&hexkey=zz".to_string(),
            "Invalid hex string: Invalid character 'z' at position 0",
        ),
        (
            // The open can create the database file and the WAL file before
            // it reads `modeof`.
            &["-m", "list"][..],
            "file:c.db?modeof=missing.db".to_string(),
            "I/O error (metadata): entity not found",
        ),
        (
            &["-m", "list"][..],
            format!("file:c.db?cipher=aegis256&hexkey={hexkey}"),
            "encryption is an opt in feature",
        ),
    ] {
        let temp_dir = tempfile::Builder::new()
            .prefix("turso-dot-clone-bad-uri-")
            .tempdir()
            .expect("failed to create temp dir");
        let dir = temp_dir.path();

        let output = run_cli_in_dir(dir, args, &format!(".clone \"{name}\"\n"));
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stdout.lines().collect::<Vec<_>>(),
            vec![error],
            "{name}: stderr: {stderr}"
        );
        assert!(!stderr.contains(hexkey), "{name}: stderr shows the key");
        for file in file_names(dir) {
            assert!(
                !file.contains(['?', '=']) && !file.contains("cipher") && !file.contains("hexkey"),
                "{name}: file name {file} comes from the parameters"
            );
            let len = std::fs::metadata(dir.join(&file)).unwrap().len();
            assert_eq!(len, 0, "{name}: {file} is not empty");
        }
    }
}

/// `.clone` does not delete a file after an error. An empty WAL file that was
/// there before, and a symlink to a database file, stay.
#[test]
fn dot_clone_keeps_existing_files_after_an_error() {
    // An existing empty WAL file and no database file.
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-clone-keep-wal-")
        .tempdir()
        .expect("failed to create temp dir");
    let dir = temp_dir.path();
    std::fs::write(dir.join("c.db-wal"), b"").unwrap();
    let output = run_cli_in_dir(
        dir,
        &["--experimental-encryption", "-m", "list"],
        ".clone \"file:c.db?cipher=aegis256\"\n",
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        vec!["hexkey is required when cipher is provided"],
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(dir.join("c.db-wal").exists(), ".clone deleted c.db-wal");

    // A dangling symlink as the database file.
    #[cfg(unix)]
    {
        let temp_dir = tempfile::Builder::new()
            .prefix("turso-dot-clone-keep-link-")
            .tempdir()
            .expect("failed to create temp dir");
        let dir = temp_dir.path();
        std::os::unix::fs::symlink("target.db", dir.join("c.db")).unwrap();
        let output = run_cli_in_dir(
            dir,
            &["--experimental-encryption", "-m", "list"],
            ".clone \"file:c.db?cipher=aegis256&hexkey=zz\"\n",
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            stdout.lines().collect::<Vec<_>>(),
            vec!["Invalid hex string: Invalid character 'z' at position 0"],
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            std::fs::symlink_metadata(dir.join("c.db")).is_ok(),
            ".clone deleted the symlink c.db"
        );
    }
}

/// Runs tursodb with `args` in the directory `dir`, writes `input` to its
/// stdin, and waits until it exits.
fn run_cli_in_dir(dir: &std::path::Path, args: &[&str], input: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to run tursodb");

    child
        .stdin
        .take()
        .expect("piped stdin must be available")
        .write_all(input.as_bytes())
        .expect("failed to write CLI input");

    child.wait_with_output().expect("failed to wait")
}

/// Returns the names of the files in the directory `dir`, sorted.
fn file_names(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("failed to list temp dir")
        .map(|entry| {
            let entry = entry.expect("failed to read dir entry");
            entry.file_name().to_string_lossy().into_owned()
        })
        .collect();
    names.sort();
    names
}

#[test]
fn dot_import_handles_quoted_csv_path_with_spaces() {
    let temp_dir = tempfile::Builder::new()
        .prefix("turso-dot-import-")
        .tempdir()
        .expect("failed to create temp dir");
    let csv_path = temp_dir.path().join("people data.csv");
    std::fs::write(&csv_path, "name\nAda\n").expect("failed to write csv file");

    let script = format!(
        ".import \"{}\" people\nSELECT name FROM people;\n",
        csv_path.display()
    );
    let output = run_cli_with_piped_input(script.as_bytes());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(0), "stderr: {stderr}");
    assert!(
        stdout.contains("Ada"),
        "imported row should be queryable, stdout: {stdout}"
    );
}

/// B12: Empty piped stdin returns 0
#[test]
fn piped_stdin_empty_returns_zero() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_tursodb"))
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("failed to run tursodb");

    // Close stdin immediately — no input
    drop(child.stdin.take());

    let status = child.wait().expect("failed to wait");
    assert_eq!(status.code(), Some(0));
}
