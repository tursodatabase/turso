use std::{
    fs::{self, File},
    path::PathBuf,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

struct Server {
    child: Child,
    port: u16,
    _directory: tempfile::TempDir,
}

impl Server {
    fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let log_path = directory.path().join("server.log");
        let log = File::create(&log_path).unwrap();
        let child = Command::new(tool("TURSOPG_BINARY", "target/debug/tursopg"))
            .arg("--server")
            .arg("127.0.0.1:0")
            .arg(directory.path().join("turso.db"))
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let mut server = Self {
            child,
            port: 0,
            _directory: directory,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let log = fs::read_to_string(&log_path).unwrap();
            if let Some((_, rest)) = log.split_once("PostgreSQL server listening on 127.0.0.1:") {
                let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
                server.port = digits.parse().unwrap();
                return server;
            }
            assert!(server.child.try_wait().unwrap().is_none(), "tursopg exited");
            assert!(Instant::now() < deadline, "tursopg startup timed out");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn dsn(&self) -> String {
        format!(
            "postgresql://turso@127.0.0.1:{}/main?sslmode=disable",
            self.port
        )
    }

    fn execute(&self, sql: &str) {
        let output = Command::new(tool("PSQL", "psql"))
            .args([
                "-X",
                "--no-password",
                "--set",
                "ON_ERROR_STOP=1",
                "--dbname",
            ])
            .arg(self.dsn())
            .args(["--command", sql])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "psql failed for {sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn dump(&self) -> String {
        let output = Command::new(tool("PG_DUMP", "pg_dump"))
            .args(["--no-password", "--no-owner", "--dbname"])
            .arg(self.dsn())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "pg_dump failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let dump = String::from_utf8(output.stdout).unwrap();
        assert!(
            !dump.contains("__turso"),
            "the dump names an internal object:\n{dump}"
        );
        dump
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn tool(variable: &str, default: &str) -> PathBuf {
    std::env::var_os(variable).map_or_else(
        || {
            let path = PathBuf::from(default);
            if path.starts_with("target") {
                PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("../..")
                    .join(path)
            } else {
                path
            }
        },
        PathBuf::from,
    )
}

fn dump_after(sql: &[&str]) -> String {
    let server = Server::start();
    for statement in sql {
        server.execute(statement);
    }
    server.dump()
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_a_fresh_sequence_that_has_not_been_called() {
    let dump = dump_after(&["CREATE SEQUENCE fresh"]);
    assert!(dump.contains("CREATE SEQUENCE public.fresh"));
    assert!(dump.contains("setval('public.fresh', 1, false)"));
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_the_last_value_of_a_called_sequence() {
    let dump = dump_after(&[
        "CREATE SEQUENCE stepped START 10 INCREMENT 5",
        "SELECT nextval('stepped'), nextval('stepped')",
    ]);
    assert!(dump.contains("setval('public.stepped', 15, true)"));
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_the_last_value_of_a_descending_sequence() {
    let dump = dump_after(&[
        "CREATE SEQUENCE down INCREMENT -3 MINVALUE -100 MAXVALUE 100 START 100",
        "SELECT nextval('down'), nextval('down')",
    ]);
    assert!(dump.contains("setval('public.down', 97, true)"));
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_a_value_that_setval_chose() {
    let dump = dump_after(&[
        "CREATE SEQUENCE chosen",
        "SELECT setval('chosen', 40, false)",
    ]);
    assert!(dump.contains("setval('public.chosen', 40, false)"));
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_of_a_bigserial_table_keeps_every_table_and_the_next_value() {
    let dump = dump_after(&[
        "CREATE TABLE t (id bigserial PRIMARY KEY, title text)",
        "CREATE TABLE other (id integer PRIMARY KEY)",
        "INSERT INTO t (title) VALUES ('a'), ('b')",
    ]);
    assert!(dump.contains("CREATE TABLE public.t "));
    assert!(dump.contains("CREATE TABLE public.other "));
    assert!(dump.contains("setval('public.t_id_seq', 2, true)"));
    assert!(dump.contains("DEFAULT nextval('public.t_id_seq'::regclass)"));
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_of_an_identity_column_keeps_the_next_value() {
    let dump = dump_after(&[
        "CREATE TABLE ident (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text)",
        "INSERT INTO ident (v) VALUES ('x'), ('y'), ('z')",
    ]);
    assert!(dump.contains("setval('public.ident_id_seq', 3, true)"));
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_sequences_of_other_schemas() {
    let dump = dump_after(&[
        "CREATE SCHEMA app",
        "CREATE SEQUENCE app.counter START 7",
        "SELECT nextval('app.counter')",
    ]);
    assert!(dump.contains("setval('app.counter', 7, true)"));
}

fn reference_psql(dsn: &str, database: &str, args: &[&str]) -> String {
    let mut url = url::Url::parse(dsn).unwrap();
    url.set_path(&format!("/{database}"));
    let output = Command::new(tool("PSQL", "psql"))
        .args([
            "-X",
            "-At",
            "--no-password",
            "--set",
            "ON_ERROR_STOP=1",
            "--dbname",
        ])
        .arg(url.as_str())
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "psql {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
#[ignore = "needs tursopg, psql, pg_dump and PG_DSN; run by make test-pgdump"]
fn dump_of_serial_and_sequence_tables_restores_into_postgres() {
    let dsn = std::env::var("PG_DSN").expect("PG_DSN names the PostgreSQL server");
    let server = Server::start();
    for statement in [
        "CREATE TABLE t (id bigserial PRIMARY KEY, title text)",
        "CREATE TABLE other (id integer PRIMARY KEY)",
        "INSERT INTO t (title) VALUES ('a'), ('b')",
        "CREATE TABLE small (id smallserial PRIMARY KEY, n serial)",
        "INSERT INTO small DEFAULT VALUES",
        "CREATE SEQUENCE manual START 5",
        "CREATE TABLE manual_default (id bigint DEFAULT nextval('manual'), w int)",
        "CREATE SCHEMA app",
        "CREATE TABLE app.s (id serial PRIMARY KEY)",
        "CREATE TABLE ident (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text)",
        "INSERT INTO ident (v) VALUES ('x'), ('y')",
    ] {
        server.execute(statement);
    }
    let dump = server.dump();
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("dump.sql");
    fs::write(&file, dump).unwrap();

    let database = format!("restore_{}", std::process::id());
    reference_psql(
        &dsn,
        "postgres",
        &["--command", &format!("CREATE DATABASE \"{database}\"")],
    );
    let restored = std::panic::catch_unwind(|| {
        reference_psql(&dsn, &database, &["--file", file.to_str().unwrap()]);
        reference_psql(
            &dsn,
            &database,
            &[
                "--command",
                "INSERT INTO t (title) VALUES ('c') RETURNING id",
                "--command",
                "INSERT INTO small DEFAULT VALUES RETURNING id, n",
                "--command",
                "INSERT INTO manual_default (w) VALUES (1) RETURNING id",
                "--command",
                "INSERT INTO app.s DEFAULT VALUES RETURNING id",
                "--command",
                "INSERT INTO ident (v) VALUES ('z') RETURNING id",
            ],
        )
    });
    reference_psql(
        &dsn,
        "postgres",
        &[
            "--command",
            &format!("DROP DATABASE \"{database}\" WITH (FORCE)"),
        ],
    );
    let output = restored.unwrap();
    let lines: Vec<_> = output
        .lines()
        .filter(|line| !line.starts_with("INSERT"))
        .collect();
    assert_eq!(lines, ["3", "2|2", "5", "1", "3"]);
}
