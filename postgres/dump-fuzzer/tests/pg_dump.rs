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
        String::from_utf8(output.stdout).unwrap()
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
