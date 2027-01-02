use std::{fs, path::PathBuf, process::Command};
use turso_pg_dump_fuzzer::runner::{psql_command, TursopgServer};

struct Server {
    server: TursopgServer,
    _directory: tempfile::TempDir,
}

impl Server {
    fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let server = TursopgServer::start(
            &tool("TURSOPG_BINARY", "target/debug/tursopg"),
            directory.path(),
        )
        .unwrap();
        Self {
            server,
            _directory: directory,
        }
    }

    fn dsn(&self) -> String {
        self.server.dsn()
    }

    fn execute(&self, sql: &str) {
        let output = psql_command(&tool("PSQL", "psql"), &self.dsn())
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

fn sequence_definition<'a>(dump: &'a str, name: &str) -> &'a str {
    let start = dump
        .find(&format!("CREATE SEQUENCE {name}\n"))
        .unwrap_or_else(|| panic!("the dump has no sequence {name}:\n{dump}"));
    let rest = &dump[start..];
    &rest[..rest.find(';').unwrap()]
}

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_the_type_of_each_sequence() {
    let dump = dump_after(&[
        "CREATE SEQUENCE a_small AS smallint",
        "CREATE SEQUENCE an_integer AS integer",
        "CREATE SEQUENCE a_bigint AS bigint",
        "CREATE SEQUENCE untyped",
        "CREATE SEQUENCE bounded AS smallint MINVALUE 5 MAXVALUE 100 CYCLE",
        "CREATE SEQUENCE small_down AS smallint INCREMENT -1",
        "CREATE TABLE t (a smallserial, b serial, c bigserial)",
    ]);
    for (name, type_line, no_max) in [
        ("public.a_small", Some("AS smallint"), true),
        ("public.an_integer", Some("AS integer"), true),
        ("public.a_bigint", None, true),
        ("public.untyped", None, true),
        ("public.bounded", Some("AS smallint"), false),
        ("public.small_down", Some("AS smallint"), true),
        ("public.t_a_seq", Some("AS smallint"), true),
        ("public.t_b_seq", Some("AS integer"), true),
        ("public.t_c_seq", None, true),
    ] {
        let definition = sequence_definition(&dump, name);
        assert_eq!(
            definition.contains("    AS "),
            type_line.is_some(),
            "{definition}"
        );
        if let Some(type_line) = type_line {
            assert!(
                definition.contains(&format!("    {type_line}\n")),
                "{definition}"
            );
        }
        assert_eq!(definition.contains("NO MAXVALUE"), no_max, "{definition}");
    }
    assert!(sequence_definition(&dump, "public.bounded").contains("MAXVALUE 100"));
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

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_the_default_of_a_domain() {
    let dump = dump_after(&[
        "CREATE DOMAIN seven AS integer DEFAULT 7",
        "CREATE TABLE t (id integer PRIMARY KEY, n seven)",
    ]);
    assert!(dump.contains("CREATE DOMAIN public.seven AS integer DEFAULT 7;"));
    assert!(dump.contains("CREATE TABLE public.t "));
}

fn reference_psql(dsn: &str, database: &str, args: &[&str]) -> String {
    let mut url = url::Url::parse(dsn).unwrap();
    url.set_path(&format!("/{database}"));
    let output = psql_command(&tool("PSQL", "psql"), url.as_str())
        .arg("-At")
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
        "CREATE TABLE cast_default (id bigint DEFAULT nextval('manual'::regclass))",
        "CREATE TABLE currval_default (id bigint DEFAULT currval('manual'))",
        "CREATE TABLE setval_default (id bigint DEFAULT setval('manual', 7))",
        "CREATE TABLE upper_default (id bigint DEFAULT nextval('APP.S_ID_SEQ'))",
        "CREATE TABLE ident (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text)",
        "INSERT INTO ident (v) VALUES ('x'), ('y')",
        "CREATE SEQUENCE typed AS smallint START 32766",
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
                "--command",
                "SELECT sequencename, data_type, max_value FROM pg_sequences \
                 WHERE sequencename IN ('typed', 'small_id_seq', 'small_n_seq', 't_id_seq') \
                 ORDER BY sequencename",
                "--command",
                "SELECT nextval('typed'), nextval('typed')",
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
    assert_eq!(
        lines,
        ["3", "2|2", "5", "1", "3"]
            .into_iter()
            .chain([
                "small_id_seq|smallint|32767",
                "small_n_seq|integer|2147483647",
                "t_id_seq|bigint|9223372036854775807",
                "typed|smallint|32767",
            ])
            .chain(["32766|32767"])
            .collect::<Vec<_>>()
    );
}

const EXTENSION_STATEMENTS: [&str; 4] = [
    "CREATE EXTENSION pgcrypto",
    "CREATE EXTENSION \"uuid-ossp\"",
    "COMMENT ON EXTENSION pgcrypto IS 'a custom comment'",
    "CREATE TABLE t (id uuid DEFAULT uuid_generate_v4(), token bytea DEFAULT gen_random_bytes(4))",
];

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_an_extension_and_not_its_functions() {
    let dump = dump_after(&EXTENSION_STATEMENTS);
    assert!(dump.contains("CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;"));
    assert!(dump.contains("CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\" WITH SCHEMA public;"));
    assert!(dump.contains("COMMENT ON EXTENSION pgcrypto IS 'a custom comment';"));
    assert!(dump.contains("DEFAULT public.gen_random_bytes(4)"));
    assert!(!dump.contains("CREATE FUNCTION"));
}

#[test]
#[ignore = "needs tursopg, psql, pg_dump and PG_DSN; run by make test-pgdump"]
fn dump_of_extensions_restores_into_postgres() {
    let dsn = std::env::var("PG_DSN").expect("PG_DSN names the PostgreSQL server");
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("dump.sql");
    fs::write(&file, dump_after(&EXTENSION_STATEMENTS)).unwrap();

    let database = format!("restore_extensions_{}", std::process::id());
    reference_psql(
        &dsn,
        "postgres",
        &["--command", &format!("CREATE DATABASE \"{database}\"")],
    );
    let restored = std::panic::catch_unwind(|| {
        reference_psql(
            &dsn,
            &database,
            &["--set", "ON_ERROR_STOP=1", "--file", file.to_str().unwrap()],
        );
        reference_psql(
            &dsn,
            &database,
            &[
                "--command",
                "SELECT extname, obj_description(oid, 'pg_extension') FROM pg_extension \
                 WHERE extname <> 'plpgsql' ORDER BY 1",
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
    assert_eq!(
        restored.unwrap().lines().collect::<Vec<_>>(),
        [
            "pgcrypto|a custom comment",
            "uuid-ossp|generate universally unique identifiers (UUIDs)"
        ]
    );
}

const COMPOSITE_STATEMENTS: [&str; 5] = [
    "CREATE TYPE pair AS (a integer, b text)",
    "CREATE TYPE nested AS (p pair, n integer)",
    "CREATE TABLE t (id integer PRIMARY KEY, p pair, n nested, ps pair[])",
    "INSERT INTO t VALUES (1, '(1,x)', '(\"(2,y)\",3)', ARRAY['(4,z)'::pair])",
    "INSERT INTO t VALUES (2, NULL, NULL, NULL)",
];

#[test]
#[ignore = "needs tursopg, psql and pg_dump; run by make test-pgdump"]
fn dump_writes_a_composite_type_before_the_table_that_uses_it() {
    let dump = dump_after(&COMPOSITE_STATEMENTS);
    let position = |text: &str| {
        dump.find(text)
            .unwrap_or_else(|| panic!("the dump has no {text}:\n{dump}"))
    };
    assert!(dump.contains("CREATE TYPE public.pair AS (\n\ta integer,\n\tb text\n);"));
    assert!(position("CREATE TYPE public.pair AS") < position("CREATE TYPE public.nested AS"));
    assert!(position("CREATE TYPE public.nested AS") < position("CREATE TABLE public.t "));
    assert!(!dump.contains("CREATE TABLE public.pair"));
}

#[test]
#[ignore = "needs tursopg, psql, pg_dump and PG_DSN; run by make test-pgdump"]
fn dump_of_composite_types_restores_into_postgres() {
    let dsn = std::env::var("PG_DSN").expect("PG_DSN names the PostgreSQL server");
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("dump.sql");
    fs::write(&file, dump_after(&COMPOSITE_STATEMENTS)).unwrap();

    let database = format!("restore_composite_{}", std::process::id());
    reference_psql(
        &dsn,
        "postgres",
        &["--command", &format!("CREATE DATABASE \"{database}\"")],
    );
    let restored = std::panic::catch_unwind(|| {
        reference_psql(
            &dsn,
            &database,
            &["--set", "ON_ERROR_STOP=1", "--file", file.to_str().unwrap()],
        );
        reference_psql(
            &dsn,
            &database,
            &["--command", "SELECT id, p, n, ps FROM t ORDER BY id"],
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
    assert_eq!(
        restored.unwrap().lines().collect::<Vec<_>>(),
        ["1|(1,x)|(\"(2,y)\",3)|{\"(4,z)\"}", "2|||"]
    );
}
