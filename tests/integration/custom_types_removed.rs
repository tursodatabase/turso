use std::sync::Arc;
use tempfile::TempDir;
use turso_core::dialect::Dialect;
use turso_core::{
    ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenFlags, PlatformIO, SessionRole, IO,
};
use turso_sqlite::SqliteDialect;

fn open(
    path: &str,
    opts: DatabaseOpts,
    dialect: Arc<dyn Dialect>,
) -> turso_core::Result<Arc<Database>> {
    let io: Arc<dyn IO> = if path == ":memory:" {
        Arc::new(MemoryIO::new())
    } else {
        Arc::new(PlatformIO::new().unwrap())
    };
    Database::open_file_with_flags(io, path, OpenFlags::default(), opts, None, dialect)
}

fn error_of(result: turso_core::Result<impl Sized>) -> String {
    result.err().expect("expected an error").to_string()
}

#[test]
fn the_custom_types_flag_is_refused() {
    let error = error_of(open(
        ":memory:",
        DatabaseOpts::new().with_custom_types(true),
        Arc::new(SqliteDialect),
    ));
    assert!(error.contains("custom types were removed"), "{error}");
}

#[test]
fn custom_type_features_are_refused() {
    let db = open(":memory:", DatabaseOpts::new(), Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad', 'ok')",
        "CREATE TYPE point AS STRUCT(x INT, y INT)",
        "CREATE TYPE id AS UNION(a INT, b TEXT)",
        "CREATE DOMAIN positive AS integer CHECK (value > 0)",
        "DROP TYPE mood",
        "DROP DOMAIN positive",
        "CREATE TABLE t(a INTEGER[]) STRICT",
        "SELECT ARRAY[1, 2]",
        "SELECT array_length(ARRAY[1, 2])",
    ] {
        let error = error_of(conn.execute(sql));
        assert!(
            error.contains("not supported in SQLite mode"),
            "{sql}: {error}"
        );
    }
    let statement = conn.prepare("SELECT 1").unwrap();
    let error = error_of(statement.get_column_type_info(0));
    assert!(error.contains("not supported in SQLite mode"), "{error}");
}

#[test]
fn the_base_syntax_of_create_type_is_a_syntax_error() {
    let db = open(":memory:", DatabaseOpts::new(), Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let error = error_of(conn.execute("CREATE TYPE cents BASE integer ENCODE value * 100"));
    assert!(error.contains("after the type name"), "{error}");
}

/// A database that an older version of Turso wrote with custom types is
/// refused at open. The fixtures were written by Turso 0.9.0-pre.10, with
/// custom types turned on by a test dialect: `array` with `CREATE TABLE
/// t(id INTEGER PRIMARY KEY, a integer[]) STRICT`, and `created_type` with
/// `CREATE TYPE mood AS ENUM ('sad', 'ok')`.
#[test]
fn a_database_with_custom_types_is_refused() {
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("integration/custom_types_compat/fixtures");
    let temp_dir = TempDir::new().unwrap();
    let cases = [
        (
            "custom_types_array_v0.9.0-pre.10.db",
            "column t.a has a custom type",
        ),
        (
            "custom_types_created_type_v0.9.0-pre.10.db",
            "the database has a table of custom types",
        ),
    ];
    for (file, expected_error) in cases {
        let path = temp_dir.path().join(file);
        std::fs::copy(fixtures.join(file), &path).unwrap();
        let path = path.to_str().unwrap();
        let error = error_of(
            open(path, DatabaseOpts::new(), Arc::new(SqliteDialect))
                .and_then(|db| db.connect(ConnectOpts::new(SessionRole::Superuser)))
                .and_then(|conn| conn.execute("SELECT 1")),
        );
        assert!(error.contains(expected_error), "{file}: {error}");
        assert!(
            error
                .contains("older version of Turso that supports custom types, and export the data"),
            "{file}: {error}"
        );
    }
}
