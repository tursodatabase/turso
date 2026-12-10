use std::sync::Arc;
use tempfile::TempDir;
use turso_core::dialect::{Dialect, DialectChecks, DialectTyping};
use turso_core::{
    ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenFlags, PlatformIO, SessionRole, IO,
};
use turso_sqlite::SqliteDialect;

struct CustomTypesDialect;

impl Dialect for CustomTypesDialect {
    fn fires_triggers_in_name_order(&self) -> bool {
        false
    }

    fn trigger_assign_function(&self) -> Option<&'static str> {
        None
    }

    fn ident_rules(&self) -> &'static dyn turso_core::schema::ident::IdentRules {
        turso_core::schema::ident::SqliteIdentRules::get()
    }

    fn is_value_keyword(&self, _word: &str) -> bool {
        false
    }

    fn is_constant_that_cannot_fail(&self, _expr: &turso_core::ast::Expr) -> bool {
        false
    }

    fn resolve_sql_function(
        &self,
        _scope: &turso_core::FunctionScope<'_>,
        _name: &str,
        _argument_count: usize,
    ) -> turso_core::Result<Option<turso_core::SqlFunction>> {
        Ok(None)
    }

    fn is_stable_function(&self, _func: &turso_core::Func) -> bool {
        false
    }

    fn type_of(
        &self,
        expr: &turso_core::ast::Expr,
        typer: &turso_core::dialect::ExprTyper,
    ) -> turso_core::dialect::ExprType {
        turso_sqlite::sqlite_type_of(expr, typer)
    }

    fn name(&self) -> &'static str {
        "custom-types"
    }

    fn parse_internal(
        &self,
        sql: &str,
    ) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn parse_internal_column_definition(
        &self,
        sql: &str,
    ) -> turso_core::Result<turso_core::ast::ColumnDefinition> {
        SqliteDialect.parse_internal_column_definition(sql)
    }

    fn parse_internal_for_rename(
        &self,
        sql: &str,
    ) -> turso_core::Result<Option<turso_core::ast::Cmd>> {
        SqliteDialect.parse_internal_for_rename(sql)
    }

    fn rename_keeps_view_column_names(&self) -> bool {
        SqliteDialect.rename_keeps_view_column_names()
    }

    fn schema_object_broken_by_alter(
        &self,
        object_type: &str,
        name: &str,
        test: turso_core::SchemaTest,
        error: turso_core::LimboError,
    ) -> turso_core::LimboError {
        SqliteDialect.schema_object_broken_by_alter(object_type, name, test, error)
    }

    fn table_sql_as_sqlite(&self, sql: &str) -> turso_core::Result<String> {
        SqliteDialect.table_sql_as_sqlite(sql)
    }

    fn binds_frame_offsets(&self) -> bool {
        SqliteDialect.binds_frame_offsets()
    }

    fn get_internal_dialect(&self) -> Arc<dyn Dialect> {
        Arc::new(SqliteDialect)
    }

    fn checks(&self) -> &dyn DialectChecks {
        &SqliteDialect
    }

    fn typing(&self) -> &dyn DialectTyping {
        &SqliteDialect
    }

    fn parse(&self, sql: &str) -> turso_core::Result<(Option<turso_core::ast::Cmd>, usize)> {
        SqliteDialect.parse_internal(sql)
    }

    fn requires_custom_types(&self) -> bool {
        true
    }
}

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

#[test]
fn a_database_with_custom_types_is_refused() {
    let temp_dir = TempDir::new().unwrap();
    let cases = [
        (
            "array.db",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a integer[]) STRICT",
            "column t.a has a custom type",
        ),
        (
            "created_type.db",
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "the database has a table of custom types",
        ),
    ];
    for (file, sql, expected_error) in cases {
        let path = temp_dir.path().join(file);
        let path = path.to_str().unwrap();
        {
            let db = open(path, DatabaseOpts::new(), Arc::new(CustomTypesDialect)).unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            conn.execute(sql).unwrap();
            conn.close().unwrap();
        }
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

/// `union_value()` takes its union type from the column that it writes. A
/// nested `union_value()` takes the type of the variant, and after it the
/// type of the column applies again.
#[test]
fn union_value_resolves_tags_against_the_written_column() {
    let db = open(
        ":memory:",
        DatabaseOpts::new(),
        Arc::new(CustomTypesDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // In each COALESCE, the second union_value() comes after a nested
    // union_value(). Its tag is a variant of outer_u and not of inner_u.
    for sql in [
        "CREATE TYPE inner_u AS UNION(i INT, t TEXT)",
        "CREATE TYPE outer_u AS UNION(n inner_u, s TEXT)",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a outer_u, b inner_u) STRICT",
        "INSERT INTO t VALUES \
         (1, COALESCE(union_value('n', union_value('t', 'x')), union_value('s', 'y')), \
         union_value('i', 7))",
        "INSERT INTO t VALUES (2, union_value('s', 'y'), union_value('t', 'z'))",
        "UPDATE t SET \
         a = COALESCE(union_value('n', union_value('i', 8)), union_value('s', 'y')), \
         b = union_value('t', 'w') \
         WHERE id = 2",
        "INSERT INTO t VALUES (1, NULL, NULL) ON CONFLICT(id) DO UPDATE SET \
         a = COALESCE(union_value('n', union_value('i', 9)), union_value('s', 'y')), \
         b = union_value('t', 'v')",
    ] {
        conn.execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    let rows = crate::common::limbo_exec_rows(
        &conn,
        "SELECT id, union_tag(a), union_tag(b), union_extract(b, 't') FROM t ORDER BY id",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                rusqlite::types::Value::Integer(1),
                rusqlite::types::Value::Text("n".into()),
                rusqlite::types::Value::Text("t".into()),
                rusqlite::types::Value::Text("v".into()),
            ],
            vec![
                rusqlite::types::Value::Integer(2),
                rusqlite::types::Value::Text("n".into()),
                rusqlite::types::Value::Text("t".into()),
                rusqlite::types::Value::Text("w".into()),
            ],
        ]
    );
}
