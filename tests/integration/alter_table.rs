use turso_core::ast;
use turso_core::namespace::NamespaceId;
use turso_core::schema::view::ViewColumnSchema;
use turso_core::schema::BTreeTable;
use turso_core::schema::Schema;

fn schema_with_tables(create_table_sqls: &[&str]) -> Schema {
    let mut schema = Schema::new();
    for (index, create_table_sql) in create_table_sqls.iter().enumerate() {
        let root_page = i64::try_from(index).expect("test table index should fit in i64") + 2;
        let table = BTreeTable::from_stored_sql(
            &turso_sqlite::SqliteDialect,
            create_table_sql,
            root_page,
            false,
        )
        .expect("test CREATE TABLE should parse");
        schema
            .add_btree_table(NamespaceId::ROOT, std::sync::Arc::new(table))
            .expect("test table should be added to schema");
    }

    schema
}

fn schema_with_table(create_table_sql: &str) -> Schema {
    schema_with_tables(&[create_table_sql])
}

/// A schema with table `t (a)` in the root namespace and table
/// `t (b, c)` in namespace 1.
pub(crate) fn schema_with_a_table_t_in_two_namespaces() -> (Schema, NamespaceId) {
    let mut schema = schema_with_table("CREATE TABLE t (a)");
    let other = NamespaceId::new(1);
    schema.add_namespace(other, "other");
    let table = BTreeTable::from_stored_sql(
        &turso_sqlite::SqliteDialect,
        "CREATE TABLE t (b, c)",
        3,
        false,
    )
    .expect("test CREATE TABLE should parse");
    schema
        .add_btree_table(other, std::sync::Arc::new(table))
        .expect("test table should be added to schema");
    (schema, other)
}

pub(crate) fn select(sql: &str) -> ast::Select {
    let Some(ast::Cmd::Stmt(ast::Stmt::Select(select))) =
        turso_core::dialect::parse_statement(&turso_sqlite::SqliteDialect, sql).unwrap()
    else {
        panic!("expected SELECT: {sql}");
    };
    select
}

pub(crate) fn column_names(columns: &ViewColumnSchema) -> Vec<String> {
    columns
        .flat_columns()
        .unwrap()
        .iter()
        .map(|column| column.name.clone().unwrap())
        .collect()
}

/// Turso cannot create an INSTEAD OF trigger, but a database that sqlite3
/// wrote can have one. The rename binds NEW and OLD of the trigger to the
/// columns of its view, as SQLite does.
#[test]
fn rename_binds_an_instead_of_trigger_of_a_view() {
    use crate::common::{limbo_exec_rows, TempDatabase};
    use rusqlite::types::Value;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("instead-of.db");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE t(a, b);
             CREATE TABLE o(x, z);
             CREATE VIEW v AS SELECT a, b FROM t;
             CREATE TRIGGER tr INSTEAD OF INSERT ON v BEGIN
               INSERT INTO t VALUES (new.a, new.b);
             END;",
        )
        .unwrap();
    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    conn.execute("ALTER TABLE o RENAME TO o2").unwrap();
    conn.execute("ALTER TABLE o2 DROP COLUMN x").unwrap();
    conn.execute("ALTER TABLE t RENAME TO t2").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT sql FROM sqlite_schema WHERE name = 'tr'"),
        vec![vec![Value::Text(
            "CREATE TRIGGER tr INSTEAD OF INSERT ON v BEGIN\n               \
             INSERT INTO \"t2\" VALUES (new.a, new.b);\n             END"
                .into()
        )]]
    );
    // The view now reads c, so new.a names no column of it, as in sqlite3.
    let err = conn
        .execute("ALTER TABLE t2 RENAME COLUMN a TO c")
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "error in trigger tr after rename: no such column: new.a"
    );
}

#[test]
fn failed_drop_column_in_transaction_keeps_the_schema_from_before_it() {
    use crate::common::{limbo_exec_rows, TempDatabase};
    use rusqlite::types::Value;
    let db = TempDatabase::new_empty();
    let conn = db.connect_limbo();
    for sql in [
        "CREATE TABLE t(a, b)",
        "CREATE VIEW v AS SELECT b FROM t",
        "BEGIN",
        "INSERT INTO t VALUES (1, 2)",
    ] {
        conn.execute(sql).unwrap();
    }
    let err = conn.execute("ALTER TABLE t DROP COLUMN b").unwrap_err();
    assert_eq!(
        err.to_string(),
        "error in view v after drop column: no such column: b"
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT a, b FROM t"),
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
    conn.execute("COMMIT").unwrap();
    conn.execute("CREATE TABLE u(x)").unwrap();
    let other = db.connect_limbo();
    assert_eq!(
        limbo_exec_rows(&other, "SELECT b FROM v"),
        vec![vec![Value::Integer(2)]]
    );
    assert_eq!(
        limbo_exec_rows(&other, "SELECT name FROM sqlite_schema ORDER BY name"),
        vec![
            vec![Value::Text("t".into())],
            vec![Value::Text("u".into())],
            vec![Value::Text("v".into())]
        ]
    );
}
