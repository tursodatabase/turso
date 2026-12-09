//! The definitions that the PostgreSQL frontend stores are read again when the
//! database is opened. An expression that only PostgreSQL has, such as
//! `IS UNKNOWN`, must have the same form after the database is opened again.

use std::sync::Arc;
use turso_core::ast::{Expr, TruthValue};
use turso_core::MAIN_DB_ID;
use turso_pg::{Connection, DatabaseOpts, OpenFlags};

fn open(path: &std::path::Path) -> (Arc<dyn turso_core::IO>, Connection) {
    let (io, db) = turso_pg::open_database(
        path.to_str().unwrap(),
        None,
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    let conn = Connection::connect(&db).unwrap();
    (io, conn)
}

/// The text of the `IS UNKNOWN` and `IS NOT UNKNOWN` tests in `expr`, as
/// the Debug output of the expression shows them.
fn unknown_tests(expr: &impl std::fmt::Debug) -> usize {
    let debug = format!("{expr:?}");
    let unknown = format!("{:?}", TruthValue::Unknown);
    debug.matches(&format!("value: {unknown}")).count()
}

fn assert_unknown_test(what: &str, expr: Option<&Expr>) {
    let expr = expr.unwrap_or_else(|| panic!("{what} has no expression"));
    assert!(
        matches!(
            expr,
            Expr::BooleanTest {
                value: TruthValue::Unknown,
                ..
            }
        ),
        "{what}: {expr:?}"
    );
}

/// A view, an expression index, a partial index and a CHECK constraint
/// that ALTER TABLE adds keep their `IS UNKNOWN` tests when the database is
/// opened again.
#[test]
fn boolean_tests_keep_their_form_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stored-definitions.db");
    {
        let (_io, conn) = open(&path);
        for sql in [
            "CREATE TABLE b (id int4, v boolean)",
            "CREATE VIEW bv AS SELECT id, v IS UNKNOWN AS u FROM b",
            "CREATE INDEX b_e ON b ((v IS UNKNOWN))",
            "CREATE INDEX b_p ON b (id) WHERE v IS UNKNOWN",
            "ALTER TABLE b ADD CONSTRAINT b_c CHECK (v IS NOT UNKNOWN)",
            "INSERT INTO b VALUES (1, true)",
        ] {
            conn.execute(sql).unwrap();
        }
    }

    let (_io, conn) = open(&path);
    let [(public, _)] = conn.inner().dialect().default_namespaces() else {
        panic!("PostgreSQL has one default namespace, public");
    };
    let public = *public;
    conn.inner().with_schema(MAIN_DB_ID, |schema| {
        let view = schema.get_view(public, "bv").unwrap();
        assert_eq!(
            unknown_tests(&view.select_stmt),
            1,
            "{:?}",
            view.select_stmt
        );

        let expression_index = schema.get_index(public, "b", "b_e").unwrap();
        assert_unknown_test(
            "the expression index",
            expression_index.columns[0].expr.as_deref(),
        );

        let partial_index = schema.get_index(public, "b", "b_p").unwrap();
        assert_unknown_test("the partial index", partial_index.where_clause.as_deref());

        let table = schema.get_btree_table(public, "b").unwrap();
        let check = table
            .check_constraints
            .iter()
            .find(|check| check.name.as_deref() == Some("b_c"))
            .unwrap();
        assert_unknown_test("the CHECK constraint", Some(&check.expr));
    });

    // The objects still work.
    let rows = conn
        .inner()
        .prepare("SELECT id, u FROM bv")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(conn.execute("INSERT INTO b VALUES (2, NULL)").is_err());
}

/// The name and the `sql` column of each object of a namespace other than
/// the root one, as sqlite_schema keeps them.
fn stored_sql(conn: &Connection) -> Vec<(String, String)> {
    let rows = conn
        .inner()
        .prepare_sqlite("SELECT name, sql FROM sqlite_schema WHERE sql IS NOT NULL AND name LIKE '__turso_ns%' ORDER BY name")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    rows.into_iter()
        .map(|row| (row[0].to_string(), row[1].to_string()))
        .collect()
}

/// ALTER TABLE ADD COLUMN, ADD CONSTRAINT and DROP COLUMN rebuild the stored
/// PostgreSQL text of a table in a schema other than `public`, and the
/// table, its view and its indexes open again. RENAME works on the objects
/// that the PostgreSQL text defines.
#[test]
fn altered_tables_keep_postgres_text_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("altered-tables.db");
    {
        let (_io, conn) = open(&path);
        for sql in [
            "CREATE SCHEMA s",
            "CREATE TABLE s.b (id int4 PRIMARY KEY, v boolean, w int4 REFERENCES s.b (id))",
            "CREATE VIEW s.bv AS SELECT id, v IS UNKNOWN AS u FROM s.b",
            "CREATE INDEX ON s.b ((v IS UNKNOWN))",
            "CREATE UNIQUE INDEX b_p ON s.b (id) WHERE v IS UNKNOWN",
            "ALTER TABLE s.b ADD CONSTRAINT b_c CHECK (v IS NOT UNKNOWN)",
            "ALTER TABLE s.b ADD COLUMN x int4 DEFAULT 7",
            "ALTER TABLE s.b ADD CHECK (x IS NOT NULL)",
            "ALTER TABLE s.b DROP COLUMN w",
            "INSERT INTO s.b (id, v) VALUES (1, true)",
        ] {
            conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let stored = stored_sql(&conn);
        assert_eq!(stored.len(), 4, "{stored:?}");
        for (name, sql) in &stored {
            assert!(
                sql.starts_with("/* turso_frontend:postgres */ "),
                "{name}: {sql}"
            );
        }
        let (_, table) = stored
            .iter()
            .find(|(name, _)| name.ends_with("_b"))
            .unwrap();
        assert!(table.contains("CHECK (v IS NOT UNKNOWN)"), "{table}");
        assert!(table.contains("x int4 DEFAULT 7"), "{table}");
        assert!(!table.contains(" w "), "{table}");
    }

    {
        let (_io, conn) = open(&path);
        conn.execute("INSERT INTO s.b (id, v) VALUES (2, false)")
            .unwrap();
        assert!(conn
            .execute("INSERT INTO s.b (id, v) VALUES (3, NULL)")
            .is_err());
        assert!(conn
            .execute("INSERT INTO s.b (id, v, x) VALUES (4, true, NULL)")
            .is_err());
        let rows = conn
            .inner()
            .prepare("SELECT id, u FROM s.bv ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows.len(), 2);
        let rows = conn
            .inner()
            .prepare("SELECT x FROM s.b WHERE id = 2")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows[0][0].to_string(), "7");

        conn.execute("ALTER TABLE s.b RENAME COLUMN v TO v2")
            .unwrap();
        conn.execute("ALTER TABLE s.b RENAME TO c").unwrap();
    }

    let (_io, conn) = open(&path);
    let rows = conn
        .inner()
        .prepare("SELECT id, u FROM s.bv ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(conn
        .execute("INSERT INTO s.c (id, v2) VALUES (5, NULL)")
        .is_err());
    conn.execute("INSERT INTO s.c (id, v2) VALUES (5, true)")
        .unwrap();
}

/// A client cannot call the function that gives the text of an altered
/// table. Only the UPDATE of sqlite_schema that ALTER TABLE makes can.
#[test]
fn clients_cannot_call_the_altered_table_function() {
    let dir = tempfile::tempdir().unwrap();
    let (_io, conn) = open(&dir.path().join("internal-function.db"));
    let error = conn
        .execute(
            "SELECT turso_altered_table_sql('/* turso_frontend:postgres */ CREATE TABLE t (a int)', \
             'ALTER TABLE t ADD COLUMN b int', 'CREATE TABLE t (a int)')",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("turso_altered_table_sql"),
        "{error}"
    );
}

/// A view keeps the tables that CREATE VIEW found through the search path,
/// and its PostgreSQL text, when the database is opened again with another
/// search path.
#[test]
fn views_keep_their_tables_and_text_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("view-tables.db");
    {
        let (_io, conn) = open(&path);
        for sql in [
            "CREATE SCHEMA sp",
            "CREATE TABLE sp.t (x boolean)",
            "INSERT INTO sp.t VALUES (true), (NULL)",
            "SET search_path TO sp, public",
            "CREATE VIEW public.v AS WITH c AS (SELECT x FROM t) \
             SELECT t.x FROM t, c WHERE t.x IS NOT DISTINCT FROM c.x AND t.x IS NOT UNKNOWN",
        ] {
            conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }

    let (_io, conn) = open(&path);
    conn.execute("CREATE TABLE public.t (x boolean)").unwrap();
    let [(public, _)] = conn.inner().dialect().default_namespaces() else {
        panic!("PostgreSQL has one default namespace, public");
    };
    let public = *public;
    conn.inner().with_schema(MAIN_DB_ID, |schema| {
        let view = schema.get_view(public, "v").unwrap();
        assert_eq!(
            unknown_tests(&view.select_stmt),
            1,
            "{:?}",
            view.select_stmt
        );
    });
    let rows = conn
        .inner()
        .prepare("SELECT x FROM v")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
}

/// ALTER TABLE binds the sequence that `nextval('name')` names through the
/// search path. The table keeps that sequence when the database is opened
/// again with another search path.
#[test]
fn altered_tables_keep_their_sequences_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("altered-sequences.db");
    {
        let (_io, conn) = open(&path);
        for sql in [
            "CREATE SCHEMA sp",
            "CREATE SEQUENCE sp.q",
            "CREATE TABLE public.t (a int)",
            "SET search_path TO sp, public",
            "ALTER TABLE t ADD COLUMN c int DEFAULT nextval('q')",
            "ALTER TABLE t ADD CONSTRAINT k CHECK (a < currval('q') + 100)",
        ] {
            conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }

    let (_io, conn) = open(&path);
    conn.execute("INSERT INTO t (a) VALUES (1)").unwrap();
    assert!(conn.execute("INSERT INTO t (a) VALUES (200)").is_err());
    let rows = conn
        .inner()
        .prepare("SELECT c FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_string(), "1");
}
