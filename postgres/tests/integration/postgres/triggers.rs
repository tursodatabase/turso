//! Triggers that execute a PL/pgSQL function, which `pg_trigger` stores, where
//! the behavior depends on the journal mode, on more than one connection or on
//! the row count of a statement. The SQL behavior that PostgreSQL shares is in
//! `plpgsql/triggers.sqltest`.

use crate::common::TempDatabase;
use std::io::Write;
use turso_core::Value;
use turso_pg::PgConnection;

fn query(conn: &PgConnection, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

/// The name and the number of arguments of each trigger in `pg_trigger`.
fn trigger_rows(conn: &PgConnection) -> Vec<Vec<Value>> {
    query(
        conn,
        "SELECT tgname, tgnargs FROM pg_trigger ORDER BY tgname",
    )
}

/// The number of rows that `sql` changes, which PostgreSQL gives in the
/// command tag, such as `UPDATE 2`.
fn row_count(conn: &PgConnection, sql: &str) -> i64 {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_ignore_rows().unwrap();
    stmt.n_change()
}

/// CREATE TRIGGER and DROP TRIGGER write `pg_trigger` in each journal mode,
/// and the triggers that they leave load again after a reopen. The sqltest
/// runner cannot open a database with MVCC, so this test is in Rust.
#[turso_macros::test(mvcc)]
fn stored_triggers_load_again_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    conn.execute(
        "CREATE FUNCTION keep_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER keep BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION keep_row('x')",
    )
    .unwrap();
    conn.execute("CREATE TRIGGER skip BEFORE DELETE ON t FOR EACH ROW EXECUTE FUNCTION keep_row()")
        .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        trigger_rows(&conn),
        vec![
            vec![Value::build_text("keep"), Value::from_i64(1)],
            vec![Value::build_text("skip"), Value::from_i64(0)],
        ]
    );
    // The triggers run. keep returns NEW, so the INSERT keeps its row. skip
    // also returns NEW, which is NULL in a DELETE trigger, so the DELETE
    // skips the row.
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("DELETE FROM t").unwrap();
    assert_eq!(query(&conn, "SELECT a FROM t"), [[Value::from_i64(1)]]);
    conn.execute("DROP TRIGGER keep ON t").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        trigger_rows(&conn),
        vec![vec![Value::build_text("skip"), Value::from_i64(0)]]
    );
}

/// Runs on a database in the MVCC journal mode too.
#[turso_macros::test(mvcc)]
fn a_statement_does_not_count_the_rows_that_a_trigger_skips(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int)",
        "INSERT INTO t VALUES (1), (2)",
        "CREATE FUNCTION keep_new() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE FUNCTION keep_old() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END $$",
        "CREATE FUNCTION skip_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        // NEW is NULL in a DELETE trigger, so the DELETE skips each row.
        "CREATE TRIGGER t_delete BEFORE DELETE ON t FOR EACH ROW EXECUTE FUNCTION keep_new()",
        "CREATE TRIGGER t_update BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION skip_row()",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(row_count(&conn, "UPDATE t SET a = a + 10"), 0);
    assert_eq!(row_count(&conn, "DELETE FROM t"), 0);

    // COPY counts only the rows that it inserts.
    conn.execute("CREATE TABLE c (a int)").unwrap();
    conn.execute(
        "CREATE TRIGGER c_insert BEFORE INSERT ON c FOR EACH ROW EXECUTE FUNCTION skip_row()",
    )
    .unwrap();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"3\n4\n").unwrap();
    let copy = format!("COPY c FROM '{}'", file.path().display());
    assert_eq!(row_count(&conn, &copy), 0);
    conn.execute("DROP TRIGGER c_insert ON c").unwrap();
    assert_eq!(row_count(&conn, &copy), 2);

    // The UPDATE writes the old rows, and counts them.
    conn.execute("DROP TRIGGER t_update ON t").unwrap();
    conn.execute(
        "CREATE TRIGGER t_update BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION keep_old()",
    )
    .unwrap();
    assert_eq!(row_count(&conn, "UPDATE t SET a = a + 10"), 2);
    assert_eq!(
        query(&conn, "SELECT a FROM t ORDER BY a"),
        [[Value::from_i64(1)], [Value::from_i64(2)]]
    );
}

/// Core keeps the compiled body of a trigger for the statement that fires
/// it. CREATE OR REPLACE FUNCTION keeps the trigger and changes the body
/// of its function, and the next statement that fires the trigger must run
/// the new body.
#[test]
fn a_replaced_trigger_function_changes_the_trigger_on_another_connection() {
    let db = TempDatabase::builder().build();
    let writer = db.connect_postgres();
    let reader = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int)",
        "CREATE FUNCTION check_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        "CREATE TRIGGER t_check BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION check_row()",
    ] {
        writer.execute(sql).unwrap();
    }
    assert_eq!(row_count(&reader, "INSERT INTO t VALUES (1)"), 0);
    let mut prepared = reader.prepare("INSERT INTO t VALUES (2)").unwrap();

    writer
        .execute(
            "CREATE OR REPLACE FUNCTION check_row() RETURNS trigger LANGUAGE plpgsql \
             AS $$ BEGIN RETURN NEW; END $$",
        )
        .unwrap();

    // A statement that the reader prepared before the change, and a new
    // statement, run the new body.
    prepared.run_ignore_rows().unwrap();
    assert_eq!(row_count(&reader, "INSERT INTO t VALUES (3)"), 1);
    assert_eq!(
        query(&reader, "SELECT a FROM t ORDER BY a"),
        [[Value::from_i64(2)], [Value::from_i64(3)]]
    );
}
