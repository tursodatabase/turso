//! Triggers that execute a PL/pgSQL function, which `pg_trigger` stores.

use crate::common::TempDatabase;
use turso_core::Value;
use turso_pg::PgConnection;

/// The name and the number of arguments of each trigger in `pg_trigger`.
fn trigger_rows(conn: &PgConnection) -> Vec<Vec<Value>> {
    conn.prepare("SELECT tgname, tgnargs FROM pg_trigger ORDER BY tgname")
        .unwrap()
        .run_collect_rows()
        .unwrap()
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
    // tursopg cannot run a trigger function yet.
    let error = conn
        .execute("INSERT INTO t VALUES (1)")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("cannot run a trigger function yet"),
        "{error}"
    );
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
