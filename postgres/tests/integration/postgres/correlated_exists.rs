//! The planner runs a correlated EXISTS or NOT EXISTS on PostgreSQL types as a join, not as a
//! subquery for each outer row. EXPLAIN does not print PostgreSQL's plan, so these tests read
//! core's plan.

use crate::common::TempDatabase;
use turso_core::Value;
use turso_pg::Connection;

/// The detail column of each row of core's plan of `sql`.
fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.inner().prepare(format!("EXPLAIN {sql}")).unwrap();
    stmt.run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[3].to_string())
        .collect()
}

/// The first column of each row of `sql`.
fn first_column(conn: &Connection, sql: &str) -> Vec<Value> {
    let mut stmt = conn.inner().prepare(sql).unwrap();
    stmt.run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

fn ids(values: &[i64]) -> Vec<Value> {
    values.iter().map(|v| Value::from_i64(*v)).collect()
}

fn connect_with_two_tables() -> (TempDatabase, Connection) {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE ea (id int, i4 int4, t text, c char(3))")
        .unwrap();
    conn.execute("CREATE TABLE eb (id int, i4 int4, i8 int8, t text, c char(3))")
        .unwrap();
    conn.execute(
        "INSERT INTO ea VALUES (1, 1, 'a', 'a'), (2, 2, 'b ', 'b  '), (3, NULL, NULL, NULL), \
         (4, 4, 'D', 'd')",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO eb VALUES (10, 1, 1, 'a', 'a  '), (20, 2, 2, 'b', 'b'), \
         (30, NULL, NULL, NULL, NULL), (40, 5, 5, 'd', 'D')",
    )
    .unwrap();
    (db, conn)
}

/// PostgreSQL 18.7 gives the same rows.
#[test]
fn a_correlated_not_exists_joins_with_a_hash_table() {
    let (_db, conn) = connect_with_two_tables();
    for (condition, expected) in [
        ("eb.i4 = ea.i4", ids(&[3, 4])),
        ("eb.i8 = ea.i4", ids(&[3, 4])),
        ("eb.t = ea.t", ids(&[2, 3, 4])),
        ("eb.c = ea.c", ids(&[3, 4])),
    ] {
        let sql = format!(
            "SELECT id FROM ea WHERE NOT EXISTS (SELECT 1 FROM eb WHERE {condition}) ORDER BY id"
        );
        let plan = plan(&conn, &sql);
        assert!(
            plan.iter().any(|step| step == "HASH JOIN eb"),
            "{sql} must join eb with a hash table: {plan:?}"
        );
        assert_eq!(first_column(&conn, &sql), expected, "{sql}");
    }
}

/// The join of a correlated EXISTS searches a temporary index of eb, which keeps the order of
/// the column's type. PostgreSQL 18.7 gives the same rows.
#[test]
fn a_correlated_exists_searches_a_temporary_index() {
    let (_db, conn) = connect_with_two_tables();
    for (condition, column, expected) in [
        ("eb.i4 = ea.i4", "i4", ids(&[1, 2])),
        ("eb.i8 = ea.i4", "i8", ids(&[1, 2])),
        ("eb.t = ea.t", "t", ids(&[1])),
        ("eb.c = ea.c", "c", ids(&[1, 2])),
    ] {
        let sql = format!(
            "SELECT id FROM ea WHERE EXISTS (SELECT 1 FROM eb WHERE {condition}) ORDER BY id"
        );
        let plan = plan(&conn, &sql);
        assert!(
            plan.iter().any(
                |step| step.starts_with("SEARCH eb USING COVERING INDEX ephemeral_")
                    && step.ends_with(&format!("({column}=?)"))
            ),
            "{sql} must search a temporary index of eb: {plan:?}"
        );
        assert_eq!(first_column(&conn, &sql), expected, "{sql}");
    }
}
