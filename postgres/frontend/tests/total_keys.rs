//! The keys of an index whose type only a comparison function orders, in a
//! database file that is closed and opened again.

use turso_core::Value;
use turso_pg::{Connection, DatabaseOpts, OpenFlags};

fn open(path: &std::path::Path) -> Connection {
    let (_io, db) = turso_pg::open_database(
        path.to_str().unwrap(),
        None,
        OpenFlags::default(),
        DatabaseOpts::new(),
    )
    .unwrap();
    Connection::connect(&db).unwrap()
}

fn sqlstate(conn: &Connection, sql: &str) -> String {
    conn.execute(sql)
        .expect_err(&format!("statement must fail: {sql}"))
        .sqlstate
        .to_string()
}

fn integers(conn: &Connection, sql: &str) -> Vec<i64> {
    conn.prepare(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .run_collect_rows()
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .into_iter()
        .map(|row| match &row[0] {
            Value::Numeric(turso_core::Numeric::Integer(n)) => *n,
            other => panic!("{sql}: {other:?} is not an integer"),
        })
        .collect()
}

/// A numeric key and a float8 key keep the order and the equality of their
/// comparison functions when the database is opened again. The test runs no
/// checkpoint of its own. The last open reads keys that two earlier opens
/// wrote.
#[test]
fn keys_of_a_comparison_function_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("total-keys.db");
    {
        let conn = open(&path);
        conn.execute("CREATE TABLE n (k numeric PRIMARY KEY, v int)")
            .unwrap();
        conn.execute("CREATE TABLE f (k float8 UNIQUE, v int)")
            .unwrap();
        conn.execute("INSERT INTO n VALUES (1.00, 1), ('NaN', 2), (-2.5, 3), (10, 4)")
            .unwrap();
        conn.execute("INSERT INTO f VALUES ('-0', 1), ('NaN', 2), (-2.5, 3), (10, 4)")
            .unwrap();
    }
    for (round, (numeric, float)) in [(5, 6), (7, 8)].into_iter().enumerate() {
        let conn = open(&path);
        for sql in [
            "INSERT INTO n VALUES (1.0, 9)",
            "INSERT INTO n VALUES ('NaN', 9)",
            "INSERT INTO f VALUES (0, 9)",
            "INSERT INTO f VALUES ('NaN', 9)",
        ] {
            assert_eq!(sqlstate(&conn, sql), "23505", "round {round}: {sql}");
        }
        conn.execute(format!("INSERT INTO n VALUES ({numeric}, {numeric})"))
            .unwrap();
        conn.execute(format!("INSERT INTO f VALUES ({float}, {float})"))
            .unwrap();
        let after_one: &[i64] = if round == 0 {
            &[5, 4, 2]
        } else {
            &[5, 7, 4, 2]
        };
        assert_eq!(
            integers(&conn, "SELECT v FROM n WHERE k > 1 ORDER BY k"),
            after_one,
            "round {round}"
        );
        assert_eq!(
            integers(&conn, "SELECT v FROM n WHERE k = 1.000"),
            [1],
            "round {round}"
        );
        let from_zero: &[i64] = if round == 0 {
            &[1, 6, 4, 2]
        } else {
            &[1, 6, 8, 4, 2]
        };
        assert_eq!(
            integers(&conn, "SELECT v FROM f WHERE k >= 0 ORDER BY k"),
            from_zero,
            "round {round}"
        );
        assert_eq!(
            integers(&conn, "SELECT v FROM f ORDER BY k DESC LIMIT 2"),
            [2, 4],
            "round {round}"
        );
    }
}
