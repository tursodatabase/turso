//! The order and the equality of index keys that only the MvStore holds.

use super::checkpoint::get_rows;
use crate::mvcc::test_db::MvccTestDbNoConn;
use std::sync::Arc;
use turso_core::{Connection, LimboError, Value};

/// The commit check of a unique index finds the key of a concurrent commit by its indexed
/// columns, for each kind of value, sort order and collation.
#[test]
fn concurrent_inserts_of_equal_unique_keys_conflict() {
    for (index, first, second, conflict) in [
        ("a", "7, 0", "7, 0", true),
        ("a", "7, 0", "8, 0", false),
        ("a", "7, 0", "7.0, 0", true),
        ("a", "7.0, 0", "7, 0", true),
        ("a", "7, 0", "'7', 0", false),
        ("a", "NULL, 0", "NULL, 0", false),
        ("a", "'x', 0", "'X', 0", false),
        ("a COLLATE NOCASE", "'x', 0", "'X', 0", true),
        ("a COLLATE NOCASE DESC", "7, 0", "7.0, 0", true),
        ("a DESC", "7, 0", "7, 0", true),
        ("a DESC", "7, 0", "7.0, 0", true),
        ("a DESC", "7, 0", "6, 0", false),
        ("a DESC", "'x', 0", "'x', 0", true),
        ("a, b", "7, 8", "7, 8", true),
        ("a, b", "7, 8", "7, 9", false),
        ("a, b", "7, NULL", "7, NULL", false),
        ("a DESC, b", "7, 8", "7.0, 8.0", true),
        ("a, b DESC", "'x', 8", "'x', 8.0", true),
        ("a, b COLLATE NOCASE DESC", "7, 'x'", "7, 'X'", true),
    ] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let conn_a = db.connect();
        let conn_b = db.connect();
        conn_a.execute("CREATE TABLE t(a, b)").unwrap();
        conn_a
            .execute(format!("CREATE UNIQUE INDEX t_index ON t({index})"))
            .unwrap();
        // The keys around the keys of the case.
        conn_a
            .execute(
                "INSERT INTO t VALUES (NULL, 1), (-9, 1), (6.5, 1), (7.5, 1), (99, 1),
                 ('a', 1), ('z', 1), (x'07', 1)",
            )
            .unwrap();

        conn_b.execute("BEGIN CONCURRENT").unwrap();
        conn_b
            .execute(format!("INSERT INTO t VALUES ({second})"))
            .unwrap();
        conn_a
            .execute(format!("INSERT INTO t VALUES ({first})"))
            .unwrap();
        let result = conn_b.execute("COMMIT");
        let case = format!("index on {index}, {first} and {second}: {result:?}");
        if conflict {
            assert!(
                matches!(result, Err(LimboError::WriteWriteConflict)),
                "{case}"
            );
        } else {
            assert!(result.is_ok(), "{case}");
        }
    }
}

/// Seeks, inserts, deletes and updates through a unique index keep the order of the index,
/// and a checkpoint writes the keys to the B-tree in that order.
#[test]
fn unique_index_keeps_the_order_of_mixed_keys() {
    for in_transaction in [false, true] {
        for (index, descending, nocase) in [
            ("v", false, false),
            ("v DESC", true, false),
            ("v COLLATE NOCASE", false, true),
            ("v COLLATE NOCASE DESC", true, true),
        ] {
            let db = MvccTestDbNoConn::new_with_random_db();
            let conn = db.connect();
            let collation = if nocase { "NOCASE" } else { "BINARY" };
            conn.execute(format!(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v COLLATE {collation})"
            ))
            .unwrap();
            conn.execute(format!("CREATE UNIQUE INDEX t_v ON t({index})"))
                .unwrap();
            let order = if descending { "v DESC, id" } else { "v, id" };
            let ordered = format!("SELECT id FROM t ORDER BY {order}");
            let case = format!("index on {index}, in a transaction: {in_transaction}");

            if in_transaction {
                conn.execute("BEGIN CONCURRENT").unwrap();
            }
            conn.execute(
                "INSERT INTO t VALUES (1, 5), (2, 1.5), (3, 'b'), (4, 'A'), (5, NULL), (6, NULL),
                 (7, -3), (8, x'01'), (9, 2), (10, 1e18)",
            )
            .unwrap();
            let expected: &[i64] = if descending {
                &[8, 3, 4, 10, 1, 9, 2, 7, 5, 6]
            } else {
                &[5, 6, 7, 2, 9, 1, 10, 4, 3, 8]
            };
            assert_eq!(ids(&conn, &ordered), expected, "{case}");

            for (value, expected) in [
                ("2.0", &[9][..]),
                ("5", &[1]),
                ("3", &[]),
                ("'A'", &[4]),
                ("'a'", if nocase { &[4] } else { &[] }),
                ("x'01'", &[8]),
                ("NULL", &[]),
            ] {
                let sql = format!("SELECT id FROM t WHERE v = {value}");
                assert_eq!(ids(&conn, &sql), expected, "{case}, {sql}");
            }

            conn.execute("INSERT OR IGNORE INTO t VALUES (11, 2.0)")
                .unwrap();
            conn.execute("INSERT OR REPLACE INTO t VALUES (11, 5.0)")
                .unwrap();
            // The index keeps the hidden keys 2 and 5.0 of the rows that this deletes.
            conn.execute("DELETE FROM t WHERE v >= 2 AND v < 100")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (12, 2)").unwrap();
            conn.execute("UPDATE t SET v = v + 1 WHERE v < 3").unwrap();
            if in_transaction {
                conn.execute("COMMIT").unwrap();
            }

            let expected: &[i64] = if descending {
                &[8, 3, 4, 10, 12, 2, 7, 5, 6]
            } else {
                &[5, 6, 7, 2, 12, 10, 4, 3, 8]
            };
            assert_eq!(ids(&conn, &ordered), expected, "{case}");
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            assert_eq!(ids(&conn, &ordered), expected, "{case}, after a checkpoint");
            assert_eq!(
                get_rows(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok")]],
                "{case}"
            );
        }
    }
}

/// A `DELETE` that scans an index seeks each key that it deletes. The scan then goes on.
#[test]
fn delete_through_an_index_scan_deletes_every_row_of_the_range() {
    for index in [
        "CREATE UNIQUE INDEX t_v ON t(v)",
        "CREATE UNIQUE INDEX t_v ON t(v DESC)",
        "CREATE INDEX t_v ON t(v)",
        "CREATE INDEX t_v ON t(v DESC)",
    ] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
            .unwrap();
        conn.execute(index).unwrap();
        conn.execute("INSERT INTO t SELECT value, value FROM generate_series(1, 50)")
            .unwrap();
        conn.execute("DELETE FROM t WHERE v > 3").unwrap();
        assert_eq!(
            ids(&conn, "SELECT id FROM t ORDER BY v"),
            [1, 2, 3],
            "{index}"
        );
    }
}

fn ids(conn: &Arc<Connection>, sql: &str) -> Vec<i64> {
    get_rows(conn, sql)
        .into_iter()
        .map(|row| row[0].as_int().unwrap())
        .collect()
}
