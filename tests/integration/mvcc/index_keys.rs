//! The order and the equality of index keys that only the MvStore holds.

use crate::mvcc::test_db::MvccTestDbNoConn;
use turso_core::LimboError;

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
