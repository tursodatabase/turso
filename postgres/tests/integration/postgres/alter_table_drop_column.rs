//! Tests of ALTER TABLE ... DROP COLUMN of a column that a PRIMARY KEY, a
//! UNIQUE constraint or an index uses, which a .sqltest file cannot express.
//! These tests use a reopen of the database and MVCC.
//!
//! The other tests are in `conformance/pg-sqltests/table.sqltest`.

use super::cross_schema_foreign_keys::{
    connect_with_foreign_keys, rows, switch_to_mvcc_journal_mode,
};
use super::descriptions::integrity_check;
use crate::common::TempDatabase;
use turso_pg::Connection;

/// The query that lists the constraints of `t`, without its NOT NULL
/// constraints.
const T_CONSTRAINTS: &str = "SELECT conname, contype::text, pg_get_constraintdef(oid)
    FROM pg_constraint
    WHERE conrelid = 't'::regclass AND contype IN ('p', 'u', 'f', 'c')
    ORDER BY conname";

/// The query that lists the indexes of `t`.
const T_INDEXES: &str = "SELECT relname FROM pg_class
    WHERE relkind = 'i' AND oid IN (SELECT indexrelid FROM pg_index WHERE indrelid = 't'::regclass)
    ORDER BY relname";

#[turso_macros::test]
fn keys_dropped_with_a_column_stay_dropped_after_reopen(db: TempDatabase) {
    check_keys_dropped_with_a_column(db, false);
}

#[turso_macros::test]
fn keys_dropped_with_a_column_stay_dropped_after_reopen_in_mvcc(db: TempDatabase) {
    check_keys_dropped_with_a_column(db, true);
}

#[turso_macros::test]
fn integer_primary_key_dropped_with_its_column_stays_dropped_after_reopen(db: TempDatabase) {
    check_integer_primary_key_dropped_with_its_column(db, false);
}

#[turso_macros::test]
fn integer_primary_key_dropped_with_its_column_stays_dropped_after_reopen_in_mvcc(
    db: TempDatabase,
) {
    check_integer_primary_key_dropped_with_its_column(db, true);
}

fn check_keys_dropped_with_a_column(db: TempDatabase, mvcc: bool) {
    // GIVEN: `t` with a text PRIMARY KEY, three UNIQUE constraints and two
    // indexes. DROP COLUMN drops the key, the UNIQUE constraint of b and c,
    // and the index of c. Of the four automatic indexes, the first and the
    // third go away.
    let conn = connect(&db, mvcc);
    conn.execute(
        "CREATE TABLE t (k text PRIMARY KEY, a int UNIQUE, b int, c int, d int,
             CONSTRAINT t_bc UNIQUE (b, c), CONSTRAINT t_d UNIQUE (d));
         CREATE INDEX t_c_idx ON t (c);
         CREATE INDEX t_a_idx ON t (a);
         INSERT INTO t VALUES ('x', 1, 1, 1, 1), ('y', 2, 2, 2, 2);
         ALTER TABLE t DROP COLUMN c;
         ALTER TABLE t DROP COLUMN k;",
    )
    .unwrap();
    let constraints = rows(&conn, T_CONSTRAINTS);
    let indexes = rows(&conn, T_INDEXES);
    conn.close().unwrap();
    drop(conn);

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = connect(&db, mvcc);

    // THEN: the catalog shows only the keys and indexes that stay, and each
    // UNIQUE constraint that stays refuses its own duplicate.
    assert_eq!(constraints, "t_a_key|u|UNIQUE (a) ; t_d|u|UNIQUE (d)");
    assert_eq!(rows(&conn, T_CONSTRAINTS), constraints);
    assert_eq!(indexes, "t_a_idx ; t_a_key ; t_d");
    assert_eq!(rows(&conn, T_INDEXES), indexes);
    for (sql, constraint) in [
        ("INSERT INTO t VALUES (1, 9, 9)", "t_a_key"),
        ("INSERT INTO t VALUES (9, 9, 1)", "t_d"),
    ] {
        let error = conn.execute(sql).unwrap_err();
        assert_eq!(
            (error.sqlstate, error.constraint_name.as_deref()),
            ("23505", Some(constraint)),
            "{sql}: {}",
            error.message
        );
    }
    conn.execute("INSERT INTO t VALUES (3, 1, 3)").unwrap();
    assert_eq!(
        rows(&conn, "SELECT a, b, d FROM t ORDER BY a"),
        "1|1|1 ; 2|2|2 ; 3|1|3"
    );

    // A new UNIQUE constraint gets an automatic index of its own.
    conn.execute("ALTER TABLE t ADD UNIQUE (b)").unwrap_err();
    conn.execute("DELETE FROM t WHERE a = 3").unwrap();
    conn.execute("ALTER TABLE t ADD UNIQUE (b)").unwrap();
    let error = conn.execute("INSERT INTO t VALUES (4, 1, 4)").unwrap_err();
    assert_eq!(error.constraint_name.as_deref(), Some("t_b_key"));
    assert_eq!(integrity_check(&conn), ["ok"]);
}

fn check_integer_primary_key_dropped_with_its_column(db: TempDatabase, mvcc: bool) {
    // GIVEN: `t` whose int PRIMARY KEY is the rowid of the table.
    let conn = connect(&db, mvcc);
    conn.execute(
        "CREATE TABLE t (id int PRIMARY KEY, v text);
         INSERT INTO t VALUES (5, 'a'), (6, 'b');
         ALTER TABLE t DROP COLUMN id;",
    )
    .unwrap();
    conn.close().unwrap();
    drop(conn);

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = connect(&db, mvcc);

    // THEN: the table has no key and no index, and it keeps its rows.
    assert_eq!(rows(&conn, T_CONSTRAINTS), "");
    assert_eq!(rows(&conn, T_INDEXES), "");
    conn.execute("INSERT INTO t VALUES ('a')").unwrap();
    assert_eq!(rows(&conn, "SELECT v FROM t ORDER BY v"), "a ; a ; b");
    assert_eq!(integrity_check(&conn), ["ok"]);
}

fn connect(db: &TempDatabase, mvcc: bool) -> Connection {
    if mvcc {
        switch_to_mvcc_journal_mode(db);
    }
    connect_with_foreign_keys(db)
}
