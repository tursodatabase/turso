//! Opening an MVCC database replays the logical log with the types and schemas that the
//! log's transactions made. Each test leaves statements in the log, then reopens.

use super::cross_schema_foreign_keys::{rows, switch_to_mvcc_journal_mode};
use crate::common::TempDatabase;
use turso_pg::Connection;

#[test]
fn recovery_reads_a_table_of_an_enum_of_the_log() {
    check_reopen(
        &[],
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (id int, m mood DEFAULT 'sad')",
            "INSERT INTO t VALUES (1, 'ok'), (2, 'sad')",
            "INSERT INTO t (id) VALUES (3)",
        ],
        &[(
            "SELECT id, m::text AS label FROM t WHERE m < 'ok' OR id = 1 ORDER BY m, id",
            "2|sad ; 3|sad ; 1|ok",
        )],
        &[],
    );
}

#[test]
fn recovery_reads_a_table_of_a_domain_of_the_log() {
    check_reopen(
        &[],
        &[
            "CREATE DOMAIN pos AS int NOT NULL CHECK (VALUE > 0)",
            "CREATE TABLE t (a pos)",
            "INSERT INTO t VALUES (1), (2)",
        ],
        &[("SELECT a FROM t ORDER BY a", "1 ; 2")],
        &[
            (
                "INSERT INTO t VALUES (0)",
                "23514",
                "value for domain pos violates check constraint \"pos_check\"",
            ),
            (
                "INSERT INTO t VALUES (NULL)",
                "23502",
                "domain pos does not allow null values",
            ),
        ],
    );
}

#[test]
fn recovery_reads_a_table_of_a_type_in_a_schema_of_the_log() {
    check_reopen(
        &[],
        &[
            "CREATE SCHEMA s",
            "CREATE TYPE s.mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE s.t (id int, m s.mood)",
            "INSERT INTO s.t VALUES (1, 'ok')",
        ],
        &[("SELECT id, m::text FROM s.t", "1|ok")],
        &[],
    );
}

/// A log transaction sees the table, also when a later one drops it.
#[test]
fn recovery_reads_a_table_of_a_type_that_the_log_drops_again() {
    check_reopen(
        &[],
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (m mood)",
            "DROP TABLE t",
        ],
        &[("SELECT 'sad'::mood::text", "sad")],
        &[("SELECT * FROM t", "42P01", "relation \"t\" does not exist")],
    );
    check_reopen(
        &[],
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (m mood)",
            "INSERT INTO t VALUES ('ok')",
            "DROP TABLE t",
            "DROP TYPE mood",
            "CREATE TABLE u (a int)",
            "INSERT INTO u VALUES (7)",
        ],
        &[("SELECT a FROM u", "7")],
        &[(
            "SELECT 'sad'::mood",
            "42704",
            "type \"mood\" does not exist",
        )],
    );
}

/// The log drops types that the database file has, and reuses one name for a new type.
#[test]
fn recovery_drops_a_type_of_the_file() {
    check_reopen(
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE DOMAIN pos AS int CHECK (VALUE > 0)",
            "CREATE TABLE t (m mood, a pos)",
            "INSERT INTO t VALUES ('ok', 1)",
        ],
        &[
            "DROP TABLE t",
            "DROP TYPE mood",
            "DROP DOMAIN pos",
            "CREATE TYPE pos AS ENUM ('left', 'right')",
            "CREATE TABLE t (a pos)",
            "INSERT INTO t VALUES ('right')",
        ],
        &[("SELECT a::text FROM t", "right")],
        &[(
            "SELECT 'sad'::mood",
            "42704",
            "type \"mood\" does not exist",
        )],
    );
}

/// The log changes an enum's labels, then makes a table whose default is a new label.
#[test]
fn recovery_reads_the_labels_that_the_log_changes() {
    check_reopen(
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'happy')",
            "CREATE TABLE t (id int, m mood)",
            "INSERT INTO t VALUES (1, 'happy')",
        ],
        &[
            "ALTER TYPE mood ADD VALUE 'ok' BEFORE 'happy'",
            "ALTER TYPE mood RENAME VALUE 'sad' TO 'low'",
            "CREATE TABLE u (id int, m mood DEFAULT 'ok')",
            "INSERT INTO t VALUES (2, 'ok'), (3, 'low')",
            "INSERT INTO u (id) VALUES (1)",
        ],
        &[
            (
                "SELECT id, m::text FROM t WHERE m < 'happy' ORDER BY id",
                "2|ok ; 3|low",
            ),
            ("SELECT id, m::text FROM u", "1|ok"),
        ],
        &[(
            "SELECT 'sad'::mood",
            "22P02",
            "invalid input value for enum mood: \"sad\"",
        )],
    );
}

/// An enum index and unique constraint in the file, more rows in the log. Keys compare with
/// enum_cmp before and after reopen. `meh` has an odd oid, so it reads the sort orders.
#[test]
fn recovery_reads_an_index_on_an_enum_column_of_the_file() {
    check_reopen(
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
            "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'",
            "CREATE TABLE t (id int, m mood)",
            "CREATE INDEX t_m ON t (m)",
            "CREATE TABLE u (m mood UNIQUE)",
            "INSERT INTO t VALUES (1, 'happy'), (2, 'sad'), (3, 'meh')",
            "INSERT INTO u VALUES ('meh'), ('happy')",
        ],
        &[
            "INSERT INTO t VALUES (4, 'ok'), (5, 'meh'), (6, NULL)",
            "INSERT INTO u VALUES ('sad')",
        ],
        ENUM_INDEX_QUERIES,
        ENUM_INDEX_ERRORS,
    );
}

/// As above, with everything only in the log.
#[test]
fn recovery_reads_an_index_on_an_enum_column_of_the_log() {
    check_reopen(
        &[],
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
            "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'",
            "CREATE TABLE t (id int, m mood)",
            "CREATE INDEX t_m ON t (m)",
            "CREATE TABLE u (m mood UNIQUE)",
            "INSERT INTO t VALUES (1, 'happy'), (2, 'sad'), (3, 'meh')",
            "INSERT INTO u VALUES ('meh'), ('happy')",
            "INSERT INTO t VALUES (4, 'ok'), (5, 'meh'), (6, NULL)",
            "INSERT INTO u VALUES ('sad')",
        ],
        ENUM_INDEX_QUERIES,
        ENUM_INDEX_ERRORS,
    );
}

/// The log adds labels to an enum between writes to an index on it, drops the table, adds a
/// label that sorts before an older one and creates the table again.
#[test]
fn recovery_reads_an_index_on_an_enum_that_the_log_adds_labels_to() {
    check_reopen(
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (id int, m mood UNIQUE)",
            "INSERT INTO t VALUES (1, 'ok')",
        ],
        &[
            "INSERT INTO t VALUES (2, 'sad')",
            "ALTER TYPE mood ADD VALUE 'happy'",
            "INSERT INTO t VALUES (3, 'happy')",
            "DELETE FROM t WHERE m = 'ok'",
            "DROP TABLE t",
            "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'",
            "CREATE TABLE t (id int, m mood UNIQUE)",
            "INSERT INTO t VALUES (1, 'happy'), (2, 'ok'), (3, 'meh'), (4, 'sad')",
            "CREATE TABLE u (a int)",
            "DELETE FROM t WHERE m = 'ok'",
        ],
        &[
            ("SELECT id FROM t ORDER BY m", "4 ; 3 ; 1"),
            ("SELECT id FROM t WHERE m > 'sad' ORDER BY m", "3 ; 1"),
        ],
        &[(
            "INSERT INTO t VALUES (9, 'meh')",
            "23505",
            "duplicate key value violates unique constraint \"t_m_key\"",
        )],
    );
}

/// The log puts labels between the labels of keys that the file has. The keys of the log
/// compare with both.
#[test]
fn recovery_reads_index_keys_older_than_a_label_put_between_their_labels() {
    check_reopen(
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'happy')",
            "CREATE TABLE t (id int, m mood)",
            "CREATE INDEX t_m ON t (m)",
            "CREATE TABLE u (m mood UNIQUE)",
            "INSERT INTO t VALUES (1, 'happy'), (2, 'sad')",
            "INSERT INTO u VALUES ('happy')",
        ],
        &[
            "INSERT INTO u VALUES ('sad')",
            "BEGIN",
            "ALTER TYPE mood ADD VALUE 'odd' BEFORE 'sad'",
            "ROLLBACK",
            "BEGIN",
            "ALTER TYPE mood ADD VALUE 'ok' BEFORE 'happy'",
            "COMMIT",
            "INSERT INTO t VALUES (4, 'ok'), (6, NULL)",
            "ALTER TYPE mood ADD VALUE 'meh' AFTER 'sad'",
            "INSERT INTO t VALUES (3, 'meh'), (5, 'meh')",
            "INSERT INTO u VALUES ('meh')",
        ],
        ENUM_INDEX_QUERIES,
        ENUM_INDEX_ERRORS,
    );
}

/// The enum has no label when its index is made, so all labels of its keys are new.
#[test]
fn recovery_reads_an_index_on_an_enum_that_was_made_without_labels() {
    let index = [
        "CREATE TYPE mood AS ENUM ()",
        "CREATE TABLE t (m mood)",
        "CREATE INDEX i ON t (m)",
    ];
    let labels = [
        "ALTER TYPE mood ADD VALUE 'ok'",
        "ALTER TYPE mood ADD VALUE 'sad' BEFORE 'ok'",
        "INSERT INTO t VALUES ('ok'), ('sad')",
        "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'",
        "INSERT INTO t VALUES ('meh')",
    ];
    let queries = [
        (
            "SELECT m::text AS label FROM t ORDER BY m",
            "sad ; meh ; ok",
        ),
        ("SELECT m::text AS label FROM t WHERE m = 'ok'", "ok"),
    ];
    check_reopen(&index, &labels, &queries, &[]);
    check_reopen(&[], &[&index[..], &labels[..]].concat(), &queries, &[]);
}

/// The log has a transaction that gives all labels new sort orders, and one that adds a label
/// after that.
#[test]
fn recovery_reads_index_keys_older_than_new_sort_orders() {
    let labels: Vec<String> = (1..=26)
        .map(|n| format!("ALTER TYPE mood ADD VALUE 'x{n}' AFTER 'a'"))
        .collect();
    let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
    let file = [
        "CREATE TYPE mood AS ENUM ('a', 'b')",
        "CREATE TABLE t (m mood PRIMARY KEY)",
        "INSERT INTO t VALUES ('b')",
    ];
    let log = [
        &["INSERT INTO t VALUES ('a')"],
        &labels[..23],
        &["INSERT INTO t VALUES ('x23'), ('x1')"],
        &labels[23..],
        &["INSERT INTO t VALUES ('x26'), ('x24')"],
    ]
    .concat();
    check_reopen(
        &file,
        &log,
        &[(
            "SELECT m::text AS label FROM t ORDER BY m",
            "a ; x26 ; x24 ; x23 ; x1 ; b",
        )],
        &[],
    );
}

/// The labels are added after the reopen, to an index whose keys come from the file and the log.
#[test]
fn an_index_that_recovery_read_takes_a_label_put_between_the_labels_of_its_keys() {
    let db = TempDatabase::builder().build();
    switch_to_mvcc_journal_mode(&db);
    let conn = db.connect_postgres();
    let run = |conn: &Connection, statements: &[&str]| {
        for sql in statements {
            conn.execute(sql).unwrap();
        }
    };
    run(
        &conn,
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'happy')",
            "CREATE TABLE t (id int, m mood)",
            "CREATE INDEX t_m ON t (m)",
            "INSERT INTO t VALUES (1, 'happy')",
        ],
    );
    conn.inner()
        .checkpoint(turso_core::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    run(&conn, &["INSERT INTO t VALUES (2, 'sad')"]);
    conn.close().unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    run(
        &conn,
        &[
            "ALTER TYPE mood ADD VALUE 'ok' BEFORE 'happy'",
            "INSERT INTO t VALUES (4, 'ok')",
            "ALTER TYPE mood ADD VALUE 'meh' BEFORE 'ok'",
            "INSERT INTO t VALUES (3, 'meh'), (5, 'meh')",
        ],
    );
    for (sql, expected) in ENUM_INDEX_QUERIES
        .iter()
        .filter(|(sql, _)| sql.contains("FROM t"))
    {
        assert_eq!(rows(&conn, sql), *expected, "{sql}");
    }
}

const ENUM_INDEX_QUERIES: &[(&str, &str)] = &[
    (
        "SELECT id, m::text AS label FROM t WHERE m > 'sad' ORDER BY m, id",
        "3|meh ; 5|meh ; 4|ok ; 1|happy",
    ),
    (
        "SELECT id FROM t WHERE m < 'ok' ORDER BY m DESC, id",
        "3 ; 5 ; 2",
    ),
    ("SELECT id FROM t WHERE m = 'meh' ORDER BY id", "3 ; 5"),
    (
        "SELECT m::text AS label FROM u ORDER BY m",
        "sad ; meh ; happy",
    ),
];

const ENUM_INDEX_ERRORS: &[(&str, &str, &str)] = &[
    (
        "INSERT INTO u VALUES ('meh')",
        "23505",
        "duplicate key value violates unique constraint \"u_m_key\"",
    ),
    (
        "INSERT INTO u VALUES ('sad')",
        "23505",
        "duplicate key value violates unique constraint \"u_m_key\"",
    ),
];

/// DROP SCHEMA of a built-in schema writes a tombstone, and CREATE SCHEMA makes a new row.
#[test]
fn recovery_reads_a_table_of_a_public_schema_that_the_log_makes_again() {
    check_reopen(
        &[],
        &[
            "DROP SCHEMA public",
            "CREATE SCHEMA public",
            "CREATE TYPE public.mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE public.t (m public.mood)",
            "INSERT INTO public.t VALUES ('ok')",
        ],
        &[("SELECT m::text FROM public.t", "ok")],
        &[],
    );
}

/// One transaction of the log makes the schema, the types and the table.
#[test]
fn recovery_reads_a_table_of_a_type_of_the_same_transaction() {
    check_reopen(
        &[],
        &[
            "BEGIN",
            "CREATE SCHEMA s",
            "CREATE DOMAIN s.pos AS int CHECK (VALUE > 0)",
            "CREATE TYPE s.mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE s.t (a s.pos, m s.mood)",
            "INSERT INTO s.t VALUES (1, 'ok')",
            "COMMIT",
        ],
        &[("SELECT a, m::text FROM s.t", "1|ok")],
        &[],
    );
}

/// MVCC is on before the frontend makes its tables, so the catalog tables are only in the log.
#[test]
fn recovery_reads_a_table_of_an_enum_when_the_catalog_tables_are_in_the_log() {
    let db = TempDatabase::builder().build();
    {
        let conn = db.connect_limbo();
        conn.pragma_update("journal_mode", "'mvcc'").unwrap();
        conn.close().unwrap();
    }
    let conn = db.connect_postgres();
    conn.inner().disable_mvcc_auto_checkpoint().unwrap();
    for sql in [
        "CREATE SCHEMA s",
        "CREATE TYPE s.mood AS ENUM ('sad', 'ok')",
        "CREATE TABLE s.t (a s.mood)",
        "INSERT INTO s.t VALUES ('ok')",
    ] {
        conn.execute(sql).unwrap();
    }
    conn.close().unwrap();
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(rows(&conn, "SELECT a::text FROM s.t"), "ok");
}

#[test]
fn row_id_finds_rows_after_mvcc_recovery() {
    check_reopen(
        &[
            "CREATE TABLE t (a int)",
            "INSERT INTO t VALUES (1), (1), (1)",
        ],
        &[
            "DELETE FROM t WHERE __turso_rowid = 2",
            "UPDATE t SET a = 3 WHERE __turso_rowid = 3",
            "INSERT INTO t VALUES (4)",
        ],
        &[
            (
                "SELECT __turso_rowid, a FROM t ORDER BY __turso_rowid",
                "1|1 ; 3|3 ; 4|4",
            ),
            ("SELECT a FROM t WHERE __turso_rowid = 3", "3"),
            ("SELECT a FROM t WHERE __turso_rowid = 2", ""),
        ],
        &[],
    );
}

/// Runs `file` and checkpoints it, then runs `log`, which stays in the log. Checks `queries`
/// and `errors` before and after a reopen.
fn check_reopen(
    file: &[&str],
    log: &[&str],
    queries: &[(&str, &str)],
    errors: &[(&str, &str, &str)],
) {
    let db = TempDatabase::builder().build();
    switch_to_mvcc_journal_mode(&db);
    let conn = db.connect_postgres();
    for sql in file {
        conn.execute(sql).unwrap();
    }
    conn.inner()
        .checkpoint(turso_core::CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    conn.inner().disable_mvcc_auto_checkpoint().unwrap();
    for sql in log {
        conn.execute(sql).unwrap();
    }
    let check = |conn: &Connection, when: &str| {
        for (sql, expected) in queries {
            assert_eq!(rows(conn, sql), *expected, "{when}: {sql}");
        }
        for (sql, sqlstate, message) in errors {
            let error = conn.execute(sql).unwrap_err();
            assert_eq!(
                (error.sqlstate, error.message.as_str()),
                (*sqlstate, *message),
                "{when}: {sql}"
            );
        }
    };
    check(&conn, "before the reopen");
    conn.close().unwrap();
    drop(conn);
    let db = db.reopen();
    check(&db.connect_postgres(), "after the reopen");
}

/// GRANT ON SCHEMA public stores a row for the built-in schema `public`.
#[test]
fn recovery_reads_a_table_of_an_enum_of_public_after_grant_on_public() {
    check_reopen(
        &[],
        &[
            "GRANT USAGE ON SCHEMA public TO PUBLIC",
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (m mood PRIMARY KEY)",
            "INSERT INTO t VALUES ('ok'), ('sad')",
        ],
        &[("SELECT m::text AS label FROM t ORDER BY m", "sad ; ok")],
        &[],
    );
}

/// One transaction of the log has the GRANT, the type and the table.
#[test]
fn recovery_reads_a_table_of_an_enum_of_public_after_grant_in_the_same_transaction() {
    check_reopen(
        &[],
        &[
            "BEGIN",
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "GRANT USAGE ON SCHEMA public TO PUBLIC",
            "CREATE TABLE t (m mood PRIMARY KEY)",
            "INSERT INTO t VALUES ('ok'), ('sad')",
            "COMMIT",
        ],
        &[("SELECT m::text AS label FROM t ORDER BY m", "sad ; ok")],
        &[],
    );
}

/// The file has the GRANT, and the log has the type and the table.
#[test]
fn recovery_reads_a_table_of_an_enum_of_public_after_grant_in_the_file() {
    check_reopen(
        &["GRANT USAGE ON SCHEMA public TO PUBLIC"],
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (m mood PRIMARY KEY)",
            "INSERT INTO t VALUES ('ok'), ('sad')",
        ],
        &[("SELECT m::text AS label FROM t ORDER BY m", "sad ; ok")],
        &[],
    );
}
