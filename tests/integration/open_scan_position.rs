//! A scan that is open on a connection keeps its position when a different
//! statement on the same connection rolls back or starts a new read
//! transaction. SQLite saves the position of each cursor (saveAllCursors) and
//! seeks to it again on the next step. Each test runs the same statements in
//! SQLite and compares the rows that the scan returns.

use std::sync::Arc;

use crate::common::{limbo_exec_rows, sqlite_exec_rows, TempDatabase};

/// Runs `scan_sql` on Turso. After each row, runs the statements that `writes`
/// returns for the first column of the row, and ignores their errors. Returns
/// the first column of each row of the scan.
fn turso_scan_with_writes(
    conn: &Arc<turso_core::Connection>,
    scan_sql: &str,
    writes: &dyn Fn(i64) -> Vec<String>,
) -> Vec<i64> {
    let mut seen = Vec::new();
    let mut scan = conn.prepare(scan_sql).unwrap();
    scan.run_with_row_callback(|row| {
        let id = row.get::<i64>(0)?;
        seen.push(id);
        for sql in writes(id) {
            let _ = conn.execute(&sql);
        }
        Ok(())
    })
    .unwrap();
    seen
}

/// The SQLite counterpart of [turso_scan_with_writes].
fn sqlite_scan_with_writes(
    conn: &rusqlite::Connection,
    scan_sql: &str,
    writes: &dyn Fn(i64) -> Vec<String>,
) -> Vec<i64> {
    let mut seen = Vec::new();
    let mut scan = conn.prepare(scan_sql).unwrap();
    let mut rows = scan.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let id: i64 = row.get(0).unwrap();
        seen.push(id);
        for sql in writes(id) {
            let _ = conn.execute_batch(&sql);
        }
    }
    seen
}

/// Runs `setup` in Turso and in SQLite, then the scan with its writes in both.
/// Asserts that both scans return `expected`, and that `check_sql` returns the
/// same rows in both databases.
fn assert_scan_matches_sqlite(
    tmp_db: &TempDatabase,
    setup: &[&str],
    scan_sql: &str,
    writes: &dyn Fn(i64) -> Vec<String>,
    expected: &[i64],
    check_sql: &str,
) {
    let turso = tmp_db.connect_limbo();
    let sqlite_dir = tempfile::TempDir::new().unwrap();
    let sqlite = rusqlite::Connection::open(sqlite_dir.path().join("sqlite.db")).unwrap();
    sqlite
        .pragma_update(None, "journal_mode", "wal")
        .expect("enable wal");
    for sql in setup {
        turso.execute(sql).unwrap();
        sqlite.execute_batch(sql).unwrap();
    }

    let sqlite_seen = sqlite_scan_with_writes(&sqlite, scan_sql, writes);
    assert_same_rows(&sqlite_seen, expected, "SQLite", scan_sql);
    let turso_seen = turso_scan_with_writes(&turso, scan_sql, writes);
    assert_same_rows(&turso_seen, expected, "Turso", scan_sql);

    assert_eq!(
        limbo_exec_rows(&turso, check_sql),
        sqlite_exec_rows(&sqlite, check_sql),
        "{check_sql}"
    );
}

/// Asserts that a scan returned `expected`. A failure prints the length and
/// the last row of the scan, not all its rows.
fn assert_same_rows(seen: &[i64], expected: &[i64], engine: &str, scan_sql: &str) {
    assert!(
        seen == expected,
        "{engine} scan `{scan_sql}` returned {} rows, the last is {:?}; expected {} rows, the last is {:?}",
        seen.len(),
        seen.last(),
        expected.len(),
        expected.last(),
    );
}

const COPY_SETUP: &[&str] = &[
    "CREATE TABLE src(id INTEGER PRIMARY KEY, v INTEGER)",
    "CREATE INDEX src_v ON src(v)",
    "INSERT INTO src VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)",
    "CREATE TABLE dst(id INTEGER PRIMARY KEY, v INTEGER UNIQUE)",
    // The copy of row 3 of `src` fails the UNIQUE constraint on `dst.v`.
    "INSERT INTO dst VALUES (100, 30)",
];

fn copy_row(id: i64) -> Vec<String> {
    vec![format!(
        "INSERT INTO dst SELECT id, v FROM src WHERE id = {id}"
    )]
}

#[turso_macros::test(mvcc)]
fn forward_table_scan_survives_failed_autocommit_insert(tmp_db: TempDatabase) {
    assert_scan_matches_sqlite(
        &tmp_db,
        COPY_SETUP,
        "SELECT id FROM src",
        &copy_row,
        &[1, 2, 3, 4, 5, 6],
        "SELECT id, v FROM dst ORDER BY id",
    );
}

#[turso_macros::test(mvcc)]
fn backward_table_scan_survives_failed_autocommit_insert(tmp_db: TempDatabase) {
    assert_scan_matches_sqlite(
        &tmp_db,
        COPY_SETUP,
        "SELECT id FROM src ORDER BY id DESC",
        &copy_row,
        &[6, 5, 4, 3, 2, 1],
        "SELECT id, v FROM dst ORDER BY id",
    );
}

#[turso_macros::test(mvcc)]
fn forward_index_scan_survives_failed_autocommit_insert(tmp_db: TempDatabase) {
    assert_scan_matches_sqlite(
        &tmp_db,
        COPY_SETUP,
        "SELECT id FROM src INDEXED BY src_v ORDER BY v",
        &copy_row,
        &[1, 2, 3, 4, 5, 6],
        "SELECT id, v FROM dst ORDER BY id",
    );
}

#[turso_macros::test(mvcc)]
fn backward_index_scan_survives_failed_autocommit_insert(tmp_db: TempDatabase) {
    assert_scan_matches_sqlite(
        &tmp_db,
        COPY_SETUP,
        "SELECT id FROM src INDEXED BY src_v ORDER BY v DESC",
        &copy_row,
        &[6, 5, 4, 3, 2, 1],
        "SELECT id, v FROM dst ORDER BY id",
    );
}

/// The failed statement runs in an explicit transaction, so only the statement
/// rolls back, to its statement savepoint.
#[turso_macros::test(mvcc)]
fn scans_survive_failed_statement_in_transaction(tmp_db: TempDatabase) {
    let mut setup = COPY_SETUP.to_vec();
    setup.push("BEGIN");
    for (scan_sql, expected) in [
        ("SELECT id FROM src", [1, 2, 3, 4, 5, 6]),
        ("SELECT id FROM src ORDER BY id DESC", [6, 5, 4, 3, 2, 1]),
    ] {
        let tmp_db = TempDatabase::builder()
            .with_mvcc(tmp_db.enable_mvcc)
            .build();
        assert_scan_matches_sqlite(
            &tmp_db,
            &setup,
            scan_sql,
            // The second row of the statement fails after the first row is in
            // the table.
            &|id| {
                vec![format!(
                    "INSERT INTO dst SELECT id + 1000, v + 1 FROM src WHERE id = {id} \
                     UNION ALL SELECT id, v FROM src WHERE id = {id}"
                )]
            },
            &expected,
            "SELECT id, v FROM dst ORDER BY id",
        );
    }
}

#[turso_macros::test(mvcc)]
fn scans_survive_rollback_to_savepoint(tmp_db: TempDatabase) {
    let mut setup = COPY_SETUP.to_vec();
    setup.push("BEGIN");
    for (scan_sql, expected) in [
        ("SELECT id FROM src", [1, 2, 3, 4, 5, 6]),
        ("SELECT id FROM src ORDER BY id DESC", [6, 5, 4, 3, 2, 1]),
        (
            "SELECT id FROM src INDEXED BY src_v ORDER BY v",
            [1, 2, 3, 4, 5, 6],
        ),
        (
            "SELECT id FROM src INDEXED BY src_v ORDER BY v DESC",
            [6, 5, 4, 3, 2, 1],
        ),
    ] {
        let tmp_db = TempDatabase::builder()
            .with_mvcc(tmp_db.enable_mvcc)
            .build();
        assert_scan_matches_sqlite(
            &tmp_db,
            &setup,
            scan_sql,
            &|id| {
                let mut sqls = vec!["SAVEPOINT sp".to_string()];
                sqls.extend(copy_row(id));
                if id % 2 == 0 {
                    sqls.push("ROLLBACK TO sp".to_string());
                }
                sqls.push("RELEASE sp".to_string());
                sqls
            },
            &expected,
            "SELECT id, v FROM dst ORDER BY id",
        );
    }
}

/// No statement fails here. The autocommit INSERTs of the loop fill the WAL
/// past `wal_autocheckpoint`, so the connection sees a changed WAL when it
/// starts its next read transaction.
#[turso_macros::test(mvcc)]
fn scans_survive_autocheckpoint_from_own_inserts(tmp_db: TempDatabase) {
    const ROWS: i64 = 3000;
    let fill = format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ROWS}) \
         INSERT INTO src SELECT i, i * 10 FROM n"
    );
    let setup = [
        "CREATE TABLE src(id INTEGER PRIMARY KEY, v INTEGER)",
        "CREATE INDEX src_v ON src(v)",
        fill.as_str(),
        "CREATE TABLE dst(id INTEGER PRIMARY KEY, v INTEGER)",
    ];
    let forward: Vec<i64> = (1..=ROWS).collect();
    let backward: Vec<i64> = (1..=ROWS).rev().collect();
    for (scan_sql, expected) in [
        ("SELECT id FROM src", &forward),
        ("SELECT id FROM src ORDER BY id DESC", &backward),
        ("SELECT id FROM src INDEXED BY src_v ORDER BY v", &forward),
        (
            "SELECT id FROM src INDEXED BY src_v ORDER BY v DESC",
            &backward,
        ),
    ] {
        let tmp_db = TempDatabase::builder()
            .with_mvcc(tmp_db.enable_mvcc)
            .build();
        assert_scan_matches_sqlite(
            &tmp_db,
            &setup,
            scan_sql,
            &copy_row,
            expected,
            "SELECT count(*), sum(id), sum(v) FROM dst",
        );
    }
}

/// The keys of the index do not fit on a page, so the save of the position
/// reads the key from overflow pages.
#[turso_macros::test(mvcc)]
fn index_scans_with_overflow_keys_survive_failed_autocommit_insert(tmp_db: TempDatabase) {
    let setup = [
        "CREATE TABLE src(id INTEGER PRIMARY KEY, v INTEGER, k TEXT)",
        "CREATE INDEX src_k ON src(k)",
        "INSERT INTO src VALUES (1, 10, 'a' || hex(zeroblob(6000))), \
         (2, 20, 'b' || hex(zeroblob(6000))), (3, 30, 'c' || hex(zeroblob(6000))), \
         (4, 40, 'd' || hex(zeroblob(6000))), (5, 50, 'e' || hex(zeroblob(6000))), \
         (6, 60, 'f' || hex(zeroblob(6000)))",
        "CREATE TABLE dst(id INTEGER PRIMARY KEY, v INTEGER UNIQUE)",
        "INSERT INTO dst VALUES (100, 30)",
    ];
    for (scan_sql, expected) in [
        (
            "SELECT id FROM src INDEXED BY src_k ORDER BY k",
            [1, 2, 3, 4, 5, 6],
        ),
        (
            "SELECT id FROM src INDEXED BY src_k ORDER BY k DESC",
            [6, 5, 4, 3, 2, 1],
        ),
    ] {
        let tmp_db = TempDatabase::builder()
            .with_mvcc(tmp_db.enable_mvcc)
            .build();
        assert_scan_matches_sqlite(
            &tmp_db,
            &setup,
            scan_sql,
            &copy_row,
            &expected,
            "SELECT id, v FROM dst ORDER BY id",
        );
    }
}
