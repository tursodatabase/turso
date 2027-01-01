/// Tests that the `needs_stmt_subtransactions` flag is correctly set based on
/// the is_multi_write and may_abort analysis during statement compilation.
///
/// These tests mirror SQLite's usesStmtJournal = isMultiWrite && mayAbort (vdbeaux.c:2685).
use crate::common::TempDatabase;
use std::num::NonZero;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use turso_core::{LimboError, Value};

/// Returns true if the statement will need a statement subtransaction
/// if the statement is part of an interactive transaction.
pub(crate) fn needs_stmt_journal(conn: &Arc<turso_core::Connection>, sql: &str) -> bool {
    let stmt = conn.prepare(sql).unwrap();
    stmt.get_program()
        .prepared()
        .needs_stmt_subtransactions
        .load(Ordering::Relaxed)
}

/// Collect all rows from a query as pipe-delimited strings (like SQLite CLI output).
fn query_rows(conn: &Arc<turso_core::Connection>, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        let vals: Vec<String> = row.get_values().map(|v| format!("{v}")).collect();
        rows.push(vals.join("|"));
        Ok(())
    })
    .unwrap();
    rows
}

// ──────────────────────────────────────────────────────────
// INSERT
// ──────────────────────────────────────────────────────────

/// Single-row INSERT into a table with no constraints, no triggers, no FKs.
/// Neither multi-write nor may-abort.
#[turso_macros::test(init_sql = "CREATE TABLE t (a, b, c);")]
fn insert_single_row_no_constraints(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(&conn, "INSERT INTO t VALUES (1, 2, 3)"));
    Ok(())
}

/// Multi-row INSERT (INSERT ... VALUES (...), (...)) is multi-write.
#[turso_macros::test(init_sql = "CREATE TABLE t (a, b, c);")]
fn insert_multi_row_no_constraints(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    // Multi-row but no may_abort → still no stmt journal.
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT INTO t VALUES (1,2,3),(4,5,6)"
    ));
    Ok(())
}

/// INSERT with NOT NULL constraint and default (Abort) conflict resolution → may_abort.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b);")]
fn insert_single_row_notnull(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    // Single-row (not multi-write) but may_abort.
    // needs_stmt = multi_write && may_abort = false && true = false.
    assert!(!needs_stmt_journal(&conn, "INSERT INTO t VALUES (1, 2)"));
    Ok(())
}

/// Multi-row INSERT with NOT NULL → multi-write AND may-abort → needs stmt journal.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b);")]
fn insert_multi_row_notnull(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(needs_stmt_journal(
        &conn,
        "INSERT INTO t VALUES (1, 2), (3, 4)"
    ));
    Ok(())
}

/// INSERT with UNIQUE constraint → may_abort.
#[turso_macros::test(init_sql = "CREATE TABLE t (a UNIQUE, b);")]
fn insert_multi_row_unique(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(needs_stmt_journal(
        &conn,
        "INSERT INTO t VALUES (1, 2), (3, 4)"
    ));
    Ok(())
}

/// INSERT OR IGNORE with UNIQUE → may_abort is false (not OE_Abort).
#[turso_macros::test(init_sql = "CREATE TABLE t (a UNIQUE, b);")]
fn insert_or_ignore_multi_row_unique(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT OR IGNORE INTO t VALUES (1, 2), (3, 4)"
    ));
    Ok(())
}

/// INSERT OR REPLACE is multi-write (REPLACE may delete conflicting rows).
/// But may_abort=false (conflict resolution is not OE_Abort).
/// needs_stmt = true && false = false.
#[turso_macros::test(init_sql = "CREATE TABLE t (a UNIQUE, b);")]
fn insert_or_replace_single_row(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t VALUES (1, 2)"
    ));
    Ok(())
}

/// AUTOINCREMENT is multi-write (writes to sqlite_sequence).
/// No constraints → may_abort=false. needs_stmt = true && false = false.
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v);")]
fn insert_autoincrement_single_row(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(&conn, "INSERT INTO t (v) VALUES (1)"));
    Ok(())
}

/// AUTOINCREMENT + NOT NULL → multi-write AND may-abort.
#[turso_macros::test(
    init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v NOT NULL);"
)]
fn insert_autoincrement_notnull(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(needs_stmt_journal(&conn, "INSERT INTO t (v) VALUES (1)"));
    Ok(())
}

/// INSERT with SELECT as source is multi-row.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL);")]
fn insert_select_source(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE s (x)")?;
    assert!(needs_stmt_journal(&conn, "INSERT INTO t SELECT x FROM s"));
    Ok(())
}

/// Single-row INSERT with immediate FK constraints does NOT need a statement journal.
/// Immediate FK violations emit a direct Halt before any writes (matching SQLite's
/// usesStmtJournal=0 for this case), so there's nothing to roll back.
#[turso_macros::test(init_sql = "CREATE TABLE parent (id INTEGER PRIMARY KEY);")]
fn insert_single_row_with_immediate_fk(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute(
        "CREATE TABLE child (id UNIQUE, pid INT, FOREIGN KEY(pid) REFERENCES parent(id))",
    )?;
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT INTO child VALUES (1, 1)"
    ));
    Ok(())
}

/// Regression: single-row INSERT FK violation inside an explicit transaction must
/// rollback the inserted row. Without the statement journal, the row persisted
/// despite the FK error, causing phantom UNIQUE constraint violations later.
#[turso_macros::test]
fn insert_fk_violation_in_tx_rolls_back_row(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE child (id UNIQUE, pid INT, FOREIGN KEY(pid) REFERENCES parent(id))",
    )?;
    conn.execute("INSERT INTO parent VALUES (1)")?;

    conn.execute("BEGIN")?;
    // pid=999 doesn't exist → immediate FK violation, row must be rolled back.
    let result = conn.execute("INSERT INTO child VALUES (100, 999)");
    assert!(result.is_err(), "INSERT should fail with FK violation");
    conn.execute("COMMIT")?;

    // The failed INSERT must not have left a phantom row.
    let rows = query_rows(&conn, "SELECT count(*) FROM child");
    assert_eq!(rows, vec!["0"], "child table should be empty");

    // Re-inserting the same key with a valid parent must succeed.
    conn.execute("INSERT INTO child VALUES (100, 1)")?;
    let rows = query_rows(&conn, "SELECT * FROM child");
    assert_eq!(rows, vec!["100|1"]);
    Ok(())
}

// ──────────────────────────────────────────────────────────
// UPDATE
// ──────────────────────────────────────────────────────────

/// UPDATE with no WHERE (table scan) is multi-write.
#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn update_no_where(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    // Multi-write (table scan), but no constraints → may_abort=false.
    assert!(!needs_stmt_journal(&conn, "UPDATE t SET a = 1"));
    Ok(())
}

/// UPDATE with no WHERE + NOT NULL → multi-write AND may-abort.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b);")]
fn update_no_where_notnull(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(needs_stmt_journal(&conn, "UPDATE t SET a = 1"));
    Ok(())
}

/// UPDATE WHERE rowid = ? → single-row, not multi-write.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b);")]
fn update_by_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    // Single-row → not multi-write. may_abort=true (NOT NULL).
    // needs_stmt = false && true = false.
    assert!(!needs_stmt_journal(
        &conn,
        "UPDATE t SET a = 1 WHERE rowid = 5"
    ));
    Ok(())
}

/// UPDATE WHERE id = ? with id as rowid alias → single-row.
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, a NOT NULL, b);")]
fn update_by_rowid_alias(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(
        &conn,
        "UPDATE t SET a = 1 WHERE id = 5"
    ));
    Ok(())
}

/// UPDATE WHERE unique_col = ? → single-row (unique index equality seek).
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b UNIQUE);")]
fn update_by_unique_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(&conn, "UPDATE t SET a = 1 WHERE b = 5"));
    Ok(())
}

/// UPDATE WHERE non_unique_col = ? → multi-write (scan, not a point lookup).
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b);")]
fn update_by_non_unique_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE INDEX idx_b ON t(b)")?;
    assert!(needs_stmt_journal(&conn, "UPDATE t SET a = 1 WHERE b = 5"));
    Ok(())
}

/// UPDATE with no index on WHERE column → table scan → multi-write.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b);")]
fn update_unindexed_where(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(needs_stmt_journal(&conn, "UPDATE t SET a = 1 WHERE b = 5"));
    Ok(())
}

/// UPDATE OR REPLACE → always multi-write (can delete conflicting rows).
/// But may_abort = false (conflict resolution is not OE_Abort).
/// needs_stmt = true && false = false.
#[turso_macros::test(init_sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, a UNIQUE);")]
fn update_or_replace_by_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(
        &conn,
        "UPDATE OR REPLACE t SET a = 1 WHERE id = 5"
    ));
    Ok(())
}

/// UPDATE with composite unique index — all columns constrained → single-row.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b, c);")]
fn update_composite_unique_all_cols(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE UNIQUE INDEX idx_bc ON t(b, c)")?;
    assert!(!needs_stmt_journal(
        &conn,
        "UPDATE t SET a = 1 WHERE b = 1 AND c = 2"
    ));
    Ok(())
}

/// UPDATE with composite unique index — only partial columns constrained → multi-row.
#[turso_macros::test(init_sql = "CREATE TABLE t (a NOT NULL, b, c);")]
fn update_composite_unique_partial_cols(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE UNIQUE INDEX idx_bc ON t(b, c)")?;
    assert!(needs_stmt_journal(&conn, "UPDATE t SET a = 1 WHERE b = 1"));
    Ok(())
}

// ──────────────────────────────────────────────────────────
// DELETE
// ──────────────────────────────────────────────────────────

/// DELETE with no WHERE (table scan) + no constraints → multi-write, no may-abort.
#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn delete_no_where(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(&conn, "DELETE FROM t"));
    Ok(())
}

/// DELETE WHERE rowid = ? → single-row.
#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn delete_by_rowid(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(&conn, "DELETE FROM t WHERE rowid = 5"));
    Ok(())
}

/// DELETE WHERE unique_col = ? → single-row.
#[turso_macros::test(init_sql = "CREATE TABLE t (a, b UNIQUE);")]
fn delete_by_unique_index(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(&conn, "DELETE FROM t WHERE b = 5"));
    Ok(())
}

/// DELETE with no WHERE on table with FK → may-abort.
#[turso_macros::test(init_sql = "CREATE TABLE parent (id INTEGER PRIMARY KEY);")]
fn delete_with_fk(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE child (pid REFERENCES parent(id))")?;
    // multi-write (table scan) && may_abort (FK) → true.
    assert!(needs_stmt_journal(&conn, "DELETE FROM parent"));
    Ok(())
}

/// DELETE WHERE rowid = ? on table with FK → still multi-write because FK counter
/// modifications need statement journal protection. Mirrors SQLite's sqlite3VdbeMultiWrite
/// (fkey.c:452-453): always multi-write when FKs are active.
#[turso_macros::test(init_sql = "CREATE TABLE parent (id INTEGER PRIMARY KEY);")]
fn delete_by_rowid_with_fk(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE child (pid REFERENCES parent(id))")?;
    // FK constraint checks modify deferred violation counter before the statement can abort,
    // so multi_write stays true. needs_stmt = true && true = true.
    assert!(needs_stmt_journal(&conn, "DELETE FROM parent WHERE id = 5"));
    Ok(())
}

// ──────────────────────────────────────────────────────────
// DROP TABLE
// ──────────────────────────────────────────────────────────

#[turso_macros::test]
fn drop_table_fk_violation_in_tx_restores_deleted_rows(tmp_db: TempDatabase) -> anyhow::Result<()> {
    // GIVEN parent row 1 with a CASCADE child, and parent row 2 with a NO ACTION child
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, v TEXT UNIQUE)")?;
    conn.execute("CREATE TABLE cascaded (pid REFERENCES parent(id) ON DELETE CASCADE)")?;
    conn.execute("CREATE TABLE blocking (pid REFERENCES parent(id))")?;
    conn.execute("INSERT INTO parent VALUES (1, 'a'), (2, 'b')")?;
    conn.execute("INSERT INTO cascaded VALUES (1)")?;
    conn.execute("INSERT INTO blocking VALUES (2)")?;

    // WHEN DROP TABLE in a transaction deletes both rows, cascades, then fails on `blocking`
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO parent VALUES (3, 'c')")?;
    let err = conn
        .execute("DROP TABLE parent")
        .expect_err("DROP TABLE must fail on the row that `blocking` references");
    assert!(
        format!("{err}").contains("FOREIGN KEY constraint failed"),
        "unexpected error: {err}"
    );
    conn.execute("COMMIT")?;

    // THEN the statement rollback restores the deleted and cascaded rows and keeps the INSERT
    assert_eq!(
        query_rows(&conn, "SELECT id, v FROM parent ORDER BY id"),
        vec!["1|a", "2|b", "3|c"]
    );
    assert_eq!(query_rows(&conn, "SELECT pid FROM cascaded"), vec!["1"]);
    assert_eq!(query_rows(&conn, "SELECT pid FROM blocking"), vec!["2"]);
    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn drop_table_fk_violation_keeps_index_entries_of_deleted_rows(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    // GIVEN a parent with an index over many pages, and a NO ACTION child row
    // that references the last parent row
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY, v TEXT)")?;
    conn.execute("CREATE INDEX parent_v ON parent(v)")?;
    conn.execute("CREATE TABLE child (pid REFERENCES parent(id))")?;
    conn.execute(
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 2000) \
         INSERT INTO parent SELECT i, printf('%0300d', i) FROM s",
    )?;
    conn.execute("INSERT INTO child VALUES (2000)")?;

    // WHEN DROP TABLE in a transaction deletes every row and then fails on
    // the child row
    conn.execute("BEGIN")?;
    let err = conn
        .execute("DROP TABLE parent")
        .expect_err("DROP TABLE must fail on the row that `child` references");
    assert!(
        format!("{err}").contains("FOREIGN KEY constraint failed"),
        "unexpected error: {err}"
    );
    conn.execute("COMMIT")?;

    // THEN the rows are back in the table, and the index still has an entry
    // for each of them
    assert_eq!(
        query_rows(&conn, "SELECT count(*), sum(id) FROM parent"),
        vec!["2000|2001000"]
    );
    assert_eq!(
        query_rows(
            &conn,
            "SELECT count(*), sum(id) FROM parent INDEXED BY parent_v WHERE v >= ''"
        ),
        vec!["2000|2001000"]
    );
    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

// ──────────────────────────────────────────────────────────
// SELECT (read-only) — never needs stmt journal
// ──────────────────────────────────────────────────────────

#[turso_macros::test(init_sql = "CREATE TABLE t (a, b);")]
fn select_never_needs_stmt_journal(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(!needs_stmt_journal(&conn, "SELECT * FROM t"));
    assert!(!needs_stmt_journal(&conn, "SELECT * FROM t WHERE a = 1"));
    Ok(())
}

// ──────────────────────────────────────────────────────────
// UPDATE with ephemeral table (key mutation) + FK
// ──────────────────────────────────────────────────────────

/// UPDATE on a parent FK table that mutates the PK (key mutation → ephemeral table).
/// The ephemeral table rewrite must NOT hide the FK relationship from the stmt journal check.
#[turso_macros::test(init_sql = "CREATE TABLE p (id INTEGER PRIMARY KEY, val TEXT);")]
fn update_fk_parent_key_mutation_ephemeral(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE c (id INTEGER PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)")?;
    // Changing the PK triggers ephemeral table creation (KeyMutation safety).
    // But p is referenced by c, so has_fks = true → needs stmt journal.
    assert!(needs_stmt_journal(
        &conn,
        "UPDATE p SET id = 99 WHERE id = 1"
    ));
    Ok(())
}

/// UPDATE on a child FK table that mutates the PK (key mutation → ephemeral table).
#[turso_macros::test(init_sql = "CREATE TABLE p (id INTEGER PRIMARY KEY, val TEXT);")]
fn update_fk_child_key_mutation_ephemeral(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE c (id INTEGER PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)")?;
    // Changing c's PK triggers ephemeral table. c has child FKs → needs stmt journal.
    assert!(needs_stmt_journal(
        &conn,
        "UPDATE c SET id = 99 WHERE id = 1"
    ));
    Ok(())
}

// ──────────────────────────────────────────────────────────
// Regression: UPDATE ABORT with multiple unique indexes
// ──────────────────────────────────────────────────────────

/// UPDATE with ABORT (default) on a table with two unique indexes.
/// If the first index's constraint check passes and its entries are mutated,
/// but the second index's check fails, the first index's mutations must be
/// rolled back. Without proper preflight checks or a statement journal,
/// the first index is left inconsistent with the table.
#[turso_macros::test]
fn update_abort_multi_unique_no_orphan_index_entries(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b INT, c INT)")?;
    conn.execute("CREATE UNIQUE INDEX idx_b ON t(b)")?;
    conn.execute("CREATE UNIQUE INDEX idx_c ON t(c)")?;
    conn.execute("INSERT INTO t VALUES(1, 10, 100)")?;
    conn.execute("INSERT INTO t VALUES(2, 20, 200)")?;
    conn.execute("BEGIN")?;
    // b=40 is fine (no conflict on idx_b), but c=200 conflicts with row 2 on idx_c.
    let result = conn.execute("UPDATE t SET b=40, c=200 WHERE a=1");
    assert!(result.is_err(), "UPDATE should fail with UNIQUE constraint");

    // The failed UPDATE must not have mutated idx_b. Verify by querying via idx_b:
    // row 1 should still be findable at b=10.
    let rows = query_rows(&conn, "SELECT a, b, c FROM t WHERE b = 10");
    assert_eq!(
        rows,
        vec!["1|10|100"],
        "row 1 should still be at b=10 in idx_b"
    );

    // b=40 should not exist in the index.
    let rows = query_rows(&conn, "SELECT a, b, c FROM t WHERE b = 40");
    assert!(rows.is_empty(), "b=40 should not exist in idx_b");

    // Full table scan should show original data.
    let rows = query_rows(&conn, "SELECT a, b, c FROM t ORDER BY a");
    assert_eq!(rows, vec!["1|10|100", "2|20|200"]);

    // Integrity check should pass.
    let ic = query_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(ic, vec!["ok"], "integrity_check failed after UPDATE ABORT");
    conn.execute("ROLLBACK")?;
    Ok(())
}

/// UPDATE that changes the rowid to conflict with an existing row, with indexes.
/// The rowid conflict check happens AFTER the per-index loop, so index mutations
/// from the loop must be rolled back when the rowid check fails.
#[turso_macros::test]
fn update_abort_rowid_conflict_after_index_mutation(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b INT UNIQUE)")?;
    conn.execute("INSERT INTO t VALUES(1, 10)")?;
    conn.execute("INSERT INTO t VALUES(2, 20)")?;
    conn.execute("BEGIN")?;
    // b=30 is fine (no conflict on idx_b), but a=2 conflicts on the PK.
    let result = conn.execute("UPDATE t SET a=2, b=30 WHERE a=1");
    assert!(result.is_err(), "UPDATE should fail with PK conflict");

    // idx_b should still have the old entry.
    let rows = query_rows(&conn, "SELECT a, b FROM t WHERE b = 10");
    assert_eq!(rows, vec!["1|10"], "row 1 should still be at b=10");

    let rows = query_rows(&conn, "SELECT a, b FROM t WHERE b = 30");
    assert!(rows.is_empty(), "b=30 should not exist");

    let ic = query_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(
        ic,
        vec!["ok"],
        "integrity_check failed after UPDATE rowid conflict"
    );
    conn.execute("ROLLBACK")?;
    Ok(())
}

// ──────────────────────────────────────────────────────────
// Regression: UPDATE that changes the rowid of many rows
// ──────────────────────────────────────────────────────────

#[turso_macros::test(mvcc)]
fn update_rowid_alias_range_conflict_on_later_row_keeps_no_changes(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v)")?;
    conn.execute("INSERT INTO t VALUES (1, 1), (2, 2), (5, 5), (15, 15)")?;
    conn.execute("BEGIN")?;
    let result = conn.execute("UPDATE t SET k = k + 10 WHERE k BETWEEN 1 AND 5");
    assert!(result.is_err(), "k = 15 already exists");
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "SELECT k, v FROM t ORDER BY k"),
        vec!["1|1", "2|2", "5|5", "15|15"]
    );
    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn update_plain_rowid_range_conflict_on_later_row_keeps_no_changes(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(v)")?;
    conn.execute("INSERT INTO t(rowid, v) VALUES (1, 1), (2, 2), (5, 5), (15, 15)")?;
    conn.execute("BEGIN")?;
    let result = conn.execute("UPDATE t SET rowid = rowid + 10 WHERE rowid BETWEEN 1 AND 5");
    assert!(result.is_err(), "rowid 15 already exists");
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "SELECT rowid, v FROM t ORDER BY rowid"),
        vec!["1|1", "2|2", "5|5", "15|15"]
    );
    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

#[turso_macros::test(mvcc)]
fn update_rowid_alias_to_text_on_later_row_keeps_no_changes(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v)")?;
    conn.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)")?;
    conn.execute("BEGIN")?;
    let result = conn.execute(
        "UPDATE t SET k = CASE WHEN k = 3 THEN 'x' ELSE k + 10 END WHERE k BETWEEN 1 AND 3",
    );
    assert!(result.is_err(), "'x' is not an integer rowid");
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "SELECT k, v FROM t ORDER BY k"),
        vec!["1|1", "2|2", "3|3"]
    );
    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

#[test]
fn update_making_not_null_generated_column_null_on_later_row_keeps_no_changes() {
    let tmp_db = TempDatabase::new_empty();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b AS (a + 0) NOT NULL)")
        .unwrap();
    conn.execute("INSERT INTO t(id, a) VALUES (1, 1), (2, 2), (3, 3)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    let result = conn.execute("UPDATE t SET a = CASE WHEN id = 3 THEN NULL ELSE a + 10 END");
    assert!(result.is_err(), "b must not be NULL");
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        query_rows(&conn, "SELECT id, a FROM t ORDER BY id"),
        vec!["1|1", "2|2", "3|3"]
    );
}

#[turso_macros::test(init_sql = "CREATE TABLE t(k INTEGER PRIMARY KEY, v);")]
fn update_rowid_alias_range_needs_stmt_journal(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    assert!(needs_stmt_journal(
        &conn,
        "UPDATE t SET k = k + 1 WHERE k BETWEEN 1 AND 5"
    ));
    assert!(needs_stmt_journal(&conn, "UPDATE t SET rowid = rowid + 1"));
    assert!(!needs_stmt_journal(
        &conn,
        "UPDATE OR IGNORE t SET k = k + 1"
    ));
    assert!(!needs_stmt_journal(
        &conn,
        "UPDATE OR REPLACE t SET k = k + 1"
    ));
    Ok(())
}

// ──────────────────────────────────────────────────────────
// Regression: partial index skipped in preflight
// ──────────────────────────────────────────────────────────

/// Non-partial idx_b is preflighted (checked before mutations), but partial
/// idx_c is skipped in preflight and only checked in the per-index loop.
/// If idx_b mutates first and then idx_c's check fails, idx_b is orphaned.
#[turso_macros::test]
fn update_abort_partial_index_not_preflighted(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b INT, c INT)")?;
    // Creation order matters: it determines per-index loop processing order.
    // idx_c (partial) must be created first so idx_b (non-partial) is processed
    // first in the loop — its mutations then orphan when idx_c's check fails.
    conn.execute("CREATE UNIQUE INDEX idx_c ON t(c) WHERE c IS NOT NULL")?;
    conn.execute("CREATE UNIQUE INDEX idx_b ON t(b)")?;
    conn.execute("INSERT INTO t VALUES(1, 10, 100)")?;
    conn.execute("INSERT INTO t VALUES(2, 20, 200)")?;
    // With three-phase index updates, constraint checks (Phase 1) are fully
    // separated from mutations (Phase 2+3), so partial unique indexes do not
    // require the statement journal for single-row updates — Phase 1 handles
    // the partial index constraint check before any IdxDelete/IdxInsert.
    assert!(
        !needs_stmt_journal(&conn, "UPDATE t SET b=40, c=200 WHERE a=1"),
        "stmt journal not needed: three-phase update handles partial indexes"
    );

    conn.execute("BEGIN")?;
    // b=40 passes preflight (non-partial idx_b). c=200 conflicts on partial idx_c.
    let result = conn.execute("UPDATE t SET b=40, c=200 WHERE a=1");
    assert!(
        result.is_err(),
        "UPDATE should fail with UNIQUE constraint on idx_c"
    );

    // idx_b must not be mutated — row 1 should still be at b=10.
    let rows = query_rows(&conn, "SELECT a, b, c FROM t WHERE b = 10");
    assert_eq!(
        rows,
        vec!["1|10|100"],
        "row 1 should still be at b=10 in idx_b"
    );

    let rows = query_rows(&conn, "SELECT a, b, c FROM t WHERE b = 40");
    assert!(rows.is_empty(), "b=40 should not exist in idx_b");

    let ic = query_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(
        ic,
        vec!["ok"],
        "integrity_check failed: partial index skip left orphan entries"
    );
    conn.execute("ROLLBACK")?;
    Ok(())
}

// ──────────────────────────────────────────────────────────
// Regression: INSERT OR REPLACE + NOT NULL abort fallback
// ──────────────────────────────────────────────────────────

/// INSERT OR REPLACE where the REPLACE preflight deletes a conflicting row,
/// but then a NOT NULL constraint (without default) fires HaltIfNull.
/// The deleted row must be restored.
#[turso_macros::test]
fn insert_replace_notnull_no_default_preserves_row(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT NOT NULL)")?;
    conn.execute("INSERT INTO t VALUES(1, 'x', 'ok')")?;
    conn.execute("BEGIN")?;
    // 'x' conflicts on the UNIQUE(a) → REPLACE deletes row 1.
    // But b=NULL violates NOT NULL (no default) → falls back to ABORT.
    let result = conn.execute("INSERT OR REPLACE INTO t VALUES(2, 'x', NULL)");
    assert!(
        result.is_err(),
        "INSERT should fail with NOT NULL constraint"
    );

    // The original row must still exist.
    let rows = query_rows(&conn, "SELECT id, a, b FROM t ORDER BY id");
    assert_eq!(rows, vec!["1|x|ok"], "original row should be preserved");

    // Querying via the UNIQUE index should also find the original row.
    let rows = query_rows(&conn, "SELECT id, a, b FROM t WHERE a = 'x'");
    assert_eq!(
        rows,
        vec!["1|x|ok"],
        "row should be findable via UNIQUE index"
    );

    let ic = query_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(
        ic,
        vec!["ok"],
        "integrity_check failed after INSERT OR REPLACE abort"
    );
    conn.execute("ROLLBACK")?;
    Ok(())
}

// ──────────────────────────────────────────────────────────
// Throwing index expressions (issue 6877)
// ──────────────────────────────────────────────────────────

/// OR REPLACE with an expression index whose key expression can throw at
/// runtime (LIKE with a multi-char ESCAPE) must use a statement journal:
/// the conflicting row is deleted before the index key is evaluated, and
/// the error must roll the delete back.
#[turso_macros::test]
fn insert_or_replace_throwing_expr_index_may_abort(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b INT)")?;
    conn.execute("CREATE INDEX idx ON t(CASE WHEN b=2 THEN 'x' LIKE 'x' ESCAPE 'yy' ELSE b END)")?;
    assert!(needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t VALUES (1, 2)"
    ));
    Ok(())
}

/// Function calls can throw (abs() raises on i64::MIN), matching SQLite's
/// usesStmtJournal=1 for the same statement.
#[turso_macros::test]
fn insert_or_replace_function_expr_index_may_abort(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b INT)")?;
    conn.execute("CREATE INDEX idx ON t(abs(b))")?;
    assert!(needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t VALUES (1, 2)"
    ));
    Ok(())
}

/// Pure arithmetic cannot throw; SQLite reports usesStmtJournal=0 here and
/// so must we — this pins the precision of the can-throw analysis.
#[turso_macros::test]
fn insert_or_replace_arithmetic_expr_index_no_journal(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b INT)")?;
    conn.execute("CREATE INDEX idx ON t(b+1)")?;
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t VALUES (1, 2)"
    ));
    Ok(())
}

/// A partial index with a throwing WHERE expression needs the journal too.
#[turso_macros::test]
fn insert_or_replace_throwing_partial_where_may_abort(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b INT)")?;
    conn.execute("CREATE INDEX idx ON t(b) WHERE b LIKE 'x' ESCAPE 'y'")?;
    assert!(needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t VALUES (1, 2)"
    ));
    Ok(())
}

/// A partial index with a simple comparison WHERE does not.
#[turso_macros::test]
fn insert_or_replace_simple_partial_where_no_journal(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b INT)")?;
    conn.execute("CREATE INDEX idx ON t(b) WHERE b > 5")?;
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t VALUES (1, 2)"
    ));
    Ok(())
}

/// End-to-end regression for issue 6877: inside an explicit transaction, an
/// INSERT OR REPLACE that deletes the conflicting row and then fails
/// evaluating the expression-index key must restore the row; SQLite keeps
/// 1|1 and integrity_check stays ok.
#[turso_macros::test]
fn insert_or_replace_expr_index_error_restores_row(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b INT)")?;
    conn.execute("CREATE INDEX idx ON t(CASE WHEN b=2 THEN 'x' LIKE 'x' ESCAPE 'yy' ELSE b END)")?;
    conn.execute("INSERT INTO t VALUES (1, 1)")?;
    conn.execute("BEGIN")?;
    assert!(
        conn.execute("INSERT OR REPLACE INTO t VALUES (1, 2)")
            .is_err(),
        "index key evaluation must fail on the malformed ESCAPE"
    );
    conn.execute("COMMIT")?;
    assert_eq!(query_rows(&conn, "SELECT id, b FROM t"), vec!["1|1"]);
    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

/// A statement that writes one row and has no RETURNING clause has no statement journal. The key of
/// an index and the condition of a partial index can give an error, so they must run before the
/// first write, also if the statement writes the entry of another index first.
#[turso_macros::test(mvcc)]
fn failed_index_expression_of_one_row_changes_nothing(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    for index in ["t(abs(b))", "t(a) WHERE abs(b) > 0"] {
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)")?;
        conn.execute(format!("CREATE INDEX t_expr ON {index}"))?;
        conn.execute("CREATE INDEX t_a ON t(a)")?;
        conn.execute("INSERT INTO t VALUES (1, 1, 1)")?;
        conn.execute("BEGIN")?;
        conn.execute("INSERT INTO t VALUES (2, 2, 2)")?;
        for sql in [
            "INSERT INTO t VALUES (3, 3, -9223372036854775808)",
            "INSERT INTO t VALUES (3, 3, -9223372036854775808) RETURNING id",
            "INSERT INTO t VALUES (3, 3, -9223372036854775808) ON CONFLICT DO NOTHING",
            "INSERT INTO t VALUES (3, 3, -9223372036854775808) ON CONFLICT(id) DO UPDATE SET a = 5",
            "INSERT INTO t VALUES (1, 3, 3) ON CONFLICT(id) DO UPDATE SET a = 5, b = -9223372036854775808",
            "UPDATE t SET a = 5, b = -9223372036854775808 WHERE id = 1",
            "UPDATE t SET a = 5, b = -9223372036854775808 WHERE id = 1 RETURNING id",
        ] {
            let has_returning = sql.contains("RETURNING");
            assert_eq!(needs_stmt_journal(&conn, sql), has_returning, "{sql}");
            let err = conn.execute(sql).expect_err(sql);
            assert!(err.to_string().contains("integer overflow"), "{sql}: {err}");
            assert_eq!(
                query_rows(&conn, "SELECT * FROM t ORDER BY id"),
                vec!["1|1|1", "2|2|2"],
                "{index}: {sql}"
            );
            assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
        }
        conn.execute("COMMIT")?;
        assert_eq!(
            query_rows(&conn, "SELECT * FROM t ORDER BY id"),
            vec!["1|1|1", "2|2|2"]
        );
        conn.execute("DROP TABLE t")?;
    }
    Ok(())
}

/// A row that is too large gives an error when the statement makes its record. This must be before
/// the statement writes an index entry for the row, because most of these statements have no
/// statement journal.
#[turso_macros::test(mvcc)]
fn row_that_is_too_large_changes_nothing(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)")?;
    conn.execute("CREATE INDEX t_a ON t(a)")?;
    conn.execute("INSERT INTO t VALUES (1, 1, 1)")?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t VALUES (2, 2, 2)")?;
    // A value can have this size, but a record with this value is larger than the limit.
    let largest_value = vec![0; 1_000_000_000];
    for sql in [
        "INSERT INTO t VALUES (3, 3, ?) RETURNING id",
        "INSERT INTO t VALUES (1, 3, 3) ON CONFLICT(id) DO UPDATE SET a = 5, b = ?",
        "UPDATE t SET a = 5, b = ? WHERE id = 1",
        "UPDATE t SET a = 5, b = ? WHERE id = 1 RETURNING id",
        "UPDATE t SET a = 5, b = ?",
    ] {
        let has_returning = sql.contains("RETURNING");
        assert_eq!(needs_stmt_journal(&conn, sql), has_returning, "{sql}");
        let mut stmt = conn.prepare(sql)?;
        stmt.bind_at(NonZero::<usize>::MIN, Value::from_slice(&largest_value)?)?;
        let err = stmt.run_ignore_rows().expect_err(sql);
        assert!(matches!(err, LimboError::TooBig), "{sql}: {err}");
        drop(stmt);
        assert_eq!(
            query_rows(&conn, "SELECT * FROM t ORDER BY id"),
            vec!["1|1|1", "2|2|2"],
            "{sql}"
        );
        assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    }
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "SELECT * FROM t ORDER BY id"),
        vec!["1|1|1", "2|2|2"]
    );
    Ok(())
}

/// An INSERT of one row makes its index entries before it counts the violation of a deferred
/// foreign key. A failed INSERT must not leave a violation for the COMMIT.
#[turso_macros::test(mvcc)]
fn failed_index_expression_of_one_row_leaves_no_foreign_key_violation(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")?;
    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, p_id REFERENCES p DEFERRABLE INITIALLY DEFERRED)",
    )?;
    conn.execute("CREATE INDEX t_expr ON t(abs(a))")?;
    for clause in ["", " RETURNING id", " ON CONFLICT DO NOTHING"] {
        conn.execute("BEGIN")?;
        let sql = format!("INSERT INTO t VALUES (1, -9223372036854775808, 9){clause}");
        let has_returning = clause.contains("RETURNING");
        assert_eq!(needs_stmt_journal(&conn, &sql), has_returning, "{sql}");
        let err = conn.execute(&sql).expect_err(&sql);
        assert!(err.to_string().contains("integer overflow"), "{sql}: {err}");
        conn.execute("COMMIT")?;
    }
    assert!(query_rows(&conn, "SELECT * FROM t").is_empty());
    Ok(())
}

/// A throwing function in the statement's own expressions (not an index)
/// must also force the journal: SQLite emits usesStmtJournal=1 for this
/// statement because any OP_Function taints mayAbort (sqlite3VdbeAddFunctionCall).
#[turso_macros::test]
fn insert_or_replace_function_in_values_may_abort(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, b INT)")?;
    conn.execute("CREATE INDEX idx ON t(b)")?;
    assert!(needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t VALUES (1, abs(5))"
    ));
    Ok(())
}

// ──────────────────────────────────────────────────────────
// Regression: issue #6859 — upsert DO UPDATE arm always has ABORT semantics
// ──────────────────────────────────────────────────────────

/// The DO UPDATE arm of an upsert always runs with ABORT semantics, regardless
/// of the statement-level conflict clause (SQLite hardcodes OE_Abort for the
/// UPDATE inside an upsert), so it must taint may_abort even when the
/// statement's OR REPLACE clause alone would never abort. A DO NOTHING-only
/// upsert has no UPDATE arm and cannot abort, so it stays journal-free.
#[turso_macros::test]
fn insert_or_replace_upsert_do_update_may_abort(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE, a TEXT UNIQUE)")?;
    assert!(needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t(u,a) VALUES('u1','a2') \
         ON CONFLICT(u) DO UPDATE SET a=excluded.a"
    ));
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT OR REPLACE INTO t(u,a) VALUES('u1','a2') ON CONFLICT(u) DO NOTHING"
    ));
    Ok(())
}

/// End-to-end regression for issue #6859: `INSERT OR REPLACE ... ON CONFLICT(u)
/// DO UPDATE` must use ABORT semantics for constraint violations raised by the
/// DO UPDATE arm, like SQLite does. Turso derived may_abort from the
/// statement's OR REPLACE clause, so no statement savepoint was opened and a
/// failed DO UPDATE left the secondary index out of sync with the table
/// (index corruption reported by `PRAGMA integrity_check`).
#[turso_macros::test]
fn upsert_or_replace_do_update_unique_failure_no_index_corruption(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE, a TEXT UNIQUE)")?;
    conn.execute("INSERT INTO t VALUES(1,'u1','a1'),(2,'u2','a2')")?;
    conn.execute("BEGIN")?;

    // The DO UPDATE arm sets t.a='a2' for row 1, conflicting with row 2's
    // unique value. SQLite aborts this statement with a UNIQUE constraint
    // failure and leaves the database intact.
    let err = conn
        .execute(
            "INSERT OR REPLACE INTO t(u,a) VALUES('u1','a2') \
             ON CONFLICT(u) DO UPDATE SET a=excluded.a",
        )
        .expect_err("DO UPDATE arm must fail with UNIQUE constraint violation");
    assert!(
        format!("{err}").contains("UNIQUE constraint failed: t.a"),
        "unexpected error: {err}"
    );

    // The failed statement must have been rolled back cleanly: the secondary
    // index on t.a must still be consistent with the table.
    assert_eq!(
        query_rows(&conn, "PRAGMA integrity_check"),
        vec!["ok"],
        "integrity_check must pass inside the transaction after the failed UPSERT"
    );
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "PRAGMA integrity_check"),
        vec!["ok"],
        "integrity_check must pass after COMMIT following the failed UPSERT"
    );

    // Table contents must be unchanged by the aborted statement.
    assert_eq!(
        query_rows(&conn, "SELECT id, u, a FROM t ORDER BY id"),
        vec!["1|u1|a1", "2|u2|a2"]
    );
    Ok(())
}

/// An upsert of one row has no statement journal. Its DO UPDATE arm must check
/// all constraints before it changes an index or the table.
#[turso_macros::test]
fn failed_upsert_of_one_row_changes_nothing(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE, a TEXT UNIQUE, b INT NOT NULL CHECK (b < 9))",
    )?;
    conn.execute("CREATE INDEX t_b ON t(b)")?;
    conn.execute("INSERT INTO t VALUES(1,'u1','a1',1),(2,'u2','a2',2)")?;
    conn.execute("BEGIN")?;
    for (set, message) in [
        ("b = 5, a = 'a2'", "UNIQUE constraint failed: t.a"),
        ("u = 'u3', id = 2", "UNIQUE constraint failed: t.id"),
        ("u = 'u3', b = NULL", "NOT NULL constraint failed: t.b"),
        ("u = 'u3', b = 10", "CHECK constraint failed: b < 9"),
    ] {
        let sql = format!("INSERT INTO t VALUES(9,'u1','a9',3) ON CONFLICT(u) DO UPDATE SET {set}");
        assert!(!needs_stmt_journal(&conn, &sql), "{sql}");
        let err = conn.execute(&sql).expect_err(&sql);
        assert!(format!("{err}").contains(message), "{sql}: {err}");
        assert_eq!(
            query_rows(&conn, "SELECT * FROM t ORDER BY id"),
            vec!["1|u1|a1|1", "2|u2|a2|2"],
            "{sql}"
        );
        assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    }
    conn.execute(
        "INSERT INTO t VALUES(9,'u1','a9',3) ON CONFLICT(u) DO UPDATE SET b = 8, a = 'a3'",
    )?;
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "SELECT * FROM t ORDER BY id"),
        vec!["1|u1|a3|8", "2|u2|a2|2"]
    );
    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

/// The rollback of a statement journal ends the open SELECTs of the connection. These statements
/// write one row, so they have no journal and nothing to undo. An open SELECT returns all of its
/// rows after them.
#[turso_macros::test(mvcc)]
fn open_select_continues_after_a_failed_statement_without_a_journal(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE SEQUENCE q")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a UNIQUE)")?;
    conn.execute("CREATE TABLE s(id INTEGER PRIMARY KEY)")?;
    conn.execute("INSERT INTO t VALUES(1, 1), (2, 2), (3, 3)")?;
    conn.execute("INSERT INTO s VALUES(1), (2), (3)")?;
    for failing in [
        "INSERT INTO t VALUES(1, 9) ON CONFLICT(id) DO UPDATE SET a = 2",
        "INSERT INTO t VALUES(nextval('q') + 9, 2)",
        "UPDATE t SET a = nextval('q') * 0 + 2 WHERE id = 1",
    ] {
        for sql in ["SELECT id FROM t", "SELECT id FROM s"] {
            conn.execute("BEGIN")?;
            conn.execute("UPDATE t SET a = 30 WHERE id = 3")?;
            let mut select = conn.prepare(sql)?;
            let mut ids = Vec::new();
            select.run_with_row_callback(|row| {
                if ids.is_empty() {
                    let err = conn.execute(failing).expect_err("a = 2 has a conflict");
                    assert!(
                        format!("{err}").contains("UNIQUE constraint failed: t.a"),
                        "{failing}: {err}"
                    );
                }
                ids.push(row.get::<i64>(0)?);
                Ok(())
            })?;
            assert_eq!(ids, vec![1, 2, 3], "{failing}: {sql}");
            conn.execute("ROLLBACK")?;
        }
    }
    Ok(())
}

/// The triggers and the foreign key actions of a DO UPDATE arm run after the
/// arm wrote its row, so an upsert of one row that has them needs a statement
/// journal.
#[turso_macros::test]
fn upsert_of_one_row_undoes_its_row_after_a_trigger_error(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)")?;
    conn.execute("INSERT INTO t VALUES(1, 1, 1)")?;
    conn.execute("CREATE TRIGGER tr AFTER UPDATE OF a ON t BEGIN SELECT RAISE(ABORT, 'no'); END")?;
    let set_a = "INSERT INTO t VALUES(1, 2, 2) ON CONFLICT(id) DO UPDATE SET a = excluded.a";
    let set_b = "INSERT INTO t VALUES(1, 2, 2) ON CONFLICT(id) DO UPDATE SET b = excluded.b";
    assert!(needs_stmt_journal(&conn, set_a));
    // The trigger is not for this column.
    assert!(!needs_stmt_journal(&conn, set_b));
    conn.execute("BEGIN")?;
    conn.execute(set_b)?;
    let err = conn
        .execute(set_a)
        .expect_err("the trigger raises an error");
    assert!(format!("{err}").contains("no"), "{err}");
    conn.execute("COMMIT")?;
    assert_eq!(query_rows(&conn, "SELECT * FROM t"), vec!["1|1|2"]);
    Ok(())
}

/// A multi-row upsert that fails on a later row undoes the row that its DO
/// UPDATE arm changed before, as SQLite 3.54 does. The bundled SQLite 3.50.2
/// keeps the change, so the differential fuzzer avoids these statements (sql_gen
/// `KnownGap::UpsertKeepsEarlierRowsAfterErrorInBundledSqlite`). With OR
/// REPLACE, which the fuzzer found, only the DO UPDATE arm can abort.
#[turso_macros::test]
fn upsert_do_update_undoes_earlier_rows_after_a_type_error(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b INTEGER) STRICT")?;
    conn.execute("INSERT INTO t VALUES(4, 1)")?;
    for insert in ["INSERT", "INSERT OR REPLACE"] {
        conn.execute("BEGIN")?;
        let err = conn
            .execute(format!(
                "{insert} INTO t VALUES(4, 8), (5, 1.5) ON CONFLICT(a) DO UPDATE SET b = excluded.b"
            ))
            .expect_err("the second row has the wrong type");
        assert!(
            format!("{err}").contains("cannot store REAL value in INTEGER column t.b"),
            "{insert}: unexpected error: {err}"
        );
        assert_eq!(
            query_rows(&conn, "SELECT a, b FROM t"),
            vec!["4|1"],
            "{insert}"
        );
        conn.execute("COMMIT")?;
    }
    Ok(())
}

/// A REPLACE on the rowid that fails the type check of a STRICT table keeps the
/// conflicting row, as in SQLite. Such a statement can open no savepoint, so
/// the row must be converted before the REPLACE deletes the old row.
#[turso_macros::test]
fn rowid_replace_with_a_type_error_keeps_the_old_row(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE plain(id INTEGER PRIMARY KEY, a INTEGER) STRICT")?;
    conn.execute(
        "CREATE TABLE indexed(id INTEGER PRIMARY KEY, a INTEGER, u INTEGER UNIQUE) STRICT",
    )?;
    conn.execute(
        "CREATE TABLE own_replace(id INTEGER PRIMARY KEY ON CONFLICT REPLACE, a INTEGER) STRICT",
    )?;
    conn.execute("INSERT INTO plain VALUES (1, 1)")?;
    conn.execute("INSERT INTO indexed VALUES (1, 1, 1)")?;
    conn.execute("INSERT INTO own_replace VALUES (1, 1)")?;
    for (statement, select, expected) in [
        (
            "INSERT OR REPLACE INTO plain VALUES (1, 'x')",
            "SELECT * FROM plain",
            "1|1",
        ),
        (
            "INSERT OR REPLACE INTO indexed VALUES (1, 'x', 2)",
            "SELECT * FROM indexed",
            "1|1|1",
        ),
        (
            "INSERT INTO own_replace VALUES (1, 'x')",
            "SELECT * FROM own_replace",
            "1|1",
        ),
    ] {
        conn.execute("BEGIN")?;
        let err = conn
            .execute(statement)
            .expect_err("the new row has the wrong type");
        assert!(
            format!("{err}").contains("cannot store TEXT value in INTEGER column"),
            "{statement}: unexpected error: {err}"
        );
        assert_eq!(query_rows(&conn, select), vec![expected], "{statement}");
        conn.execute("COMMIT")?;
        assert_eq!(query_rows(&conn, select), vec![expected], "{statement}");
    }
    Ok(())
}

/// A type error in a STRICT table undoes the earlier rows of the statement
/// whatever its OR clause is, as SQLite does from 3.55. OR IGNORE skips a row
/// whose rowid exists before its types are checked, so such a statement can
/// write rows before it gets to the type error.
#[turso_macros::test]
fn type_error_undoes_the_earlier_rows_of_the_statement(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT) STRICT")?;
    conn.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)")?;

    for statement in [
        "INSERT OR IGNORE INTO t VALUES (1, 'x'), (7, 7), (8, 'x')",
        "INSERT OR REPLACE INTO t VALUES (1, 99), (2, 'x')",
        "INSERT OR FAIL INTO t VALUES (7, 7), (8, 'x')",
        "INSERT OR ROLLBACK INTO t VALUES (7, 7), (8, 'x')",
        "INSERT INTO t VALUES (1, 'x'), (7, 7), (8, 'x') ON CONFLICT DO NOTHING",
        "UPDATE OR IGNORE t SET id = CASE id WHEN 1 THEN 2 WHEN 2 THEN 20 ELSE 30 END,
             a = CASE id WHEN 2 THEN 77 ELSE 'x' END",
    ] {
        conn.execute("BEGIN")?;
        let err = conn
            .execute(statement)
            .expect_err("a row has a value of a wrong type");
        assert!(
            format!("{err}").contains("cannot store TEXT value in INT column"),
            "{statement}: unexpected error: {err}"
        );
        conn.execute("COMMIT")?;
        assert_eq!(
            query_rows(&conn, "SELECT * FROM t"),
            vec!["1|1", "2|2", "3|3"],
            "{statement}"
        );
    }

    Ok(())
}

// ──────────────────────────────────────────────────────────
// Regression: issue #13659 — nextval() exhaustion must roll back statement
// ──────────────────────────────────────────────────────────

/// `nextval()` compiles to custom bytecode (`SequenceComputeNext`) instead of
/// `Insn::Function`, so it must taint `may_abort` explicitly. Every multi-write
/// statement that calls `nextval()` — directly, through a column DEFAULT, or
/// inside a trigger — must require a statement journal, while a single-row
/// INSERT without triggers and without ON CONFLICT still skips it (matching
/// `Insn::Function`).
#[turso_macros::test(mvcc)]
fn nextval_multi_write_statements_need_stmt_journal(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE SEQUENCE s MAXVALUE 2")?;
    conn.execute("CREATE TABLE t(a)")?;
    conn.execute("CREATE TABLE src(x)")?;
    conn.execute("CREATE TABLE t_def(a DEFAULT (nextval('s')), b)")?;
    conn.execute("CREATE TABLE t_trig(a)")?;
    conn.execute("CREATE TABLE t_log(x)")?;
    conn.execute(
        "CREATE TRIGGER tr_after AFTER INSERT ON t_trig \
         BEGIN INSERT INTO t_log VALUES (nextval('s')); END",
    )?;

    assert!(needs_stmt_journal(
        &conn,
        "INSERT INTO t VALUES (nextval('s')), (nextval('s'))"
    ));
    assert!(needs_stmt_journal(
        &conn,
        "INSERT OR IGNORE INTO t VALUES (nextval('s')), (nextval('s'))"
    ));
    assert!(needs_stmt_journal(
        &conn,
        "INSERT INTO t SELECT nextval('s') FROM src"
    ));
    assert!(needs_stmt_journal(
        &conn,
        "INSERT INTO t_def(b) VALUES (1), (2)"
    ));
    assert!(needs_stmt_journal(&conn, "UPDATE t SET a = nextval('s')"));
    assert!(needs_stmt_journal(
        &conn,
        "DELETE FROM t WHERE nextval('s') > 0"
    ));
    assert!(needs_stmt_journal(&conn, "INSERT INTO t_trig VALUES (1)"));
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT INTO t VALUES (nextval('s'))"
    ));
    // The write of the sequence comes before the write of the row.
    assert!(needs_stmt_journal(
        &conn,
        "INSERT INTO t VALUES (nextval('s')) ON CONFLICT DO NOTHING"
    ));
    assert!(needs_stmt_journal(
        &conn,
        "INSERT INTO t_def(b) VALUES (1) ON CONFLICT DO NOTHING"
    ));
    assert!(!needs_stmt_journal(
        &conn,
        "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"
    ));
    Ok(())
}

/// If an immediate foreign key stops an INSERT, its deferred keys must not count a violation: the
/// row does not exist, and COMMIT must succeed. An INSERT of one row has no statement journal that
/// restores the counter.
#[turso_macros::test(mvcc)]
fn failed_immediate_foreign_key_leaves_no_deferred_violation(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON")?;
    conn.execute("CREATE TABLE p(x PRIMARY KEY)")?;
    conn.execute("CREATE TABLE other(k)")?;
    for keys in [
        "a REFERENCES p DEFERRABLE INITIALLY DEFERRED, b REFERENCES p",
        "b REFERENCES p, a REFERENCES p DEFERRABLE INITIALLY DEFERRED",
    ] {
        conn.execute(format!("CREATE TABLE t({keys})"))?;
        for on_conflict in ["", " ON CONFLICT DO NOTHING"] {
            conn.execute("BEGIN")?;
            conn.execute("INSERT INTO other VALUES (1)")?;
            let insert = format!("INSERT INTO t(a, b) VALUES (8, 8){on_conflict}");
            assert!(conn.execute(&insert).is_err(), "{keys}: {insert}");
            conn.execute("COMMIT")?;
        }
        assert!(query_rows(&conn, "SELECT * FROM t").is_empty());
        conn.execute("DROP TABLE t")?;
    }
    assert_eq!(query_rows(&conn, "SELECT count(*) FROM other"), vec!["4"]);
    Ok(())
}

/// `nextval()` and `setval()` write the state of the sequence before an upsert writes its row. If
/// the upsert fails after this write, the transaction keeps the changes of its earlier statements.
#[turso_macros::test(mvcc)]
fn upsert_error_after_a_sequence_write_undoes_only_the_upsert(
    tmp_db: TempDatabase,
) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE SEQUENCE s")?;
    conn.execute("CREATE TABLE t(x UNIQUE, y, z)")?;
    conn.execute("INSERT INTO t VALUES (1, 0, 0)")?;

    let failing = "abs(-9223372036854775807 - 1)";
    for upsert in [
        format!("INSERT INTO t VALUES (2, nextval('s'), {failing}) ON CONFLICT DO NOTHING"),
        format!("INSERT INTO t VALUES (2, setval('s', 5), {failing}) ON CONFLICT DO NOTHING"),
        format!(
            "INSERT INTO t VALUES (1, 0, 0) ON CONFLICT(x) DO UPDATE \
             SET z = nextval('s'), y = {failing}"
        ),
    ] {
        conn.execute("BEGIN")?;
        conn.execute("INSERT INTO t VALUES (10, 0, 0)")?;
        assert!(conn.execute(&upsert).is_err(), "{upsert}");
        conn.execute("COMMIT")?;
        assert_eq!(
            query_rows(&conn, "SELECT x, y, z FROM t ORDER BY x"),
            vec!["1|0|0", "10|0|0"],
            "{upsert}"
        );
        conn.execute("DELETE FROM t WHERE x = 10")?;
    }
    Ok(())
}

/// End-to-end regression for issue #13659: inside an explicit transaction, a
/// statement that writes some rows and then fails in `nextval()` must undo all
/// rows it wrote before the error (while keeping earlier statements in the
/// same transaction).
#[turso_macros::test(mvcc)]
fn nextval_exhaustion_rolls_back_statement_changes(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();

    // 1. INSERT ... VALUES
    conn.execute("CREATE TABLE t_vals(a)")?;
    conn.execute("CREATE SEQUENCE s_vals MAXVALUE 2")?;
    conn.execute("BEGIN")?;
    conn.execute("INSERT INTO t_vals VALUES (99)")?;
    assert!(conn
        .execute("INSERT INTO t_vals VALUES (nextval('s_vals')), (nextval('s_vals')), (nextval('s_vals'))")
        .is_err());
    assert_eq!(query_rows(&conn, "SELECT a FROM t_vals"), vec!["99"]);
    conn.execute("COMMIT")?;
    assert_eq!(query_rows(&conn, "SELECT a FROM t_vals"), vec!["99"]);

    // 2. INSERT OR IGNORE ... VALUES
    conn.execute("CREATE TABLE t_ign(a)")?;
    conn.execute("CREATE SEQUENCE s_ign MAXVALUE 2")?;
    conn.execute("BEGIN")?;
    assert!(conn
        .execute("INSERT OR IGNORE INTO t_ign VALUES (nextval('s_ign')), (nextval('s_ign')), (nextval('s_ign'))")
        .is_err());
    conn.execute("COMMIT")?;
    assert!(query_rows(&conn, "SELECT a FROM t_ign").is_empty());

    // 3. INSERT ... SELECT
    conn.execute("CREATE TABLE src(x)")?;
    conn.execute("INSERT INTO src VALUES (1), (2), (3)")?;
    conn.execute("CREATE TABLE t_sel(a)")?;
    conn.execute("CREATE SEQUENCE s_sel MAXVALUE 2")?;
    conn.execute("BEGIN")?;
    assert!(conn
        .execute("INSERT INTO t_sel SELECT nextval('s_sel') FROM src")
        .is_err());
    conn.execute("COMMIT")?;
    assert!(query_rows(&conn, "SELECT a FROM t_sel").is_empty());

    // 4. INSERT with column DEFAULT (nextval(...))
    conn.execute("CREATE SEQUENCE s_def MAXVALUE 2")?;
    conn.execute("CREATE TABLE t_def(a DEFAULT (nextval('s_def')), b)")?;
    conn.execute("BEGIN")?;
    assert!(conn
        .execute("INSERT INTO t_def(b) VALUES (1), (2), (3)")
        .is_err());
    conn.execute("COMMIT")?;
    assert!(query_rows(&conn, "SELECT a, b FROM t_def").is_empty());

    // 5. UPDATE
    conn.execute("CREATE SEQUENCE s_upd MAXVALUE 2")?;
    conn.execute("CREATE TABLE t_upd(a)")?;
    conn.execute("INSERT INTO t_upd VALUES (0), (0), (0)")?;
    conn.execute("BEGIN")?;
    assert!(conn
        .execute("UPDATE t_upd SET a = nextval('s_upd')")
        .is_err());
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "SELECT a FROM t_upd ORDER BY rowid"),
        vec!["0", "0", "0"]
    );

    // 6. DELETE
    conn.execute("CREATE SEQUENCE s_del MAXVALUE 2")?;
    conn.execute("CREATE TABLE t_del(a)")?;
    conn.execute("INSERT INTO t_del VALUES (1), (2), (3)")?;
    conn.execute("BEGIN")?;
    assert!(conn
        .execute("DELETE FROM t_del WHERE nextval('s_del') > 0")
        .is_err());
    conn.execute("COMMIT")?;
    assert_eq!(
        query_rows(&conn, "SELECT a FROM t_del ORDER BY a"),
        vec!["1", "2", "3"]
    );

    // 7. Single-row INSERT whose AFTER INSERT trigger fails in nextval()
    conn.execute("CREATE SEQUENCE s_trig MAXVALUE 2")?;
    conn.execute("SELECT nextval('s_trig')")?;
    conn.execute("SELECT nextval('s_trig')")?;
    conn.execute("CREATE TABLE t_trig(a)")?;
    conn.execute("CREATE TABLE t_log(x)")?;
    conn.execute(
        "CREATE TRIGGER tr_after AFTER INSERT ON t_trig \
         BEGIN INSERT INTO t_log VALUES (nextval('s_trig')); END",
    )?;
    conn.execute("BEGIN")?;
    assert!(conn.execute("INSERT INTO t_trig VALUES (100)").is_err());
    conn.execute("COMMIT")?;
    assert!(query_rows(&conn, "SELECT a FROM t_trig").is_empty());
    assert!(query_rows(&conn, "SELECT x FROM t_log").is_empty());

    assert_eq!(query_rows(&conn, "PRAGMA integrity_check"), vec!["ok"]);
    Ok(())
}

/// Under MVCC `BEGIN CONCURRENT`, `nextval()` wraps its backing-table update in
/// an autonomous inner transaction. A failing `nextval()` mid-statement must
/// still roll back the outer transaction's statement savepoint and keep
/// earlier statements in the concurrent transaction intact.
#[test]
fn nextval_exhaustion_rolls_back_in_begin_concurrent() -> anyhow::Result<()> {
    let tmp_db = TempDatabase::new_with_mvcc("nextval_begin_concurrent.db");
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t(a)")?;
    conn.execute("CREATE SEQUENCE s MAXVALUE 2")?;
    conn.execute("CREATE TABLE t_upd(a)")?;
    conn.execute("INSERT INTO t_upd VALUES (0), (0), (0)")?;
    conn.execute("CREATE SEQUENCE s_upd MAXVALUE 2")?;
    conn.execute("CREATE TABLE t_del(a)")?;
    conn.execute("INSERT INTO t_del VALUES (1), (2), (3)")?;
    conn.execute("CREATE SEQUENCE s_del MAXVALUE 2")?;

    conn.execute("BEGIN CONCURRENT")?;
    conn.execute("INSERT INTO t VALUES (99)")?;
    assert!(conn
        .execute("INSERT INTO t VALUES (nextval('s')), (nextval('s')), (nextval('s'))")
        .is_err());
    assert!(conn
        .execute("UPDATE t_upd SET a = nextval('s_upd')")
        .is_err());
    assert!(conn
        .execute("DELETE FROM t_del WHERE nextval('s_del') > 0")
        .is_err());
    assert_eq!(query_rows(&conn, "SELECT a FROM t"), vec!["99"]);
    assert_eq!(
        query_rows(&conn, "SELECT a FROM t_upd ORDER BY rowid"),
        vec!["0", "0", "0"]
    );
    assert_eq!(
        query_rows(&conn, "SELECT a FROM t_del ORDER BY a"),
        vec!["1", "2", "3"]
    );
    conn.execute("COMMIT")?;
    assert_eq!(query_rows(&conn, "SELECT a FROM t"), vec!["99"]);
    assert_eq!(
        query_rows(&conn, "SELECT a FROM t_upd ORDER BY rowid"),
        vec!["0", "0", "0"]
    );
    assert_eq!(
        query_rows(&conn, "SELECT a FROM t_del ORDER BY a"),
        vec!["1", "2", "3"]
    );
    Ok(())
}

// ──────────────────────────────────────────────────────────
// The journal decision of each kind of statement
// ──────────────────────────────────────────────────────────

/// Asserts that each statement of `cases` needs a statement journal exactly
/// when its value is true.
fn assert_journal_decisions(conn: &Arc<turso_core::Connection>, cases: &[(&str, bool)]) {
    for &(sql, expected) in cases {
        assert_eq!(needs_stmt_journal(conn, sql), expected, "{sql}");
    }
}

/// Whether `sql` needs a statement journal in a new database, after `schema`
/// made the tables and the triggers that `sql` uses.
fn needs_stmt_journal_after(schema: &str, sql: &str) -> bool {
    let db = TempDatabase::builder().build();
    let conn = db.connect_limbo();
    conn.execute(schema).unwrap();
    needs_stmt_journal(&conn, sql)
}

/// INSERT with RETURNING, UPSERT, conflict clauses and `nextval`. The tests
/// before cover the other cases of INSERT.
#[turso_macros::test]
fn insert_journal_decisions(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "CREATE TABLE t (a, b);
         CREATE TABLE k (x UNIQUE, y);
         CREATE TABLE u (x INTEGER PRIMARY KEY, y TEXT NOT NULL UNIQUE);
         CREATE SEQUENCE s;",
    )?;
    assert_journal_decisions(
        &conn,
        &[
            // RETURNING computes its expressions after the row is written,
            // also when the statement writes one row.
            ("INSERT INTO t VALUES (1, 2) RETURNING a", true),
            ("INSERT INTO t VALUES (1, 2), (3, 4) RETURNING a", true),
            ("INSERT INTO t SELECT a, b FROM t", false),
            // A DO UPDATE always runs with ABORT. It checks all constraints
            // before it writes its row, so only an earlier row needs a journal.
            (
                "INSERT INTO k VALUES (1, 2) ON CONFLICT(x) DO UPDATE SET y = excluded.y",
                false,
            ),
            (
                "INSERT INTO u VALUES (1, 'a') ON CONFLICT(x) DO UPDATE SET y = excluded.y",
                false,
            ),
            (
                "INSERT INTO k VALUES (1, 2), (3, 4) ON CONFLICT(x) DO UPDATE SET y = excluded.y",
                true,
            ),
            (
                "INSERT INTO k VALUES (1, 2), (3, 4) ON CONFLICT DO NOTHING",
                true,
            ),
            (
                "INSERT INTO u VALUES (1, 'a') ON CONFLICT DO NOTHING",
                false,
            ),
            (
                "INSERT INTO u VALUES (1, 'a'), (2, 'b') ON CONFLICT DO NOTHING",
                true,
            ),
            ("INSERT OR IGNORE INTO k VALUES (1, 2), (3, 4)", false),
            ("INSERT OR FAIL INTO k VALUES (1, 2), (3, 4)", false),
            ("INSERT OR ROLLBACK INTO k VALUES (1, 2), (3, 4)", false),
            ("INSERT OR REPLACE INTO k VALUES (1, 2), (3, 4)", false),
            // REPLACE uses ABORT for a NOT NULL constraint.
            ("INSERT OR REPLACE INTO u VALUES (1, 'a'), (2, 'b')", true),
            ("INSERT OR IGNORE INTO u VALUES (1, 'a'), (2, 'b')", false),
            // `nextval` fails when its sequence is at its limit.
            ("INSERT INTO t VALUES (nextval('s'), 1), (2, 3)", true),
            // A function call can raise an error.
            ("INSERT INTO t VALUES (abs(1), 1), (2, 3)", true),
        ],
    );
    Ok(())
}

/// UPDATE and DELETE with RETURNING, conflict clauses and function calls.
#[turso_macros::test]
fn update_and_delete_journal_decisions(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "CREATE TABLE t (a, b);
         CREATE TABLE u (x INTEGER PRIMARY KEY, y TEXT NOT NULL UNIQUE);",
    )?;
    assert_journal_decisions(
        &conn,
        &[
            ("UPDATE t SET a = 1 RETURNING a", true),
            ("UPDATE t SET a = 1 WHERE rowid = 1 RETURNING a", true),
            ("UPDATE t SET a = abs(b)", true),
            ("UPDATE u SET y = 'z'", true),
            ("UPDATE OR IGNORE u SET y = 'z'", false),
            ("UPDATE OR FAIL u SET y = 'z'", false),
            ("UPDATE OR REPLACE u SET y = 'z'", true),
            ("DELETE FROM t RETURNING a", true),
            ("DELETE FROM t WHERE rowid = 1 RETURNING a", true),
            ("DELETE FROM t WHERE abs(a) = 1", true),
            // A DELETE does not check NOT NULL and UNIQUE constraints.
            ("DELETE FROM u", false),
        ],
    );
    Ok(())
}

/// Change data capture writes its record after the row, and this can fail. The error must undo only
/// the INSERT with ON CONFLICT, and not the transaction.
#[turso_macros::test]
fn change_data_capture_journal_decisions(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a)")?;
    for captures_changes in [false, true] {
        if captures_changes {
            conn.execute("PRAGMA capture_data_changes_conn('full')")?;
        }
        assert_journal_decisions(
            &conn,
            &[
                (
                    "INSERT INTO t VALUES (1, 2) ON CONFLICT DO NOTHING",
                    captures_changes,
                ),
                (
                    "INSERT INTO t VALUES (1, 2) ON CONFLICT(id) DO UPDATE SET a = 3",
                    captures_changes,
                ),
            ],
        );
    }
    Ok(())
}

/// A statement on the child or the parent table of a foreign key can abort
/// while foreign keys are on.
#[test]
fn foreign_key_journal_decisions() {
    let schema = "CREATE TABLE parent (id INTEGER PRIMARY KEY, v);
         CREATE TABLE child (pid REFERENCES parent(id));
         CREATE TABLE cascaded (pid REFERENCES parent(id) ON DELETE CASCADE ON UPDATE CASCADE);";
    for (sql, with_foreign_keys, without_foreign_keys) in [
        ("INSERT INTO child VALUES (1), (2)", true, false),
        // An immediate violation halts before the row is written.
        ("INSERT INTO child VALUES (1)", false, false),
        ("UPDATE child SET pid = 2", true, false),
        ("DELETE FROM child", true, false),
        ("INSERT INTO parent (v) VALUES (1), (2)", true, false),
        ("UPDATE parent SET v = 0", true, false),
        // A new rowid can be the rowid of another row.
        ("UPDATE parent SET id = id + 1", true, true),
        // A foreign key action changes other rows after the DO UPDATE wrote its row.
        (
            "INSERT INTO parent VALUES (1, 2) ON CONFLICT(id) DO UPDATE SET id = 3",
            true,
            false,
        ),
        ("DELETE FROM parent", true, false),
        ("DELETE FROM parent WHERE id = 1", true, false),
    ] {
        assert_eq!(
            needs_stmt_journal_after(&format!("PRAGMA foreign_keys = ON; {schema}"), sql),
            with_foreign_keys,
            "{sql} with foreign keys on"
        );
        assert_eq!(
            needs_stmt_journal_after(schema, sql),
            without_foreign_keys,
            "{sql} with foreign keys off"
        );
    }
}

/// The maintenance of a materialized view computes its expressions after the
/// row of the table is written, so a write to the table can abort, also for
/// one row.
#[test]
fn materialized_view_journal_decisions() {
    let db = TempDatabase::builder().with_views(true).build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t (a, b)").unwrap();
    assert!(needs_stmt_journal(
        &conn,
        "CREATE MATERIALIZED VIEW mv AS SELECT a FROM t"
    ));
    conn.execute("CREATE MATERIALIZED VIEW mv AS SELECT a FROM t")
        .unwrap();
    assert_journal_decisions(
        &conn,
        &[
            ("INSERT INTO t VALUES (1, 2)", true),
            ("UPDATE t SET a = 1 WHERE rowid = 1", true),
            ("DELETE FROM t WHERE rowid = 1", true),
        ],
    );
}

/// The statements that are not INSERT, UPDATE, DELETE or SELECT. A statement
/// whose program starts a write transaction needs a statement journal. The
/// others do not.
#[turso_macros::test]
fn other_statement_journal_decisions(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute(
        "CREATE TABLE t (a, b);
         CREATE INDEX t_a ON t(a);
         CREATE VIEW v AS SELECT a FROM t;
         CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;
         CREATE SEQUENCE s;",
    )?;
    assert_journal_decisions(
        &conn,
        &[
            ("CREATE TABLE n (a)", true),
            ("CREATE TABLE IF NOT EXISTS t (a)", true),
            ("CREATE TEMP TABLE n (a)", true),
            ("CREATE TABLE n AS SELECT * FROM t", true),
            ("CREATE INDEX n ON t(b)", true),
            ("CREATE UNIQUE INDEX n ON t(b)", true),
            ("DROP INDEX t_a", true),
            ("DROP TABLE t", true),
            ("DROP TABLE IF EXISTS n", true),
            ("ALTER TABLE t ADD COLUMN c", true),
            ("ALTER TABLE t ADD COLUMN c NOT NULL DEFAULT 1", true),
            ("ALTER TABLE t RENAME TO n", true),
            ("ALTER TABLE t RENAME COLUMN a TO n", true),
            ("ALTER TABLE t DROP COLUMN b", true),
            ("CREATE VIEW n AS SELECT 1", true),
            ("DROP VIEW v", true),
            (
                "CREATE TRIGGER n AFTER INSERT ON t BEGIN SELECT 1; END",
                true,
            ),
            ("DROP TRIGGER tr", true),
            ("ANALYZE", true),
            ("ANALYZE t", true),
            ("REINDEX", true),
            ("CREATE SEQUENCE n", true),
            ("DROP SEQUENCE s", true),
            ("PRAGMA user_version = 5", true),
            ("PRAGMA user_version", false),
            ("PRAGMA foreign_keys = ON", false),
            ("PRAGMA table_info(t)", false),
            ("PRAGMA integrity_check", false),
            ("VACUUM", false),
            ("BEGIN", false),
            ("COMMIT", false),
            ("SAVEPOINT n", false),
            ("RELEASE n", false),
            ("ROLLBACK", false),
            ("ATTACH ':memory:' AS n", false),
            ("DETACH n", false),
        ],
    );
    Ok(())
}

/// `nextval` and `setval` write the table of a sequence, so a SELECT that
/// calls them is a write statement, and it needs a statement journal.
/// `currval` only reads.
#[turso_macros::test]
fn select_journal_decisions(tmp_db: TempDatabase) -> anyhow::Result<()> {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE t (a, b); CREATE SEQUENCE s;")?;
    assert_journal_decisions(
        &conn,
        &[
            ("SELECT * FROM t", false),
            ("SELECT abs(a) FROM t", false),
            ("SELECT nextval('s')", true),
            ("SELECT nextval('s') FROM t", true),
            ("SELECT setval('s', 5)", true),
            ("SELECT currval('s')", false),
        ],
    );
    Ok(())
}

// ──────────────────────────────────────────────────────────
// Triggers
// ──────────────────────────────────────────────────────────

/// The tables of the trigger tests. `t` fires the triggers. It has no
/// constraints, so the analysis of a statement on `t` finds no case that can
/// abort, and the triggers decide. An INSERT into `strict_log` can abort,
/// because of its NOT NULL constraint, and an UPDATE of `uniq` can abort,
/// because of its UNIQUE constraint. `log` has no constraints.
const TRIGGER_TABLES: &str = "CREATE TABLE t (a, b);
     CREATE TABLE log (x);
     CREATE TABLE strict_log (x NOT NULL);
     CREATE TABLE uniq (x UNIQUE);
     CREATE TABLE parent (id INTEGER PRIMARY KEY);
     CREATE TABLE child (pid REFERENCES parent(id));";

/// Whether a multi-row INSERT into `t` needs a statement journal when `t`
/// has an AFTER INSERT trigger with `body`.
fn insert_with_trigger_needs_stmt_journal(body: &str) -> bool {
    needs_stmt_journal_after(
        &format!(
            "PRAGMA foreign_keys = ON; {TRIGGER_TABLES}
             CREATE TRIGGER tr AFTER INSERT ON t BEGIN {body} END;"
        ),
        "INSERT INTO t VALUES (1, 2), (3, 4)",
    )
}

/// A trigger makes the statement that fires it need a statement journal only
/// when the body of the trigger can abort. Each command of the body counts,
/// not only the last one.
#[test]
fn trigger_body_decides_journal() {
    for (body, can_abort) in [
        ("SELECT 1;", false),
        ("INSERT INTO log VALUES (new.a);", false),
        ("INSERT INTO strict_log VALUES (new.a);", true),
        ("UPDATE log SET x = new.a;", false),
        ("UPDATE uniq SET x = new.a;", true),
        ("DELETE FROM log WHERE x = new.a;", false),
        // A DELETE of a parent row can abort while foreign keys are on.
        ("DELETE FROM parent WHERE id = new.a;", true),
        ("INSERT INTO log VALUES (abs(new.a));", true),
        ("SELECT abs(new.a);", true),
        ("SELECT RAISE(ABORT, 'no') WHERE new.a < 0;", true),
        ("SELECT RAISE(FAIL, 'no') WHERE new.a < 0;", false),
        ("SELECT RAISE(ROLLBACK, 'no') WHERE new.a < 0;", false),
        ("SELECT RAISE(IGNORE) WHERE new.a < 0;", false),
        (
            "INSERT INTO strict_log VALUES (new.a); INSERT INTO log VALUES (new.a);",
            true,
        ),
        (
            "INSERT INTO log VALUES (new.a); INSERT INTO strict_log VALUES (new.a);",
            true,
        ),
        ("INSERT INTO strict_log VALUES (new.a); SELECT 1;", true),
        ("SELECT abs(new.a); INSERT INTO log VALUES (new.a);", true),
        (
            "INSERT INTO log VALUES (new.a); DELETE FROM log WHERE x = new.b;",
            false,
        ),
        // The INSERT into `t` does not fire this trigger again.
        ("INSERT INTO t VALUES (new.a + 1, 0);", false),
    ] {
        assert_eq!(
            insert_with_trigger_needs_stmt_journal(body),
            can_abort,
            "{body}"
        );
    }
}

/// The body of a trigger decides for each event and each time of the trigger.
#[test]
fn trigger_body_decides_journal_for_each_event() {
    for (trigger, firing) in [
        ("BEFORE INSERT", "INSERT INTO t VALUES (1, 2), (3, 4)"),
        ("AFTER INSERT", "INSERT INTO t VALUES (1, 2), (3, 4)"),
        ("BEFORE UPDATE", "UPDATE t SET b = 0"),
        ("AFTER UPDATE", "UPDATE t SET b = 0"),
        ("BEFORE DELETE", "DELETE FROM t"),
        ("AFTER DELETE", "DELETE FROM t"),
    ] {
        for (body, can_abort) in [
            ("INSERT INTO log VALUES (1);", false),
            ("INSERT INTO strict_log VALUES (1);", true),
        ] {
            assert_eq!(
                needs_stmt_journal_after(
                    &format!("{TRIGGER_TABLES} CREATE TRIGGER tr {trigger} ON t BEGIN {body} END;"),
                    firing,
                ),
                can_abort,
                "{firing} with {trigger} trigger {body}"
            );
        }
    }
}

/// A trigger body that fires another trigger can abort when the body of the
/// other trigger can abort.
#[test]
fn nested_trigger_body_decides_journal() {
    for (inner_body, can_abort) in [
        ("INSERT INTO log VALUES (new.x);", false),
        ("INSERT INTO strict_log VALUES (new.x);", true),
    ] {
        assert_eq!(
            needs_stmt_journal_after(
                &format!(
                    "{TRIGGER_TABLES} CREATE TABLE t2 (x);
                     CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t2 VALUES (new.a); END;
                     CREATE TRIGGER tr2 AFTER INSERT ON t2 BEGIN {inner_body} END;"
                ),
                "INSERT INTO t VALUES (1, 2), (3, 4)",
            ),
            can_abort,
            "{inner_body}"
        );
    }
}

/// The statement computes the WHEN clause of a trigger itself, so a function
/// call in the WHEN clause makes the statement need a statement journal, also
/// when the body cannot abort.
#[test]
fn trigger_when_clause_decides_journal() {
    for (when, can_abort) in [("new.a > 0", false), ("abs(new.a) > 0", true)] {
        assert_eq!(
            needs_stmt_journal_after(
                &format!(
                    "{TRIGGER_TABLES} CREATE TRIGGER tr AFTER INSERT ON t WHEN {when}
                     BEGIN INSERT INTO log VALUES (new.a); END;"
                ),
                "INSERT INTO t VALUES (1, 2), (3, 4)",
            ),
            can_abort,
            "{when}"
        );
    }
}
