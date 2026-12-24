//! The properties of the database that the server examines and reports to
//! Antithesis.
//!
//! All the assertions that can pass are in this file and in `server.rs`,
//! because the server runs them. A test command must report only a failure:
//! [`crate::protocol::Check`] gives the cause.

use crate::protocol::{Check, TxMode, Value};

/// Examine the rows of a statement that completed. If the rows do not have
/// the property, give the text that says what is wrong.
pub(crate) fn examine(check: &Check, tx_mode: TxMode, rows: &[Vec<Value>]) -> Result<(), String> {
    match check {
        Check::Integrity { after_faults } => integrity(rows, *after_faults),
        Check::Fts { table, token } => fts(*table, token, rows),
        Check::Checkpoint { mode } => checkpoint(mode, tx_mode, rows),
    }
}

/// Examine the rows of the integrity check of SQLite.
pub(crate) fn sqlite_integrity(rows: &[String]) -> Result<(), String> {
    let ok = rows
        .first()
        .is_some_and(|row| row.eq_ignore_ascii_case("ok"));
    if !ok {
        turso_macros::turso_soft_unreachable!("SQLite integrity check failed", { "rows": rows });
        return Err(format!("the integrity check of SQLite failed: {rows:?}"));
    }
    turso_macros::turso_assert_reachable!("SQLite integrity check succeeded");
    Ok(())
}

fn integrity(rows: &[Vec<Value>], after_faults: bool) -> Result<(), String> {
    if rows.is_empty() {
        turso_macros::turso_soft_unreachable!("integrity check returned no rows");
        return Err("the integrity check gave no rows".to_string());
    }
    let ok = matches!(rows, [row] if matches!(row.as_slice(), [Value::Text(text)] if text == "ok"));
    if !ok {
        turso_macros::turso_soft_unreachable!("integrity check failed", { "rows": rows });
        return Err(format!("the integrity check failed: {rows:?}"));
    }
    turso_macros::turso_assert_reachable!("integrity check succeeded");
    if after_faults {
        // If no timeline reports this property, no timeline of the run got
        // to the end of its last check.
        turso_macros::turso_assert_reachable!("the integrity check after the faults succeeded");
    }
    Ok(())
}

/// Examine the row of the query that compares an FTS index with a scan of
/// its table.
fn fts(table: usize, token: &str, rows: &[Vec<Value>]) -> Result<(), String> {
    let counts: Option<Vec<i64>> = rows
        .first()
        .and_then(|row| row.iter().map(Value::as_integer).collect());
    let Some(&[extra, missing, indexes]) = counts.as_deref() else {
        turso_macros::turso_soft_unreachable!(
            "FTS check returned no row of three integers",
            { "table": table, "token": token, "rows": rows }
        );
        return Err(format!(
            "the FTS check of table {table} gave no row of three integers: {rows:?}"
        ));
    };
    if extra != 0 || missing != 0 || indexes != 1 {
        turso_macros::turso_soft_unreachable!(
            "FTS search disagrees with table scan or index is missing",
            { "table": table, "token": token, "extra": extra, "missing": missing, "indexes": indexes }
        );
        return Err(format!(
            "the FTS index of table {table} disagrees with the table for `{token}`: \
             {extra} rows only in the index, {missing} rows only in the table, {indexes} indexes"
        ));
    }
    Ok(())
}

/// Examine the (busy, log, checkpointed) row of `PRAGMA wal_checkpoint`.
fn checkpoint(mode: &str, tx_mode: TxMode, rows: &[Vec<Value>]) -> Result<(), String> {
    let Some(row) = rows.first() else {
        turso_macros::turso_soft_unreachable!("wal_checkpoint returned no rows", { "mode": mode });
        return Err(format!("the {mode} checkpoint gave no rows"));
    };
    let int_at = |idx: usize| row.get(idx).and_then(Value::as_integer);
    let (Some(busy), Some(log), Some(checkpointed)) = (int_at(0), int_at(1), int_at(2)) else {
        // A checkpoint that fails inside the engine, for example on lock
        // contention, reports busy=1 and leaves the counters NULL.
        return Ok(());
    };
    if checkpointed > log {
        turso_macros::turso_soft_unreachable!(
            "a checkpoint reports more frames copied than the WAL holds",
            { "mode": mode, "busy": busy, "log": log, "checkpointed": checkpointed }
        );
        return Err(format!(
            "the {mode} checkpoint copied {checkpointed} frames of a WAL that holds {log} frames"
        ));
    }
    // In concurrent mode commits go through the MVCC logical log, so
    // the physical WAL stays empty and these counters are always
    // zero. Only expect checkpoint progress in SQLite mode.
    if tx_mode == TxMode::SQLite {
        turso_macros::turso_assert_sometimes!(
            checkpointed > 0,
            "a checkpoint copied frames into the database file",
            { "mode": mode }
        );
        turso_macros::turso_assert_sometimes!(
            log > 0 && checkpointed == log,
            "a checkpoint drained the entire WAL",
            { "mode": mode }
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{examine, sqlite_integrity};
    use crate::protocol::{Check, TxMode, Value};

    fn integers(values: &[i64]) -> Vec<Vec<Value>> {
        vec![values.iter().copied().map(Value::Integer).collect()]
    }

    #[test]
    fn the_integrity_check_accepts_only_one_row_that_says_ok() {
        let check = Check::Integrity {
            after_faults: false,
        };
        let ok = vec![vec![Value::Text("ok".to_string())]];
        assert_eq!(examine(&check, TxMode::SQLite, &ok), Ok(()));

        assert!(examine(&check, TxMode::SQLite, &[]).is_err());
        let damage = vec![vec![Value::Text("Page 3: never used".to_string())]];
        let cause = examine(&check, TxMode::SQLite, &damage).unwrap_err();
        assert!(cause.contains("never used"), "{cause}");
        let two_rows = vec![ok[0].clone(), ok[0].clone()];
        assert!(examine(&check, TxMode::SQLite, &two_rows).is_err());
    }

    #[test]
    fn the_fts_check_accepts_only_an_index_that_agrees_with_the_table() {
        let check = Check::Fts {
            table: 0,
            token: "alpha".to_string(),
        };
        assert_eq!(
            examine(&check, TxMode::SQLite, &integers(&[0, 0, 1])),
            Ok(())
        );

        for row in [[1, 0, 1], [0, 1, 1], [0, 0, 0]] {
            let cause = examine(&check, TxMode::SQLite, &integers(&row)).unwrap_err();
            assert!(cause.contains("disagrees"), "{cause}");
        }
        assert!(examine(&check, TxMode::SQLite, &[]).is_err());
        assert!(examine(&check, TxMode::SQLite, &integers(&[0, 0])).is_err());
    }

    #[test]
    fn the_checkpoint_check_refuses_more_copied_frames_than_the_wal_holds() {
        let check = Check::Checkpoint {
            mode: "PASSIVE".to_string(),
        };
        for tx_mode in [TxMode::SQLite, TxMode::Concurrent] {
            assert_eq!(examine(&check, tx_mode, &integers(&[0, 5, 5])), Ok(()));
            assert_eq!(examine(&check, tx_mode, &integers(&[0, 5, 0])), Ok(()));
            // A checkpoint that did not run has no counters.
            let busy = vec![vec![Value::Integer(1), Value::Null, Value::Null]];
            assert_eq!(examine(&check, tx_mode, &busy), Ok(()));

            let cause = examine(&check, tx_mode, &integers(&[0, 5, 6])).unwrap_err();
            assert!(cause.contains("6 frames"), "{cause}");
            assert!(examine(&check, tx_mode, &[]).is_err());
        }
    }

    #[test]
    fn the_sqlite_check_accepts_only_rows_that_start_with_ok() {
        assert_eq!(sqlite_integrity(&["ok".to_string()]), Ok(()));
        assert!(sqlite_integrity(&[]).is_err());
        let cause = sqlite_integrity(&["row 1 missing from index".to_string()]).unwrap_err();
        assert!(cause.contains("missing from index"), "{cause}");
    }
}
