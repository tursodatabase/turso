//! The properties of the database that the server examines and reports to
//! Antithesis.
//!
//! All the assertions that can pass are in this file and in `server.rs`,
//! because the server runs them. A test command must report only a failure:
//! [`crate::protocol::Check`] gives the cause.

use turso::Value;

use crate::protocol::{Check, TxMode};

/// Examine the rows of a statement that completed. If the rows do not have
/// the property, give the text that says what is wrong.
pub(crate) fn examine(check: &Check, tx_mode: TxMode, rows: &[Vec<Value>]) -> Result<(), String> {
    match check {
        Check::Integrity { after_faults } => integrity(rows, *after_faults),
        Check::Fts { table, token } => fts(*table, token, rows),
        Check::Checkpoint { mode } => checkpoint(mode, tx_mode, rows),
        Check::UniqueColumn { table, column } => unique_column(table, column, rows),
    }
}

/// True if the check examines only the first row of its statement.
pub(crate) fn examines_one_row(check: &Check) -> bool {
    match check {
        Check::Integrity { .. } => false,
        Check::Fts { .. } | Check::Checkpoint { .. } | Check::UniqueColumn { .. } => true,
    }
}

/// True if `row` shows that a check that examines one row fails. This
/// function reports nothing: the server calls it before the statement ends,
/// and [`examine`] reports the failure of a statement that completed.
pub(crate) fn first_row_fails(check: &Check, row: &[Value]) -> bool {
    match check {
        Check::Integrity { .. } => false,
        Check::Fts { .. } => counts(row) != Some(FTS_AGREES),
        Check::UniqueColumn { .. } => !counts(row).is_some_and(unique_column_agrees),
        Check::Checkpoint { .. } => {
            checkpoint_counters(row).is_some_and(|(_, log, checkpointed)| checkpointed > log)
        }
    }
}

/// Examine the rows of the integrity check of SQLite.
pub(crate) fn sqlite_integrity(rows: &[String]) -> Result<(), String> {
    let passed = rows
        .first()
        .is_some_and(|row| row.eq_ignore_ascii_case("ok"));
    if !passed {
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
        // to the integrity check of its last check.
        turso_macros::turso_assert_reachable!("the integrity check after the faults succeeded");
    }
    Ok(())
}

/// Examine the row of the query that compares an FTS index with a scan of
/// its table.
fn fts(table: usize, token: &str, rows: &[Vec<Value>]) -> Result<(), String> {
    let Some(counts @ [extra, missing, indexes]) = rows.first().and_then(|row| counts(row)) else {
        turso_macros::turso_soft_unreachable!(
            "FTS check returned no row of three integers",
            { "table": table, "token": token, "rows": rows }
        );
        return Err(format!(
            "the FTS check of table {table} gave no row of three integers: {rows:?}"
        ));
    };
    if counts != FTS_AGREES {
        turso_macros::turso_soft_unreachable!(
            "FTS search disagrees with table scan or index is missing",
            { "table": table, "token": token, "extra": extra, "missing": missing, "indexes": indexes }
        );
        return Err(format!(
            "the FTS index of table {table} disagrees with the table for `{token}`: \
             {extra} rows only in the index, {missing} rows only in the table, {indexes} indexes"
        ));
    }
    // Without this property, a run in which no FTS check completes looks
    // the same as a run in which each FTS check passes.
    turso_macros::turso_assert_reachable!("the FTS index agrees with its table");
    Ok(())
}

/// The row of an FTS check for an index that agrees with its table: no row
/// that only the index has, no row that only the table has, and one index.
const FTS_AGREES: [i64; 3] = [0, 0, 1];

/// Examine the row of the query that compares a unique column with its
/// table.
fn unique_column(table: &str, column: &str, rows: &[Vec<Value>]) -> Result<(), String> {
    let Some(counts) = rows.first().and_then(|row| counts(row)) else {
        turso_macros::turso_soft_unreachable!(
            "unique column check returned no row of four integers",
            { "table": table, "column": column, "rows": rows }
        );
        return Err(format!(
            "the check of column {column} of table {table} gave no row of four integers: {rows:?}"
        ));
    };
    if !unique_column_agrees(counts) {
        let [table_rows, index_rows, values, different] = counts;
        turso_macros::turso_soft_unreachable!(
            "the index of a unique column disagrees with its table",
            {
                "table": table, "column": column, "table_rows": table_rows,
                "index_rows": index_rows, "values": values, "different": different
            }
        );
        return Err(format!(
            "the unique column {column} of table {table} disagrees with the table: \
             {table_rows} rows in the table, {index_rows} rows in the order of the column, \
             {values} values, {different} different values"
        ));
    }
    turso_macros::turso_assert_reachable!("the index of a unique column agrees with its table");
    Ok(())
}

/// True if the four counts of a unique column check agree. The table and the
/// scan in the order of the column have the same number of rows, and no
/// value of the column occurs two times.
fn unique_column_agrees([table_rows, index_rows, values, different]: [i64; 4]) -> bool {
    table_rows == index_rows && values == different
}

/// Give the `N` integers of a row, or `None` if the row does not have `N`
/// integers.
fn counts<const N: usize>(row: &[Value]) -> Option<[i64; N]> {
    let counts: Vec<i64> = row
        .iter()
        .map(|value| value.as_integer().copied())
        .collect::<Option<_>>()?;
    counts.try_into().ok()
}

/// Examine the (busy, log, checkpointed) row of `PRAGMA wal_checkpoint`.
fn checkpoint(mode: &str, tx_mode: TxMode, rows: &[Vec<Value>]) -> Result<(), String> {
    let Some(row) = rows.first() else {
        turso_macros::turso_soft_unreachable!("wal_checkpoint returned no rows", { "mode": mode });
        return Err(format!("the {mode} checkpoint gave no rows"));
    };
    let Some((busy, log, checkpointed)) = checkpoint_counters(row) else {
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

/// Give the (busy, log, checkpointed) counters of the row of
/// `PRAGMA wal_checkpoint`, or `None` if the row does not have them.
fn checkpoint_counters(row: &[Value]) -> Option<(i64, i64, i64)> {
    let int_at = |idx: usize| row.get(idx).and_then(Value::as_integer).copied();
    Some((int_at(0)?, int_at(1)?, int_at(2)?))
}

#[cfg(test)]
mod tests {
    use turso::Value;

    use super::{examine, first_row_fails, sqlite_integrity};
    use crate::protocol::{Check, TxMode};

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
    fn the_unique_column_check_accepts_only_an_index_that_agrees_with_the_table() {
        let check = unique_column_check();
        for row in [[0, 0, 0, 0], [5, 5, 3, 3]] {
            assert_eq!(examine(&check, TxMode::Concurrent, &integers(&row)), Ok(()));
        }

        // A row that only the index has, a row that only the table has, and
        // a value that two rows have.
        for row in [[1, 2, 1, 1], [2, 1, 2, 2], [2, 2, 2, 1]] {
            let cause = examine(&check, TxMode::Concurrent, &integers(&row)).unwrap_err();
            assert!(cause.contains("disagrees"), "{cause}");
            assert!(cause.contains("column c of table t"), "{cause}");
        }
        assert!(examine(&check, TxMode::Concurrent, &[]).is_err());
        let three = integers(&[1, 1, 1]);
        assert!(examine(&check, TxMode::Concurrent, &three).is_err());
    }

    #[test]
    fn the_first_row_fails_a_check_if_the_statement_that_has_only_this_row_fails_it() {
        let fts = Check::Fts {
            table: 0,
            token: "alpha".to_string(),
        };
        let unique = unique_column_check();
        let checkpoint = Check::Checkpoint {
            mode: "PASSIVE".to_string(),
        };
        let busy = vec![Value::Integer(1), Value::Null, Value::Null];
        let rows = [
            (&fts, integers(&[0, 0, 1]).remove(0)),
            (&fts, integers(&[1, 0, 1]).remove(0)),
            (&fts, integers(&[0, 0])[0].clone()),
            (&checkpoint, integers(&[0, 5, 5]).remove(0)),
            (&checkpoint, integers(&[0, 5, 6]).remove(0)),
            (&checkpoint, busy),
            (&unique, integers(&[5, 5, 3, 3]).remove(0)),
            (&unique, integers(&[1, 2, 1, 1]).remove(0)),
            (&unique, integers(&[2, 2, 2, 1]).remove(0)),
            (&unique, integers(&[1, 1, 1]).remove(0)),
        ];
        for (check, row) in rows {
            let fails = examine(check, TxMode::SQLite, std::slice::from_ref(&row)).is_err();
            assert_eq!(first_row_fails(check, &row), fails, "{check:?} {row:?}");
        }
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

    fn unique_column_check() -> Check {
        Check::UniqueColumn {
            table: "t".to_string(),
            column: "c".to_string(),
        }
    }

    fn integers(values: &[i64]) -> Vec<Vec<Value>> {
        vec![values.iter().copied().map(Value::Integer).collect()]
    }
}
