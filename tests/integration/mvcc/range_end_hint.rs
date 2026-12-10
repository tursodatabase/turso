//! Tests of the end of the range that a range scan gives to an MVCC cursor (`CursorHint`).
//!
//! - The hidden entries past the end of the range come from another connection: from a
//!   transaction that did not commit, and from a transaction that committed after the
//!   snapshot of the reader. The scan must return the visible rows only, and its work must
//!   not grow with the number of hidden entries.
//! - A range scan over a B-tree of many pages pauses at each cursor yield point and at each
//!   page read. Its rows must be equal to the rows of a scan with no hint.

use super::test_db::MvccTestDbNoConn;
use crate::queued_io::QueuedIo;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use turso_core::mvcc::cursor::CursorYieldPoint;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::{Connection, DatabaseOpts, StepResult};

// ---------------------------------------------------------------------------------------
// Hidden entries of another connection past the end of the range
// ---------------------------------------------------------------------------------------

/// The visible rows have `id` and `k` from `VISIBLE_FIRST` to `VISIBLE_LAST`.
const VISIBLE_FIRST: i64 = 100_000;
const VISIBLE_LAST: i64 = 100_010;
/// The hidden rows have `id` and `k` from `HIDDEN_AFTER`, and from 1 up.
const HIDDEN_AFTER: i64 = 200_000;

/// Where the hidden rows come from.
#[derive(Clone, Copy, Debug)]
enum Hidden {
    /// Another connection inserted them and did not commit.
    Uncommitted,
    /// Another connection inserted them and committed after the snapshot of the reader.
    CommittedAfterSnapshot,
}

/// Range scans whose range has the visible rows and ends before the hidden rows: the
/// SQL, and whether the rows come in descending order.
const PAST_END_QUERIES: [(&str, bool); 4] = [
    (
        "SELECT id FROM t WHERE id BETWEEN 100000 AND 150000 ORDER BY id",
        false,
    ),
    (
        "SELECT id FROM t WHERE id BETWEEN 50000 AND 100010 ORDER BY id DESC",
        true,
    ),
    (
        "SELECT k FROM t WHERE k BETWEEN 100000 AND 150000 ORDER BY k",
        false,
    ),
    (
        "SELECT k FROM t WHERE k BETWEEN 50000 AND 100010 ORDER BY k DESC",
        true,
    ),
];

/// The rows of another connection that the reader cannot see come after the end of the
/// range and before its start. The scan returns the visible rows, and its work is the same
/// with 200 and with 800 hidden rows on each side.
#[cfg(debug_assertions)]
#[test]
fn test_range_scan_does_not_walk_hidden_rows_of_other_connections() {
    for hidden in [Hidden::Uncommitted, Hidden::CommittedAfterSnapshot] {
        let small = measure_past_end(hidden, 200);
        let large = measure_past_end(hidden, 800);
        for (i, (sql, desc)) in PAST_END_QUERIES.iter().enumerate() {
            let mut expected = (VISIBLE_FIRST..=VISIBLE_LAST)
                .map(|v| vec![v])
                .collect::<Vec<_>>();
            if *desc {
                expected.reverse();
            }
            for (rows, _) in [&small[i], &large[i]] {
                assert_eq!(rows, &expected, "{hidden:?}: `{sql}`");
            }
            let (small, large) = (&small[i].1, &large[i].1);
            // One MvStore entry past each end, once in the MvStore walk and once in the
            // forward scan that checks the B-tree rows of an index.
            assert!(
                large.mvcc_entries_examined <= 2 && large.visibility_checks <= 13,
                "{hidden:?}: `{sql}` examines {} MvStore entries and makes {} visibility \
                 checks with 800 hidden rows (200 hidden rows: {} and {})",
                large.mvcc_entries_examined,
                large.visibility_checks,
                small.mvcc_entries_examined,
                small.visibility_checks,
            );
            assert_eq!(
                (small.mvcc_entries_examined, small.visibility_checks),
                (large.mvcc_entries_examined, large.visibility_checks),
                "{hidden:?}: `{sql}`: the work grows with the hidden rows"
            );
        }
    }
}

/// Runs each query of [`PAST_END_QUERIES`] with `n` hidden rows after the range and `n`
/// before it, and returns the rows and the cursor work of each query.
#[cfg(debug_assertions)]
fn measure_past_end(hidden: Hidden, n: i64) -> Vec<(Vec<Vec<i64>>, turso_core::CursorWork)> {
    let db = MvccTestDbNoConn::new_with_random_db();
    let reader = db.connect();
    let writer = db.connect();
    for conn in [&reader, &writer] {
        run(conn, "PRAGMA mvcc_checkpoint_threshold = -1");
    }
    run(&reader, "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER)");
    run(&reader, "CREATE INDEX t_k ON t(k)");
    run(
        &reader,
        &format!(
            "INSERT INTO t SELECT value, value FROM generate_series({VISIBLE_FIRST}, {VISIBLE_LAST})"
        ),
    );
    run(&reader, "PRAGMA wal_checkpoint(TRUNCATE)");
    let insert_hidden = format!(
        "INSERT INTO t SELECT value, value FROM generate_series(1, {n}) \
         UNION ALL SELECT value, value FROM generate_series({HIDDEN_AFTER}, {})",
        HIDDEN_AFTER + n - 1
    );
    match hidden {
        Hidden::Uncommitted => {
            run(&writer, "BEGIN CONCURRENT");
            run(&writer, &insert_hidden);
            run(&reader, "BEGIN CONCURRENT");
            run(&reader, "SELECT count(*) FROM t");
        }
        Hidden::CommittedAfterSnapshot => {
            run(&reader, "BEGIN CONCURRENT");
            // The first read takes the snapshot of the reader.
            run(&reader, "SELECT count(*) FROM t");
            run(&writer, &insert_hidden);
        }
    }
    let runs = PAST_END_QUERIES
        .iter()
        .map(|(sql, _)| {
            let mut stmt = reader.prepare(sql).unwrap();
            let mut rows = Vec::new();
            stmt.run_with_row_callback(|row| {
                rows.push(vec![row.get_value(0).as_int().unwrap()]);
                Ok(())
            })
            .unwrap();
            (rows, stmt.metrics().cursor_work)
        })
        .collect();
    run(&reader, "ROLLBACK");
    runs
}

// ---------------------------------------------------------------------------------------
// Yields and page reads in a range scan of a B-tree of many pages
// ---------------------------------------------------------------------------------------

/// The data. The B-tree has 3000 rows with a long `pad`, so the table and the index have
/// many pages. The MvStore has deleted B-tree rows, moved index keys, rows that were
/// inserted and deleted, visible rows after the B-tree rows, and visible rows with index
/// keys between the B-tree keys. The reader transaction has its own writes too.
const MANY_PAGES_LAYOUT: &[&str] = &[
    "PRAGMA mvcc_checkpoint_threshold = -1",
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)",
    "CREATE INDEX t_k ON t(k)",
    "INSERT INTO t SELECT value, value, printf('%0100d', value) FROM generate_series(1, 3000)",
    "PRAGMA wal_checkpoint(TRUNCATE)",
    "DELETE FROM t WHERE id BETWEEN 1001 AND 1400",
    "UPDATE t SET k = k + 10000 WHERE id BETWEEN 2001 AND 2100",
    "INSERT INTO t SELECT value, value, 'x' FROM generate_series(3001, 3600)",
    "DELETE FROM t WHERE id BETWEEN 3001 AND 3600",
    "INSERT INTO t SELECT value, value, 'm' FROM generate_series(4001, 4100)",
    "INSERT INTO t SELECT value, (value - 5000) * 10 + 500, 'i' FROM generate_series(5001, 5100)",
    "BEGIN CONCURRENT",
    "DELETE FROM t WHERE id BETWEEN 1501 AND 1550",
    "INSERT INTO t SELECT value, value - 4400, 'o' FROM generate_series(6001, 6050)",
    "UPDATE t SET k = k + 1 WHERE id BETWEEN 1600 AND 1610",
];

/// Hinted range scans and the scans that give their rows with no hint: a `+` before the
/// column makes the plan a full scan, which has no range.
const MANY_PAGES_QUERIES: [(&str, &str); 6] = [
    (
        "SELECT id FROM t WHERE id BETWEEN 900 AND 1600",
        "SELECT id FROM t WHERE +id BETWEEN 900 AND 1600 ORDER BY id",
    ),
    (
        "SELECT id FROM t WHERE id > 2950 AND id < 4050 ORDER BY id DESC",
        "SELECT id FROM t WHERE +id > 2950 AND +id < 4050 ORDER BY id DESC",
    ),
    (
        "SELECT id FROM t WHERE id >= 3500 AND id <= 4100",
        "SELECT id FROM t WHERE +id >= 3500 AND +id <= 4100 ORDER BY id",
    ),
    (
        "SELECT k, id FROM t WHERE k BETWEEN 900 AND 1650 ORDER BY k",
        "SELECT k, id FROM t WHERE +k BETWEEN 900 AND 1650 ORDER BY k, id",
    ),
    (
        "SELECT k, id FROM t WHERE k > 1990 AND k < 2200 ORDER BY k DESC",
        "SELECT k, id FROM t WHERE +k > 1990 AND +k < 2200 ORDER BY k DESC, id DESC",
    ),
    (
        "SELECT k, id FROM t WHERE k >= 2950 AND k < 3100 ORDER BY k",
        "SELECT k, id FROM t WHERE +k >= 2950 AND +k < 3100 ORDER BY k, id",
    ),
];

/// Counts the occurrences of each cursor yield point. With a target, it yields at that
/// occurrence of that point, or at each point.
#[derive(Debug)]
struct RangeYieldInjector {
    target: Target,
    occurrences: Mutex<BTreeMap<u8, usize>>,
    yields: AtomicUsize,
}

#[derive(Debug, Clone, Copy)]
enum Target {
    None,
    Each,
    One { ordinal: u8, occurrence: usize },
}

impl RangeYieldInjector {
    fn new(target: Target) -> Arc<Self> {
        Arc::new(Self {
            target,
            occurrences: Mutex::new(BTreeMap::new()),
            yields: AtomicUsize::new(0),
        })
    }
}

impl YieldInjector for RangeYieldInjector {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        if point.family != CursorYieldPoint::NextStart.point().family {
            return false;
        }
        let mut occurrences = self.occurrences.lock().unwrap();
        let seen = occurrences.entry(point.ordinal).or_default();
        let occurrence = *seen;
        *seen += 1;
        let fire = match self.target {
            Target::None => false,
            Target::Each => true,
            Target::One {
                ordinal,
                occurrence: target,
            } => point.ordinal == ordinal && occurrence == target,
        };
        if fire {
            self.yields.fetch_add(1, Ordering::SeqCst);
        }
        fire
    }
}

/// A hinted range scan over a B-tree of many pages pauses at each page read, and yields at
/// one occurrence of each cursor yield point, or at each point. Its rows are the rows of
/// the same range with no hint.
#[test]
fn test_range_scan_with_yields_and_page_reads_matches_scan_without_hint() {
    let queue = Arc::new(QueuedIo::new());
    let db = MvccTestDbNoConn::new_with_random_db_and_io(queue, DatabaseOpts::new());
    let conn = db.connect();
    for sql in MANY_PAGES_LAYOUT {
        run(&conn, sql);
    }
    for (sql, reference) in MANY_PAGES_QUERIES {
        let (expected, _) = drive(&conn, reference);
        assert!(!expected.is_empty(), "`{reference}` returns no row");
        let program = drive_explain(&conn, sql);
        assert!(program.contains("CursorHint"), "`{sql}` gives no hint");
        let program = drive_explain(&conn, reference);
        assert!(
            !program.contains("CursorHint"),
            "`{reference}` gives a hint"
        );

        // Find the occurrences of each point in a run with no yield.
        let injector = RangeYieldInjector::new(Target::None);
        conn.get_pager().clear_page_cache(false);
        conn.set_yield_injector(Some(injector.clone()));
        assert_eq!(drive(&conn, sql).0, expected, "`{sql}` with no yield");
        conn.set_yield_injector(None);
        let occurrences = injector.occurrences.lock().unwrap().clone();
        assert!(!occurrences.is_empty(), "`{sql}` reaches no yield point");

        let (rows, yields) = run_paused(&conn, sql, Target::Each);
        assert!(yields > 0, "`{sql}` did not yield");
        assert_eq!(rows, expected, "`{sql}` with a yield at each point");
        for (&ordinal, &count) in &occurrences {
            for occurrence in picked_occurrences(count) {
                let target = Target::One {
                    ordinal,
                    occurrence,
                };
                let (rows, yields) = run_paused(&conn, sql, target);
                assert_eq!(yields, 1, "`{sql}` with {target:?}");
                assert_eq!(rows, expected, "`{sql}` with {target:?}");
            }
        }
    }
    run(&conn, "ROLLBACK");
}

/// The opcodes of the program of `sql`, one on each line.
fn drive_explain(conn: &Arc<Connection>, sql: &str) -> String {
    let mut stmt = conn.prepare(format!("EXPLAIN {sql}")).unwrap();
    let mut opcodes = Vec::new();
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => opcodes.push(stmt.row().unwrap().get_value(1).to_string()),
            StepResult::IO => stmt._io().step().unwrap(),
            StepResult::Done => break,
            other => panic!("unexpected {other:?}"),
        }
    }
    opcodes.join("\n")
}

/// Runs `sql` with an empty page cache, so that each page read waits on IO, and with
/// `target` yields. Returns the rows and the number of yields.
fn run_paused(conn: &Arc<Connection>, sql: &str, target: Target) -> (Vec<Vec<i64>>, usize) {
    let injector = RangeYieldInjector::new(target);
    conn.get_pager().clear_page_cache(false);
    conn.set_yield_injector(Some(injector.clone()));
    let (rows, waits) = drive(conn, sql);
    conn.set_yield_injector(None);
    assert!(waits > 0, "`{sql}` read no page with IO");
    (rows, injector.yields.load(Ordering::SeqCst))
}

/// The occurrences of a point that the test yields at.
fn picked_occurrences(count: usize) -> BTreeSet<usize> {
    if count <= 8 {
        return (0..count).collect();
    }
    [
        0,
        1,
        2,
        count / 3,
        count / 2,
        2 * count / 3,
        count - 2,
        count - 1,
    ]
    .into_iter()
    .collect()
}

/// Runs `sql` to its end. Each page read waits until the test runs it, and each yield
/// continues the statement. Returns the rows, with each value as an integer, and the
/// number of times that the statement waited on IO.
fn drive(conn: &Arc<Connection>, sql: &str) -> (Vec<Vec<i64>>, usize) {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("prepare `{sql}` failed: {e}"));
    let mut rows = Vec::new();
    let mut waits = 0;
    loop {
        match stmt
            .step()
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        {
            StepResult::Row => rows.push(
                stmt.row()
                    .unwrap()
                    .get_values()
                    .map(|v| v.as_int().expect("integer columns"))
                    .collect(),
            ),
            StepResult::IO => {
                waits += 1;
                stmt._io().step().unwrap();
            }
            StepResult::Yield => {}
            StepResult::Done => break,
            other => panic!("`{sql}`: unexpected {other:?}"),
        }
    }
    (rows, waits)
}

fn run(conn: &Arc<Connection>, sql: &str) {
    conn.execute(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
}
