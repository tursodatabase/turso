//! Tests of the MVCC checkpoint.
//!
//! The first tests step a checkpoint by hand. Each commits rows with SQL, starts a checkpoint
//! and steps it up to the point of interest. A test that needs a commit in the middle of a
//! checkpoint uses a passive checkpoint, because that is the only kind that lets writers
//! commit while it collects rows.
//!
//! The tests after them come from core. Most use SQL only: they checkpoint with
//! `PRAGMA wal_checkpoint` and check what queries return, often after the database was closed
//! and opened again. Some pause a checkpoint, a commit or a read at a yield point, or make
//! one fail there, to get a particular interleaving.

use super::test_db::MvccTestDbNoConn;
use crate::checkpoint_write_failure::CapacityIo;
use crate::common::{ExecRows, SyncCountingIo, TempDatabase};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use turso_core::alloc::DynAllocator;
use turso_core::io::{PlatformIO, IO};
use turso_core::mvcc::cursor::CursorYieldPoint;
use turso_core::mvcc::database::checkpoint::{
    CheckpointState, CheckpointStateMachine, CheckpointYieldPoint, COLLECT_PREEMPTION_THRESHOLD,
};
use turso_core::mvcc::database::*;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{FailureInjector, YieldInjector, YieldPoint};
use turso_core::mvcc::MvccClock;
use turso_core::state_machine::{StateTransition, TransitionResult};
use turso_core::sync::Mutex;
use turso_core::vdbe::execute::{JournalModeYieldPoint, TransactionYieldPoint};
use turso_core::{
    CheckpointMode, ConnectOpts, Connection, Database, DatabaseOpts, LimboError, MemoryYieldIO,
    OpenFlags, SessionRole, Statement, StatementStatusCounter, StepResult, Value,
};
use turso_sqlite::SqliteDialect;

/// More rows than a checkpoint visits before it yields.
const MANY_ROWS: usize = COLLECT_PREEMPTION_THRESHOLD + 10;

#[test]
fn collection_yields_while_walking_many_table_rows() {
    for walk in [Walk::EveryRow, Walk::ChangedRows] {
        let db = database_for_walk("collect_many_table_rows", walk);
        let conn = connect_without_auto_checkpoint(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        prepare_walk(&db, &conn, walk);
        insert_rows(&conn, "t", 1, MANY_ROWS);
        let table = btree_id(&conn, "t");

        let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
        checkpoint.step_until(CheckpointState::CollectTableRows);
        assert_eq!(
            checkpoint.step(),
            Step::Yielded,
            "{walk:?}: walking more than COLLECT_PREEMPTION_THRESHOLD rows must yield"
        );
        assert_eq!(checkpoint.state(), CheckpointState::CollectTableRows);
        assert!(
            checkpoint.collected_table_rowids(table).len() < MANY_ROWS,
            "{walk:?}: the yield must come before the walk is over"
        );

        checkpoint.step_until(CheckpointState::CollectIndexRows);
        assert_eq!(
            checkpoint.collected_table_rowids(table),
            (1..=MANY_ROWS as i64).collect::<Vec<_>>(),
            "{walk:?}: every row is collected once across the yields"
        );
        checkpoint.finish();
    }
}

#[test]
fn collection_yields_while_walking_many_schema_rows() {
    let db = TempDatabase::new_with_mvcc("collect_many_schema_rows");
    let conn = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    insert_rows(&conn, "t", 1, 1);
    let table = btree_id(&conn, "t");
    for i in 0..MANY_ROWS {
        conn.execute(format!("CREATE VIEW view_{i} AS SELECT {i}"))
            .unwrap();
    }

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until(CheckpointState::CollectTableRows);
    assert_eq!(
        checkpoint.step(),
        Step::Yielded,
        "walking more than COLLECT_PREEMPTION_THRESHOLD schema rows must yield"
    );
    assert!(
        checkpoint
            .machine
            .collected_table_rows()
            .all(|(row_id, _)| row_id.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID),
        "schema rows are walked before the rows of any table"
    );

    checkpoint.step_until(CheckpointState::CollectIndexRows);
    assert_eq!(
        checkpoint.collected_table_rowids(table),
        vec![1],
        "table rows are still collected after a yield among the schema rows"
    );
    checkpoint.finish();
}

#[test]
fn collection_yields_while_walking_many_index_rows() {
    for walk in [Walk::EveryRow, Walk::ChangedRows] {
        let db = database_for_walk("collect_many_index_rows", walk);
        let conn = connect_without_auto_checkpoint(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
        prepare_walk(&db, &conn, walk);
        insert_rows(&conn, "t", 1, MANY_ROWS);
        let index = btree_id(&conn, "t_v");

        let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
        checkpoint.step_until(CheckpointState::CollectIndexRows);
        assert_eq!(
            checkpoint.step(),
            Step::Yielded,
            "{walk:?}: walking more than COLLECT_PREEMPTION_THRESHOLD index rows must yield"
        );
        assert_eq!(checkpoint.state(), CheckpointState::CollectIndexRows);

        checkpoint.step_while(CheckpointState::CollectIndexRows);
        assert_eq!(
            checkpoint.collected_index_row_count(index),
            MANY_ROWS,
            "{walk:?}: every index row is collected once across the yields"
        );
        checkpoint.finish();
    }
}

#[test]
fn rows_of_a_table_dropped_before_its_first_checkpoint_are_not_collected() {
    let db = TempDatabase::new_with_mvcc("collect_dropped_table");
    let conn = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE dropped(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE kept(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    insert_rows(&conn, "dropped", 1, 2);
    insert_rows(&conn, "kept", 1, 1);
    let dropped = btree_id(&conn, "dropped");
    let kept = btree_id(&conn, "kept");
    conn.execute("DROP TABLE dropped").unwrap();

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until(CheckpointState::CollectIndexRows);

    assert!(
        checkpoint.machine.collected_table_drop(dropped),
        "the checkpoint must learn of the DROP from the schema rows"
    );
    assert_eq!(
        checkpoint.collected_table_rowids(dropped),
        Vec::<i64>::new(),
        "rows of a dropped table must not be written"
    );
    assert_eq!(checkpoint.collected_table_rowids(kept), vec![1]);
    checkpoint.finish();
}

#[test]
fn only_table_rows_changed_since_the_last_checkpoint_are_collected() {
    let db = passive_checkpoint_database("collect_changed_table_rows");
    let conn = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    insert_rows(&conn, "t", 1, 200);
    SteppedCheckpoint::start(&db, &conn, TRUNCATE).finish();
    let table = btree_id(&conn, "t");
    // Rows next to each other and rows far apart: the walk has to find both.
    conn.execute("UPDATE t SET v = 'changed' WHERE id IN (1, 2, 3, 150, 200)")
        .unwrap();

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until(CheckpointState::CollectIndexRows);

    assert_eq!(
        checkpoint.collected_table_rowids(table),
        vec![1, 2, 3, 150, 200]
    );
    checkpoint.finish();
}

#[test]
fn only_index_rows_changed_since_the_last_checkpoint_are_collected() {
    let db = passive_checkpoint_database("collect_changed_index_rows");
    let conn = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    insert_rows(&conn, "t", 1, 10);
    SteppedCheckpoint::start(&db, &conn, TRUNCATE).finish();
    let index = btree_id(&conn, "t_v");
    conn.execute("INSERT INTO t VALUES (11, 'new')").unwrap();

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until_collected();

    assert_eq!(checkpoint.collected_index_row_count(index), 1);
    checkpoint.finish();
}

#[test]
fn first_checkpoint_after_reopen_collects_rows_that_no_commit_marked() {
    let db = passive_checkpoint_database("collect_after_reopen");
    {
        let conn = connect_without_auto_checkpoint(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        insert_rows(&conn, "t", 1, 10);
        conn.close().unwrap();
    }
    let path = db.path.clone();
    drop(db);
    let db = TempDatabase::new_with_existent_with_opts(
        &path,
        DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
    );
    let conn = connect_without_auto_checkpoint(&db);
    let table = btree_id(&conn, "t");
    assert!(
        store(&conn).checkpoint_dirty_table_keys.is_empty(),
        "recovery marks no row as changed"
    );

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until(CheckpointState::CollectIndexRows);

    assert_eq!(
        checkpoint.collected_table_rowids(table),
        (1..=10).collect::<Vec<_>>(),
        "the first checkpoint after an open walks every row, marked or not"
    );
    checkpoint.finish();
}

#[test]
fn collection_finishes_while_table_rows_are_appended() {
    for walk in [Walk::EveryRow, Walk::ChangedRows] {
        let db = passive_checkpoint_database("collect_appended_table_rows");
        let conn = connect_without_auto_checkpoint(&db);
        let writer = connect_without_auto_checkpoint(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE other(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        prepare_walk(&db, &conn, walk);
        insert_rows(&conn, "t", 1, MANY_ROWS);
        insert_rows(&conn, "other", 1, 1);
        let table = btree_id(&conn, "t");
        let other = btree_id(&conn, "other");

        let mut checkpoint = SteppedCheckpoint::start(&db, &conn, PASSIVE);
        checkpoint.step_until(CheckpointState::CollectTableRows);
        let mut next_rowid = MANY_ROWS + 1;
        let mut yields = 0;
        while checkpoint.state() == CheckpointState::CollectTableRows {
            if checkpoint.step() == Step::Yielded {
                yields += 1;
                assert!(
                    yields <= 4,
                    "{walk:?}: collection kept walking rows committed after its snapshot"
                );
                insert_rows(&writer, "t", next_rowid, COLLECT_PREEMPTION_THRESHOLD);
                next_rowid += COLLECT_PREEMPTION_THRESHOLD;
            }
        }
        assert!(yields > 0, "{walk:?}: the test needs a yield to append at");

        assert_eq!(
            checkpoint.collected_table_rowids(table),
            (1..=MANY_ROWS as i64).collect::<Vec<_>>(),
            "{walk:?}: only the rows committed before the snapshot are collected"
        );
        assert_eq!(checkpoint.collected_table_rowids(other), vec![1]);
        checkpoint.finish();
    }
}

#[test]
fn collection_finishes_while_index_rows_are_appended() {
    for walk in [Walk::EveryRow, Walk::ChangedRows] {
        let db = passive_checkpoint_database("collect_appended_index_rows");
        let conn = connect_without_auto_checkpoint(&db);
        let writer = connect_without_auto_checkpoint(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
        prepare_walk(&db, &conn, walk);
        insert_rows(&conn, "t", 1, MANY_ROWS);
        let index = btree_id(&conn, "t_v");

        let mut checkpoint = SteppedCheckpoint::start(&db, &conn, PASSIVE);
        checkpoint.step_until(CheckpointState::CollectIndexRows);
        let mut next_rowid = MANY_ROWS + 1;
        let mut yields = 0;
        while checkpoint.state() == CheckpointState::CollectIndexRows {
            if checkpoint.step() == Step::Yielded {
                yields += 1;
                assert!(
                    yields <= 4,
                    "{walk:?}: collection kept walking index rows committed after its snapshot"
                );
                insert_rows(&writer, "t", next_rowid, COLLECT_PREEMPTION_THRESHOLD);
                next_rowid += COLLECT_PREEMPTION_THRESHOLD;
            }
        }
        assert!(yields > 0, "{walk:?}: the test needs a yield to append at");

        assert_eq!(
            checkpoint.collected_index_row_count(index),
            MANY_ROWS,
            "{walk:?}: only the index rows committed before the snapshot are collected"
        );
        checkpoint.finish();
    }
}

#[test]
fn rows_committed_after_the_snapshot_stay_marked_for_the_next_checkpoint() {
    for walk in [Walk::EveryRow, Walk::ChangedRows] {
        let db = passive_checkpoint_database("prune_keeps_later_commits");
        let conn = connect_without_auto_checkpoint(&db);
        let writer = connect_without_auto_checkpoint(&db);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
        prepare_walk(&db, &conn, walk);
        conn.execute("INSERT INTO t VALUES (1, 'written'), (3, 'deleted later')")
            .unwrap();
        let table = btree_id(&conn, "t");
        let store = store(&conn);

        let mut checkpoint = SteppedCheckpoint::start(&db, &conn, PASSIVE);
        checkpoint.step_until(CheckpointState::CollectTableRows);
        writer
            .execute("INSERT INTO t VALUES (2, 'inserted later')")
            .unwrap();
        writer.execute("DELETE FROM t WHERE id = 3").unwrap();
        checkpoint.finish();

        assert!(
            !is_marked(&store, table, 1),
            "{walk:?}: a row the checkpoint wrote in full is no longer marked"
        );
        assert!(
            is_marked(&store, table, 2),
            "{walk:?}: a row inserted after the snapshot is still marked"
        );
        assert!(
            is_marked(&store, table, 3),
            "{walk:?}: a row deleted after the snapshot is still marked"
        );
        assert_eq!(
            store.checkpoint_dirty_index_keys.len(),
            2,
            "{walk:?}: the index rows of the later insert and the later delete are still marked"
        );

        SteppedCheckpoint::start(&db, &conn, PASSIVE).finish();
        assert!(store.checkpoint_dirty_table_keys.is_empty());
        assert!(store.checkpoint_dirty_index_keys.is_empty());
    }
}

#[test]
fn row_changed_after_collection_stays_marked_for_the_next_checkpoint() {
    let db = passive_checkpoint_database("prune_keeps_row_marked_again");
    let conn = connect_without_auto_checkpoint(&db);
    let writer = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (7, 'first')").unwrap();
    let table = btree_id(&conn, "t");
    let store = store(&conn);

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, PASSIVE);
    checkpoint.step_until_collected();
    assert_eq!(checkpoint.collected_table_rowids(table), vec![7]);
    writer
        .execute("UPDATE t SET v = 'second' WHERE id = 7")
        .unwrap();
    checkpoint.finish();

    assert!(
        is_marked(&store, table, 7),
        "a row marked again after collection must stay marked"
    );
}

#[test]
fn clearing_the_marks_yields_on_many_rows() {
    let db = passive_checkpoint_database("prune_many_rows");
    let conn = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    insert_rows(&conn, "t", 1, MANY_ROWS);
    let store = store(&conn);

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until(CheckpointState::PruneDirtyKeys);
    assert_eq!(
        checkpoint.step(),
        Step::Yielded,
        "clearing more than COLLECT_PREEMPTION_THRESHOLD marks must yield"
    );
    assert_eq!(checkpoint.state(), CheckpointState::PruneDirtyKeys);
    checkpoint.finish();

    assert!(store.checkpoint_dirty_table_keys.is_empty());
}

/// With the passive checkpoint off, commits mark no row as changed, and a blocking checkpoint
/// still writes every row and index entry committed since the last checkpoint.
#[test]
fn blocking_checkpoint_writes_rows_that_no_commit_marked() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
        insert_rows(&conn, "t", 1, 5);
        let store = db.get_mvcc_store();
        assert!(store.checkpoint_dirty_table_keys.is_empty());
        assert!(store.checkpoint_dirty_index_keys.is_empty());

        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("UPDATE t SET v = 'changed' WHERE id = 2")
            .unwrap();
        conn.execute("DELETE FROM t WHERE id = 3").unwrap();
        conn.execute("INSERT INTO t VALUES (6, 'new')").unwrap();
        assert!(
            store.checkpoint_dirty_table_keys.is_empty(),
            "a commit must not mark table rows when the passive checkpoint is off"
        );
        assert!(
            store.checkpoint_dirty_index_keys.is_empty(),
            "a commit must not mark index rows when the passive checkpoint is off"
        );
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    db.restart();
    let conn = db.connect();
    assert_eq!(
        get_rows(&conn, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Value::from_i64(1), Value::build_text("v00000001")],
            vec![Value::from_i64(2), Value::build_text("changed")],
            vec![Value::from_i64(4), Value::build_text("v00000004")],
            vec![Value::from_i64(5), Value::build_text("v00000005")],
            vec![Value::from_i64(6), Value::build_text("new")],
        ]
    );
    assert_eq!(
        get_rows(&conn, "SELECT id FROM t INDEXED BY t_v ORDER BY v"),
        [2, 6, 1, 4, 5].map(|id| vec![Value::from_i64(id)]).to_vec(),
        "the index entries follow the rows"
    );
    assert_eq!(
        get_rows(&conn, "PRAGMA integrity_check"),
        vec![vec![Value::build_text("ok")]]
    );
}

/// A blocking checkpoint cannot start while a commit is paused just before the step where a
/// commit with the passive checkpoint on marks its rows. The next checkpoint writes the row.
#[test]
fn blocking_checkpoint_waits_for_a_commit_paused_before_marking_rows() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        let writer = db.connect();
        writer.execute("BEGIN CONCURRENT").unwrap();
        writer
            .execute("INSERT INTO t VALUES (1, 'paused')")
            .unwrap();
        writer.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::LogRecordPrepared.point(),
        ])));
        let mut commit = writer.prepare("COMMIT").unwrap();
        assert!(
            matches!(commit.step().unwrap(), StepResult::Yield),
            "the commit must pause after it takes its commit timestamp"
        );
        assert!(
            matches!(
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
                Err(LimboError::Busy)
            ),
            "a blocking checkpoint must not run while a commit is in progress"
        );
        commit.run_ignore_rows().unwrap();
        drop(commit);
        assert!(db.get_mvcc_store().checkpoint_dirty_table_keys.is_empty());
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    db.restart();
    let conn = db.connect();
    assert_eq!(
        get_rows(&conn, "SELECT id, v FROM t"),
        vec![vec![Value::from_i64(1), Value::build_text("paused")]]
    );
}

/// A commit that is abandoned after it takes its commit timestamp rolls back. With the passive
/// checkpoint off it leaves no marked row, and the next blocking checkpoint writes only the
/// rows of the transactions that committed.
#[test]
fn blocking_checkpoint_after_an_abandoned_commit_writes_only_committed_rows() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'committed')")
            .unwrap();

        let writer = db.connect();
        writer.execute("BEGIN CONCURRENT").unwrap();
        writer
            .execute("INSERT INTO t VALUES (2, 'abandoned')")
            .unwrap();
        writer.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::LogRecordPrepared.point(),
        ])));
        {
            let mut commit = writer.prepare("COMMIT").unwrap();
            assert!(matches!(commit.step().unwrap(), StepResult::Yield));
        }
        writer.set_yield_injector(None);
        let store = db.get_mvcc_store();
        assert!(store.checkpoint_dirty_table_keys.is_empty());

        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        assert!(store.checkpoint_dirty_table_keys.is_empty());
    }

    db.restart();
    let conn = db.connect();
    assert_eq!(
        get_rows(&conn, "SELECT id, v FROM t"),
        vec![vec![Value::from_i64(1), Value::build_text("committed")]]
    );
}

#[test]
fn removing_written_table_versions_yields_on_many_rows() {
    let db = TempDatabase::new_with_mvcc("gc_many_table_rows");
    let conn = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    insert_rows(&conn, "t", 1, MANY_ROWS);
    let table = btree_id(&conn, "t");
    let store = store(&conn);
    assert_eq!(table_version_count(&store, table), MANY_ROWS);

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until_state(|state| matches!(state, CheckpointState::GcTableRows { .. }));
    assert_eq!(
        checkpoint.step(),
        Step::Yielded,
        "removing the versions of more than COLLECT_PREEMPTION_THRESHOLD rows must yield"
    );
    assert!(matches!(
        checkpoint.state(),
        CheckpointState::GcTableRows { .. }
    ));
    checkpoint.finish();

    assert_eq!(
        table_version_count(&store, table),
        0,
        "the versions the checkpoint wrote to the database file are removed"
    );
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t");
    assert_eq!(rows, vec![(MANY_ROWS as i64,)]);
}

#[test]
fn removing_written_index_versions_yields_on_many_rows() {
    let db = TempDatabase::new_with_mvcc("gc_many_index_rows");
    let conn = connect_without_auto_checkpoint(&db);
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    insert_rows(&conn, "t", 1, MANY_ROWS);
    let index = btree_id(&conn, "t_v");
    let store = store(&conn);
    assert_eq!(index_version_count(&store, index), MANY_ROWS);

    let mut checkpoint = SteppedCheckpoint::start(&db, &conn, TRUNCATE);
    checkpoint.step_until_state(|state| matches!(state, CheckpointState::GcIndexRows { .. }));
    assert_eq!(
        checkpoint.step(),
        Step::Yielded,
        "removing the versions of more than COLLECT_PREEMPTION_THRESHOLD index rows must yield"
    );
    assert!(matches!(
        checkpoint.state(),
        CheckpointState::GcIndexRows { .. }
    ));
    checkpoint.finish();

    assert_eq!(
        index_version_count(&store, index),
        0,
        "the index versions the checkpoint wrote to the database file are removed"
    );
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM t INDEXED BY t_v WHERE v > ''");
    assert_eq!(rows, vec![(MANY_ROWS as i64,)]);
}

/// Passive checkpoint may run btree writes while a pinned reader is active.
#[test]
fn mvcc_passive_checkpoint_busy_under_pinned_reader_no_corruption() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let writer = db.connect();
    let reader = db.connect();

    writer
        .execute("CREATE TABLE t(k TEXT PRIMARY KEY, v TEXT)")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

    for i in 0..5 {
        writer
            .execute(format!("INSERT INTO t VALUES ('k{i}', 'v{i}')"))
            .unwrap();
    }

    // Reader opens a snapshot and sees all 5 committed rows.
    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        get_rows(&reader, "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(5)]],
        "reader must see all 5 committed rows",
    );

    // Passive checkpoint may complete while the reader is pinned; it must not
    // corrupt the reader's snapshot.
    writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

    assert_eq!(
        get_rows(&reader, "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(5)]],
        "reader snapshot must be unchanged after checkpoint under pinned reader",
    );
    reader.execute("COMMIT").unwrap();

    assert_eq!(
        get_rows(&db.connect(), "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(5)]],
    );
}

#[turso_macros::test(encryption)]
fn test_recovery_checkpoint_then_more_writes() {
    let mut db = MvccTestDbNoConn::new_maybe_encrypted(encrypted);
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
        conn.execute("INSERT INTO t VALUES (3, 'c')").unwrap();
    }

    db.restart();
    let conn = db.connect();
    let rows = get_rows(&conn, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "a");
    assert_eq!(rows[1][0].as_int().unwrap(), 2);
    assert_eq!(rows[1][1].to_string(), "b");
    assert_eq!(rows[2][0].as_int().unwrap(), 3);
    assert_eq!(rows[2][1].to_string(), "c");
}

#[turso_macros::test(encryption)]
fn test_btree_resident_recovery_then_checkpoint_delete_stays_deleted() {
    let mut db = MvccTestDbNoConn::new_maybe_encrypted(encrypted);
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'keep')").unwrap();
        conn.execute("INSERT INTO t VALUES (2, 'gone')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    // Delete a B-tree resident row and crash/restart before checkpoint.
    {
        let conn = db.connect();
        conn.execute("DELETE FROM t WHERE id = 2").unwrap();
    }

    db.restart();
    {
        let conn = db.connect();
        // Recovery tombstone must hide stale B-tree row before checkpoint.
        let rows = get_rows(&conn, "SELECT id FROM t ORDER BY id");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_int().unwrap(), 1);

        // After checkpoint + GC, row must stay deleted (B-tree delete persisted).
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let rows = get_rows(&conn, "SELECT id FROM t ORDER BY id");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_int().unwrap(), 1);

        let rows = get_rows(&conn, "PRAGMA integrity_check");
        assert_eq!(rows.len(), 1);
        assert_eq!(&rows[0][0].to_string(), "ok");
    }
}

/// What this test checks: Checkpoint accepts sqlite_schema index-row updates for already-checkpointed indexes
/// (e.g. column rename), without requiring create/destroy special writes.
/// Why this matters: RENAME COLUMN on indexed tables rewrites sqlite_schema index SQL text while preserving rootpage.
/// Treating that as an impossible state crashes checkpoint.
#[test]
fn test_checkpoint_allows_index_schema_update_after_rename_column() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("CREATE TABLE t(a INTEGER, b INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX idx_t_a ON t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 2)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // Rewrites sqlite_schema entry for the existing index while keeping positive rootpage.
    conn.execute("ALTER TABLE t RENAME COLUMN a TO c").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "SELECT c, b FROM t");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].as_int().unwrap(), 2);
}

/// What this test checks: Header-only commits are durably replayed from the logical log and
/// then persisted into the database header by checkpoint.
/// Why this matters: PRAGMA header mutations (for example user_version) must survive restart
/// both before and after log truncation, including implicit autocommit statement transactions.
#[turso_macros::test(encryption)]
fn test_header_only_mutation_is_replayed_and_checkpointed() {
    let mut db = MvccTestDbNoConn::new_maybe_encrypted(encrypted);

    {
        let conn = db.connect();
        conn.execute("PRAGMA user_version = 42").unwrap();
        let rows = get_rows(&conn, "PRAGMA user_version");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_int().unwrap(), 42);
    }

    db.restart();
    {
        let conn = db.connect();
        let rows = get_rows(&conn, "PRAGMA user_version");
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0][0].as_int().unwrap(),
            42,
            "header mutation should recover from logical log before checkpoint",
        );
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    db.restart();
    {
        let conn = db.connect();
        let rows = get_rows(&conn, "PRAGMA user_version");
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0][0].as_int().unwrap(),
            42,
            "header mutation should persist in DB header after checkpoint truncates logical log",
        );
    }
}

/// What this test checks: an idle BEGIN CONCURRENT (no statement yet) holds
/// no snapshot, no checkpoint gate, and no WAL read mark, so a blocking
/// TRUNCATE checkpoint on another connection succeeds.
#[test]
fn test_idle_begin_concurrent_does_not_block_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let setup = db.connect();
    setup
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    setup.execute("INSERT INTO t VALUES (1)").unwrap();
    setup.close().unwrap();

    let holder = db.connect();
    holder.execute("BEGIN CONCURRENT").unwrap();

    let checkpointer = db.connect();
    checkpointer
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect("an idle BEGIN CONCURRENT must not block a blocking checkpoint");

    let rows = get_rows(&holder, "SELECT count(*) FROM t");
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    holder.execute("COMMIT").unwrap();
}

/// What this test checks: ordinary prepared reads recompile when checkpoint publishes a table root page.
/// Why this matters: root publication invalidates compiled bytecode generally, not only PRAGMA integrity_check.
#[test]
fn test_prepared_select_reprepares_after_checkpoint_root_publish() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();

    let mut stmt = conn.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Reprepare), 0);

    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(&rows[0][1].to_string(), "a");
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Reprepare), 1);
}

/// What this test checks: data-only MVCC checkpoints do not invalidate already-prepared statements.
/// Why this matters: only root/drop publication should force reprepare; ordinary row checkpointing should leave prepared bytecode reusable.
#[test]
fn test_prepared_select_does_not_reprepare_after_data_only_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut stmt = conn.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Reprepare), 0);

    conn.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(&rows[0][1].to_string(), "a");
    assert_eq!(rows[1][0].as_int().unwrap(), 2);
    assert_eq!(&rows[1][1].to_string(), "b");
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Reprepare), 0);
}

/// What this test checks: prepared index lookups recompile when checkpoint publishes an index root page.
/// Why this matters: table and index roots are published independently, and stale index bytecode must not survive checkpoint.
#[test]
fn test_prepared_index_lookup_reprepares_after_checkpoint_root_publish() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, payload TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();

    let mut stmt = conn
        .prepare("SELECT id, payload FROM t INDEXED BY idx_t_v WHERE v = 'b'")
        .unwrap();
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Reprepare), 0);

    conn.execute("INSERT INTO t VALUES (1, 'a', 'one')")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'b', 'two')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 2);
    assert_eq!(&rows[0][1].to_string(), "two");
    assert_eq!(stmt.stmt_status(StatementStatusCounter::Reprepare), 1);
}

/// A passive checkpoint can give a table new root pages, with the same schema cookie, while a
/// transaction reads the table. After DROP TABLE, it can also give these pages to a new table. A
/// statement that goes stale in the transaction must still read the rows of its snapshot.
#[test]
fn test_stale_statement_reads_its_snapshot_after_passive_checkpoint_changes_roots() {
    for checkpointed_before_begin in [false, true] {
        let db = MvccTestDbNoConn::new_with_random_db_passive();
        let writer = db.connect();
        writer.execute("CREATE TABLE t(a)").unwrap();
        writer.execute("CREATE INDEX t_a ON t(a)").unwrap();
        writer.execute("INSERT INTO t VALUES (1), (2)").unwrap();
        if checkpointed_before_begin {
            writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        }

        let reader = db.connect();
        let mut selects = [
            "SELECT a FROM t NOT INDEXED",
            "SELECT a FROM t INDEXED BY t_a WHERE a > 0",
        ]
        .map(|sql| reader.prepare(sql).unwrap());
        reader.execute("BEGIN").unwrap();
        assert_stale_selects_read_the_snapshot(&reader, &mut selects);

        writer.execute("INSERT INTO t VALUES (3)").unwrap();
        writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        let roots_of_t = root_pages(&writer, "t");
        assert_stale_selects_read_the_snapshot(&reader, &mut selects);

        writer.execute("DROP TABLE t").unwrap();
        writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        writer.execute("CREATE TABLE u(b)").unwrap();
        writer.execute("CREATE INDEX u_b ON u(b)").unwrap();
        writer.execute("INSERT INTO u VALUES (98), (99)").unwrap();
        writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        assert_eq!(
            root_pages(&writer, "u"),
            roots_of_t,
            "u must use the root pages of t again"
        );
        assert_stale_selects_read_the_snapshot(&reader, &mut selects);
    }

    fn assert_stale_selects_read_the_snapshot(reader: &Arc<Connection>, selects: &mut [Statement]) {
        reader.execute("PRAGMA busy_timeout = 100").unwrap();
        for select in selects {
            let reprepares = select.stmt_status(StatementStatusCounter::Reprepare);
            select.reset().unwrap();
            assert_eq!(select.run_collect_rows().unwrap(), vec![row![1], row![2]]);
            assert_eq!(
                select.stmt_status(StatementStatusCounter::Reprepare),
                reprepares + 1
            );
        }
    }

    fn root_pages(conn: &Arc<Connection>, table: &str) -> Vec<Vec<Value>> {
        get_rows(
            conn,
            &format!(
                "SELECT rootpage FROM sqlite_schema WHERE tbl_name = '{table}' ORDER BY rootpage"
            ),
        )
    }
}

/// Concurrent checkpoint + WWC abort stress; oracle is `integrity_check` only.
#[test]
fn test_conflict_abort_ckpt_indexed_update_savepoint_integrity_check() {
    conflict_abort_ckpt_indexed_update_body(MvccTestDbNoConn::new_with_random_db());
}

/// Same workload with passive checkpoint enabled.
#[test]
fn test_conflict_abort_ckpt_indexed_update_savepoint_integrity_check_passive() {
    conflict_abort_ckpt_indexed_update_body(MvccTestDbNoConn::new_with_random_db_passive());
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_cursor_with_btree_and_mvcc_insert_after_checkpoint_repeated_key() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    // First write some rows and checkpoint so data is flushed to BTree file (.db)
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(x integer primary key)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    // Now restart so new connection will have to read data from BTree instead of MVCC.
    db.restart();
    let conn = db.connect();
    // Insert a new row so that we have a gap in the BTree.
    let res = conn.execute("INSERT INTO t VALUES (2)");
    assert!(res.is_err(), "Expected error because key 2 already exists");
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_cursor_with_btree_and_mvcc_seek_after_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    // First write some rows and checkpoint so data is flushed to BTree file (.db)
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(x integer primary key)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    // Now restart so new connection will have to read data from BTree instead of MVCC.
    db.restart();
    let conn = db.connect();
    // Seek to the second row.
    let res = get_rows(&conn, "SELECT * FROM t WHERE x = 2");
    assert_eq!(res.len(), 1);
    assert_eq!(res[0][0].as_int().unwrap(), 2);
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_cursor_with_btree_and_mvcc_delete_after_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    // First write some rows and checkpoint so data is flushed to BTree file (.db)
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(x integer primary key)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    // Now restart so new connection will have to read data from BTree instead of MVCC.
    db.restart();
    let conn = db.connect();
    conn.execute("DELETE FROM t WHERE x = 1").unwrap();
    let rows = get_rows(&conn, "SELECT * FROM t order by x desc");
    assert_eq!(rows.len(), 0);
}

#[test]
fn test_mvcc_checkpoint_insert_or_replace_then_delete_removes_checkpointed_index_entries() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    setup_mvcc_checkpointed_indexed_table(&conn, false);

    conn.execute("INSERT OR REPLACE INTO t(id,a,b) VALUES(5,25,325)")
        .unwrap();
    conn.execute("DELETE FROM t WHERE id=5").unwrap();

    assert_checkpointed_replace_delete_result(&conn);
}

#[test]
fn test_mvcc_checkpoint_update_or_replace_then_delete_removes_checkpointed_index_entries() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    setup_mvcc_checkpointed_indexed_table(&conn, true);

    conn.execute("UPDATE OR REPLACE t SET a=25,b=325 WHERE id=5")
        .unwrap();
    conn.execute("DELETE FROM t WHERE id=5").unwrap();

    assert_checkpointed_replace_delete_result(&conn);
}

#[test]
fn test_mvcc_repeated_delete_after_replace_delete_checkpoint_is_noop() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    setup_mvcc_checkpointed_indexed_table(&conn, false);

    conn.execute("INSERT OR REPLACE INTO t(id,a,b) VALUES(5,25,325)")
        .unwrap();
    conn.execute("DELETE FROM t WHERE id=5").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    conn.execute("DELETE FROM t WHERE id=5").unwrap();

    assert_integrity_ok(&conn);
    let rows = get_rows(&conn, "SELECT id,a,b FROM t ORDER BY id");
    assert_eq!(rows.len(), 4);
}

#[test]
fn test_mvcc_checkpoint_reopen_text_pk_upsert_delete_removes_autoindex_entry() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let mut conn = db.connect();
    conn.execute("PRAGMA journal_mode=mvcc").unwrap();
    conn.execute("CREATE TABLE t(k TEXT PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES('k1','orig')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES('k1','u1') ON CONFLICT(k) DO UPDATE SET v=excluded.v")
        .unwrap();
    conn.execute("INSERT INTO t VALUES('k1','u2') ON CONFLICT(k) DO UPDATE SET v=excluded.v")
        .unwrap();
    conn.execute("COMMIT").unwrap();

    conn.close().unwrap();
    drop(conn);
    db.restart();
    conn = db.connect();
    conn.execute("PRAGMA journal_mode=mvcc").unwrap();
    conn.execute("DELETE FROM t WHERE k='k1'").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    assert_eq!(
        get_rows(&conn, "SELECT count(*) FROM t WHERE k='k1'"),
        vec![vec![Value::from_i64(0)]]
    );
    assert!(get_rows(&conn, "SELECT quote(k), quote(v) FROM t").is_empty());
    assert!(get_rows(
        &conn,
        "SELECT quote(k), quote(v) FROM t NOT INDEXED WHERE k='k1'"
    )
    .is_empty());
    assert_integrity_ok(&conn);
}

#[test]
fn test_mvcc_checkpoint_integrity_after_upsert_with_secondary_indexes() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute(
        "CREATE TABLE t(\
            id INTEGER PRIMARY KEY,\
            owner TEXT NOT NULL,\
            portable_changes TEXT NOT NULL,\
            rev INTEGER NOT NULL DEFAULT 0,\
            note TEXT,\
            bucket INTEGER NOT NULL DEFAULT 0,\
            tag TEXT,\
            status INTEGER NOT NULL DEFAULT 0\
        )",
    )
    .unwrap();
    conn.execute("CREATE INDEX t_owner_rev_idx ON t(owner, rev)")
        .unwrap();
    conn.execute("CREATE INDEX t_note_idx ON t(note)").unwrap();
    conn.execute("CREATE INDEX t_bucket_idx ON t(bucket)")
        .unwrap();
    conn.execute("CREATE INDEX t_tag_idx ON t(tag)").unwrap();
    conn.execute("CREATE INDEX t_status_idx ON t(status)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    for id in 1..=200 {
        conn.execute(format!(
            "INSERT INTO t(id, owner, portable_changes, rev, note, bucket, tag, status) \
             VALUES ({id}, 'owner-{id}', 'portable_changes-{id}', 1, 'note-{id}', {bucket}, 'tag-{tag}', {status}) \
             ON CONFLICT(id) DO UPDATE SET \
                id = excluded.id, \
                owner = excluded.owner, \
                portable_changes = excluded.portable_changes, \
                rev = excluded.rev, \
                note = excluded.note, \
                bucket = excluded.bucket, \
                tag = excluded.tag, \
                status = excluded.status",
            bucket = id % 17,
            tag = id % 7,
            status = id % 9,
        ))
        .unwrap();
    }

    for id in 1..=100 {
        conn.execute(format!(
            "INSERT INTO t(id, owner, portable_changes, rev, note, bucket, tag, status) \
             VALUES ({id}, 'owner-{id}', 'portable_changes-{id}-updated', 2, 'note-{id}-updated', {bucket}, 'tag-{tag}-updated', {status}) \
             ON CONFLICT(id) DO UPDATE SET \
                id = excluded.id, \
                owner = excluded.owner, \
                portable_changes = excluded.portable_changes, \
                rev = excluded.rev, \
                note = excluded.note, \
                bucket = excluded.bucket, \
                tag = excluded.tag, \
                status = excluded.status",
            bucket = (id + 3) % 17,
            tag = (id + 2) % 7,
            status = (id + 1) % 9,
        ))
        .unwrap();
    }

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Test that integrity_check passes after DROP TABLE but before checkpoint.
/// Issue #4975: After checkpointing a table and then dropping it, integrity_check
/// would fail because the dropped table's btree pages still exist but aren't
/// tracked by the schema. The fix is to track dropped root pages until checkpoint.
#[test]
fn test_integrity_check_after_drop_table_before_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_t_data ON t(data)").unwrap();

    // Insert data to force page allocation
    for i in 0..10 {
        let data = format!("data_{i}");
        conn.execute(format!("INSERT INTO t VALUES ({i}, '{data}')"))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop(conn);

    db.restart();

    let conn = db.connect();

    // Now drop table. Before the fix, this would make integrity_check fail because
    // we dropped the table before checkpointing, meaning integrity_check would find
    // pages not being used since we didn't provide root page of table t for checks.
    conn.execute("DROP TABLE t").unwrap();
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Test that integrity_check passes after DROP INDEX but before checkpoint.
/// Issue #4975: After checkpointing an index and then dropping it, integrity_check
/// would fail because the dropped index's btree pages still exist but aren't
/// tracked by the schema. The fix is to track dropped root pages until checkpoint.
#[test]
fn test_integrity_check_after_drop_index_before_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_t_data ON t(data)").unwrap();

    // Insert data to force page allocation
    for i in 0..10 {
        let data = format!("data_{i}");
        conn.execute(format!("INSERT INTO t VALUES ({i}, '{data}')"))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop(conn);

    db.restart();

    let conn = db.connect();

    // Now drop index. Before the fix, this would make integrity_check fail because
    // we dropped the index before checkpointing, meaning integrity_check would find
    // pages not being used since we didn't provide root page of index idx_t_data for checks.
    conn.execute("DROP INDEX idx_t_data").unwrap();
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

#[test]
fn test_integrity_check_after_drop_autoincrement_table_before_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t(data) VALUES ('a')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    conn.execute("DROP TABLE t").unwrap();
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Passive mode: freelist fields must come from the pager's live page 1, not a stale MVCC header.
#[test]
fn test_integrity_check_passive_reads_freelist_from_pager_not_stale_mvcc_header() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    for i in 0..500 {
        conn.execute(format!(
            "INSERT INTO t VALUES ({i}, 'wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww')"
        ))
        .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    let page_count = get_rows(&conn, "PRAGMA page_count")[0][0].as_int().unwrap();
    assert!(page_count > 2, "t should span multiple pages");

    db.get_mvcc_store()
        .with_global_header_mut_for_testing(|header| {
            header.freelist_trunk_page = (page_count as u32).into();
            header.freelist_pages = 1.into();
        })
        .unwrap();

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        &rows[0][0].to_string(),
        "ok",
        "passive integrity_check must read the freelist from the pager's live page 1, not the stale MVCC header"
    );
}

#[test]
fn test_idxdelete_after_truncate_clears_checkpointed_index() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x)")
        .unwrap();
    conn.execute("CREATE INDEX t_x ON t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1,1),(2,2)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("INSERT OR REPLACE INTO t(id,x) VALUES(2,2)")
        .unwrap();
    conn.execute("DELETE FROM t WHERE x>=1").unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(0)]],
        "table rows must be gone after DELETE"
    );
    assert_eq!(
        get_rows(&conn, "SELECT count(*) FROM t WHERE x>=1"),
        vec![vec![Value::from_i64(0)]],
        "checkpointed index currents must not survive IdxDelete"
    );
}

#[test]
fn test_delete_via_unique_index_removes_checkpointed_rows() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, c INTEGER UNIQUE)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 400), (2, 500), (3, 600)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(3)]],
        "truncate must leave the three checkpointed rows"
    );
    assert_eq!(
        get_rows(&conn, "SELECT id FROM t WHERE id = 1"),
        vec![vec![Value::from_i64(1)]],
        "point lookup of checkpointed INTEGER PK must work"
    );
    conn.execute("INSERT INTO t VALUES (4, 100), (5, 200)")
        .unwrap();
    conn.execute("DELETE FROM t WHERE c < 1000").unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(0)]],
        "unique-index DELETE must still visit checkpointed B-tree rows"
    );
}

/// Index rows live in a separate SkipMap from table rows and go through their own
/// GC path (gc_index_row_versions). This SQL-level test creates an indexed table,
/// checkpoints, updates the row (creating superseded index versions), checkpoints
/// again, and verifies the index still returns correct results. Catches regressions
/// where index GC removes versions that the dual cursor still needs.
#[test]
fn test_gc_e2e_index_rows_collected_after_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_val ON t(val)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'alpha')").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'beta')").unwrap();

    // Checkpoint flushes to B-tree and triggers GC on both table and index rows.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // After GC, reads should still work via B-tree fallthrough.
    let rows = get_rows(&conn, "SELECT val FROM t ORDER BY val");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].to_string(), "alpha");
    assert_eq!(rows[1][0].to_string(), "beta");

    // Index scan should also work.
    let rows = get_rows(&conn, "SELECT id FROM t WHERE val = 'alpha'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);

    // Update a row — creates new index versions.
    conn.execute("UPDATE t SET val = 'gamma' WHERE id = 1")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // Old index entry ('alpha') should be gone, new entry ('gamma') visible.
    let rows = get_rows(&conn, "SELECT id FROM t WHERE val = 'alpha'");
    assert_eq!(rows.len(), 0);
    let rows = get_rows(&conn, "SELECT id FROM t WHERE val = 'gamma'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_checkpoint_root_page_mismatch_with_index() {
    // Strategy:
    // 1. Create table1 with index, insert many rows to allocate many pages (e.g., pages 2-30)
    // 2. Create table2 with index (will get negative IDs like -35, -36)
    // 3. Insert into table2
    // 4. Checkpoint - table2 will be allocated to pages 32, 33 (after table1's pages)
    // 5. But schema update will do abs(-35) = 35, abs(-36) = 36 (WRONG!)
    // 6. Query table2 using index - will look for page 36 but data is in page 33

    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();

    // Create MULTIPLE tables to consume enough page numbers
    // so that test_table's allocated pages diverge from abs(negative_id)
    for table_num in 1..=30 {
        conn.execute(format!(
            "CREATE TABLE tbl{table_num} (id INTEGER PRIMARY KEY, data TEXT)",
        ))
        .unwrap();
        conn.execute(format!(
            "CREATE INDEX idx{table_num} ON tbl{table_num}(data)",
        ))
        .unwrap();

        // Insert data to force page allocation
        for i in 0..10 {
            let data = format!("data_{table_num}_{i}");
            conn.execute(format!("INSERT INTO tbl{table_num} VALUES ({i}, '{data}')",))
                .unwrap();
        }
    }

    println!("Created 30 tables with indexes and data");

    // Create test_table with UNIQUE index (auto-created for the key)
    conn.execute("CREATE TABLE test_table (key TEXT PRIMARY KEY, value TEXT)")
        .unwrap();

    // Check test_table's root pages (should be negative)
    let rows = get_rows(
        &conn,
        "SELECT name, rootpage FROM sqlite_schema WHERE tbl_name = 'test_table' ORDER BY name",
    );
    let table_root: i64 = rows
        .iter()
        .find(|r| r[0].to_string() == "test_table")
        .unwrap()[1]
        .to_string()
        .parse()
        .unwrap();
    let index_root: i64 = rows
        .iter()
        .find(|r| r[0].to_string().contains("autoindex"))
        .unwrap()[1]
        .to_string()
        .parse()
        .unwrap();
    assert!(
        table_root < 0,
        "test_table should have negative root before checkpoint"
    );
    assert!(
        index_root < 0,
        "test_table index should have negative root before checkpoint"
    );

    // Insert a row into test_table
    conn.execute("INSERT INTO test_table (key, value) VALUES ('test_key', 'test_value')")
        .unwrap();

    // Verify row exists before checkpoint
    let rows = get_rows(&conn, "SELECT value FROM test_table WHERE key = 'test_key'");
    assert_eq!(rows.len(), 1, "Row should exist before checkpoint");
    assert_eq!(rows[0][0].to_string(), "test_value");

    println!("Inserted row into test_table, verified it exists");

    // Run checkpoint
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    println!("Checkpoint complete");

    // Now try to query using the index - this is where the bug manifests
    // The query will use root_page from schema (e.g., abs(index_root) if bug exists)
    // But data is actually in the correct allocated page
    let rows = get_rows(&conn, "SELECT value FROM test_table WHERE key = 'test_key'");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_string(), "test_value", "Value should match");

    println!("Test passed - row found correctly after checkpoint");
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_checkpoint_drop_table() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, data TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_t_data ON t(data)").unwrap();

    // Insert data to force page allocation
    for i in 0..10 {
        let data = format!("data_{i}");
        conn.execute(format!("INSERT INTO t VALUES ({i}, '{data}')",))
            .unwrap();
    }
    conn.execute("DROP TABLE t").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop(conn);

    db.restart();

    let conn = db.connect();
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// After a DROP TABLE frees pages and a CREATE INDEX reuses one of those
/// freed pages as its new root, a subsequent checkpoint must not use the
/// stale table cursor (which lacks index_info) when writing index rows.
#[test]
fn test_checkpoint_drop_table_then_create_index_page_reuse() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO a VALUES(1,'x')").unwrap();
    conn.execute("INSERT INTO b VALUES(1,'y')").unwrap();
    // First checkpoint writes both tables to the B-tree.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // DROP TABLE a frees its root page; CREATE INDEX may reuse it.
    conn.execute("DROP TABLE a").unwrap();
    conn.execute("CREATE INDEX new_b_v ON b(v)").unwrap();
    // Second checkpoint must handle the page reuse without panicking.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    drop(conn);

    db.restart();

    let conn = db.connect();
    let rows = get_rows(&conn, "SELECT * FROM b");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_string(), "1");
    assert_eq!(rows[0][1].to_string(), "y");

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// After checkpoint + GC, checkpointed current versions are removed from
/// the SkipMap. Readers must still see the data via B-tree fallthrough.
#[test]
fn test_gc_e2e_checkpointed_row_readable_after_gc() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'hello')").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'world')").unwrap();

    // Checkpoint flushes to B-tree and triggers GC.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // After GC, SkipMap currents that Truncate already wrote to the B-tree are
    // gone; reads fall through to the B-tree.
    let rows = get_rows(&conn, "SELECT id, val FROM t ORDER BY id");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "hello");
    assert_eq!(rows[1][0].as_int().unwrap(), 2);
    assert_eq!(rows[1][1].to_string(), "world");

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Multiple checkpoints with interleaved writes. Each checkpoint triggers GC.
/// Verifies cumulative correctness across GC cycles.
#[test]
fn test_gc_e2e_multiple_checkpoint_gc_cycles() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, val INTEGER)")
        .unwrap();

    for i in 1..=5 {
        conn.execute(format!("INSERT INTO t VALUES ({i}, {i})"))
            .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // Delete rows 2, 4 and update row 3.
    conn.execute("DELETE FROM t WHERE id IN (2, 4)").unwrap();
    conn.execute("UPDATE t SET val = 30 WHERE id = 3").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // Insert row 6, delete row 1.
    conn.execute("INSERT INTO t VALUES (6, 6)").unwrap();
    conn.execute("DELETE FROM t WHERE id = 1").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "SELECT id, val FROM t ORDER BY id");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0].as_int().unwrap(), 3);
    assert_eq!(rows[0][1].as_int().unwrap(), 30);
    assert_eq!(rows[1][0].as_int().unwrap(), 5);
    assert_eq!(rows[1][1].as_int().unwrap(), 5);
    assert_eq!(rows[2][0].as_int().unwrap(), 6);
    assert_eq!(rows[2][1].as_int().unwrap(), 6);

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Elle list-append: `INSERT ... ON CONFLICT(key) DO UPDATE` against a unique
/// index whose only copy of the key lives in the SkipMap.
///
/// CREATE TABLE is checkpointed so the unique-index root is readable. The
/// user row is not. `durable_txid_max` is then raised, which used to be enough
/// for Truncate Rule 3 to reclaim that unwritten current; fallthrough then hit
/// an empty unique index (`["r", "k9", []]`) and a later insert forked a second
/// rowid (`incompatible-order`). Unique `WHERE key =` can hide that fork, so
/// the assertion is a table scan of `rowid`.
#[test]
fn test_gc_unwritten_text_pk_upsert_does_not_fork() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let mv = db.get_mvcc_store();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    conn.execute("CREATE TABLE t(key TEXT PRIMARY KEY, vals TEXT NOT NULL DEFAULT '')")
        .unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("INSERT INTO t VALUES ('k9', '1')").unwrap();
    assert!(
        unique_index_btree_is_allocated(&mv),
        "CREATE TABLE must publish the unique index so fallthrough can hit an empty btree"
    );

    let older = db.connect();
    older.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        get_rows(&older, "SELECT vals FROM t WHERE key = 'k9'"),
        vec![vec![Value::from_text("1")]]
    );

    mv.set_durable_txid_max_for_testing(u64::MAX);
    for _ in 0..4 {
        mv.gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC);
    }
    mv.drop_unused_row_versions();
    assert!(
        skipmap_has_unmaterialized_index_current(&mv),
        "GC must keep a unique-index current that no checkpoint wrote"
    );

    let newer = db.connect();
    newer.execute("BEGIN CONCURRENT").unwrap();
    let read = get_rows(&newer, "SELECT vals FROM t WHERE key = 'k9'");
    assert_eq!(
        read,
        vec![vec![Value::from_text("1")]],
        "unique lookup must still see k9 after GC"
    );
    newer
        .execute(
            "INSERT INTO t (key, vals) VALUES ('k9', '2') \
             ON CONFLICT(key) DO UPDATE SET vals = CASE \
               WHEN vals = '' THEN '2' \
               ELSE vals || ',' || '2' \
             END",
        )
        .unwrap();
    newer.execute("COMMIT").unwrap();
    older.execute("COMMIT").unwrap();

    let rows = get_rows(&conn, "SELECT rowid, key, vals FROM t ORDER BY rowid");
    assert_eq!(rows.len(), 1, "forked into two rows for k9: {rows:?}");
    assert_eq!(rows[0][1].to_string(), "k9");
    let vals = rows[0][2].to_string();
    assert!(vals.starts_with("1,"), "lost the SkipMap prefix: {vals}");
}

/// Same shape as `test_gc_unwritten_text_pk_upsert_does_not_fork`, but a real
/// checkpoint writes the unique-index key first, so GC may reclaim the chain.
/// Elle list-append must then read its own append back in the same txn instead
/// of `[]` from the B-tree.
#[test]
fn test_gc_reclaimed_text_pk_same_txn_sees_own_append() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let mv = db.get_mvcc_store();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    conn.execute("CREATE TABLE t(key TEXT PRIMARY KEY, vals TEXT NOT NULL DEFAULT '')")
        .unwrap();
    conn.execute("INSERT INTO t VALUES ('k6', '1')").unwrap();
    assert!(
        unique_index_btree_is_allocated(&mv),
        "CREATE TABLE must publish the unique index"
    );

    mv.set_durable_txid_max_for_testing(u64::MAX);
    for _ in 0..4 {
        mv.gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC);
    }
    mv.drop_unused_row_versions();

    let newer = db.connect();
    newer.execute("BEGIN CONCURRENT").unwrap();
    let before = get_rows(&newer, "SELECT vals FROM t WHERE key = 'k6'");
    assert_eq!(
        before,
        vec![vec![Value::from_text("1")]],
        "unique lookup must still see k6 after the chain was reclaimed"
    );
    newer
        .execute(
            "INSERT INTO t (key, vals) VALUES ('k6', '2') \
             ON CONFLICT(key) DO UPDATE SET vals = CASE \
               WHEN vals = '' THEN '2' \
               ELSE vals || ',' || '2' \
             END",
        )
        .unwrap();
    let after = get_rows(&newer, "SELECT vals FROM t WHERE key = 'k6'");
    assert_eq!(
        after,
        vec![vec![Value::from_text("1,2")]],
        "same txn must see its own unique append, got {after:?}"
    );
    newer.execute("COMMIT").unwrap();

    let rows = get_rows(&conn, "SELECT rowid, key, vals FROM t ORDER BY rowid");
    let k6: Vec<_> = rows.iter().filter(|r| r[1].to_string() == "k6").collect();
    assert_eq!(k6.len(), 1, "forked k6: {rows:?}");
    let vals = k6[0][2].to_string();
    assert!(vals.starts_with("1,"), "lost the SkipMap prefix: {vals}");
}

#[test]
fn test_gc_unstamped_text_pk_unique_lookup_still_sees_key() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let mv = db.get_mvcc_store();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    conn.execute("CREATE TABLE t(key TEXT PRIMARY KEY, vals TEXT NOT NULL DEFAULT '')")
        .unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("INSERT INTO t VALUES ('k7', '1')").unwrap();
    assert!(
        unique_index_btree_is_allocated(&mv),
        "CREATE TABLE must publish the unique index so fallthrough can hit an empty btree"
    );

    mv.set_durable_txid_max_for_testing(u64::MAX);
    for _ in 0..4 {
        mv.gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC);
    }
    mv.drop_unused_row_versions();
    assert!(
        skipmap_has_unmaterialized_index_current(&mv),
        "Passive GC must not drop an index current that was never written"
    );

    let read = get_rows(&conn, "SELECT vals FROM t WHERE key = 'k7'");
    assert_eq!(
        read,
        vec![vec![Value::from_text("1")]],
        "unique lookup must still see k7 after unstamped Passive GC"
    );
}

/// A reader that has already selected a multi-column row must keep seeing every
/// column after GC. No checkpoint ran, so the SkipMap holds the only copy and
/// GC must keep it even though `durable_txid_max` claims everything is durable.
#[test]
fn test_gc_keeps_columns_of_positioned_reader() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let mv = db.get_mvcc_store();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, c INT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10, 20, 30)")
        .unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let before = get_rows(&reader, "SELECT a, b, c FROM t WHERE id = 1");
    assert_eq!(
        before,
        vec![vec![
            Value::from_i64(10),
            Value::from_i64(20),
            Value::from_i64(30)
        ]]
    );

    let versions_before_gc = skipmap_version_count(&mv);
    mv.set_durable_txid_max_for_testing(u64::MAX);
    for _ in 0..4 {
        mv.gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC);
    }
    mv.drop_unused_row_versions();
    assert_eq!(
        skipmap_version_count(&mv),
        versions_before_gc,
        "GC must keep live versions no checkpoint ever wrote"
    );

    let after = get_rows(&reader, "SELECT a, b, c FROM t WHERE id = 1");
    assert_eq!(after, before, "must not get NULL or empty columns after GC");
    reader.execute("COMMIT").unwrap();
}

/// After Passive WAL backfill + DB fsync, `BEGIN CONCURRENT` on another
/// connection must not Busy. Publishing `nbackfills == max_frame` while
/// exclusive `read_locks[0]` is still held forces every new begin onto slot 0.
#[test]
fn mvcc_passive_begin_concurrent_after_backfill_does_not_busy() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let mv = db.get_mvcc_store();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, data TEXT NOT NULL)")
        .unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    for i in 0..50 {
        conn.execute(format!("INSERT INTO t VALUES ({i}, 'seed')"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    let pager = conn.get_pager();
    let mut checkpoint_sm = CheckpointStateMachine::new(
        pager.clone(),
        mv,
        conn.clone(),
        true,
        conn.get_sync_mode(),
        turso_core::MAIN_DB_ID,
        CheckpointMode::Passive {
            upper_bound_inclusive: None,
        },
    );

    let mut reached_tail = false;
    for _ in 0..50_000 {
        match checkpoint_sm.state() {
            CheckpointState::TruncateLogicalLog
            | CheckpointState::TruncateWal
            | CheckpointState::GcTableRows { .. }
            | CheckpointState::GcIndexRows { .. } => {
                reached_tail = true;
                break;
            }
            _ => {}
        }
        match checkpoint_sm.step(&()).unwrap() {
            TransitionResult::Io(io) => io.wait(pager.io.as_ref()).unwrap(),
            TransitionResult::Continue => {}
            TransitionResult::Done(_) => {
                panic!("checkpoint finished before the post-backfill tail")
            }
        }
    }
    assert!(
        reached_tail,
        "passive checkpoint must reach the post-backfill tail with frames to backfill"
    );

    let max_frame = pager.wal_max_frame().unwrap();
    let nbackfills = pager.wal_backfill_frame().unwrap();
    assert!(
        max_frame > 0,
        "setup must leave WAL frames to backfill, max_frame={max_frame}"
    );
    if max_frame == nbackfills {
        assert!(
            db.get_db().wal_read_lock_0_is_free_for_testing(),
            "nbackfills==max_frame ({max_frame}) must not overlap exclusive read_locks[0]"
        );
    }

    let writer = db.connect();
    writer.execute("BEGIN CONCURRENT").expect(
        "BEGIN CONCURRENT must succeed after Passive backfill while the checkpointer still runs",
    );
    writer
        .execute("INSERT INTO t VALUES (1000, 'during')")
        .unwrap();
    writer.execute("COMMIT").unwrap();

    loop {
        match checkpoint_sm.step(&()).unwrap() {
            TransitionResult::Io(io) => io.wait(pager.io.as_ref()).unwrap(),
            TransitionResult::Continue => {}
            TransitionResult::Done(_) => break,
        }
    }

    let wal_bf = pager.wal_backfill_frame().unwrap_or(0);
    assert!(
        wal_bf > 0,
        "passive checkpoint must still publish nbackfills, got {wal_bf}"
    );
}

/// After concurrent autoincrement inserts and a checkpoint, sqlite_sequence
/// must reflect the true maximum rowid.
#[test]
fn test_autoincrement_sqlite_sequence_after_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn1 = db.connect();

    conn1
        .execute("CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT, b TEXT)")
        .unwrap();

    // Insert several rows from separate transactions
    conn1.execute("BEGIN CONCURRENT").unwrap();
    conn1.execute("INSERT INTO t(b) VALUES ('row1')").unwrap();
    conn1.execute("COMMIT").unwrap();

    let conn2 = db.connect();
    conn2.execute("BEGIN CONCURRENT").unwrap();
    conn2.execute("INSERT INTO t(b) VALUES ('row2')").unwrap();
    conn2.execute("COMMIT").unwrap();

    // Force a checkpoint to flush autoincrement entries
    conn1.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    // After checkpoint, sqlite_sequence should have the correct max (2)
    let rows = get_rows(&conn1, "SELECT seq FROM sqlite_sequence WHERE name = 't'");
    assert_eq!(rows.len(), 1, "sqlite_sequence should have entry for 't'");
    let seq = rows[0][0].as_int().unwrap();
    assert_eq!(seq, 2, "sqlite_sequence should reflect the max rowid");

    // A subsequent insert should get rowid 3
    conn1.execute("INSERT INTO t(b) VALUES ('row3')").unwrap();
    let rows = get_rows(&conn1, "SELECT MAX(a) FROM t");
    assert_eq!(rows[0][0].as_int().unwrap(), 3);
}

/// Reproducer for a bug where log replay after checkpoint-restart-checkpoint-restart
/// panics with "table id that does not exist in the table_id_to_rootpage map".
///
/// The scenario from the simulator:
/// 1. Create many tables, insert data, checkpoint (tables get positive root pages)
/// 2. Restart (recovery rebuilds table_id_to_rootpage from btree schema)
/// 3. Create more tables + insert into old and new tables
/// 4. Checkpoint (all tables now have positive root pages, log is truncated)
/// 5. Insert more data into all tables (un-checkpointed, written to log with
///    table IDs assigned in this server incarnation)
/// 6. Restart → bootstrap rebuilds map from btree root pages, then log replay
///    sees row inserts for table IDs that may not match the bootstrap mapping
#[test]
fn test_recovery_many_tables_checkpoint_restart_checkpoint_restart() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let num_initial_tables = 50;
    let num_extra_tables = 30;

    // Step 1: Create many tables, insert data, checkpoint
    {
        let conn = db.connect();
        for i in 0..num_initial_tables {
            conn.execute(format!("CREATE TABLE t{i}(id INTEGER PRIMARY KEY, v TEXT)"))
                .unwrap();
            conn.execute(format!("INSERT INTO t{i} VALUES (1, 'init')"))
                .unwrap();
        }
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }

    // Step 2: Restart (simulates server redeploy)
    db.restart();

    // Step 3: Create more tables + insert into old tables, then checkpoint
    {
        let conn = db.connect();
        // Create new tables (these get new negative table IDs)
        for i in 0..num_extra_tables {
            conn.execute(format!(
                "CREATE TABLE extra{i}(id INTEGER PRIMARY KEY, v TEXT)"
            ))
            .unwrap();
            conn.execute(format!("INSERT INTO extra{i} VALUES (1, 'extra')"))
                .unwrap();
        }
        // Insert into the original tables
        for i in 0..num_initial_tables {
            conn.execute(format!("INSERT INTO t{i} VALUES (2, 'after_restart')"))
                .unwrap();
        }
        // Step 4: Checkpoint - all tables get positive root pages, log truncated
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        // Step 5: More writes after checkpoint (un-checkpointed, in the log)
        for i in 0..num_initial_tables {
            conn.execute(format!("INSERT INTO t{i} VALUES (3, 'post_ckpt2')"))
                .unwrap();
        }
        for i in 0..num_extra_tables {
            conn.execute(format!(
                "INSERT INTO extra{i} VALUES (2, 'extra_post_ckpt')"
            ))
            .unwrap();
        }
        conn.close().unwrap();
    }

    // Step 6: Restart again - log replay should not panic
    db.restart();

    // Verify data integrity
    {
        let conn = db.connect();
        for i in 0..num_initial_tables {
            let rows = get_rows(&conn, &format!("SELECT id, v FROM t{i} ORDER BY id"));
            assert_eq!(
                rows.len(),
                3,
                "table t{i} should have 3 rows, got {}",
                rows.len()
            );
        }
        for i in 0..num_extra_tables {
            let rows = get_rows(&conn, &format!("SELECT id, v FROM extra{i} ORDER BY id"));
            assert_eq!(
                rows.len(),
                2,
                "table extra{i} should have 2 rows, got {}",
                rows.len()
            );
        }
    }
}

/// What this test checks: CREATE SEQUENCE + DROP SEQUENCE between checkpoints must not
/// crash the checkpoint when it tries to delete the sqlite_schema row from the B-tree.
///
/// Why this matters: Sequence schema rows have type="sequence" and rootpage=0, so they
/// are not recognized by `sqlite_schema_btree_identity()`. Without a fix, the checkpoint
/// adds them to the write_set via the `is_schema_delete` path (for tracking destroyed
/// tables), but the WriteRow handler then tries to B-tree-delete a row that was never
/// checkpointed, causing "MVCC delete: rowid N not found".
#[test]
fn test_checkpoint_after_create_and_drop_sequence() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();

    conn.execute("CREATE SEQUENCE seq1").unwrap();
    conn.execute("DROP SEQUENCE seq1").unwrap();

    // This checkpoint should not crash. The sqlite_schema row for seq1 was
    // created and deleted without an intervening checkpoint, so it does not
    // exist in the B-tree.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// A checkpoint of an attached database compacts the sequences of that database,
/// not those of `main`. Before, it read the sequences of `main` and looked up their
/// root pages in the MVCC store of the attached database.
#[test]
fn test_attached_checkpoint_ignores_main_sequences() {
    // An AUTOINCREMENT table has an internal sequence too.
    for main_sequence_sql in [
        &["CREATE SEQUENCE s"][..],
        &[
            "CREATE TABLE m(id INTEGER PRIMARY KEY AUTOINCREMENT, x)",
            "INSERT INTO m(x) VALUES (1)",
        ],
    ] {
        let db =
            MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
        let aux_dir = tempfile::TempDir::new().unwrap();
        let aux_path = aux_dir.path().join("aux.db");
        let conn = db.connect();

        for sql in main_sequence_sql {
            conn.execute(sql).unwrap();
        }
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))
            .unwrap();
        conn.execute("PRAGMA aux.journal_mode = 'mvcc'").unwrap();
        conn.execute("CREATE TABLE aux.t(x)").unwrap();
        // No table of aux has the root page of the backing table of the sequence.
        assert_eq!(
            get_rows(&conn, "PRAGMA aux.wal_checkpoint(TRUNCATE)"),
            vec![vec![
                Value::from_i64(0),
                Value::from_i64(0),
                Value::from_i64(0)
            ]],
            "{main_sequence_sql:?}"
        );
    }
}

#[test]
fn test_attached_checkpoint_keeps_rows_of_table_at_main_sequence_root_page() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
    let aux_dir = tempfile::TempDir::new().unwrap();
    let aux_path = aux_dir.path().join("aux.db");
    let conn = db.connect();

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))
        .unwrap();
    conn.execute("PRAGMA aux.journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE aux.a(x)").unwrap();
    conn.execute("INSERT INTO aux.a VALUES ('one'), ('two'), ('three')")
        .unwrap();
    conn.execute("PRAGMA aux.wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("CREATE SEQUENCE s").unwrap();
    conn.execute("SELECT nextval('s')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    // `aux.a` and the backing table of `s` in main have the same root page.
    let root_of = |sql: &str| get_rows(&conn, sql)[0][0].clone();
    assert_eq!(
        root_of("SELECT rootpage FROM aux.sqlite_schema WHERE name = 'a'"),
        root_of("SELECT rootpage FROM main.sqlite_schema WHERE name = '__turso_internal_seq_s'")
    );
    conn.execute("INSERT INTO aux.a VALUES ('four')").unwrap();
    conn.execute("PRAGMA aux.wal_checkpoint(TRUNCATE)").unwrap();

    let expected = vec![
        vec![Value::from_i64(1), Value::build_text("one")],
        vec![Value::from_i64(2), Value::build_text("two")],
        vec![Value::from_i64(3), Value::build_text("three")],
        vec![Value::from_i64(4), Value::build_text("four")],
    ];
    assert_eq!(
        get_rows(&conn, "SELECT rowid, x FROM aux.a ORDER BY rowid"),
        expected
    );
    let reader = db.connect();
    reader
        .execute(format!("ATTACH '{}' AS aux", aux_path.display()))
        .unwrap();
    assert_eq!(
        get_rows(&reader, "SELECT rowid, x FROM aux.a ORDER BY rowid"),
        expected
    );
}

/// A checkpoint of an attached database compacts the backing tables of the
/// sequences of that database to one row, as a checkpoint of `main` does for `main`.
#[test]
fn test_attached_checkpoint_compacts_attached_sequences() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
    let aux_dir = tempfile::TempDir::new().unwrap();
    let aux_path = aux_dir.path().join("aux.db");
    let conn = db.connect();

    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))
        .unwrap();
    conn.execute("PRAGMA aux.journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE SEQUENCE aux.s").unwrap();
    // The first checkpoint gives the backing table a positive root page. The
    // second one compacts the rows that the nextval calls after it appended.
    for _ in 0..2 {
        for _ in 0..2 {
            conn.execute("BEGIN CONCURRENT").unwrap();
            conn.execute("SELECT nextval('aux.s')").unwrap();
            conn.execute("COMMIT").unwrap();
        }
        conn.execute("PRAGMA aux.wal_checkpoint(TRUNCATE)").unwrap();
    }
    assert_eq!(
        get_rows(&conn, "SELECT value FROM aux.__turso_internal_seq_s"),
        vec![vec![Value::from_i64(4)]]
    );
    assert_eq!(
        get_rows(&conn, "SELECT nextval('aux.s')"),
        vec![vec![Value::from_i64(5)]]
    );
}

#[test]
fn test_checkpoint_seek_skip_divider_reinsert_loses_row() {
    let _ = tracing_subscriber::fmt::try_init();
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    // Same shape as the stress table hot_floor_424: tiny rows, rowid-alias PK.
    conn.execute("CREATE TABLE t (v REAL NOT NULL, pk INTEGER PRIMARY KEY)")
        .unwrap();
    // Bulk-load in ONE transaction => one checkpoint pass bulk-inserts ascending and
    // splits the btree, creating dividers (~every 250 rows at this record size).
    conn.execute("BEGIN").unwrap();
    for i in 0..1000 {
        conn.execute(format!("INSERT INTO t VALUES ({}.5, {})", i % 7, i))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    conn.execute("BEGIN").unwrap();
    for i in (0..1000).filter(|i| i % 5 == 3) {
        conn.execute(format!("DELETE FROM t WHERE pk = {i}"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    for g in 1..400i64 {
        conn.execute(format!("DELETE FROM t WHERE pk = {g}"))
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute(format!("INSERT OR REPLACE INTO t VALUES (1.25, {})", g - 1))
            .unwrap();
        conn.execute(format!("INSERT INTO t VALUES (2.5, {g})"))
            .unwrap();
        conn.execute("COMMIT").unwrap();
        let rows = get_rows(&conn, &format!("SELECT pk FROM t WHERE pk = {g}"));
        assert_eq!(
            rows.len(),
            1,
            "rowid {g} vanished from point lookup after re-insert \
             (checkpoint seek-skip wrote it on the wrong side of the divider)"
        );
    }
}

/// Regression test for https://github.com/tursodatabase/turso/issues/7642.
///
/// A checkpoint that hits `max_page_count` must not leave the connection with
/// a physical root mapping for a page that was never written to the database.
#[test]
fn test_read_after_database_full_checkpoint_remains_usable() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("PRAGMA max_page_count = 5").unwrap();
    conn.execute("CREATE TABLE t(x TEXT)").unwrap();
    conn.execute(
        "INSERT INTO t
         SELECT printf('%.*c', 1800, 'x')
           FROM generate_series(1, 60)",
    )
    .unwrap();

    expect_database_full_checkpoint(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"));

    let mut read = conn.prepare("SELECT count(*) FROM t").unwrap();
    let rows = read
        .run_collect_rows()
        .expect("read after failed checkpoint must not short-read an unwritten root page");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 60);
}

/// Regression test for https://github.com/tursodatabase/turso/issues/7642.
///
/// A failed automatic checkpoint must not persist an UPDATE against a recycled
/// root belonging to a different table when the database is reopened.
#[test]
fn test_auto_checkpoint_update_stays_with_source_table_after_restart() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        prepare_recycled_root_pages_for_failed_checkpoint(&conn);
        conn.execute("PRAGMA max_page_count = 6").unwrap();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn.execute(
            "INSERT INTO t
             SELECT value, 't' || value, zeroblob(1800)
               FROM generate_series(1, 60)",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES(1000, 't_old', zeroblob(1800))")
            .unwrap();
        conn.execute("INSERT INTO u VALUES(1000, 'u_old', zeroblob(1800))")
            .unwrap();
        conn.execute("COMMIT").unwrap();
        conn.execute("UPDATE t SET x = 't_updated_by_auto_case' WHERE id = 1000")
            .unwrap();

        assert_table_row(&conn, "t", 1000, Some("t_updated_by_auto_case"));
        assert_table_row(&conn, "u", 1000, Some("u_old"));
    }

    db.restart();
    let conn = db.connect();
    assert_table_row(&conn, "t", 1000, Some("t_updated_by_auto_case"));
    assert_table_row(&conn, "u", 1000, Some("u_old"));
    assert_table_counts(&conn, 61, 1);
    assert_integrity_ok(&conn);
}

/// Regression test for https://github.com/tursodatabase/turso/issues/7642.
///
/// A DELETE issued after a failed checkpoint must remain attached to its
/// source table both before and after recovery.
#[test]
fn test_delete_after_failed_checkpoint_stays_with_source_table() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        prepare_recycled_root_pages_for_failed_checkpoint(&conn);
        conn.execute("PRAGMA max_page_count = 6").unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn.execute(
            "INSERT INTO t
             SELECT value, 't' || value, zeroblob(1800)
               FROM generate_series(1, 60)",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES(1000, 't_victim', zeroblob(1800))")
            .unwrap();
        conn.execute("INSERT INTO u VALUES(1000, 'u_victim', zeroblob(1800))")
            .unwrap();

        expect_database_full_checkpoint(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"));
        conn.execute("DELETE FROM t WHERE id = 1000").unwrap();

        assert_table_row(&conn, "t", 1000, None);
        assert_table_row(&conn, "u", 1000, Some("u_victim"));
        assert_table_counts(&conn, 60, 1);
    }

    db.restart();
    let conn = db.connect();
    assert_table_row(&conn, "t", 1000, None);
    assert_table_row(&conn, "u", 1000, Some("u_victim"));
    assert_table_counts(&conn, 60, 1);
    assert_integrity_ok(&conn);
}

/// Regression test for https://github.com/tursodatabase/turso/issues/7642.
///
/// A failed checkpoint on one connection must not poison the shared root map
/// used by a subsequent writer connection.
#[test]
fn test_failed_checkpoint_does_not_move_other_connection_insert() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn1 = db.connect();
        let conn2 = db.connect();
        prepare_recycled_root_pages_for_failed_checkpoint(&conn1);
        conn1.execute("PRAGMA max_page_count = 6").unwrap();
        conn1
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn1
            .execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn1
            .execute(
                "INSERT INTO t
                 SELECT value, 't' || value, zeroblob(1800)
                   FROM generate_series(1, 60)",
            )
            .unwrap();

        expect_database_full_checkpoint(conn1.execute("PRAGMA wal_checkpoint(TRUNCATE)"));
        conn2
            .execute("INSERT INTO t VALUES(1000, 'conn2_after_leak', zeroblob(1800))")
            .unwrap();

        assert_table_row(&conn2, "t", 1000, Some("conn2_after_leak"));
        assert_table_row(&conn2, "u", 1000, None);
        assert_table_counts(&conn2, 61, 0);
    }

    db.restart();
    let conn = db.connect();
    assert_table_row(&conn, "t", 1000, Some("conn2_after_leak"));
    assert_table_row(&conn, "u", 1000, None);
    assert_table_counts(&conn, 61, 0);
    assert_integrity_ok(&conn);
}

/// Regression test for https://github.com/tursodatabase/turso/issues/7642.
///
/// Replaying a row against the wrong table must not create a table/index
/// split-brain that only becomes visible after a later successful checkpoint.
#[test]
fn test_failed_checkpoint_preserves_secondary_index_consistency() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        prepare_recycled_root_pages_for_failed_checkpoint(&conn);
        conn.execute("PRAGMA max_page_count = 6").unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
            .unwrap();
        conn.execute("CREATE INDEX ux ON u(x)").unwrap();
        conn.execute(
            "INSERT INTO t
             SELECT value, 't' || value, zeroblob(1800)
               FROM generate_series(1, 60)",
        )
        .unwrap();

        expect_database_full_checkpoint(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)"));
        conn.execute("INSERT INTO t VALUES(1000, 'missing_u_index', zeroblob(1800))")
            .unwrap();
    }

    db.restart();
    let conn = db.connect();
    let indexed = get_rows(
        &conn,
        "SELECT id, x FROM u INDEXED BY ux WHERE x = 'missing_u_index'",
    );
    let scanned = get_rows(
        &conn,
        "SELECT id, x FROM u NOT INDEXED WHERE x = 'missing_u_index'",
    );
    assert_eq!(
        indexed, scanned,
        "secondary-index lookup and table scan must agree after recovery"
    );
    assert!(
        scanned.is_empty(),
        "a row inserted into t must not recover under u: {scanned:?}"
    );
    assert_table_row(&conn, "t", 1000, Some("missing_u_index"));
    assert_table_row(&conn, "u", 1000, None);
    assert_integrity_ok(&conn);

    conn.execute("PRAGMA max_page_count = 1000").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_integrity_ok(&conn);
}

/// Documents *why* Truncate Finalize always sees an idle LWM, which is what lets its
/// Rule 3 pass drop sole current versions: acquiring `blocking_checkpoint_lock` for
/// write cannot succeed while any MVCC transaction — even a read-only one — is still
/// open, because `begin_tx` holds the read side of that same lock for the
/// transaction's entire lifetime. Passive never takes this lock around its write phase
/// (that exclusion is exactly the throughput it exists to avoid), so it has to test
/// `lwm == u64::MAX` directly instead — see
/// `passive_reader_snapshot_survives_later_write_after_row_versions_gc` and the
/// `gc_version_chain` doc comment.
#[test]
fn truncate_checkpoint_is_busy_while_a_reader_transaction_is_open() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1000)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        get_rows(&reader, "SELECT bal FROM t WHERE id = 1"),
        vec![vec![Value::from_i64(1000)]]
    );

    let writer = db.connect();
    writer.execute("BEGIN CONCURRENT").unwrap();
    writer
        .execute("UPDATE t SET bal = 2000 WHERE id = 1")
        .unwrap();
    writer.execute("COMMIT").unwrap();
    assert!(
        matches!(
            writer.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
            Err(LimboError::Busy)
        ),
        "a second Truncate must not be able to run while the earlier reader transaction is open"
    );

    reader.execute("COMMIT").unwrap();
    // Now that the reader is gone, Truncate can proceed.
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

#[test]
fn late_commit_of_low_rowid_is_written_by_the_next_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db_passive();
    {
        let setup = db.connect();
        setup
            .execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        setup
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        setup.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

        let slow = db.connect();
        slow.execute("BEGIN CONCURRENT").unwrap();
        slow.execute("INSERT INTO t VALUES (100, 'slow')").unwrap();

        let fast = db.connect();
        fast.execute("INSERT INTO t VALUES (101, 'fast')").unwrap();
        fast.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

        slow.execute("COMMIT").unwrap();
        fast.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    db.restart();
    let conn = db.connect();
    let ids: Vec<i64> = get_rows(&conn, "SELECT id FROM t ORDER BY id")
        .iter()
        .map(|row| row[0].as_int().unwrap())
        .collect();
    assert_eq!(ids, vec![100, 101]);
}

#[test]
fn index_row_updated_after_checkpoint_is_written_by_the_next_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db_passive();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        conn.execute("UPDATE t SET v = 'b' WHERE id = 1").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    db.restart();
    let conn = db.connect();
    let by_new = get_rows(&conn, "SELECT id FROM t INDEXED BY t_v WHERE v = 'b'");
    assert_eq!(
        by_new.len(),
        1,
        "index entry for the updated value is missing"
    );
    let by_old = get_rows(&conn, "SELECT id FROM t INDEXED BY t_v WHERE v = 'a'");
    assert!(by_old.is_empty(), "stale index entry survived: {by_old:?}");
    let integrity = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(integrity[0][0].to_string(), "ok");
}

#[test]
fn recovered_rows_are_written_by_the_first_checkpoint_after_restart() {
    let mut db = MvccTestDbNoConn::new_with_random_db_passive();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    }
    db.restart();
    {
        let conn = db.connect();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    db.restart();
    let conn = db.connect();
    let rows = get_rows(&conn, "SELECT id, v FROM t");
    assert_eq!(
        rows.len(),
        1,
        "row replayed from the logical log was not checkpointed: {rows:?}"
    );
}

/// A passive checkpoint runs while a COMMIT rewrites its row versions from its
/// transaction id to its timestamp, and stamps those versions as written. The
/// rewrite must keep the stamps: the checkpoint removed the keys from the dirty
/// set, so no later checkpoint stamps them again, and GC would never drop the
/// versions.
///
/// The checkpoint includes the rows of the COMMIT only if its snapshot reaches
/// a later commit B, so B must finish while the COMMIT is still in the rewrite.
/// Without group commit, the COMMIT waits in BuildLogRecord with its end
/// timestamp while B commits. With group commit, a leader writes the record of
/// the COMMIT and finishes first.
#[test]
fn checkpoint_during_commit_rewrite_keeps_written_versions_collectable() {
    rewrite_window_checkpoint_test(false, CommitEnd::Finish);
}

/// Same as above, with the COMMIT written by a group commit leader.
#[test]
fn checkpoint_during_group_commit_rewrite_keeps_written_versions_collectable() {
    rewrite_window_checkpoint_test(true, CommitEnd::Finish);
}

/// Same as above, but the COMMIT statement is dropped in the rewrite window,
/// so the rest of the rewrite runs when the dropped statement is cleaned up.
#[test]
fn checkpoint_during_dropped_commit_rewrite_keeps_written_versions_collectable() {
    rewrite_window_checkpoint_test(false, CommitEnd::Drop);
}

/// How [`rewrite_window_checkpoint_test`] ends the COMMIT it paused.
#[derive(Clone, Copy)]
enum CommitEnd {
    Finish,
    Drop,
}

fn rewrite_window_checkpoint_test(group_commit: bool, commit_end: CommitEnd) {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let setup = db.connect();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    setup
        .execute(if group_commit {
            "PRAGMA mvcc_group_commit = yes"
        } else {
            "PRAGMA mvcc_group_commit = no"
        })
        .unwrap();
    setup
        .execute("CREATE TABLE t(pk INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    let store = store(&setup);
    let table = btree_id(&setup, "t");

    // An open reader keeps GC from dropping the last version of a row, so the
    // versions stamped during the rewrite are still in memory after it.
    let reader = db.connect();
    reader.execute("BEGIN").unwrap();
    assert_eq!(
        get_rows(&reader, "SELECT count(*) FROM t")[0][0],
        Value::from_i64(0)
    );

    // More rows than one step of BuildLogRecord or of the rewrite handles, so
    // both yield before they are done.
    let conn_a = db.connect();
    conn_a.execute("BEGIN CONCURRENT").unwrap();
    for pk in 1..=1100 {
        conn_a
            .execute(format!("INSERT INTO t VALUES ({pk}, {pk})"))
            .unwrap();
    }
    let tx_a = conn_a.get_mv_tx().unwrap().0;
    let mut commit_a = conn_a.prepare("COMMIT").unwrap();

    let conn_leader = db.connect();
    let conn_b = db.connect();
    if group_commit {
        // The leader waits for the commit lock first and A second, so the
        // leader writes the records of both.
        assert!(store.lock_commits_for_testing());
        conn_leader.execute("BEGIN CONCURRENT").unwrap();
        conn_leader
            .execute("INSERT INTO t VALUES (9000, 1)")
            .unwrap();
        let mut commit_leader = conn_leader.prepare("COMMIT").unwrap();
        step_commit_until_waiting(&mut commit_leader, &store, 1);
        step_commit_until_waiting(&mut commit_a, &store, 2);
        store.unlock_commits_for_testing();
        step_commit_until_done(&mut commit_leader);
    } else {
        step_commit_until_state(&mut commit_a, &store, tx_a, |state| {
            matches!(state, TransactionState::Preparing(_))
        });
        // B takes a larger end timestamp than A and commits to the end.
        conn_b.execute("BEGIN CONCURRENT").unwrap();
        conn_b.execute("INSERT INTO t VALUES (5000, 1)").unwrap();
        conn_b.execute("COMMIT").unwrap();
    }

    step_commit_until_state(&mut commit_a, &store, tx_a, |state| {
        matches!(state, TransactionState::Committed(_))
    });
    if group_commit {
        // A holds no commit lock in the rewrite, so B leads alone and finishes.
        conn_b.execute("BEGIN CONCURRENT").unwrap();
        conn_b.execute("INSERT INTO t VALUES (5000, 1)").unwrap();
        conn_b.execute("COMMIT").unwrap();
    }

    let checkpointer = db.connect();
    checkpointer
        .execute("PRAGMA wal_checkpoint(PASSIVE)")
        .unwrap();

    match commit_end {
        CommitEnd::Finish => step_commit_until_done(&mut commit_a),
        CommitEnd::Drop => drop(commit_a),
    }
    assert!(store.tx_snapshot(tx_a).is_none(), "COMMIT of A did not end");
    reader.execute("COMMIT").unwrap();
    for _ in 0..3 {
        checkpointer
            .execute("PRAGMA wal_checkpoint(PASSIVE)")
            .unwrap();
    }

    let check = db.connect();
    let expected_rows = if group_commit { 1102 } else { 1101 };
    assert_eq!(
        get_rows(&check, "SELECT count(*) FROM t")[0][0],
        Value::from_i64(expected_rows)
    );
    assert_eq!(
        table_version_count(&store, table),
        0,
        "versions stamped by the checkpoint during the rewrite stayed in memory"
    );
}

/// Steps a COMMIT until `waiting` commits wait for the commit lock.
fn step_commit_until_waiting(commit: &mut turso_core::Statement, store: &Store, waiting: usize) {
    for _ in 0..1000 {
        if store.waiting_commit_count_for_testing() == waiting {
            return;
        }
        commit.step().unwrap();
    }
    panic!("COMMIT never waited for the commit lock");
}

fn step_commit_until_done(commit: &mut turso_core::Statement) {
    for _ in 0..100_000 {
        match commit.step().unwrap() {
            StepResult::Done => return,
            StepResult::IO | StepResult::Yield => {}
            other => panic!("COMMIT returned {other:?}"),
        }
    }
    panic!("COMMIT did not finish");
}

/// Steps a COMMIT until a step returns IO or Yield while the transaction is in
/// a state that `reached` accepts.
fn step_commit_until_state(
    commit: &mut turso_core::Statement,
    store: &Store,
    tx_id: u64,
    reached: impl Fn(TransactionState) -> bool,
) {
    for _ in 0..100_000 {
        match commit.step().unwrap() {
            StepResult::IO | StepResult::Yield => {
                if reached(store.tx_snapshot(tx_id).unwrap().state) {
                    return;
                }
            }
            other => panic!("COMMIT returned {other:?} before the expected state"),
        }
    }
    panic!("COMMIT never yielded in the expected state");
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_checkpoint_truncates_wal_last() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let db_path = db.path().to_string();
    let wal_path = wal_path_for_db(&db_path);
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'b')").unwrap();

    let mvcc_store = db.get_mvcc_store();
    let pager = conn.get_pager();
    let mut checkpoint_sm = CheckpointStateMachine::new(
        pager.clone(),
        mvcc_store.clone(),
        conn.clone(),
        true,
        conn.get_sync_mode(),
        turso_core::MAIN_DB_ID,
        CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        },
    );

    let mut saw_truncate_log_state_with_wal = false;
    let mut finished = false;
    for _ in 0..50_000 {
        let state = checkpoint_sm.state();

        if state == CheckpointState::TruncateLogicalLog {
            let wal_len = wal_path.metadata().map(|m| m.len()).unwrap_or(0);
            assert!(wal_len > 0, "WAL must still exist before log truncation");
            saw_truncate_log_state_with_wal = true;
        }

        if state == CheckpointState::TruncateWal {
            assert!(
                saw_truncate_log_state_with_wal,
                "must truncate logical log before truncating WAL"
            );
            assert_eq!(
                mvcc_store.get_logical_log_file().size().unwrap(),
                0,
                "logical log should be truncated to 0"
            );
        }

        match checkpoint_sm.step(&()).unwrap() {
            TransitionResult::Io(io) => io.wait(pager.io.as_ref()).unwrap(),
            TransitionResult::Continue => {}
            TransitionResult::Done(_) => {
                finished = true;
                break;
            }
        }
    }

    assert!(finished, "checkpoint state machine did not finish");
    assert!(saw_truncate_log_state_with_wal);

    let final_wal_len = wal_path.metadata().map(|m| m.len()).unwrap_or(0);
    assert_eq!(final_wal_len, 0);
    assert_eq!(
        mvcc_store.get_logical_log_file().size().unwrap(),
        0,
        "logical log should be truncated to 0 after checkpoint"
    );
}

/// Runs an auto-checkpoint, forces it to yield, then injects an error after the
/// pager commit has made the new root pages visible. Even though later checkpoint
/// cleanup fails, prepared integrity_check statements must use the committed root
/// pages and report a clean database.
#[test]
fn test_integrity_check_after_checkpoint_io_yield_then_post_durable_failure_uses_user_apis() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();
    let stale_schema_conn = db.connect();
    let mut stale_integrity_check = stale_schema_conn.prepare("PRAGMA integrity_check").unwrap();
    let schema_version = get_rows(&conn, "PRAGMA schema_version");
    assert_eq!(schema_version.len(), 1);
    let schema_version_before_checkpoint = schema_version[0][0].as_int().unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    let injector = FixedYieldInjector::new([CheckpointYieldPoint::BeforeAcquireLock.point()]);
    conn.set_yield_injector(Some(injector.clone()));
    let failure_injector = FixedFailureInjector::new([(
        CheckpointYieldPoint::AfterDurableBoundaryAdvanced.point(),
        LimboError::TxError("synthetic checkpoint failure after pager commit".to_string()),
    )]);
    conn.set_failure_injector(Some(failure_injector.clone()));

    let mut same_conn_stale_integrity_check = conn.prepare("PRAGMA integrity_check").unwrap();
    let mut insert_stmt = conn.prepare("INSERT INTO t VALUES (1, 'a')").unwrap();
    let mut yielded_before_checkpoint_lock = false;
    for _ in 0..10_000 {
        match insert_stmt.step().unwrap() {
            turso_core::StepResult::Yield if injector.is_empty() => {
                yielded_before_checkpoint_lock = true;
                break;
            }
            turso_core::StepResult::IO | turso_core::StepResult::Yield => {}
            turso_core::StepResult::Done => {
                panic!("INSERT completed before checkpoint acquire-lock yield fired")
            }
            other => panic!("unexpected INSERT step result before yield: {other:?}"),
        }
    }
    assert!(
        yielded_before_checkpoint_lock,
        "expected INSERT auto-checkpoint to yield before acquiring the checkpoint lock"
    );

    let mut completed_after_durable_boundary_failure = false;
    for _ in 0..10_000 {
        match insert_stmt.step() {
            Ok(turso_core::StepResult::Done) if failure_injector.is_empty() => {
                completed_after_durable_boundary_failure = true;
                break;
            }
            Ok(turso_core::StepResult::Done) => {
                panic!("INSERT completed before checkpoint durable-boundary failure fired")
            }
            Err(err) => panic!("unexpected INSERT error after yield: {err:?}"),
            Ok(turso_core::StepResult::IO | turso_core::StepResult::Yield) => {}
            Ok(other) => panic!("unexpected INSERT step result after yield: {other:?}"),
        }
    }
    assert!(
        completed_after_durable_boundary_failure,
        "expected INSERT auto-checkpoint to observe durable-boundary failure and finish"
    );

    conn.set_yield_injector(None);
    conn.set_failure_injector(None);

    let schema_version = get_rows(&conn, "PRAGMA schema_version");
    assert_eq!(schema_version.len(), 1);
    assert_eq!(
        schema_version[0][0].as_int().unwrap(),
        schema_version_before_checkpoint
    );

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");

    let rows = same_conn_stale_integrity_check.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");

    let rows = stale_integrity_check.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");

    let rows = get_rows(&stale_schema_conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");

    let rows = get_rows(&conn, "SELECT id, v FROM t");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(&rows[0][1].to_string(), "a");
}

/// Steps:
/// 1. Create an MVCC database with a table and unique index whose roots are still logical MVCC roots.
/// 2. Prepare `PRAGMA integrity_check` on a second connection.
/// 3. Start stepping it, then yield immediately before `OP_Transaction` opens the read transaction.
/// 4. On the writer connection, insert a row and run `wal_checkpoint(TRUNCATE)` so checkpoint publishes physical roots.
/// 5. Resume the stale statement; it must force one reprepare and then report `ok`.
#[test]
fn test_running_integrity_check_reprepares_after_checkpoint_root_publish() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();

    let stale_conn = db.connect();
    let injector = FixedYieldInjector::new([TransactionYieldPoint::BeforeStart.point()]);
    stale_conn.set_yield_injector(Some(injector.clone()));
    let mut stale_integrity_check = stale_conn.prepare("PRAGMA integrity_check").unwrap();
    assert!(
        matches!(
            stale_integrity_check.step().unwrap(),
            turso_core::StepResult::Yield
        ) && injector.is_empty(),
        "integrity_check should yield before opening its read transaction"
    );

    writer.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    stale_conn.set_yield_injector(None);

    // The statement has already passed its public step-time schema refresh, but
    // its transaction has not opened yet. Checkpoint root publication does not
    // change SQLite's schema cookie, so OP_Transaction must still force a
    // reprepare before stale bytecode can use the new header with old roots.
    let rows = stale_integrity_check.run_collect_rows().unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
    assert_eq!(
        stale_integrity_check.stmt_status(StatementStatusCounter::Reprepare),
        1
    );
}

/// Steps:
/// 1. Create an MVCC database with a table and unique index whose roots are still logical MVCC roots.
/// 2. Open a deferred transaction on a second connection without starting its MVCC read transaction yet.
/// 3. Prepare `PRAGMA integrity_check` inside that deferred transaction.
/// 4. Start stepping it, then yield immediately before `OP_Transaction` opens the read transaction.
/// 5. On the writer connection, insert a row and run `wal_checkpoint(TRUNCATE)` so checkpoint publishes physical roots.
/// 6. Resume the deferred statement; it must force one reprepare, report `ok`, and leave the transaction committable.
#[test]
fn test_deferred_begin_integrity_check_reprepares_after_checkpoint_root_publish() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();

    let stale_conn = db.connect();
    stale_conn.execute("BEGIN").unwrap();

    let injector = FixedYieldInjector::new([TransactionYieldPoint::BeforeStart.point()]);
    stale_conn.set_yield_injector(Some(injector.clone()));
    let mut stale_integrity_check = stale_conn.prepare("PRAGMA integrity_check").unwrap();
    assert!(
        matches!(
            stale_integrity_check.step().unwrap(),
            turso_core::StepResult::Yield
        ) && injector.is_empty(),
        "integrity_check should yield before opening its read transaction"
    );

    writer.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    stale_conn.set_yield_injector(None);

    let rows = stale_integrity_check.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
    assert_eq!(
        stale_integrity_check.stmt_status(StatementStatusCounter::Reprepare),
        1
    );

    stale_conn.execute("COMMIT").unwrap();
}

#[test]
fn reader_does_not_pin_read_mark_until_checkpoint_gate_is_available() {
    use turso_core::StepResult;

    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();
    writer.execute("INSERT INTO t VALUES (1, 'seed')").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    let checkpoint_injector =
        FixedYieldInjector::new([CheckpointYieldPoint::BeforePagerCommit.point()]);
    writer.set_yield_injector(Some(checkpoint_injector.clone()));
    let mut checkpointing_insert = writer
        .prepare("INSERT INTO t VALUES (2, 'checkpointed')")
        .unwrap();
    let checkpoint_io = checkpointing_insert.get_pager().io.clone();
    step_until_checkpoint_before_pager_commit_yield(
        &mut checkpointing_insert,
        &checkpoint_injector,
        &checkpoint_io,
        "insert",
    );

    let reader = db.connect();
    let read_mark_probe = FixedYieldInjector::new([TransactionYieldPoint::BeforeMvccBegin.point()]);
    reader.set_yield_injector(Some(read_mark_probe.clone()));
    let mut read = reader.prepare("SELECT v FROM t WHERE id = 1").unwrap();
    assert!(
        matches!(read.step().unwrap(), StepResult::Yield) && read_mark_probe.is_empty(),
        "reader should yield before opening its MVCC transaction"
    );
    assert!(
        !reader.get_pager().holds_read_lock(),
        "reader must not pin a pager read mark before MVCC begin is allowed"
    );

    match read.step() {
        Ok(StepResult::Busy) | Err(LimboError::Busy) => {}
        other => panic!("reader should be Busy before pinning a read mark, got {other:?}"),
    }
    assert!(
        !reader.get_pager().holds_read_lock(),
        "Busy reader must not leave a pager read mark pinned"
    );
    drop(read);

    writer.set_yield_injector(None);
    step_until_done(&mut checkpointing_insert, &checkpoint_io, "insert");
}

#[test]
fn integrity_check_does_not_pin_read_mark_until_checkpoint_gate_is_available() {
    use turso_core::StepResult;

    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    writer
        .execute("CREATE TABLE keep(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    writer
        .execute("CREATE TABLE free_me(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    writer
        .execute("INSERT INTO keep VALUES (1, 'seed')")
        .unwrap();
    writer
        .execute("INSERT INTO free_me VALUES (1, 'soon freed')")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    let checkpoint_injector =
        FixedYieldInjector::new([CheckpointYieldPoint::BeforePagerCommit.point()]);
    writer.set_yield_injector(Some(checkpoint_injector.clone()));
    let mut checkpointing_drop = writer.prepare("DROP TABLE free_me").unwrap();
    let checkpoint_io = checkpointing_drop.get_pager().io.clone();
    step_until_checkpoint_before_pager_commit_yield(
        &mut checkpointing_drop,
        &checkpoint_injector,
        &checkpoint_io,
        "drop-table checkpoint",
    );

    let reader = db.connect();
    let read_mark_probe = FixedYieldInjector::new([TransactionYieldPoint::BeforeMvccBegin.point()]);
    reader.set_yield_injector(Some(read_mark_probe.clone()));
    let mut integrity_check = reader.prepare("PRAGMA integrity_check").unwrap();
    assert!(
        matches!(integrity_check.step().unwrap(), StepResult::Yield) && read_mark_probe.is_empty(),
        "integrity_check should yield before opening its MVCC transaction"
    );
    assert!(
        !reader.get_pager().holds_read_lock(),
        "integrity_check must not pin a pager read mark before MVCC begin is allowed"
    );

    match integrity_check.step() {
        Ok(StepResult::Busy) | Err(LimboError::Busy) => {}
        other => panic!("integrity_check should be Busy before pinning a read mark, got {other:?}"),
    }
    assert!(
        !reader.get_pager().holds_read_lock(),
        "Busy integrity_check must not leave a pager read mark pinned"
    );
    drop(integrity_check);
    reader.set_yield_injector(None);

    writer.set_yield_injector(None);
    step_until_done(
        &mut checkpointing_drop,
        &checkpoint_io,
        "drop-table checkpoint",
    );

    let rows = get_rows(&reader, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

#[test]
fn integrity_check_does_not_report_freelist_count_mismatch_after_checkpoint_begin_race() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    writer
        .execute("CREATE TABLE keep(id INTEGER PRIMARY KEY, payload BLOB)")
        .unwrap();
    writer
        .execute("CREATE TABLE trash(id INTEGER PRIMARY KEY, payload BLOB)")
        .unwrap();
    writer
        .execute("INSERT INTO keep VALUES (1, zeroblob(20000))")
        .unwrap();
    writer
        .execute("INSERT INTO trash VALUES (1, zeroblob(20000))")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    writer.execute("DELETE FROM trash WHERE id = 1").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let old_freelist_count = get_rows(&writer, "PRAGMA freelist_count")[0][0]
        .as_int()
        .unwrap();
    assert!(
        old_freelist_count > 0,
        "setup should leave a materialized freelist"
    );

    let reader = db.connect();
    let checkpointing_delete = CheckpointingDeleteAtMvccBeginInjector::new(writer.clone());
    reader.set_yield_injector(Some(checkpointing_delete.clone()));
    let mut integrity_check = reader.prepare("PRAGMA integrity_check").unwrap();
    let rows = integrity_check.run_collect_rows().unwrap();
    reader.set_yield_injector(None);
    assert!(
        checkpointing_delete.fired(),
        "checkpointing delete should run at the MVCC begin boundary"
    );
    let new_freelist_count = get_rows(&writer, "PRAGMA freelist_count")[0][0]
        .as_int()
        .unwrap();
    assert!(
        new_freelist_count > old_freelist_count,
        "delete checkpoint should increase freelist count: old={old_freelist_count}, new={new_freelist_count}"
    );

    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

#[test]
fn integrity_check_does_not_report_page_never_used_after_checkpoint_begin_race() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    writer
        .execute("CREATE TABLE keep(id INTEGER PRIMARY KEY, payload BLOB)")
        .unwrap();
    writer
        .execute("INSERT INTO keep VALUES (1, zeroblob(1000))")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let old_page_count = get_rows(&writer, "PRAGMA page_count")[0][0]
        .as_int()
        .unwrap();

    let reader = db.connect();
    let checkpointing_insert = CheckpointingInsertAtMvccBeginInjector::new(writer.clone());
    reader.set_yield_injector(Some(checkpointing_insert.clone()));
    let mut integrity_check = reader.prepare("PRAGMA integrity_check").unwrap();
    let rows = integrity_check.run_collect_rows().unwrap();
    reader.set_yield_injector(None);
    assert!(
        checkpointing_insert.fired(),
        "checkpointing insert should run at the MVCC begin boundary"
    );
    let new_page_count = get_rows(&writer, "PRAGMA page_count")[0][0]
        .as_int()
        .unwrap();
    assert!(
        new_page_count > old_page_count,
        "checkpointed insert should grow the database: old={old_page_count}, new={new_page_count}"
    );

    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

#[test]
fn savepoint_does_not_pin_read_mark_until_checkpoint_gate_is_available() {
    use turso_core::StepResult;

    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();
    writer.execute("INSERT INTO t VALUES (1, 'seed')").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    let checkpoint_injector =
        FixedYieldInjector::new([CheckpointYieldPoint::BeforePagerCommit.point()]);
    writer.set_yield_injector(Some(checkpoint_injector.clone()));
    let mut checkpointing_insert = writer
        .prepare("INSERT INTO t VALUES (2, 'checkpointed')")
        .unwrap();
    let checkpoint_io = checkpointing_insert.get_pager().io.clone();
    step_until_checkpoint_before_pager_commit_yield(
        &mut checkpointing_insert,
        &checkpoint_injector,
        &checkpoint_io,
        "insert",
    );

    let reader = db.connect();
    let read_mark_probe = FixedYieldInjector::new([TransactionYieldPoint::BeforeMvccBegin.point()]);
    reader.set_yield_injector(Some(read_mark_probe.clone()));
    let mut savepoint = reader.prepare("SAVEPOINT s").unwrap();
    assert!(
        matches!(savepoint.step().unwrap(), StepResult::Yield) && read_mark_probe.is_empty(),
        "SAVEPOINT should yield before opening its MVCC transaction"
    );
    assert!(
        !reader.get_pager().holds_read_lock(),
        "SAVEPOINT must not pin a pager read mark before MVCC begin is allowed"
    );

    match savepoint.step() {
        Ok(StepResult::Busy) | Err(LimboError::Busy) => {}
        other => panic!("SAVEPOINT should be Busy before pinning a read mark, got {other:?}"),
    }
    assert!(
        !reader.get_pager().holds_read_lock(),
        "Busy SAVEPOINT must not leave a pager read mark pinned"
    );
    drop(savepoint);
    reader.set_yield_injector(None);

    writer.set_yield_injector(None);
    step_until_done(&mut checkpointing_insert, &checkpoint_io, "insert");

    reader.execute("SAVEPOINT s").unwrap();
    assert!(
        reader.get_pager().holds_read_lock(),
        "successful MVCC SAVEPOINT must pin a pager read mark"
    );
    reader.execute("ROLLBACK").unwrap();
}

#[test]
fn test_checkpoint_two_scan_toctou_orphans_first_checkpoint_unique_index() {
    use turso_core::StepResult;
    let _ = tracing_subscriber::fmt::try_init();
    let db = MvccTestDbNoConn::new_with_random_db_passive();

    // connV (victim writer): create + populate, but DO NOT checkpoint, so the
    // table btree and both UNIQUE autoindexes are created fresh in the pass below.
    let conn_v = db.connect();
    conn_v
        .execute("CREATE TABLE t(pk NUMERIC PRIMARY KEY, v NUMERIC UNIQUE)")
        .unwrap();
    conn_v.execute("INSERT INTO t VALUES (615, 329)").unwrap();
    // A second surviving row so the table btree is non-empty regardless of the
    // victim row's fate (keeps integrity_check scanning the table).
    conn_v.execute("INSERT INTO t VALUES (616, 330)").unwrap();

    let conn_c = db.connect();
    conn_c
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let injector = FixedYieldInjector::new([
        CheckpointYieldPoint::AfterCollectTableRows.point(),
        CheckpointYieldPoint::BeforeAcquireLock.point(),
    ]);
    conn_c.set_yield_injector(Some(injector.clone()));
    // Force a checkpoint and stop before getting rows
    let mut checkpoint = conn_c.prepare("INSERT INTO t VALUES (617, 331)").unwrap();
    let pager_io = conn_c.get_pager().io.clone();

    // Helper: step the auto-checkpoint until the NEXT injected yield fires (the
    // injector's remaining-set shrinks). Returns when a fresh yield is observed.
    let step_to_next_yield = |checkpoint: &mut turso_core::Statement, expect_remaining: usize| {
        for _ in 0..200_000 {
            match checkpoint.step().unwrap() {
                StepResult::IO | StepResult::Yield => {
                    if injector.remaining_len() == expect_remaining {
                        return true;
                    }
                    pager_io.step().unwrap();
                }
                StepResult::Done => return false,
                other => panic!("unexpected checkpoint step: {other:?}"),
            }
        }
        false
    };

    assert!(
        step_to_next_yield(&mut checkpoint, 1),
        "auto-checkpoint must yield after the table scan, before the index scan"
    );

    // start deleting rows so that we mark end with TxID, but not commit so that there
    // isn't any Timestamps to use, meaning we shouldn't checkpoint that one.
    let conn_d = db.connect();
    conn_d.execute("BEGIN").unwrap();
    conn_d.execute("DELETE FROM t WHERE pk = 615").unwrap();

    assert!(
        step_to_next_yield(&mut checkpoint, 0),
        "auto-checkpoint must yield before acquiring the blocking lock"
    );

    // rollback, this signifies we should see any change from this tx
    conn_d.execute("ROLLBACK").unwrap();

    // Complete checkpoint
    let mut checkpoint_done = false;
    for _ in 0..200_000 {
        match checkpoint.step().unwrap() {
            StepResult::Done => {
                checkpoint_done = true;
                break;
            }
            StepResult::IO | StepResult::Yield => pager_io.step().unwrap(),
            other => panic!("unexpected checkpoint step after resume: {other:?}"),
        }
    }
    assert!(checkpoint_done, "checkpoint did not complete");

    conn_c.set_yield_injector(None);

    let verifier = db.connect();
    let integ = get_rows(&verifier, "PRAGMA integrity_check");
    assert_eq!(
        integ.len(),
        1,
        "integrity_check must be a single 'ok' row, got: {integ:?}"
    );
    assert_eq!(
        &integ[0][0].to_string(),
        "ok",
        "checkpoint orphaned an index entry: {integ:?}"
    );
}

#[test]
fn test_checkpoint_gc_anchor_loss_update_then_delete_strands_stale_row() {
    use turso_core::StepResult;
    let _ = tracing_subscriber::fmt::try_init();
    let db = MvccTestDbNoConn::new_with_random_db_passive();

    let conn_v = db.connect();
    conn_v
        .execute("CREATE TABLE t (pk INTEGER PRIMARY KEY, u NUMERIC UNIQUE)")
        .unwrap();
    conn_v.execute("INSERT INTO t VALUES (1, 724)").unwrap();

    let conn_c = db.connect();
    conn_c
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let injector = FixedYieldInjector::new([CheckpointYieldPoint::BeforeAcquireLock.point()]);
    conn_c.set_yield_injector(Some(injector.clone()));
    let mut checkpoint = conn_c.prepare("INSERT INTO t VALUES (2, 999)").unwrap();
    let pager_io = conn_c.get_pager().io.clone();

    let step_to_next_yield = |checkpoint: &mut turso_core::Statement, expect_remaining: usize| {
        for _ in 0..200_000 {
            match checkpoint.step().unwrap() {
                StepResult::IO | StepResult::Yield => {
                    if injector.remaining_len() == expect_remaining {
                        return true;
                    }
                    pager_io.step().unwrap();
                }
                StepResult::Done => return false,
                other => panic!("unexpected checkpoint step: {other:?}"),
            }
        }
        false
    };

    // Pause AFTER both concurrent collection scans (row 1 collected live at T_snap) and
    // BEFORE the blocking lock.
    assert!(
        step_to_next_yield(&mut checkpoint, 0),
        "auto-checkpoint must yield before acquiring the blocking lock"
    );

    // UPDATER: autocommits at T_upd > T_snap while the checkpoint is paused. Same rowid =>
    // the table chain gains a current version; the index moves to a NEW {943} chain.
    let conn_u = db.connect();
    conn_u.execute("UPDATE t SET u = 943 WHERE pk = 1").unwrap();

    // Resume: the checkpoint writes its stale snapshot (u=724 + index {724}), publishes
    // boundary T_snap, and its GC drops OLD from the table chain (the anchor loss).
    let mut checkpoint_done = false;
    for _ in 0..200_000 {
        match checkpoint.step().unwrap() {
            StepResult::Done => {
                checkpoint_done = true;
                break;
            }
            StepResult::IO | StepResult::Yield => pager_io.step().unwrap(),
            other => panic!("unexpected checkpoint step after resume: {other:?}"),
        }
    }
    assert!(checkpoint_done, "first checkpoint did not complete");
    conn_c.set_yield_injector(None);

    // DELETER: autocommits at T_del. Table chain is now [NEW: T_upd -> T_del], whose
    // begin exceeds the published boundary.
    let conn_d = db.connect();
    conn_d.execute("DELETE FROM t WHERE pk = 1").unwrap();

    // Second checkpoint (threshold=0 commit on conn_c; no injected yields remain). The
    // table tombstone is unclassifiable (exists_in_db_file=false => skipped), while the
    // index {724} tombstone IS applied — leaving the durable table/index desynced.
    conn_c.execute("INSERT INTO t VALUES (3, 555)").unwrap();

    let verifier = db.connect();
    let integ = get_rows(&verifier, "PRAGMA integrity_check");
    assert_eq!(
        integ.len(),
        1,
        "integrity_check must be a single 'ok' row, got: {integ:?}"
    );
    assert_eq!(
        &integ[0][0].to_string(),
        "ok",
        "GC anchor loss stranded a stale table row: {integ:?}"
    );
}

#[test]
fn test_passive_checkpoint_tolerates_concurrent_create_after_snapshot() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let conn = db.connect();
    conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t1 VALUES (0, 'seed')").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    // Force an auto-checkpoint on the next commit.
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    // Drive the auto-checkpoint via this INSERT's commit and park it at
    // BeforeAcquireLock (snapshot_ts captured in PrepareCheckpoint; blocking lock
    // not yet held, so a concurrent writer can still commit).
    let injector = FixedYieldInjector::new([CheckpointYieldPoint::BeforeAcquireLock.point()]);
    conn.set_yield_injector(Some(injector.clone()));
    let mut insert_stmt = conn.prepare("INSERT INTO t1 VALUES (1, 'a')").unwrap();
    let mut parked = false;
    for _ in 0..10_000 {
        match insert_stmt.step().unwrap() {
            StepResult::IO | StepResult::Yield if injector.is_empty() => {
                parked = true;
                break;
            }
            StepResult::IO | StepResult::Yield => {}
            StepResult::Done => {
                panic!("INSERT completed before the checkpoint acquire-lock yield fired")
            }
            other => panic!("unexpected INSERT step result before yield: {other:?}"),
        }
    }
    assert!(
        parked,
        "auto-checkpoint should yield before acquiring the checkpoint lock"
    );
    conn.set_yield_injector(None);

    // Concurrent connection creates a table that commits AFTER the checkpoint's
    // snapshot. It lands in the shared schema with a negative root page but is NOT
    // part of this checkpoint's write set; the in-progress gate stops its own commit
    // from checkpointing it.
    let other = db.connect();
    other
        .execute("CREATE TABLE t2(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();

    // Resume the parked checkpoint to completion. Before the fix this panics at the
    // has_pending_root_publication assert in TruncateWal.
    let mut done = false;
    for _ in 0..100_000 {
        match insert_stmt.step().unwrap() {
            StepResult::Done => {
                done = true;
                break;
            }
            StepResult::IO | StepResult::Yield => {}
            other => panic!("unexpected resume step result: {other:?}"),
        }
    }
    assert!(
        done,
        "checkpoint must complete despite a CREATE that committed after its snapshot"
    );
    drop(insert_stmt);

    // Both tables survive; t2 is usable; integrity holds.
    let tables = get_rows(
        &conn,
        "SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('t1','t2') ORDER BY name",
    );
    assert_eq!(tables.len(), 2, "t1 and t2 must both exist: {tables:?}");
    other.execute("INSERT INTO t2 VALUES (1, 'x')").unwrap();
    let rows = get_rows(&other, "SELECT id, v FROM t2");
    assert_eq!(rows.len(), 1);
    let integrity = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(&integrity[0][0].to_string(), "ok");
}

/// What this test checks: if one checkpoint makes a unique-index delete durable in the B-tree
/// but fails before MVCC cleanup finishes, a later checkpoint retry must not try to delete that
/// same unique key again.
///
/// Steps:
/// 1. Disable automatic checkpoints.
/// 2. Insert `(75, 'blue_river_906')`.
/// 3. Checkpoint it so the blue key is durable in the B-tree.
/// 4. Start and roll back a concurrent delete to leave stale MVCC state behind.
/// 5. Update row `75` to `old_path_352`.
/// 6. Run a checkpoint that commits pager changes and then fails after advancing the durable boundary.
/// 7. Update row `75` again to `empty_path_27`, then to `shy_cloud_434`.
/// 8. Retry checkpoint. Before the fix, this retried the old blue-key delete and hit
///    `Corrupt("MVCC delete ... not found")`.
#[test]
fn test_checkpoint_retry_does_not_replay_checkpointed_btree_resident_unique_delete() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX idx_t_v ON t(v)").unwrap();
    conn.execute("INSERT INTO t VALUES (75, 'blue_river_906')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("DELETE FROM t WHERE id = 75").unwrap();
    conn.execute("ROLLBACK").unwrap();
    conn.execute("UPDATE t SET v = 'old_path_352' WHERE id = 75")
        .unwrap();

    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'blue_river_906'");
    assert!(
        rows.is_empty(),
        "old unique key should no longer be visible"
    );
    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'old_path_352'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 75);

    let ckpt = db.connect();
    ckpt.set_failure_injector(Some(FixedFailureInjector::new([(
        CheckpointYieldPoint::AfterDurableBoundaryAdvanced.point(),
        LimboError::TxError("synthetic checkpoint failure after pager commit".to_string()),
    )])));
    let err = ckpt
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect_err("checkpoint should fail");
    assert!(
        matches!(err, LimboError::TxError(_)),
        "expected injected checkpoint failure, got: {err:?}"
    );

    conn.execute("UPDATE t SET v = 'empty_path_27' WHERE id = 75")
        .unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("UPDATE t SET v = 'shy_cloud_434' WHERE id = 75")
        .unwrap();
    conn.execute("COMMIT").unwrap();

    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'empty_path_27'");
    assert!(
        rows.is_empty(),
        "intermediate unique key should not remain visible"
    );
    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'shy_cloud_434'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 75);

    let retry_conn = db.connect();
    retry_conn
        .execute("PRAGMA wal_checkpoint(TRUNCATE)")
        .expect("retry checkpoint should not replay the already-durable blue delete");

    let rows = get_rows(&conn, "SELECT id, v FROM t WHERE id = 75");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 75);
    assert_eq!(rows[0][1].cast_text().unwrap(), "shy_cloud_434");

    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'blue_river_906'");
    assert!(
        rows.is_empty(),
        "blue key should stay absent after checkpoint retry"
    );
    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'old_path_352'");
    assert!(
        rows.is_empty(),
        "old_path key should stay absent after checkpoint retry"
    );
    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'empty_path_27'");
    assert!(
        rows.is_empty(),
        "empty_path key should stay absent after checkpoint retry"
    );
    let rows = get_rows(&conn, "SELECT id FROM t WHERE v = 'shy_cloud_434'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 75);

    let integrity = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(integrity.len(), 1);
    assert_eq!(&integrity[0][0].to_string(), "ok");
}

/// What this test checks: user-facing SQL plus a commit yield can produce out-of-order commit completion without lowering checkpoint metadata.
#[test]
fn test_checkpoint_stale_unique_index_delete_with_out_of_order_commit_yield() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();
    conn.execute("CREATE TABLE s (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO s VALUES (1, 'first')").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'first')").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'second')").unwrap();
    conn.execute("INSERT INTO t VALUES (75, 'blue_river_906')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let older = db.connect();
    older.execute("BEGIN CONCURRENT").unwrap();
    older
        .execute("UPDATE s SET v = 'older_commit' WHERE id = 1")
        .unwrap();
    older.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::LogRecordPrepared.point(),
    ])));
    let mut older_commit = older.prepare("COMMIT").unwrap();
    assert!(
        matches!(older_commit.step().unwrap(), StepResult::Yield),
        "older commit should yield after taking its commit timestamp"
    );

    let updater = db.connect();
    updater.execute("BEGIN CONCURRENT").unwrap();
    updater
        .execute("UPDATE t SET v = 'old_path_352' WHERE id = 75")
        .unwrap();
    updater.execute("COMMIT").unwrap();

    older_commit.run_ignore_rows().unwrap();
    drop(older_commit);

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "SELECT id, v FROM t WHERE id = 75");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 75);
    assert_eq!(&rows[0][1].to_string(), "old_path_352");
}

/// What this test checks: SQL-only recovery must not replay a CREATE TABLE frame already made durable by checkpoint.
/// Why this matters: a regressed checkpoint boundary can make recovery replay the pre-checkpoint schema row with its negative root page after WAL recovery has already installed the positive root page.
///
/// Steps:
/// 1. Disable automatic checkpoints and create a baseline table.
/// 2. Checkpoint the baseline state so the durable boundary is non-zero.
/// 3. Start an older concurrent transaction and yield it after it commits, releases the
///    commit lock, and is just about to update the committed timestamp watermark.
/// 4. Commit a newer `CREATE TABLE` plus row insert through ordinary SQL.
/// 5. Resume the older transaction; without a monotonic committed watermark this regresses
///    the checkpoint boundary source.
/// 6. Run a checkpoint that fails after pager commit, leaving WAL recovery to install the
///    checkpointed schema row with its positive root page.
/// 7. Restart and query the created table; recovery must not also replay the stale logical-log
///    `CREATE TABLE` frame whose schema row still has the negative MVCC root page.
#[test]
fn test_checkpoint_stale_boundary_does_not_replay_checkpointed_create_table_after_restart() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE s (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO s VALUES (1, 'first')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        let older = db.connect();
        older.execute("BEGIN CONCURRENT").unwrap();
        older
            .execute("UPDATE s SET v = 'older_commit' WHERE id = 1")
            .unwrap();
        older.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::BeforeGlobalHeaderUpdate.point(),
        ])));
        let mut older_commit = older.prepare("COMMIT").unwrap();
        assert!(
            matches!(older_commit.step().unwrap(), StepResult::Yield),
            "older commit should yield before updating the committed timestamp watermark"
        );

        let creator = db.connect();
        creator
            .execute("CREATE TABLE created_after_yield (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        creator
            .execute("INSERT INTO created_after_yield VALUES (1, 'persisted')")
            .unwrap();

        older_commit.run_ignore_rows().unwrap();
        drop(older_commit);

        conn.set_failure_injector(Some(FixedFailureInjector::new([(
            CheckpointYieldPoint::AfterDurableBoundaryAdvanced.point(),
            LimboError::TxError("synthetic checkpoint failure after pager commit".to_string()),
        )])));
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .expect_err("checkpoint should fail after pager commit");
        conn.set_failure_injector(None);
    };

    db.restart();
    let conn = db.connect();
    let rows = get_rows(&conn, "SELECT id, v FROM created_after_yield ORDER BY id");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(&rows[0][1].to_string(), "persisted");

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let rows = get_rows(&conn, "SELECT id, v FROM created_after_yield ORDER BY id");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(&rows[0][1].to_string(), "persisted");
}

#[test]
fn test_checkpoint_post_durable_failure_then_unique_update_removes_stale_autoindex_entry() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        [
            "PRAGMA mvcc_checkpoint_threshold = -1",
            "CREATE TABLE t(a UNIQUE, b, c PRIMARY KEY)",
            "INSERT INTO t VALUES ('old', 1.0, 1)",
            "PRAGMA wal_checkpoint(TRUNCATE)",
            "UPDATE t SET a = 'mid', b = 2.0 WHERE c = 1",
        ]
        .iter()
        .for_each(|sql| conn.execute(sql).unwrap());

        let checkpoint_conn = db.connect();
        let failure_injector = FixedFailureInjector::new([(
            CheckpointYieldPoint::AfterDurableBoundaryAdvanced.point(),
            LimboError::TxError("synthetic checkpoint failure after pager commit".to_string()),
        )]);
        checkpoint_conn.set_failure_injector(Some(failure_injector));
        checkpoint_conn
            .execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .expect_err("checkpoint should fail after pager commit");

        conn.execute("UPDATE t SET a = 'new', b = 3.0 WHERE c = 1")
            .unwrap();
        assert_integrity_ok(&conn);
    }

    db.restart();
    let conn = db.connect();
    assert_integrity_ok(&conn);

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(
        &conn,
        "SELECT rowid, a, b, c FROM t INDEXED BY sqlite_autoindex_t_1 WHERE c = 1",
    );
    assert_eq!(
        rows.len(),
        1,
        "stale autoindex entries after checkpoint: {rows:?}"
    );
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "new");
    assert_eq!(rows[0][3].as_int().unwrap(), 1);
    assert_integrity_ok(&conn);
}

#[test]
fn test_checkpoint_post_durable_failure_then_delete_removes_stale_table_row() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'keep')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        conn.execute("INSERT INTO t VALUES (2, 'doomed')").unwrap();

        let checkpoint_conn = db.connect();
        let failure_injector = FixedFailureInjector::new([(
            CheckpointYieldPoint::AfterDurableBoundaryAdvanced.point(),
            LimboError::TxError("synthetic checkpoint failure after pager commit".to_string()),
        )]);
        checkpoint_conn.set_failure_injector(Some(failure_injector));
        checkpoint_conn
            .execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .expect_err("checkpoint should fail after pager commit");
        checkpoint_conn.set_failure_injector(None);

        conn.execute("DELETE FROM t WHERE id = 2").unwrap();
        assert_integrity_ok(&conn);
    }

    db.restart();
    let conn = db.connect();
    assert_integrity_ok(&conn);

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(rows.len(), 1, "stale table rows after checkpoint: {rows:?}");
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "keep");
    assert_integrity_ok(&conn);
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_insert_with_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let mv_store = db.get_mvcc_store();
    // force checkpoint on every transaction
    mv_store.set_checkpoint_threshold(0);
    let conn = db.connect();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    let rows = get_rows(&conn, "SELECT * FROM t");
    assert_eq!(rows.len(), 1);
    let row = rows.first().unwrap();
    assert_eq!(row.len(), 1);
    let value = row.first().unwrap();
    match value {
        Value::Numeric(turso_core::numeric::Numeric::Integer(i)) => assert_eq!(*i, 1),
        _ => unreachable!(),
    }
}

#[test]
fn test_unique_lookup_survives_passive_checkpoint_mid_seek() {
    use turso_core::StepResult;
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let setup = db.connect();
    setup
        .execute("CREATE TABLE t(key TEXT PRIMARY KEY, vals TEXT NOT NULL DEFAULT '')")
        .unwrap();
    setup.execute("INSERT INTO t VALUES ('k0', '11')").unwrap();
    setup.execute("INSERT INTO t VALUES ('k1', '70')").unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let k1 = get_rows(&reader, "SELECT vals FROM t WHERE key = 'k1'");
    assert_eq!(k1, vec![vec![Value::from_text("70")]]);

    let injector = FixedYieldInjector::new([CursorYieldPoint::SeekStart.point()]);
    reader.set_yield_injector(Some(injector));
    let mut stmt = reader
        .prepare("SELECT vals FROM t WHERE key = 'k0'")
        .unwrap();
    let io = reader.get_pager().io.clone();
    let mut got_yield = false;
    for _ in 0..200_000 {
        match stmt.step().unwrap() {
            StepResult::Yield => {
                got_yield = true;
                break;
            }
            StepResult::IO => io.step().unwrap(),
            StepResult::Row | StepResult::Done => {
                panic!("unique seek finished before SeekStart yield")
            }
            other => panic!("unexpected reader step before yield: {other:?}"),
        }
    }
    assert!(got_yield, "unique seek must pause at SeekStart");

    let ckpt = db.connect();
    ckpt.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    ckpt.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

    reader.set_yield_injector(None);
    let mut read = None;
    for _ in 0..200_000 {
        match stmt.step().unwrap() {
            StepResult::Row => {
                read = Some(
                    stmt.row()
                        .unwrap()
                        .get_values()
                        .cloned()
                        .collect::<Vec<_>>(),
                );
            }
            StepResult::Done => break,
            StepResult::IO | StepResult::Yield => io.step().unwrap(),
            other => panic!("unexpected reader step after checkpoint: {other:?}"),
        }
    }
    reader.execute("COMMIT").unwrap();
    assert_eq!(
        read,
        Some(vec![Value::from_text("11")]),
        "k0 must survive a Passive checkpoint that ran after SeekStart, got {read:?}"
    );
}

#[test]
fn test_same_txn_unique_lookup_stable_across_passive_checkpoint() {
    use turso_core::StepResult;
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let setup = db.connect();
    setup
        .execute("CREATE TABLE t(key TEXT PRIMARY KEY, vals TEXT NOT NULL DEFAULT '')")
        .unwrap();
    setup.execute("INSERT INTO t VALUES ('k7', '1')").unwrap();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    setup.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let before = get_rows(&reader, "SELECT vals FROM t WHERE key = 'k7'");
    assert_eq!(before, vec![vec![Value::from_text("1")]]);

    let writer = db.connect();
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let injector = FixedYieldInjector::new([
        CheckpointYieldPoint::BeforePagerCommit.point(),
        CheckpointYieldPoint::AfterDurableBoundaryAdvanced.point(),
    ]);
    writer.set_yield_injector(Some(injector.clone()));
    let mut upsert = writer
        .prepare(
            "INSERT INTO t (key, vals) VALUES ('k7', '2') \
             ON CONFLICT(key) DO UPDATE SET vals = CASE \
               WHEN vals = '' THEN '2' \
               ELSE vals || ',' || '2' \
             END",
        )
        .unwrap();
    let io = writer.get_pager().io.clone();
    let mut yields = 0u32;
    for _ in 0..200_000 {
        match upsert.step().unwrap() {
            StepResult::Yield => {
                yields += 1;
                let mid = get_rows(&reader, "SELECT vals FROM t WHERE key = 'k7'");
                assert_eq!(
                    mid, before,
                    "pinned snapshot must keep k7 across checkpoint yield {yields}, got {mid:?}"
                );
                if injector.remaining_len() == 0 {
                    break;
                }
                io.step().unwrap();
            }
            StepResult::IO => io.step().unwrap(),
            StepResult::Done => break,
            other => panic!("unexpected upsert/checkpoint step: {other:?}"),
        }
    }
    let after = get_rows(&reader, "SELECT vals FROM t WHERE key = 'k7'");
    reader.execute("COMMIT").unwrap();
    assert_eq!(
        after, before,
        "pinned snapshot must keep k7 after checkpoint, got {after:?}"
    );
    assert!(
        yields >= 1,
        "auto-checkpoint must yield so the reader can probe"
    );
}

#[test]
fn test_checkpoint_skips_uncheckpointed_view_and_trigger_deletes_after_recovery() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, b TEXT)")
            .unwrap();
        conn.execute("CREATE VIEW v_t AS SELECT id, b FROM t")
            .unwrap();
        conn.execute(
            "CREATE TRIGGER tr_t_ai AFTER INSERT ON t
             BEGIN
               UPDATE t SET b = NEW.b || '_tr' WHERE id = NEW.id;
             END",
        )
        .unwrap();
        conn.close().unwrap();
    }

    db.restart();
    {
        db.get_mvcc_store().set_checkpoint_threshold(-1);
        let conn = db.connect();
        conn.execute("BEGIN").unwrap();
        conn.execute("DROP VIEW v_t").unwrap();
        conn.execute("DROP TRIGGER tr_t_ai").unwrap();
        conn.execute("COMMIT").unwrap();
        conn.close().unwrap();
    }

    db.restart();
    let conn = db.connect();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(
        &conn,
        "SELECT type, name FROM sqlite_schema WHERE name NOT LIKE '__turso%' ORDER BY rowid",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_string(), "table");
    assert_eq!(rows[0][1].to_string(), "t");
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

#[test]
fn test_checkpoint_deletes_checkpointed_view_and_trigger_schema_rows_after_recovery() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, b TEXT)")
            .unwrap();
        conn.execute("CREATE VIEW v_t AS SELECT id, b FROM t")
            .unwrap();
        conn.execute(
            "CREATE TRIGGER tr_t_ai AFTER INSERT ON t
             BEGIN
               UPDATE t SET b = NEW.b || '_tr' WHERE id = NEW.id;
             END",
        )
        .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }

    db.restart();
    {
        let conn = db.connect();
        let rows = get_rows(
            &conn,
            "SELECT type, name FROM sqlite_schema WHERE name NOT LIKE '__turso%' ORDER BY rowid",
        );
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][0].to_string(), "table");
        assert_eq!(rows[0][1].to_string(), "t");
        assert_eq!(rows[1][0].to_string(), "view");
        assert_eq!(rows[1][1].to_string(), "v_t");
        assert_eq!(rows[2][0].to_string(), "trigger");
        assert_eq!(rows[2][1].to_string(), "tr_t_ai");
        conn.close().unwrap();
    }

    db.get_mvcc_store().set_checkpoint_threshold(-1);
    {
        let conn = db.connect();
        conn.execute("DROP VIEW v_t").unwrap();
        conn.execute("DROP TRIGGER tr_t_ai").unwrap();
        conn.close().unwrap();
    }

    db.restart();
    {
        let conn = db.connect();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }

    db.restart();
    let conn = db.connect();
    let rows = get_rows(
        &conn,
        "SELECT type, name FROM sqlite_schema WHERE name NOT LIKE '__turso%' ORDER BY rowid",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_string(), "table");
    assert_eq!(rows[0][1].to_string(), "t");
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Updating a row that already exists in the db file creates an MVCC
/// replacement version. If the same transaction deletes that row, recovery must
/// not replay both the old-row delete and a second delete for the replacement:
/// only the old row ever existed in the db file.
#[test]
fn test_btree_resident_update_then_delete_checkpoints_after_reopen() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("CREATE INDEX idx_v ON t(v)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
        conn.execute("INSERT INTO t VALUES (2, 20)").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }
    {
        db.get_mvcc_store().set_checkpoint_threshold(-1);
        let conn = db.connect();
        conn.execute("BEGIN").unwrap();
        conn.execute("UPDATE t SET v = 15 WHERE id = 1").unwrap();
        conn.execute("DELETE FROM t WHERE id = 1").unwrap();
        conn.execute("COMMIT").unwrap();
        conn.close().unwrap();
    }

    db.restart();
    let conn = db.connect();
    let rows = get_rows(&conn, "SELECT id, v FROM t INDEXED BY idx_v ORDER BY v");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 2);
    assert_eq!(rows[0][1].as_int().unwrap(), 20);
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

#[test]
fn test_schema_frame_recovery_rename_column_then_drop_index_checkpoints_after_reopen() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX i_b ON t(b)").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }
    {
        db.get_mvcc_store().set_checkpoint_threshold(-1);
        let conn = db.connect();
        conn.execute("BEGIN").unwrap();
        conn.execute("ALTER TABLE t RENAME COLUMN b TO bb").unwrap();
        conn.execute("DROP INDEX i_b").unwrap();
        conn.execute("COMMIT").unwrap();
        conn.close().unwrap();
    }

    db.restart();
    let conn = db.connect();
    let schema_rows = get_rows(
        &conn,
        "SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE name NOT LIKE '__turso%' ORDER BY rowid",
    );
    assert_eq!(schema_rows.len(), 1);
    assert_eq!(schema_rows[0][0].to_string(), "table");
    assert_eq!(schema_rows[0][1].to_string(), "t");
    assert_eq!(schema_rows[0][2].to_string(), "t");
    assert_eq!(
        schema_rows[0][3].to_string(),
        "CREATE TABLE t (a INTEGER PRIMARY KEY, bb TEXT)"
    );
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

/// Regression for the production panic:
/// "Index struct for index_id ... must exist when checkpointing index rows".
///
/// The delayed checkpoint comes from the normal MVCC auto-checkpoint-on-commit
/// path:
/// 1. An INSERT commits with `mvcc_checkpoint_threshold = 0` and yields at the
///    checkpoint's `BeforeAcquireLock` point, after the checkpoint has captured
///    the schema but before it has collected rows.
/// 2. A second connection creates a new index while auto-checkpointing remains
///    enabled, making the index schema row durable after the delayed checkpoint's
///    schema snapshot.
/// 3. A later INSERT writes a fresh index row version for that now-durable index.
/// 4. The background connection adopts the new schema, so the resumed
///    checkpoint no longer fails early as a stale-schema write.
/// 5. Resuming the delayed checkpoint refreshes its durable watermark, skips the
///    durable CREATE INDEX schema row, but still collects the fresh index row.
///    The checkpoint-local `index_id_to_index` map must have been refreshed
///    alongside the durable watermark so `WriteIndexRow` can open the index.
#[test]
fn test_auto_checkpoint_refreshes_index_metadata_after_schema_change() {
    let _ = tracing_subscriber::fmt::try_init();
    let db = MvccTestDbNoConn::new_with_random_db();

    let conn_a = db.connect();
    conn_a
        .execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
        .unwrap();
    conn_a
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn_a.execute("INSERT INTO t VALUES (1, 'a')").unwrap();

    let conn_b = db.connect();
    conn_b
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    conn_b.set_yield_injector(Some(FixedYieldInjector::new([
        CheckpointYieldPoint::BeforeAcquireLock.point(),
    ])));

    let mut delayed_ckpt = conn_b
        .prepare("INSERT INTO t VALUES (10, 'pre_idx')")
        .unwrap();
    let mut ckpt_yielded = false;
    for _ in 0..1000 {
        match delayed_ckpt.step().unwrap() {
            StepResult::Yield => {
                ckpt_yielded = true;
                break;
            }
            StepResult::Done => break,
            StepResult::IO | StepResult::Sleep { .. } => conn_b.db.io.step().unwrap(),
            StepResult::Row | StepResult::Busy | StepResult::Interrupt => {}
        }
    }
    conn_b.set_yield_injector(None);
    assert!(
        ckpt_yielded,
        "auto-checkpoint should yield at BeforeAcquireLock with its schema snapshot captured"
    );

    conn_a.execute("CREATE INDEX idx ON t(v)").unwrap();
    conn_a
        .execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
        .unwrap();
    conn_a.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    // A statement of conn_b cannot run while conn_b's commit is unfinished,
    // so conn_b adopts the new schema directly.
    conn_b.maybe_update_schema();

    delayed_ckpt.run_ignore_rows().unwrap();

    let rows = get_rows(&conn_a, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "a");
    assert_eq!(rows[1][0].as_int().unwrap(), 2);
    assert_eq!(rows[1][1].to_string(), "b");
    assert_eq!(rows[2][0].as_int().unwrap(), 10);
    assert_eq!(rows[2][1].to_string(), "pre_idx");

    let rows = get_rows(&conn_a, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Reproducer for recovery of a dropped checkpointed index.
///
/// Sequence:
/// 1. Create and checkpoint a table plus index.
/// 2. Drop the checkpointed index.
/// 3. Simulate an abrupt process death before checkpoint.
/// 4. Restart and checkpoint.
///
/// Recovery must preserve the deleted sqlite_schema record so checkpoint can
/// retire the dropped index without losing its object identity.
#[test]
fn test_checkpoint_recovers_after_restart_drop_checkpointed_index() {
    let mut db = MvccTestDbNoConn::new_with_random_db();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'seed_1')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("DROP INDEX idx_t_v").unwrap();
    }

    db.close();
    db.restart();

    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "seed_1");

    let rows = get_rows(
        &conn,
        "SELECT name FROM sqlite_schema WHERE type = 'index' AND name = 'idx_t_v'",
    );
    assert_eq!(rows.len(), 0);

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");
}

/// Regression test for https://github.com/tursodatabase/turso/issues/9284.
///
/// A trigger is checkpointed and dropped. After a restart, a new trigger gets the same
/// sqlite_schema rowid and is dropped too. The checkpoint must delete the row of the first
/// trigger from the database file.
#[test]
fn test_checkpoint_deletes_dropped_trigger_when_new_trigger_reuses_its_rowid() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let tr1_rowid = {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("CREATE TABLE log(x)").unwrap();
        conn.execute("CREATE TRIGGER tr1 AFTER INSERT ON t BEGIN INSERT INTO log VALUES(1); END")
            .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let rowid = sqlite_schema_rowid(&conn, "tr1");
        conn.execute("DROP TRIGGER tr1").unwrap();
        rowid
    };
    db.restart();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TRIGGER tr2 AFTER INSERT ON t BEGIN INSERT INTO log VALUES(2); END")
            .unwrap();
        assert_eq!(
            sqlite_schema_rowid(&conn, "tr2"),
            tr1_rowid,
            "the test needs tr2 to reuse the sqlite_schema rowid of tr1"
        );
        conn.execute("DROP TRIGGER tr2").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        assert_dropped_trigger_stays_dropped(&conn);
    }
    db.restart();

    assert_dropped_trigger_stays_dropped(&db.connect());
}

/// Regression test for https://github.com/tursodatabase/turso/issues/9284.
///
/// A trigger is checkpointed and dropped. After a restart, a new table gets the same
/// sqlite_schema rowid and is dropped before a checkpoint creates its B-tree. The checkpoint
/// must delete the row of the trigger from the database file.
#[test]
fn test_checkpoint_deletes_dropped_trigger_when_new_table_reuses_its_rowid() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let tr_rowid = create_checkpoint_and_drop_trigger(&db);
    db.restart();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TABLE x(y)").unwrap();
        assert_eq!(
            sqlite_schema_rowid(&conn, "x"),
            tr_rowid,
            "the test needs x to reuse the sqlite_schema rowid of tr"
        );
        conn.execute("DROP TABLE x").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    db.restart();

    assert_dropped_trigger_stays_dropped(&db.connect());
}

/// Regression test for https://github.com/tursodatabase/turso/issues/9284.
///
/// Like [test_checkpoint_deletes_dropped_trigger_when_new_table_reuses_its_rowid], but the
/// new object that reuses the rowid is an index.
#[test]
fn test_checkpoint_deletes_dropped_trigger_when_new_index_reuses_its_rowid() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let tr_rowid = create_checkpoint_and_drop_trigger(&db);
    db.restart();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE INDEX ix ON t(x)").unwrap();
        assert_eq!(
            sqlite_schema_rowid(&conn, "ix"),
            tr_rowid,
            "the test needs ix to reuse the sqlite_schema rowid of tr"
        );
        conn.execute("DROP INDEX ix").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    db.restart();

    assert_dropped_trigger_stays_dropped(&db.connect());
}

/// A table is checkpointed and dropped. After a restart, a new trigger gets the same
/// sqlite_schema rowid and is dropped too. The checkpoint deletes the row of the table when it
/// destroys the table's B-tree, so it must not delete the same rowid again for the trigger.
#[test]
fn test_checkpoint_deletes_rowid_once_when_new_trigger_reuses_dropped_table_rowid() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let t_rowid = {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TABLE base(a)").unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let rowid = sqlite_schema_rowid(&conn, "t");
        conn.execute("DROP TABLE t").unwrap();
        rowid
    };
    db.restart();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TRIGGER tr AFTER INSERT ON base BEGIN SELECT 1; END")
            .unwrap();
        assert_eq!(
            sqlite_schema_rowid(&conn, "tr"),
            t_rowid,
            "the test needs tr to reuse the sqlite_schema rowid of t"
        );
        conn.execute("DROP TRIGGER tr").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    db.restart();

    let conn = db.connect();
    let rows = get_rows(
        &conn,
        "SELECT name FROM sqlite_schema WHERE name NOT LIKE '__turso_internal_%' ORDER BY name",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_string(), "base");
    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows[0][0].to_string(), "ok");
}

/// Creates tables `t` and `log` and a trigger `tr` on `t` that inserts into `log`. Then
/// checkpoints, drops `tr` and returns the sqlite_schema rowid that `tr` had.
fn create_checkpoint_and_drop_trigger(db: &MvccTestDbNoConn) -> i64 {
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("CREATE TABLE log(x)").unwrap();
    conn.execute("CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES(1); END")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let rowid = sqlite_schema_rowid(&conn, "tr");
    conn.execute("DROP TRIGGER tr").unwrap();
    rowid
}

/// Checks that the schema has no trigger and that an insert into `t` does not write to `log`.
fn assert_dropped_trigger_stays_dropped(conn: &Arc<Connection>) {
    let rows = get_rows(
        conn,
        "SELECT name FROM sqlite_schema WHERE type = 'trigger'",
    );
    assert!(rows.is_empty(), "dropped trigger came back: {rows:?}");
    conn.execute("INSERT INTO t VALUES(1)").unwrap();
    let rows = get_rows(conn, "SELECT count(*) FROM log");
    assert_eq!(rows[0][0].as_int().unwrap(), 0, "dropped trigger fired");
    let rows = get_rows(conn, "PRAGMA integrity_check");
    assert_eq!(rows[0][0].to_string(), "ok");
}

fn sqlite_schema_rowid(conn: &Arc<Connection>, name: &str) -> i64 {
    let rows = get_rows(
        conn,
        &format!("SELECT rowid FROM sqlite_schema WHERE name = '{name}'"),
    );
    assert_eq!(rows.len(), 1, "expected one sqlite_schema row for {name}");
    rows[0][0].as_int().unwrap()
}

#[test]
fn test_recovery_after_drop_table_with_uncheckpointed_index() {
    let mut db = MvccTestDbNoConn::new_with_random_db();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();
        conn.execute("DROP TABLE t").unwrap();
    }

    db.close();
    db.restart();

    let conn = db.connect();
    let rows = get_rows(
        &conn,
        "SELECT type, name, tbl_name FROM sqlite_schema WHERE name IN ('t', 'idx_t_v') ORDER BY type, name",
    );
    assert_eq!(rows, Vec::<Vec<Value>>::new());
}

#[test]
fn test_recovery_after_drop_checkpointed_table_with_index() {
    let mut db = MvccTestDbNoConn::new_with_random_db();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'seed')").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("DROP TABLE t").unwrap();
    }

    db.close();
    db.restart();

    let conn = db.connect();
    let rows = get_rows(
        &conn,
        "SELECT type, name, tbl_name FROM sqlite_schema WHERE name IN ('t', 'idx_t_v') ORDER BY type, name",
    );
    assert_eq!(rows, Vec::<Vec<Value>>::new());
}

#[test]
fn test_recovery_after_drop_checkpointed_table_with_if_not_exists_index() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let table = "mvcc_sync_items_1777416431036232886";
    let index = "mvcc_sync_items_1777416431036232886_owner_rev_idx";

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute(format!(
            "CREATE TABLE IF NOT EXISTS {table} (id INTEGER PRIMARY KEY, owner TEXT NOT NULL, portable_changes TEXT NOT NULL, rev INTEGER NOT NULL DEFAULT 0)"
        ))
        .unwrap();
        conn.execute(format!(
            "CREATE INDEX IF NOT EXISTS {index} ON {table} (owner, rev)"
        ))
        .unwrap();
        conn.execute(format!(
            "INSERT INTO {table} (id, owner, portable_changes, rev) VALUES (1, 'seed-a', 'alpha', 1)"
        ))
        .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute(format!("DROP TABLE IF EXISTS {table}"))
            .unwrap();
    }

    db.close();
    db.restart();

    let conn = db.connect();
    let rows = get_rows(
        &conn,
        &format!(
            "SELECT type, name, tbl_name FROM sqlite_schema WHERE name IN ('{table}', '{index}') ORDER BY type, name"
        ),
    );
    assert_eq!(rows, Vec::<Vec<Value>>::new());
}

// https://github.com/tursodatabase/turso/issues/6751
#[test]
fn abandoned_commit_in_committed_state_should_not_block_subsequent_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn_a = db.connect();
    let conn_b = db.connect();

    conn_a
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();

    conn_a.execute("BEGIN IMMEDIATE").unwrap();
    conn_a.execute("INSERT INTO t VALUES (1, 'a')").unwrap();

    conn_a.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::BeforeFinishCommittedTx.point(),
    ])));

    match conn_a.prepare("COMMIT").unwrap().step().unwrap() {
        StepResult::Yield => {}
        other => panic!("tx should yield, got: {other:?}"),
    }

    let _ = conn_a.prepare("COMMIT").unwrap().step();

    conn_b.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

/// Repro for https://github.com/tursodatabase/turso/issues/7956.
///
/// A passive checkpoint must materialize CREATE at its snapshot, but publishing
/// the positive rootpage must not clobber a concurrent DROP's end stamp on that
/// schema version (which would resurrect the table).
#[test]
fn test_passive_checkpoint_preserves_drop_committed_after_collection() {
    use turso_core::StepResult;

    let _ = tracing_subscriber::fmt::try_init();
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let setup = db.connect();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    setup
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    setup
        .execute("CREATE TABLE driver(id INTEGER PRIMARY KEY)")
        .unwrap();
    setup.execute("INSERT INTO t VALUES (1, 'live')").unwrap();
    let root_before = get_rows(
        &setup,
        "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = 't'",
    )[0][0]
        .as_int()
        .unwrap();
    assert!(
        root_before < 0,
        "t must still have an unpublished MVCC root, got {root_before}"
    );

    let checkpoint_conn = db.connect();
    checkpoint_conn
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let injector = FixedYieldInjector::new([
        CheckpointYieldPoint::AfterCollectTableRows.point(),
        CheckpointYieldPoint::BeforeAcquireLock.point(),
    ]);
    checkpoint_conn.set_yield_injector(Some(injector.clone()));
    let mut checkpoint = checkpoint_conn
        .prepare("INSERT INTO driver VALUES (1)")
        .unwrap();
    let pager_io = checkpoint_conn.get_pager().io.clone();

    let step_to_next_yield = |checkpoint: &mut turso_core::Statement, expect_remaining: usize| {
        for _ in 0..200_000 {
            match checkpoint.step().unwrap() {
                StepResult::IO | StepResult::Yield => {
                    if injector.remaining_len() == expect_remaining {
                        return true;
                    }
                    pager_io.step().unwrap();
                }
                StepResult::Done => return false,
                other => panic!("unexpected checkpoint step: {other:?}"),
            }
        }
        false
    };

    assert!(
        step_to_next_yield(&mut checkpoint, 1),
        "passive checkpoint must park after collecting its table-row snapshot"
    );

    let dropper = db.connect();
    dropper.execute("DROP TABLE t").unwrap();
    let dropped_schema_rows = get_rows(
        &dropper,
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 't'",
    );
    assert!(
        dropped_schema_rows.is_empty(),
        "DROP must be visible before the parked checkpoint resumes"
    );

    assert!(
        step_to_next_yield(&mut checkpoint, 0),
        "passive checkpoint must reach the pre-lock yield after DROP"
    );
    let mut checkpoint_done = false;
    for _ in 0..200_000 {
        match checkpoint.step().unwrap() {
            StepResult::Done => {
                checkpoint_done = true;
                break;
            }
            StepResult::IO | StepResult::Yield => pager_io.step().unwrap(),
            other => panic!("unexpected checkpoint step after DROP: {other:?}"),
        }
    }
    assert!(checkpoint_done, "passive checkpoint did not finish");
    checkpoint_conn.set_yield_injector(None);
    drop(checkpoint);

    let observer = db.connect();
    let schema_rows_after_racing_checkpoint = get_rows(
        &observer,
        "SELECT name, rootpage FROM sqlite_schema WHERE type = 'table' AND name = 't'",
    );
    let integrity_after_racing_checkpoint = get_rows(&observer, "PRAGMA integrity_check");

    observer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    let schema_rows_after_followup_checkpoint = get_rows(
        &observer,
        "SELECT name, rootpage FROM sqlite_schema WHERE type = 'table' AND name = 't'",
    );
    let integrity_after_followup_checkpoint = get_rows(&observer, "PRAGMA integrity_check");

    assert!(
        schema_rows_after_racing_checkpoint.is_empty()
            && schema_rows_after_followup_checkpoint.is_empty(),
        "committed DROP was lost: after racing checkpoint={schema_rows_after_racing_checkpoint:?}, \
         after follow-up checkpoint={schema_rows_after_followup_checkpoint:?}; integrity results: \
         racing={integrity_after_racing_checkpoint:?}, \
         follow-up={integrity_after_followup_checkpoint:?}"
    );
    let ok = vec![vec![Value::build_text("ok")]];
    assert_eq!(integrity_after_racing_checkpoint, ok);
    assert_eq!(integrity_after_followup_checkpoint, ok);
}

/// Repro for https://github.com/tursodatabase/turso/issues/7957.
///
/// A late DROP of an already-materialized table while a passive checkpoint is
/// parked after collection must keep the dropped root in `dropped_root_pages`
/// until a later checkpoint actually frees that btree.
#[test]
fn test_passive_checkpoint_preserves_late_dropped_root_tracking() {
    use turso_core::StepResult;

    let _ = tracing_subscriber::fmt::try_init();
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let setup = db.connect();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    setup
        .execute("CREATE TABLE keep(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    setup
        .execute("INSERT INTO keep VALUES (1, 'live')")
        .unwrap();
    setup.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let keep_root = get_rows(
        &setup,
        "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = 'keep'",
    )[0][0]
        .as_int()
        .unwrap();
    assert!(
        keep_root > 0,
        "keep must have a materialized root, got {keep_root}"
    );

    setup
        .execute("CREATE TABLE work(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    setup
        .execute("INSERT INTO work VALUES (1, 'work')")
        .unwrap();
    setup
        .execute("CREATE TABLE driver(id INTEGER PRIMARY KEY)")
        .unwrap();

    let checkpoint_conn = db.connect();
    checkpoint_conn
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let injector = FixedYieldInjector::new([
        CheckpointYieldPoint::AfterCollectTableRows.point(),
        CheckpointYieldPoint::BeforeAcquireLock.point(),
    ]);
    checkpoint_conn.set_yield_injector(Some(injector.clone()));
    let mut checkpoint = checkpoint_conn
        .prepare("INSERT INTO driver VALUES (1)")
        .unwrap();
    let pager_io = checkpoint_conn.get_pager().io.clone();

    let step_to_next_yield = |checkpoint: &mut turso_core::Statement, expect_remaining: usize| {
        for _ in 0..200_000 {
            match checkpoint.step().unwrap() {
                StepResult::IO | StepResult::Yield => {
                    if injector.remaining_len() == expect_remaining {
                        return true;
                    }
                    pager_io.step().unwrap();
                }
                StepResult::Done => return false,
                other => panic!("unexpected checkpoint step: {other:?}"),
            }
        }
        false
    };

    assert!(
        step_to_next_yield(&mut checkpoint, 1),
        "passive checkpoint must park after collecting its table-row snapshot"
    );

    let dropper = db.connect();
    dropper.execute("DROP TABLE keep").unwrap();
    let dropped_schema_rows = get_rows(
        &dropper,
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'keep'",
    );
    assert!(
        dropped_schema_rows.is_empty(),
        "DROP must be visible before the parked checkpoint resumes"
    );
    let expected_integrity = vec![vec![Value::build_text("ok")]];
    let integrity_before_resume = get_rows(&dropper, "PRAGMA integrity_check");
    assert_eq!(
        integrity_before_resume, expected_integrity,
        "the committed DROP must keep its still-allocated root accounted for"
    );

    assert!(
        step_to_next_yield(&mut checkpoint, 0),
        "passive checkpoint must reach the pre-lock yield after DROP"
    );
    let mut checkpoint_done = false;
    for _ in 0..200_000 {
        match checkpoint.step().unwrap() {
            StepResult::Done => {
                checkpoint_done = true;
                break;
            }
            StepResult::IO | StepResult::Yield => pager_io.step().unwrap(),
            other => panic!("unexpected checkpoint step after DROP: {other:?}"),
        }
    }
    assert!(checkpoint_done, "passive checkpoint did not finish");
    checkpoint_conn.set_yield_injector(None);
    drop(checkpoint);

    let observer = db.connect();
    let schema_rows_after_checkpoint = get_rows(
        &observer,
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'keep'",
    );
    assert!(
        schema_rows_after_checkpoint.is_empty(),
        "keep must remain dropped"
    );
    let integrity_after_checkpoint = get_rows(&observer, "PRAGMA integrity_check");
    assert_eq!(
        integrity_after_checkpoint, expected_integrity,
        "checkpoint lost the late DROP's still-allocated root {keep_root}"
    );
}

/// Runs `during` while an auto-checkpoint that materializes `t` is paused before its pager
/// commit, then lets the checkpoint finish. `t` (and every table or index created with it)
/// has a negative placeholder rootpage until that checkpoint publishes its real root.
fn run_while_checkpoint_creating_t_is_paused(
    db: &MvccTestDbNoConn,
    create_sql: &[&str],
    during: impl FnOnce(),
) {
    let setup = db.connect();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    setup
        .execute("CREATE TABLE anchor(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    setup
        .execute("INSERT INTO anchor VALUES (1, 'seed')")
        .unwrap();
    setup.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    for sql in create_sql {
        setup.execute(*sql).unwrap();
    }
    assert!(
        get_rows(
            &setup,
            "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = 't'",
        )[0][0]
            .as_int()
            .unwrap()
            < 0,
        "t must not have a B-tree before the paused checkpoint"
    );

    let checkpoint_conn = db.connect();
    checkpoint_conn
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let injector = FixedYieldInjector::new([CheckpointYieldPoint::BeforePagerCommit.point()]);
    checkpoint_conn.set_yield_injector(Some(injector.clone()));
    let mut checkpoint = checkpoint_conn
        .prepare("UPDATE anchor SET v = v WHERE id = 1")
        .unwrap();
    let pager_io = checkpoint_conn.get_pager().io.clone();
    let mut paused = false;
    for _ in 0..200_000 {
        match checkpoint.step().unwrap() {
            StepResult::IO | StepResult::Yield => {
                if injector.is_empty() {
                    paused = true;
                    break;
                }
                pager_io.step().unwrap();
            }
            StepResult::Done => break,
            other => panic!("unexpected checkpoint step: {other:?}"),
        }
    }
    assert!(paused, "the checkpoint must pause before its pager commit");

    during();

    checkpoint.run_ignore_rows().unwrap();
    checkpoint_conn.set_yield_injector(None);
    assert!(
        get_rows(
            &setup,
            "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = 't'",
        )[0][0]
            .as_int()
            .unwrap()
            > 0,
        "the paused checkpoint must publish a real rootpage for t"
    );
}

/// Repro for https://github.com/tursodatabase/turso/issues/8077.
///
/// An ALTER TABLE that commits while the checkpoint that creates the table's B-tree is
/// paused must not make the next checkpoint replace that B-tree with an empty one.
#[test]
fn test_followup_checkpoint_keeps_table_altered_during_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db_passive();
    let alter = db.connect();
    run_while_checkpoint_creating_t_is_paused(
        &db,
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO t VALUES (1, 'before-alter')",
        ],
        || {
            alter
                .execute("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'added'")
                .unwrap();
        },
    );

    let expected = vec![vec![
        Value::from_i64(1),
        Value::build_text("before-alter"),
        Value::build_text("added"),
    ]];
    let ok = vec![vec![Value::build_text("ok")]];
    let observer = db.connect();
    assert_eq!(get_rows(&observer, "SELECT id, v, extra FROM t"), expected);
    observer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(get_rows(&observer, "SELECT id, v, extra FROM t"), expected);
    assert_eq!(get_rows(&observer, "PRAGMA integrity_check"), ok);
    drop(observer);
    drop(alter);

    db.restart();
    let reopened = db.connect();
    assert_eq!(get_rows(&reopened, "SELECT id, v, extra FROM t"), expected);
    assert_eq!(get_rows(&reopened, "PRAGMA integrity_check"), ok);
}

/// Same as `test_followup_checkpoint_keeps_table_altered_during_checkpoint`, for an index:
/// RENAME COLUMN rewrites the sqlite_schema rows of the table and of its index.
#[test]
fn test_followup_checkpoint_keeps_index_rewritten_during_checkpoint() {
    let mut db = MvccTestDbNoConn::new_with_random_db_passive();
    let alter = db.connect();
    run_while_checkpoint_creating_t_is_paused(
        &db,
        &[
            "CREATE TABLE x(a)",
            "DROP TABLE x",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
            "CREATE INDEX t_v ON t(v)",
            "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
            "CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO u VALUES (7, 'uu')",
        ],
        || {
            alter.execute("ALTER TABLE t RENAME COLUMN v TO w").unwrap();
        },
    );

    let expected = vec![vec![Value::from_i64(2), Value::build_text("b")]];
    let u_rows = vec![vec![Value::from_i64(7), Value::build_text("uu")]];
    let ok = vec![vec![Value::build_text("ok")]];
    let observer = db.connect();
    observer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(
        get_rows(&observer, "SELECT id, w FROM t WHERE w = 'b'"),
        expected
    );
    assert_eq!(get_rows(&observer, "SELECT id, v FROM u"), u_rows);
    assert_eq!(get_rows(&observer, "PRAGMA integrity_check"), ok);
    drop(observer);
    drop(alter);

    db.restart();
    let reopened = db.connect();
    assert_eq!(
        get_rows(&reopened, "SELECT id, w FROM t WHERE w = 'b'"),
        expected
    );
    assert_eq!(
        get_rows(
            &reopened,
            "SELECT count(*) FROM t INDEXED BY t_v WHERE w > ''"
        ),
        vec![vec![Value::from_i64(2)]]
    );
    assert_eq!(get_rows(&reopened, "SELECT id, v FROM u"), u_rows);
    assert_eq!(get_rows(&reopened, "PRAGMA integrity_check"), ok);
}

/// An ALTER TABLE that has written its sqlite_schema row but not committed when the
/// checkpoint publishes the real rootpage must keep the table's rows whether it commits
/// or rolls back.
#[test]
fn test_followup_checkpoint_keeps_table_after_uncommitted_alter_during_checkpoint() {
    for end in ["COMMIT", "ROLLBACK"] {
        let mut db = MvccTestDbNoConn::new_with_random_db_passive();
        let alter = db.connect();
        run_while_checkpoint_creating_t_is_paused(
            &db,
            &[
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
                "INSERT INTO t VALUES (1, 'kept')",
            ],
            || {
                alter.execute("BEGIN CONCURRENT").unwrap();
                alter
                    .execute("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'added'")
                    .unwrap();
            },
        );
        alter.execute(end).unwrap();

        let ok = vec![vec![Value::build_text("ok")]];
        let observer = db.connect();
        observer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        assert_eq!(
            get_rows(&observer, "SELECT id, v FROM t"),
            vec![vec![Value::from_i64(1), Value::build_text("kept")]],
            "{end}"
        );
        assert_eq!(get_rows(&observer, "PRAGMA integrity_check"), ok, "{end}");
        drop(observer);
        drop(alter);

        db.restart();
        let reopened = db.connect();
        assert_eq!(
            get_rows(&reopened, "SELECT id, v FROM t"),
            vec![vec![Value::from_i64(1), Value::build_text("kept")]],
            "{end}"
        );
        assert_eq!(get_rows(&reopened, "PRAGMA integrity_check"), ok, "{end}");
    }
}

/// A table altered while the checkpoint that creates its B-tree is paused, and dropped
/// after it, must have that B-tree freed by the next checkpoint.
#[test]
fn test_followup_checkpoint_frees_table_altered_during_checkpoint_then_dropped() {
    let mut db = MvccTestDbNoConn::new_with_random_db_passive();
    let alter = db.connect();
    run_while_checkpoint_creating_t_is_paused(
        &db,
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO t VALUES (1, 'x')",
        ],
        || {
            alter
                .execute("ALTER TABLE t ADD COLUMN extra TEXT")
                .unwrap();
        },
    );
    alter.execute("DROP TABLE t").unwrap();

    let ok = vec![vec![Value::build_text("ok")]];
    let observer = db.connect();
    observer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(get_rows(&observer, "PRAGMA integrity_check"), ok);
    drop(observer);
    drop(alter);

    db.restart();
    let reopened = db.connect();
    assert_eq!(
        get_rows(&reopened, "SELECT name FROM sqlite_schema WHERE name = 't'"),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(get_rows(&reopened, "PRAGMA integrity_check"), ok);
}

#[test]
fn issue_8467_seek_after_checkpoint_publish_does_not_read_negative_root() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let setup = db.connect();
    setup
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    setup.execute("INSERT INTO t VALUES (1)").unwrap();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();

    let ckpt_conn = db.connect();
    ckpt_conn
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let park = FixedYieldInjector::new([CheckpointYieldPoint::BeforePublishWindow.point()]);
    ckpt_conn.set_yield_injector(Some(park.clone()));
    let mut delayed = ckpt_conn.prepare("INSERT INTO t VALUES (2)").unwrap();
    let io = ckpt_conn.get_pager().io.clone();
    let mut parked = false;
    for _ in 0..200_000 {
        match delayed.step().unwrap() {
            turso_core::StepResult::Yield | turso_core::StepResult::IO => {
                if park.is_empty() {
                    parked = true;
                    break;
                }
                io.step().unwrap();
            }
            turso_core::StepResult::Done => break,
            other => panic!("unexpected checkpoint step: {other:?}"),
        }
    }
    ckpt_conn.set_yield_injector(None);
    assert!(
        parked,
        "auto-checkpoint should park after pager commit and before publishing roots"
    );

    let reader = db.connect();
    let resume = ResumeCheckpointAtSeekStartInjector::new(delayed, io);
    reader.set_yield_injector(Some(resume.clone()));
    let rows = get_rows(&reader, "SELECT id FROM t WHERE id = 1");
    reader.set_yield_injector(None);
    assert!(
        resume.fired(),
        "SELECT seek should run after OpenRead so checkpoint can publish first"
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
}

#[test]
fn dropping_passive_checkpoint_after_pager_commit_does_not_release_write_lock_twice() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let setup = db.connect();
    setup
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    setup.execute("INSERT INTO t VALUES (1)").unwrap();
    setup
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();

    let ckpt_conn = db.connect();
    ckpt_conn
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    let park = FixedYieldInjector::new([CheckpointYieldPoint::BeforePublishWindow.point()]);
    ckpt_conn.set_yield_injector(Some(park.clone()));
    let mut delayed = ckpt_conn.prepare("INSERT INTO t VALUES (2)").unwrap();
    let io = ckpt_conn.get_pager().io.clone();
    let mut parked = false;
    for _ in 0..200_000 {
        match delayed.step().unwrap() {
            turso_core::StepResult::Yield | turso_core::StepResult::IO => {
                if park.is_empty() {
                    parked = true;
                    break;
                }
                io.step().unwrap();
            }
            turso_core::StepResult::Done => break,
            other => panic!("unexpected checkpoint step: {other:?}"),
        }
    }
    ckpt_conn.set_yield_injector(None);
    assert!(
        parked,
        "auto-checkpoint should park after pager commit and before publishing roots"
    );

    drop(delayed);

    let writer = db.connect();
    writer.execute("INSERT INTO t VALUES (3)").unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let rows = get_rows(&writer, "SELECT id FROM t ORDER BY id");
    let ids: Vec<i64> = rows.iter().map(|row| row[0].as_int().unwrap()).collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[test]
fn commit_between_checkpoint_snapshot_and_collection_survives_restart() {
    use turso_core::StepResult;

    let mut db = MvccTestDbNoConn::new_with_random_db_passive();
    {
        let setup = db.connect();
        setup
            .execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        setup
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        setup
            .execute("CREATE TABLE driver(id INTEGER PRIMARY KEY)")
            .unwrap();
        setup.execute("INSERT INTO t VALUES (1, 'before')").unwrap();
        setup.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

        let checkpoint_conn = db.connect();
        checkpoint_conn
            .execute("PRAGMA mvcc_checkpoint_threshold = 0")
            .unwrap();
        let injector =
            FixedYieldInjector::new([CheckpointYieldPoint::BeforeCollectTableRows.point()]);
        checkpoint_conn.set_yield_injector(Some(injector.clone()));
        let mut checkpoint = checkpoint_conn
            .prepare("INSERT INTO driver VALUES (1)")
            .unwrap();
        let pager_io = checkpoint_conn.get_pager().io.clone();

        let mut parked = false;
        for _ in 0..200_000 {
            match checkpoint.step().unwrap() {
                StepResult::IO | StepResult::Yield => {
                    if injector.remaining_len() == 0 {
                        parked = true;
                        break;
                    }
                    pager_io.step().unwrap();
                }
                StepResult::Done => break,
                other => panic!("unexpected checkpoint step: {other:?}"),
            }
        }
        assert!(parked, "checkpoint must park before collecting table rows");

        let writer = db.connect();
        writer
            .execute("INSERT INTO t VALUES (2, 'during')")
            .unwrap();

        drive_statement_to_done(&mut checkpoint, &pager_io);
        checkpoint_conn.set_yield_injector(None);
        drop(checkpoint);

        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }

    db.restart();
    let conn = db.connect();
    let rows = get_rows(&conn, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(
        rows.len(),
        2,
        "row committed between checkpoint snapshot and collection was lost: {rows:?}"
    );
}

fn conflict_abort_ckpt_indexed_update_body(db: MvccTestDbNoConn) {
    let conn = db.connect();
    // NUMERIC UNIQUE column => autoindex, mirroring empty_leaf_594 in the trace.
    conn.execute("CREATE TABLE t (pk INTEGER PRIMARY KEY, u NUMERIC UNIQUE)")
        .unwrap();
    for i in 0..120 {
        conn.execute(format!("INSERT INTO t VALUES ({}, {})", i, 700 + i))
            .unwrap();
    }
    // Checkpoint so the seeded index/table values are btree-resident.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    // Passive auto-checkpoint on every commit.
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    // Retry transient MVCC concurrency errors (Busy / BusySnapshot / a snapshot whose
    // dependency aborted) so they aren't mistaken for a repro — only a non-"ok" integrity
    // result or a genuine error should fail the test.
    fn is_transient(e: &LimboError) -> bool {
        matches!(
            e,
            LimboError::Busy | LimboError::BusySnapshot | LimboError::CommitDependencyAborted
        )
    }
    fn read_retry(conn: &Arc<Connection>, query: &str) -> Option<Vec<Vec<Value>>> {
        for _ in 0..100_000 {
            let mut stmt = match conn.prepare(query) {
                Ok(s) => s,
                Err(e) if is_transient(&e) => {
                    std::thread::yield_now();
                    continue;
                }
                Err(e) => panic!("prepare failed: {e:?}"),
            };
            let mut rows = Vec::new();
            let res = stmt.run_with_row_callback(|row| {
                rows.push(row.get_values().cloned().collect::<Vec<_>>());
                Ok(())
            });
            match res {
                Ok(()) => return Some(rows),
                Err(e) if is_transient(&e) => {
                    std::thread::yield_now();
                    continue;
                }
                Err(e) => panic!("read query {query:?} failed: {e:?}"),
            }
        }
        None
    }

    let db_arc = db.get_db();
    let stop = Arc::new(AtomicBool::new(false));

    let reader_stop = stop.clone();
    let reader_db = db_arc.clone();
    let reader_handle = std::thread::spawn(move || {
        let reader = reader_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        reader
            .execute("PRAGMA mvcc_checkpoint_threshold = 0")
            .unwrap();
        let mut iters = 0u64;
        while !reader_stop.load(Ordering::Acquire) {
            // Single-snapshot integrity_check: the only sound concurrent oracle — it checks
            // table rows against index entries in one consistent read, no cross-snapshot
            // assumptions.
            if let Some(ic) = read_retry(&reader, "PRAGMA integrity_check") {
                assert_eq!(
                    ic.len(),
                    1,
                    "reader iter {iters}: integrity_check rows: {ic:?}"
                );
                assert_eq!(
                    &ic[0][0].to_string(),
                    "ok",
                    "reader iter {iters}: integrity_check failed: {:?}",
                    ic[0][0].to_string()
                );
            }
            iters += 1;
        }
    });

    let writer_db = db_arc;
    let writer_handle = std::thread::spawn(move || {
        let conn1 = writer_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn1
            .execute("PRAGMA mvcc_checkpoint_threshold = 0")
            .unwrap();
        let conn2 = writer_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn2
            .execute("PRAGMA mvcc_checkpoint_threshold = 0")
            .unwrap();
        let exec_retry = |c: &Arc<Connection>, sql: &str| -> Result<(), LimboError> {
            for _ in 0..1000 {
                match c.execute(sql) {
                    Ok(_) => return Ok(()),
                    Err(LimboError::Busy) => std::thread::yield_now(),
                    Err(e) => return Err(e),
                }
            }
            Err(LimboError::Busy)
        };
        for round in 0..400i64 {
            let survivor_pk = round % 120;
            let survivor_u = 700 + survivor_pk;

            conn1.execute("BEGIN CONCURRENT").unwrap();
            if exec_retry(
                &conn1,
                &format!(
                    "UPDATE t SET u = {} WHERE pk = {survivor_pk}",
                    90000 + round
                ),
            )
            .is_err()
                || exec_retry(&conn1, "SAVEPOINT sp").is_err()
                || exec_retry(
                    &conn1,
                    &format!(
                        "UPDATE t SET u = {} WHERE pk = {survivor_pk}",
                        91000 + round
                    ),
                )
                .is_err()
                || exec_retry(&conn1, "ROLLBACK TO sp").is_err()
            {
                let _ = conn1.execute("ROLLBACK");
                continue;
            }

            conn2.execute("BEGIN CONCURRENT").unwrap();
            let mut update_ok = false;
            for _ in 0..1000 {
                match conn2.execute(format!(
                    "UPDATE t SET u = {survivor_u} WHERE pk = {survivor_pk}"
                )) {
                    Ok(_) => {
                        update_ok = true;
                        break;
                    }
                    Err(LimboError::Busy) => std::thread::yield_now(),
                    Err(LimboError::WriteWriteConflict) | Err(LimboError::TxError(_)) => break,
                    Err(e) => panic!("conn2 update failed: {e:?}"),
                }
            }
            if !update_ok {
                let _ = conn2.execute("ROLLBACK");
                let _ = conn1.execute("COMMIT");
                let _ = conn1.execute("ROLLBACK");
                continue;
            }
            for _ in 0..1000 {
                match conn2.execute("COMMIT") {
                    Ok(_) => break,
                    Err(LimboError::Busy) => std::thread::yield_now(),
                    Err(_) => {
                        let _ = conn2.execute("ROLLBACK");
                        break;
                    }
                }
            }
            let _ = conn1.execute("COMMIT");
            let _ = conn1.execute("ROLLBACK");
        }
    });

    writer_handle.join().unwrap();
    stop.store(true, Ordering::Release);
    reader_handle.join().unwrap();

    let mut swept = false;
    for _ in 0..1000 {
        match conn.execute("PRAGMA wal_checkpoint(TRUNCATE)") {
            Ok(_) => {
                swept = true;
                break;
            }
            Err(LimboError::Busy) => std::thread::yield_now(),
            Err(e) => panic!("final checkpoint failed: {e:?}"),
        }
    }
    assert!(swept, "final checkpoint never succeeded");
    let ic2 = read_retry(&conn, "PRAGMA integrity_check").expect("final integrity_check");
    assert_eq!(ic2.len(), 1);
    assert_eq!(
        &ic2[0][0].to_string(),
        "ok",
        "post-checkpoint integrity_check: {ic2:?}"
    );
}

pub(super) fn get_rows(conn: &Arc<Connection>, query: &str) -> Vec<Vec<Value>> {
    let mut stmt = conn.prepare(query).unwrap();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        let values = row.get_values().cloned().collect::<Vec<_>>();
        rows.push(values);
        Ok(())
    })
    .unwrap();
    rows
}

pub(super) fn assert_integrity_ok(conn: &Arc<Connection>) {
    let rows = get_rows(conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1, "integrity_check rows: {rows:?}");
    assert_eq!(rows[0][0].to_string(), "ok");
}

fn unique_index_btree_is_allocated(mv: &MvStore<MvccClock, DynAllocator>) -> bool {
    mv.index_rows
        .iter()
        .any(|idx| mv.is_btree_allocated(idx.key()))
}

/// An index current that no checkpoint has written to the B-tree yet. GC must
/// keep it: the SkipMap is the only copy of that key.
fn skipmap_has_unmaterialized_index_current(mv: &MvStore<MvccClock, DynAllocator>) -> bool {
    mv.index_rows.iter().any(|idx| {
        idx.value().iter().any(|e| {
            e.value()
                .read()
                .iter()
                .any(|rv| rv.end().is_none() && rv.materialized_at_for_testing() == WalPos::ORIGIN)
        })
    })
}

fn skipmap_version_count(mv: &MvStore<MvccClock, DynAllocator>) -> usize {
    mv.rows.iter().map(|e| e.value().read().len()).sum()
}

fn setup_mvcc_checkpointed_indexed_table(conn: &Arc<Connection>, with_b_index: bool) {
    conn.execute("PRAGMA mvcc_gc_threshold = 1").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)")
        .unwrap();
    conn.execute("CREATE INDEX t_a ON t(a)").unwrap();
    if with_b_index {
        conn.execute("CREATE INDEX t_b ON t(b)").unwrap();
    }
    conn.execute(
        "INSERT INTO t VALUES
            (1,10,100),(2,20,200),(3,30,300),(4,40,400),(5,50,500)",
    )
    .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

fn assert_checkpointed_replace_delete_result(conn: &Arc<Connection>) {
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_integrity_ok(conn);

    let rows = get_rows(conn, "SELECT id,a,b FROM t ORDER BY id");
    assert_eq!(rows.len(), 4);
    for (idx, row) in rows.iter().enumerate() {
        let id = (idx as i64) + 1;
        assert_eq!(
            row,
            &vec![
                Value::from_i64(id),
                Value::from_i64(id * 10),
                Value::from_i64(id * 100)
            ]
        );
    }
}

/// Creates and drops a checkpointed table so the following schema changes reuse
/// physical roots and expose a root mapping left behind by a failed checkpoint.
fn prepare_recycled_root_pages_for_failed_checkpoint(conn: &Arc<Connection>) {
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE old(id INTEGER PRIMARY KEY, x TEXT, b BLOB)")
        .unwrap();
    conn.execute(
        "INSERT INTO old
         SELECT value, 'old' || value, zeroblob(1000)
           FROM generate_series(1, 50)",
    )
    .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("DROP TABLE old").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

fn expect_database_full_checkpoint(result: turso_core::Result<()>) {
    let error = result.expect_err("checkpoint must fail when max_page_count is exhausted");
    assert!(
        error.to_string().contains("database or disk is full"),
        "checkpoint must report that the database is full, got {error:?}"
    );
}

fn assert_table_row(conn: &Arc<Connection>, table: &str, id: i64, expected_x: Option<&str>) {
    let rows = get_rows(conn, &format!("SELECT id, x FROM {table} WHERE id = {id}"));
    match expected_x {
        Some(expected_x) => {
            assert_eq!(
                rows.len(),
                1,
                "expected {table} to contain id {id}, got {rows:?}"
            );
            assert_eq!(rows[0][0].as_int().unwrap(), id);
            assert_eq!(rows[0][1].to_string(), expected_x);
        }
        None => assert!(
            rows.is_empty(),
            "expected {table} not to contain id {id}, got {rows:?}"
        ),
    }
}

fn assert_table_counts(conn: &Arc<Connection>, expected_t: i64, expected_u: i64) {
    let rows = get_rows(
        conn,
        "SELECT (SELECT count(*) FROM t), (SELECT count(*) FROM u)",
    );
    assert_eq!(rows.len(), 1, "count query returned {rows:?}");
    assert_eq!(rows[0][0].as_int().unwrap(), expected_t, "t row count");
    assert_eq!(rows[0][1].as_int().unwrap(), expected_u, "u row count");
}

#[derive(Debug)]
pub(super) struct FixedYieldInjector {
    remaining: Mutex<HashSet<YieldPoint>>,
}

impl FixedYieldInjector {
    pub(super) fn new(points: impl IntoIterator<Item = YieldPoint>) -> Arc<Self> {
        Arc::new(Self {
            remaining: Mutex::new(points.into_iter().collect()),
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.remaining.lock().is_empty()
    }

    pub(super) fn remaining_len(&self) -> usize {
        self.remaining.lock().len()
    }
}

impl YieldInjector for FixedYieldInjector {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        self.remaining.lock().remove(&point)
    }
}

struct CheckpointingDeleteAtMvccBeginInjector {
    writer: Arc<Connection>,
    fired: AtomicBool,
}

impl CheckpointingDeleteAtMvccBeginInjector {
    fn new(writer: Arc<Connection>) -> Arc<Self> {
        Arc::new(Self {
            writer,
            fired: AtomicBool::new(false),
        })
    }

    fn fired(&self) -> bool {
        self.fired.load(Ordering::Acquire)
    }
}

impl std::fmt::Debug for CheckpointingDeleteAtMvccBeginInjector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointingDeleteAtMvccBeginInjector")
            .field("fired", &self.fired())
            .finish_non_exhaustive()
    }
}

impl YieldInjector for CheckpointingDeleteAtMvccBeginInjector {
    fn should_yield(&self, _instance_id: u64, selection_key: u64, point: YieldPoint) -> bool {
        if point != TransactionYieldPoint::BeforeMvccBegin.point()
            || selection_key != turso_core::MAIN_DB_ID as u64
            || self.fired.swap(true, Ordering::AcqRel)
        {
            return false;
        }

        self.writer
            .execute("PRAGMA mvcc_checkpoint_threshold = 0")
            .unwrap();
        self.writer
            .execute("DELETE FROM keep WHERE id = 1")
            .unwrap();
        false
    }
}

struct CheckpointingInsertAtMvccBeginInjector {
    writer: Arc<Connection>,
    fired: AtomicBool,
}

impl CheckpointingInsertAtMvccBeginInjector {
    fn new(writer: Arc<Connection>) -> Arc<Self> {
        Arc::new(Self {
            writer,
            fired: AtomicBool::new(false),
        })
    }

    fn fired(&self) -> bool {
        self.fired.load(Ordering::Acquire)
    }
}

impl std::fmt::Debug for CheckpointingInsertAtMvccBeginInjector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointingInsertAtMvccBeginInjector")
            .field("fired", &self.fired())
            .finish_non_exhaustive()
    }
}

impl YieldInjector for CheckpointingInsertAtMvccBeginInjector {
    fn should_yield(&self, _instance_id: u64, selection_key: u64, point: YieldPoint) -> bool {
        if point != TransactionYieldPoint::BeforeMvccBegin.point()
            || selection_key != turso_core::MAIN_DB_ID as u64
            || self.fired.swap(true, Ordering::AcqRel)
        {
            return false;
        }

        self.writer
            .execute("PRAGMA mvcc_checkpoint_threshold = 0")
            .unwrap();
        self.writer
            .execute("INSERT INTO keep VALUES (2, zeroblob(50000))")
            .unwrap();
        false
    }
}

#[derive(Debug)]
pub(super) struct FixedFailureInjector {
    remaining: Mutex<std::collections::HashMap<YieldPoint, LimboError>>,
}

impl FixedFailureInjector {
    pub(super) fn new(points: impl IntoIterator<Item = (YieldPoint, LimboError)>) -> Arc<Self> {
        Arc::new(Self {
            remaining: Mutex::new(points.into_iter().collect()),
        })
    }

    fn is_empty(&self) -> bool {
        self.remaining.lock().is_empty()
    }
}

impl FailureInjector for FixedFailureInjector {
    fn should_fail(
        &self,
        _instance_id: u64,
        _selection_key: u64,
        point: YieldPoint,
    ) -> Option<LimboError> {
        self.remaining.lock().remove(&point)
    }
}

pub(super) fn wal_path_for_db(path: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(format!("{path}-wal"))
}

fn step_until_checkpoint_before_pager_commit_yield(
    stmt: &mut turso_core::Statement,
    injector: &FixedYieldInjector,
    io: &Arc<dyn IO>,
    context: &str,
) {
    for _ in 0..100_000 {
        match stmt.step().unwrap() {
            turso_core::StepResult::Yield if injector.is_empty() => return,
            turso_core::StepResult::IO | turso_core::StepResult::Yield => io.step().unwrap(),
            turso_core::StepResult::Row => {}
            turso_core::StepResult::Done => {
                panic!("{context} completed before BeforePagerCommit yield")
            }
            other => panic!("unexpected {context} step before yield: {other:?}"),
        }
    }
    panic!("checkpoint did not reach its guarded write phase");
}

fn step_until_done(stmt: &mut turso_core::Statement, io: &Arc<dyn IO>, context: &str) {
    for _ in 0..100_000 {
        match stmt.step().unwrap() {
            turso_core::StepResult::Done => return,
            turso_core::StepResult::Row => {}
            turso_core::StepResult::IO | turso_core::StepResult::Yield => io.step().unwrap(),
            other => panic!("unexpected {context} step after yield: {other:?}"),
        }
    }
    panic!("{context} did not finish");
}

struct ResumeCheckpointAtSeekStartInjector {
    checkpoint: Mutex<Option<turso_core::Statement>>,
    io: Arc<dyn IO>,
    fired: AtomicBool,
}

impl ResumeCheckpointAtSeekStartInjector {
    fn new(checkpoint: turso_core::Statement, io: Arc<dyn IO>) -> Arc<Self> {
        Arc::new(Self {
            checkpoint: Mutex::new(Some(checkpoint)),
            io,
            fired: AtomicBool::new(false),
        })
    }

    fn fired(&self) -> bool {
        self.fired.load(Ordering::Acquire)
    }
}

impl std::fmt::Debug for ResumeCheckpointAtSeekStartInjector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResumeCheckpointAtSeekStartInjector")
            .field("fired", &self.fired())
            .finish_non_exhaustive()
    }
}

impl YieldInjector for ResumeCheckpointAtSeekStartInjector {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        if point != CursorYieldPoint::SeekStart.point() {
            return false;
        }
        if self.fired.swap(true, Ordering::AcqRel) {
            return false;
        }
        let mut checkpoint = self
            .checkpoint
            .lock()
            .take()
            .expect("parked checkpoint statement");
        step_until_done(&mut checkpoint, &self.io, "checkpoint publish during seek");
        false
    }
}

fn drive_statement_to_done(
    statement: &mut turso_core::Statement,
    pager_io: &Arc<dyn turso_core::IO>,
) {
    use turso_core::StepResult;
    for _ in 0..200_000 {
        match statement.step().unwrap() {
            StepResult::Done => return,
            StepResult::IO | StepResult::Yield => pager_io.step().unwrap(),
            other => panic!("unexpected checkpoint step: {other:?}"),
        }
    }
    panic!("checkpoint did not complete");
}

type Store = MvStore<turso_core::mvcc::MvccClock, turso_core::alloc::DynAllocator>;

const TRUNCATE: CheckpointMode = CheckpointMode::Truncate {
    upper_bound_inclusive: None,
};
const PASSIVE: CheckpointMode = CheckpointMode::Passive {
    upper_bound_inclusive: None,
};

/// Which rows the checkpoint under test walks to find what to write.
#[derive(Debug, Clone, Copy)]
enum Walk {
    /// Every row in the store. A blocking checkpoint, and the first passive checkpoint after
    /// an open, do this.
    EveryRow,
    /// Only the rows that commits marked as changed. Later passive checkpoints do this.
    ChangedRows,
}

/// A database whose checkpoints can do `walk`: only a passive checkpoint walks changed rows.
fn database_for_walk(name: &str, walk: Walk) -> TempDatabase {
    match walk {
        Walk::EveryRow => TempDatabase::new_with_mvcc(name),
        Walk::ChangedRows => passive_checkpoint_database(name),
    }
}

/// Completes one checkpoint first when the test wants the next one to walk changed rows only.
fn prepare_walk(db: &TempDatabase, conn: &Arc<Connection>, walk: Walk) {
    match walk {
        Walk::EveryRow => {}
        Walk::ChangedRows => SteppedCheckpoint::start(db, conn, TRUNCATE).finish(),
    }
}

/// What one step of a checkpoint did.
#[derive(Debug, PartialEq, Eq)]
enum Step {
    /// Moved on without waiting.
    Continued,
    /// Waited for I/O.
    WaitedForIo,
    /// Gave control back to the caller although no I/O was pending.
    Yielded,
    Done,
}

/// A checkpoint that the test steps by hand.
struct SteppedCheckpoint {
    machine: CheckpointStateMachine<turso_core::mvcc::MvccClock, turso_core::alloc::DynAllocator>,
    io: Arc<dyn IO + Send>,
}

impl SteppedCheckpoint {
    fn start(db: &TempDatabase, conn: &Arc<Connection>, mode: CheckpointMode) -> Self {
        let machine = CheckpointStateMachine::new(
            conn.get_pager(),
            store(conn),
            conn.clone(),
            true,
            conn.get_sync_mode(),
            turso_core::MAIN_DB_ID,
            mode,
        );
        Self {
            machine,
            io: db.io.clone(),
        }
    }

    fn state(&self) -> CheckpointState {
        self.machine.state()
    }

    fn step(&mut self) -> Step {
        match self.machine.step(&()).unwrap() {
            TransitionResult::Continue => Step::Continued,
            TransitionResult::Done(_) => Step::Done,
            TransitionResult::Io(io) => {
                let yielded = io.is_explicit_yield();
                io.wait(self.io.as_ref()).unwrap();
                if yielded {
                    Step::Yielded
                } else {
                    Step::WaitedForIo
                }
            }
        }
    }

    /// Steps until the checkpoint is about to do the work of `state`.
    fn step_until(&mut self, state: CheckpointState) {
        self.step_until_state(|current| current == state);
    }

    fn step_until_state(&mut self, reached: impl Fn(CheckpointState) -> bool) {
        while !reached(self.state()) {
            assert_ne!(
                self.step(),
                Step::Done,
                "the checkpoint finished before it reached the expected state"
            );
        }
    }

    /// Steps until the checkpoint has done all the work of `state`.
    fn step_while(&mut self, state: CheckpointState) {
        self.step_until_state(|current| current != state);
    }

    /// Steps until the checkpoint has chosen every table and index row it writes.
    fn step_until_collected(&mut self) {
        self.step_until(CheckpointState::CollectIndexRows);
        self.step_while(CheckpointState::CollectIndexRows);
    }

    fn finish(mut self) {
        while self.step() != Step::Done {}
    }

    /// Rowids of the rows of `table` the checkpoint has chosen to write, in collection order.
    fn collected_table_rowids(&self, table: MVTableId) -> Vec<i64> {
        self.machine
            .collected_table_rows()
            .filter(|(row_id, _)| row_id.table_id == table)
            .map(|(row_id, _)| row_id.row_id.to_int_or_panic())
            .collect()
    }

    fn collected_index_row_count(&self, index: MVTableId) -> usize {
        self.machine
            .collected_index_rows()
            .filter(|(row_id, _)| row_id.table_id == index)
            .count()
    }
}

fn passive_checkpoint_database(name: &str) -> TempDatabase {
    TempDatabase::builder()
        .with_db_name(name)
        .with_mvcc(true)
        .with_opts(DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true))
        .build()
}

/// The tests start every checkpoint themselves, so a commit must not start one.
fn connect_without_auto_checkpoint(db: &TempDatabase) -> Arc<Connection> {
    let conn = db.connect_limbo();
    conn.disable_mvcc_auto_checkpoint().unwrap();
    conn
}

/// Inserts `count` rows with rowids from `first_rowid` up, in one transaction.
///
/// The text column sorts like the rowid, so in an index on it a row with a higher rowid
/// comes after every row with a lower one.
fn insert_rows(conn: &Arc<Connection>, table: &str, first_rowid: usize, count: usize) {
    let last_rowid = first_rowid + count - 1;
    conn.execute(format!(
        "INSERT INTO {table} SELECT value, printf('v%08d', value) \
         FROM generate_series({first_rowid}, {last_rowid})"
    ))
    .unwrap();
}

fn store(conn: &Arc<Connection>) -> Arc<Store> {
    conn.mv_store()
        .as_ref()
        .expect("the database uses MVCC")
        .clone()
}

/// The id the MVCC store uses for the table or index called `name`.
fn btree_id(conn: &Arc<Connection>, name: &str) -> MVTableId {
    let rows: Vec<(i64,)> = conn.exec_rows(&format!(
        "SELECT rootpage FROM sqlite_schema WHERE name = '{name}'"
    ));
    store(conn).get_table_id_from_root_page(rows[0].0)
}

/// Whether the row is marked as changed since the last checkpoint that wrote it.
fn is_marked(store: &Store, table: MVTableId, rowid: i64) -> bool {
    store
        .checkpoint_dirty_table_keys
        .contains_key(&RowID::new(table, RowKey::Int(rowid)))
}

fn table_version_count(store: &Store, table: MVTableId) -> usize {
    store
        .rows
        .iter()
        .filter(|entry| entry.key().table_id == table)
        .map(|entry| entry.value().read().len())
        .sum()
}

fn index_version_count(store: &Store, index: MVTableId) -> usize {
    store.index_rows.get(&index).map_or(0, |rows| {
        rows.value()
            .iter()
            .map(|entry| entry.value().read().len())
            .sum()
    })
}

#[test]
fn attached_reader_does_not_pin_read_mark_until_checkpoint_gate_is_available() {
    use turso_core::StepResult;

    let db = MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
    let aux_dir = tempfile::TempDir::new().unwrap();
    let aux_path = aux_dir
        .path()
        .join(format!("aux_{}.db", rand::random::<u64>()));
    let aux_path_str = aux_path.to_str().unwrap().to_string();

    let writer = db.connect();
    writer
        .execute(format!("ATTACH '{aux_path_str}' AS aux"))
        .unwrap();
    writer
        .execute("PRAGMA aux.journal_mode = 'experimental_mvcc'")
        .unwrap();
    let aux_db_id = writer.get_database_id_by_name("aux").unwrap();
    let aux_mv_store = writer
        .mv_store_for_db(aux_db_id)
        .expect("attached aux database must be MVCC");
    aux_mv_store.set_checkpoint_threshold(-1);
    writer
        .execute("CREATE TABLE aux.t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();
    writer
        .execute("INSERT INTO aux.t VALUES (1, 'seed')")
        .unwrap();
    aux_mv_store.set_checkpoint_threshold(0);

    let checkpoint_io = writer
        .get_pager_from_database_index(&aux_db_id)
        .unwrap()
        .io
        .clone();
    let checkpoint_injector =
        FixedYieldInjector::new([CheckpointYieldPoint::BeforePagerCommit.point()]);
    writer.set_yield_injector(Some(checkpoint_injector.clone()));
    let mut checkpointing_insert = writer
        .prepare("INSERT INTO aux.t VALUES (2, 'checkpointed')")
        .unwrap();
    step_until_checkpoint_before_pager_commit_yield(
        &mut checkpointing_insert,
        &checkpoint_injector,
        &checkpoint_io,
        "attached insert",
    );

    let reader = db.connect();
    reader
        .execute(format!("ATTACH '{aux_path_str}' AS aux"))
        .unwrap();
    let reader_aux_db_id = reader.get_database_id_by_name("aux").unwrap();
    let reader_aux_pager = reader
        .get_pager_from_database_index(&reader_aux_db_id)
        .unwrap();
    let read_mark_probe = FixedYieldInjector::new([TransactionYieldPoint::BeforeMvccBegin.point()]);
    reader.set_yield_injector(Some(read_mark_probe.clone()));
    let mut read = reader.prepare("SELECT v FROM aux.t WHERE id = 1").unwrap();
    assert!(
        matches!(read.step().unwrap(), StepResult::Yield) && read_mark_probe.is_empty(),
        "attached reader should yield before opening its MVCC transaction"
    );
    assert!(
        !reader_aux_pager.holds_read_lock(),
        "attached reader must not pin a pager read mark before MVCC begin is allowed"
    );

    match read.step() {
        Ok(StepResult::Busy) | Err(LimboError::Busy) => {}
        other => panic!("attached reader should be Busy before pinning a read mark, got {other:?}"),
    }
    assert!(
        !reader_aux_pager.holds_read_lock(),
        "Busy attached reader must not leave a pager read mark pinned"
    );
    drop(read);
    reader.set_yield_injector(None);

    writer.set_yield_injector(None);
    step_until_done(&mut checkpointing_insert, &checkpoint_io, "attached insert");
}

#[test]
fn drop_attached_checkpoint_paused_at_before_pager_commit() {
    let (db, writer, aux_path_str, _aux_dir) =
        drop_attached_statement_paused_at_checkpoint_before_pager_commit(
            "INSERT INTO aux.t VALUES (2, 'checkpointed')",
        );
    writer
        .execute("PRAGMA aux.wal_checkpoint(TRUNCATE)")
        .unwrap();

    let reader = db.connect();
    reader
        .execute(format!("ATTACH '{aux_path_str}' AS aux"))
        .unwrap();
    assert_eq!(
        get_rows(&reader, "SELECT id, v FROM aux.t ORDER BY id"),
        vec![
            vec![Value::from_i64(1), Value::build_text("seed")],
            vec![Value::from_i64(2), Value::build_text("checkpointed")],
        ]
    );
}

#[test]
fn drop_attached_ddl_checkpoint_paused_at_before_pager_commit_keeps_new_schema() {
    let (db, writer, aux_path_str, _aux_dir) =
        drop_attached_statement_paused_at_checkpoint_before_pager_commit("CREATE TABLE aux.t2(x)");
    assert_eq!(
        get_rows(&writer, "SELECT id, v FROM aux.t ORDER BY id"),
        vec![vec![Value::from_i64(1), Value::build_text("seed")]]
    );
    assert!(get_rows(&writer, "SELECT x FROM aux.t2").is_empty());
    writer.execute("INSERT INTO aux.t2 VALUES (7)").unwrap();
    writer
        .execute("PRAGMA aux.wal_checkpoint(TRUNCATE)")
        .unwrap();

    let reader = db.connect();
    reader
        .execute(format!("ATTACH '{aux_path_str}' AS aux"))
        .unwrap();
    for conn in [&writer, &reader] {
        assert_eq!(
            get_rows(conn, "SELECT id, v FROM aux.t ORDER BY id"),
            vec![vec![Value::from_i64(1), Value::build_text("seed")]]
        );
        assert_eq!(
            get_rows(conn, "SELECT x FROM aux.t2"),
            vec![vec![Value::from_i64(7)]]
        );
    }
}

fn drop_attached_statement_paused_at_checkpoint_before_pager_commit(
    sql: &str,
) -> (MvccTestDbNoConn, Arc<Connection>, String, tempfile::TempDir) {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(DatabaseOpts::new().with_attach(true));
    let aux_dir = tempfile::TempDir::new().unwrap();
    let aux_path = aux_dir
        .path()
        .join(format!("aux_{}.db", rand::random::<u64>()));
    let aux_path_str = aux_path.to_str().unwrap().to_string();

    let writer = db.connect();
    writer
        .execute(format!("ATTACH '{aux_path_str}' AS aux"))
        .unwrap();
    writer
        .execute("PRAGMA aux.journal_mode = 'experimental_mvcc'")
        .unwrap();
    let aux_db_id = writer.get_database_id_by_name("aux").unwrap();
    let aux_mv_store = writer
        .mv_store_for_db(aux_db_id)
        .expect("attached aux database must be MVCC");
    aux_mv_store.set_checkpoint_threshold(-1);
    writer
        .execute("CREATE TABLE aux.t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    writer
        .execute("INSERT INTO aux.t VALUES (1, 'seed')")
        .unwrap();
    aux_mv_store.set_checkpoint_threshold(0);

    let aux_pager = writer.get_pager_from_database_index(&aux_db_id).unwrap();
    let checkpoint_io = aux_pager.io.clone();
    let injector = FixedYieldInjector::new([CheckpointYieldPoint::BeforePagerCommit.point()]);
    writer.set_yield_injector(Some(injector.clone()));
    let mut stmt = writer.prepare(sql).unwrap();
    step_until_checkpoint_before_pager_commit_yield(&mut stmt, &injector, &checkpoint_io, sql);
    assert!(aux_pager.holds_write_lock());
    drop(stmt);
    writer.set_yield_injector(None);

    assert!(
        !aux_pager.holds_write_lock(),
        "dropped checkpoint must release the aux write lock"
    );
    (db, writer, aux_path_str, aux_dir)
}

#[test]
fn test_sql_checkpoint_reinsert_existing_interior_index_key_keeps_sqlite_integrity() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let db_path = db.path().to_string();
    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(payload BLOB, id INTEGER UNIQUE)")
        .unwrap();

    for id in 1..=600 {
        conn.execute(format!(
            "INSERT INTO t(rowid, payload, id) VALUES ({id}, x'70796c6f6164', {id})"
        ))
        .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    for id in 1..=600 {
        conn.execute(format!("DELETE FROM t WHERE id = {id}"))
            .unwrap();
        conn.execute(format!(
            "INSERT INTO t(rowid, payload, id) VALUES ({id}, x'7265696e73657274', {id})"
        ))
        .unwrap();
    }
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("PRAGMA journal_mode = 'wal'").unwrap();

    conn.close().unwrap();
    drop(conn);
    db.close();

    let sqlite = rusqlite::Connection::open(db_path).unwrap();
    let integrity: String = sqlite
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
}

/// Reproducer for an MVCC crash-restart bug in checkpointing.
///
/// Sequence:
/// 1. Create a wide-table style schema and write one row.
/// 2. Simulate an abrupt process death (no clean connection close).
/// 3. Restart, drop the old schema, recreate it, write one new row.
/// 4. Checkpoint.
///
/// Checkpoint should retire the dropped table before creating the replacement table,
/// even when sqlite_schema rowids are reused across a crash + restart cycle.
#[test]
fn test_checkpoint_recovers_after_crash_restart_drop_recreate_table() {
    let mut db = MvccTestDbNoConn::new_with_random_db();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        create_wide_table_like_schema(&conn);
        insert_wide_table_like_batch(&conn, 1, 1);
    }

    db.close();
    db.restart();

    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
        .unwrap();
    drop_wide_table_like_schema(&conn);
    create_wide_table_like_schema(&conn);
    insert_wide_table_like_batch(&conn, 1, 1);
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(
        &conn,
        "SELECT row_number, sheet_id, created_by FROM core ORDER BY id",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].as_int().unwrap(), 1);
    assert_eq!(rows[0][2].to_string(), "seed");

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");

    conn.close().unwrap();
    drop(conn);
    db.restart();

    let conn = db.connect();
    let rows = get_rows(
        &conn,
        "SELECT row_number, sheet_id, created_by FROM core ORDER BY id",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].as_int().unwrap(), 1);
    assert_eq!(rows[0][2].to_string(), "seed");
}

/// Reproducer for the original index-side panic:
/// "Index struct for index_id ... must exist when checkpointing index rows".
///
/// Sequence:
/// 1. Create and checkpoint a table with one row.
/// 2. Create an index on that existing table.
/// 3. Simulate an abrupt process death before the index is checkpointed.
/// 4. Restart, drop and recreate the index, insert one more row.
/// 5. Checkpoint.
///
/// Checkpoint should retire the dropped index before processing recovered index rows,
/// even when sqlite_schema reuses the same rowid for the recreated index.
#[test]
fn test_checkpoint_recovers_after_crash_restart_drop_recreate_index() {
    let mut db = MvccTestDbNoConn::new_with_random_db();

    {
        let conn = db.connect();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
            .unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, portable_changes TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'seed_1', hex(randomblob(16)))")
            .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();
    }

    db.close();
    db.restart();

    let conn = db.connect();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 1000000")
        .unwrap();
    conn.execute("DROP INDEX IF EXISTS idx_t_v").unwrap();
    conn.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'post_2', hex(randomblob(16)))")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let rows = get_rows(&conn, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "seed_1");
    assert_eq!(rows[1][0].as_int().unwrap(), 2);
    assert_eq!(rows[1][1].to_string(), "post_2");

    let rows = get_rows(&conn, "PRAGMA integrity_check");
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][0].to_string(), "ok");

    conn.close().unwrap();
    drop(conn);
    db.restart();

    let conn = db.connect();
    let rows = get_rows(&conn, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
    assert_eq!(rows[0][1].to_string(), "seed_1");
    assert_eq!(rows[1][0].as_int().unwrap(), 2);
    assert_eq!(rows[1][1].to_string(), "post_2");
}

fn create_wide_table_like_schema(conn: &Arc<Connection>) {
    conn.execute(
        "CREATE TABLE IF NOT EXISTS core(
            id INTEGER PRIMARY KEY,
            row_number INTEGER NOT NULL,
            sheet_id INTEGER NOT NULL,
            created_by TEXT,
            updated_by TEXT,
            created_at TEXT DEFAULT (datetime('now')),
            updated_at TEXT DEFAULT (datetime('now')),
            col_1 TEXT,
            col_2 TEXT,
            col_3 TEXT,
            col_4 TEXT,
            col_5 TEXT,
            col_6 TEXT,
            col_7 TEXT,
            col_8 TEXT
        )",
    )
    .unwrap();
    conn.execute("CREATE INDEX IF NOT EXISTS idx_core_sheet_row ON core(sheet_id, row_number)")
        .unwrap();
    conn.execute("CREATE INDEX IF NOT EXISTS idx_core_created ON core(created_at)")
        .unwrap();
    conn.execute("CREATE INDEX IF NOT EXISTS idx_core_updated ON core(updated_at, sheet_id)")
        .unwrap();
    conn.execute("CREATE INDEX IF NOT EXISTS idx_core_created_by ON core(created_by, sheet_id)")
        .unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS metadata(
            sheet_id INTEGER PRIMARY KEY,
            next_row_number INTEGER NOT NULL DEFAULT 1,
            row_count INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT DEFAULT (datetime('now'))
        )",
    )
    .unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS audit_log(
            id INTEGER PRIMARY KEY,
            sheet_id INTEGER NOT NULL,
            action TEXT NOT NULL,
            row_id INTEGER,
            row_number INTEGER,
            created_at TEXT DEFAULT (datetime('now')),
            details TEXT
        )",
    )
    .unwrap();
    conn.execute(
        "CREATE TABLE IF NOT EXISTS trigger_gate(
            id INTEGER PRIMARY KEY,
            sheet_id INTEGER NOT NULL,
            trigger_type TEXT NOT NULL,
            portable_changes TEXT,
            created_at TEXT DEFAULT (datetime('now'))
        )",
    )
    .unwrap();
    conn.execute(
        "INSERT OR IGNORE INTO metadata(sheet_id, next_row_number, row_count, updated_at)
         VALUES (1, 1, 0, datetime('now'))",
    )
    .unwrap();
}

fn drop_wide_table_like_schema(conn: &Arc<Connection>) {
    conn.execute("DROP TABLE IF EXISTS trigger_gate").unwrap();
    conn.execute("DROP TABLE IF EXISTS audit_log").unwrap();
    conn.execute("DROP TABLE IF EXISTS metadata").unwrap();
    conn.execute("DROP INDEX IF EXISTS idx_core_sheet_row")
        .unwrap();
    conn.execute("DROP INDEX IF EXISTS idx_core_created")
        .unwrap();
    conn.execute("DROP INDEX IF EXISTS idx_core_updated")
        .unwrap();
    conn.execute("DROP INDEX IF EXISTS idx_core_created_by")
        .unwrap();
    conn.execute("DROP TABLE IF EXISTS core").unwrap();
}

fn insert_wide_table_like_batch(conn: &Arc<Connection>, start_row_number: i64, rows: usize) {
    conn.execute("BEGIN").unwrap();

    for offset in 0..rows {
        let row_number = start_row_number + offset as i64;
        conn.execute(format!(
            "INSERT INTO core(
                row_number, sheet_id, created_by, updated_by,
                created_at, updated_at,
                col_1, col_2, col_3, col_4, col_5, col_6, col_7, col_8
             ) VALUES (
                {row_number}, 1, 'seed', 'seed',
                datetime('now'), datetime('now'),
                hex(randomblob(8)), hex(randomblob(8)), hex(randomblob(8)), hex(randomblob(8)),
                hex(randomblob(8)), hex(randomblob(8)), hex(randomblob(8)), hex(randomblob(8))
             )",
        ))
        .unwrap();

        conn.execute(format!(
            "INSERT INTO audit_log(sheet_id, action, row_number, details, created_at)
             VALUES (1, 'INSERT', {row_number}, 'wide table repro', datetime('now'))",
        ))
        .unwrap();
    }

    conn.execute(format!(
        "UPDATE metadata
         SET next_row_number = next_row_number + {rows},
             row_count = row_count + {rows},
             updated_at = datetime('now')
         WHERE sheet_id = 1",
    ))
    .unwrap();
    conn.execute(
        "INSERT INTO trigger_gate(sheet_id, trigger_type, portable_changes, created_at)
         VALUES (1, 'ROW_INSERT', '{\"count\": 1}', datetime('now'))",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO trigger_gate(sheet_id, trigger_type, portable_changes, created_at)
         VALUES (1, 'RECALC', '{\"sheet_id\": 1}', datetime('now'))",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO trigger_gate(sheet_id, trigger_type, portable_changes, created_at)
         VALUES (1, 'WEBHOOK', '{\"event\": \"rows_added\"}', datetime('now'))",
    )
    .unwrap();

    conn.execute("COMMIT").unwrap();
}

#[test]
fn update_survives_restart_when_prune_cannot_mark_its_key_again() {
    use turso_core::StepResult;

    let _ = tracing_subscriber::fmt::try_init();
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir
        .path()
        .join("prune-mark-again-oom.db")
        .to_str()
        .unwrap()
        .to_string();
    let opts = DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true);
    let fault = Arc::new(OneShotAllocFault::default());
    {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            &path,
            turso_core::OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(opts)
                .allocators(turso_core::DatabaseAllocators {
                    mv_store: turso_core::alloc::DynAllocator::new(OneShotFaultAlloc(
                        fault.clone(),
                    )),
                    fts: turso_core::alloc::DynAllocator::default(),
                    statement: turso_core::alloc::DynAllocator::default(),
                }),
        )
        .unwrap();
        let checkpointer = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        checkpointer
            .execute("PRAGMA journal_mode = 'mvcc'")
            .unwrap();
        checkpointer
            .execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        checkpointer
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        checkpointer
            .execute("CREATE TABLE driver(id INTEGER PRIMARY KEY)")
            .unwrap();
        checkpointer
            .execute("PRAGMA wal_checkpoint(PASSIVE)")
            .unwrap();
        checkpointer
            .execute("INSERT INTO t VALUES (1, 'old')")
            .unwrap();
        let mvstore = db.get_mv_store().clone().unwrap();
        let root_page = get_rows(
            &checkpointer,
            "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = 't'",
        )[0][0]
            .as_int()
            .unwrap();
        let key = RowID::new(
            mvstore.get_table_id_from_root_page(root_page),
            RowKey::Int(1),
        );
        let dirty_stamp = |key: &RowID| {
            mvstore
                .checkpoint_dirty_table_keys
                .get(key)
                .map(|entry| entry.value().load(Ordering::Acquire))
        };
        assert!(dirty_stamp(&key).is_some());

        let writer = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        writer.execute("BEGIN CONCURRENT").unwrap();
        writer
            .execute("UPDATE t SET v = 'new' WHERE id = 1")
            .unwrap();
        let update_tx = writer.get_mv_tx().unwrap().0;

        let checkpoint_hooks = Arc::new(ParkAfterCollectThenArmFault {
            parked: AtomicBool::new(false),
            fault: fault.clone(),
        });
        checkpointer.set_yield_injector(Some(checkpoint_hooks.clone()));
        let pager_io = checkpointer.get_pager().io.clone();
        mvstore.set_checkpoint_threshold(0);
        let mut first_checkpoint = checkpointer
            .prepare("INSERT INTO driver VALUES (1)")
            .unwrap();
        loop {
            match first_checkpoint.step().unwrap() {
                StepResult::IO | StepResult::Yield
                    if checkpoint_hooks.parked.load(Ordering::SeqCst) =>
                {
                    break
                }
                StepResult::IO | StepResult::Yield => pager_io.step().unwrap(),
                other => {
                    panic!("the auto-checkpoint ended before it collected table rows: {other:?}")
                }
            }
        }
        mvstore.set_checkpoint_threshold(-1);

        let log_written =
            FixedYieldInjector::new([CommitYieldPoint::LogRecordMarkedWritten.point()]);
        writer.set_yield_injector(Some(log_written.clone()));
        let mut commit = writer.prepare("COMMIT").unwrap();
        loop {
            match commit.step().unwrap() {
                StepResult::IO | StepResult::Yield if log_written.is_empty() => break,
                StepResult::IO | StepResult::Yield => pager_io.step().unwrap(),
                other => panic!("COMMIT ended before LogRecordMarkedWritten: {other:?}"),
            }
        }
        let preparing_end_ts = || match mvstore.tx_snapshot(update_tx).map(|tx| tx.state) {
            Some(TransactionState::Preparing(end_ts)) => end_ts,
            other => panic!("the UPDATE must still be Preparing, got {other:?}"),
        };
        let update_end_ts = preparing_end_ts();
        assert_eq!(dirty_stamp(&key), Some(update_end_ts));

        drive_statement_to_done(&mut first_checkpoint, &pager_io);
        drop(first_checkpoint);
        checkpointer.set_yield_injector(None);
        fault.armed.store(false, Ordering::SeqCst);
        assert_eq!(fault.fired.load(Ordering::SeqCst), 1);
        let failed_allocation = fault.failed_allocation.lock().take().unwrap();
        assert!(
            failed_allocation.contains("prune_dirty_keys")
                && failed_allocation.contains("mark_checkpoint_dirty_key"),
            "the failed allocation must be the second mark in prune_dirty_keys:\n{failed_allocation}"
        );

        assert!(mvstore.checkpoint_snapshot_ts() < update_end_ts);
        checkpointer
            .execute("PRAGMA wal_checkpoint(PASSIVE)")
            .unwrap();
        assert_eq!(preparing_end_ts(), update_end_ts);

        drive_statement_to_done(&mut commit, &pager_io);
        drop(commit);
        writer.set_yield_injector(None);

        checkpointer
            .execute("PRAGMA wal_checkpoint(PASSIVE)")
            .unwrap();
    }

    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        &path,
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let rows = get_rows(
        &db.connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap(),
        "SELECT v FROM t WHERE id = 1",
    );
    assert_eq!(
        rows[0][0].to_string(),
        "new",
        "the committed UPDATE was lost after restart"
    );
}

#[derive(Debug)]
struct ParkAfterCollectThenArmFault {
    parked: AtomicBool,
    fault: Arc<OneShotAllocFault>,
}

impl YieldInjector for ParkAfterCollectThenArmFault {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        if point == CheckpointYieldPoint::AfterCollectTableRows.point() {
            return !self.parked.swap(true, Ordering::SeqCst);
        }
        if point == CheckpointYieldPoint::AfterDurableBoundaryAdvanced.point() {
            self.fault.armed.store(true, Ordering::SeqCst);
        }
        false
    }
}

#[derive(Debug, Default)]
struct OneShotAllocFault {
    armed: AtomicBool,
    fired: AtomicU64,
    failed_allocation: Mutex<Option<String>>,
}

#[derive(Clone, Debug)]
struct OneShotFaultAlloc(Arc<OneShotAllocFault>);

unsafe impl turso_core::alloc::ApiAllocator for OneShotFaultAlloc {
    fn allocate(
        &self,
        layout: turso_core::alloc::Layout,
    ) -> std::result::Result<std::ptr::NonNull<[u8]>, turso_core::alloc::AllocError> {
        if self.0.armed.swap(false, Ordering::SeqCst) {
            self.0.fired.fetch_add(1, Ordering::SeqCst);
            *self.0.failed_allocation.lock() =
                Some(std::backtrace::Backtrace::force_capture().to_string());
            return Err(turso_core::alloc::AllocError);
        }
        <turso_core::alloc::TursoAllocator as turso_core::alloc::ApiAllocator>::allocate(
            &turso_core::alloc::TursoAllocator,
            layout,
        )
    }

    unsafe fn deallocate(&self, ptr: std::ptr::NonNull<u8>, layout: turso_core::alloc::Layout) {
        unsafe {
            <turso_core::alloc::TursoAllocator as turso_core::alloc::ApiAllocator>::deallocate(
                &turso_core::alloc::TursoAllocator,
                ptr,
                layout,
            )
        }
    }
}

#[test]
fn close_of_last_connection_does_not_fsync_wal() {
    let io = Arc::new(SyncCountingIo::new("close-sync-count.db"));
    let db = Database::open_file_with_flags(
        io.clone(),
        "close-sync-count.db",
        OpenFlags::Create,
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    let before = io.counts();
    conn.close().unwrap();
    assert_eq!(io.counts(), before);
}

#[test]
fn close_of_last_connection_fsyncs_wal_with_frames_not_in_db_file() {
    let io = Arc::new(SyncCountingIo::new("close-sync-count-passive.db"));
    let db = Database::open_file_with_flags(
        io.clone(),
        "close-sync-count-passive.db",
        OpenFlags::Create,
        DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let writer = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    writer.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    writer.execute("CREATE TABLE t(x)").unwrap();
    let reader = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    reader.execute("BEGIN").unwrap();
    reader.execute("SELECT * FROM t").unwrap();
    writer.execute("INSERT INTO t VALUES (1)").unwrap();
    let rows: Vec<(i64, i64, i64)> = writer.exec_rows("PRAGMA wal_checkpoint(PASSIVE)");
    let [(_, frames_in_wal, frames_in_db_file)] = rows[..] else {
        panic!("PRAGMA wal_checkpoint returned {rows:?}");
    };
    assert!(
        frames_in_wal > frames_in_db_file,
        "the open read transaction should have kept the passive checkpoint from backfilling"
    );
    writer.close().unwrap();
    reader.execute("COMMIT").unwrap();
    let before = io.counts();
    reader.close().unwrap();
    assert_eq!(io.counts().wal - before.wal, 1);
}

/// A checkpoint whose logical-log truncate completes on a later I/O step must
/// still leave the log offset at 0, so that VACUUM and the connection statistics see
/// the empty log.
#[test]
fn checkpoint_with_queued_log_truncate_resets_log_offset() {
    use crate::queued_io::QueuedIo;

    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file_with_flags(
        io,
        "queued-truncate.db",
        OpenFlags::default(),
        DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    let mv_store = conn.mv_store().as_ref().unwrap().clone();
    assert!(mv_store.logical_log_offset() > 0);

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(mv_store.logical_log_offset(), 0);
    conn.execute("VACUUM").unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT id, v FROM t"),
        vec![vec![Value::from_i64(1), Value::build_text("a")]]
    );
}

/// With the passive checkpoint flag on, an explicit TRUNCATE that finds another checkpoint
/// in progress must return Busy. Before, it did no work and returned `0|0|0`, which is also
/// the result of a TRUNCATE that empties the logical log.
#[test]
fn truncate_returns_busy_while_another_checkpoint_runs() {
    let (db, other) = run_while_auto_checkpoint_paused("PRAGMA wal_checkpoint(TRUNCATE)");

    other.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        db.get_mvcc_store().get_logical_log_file().size().unwrap(),
        0
    );
}

/// An explicit PASSIVE checkpoint must also return Busy. Only the commit auto-checkpoint
/// does no work when another checkpoint is in progress.
#[test]
fn explicit_passive_returns_busy_while_another_checkpoint_runs() {
    let (db, other) = run_while_auto_checkpoint_paused("PRAGMA wal_checkpoint(PASSIVE)");

    let rows = get_rows(&other, "PRAGMA wal_checkpoint(PASSIVE)");
    assert_eq!(rows[0][0].as_int(), Some(0), "busy column: {rows:?}");
    assert_eq!(
        db.get_mvcc_store().get_logical_log_file().size().unwrap(),
        0
    );
}

/// `PRAGMA journal_mode = wal` runs a TRUNCATE checkpoint before it leaves MVCC. Before,
/// the contended checkpoint did no work, the mode changed with the row still only in the
/// logical log, and the paused INSERT then panicked.
#[test]
fn journal_mode_wal_returns_busy_while_another_checkpoint_runs() {
    let (_db, other) = run_while_auto_checkpoint_paused("PRAGMA journal_mode = 'wal'");

    let rows = get_rows(&other, "PRAGMA journal_mode");
    assert_eq!(rows[0][0].to_string(), "mvcc");
    let rows = get_rows(&other, "PRAGMA journal_mode = 'wal'");
    assert_eq!(rows[0][0].to_string(), "wal");
    let rows = get_rows(&other, "SELECT id, v FROM t");
    assert_eq!(rows.len(), 1, "row lost after journal_mode = wal: {rows:?}");
}

/// Commits a row on one connection and stops the commit's auto-checkpoint after it sets
/// `checkpoint_gate`. Runs `sql` on a second connection and checks that it returns
/// Busy. Then lets the auto-checkpoint finish and checks that the row is there. Returns the
/// database and the second connection.
fn run_while_auto_checkpoint_paused(sql: &str) -> (MvccTestDbNoConn, Arc<Connection>) {
    use turso_core::StepResult;

    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();

    let injector = FixedYieldInjector::new([CheckpointYieldPoint::BeforeCollectTableRows.point()]);
    conn.set_yield_injector(Some(injector.clone()));
    let mut insert = conn.prepare("INSERT INTO t VALUES (1, 'x')").unwrap();
    let pager_io = conn.get_pager().io.clone();
    while !injector.is_empty() {
        match insert.step().unwrap() {
            StepResult::IO => pager_io.step().unwrap(),
            StepResult::Yield => {}
            other => panic!("INSERT finished before its auto-checkpoint stopped: {other:?}"),
        }
    }

    let other = db.connect();
    let result = other
        .prepare(sql)
        .and_then(|mut stmt| stmt.run_collect_rows());
    // `journal_mode = wal` drops the MV store when it succeeds.
    let log_size = db
        .get_db()
        .get_mv_store()
        .as_ref()
        .map(|store| store.get_logical_log_file().size().unwrap());
    assert!(
        matches!(result, Err(LimboError::Busy)),
        "contended `{sql}` must return Busy, got {result:?}, logical log size {log_size:?}"
    );

    drive_statement_to_done(&mut insert, &pager_io);
    conn.set_yield_injector(None);
    drop(insert);

    let rows = get_rows(&other, "SELECT id, v FROM t");
    assert_eq!(rows.len(), 1, "row lost: {rows:?}");
    (db, other)
}

/// VACUUM gives each table the table id of its new root page. A passive checkpoint created
/// before VACUUM must not keep the old table id of `__turso_internal_mvcc_meta`: VACUUM gives
/// the old root page of that table to `e`, and the checkpoint wrote `persistent_tx_ts_max`
/// into `e`.
#[test]
fn passive_checkpoint_created_before_vacuum_writes_metadata_into_meta_table() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("vacuum.db");
    let path = path.to_str().unwrap();
    let meta_query = "SELECT v FROM __turso_internal_mvcc_meta WHERE k = 'persistent_tx_ts_max'";
    let before;
    {
        let db = open_db_with_meta_table_after_user_tables(path, true);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        before = get_rows(&conn, meta_query)[0][0].as_int().unwrap();
        let (_other, mut pragma, io) =
            pause_journal_mode_wal(&db, CheckpointYieldPoint::BeforePrepareCheckpoint.point());

        conn.execute("VACUUM").unwrap();
        conn.execute("INSERT INTO b VALUES (1)").unwrap();
        step_until_done(&mut pragma, &io, "PRAGMA journal_mode = 'wal'");
    }

    let db = open_db_with_meta_table_after_user_tables(path, true);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT rowid, * FROM e"),
        Vec::<Vec<Value>>::new()
    );
    let after = get_rows(&conn, meta_query)[0][0].as_int().unwrap();
    assert!(
        after > before,
        "the checkpoint did not advance persistent_tx_ts_max: {before} -> {after}"
    );
    assert_eq!(
        get_rows(&conn, "SELECT x FROM b"),
        vec![vec![Value::from_i64(1)]]
    );
    assert_integrity_ok(&conn);
}

/// VACUUM must not run while a passive checkpoint collects rows. The checkpoint does not hold
/// the blocking checkpoint lock yet, and it uses the table ids from before VACUUM.
#[test]
fn vacuum_returns_busy_while_passive_checkpoint_collects_rows() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("vacuum.db");
    let db = open_db_with_meta_table_after_user_tables(path.to_str().unwrap(), true);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let (_other, mut pragma, io) =
        pause_journal_mode_wal(&db, CheckpointYieldPoint::BeforeCollectTableRows.point());

    let result = conn.execute("VACUUM");
    assert!(
        matches!(result, Err(LimboError::Busy)),
        "VACUUM during a passive checkpoint must return Busy, got {result:?}"
    );
    step_until_done(&mut pragma, &io, "PRAGMA journal_mode = 'wal'");
    conn.execute("VACUUM").unwrap();
    conn.execute("INSERT INTO b VALUES (1)").unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT rowid, * FROM e"),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        get_rows(&conn, "SELECT x FROM b"),
        vec![vec![Value::from_i64(1)]]
    );
    assert_integrity_ok(&conn);
}

/// With the passive checkpoint, a transaction does not hold the blocking checkpoint lock.
/// VACUUM must still find it, return Busy, and release all that it took.
#[test]
fn vacuum_returns_busy_while_transaction_is_open_with_passive_checkpoint() {
    for begin in ["BEGIN", "BEGIN CONCURRENT"] {
        for sql in ["SELECT * FROM b", "INSERT INTO b VALUES (2)"] {
            let temp_dir = tempfile::TempDir::new().unwrap();
            let path = temp_dir.path().join("vacuum.db");
            let db = open_db_with_meta_table_after_user_tables(path.to_str().unwrap(), true);
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            conn.execute("INSERT INTO b VALUES (1)").unwrap();
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            let other = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            other.execute(begin).unwrap();
            get_rows(&other, sql);

            let result = conn.execute("VACUUM");
            assert!(
                matches!(result, Err(LimboError::Busy)),
                "{begin}; {sql}: VACUUM must return Busy, got {result:?}"
            );
            other.execute("COMMIT").unwrap();
            let rows = get_rows(&conn, "SELECT x FROM b ORDER BY x");

            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            conn.execute("VACUUM").unwrap();
            assert_eq!(rows.len(), if sql.starts_with("INSERT") { 2 } else { 1 });
            assert_eq!(get_rows(&other, "SELECT x FROM b ORDER BY x"), rows);
            assert_integrity_ok(&conn);
        }
    }
}

/// A passive checkpoint keeps row versions that it wrote while a reader was open. It also
/// keeps them when it returns Busy after it wrote them, and a later checkpoint does not drop
/// them. VACUUM must accept these versions after the reader ends.
#[test]
fn vacuum_succeeds_after_passive_checkpoint_kept_versions() {
    for checkpoints in [
        ["PRAGMA wal_checkpoint(PASSIVE)", "SELECT 1"],
        [
            "PRAGMA wal_checkpoint(TRUNCATE)",
            "PRAGMA wal_checkpoint(TRUNCATE)",
        ],
    ] {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("vacuum.db");
        let path = path.to_str().unwrap();
        let expected = [1, 3, 4].map(|x| vec![Value::from_i64(x)]);
        let query = "SELECT x FROM b INDEXED BY bx WHERE x > 0 ORDER BY x";
        {
            let db = open_db_with_meta_table_after_user_tables(path, true);
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            let reader = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            conn.execute("CREATE INDEX bx ON b(x)").unwrap();
            conn.execute("INSERT INTO b VALUES (1), (2)").unwrap();
            reader.execute("BEGIN").unwrap();
            get_rows(&reader, query);
            conn.execute("INSERT INTO b VALUES (3)").unwrap();
            conn.execute("DELETE FROM b WHERE x = 2").unwrap();
            let result = conn.execute(checkpoints[0]);
            assert!(
                matches!(result, Ok(()) | Err(LimboError::Busy)),
                "{result:?}"
            );
            reader.execute("COMMIT").unwrap();
            conn.execute(checkpoints[1]).unwrap();

            conn.execute("VACUUM").unwrap();
            conn.execute("INSERT INTO b VALUES (4)").unwrap();
            assert_eq!(get_rows(&reader, query), expected);

            // The next checkpoint must keep the versions that this reader needs.
            reader.execute("BEGIN").unwrap();
            get_rows(&reader, query);
            conn.execute("UPDATE b SET x = x + 10").unwrap();
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
            assert_eq!(get_rows(&reader, query), expected);
            reader.execute("COMMIT").unwrap();
            conn.execute("UPDATE b SET x = x - 10").unwrap();
        }

        let db = open_db_with_meta_table_after_user_tables(path, true);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(get_rows(&conn, query), expected);
        assert_integrity_ok(&conn);
    }
}

/// A commit writes no log frame for a row that the transaction itself inserted and deleted, so
/// VACUUM runs without a checkpoint. The version of that row is above the durable boundary,
/// but no commit is lost.
#[test]
fn vacuum_succeeds_after_transaction_deleted_its_own_insert() {
    for passive in [false, true] {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("vacuum.db");
        let path = path.to_str().unwrap();
        let expected = [1, 2, 4].map(|x| vec![Value::from_i64(x)]);
        let query = "SELECT x FROM t INDEXED BY tx WHERE x > 0 ORDER BY x";
        {
            let db = open_vacuum_db(path, passive);
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            conn.execute("CREATE TABLE t(x)").unwrap();
            conn.execute("CREATE INDEX tx ON t(x)").unwrap();
            conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (3)").unwrap();
            conn.execute("DELETE FROM t WHERE x = 3").unwrap();
            conn.execute("COMMIT").unwrap();

            conn.execute("VACUUM").unwrap();
            conn.execute("INSERT INTO t VALUES (4)").unwrap();
            assert_eq!(get_rows(&conn, query), expected);
        }

        let db = open_vacuum_db(path, passive);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(get_rows(&conn, query), expected);
        assert_integrity_ok(&conn);
    }
}

/// A passive checkpoint compacts a sequence with deletes above the durable boundary, which it
/// does not log. VACUUM must accept them. It can drop them, because the next checkpoint
/// compacts the sequence again.
#[test]
fn vacuum_succeeds_after_passive_checkpoint_compacted_sequence() {
    let temp_dir = tempfile::TempDir::new().unwrap();
    let path = temp_dir.path().join("vacuum.db");
    let path = path.to_str().unwrap();
    let next_value = |conn: &Arc<Connection>| {
        conn.execute("BEGIN CONCURRENT").unwrap();
        let value = get_rows(conn, "SELECT nextval('s')")[0][0]
            .as_int()
            .unwrap();
        conn.execute("COMMIT").unwrap();
        value
    };
    let sequence_values = "SELECT value FROM __turso_internal_seq_s ORDER BY value";
    {
        let db = open_vacuum_db(path, true);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        conn.execute("CREATE SEQUENCE s").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        assert_eq!([next_value(&conn), next_value(&conn)], [1, 2]);
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();

        conn.execute("VACUUM").unwrap();
        assert_eq!(next_value(&conn), 3);
    }

    let db = open_vacuum_db(path, true);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(next_value(&conn), 4);
    // The first checkpoint records the deletes, and the second one writes them.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        get_rows(&conn, sequence_values),
        vec![vec![Value::from_i64(4)]]
    );
    assert_integrity_ok(&conn);
}

/// A checkpoint created before VACUUM must not compact a sequence at its old root page.
/// VACUUM gives the old root page of the backing table of `s` to `b`, and the compaction
/// deleted every row of `b` except the last one.
#[test]
fn checkpoint_created_before_vacuum_compacts_sequence_at_its_new_root_page() {
    for passive in [false, true] {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("vacuum.db");
        let path = path.to_str().unwrap();
        let root_of = |conn: &Arc<Connection>, name: &str| {
            let sql = format!("SELECT rootpage FROM sqlite_schema WHERE name = '{name}'");
            get_rows(conn, &sql)[0][0].clone()
        };
        let sequence_values = "SELECT value FROM __turso_internal_seq_s ORDER BY value";
        {
            let db = open_vacuum_db(path, passive);
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            for sql in [
                "CREATE TABLE a(x)",
                "CREATE TABLE b(x)",
                "PRAGMA journal_mode = 'mvcc'",
                "PRAGMA mvcc_checkpoint_threshold = -1",
                "CREATE SEQUENCE s",
                "INSERT INTO b VALUES (10), (20), (30)",
                "DROP TABLE a",
                "PRAGMA wal_checkpoint(TRUNCATE)",
            ] {
                conn.execute(sql).unwrap();
            }
            let old_sequence_root = root_of(&conn, "__turso_internal_seq_s");
            let (_other, mut pragma, io) =
                pause_journal_mode_wal(&db, CheckpointYieldPoint::BeforePrepareCheckpoint.point());

            conn.execute("VACUUM").unwrap();
            assert_eq!(root_of(&conn, "b"), old_sequence_root);
            conn.execute("INSERT INTO b VALUES (1)").unwrap();
            for _ in 0..2 {
                conn.execute("BEGIN CONCURRENT").unwrap();
                conn.execute("SELECT nextval('s')").unwrap();
                conn.execute("COMMIT").unwrap();
            }
            assert!(get_rows(&conn, sequence_values).len() > 1);
            step_until_done(&mut pragma, &io, "PRAGMA journal_mode = 'wal'");
        }

        let db = open_vacuum_db(path, passive);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(
            get_rows(&conn, "SELECT rowid, x FROM b ORDER BY rowid"),
            [(1, 10), (2, 20), (3, 30), (4, 1)]
                .map(|(rowid, x)| vec![Value::from_i64(rowid), Value::from_i64(x)]),
            "passive: {passive}"
        );
        assert_eq!(
            get_rows(&conn, sequence_values),
            vec![vec![Value::from_i64(2)]],
            "passive: {passive}"
        );
        assert_integrity_ok(&conn);
    }
}

/// After its checkpoint, `PRAGMA journal_mode = 'wal'` writes page 1 and drops the MV store. A
/// VACUUM in between moved the root pages, and the old page 1 swapped `b` and `e`. A commit in
/// between was lost.
#[test]
fn journal_mode_wal_keeps_other_connections_out_after_its_checkpoint() {
    for passive in [false, true] {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("vacuum.db");
        let path = path.to_str().unwrap();
        let rows = |values: &[i64]| -> Vec<Vec<Value>> {
            values.iter().map(|x| vec![Value::from_i64(*x)]).collect()
        };
        {
            let db = open_db_with_meta_table_after_user_tables(path, passive);
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            let assert_closed = || {
                for sql in [
                    "VACUUM",
                    "INSERT INTO b VALUES (9)",
                    "PRAGMA wal_checkpoint(TRUNCATE)",
                ] {
                    let result = conn.execute(sql);
                    assert!(
                        matches!(result, Err(LimboError::Busy)),
                        "passive: {passive}, {sql}: {result:?}"
                    );
                }
            };
            let (_other, pragma, _io) =
                pause_journal_mode_wal(&db, JournalModeYieldPoint::BeforeUpdateHeader.point());
            assert_closed();
            // An abandoned switch opens the store again.
            drop(pragma);
            conn.execute("INSERT INTO b VALUES (1)").unwrap();

            let old_store = store(&conn);
            let (_other, mut pragma, io) =
                pause_journal_mode_wal(&db, JournalModeYieldPoint::BeforeUpdateHeader.point());
            assert_closed();
            // A crash here leaves a database in MVCC mode that has every commit.
            let crashed = temp_dir.path().join("crashed.db");
            let crashed = crashed.to_str().unwrap();
            for suffix in ["", "-wal", "-log"] {
                if std::path::Path::new(&format!("{path}{suffix}")).exists() {
                    std::fs::copy(format!("{path}{suffix}"), format!("{crashed}{suffix}")).unwrap();
                }
            }
            let recovered = open_vacuum_db(crashed, passive);
            let recovered = recovered
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            assert_eq!(get_rows(&recovered, "SELECT x FROM b"), rows(&[1]));
            assert_eq!(
                get_rows(&recovered, "PRAGMA journal_mode")[0][0].to_string(),
                "mvcc"
            );
            step_until_done(&mut pragma, &io, "PRAGMA journal_mode = 'wal'");

            // A thread that got the store before the switch cannot commit to it.
            let result = old_store.begin_tx(conn.get_pager());
            assert!(matches!(result, Err(LimboError::Busy)), "{result:?}");
            conn.execute("INSERT INTO b VALUES (2)").unwrap();
            assert_eq!(get_rows(&conn, "SELECT x FROM b"), rows(&[1, 2]));
        }

        let db = open_vacuum_db(path, passive);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(
            get_rows(&conn, "PRAGMA journal_mode")[0][0].to_string(),
            "wal"
        );
        assert_eq!(get_rows(&conn, "SELECT x FROM b"), rows(&[1, 2]));
        assert_eq!(get_rows(&conn, "SELECT * FROM e"), Vec::<Vec<Value>>::new());
        assert_integrity_ok(&conn);
    }
}

/// Other connections can work while the passive checkpoint of `PRAGMA journal_mode = 'wal'`
/// collects rows, and between any checkpoint and the closing of the MV store. The switch must
/// use the page 1 that a VACUUM wrote there, and return Busy if it would lose a transaction.
#[test]
fn journal_mode_wal_returns_busy_if_it_would_lose_a_transaction() {
    let close = JournalModeYieldPoint::BeforeCloseMvStore.point();
    let collect = CheckpointYieldPoint::BeforeCollectTableRows.point();
    let insert = "INSERT INTO b VALUES (1)";
    for (passive, point, statements, busy) in [
        (false, close, &["VACUUM"][..], false),
        (true, close, &["VACUUM"], false),
        (false, close, &[insert], true),
        (true, close, &[insert], true),
        (false, close, &["VACUUM", insert], true),
        (true, close, &["VACUUM", insert], true),
        // The commit is only in the WAL.
        (
            true,
            close,
            &[insert, "PRAGMA wal_checkpoint(PASSIVE)"],
            true,
        ),
        (false, close, &["BEGIN", insert], true),
        (true, close, &["BEGIN", insert], true),
        (true, collect, &[insert], true),
        (true, collect, &["BEGIN", insert], true),
    ] {
        let context = format!("passive: {passive}, {point:?}, {statements:?}");
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("vacuum.db");
        let path = path.to_str().unwrap();
        {
            let db = open_db_with_meta_table_after_user_tables(path, passive);
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            let (other, mut pragma, _io) = pause_journal_mode_wal(&db, point);
            for sql in statements {
                conn.execute(sql).unwrap();
            }
            let result = pragma.run_ignore_rows();
            if busy {
                assert!(
                    matches!(result, Err(LimboError::Busy)),
                    "{context}: {result:?}"
                );
            } else {
                result.unwrap();
            }
            drop(pragma);
            if !conn.get_auto_commit() {
                conn.execute("COMMIT").unwrap();
            }
            if !statements.contains(&insert) {
                conn.execute(insert).unwrap();
            }
            other.execute("PRAGMA journal_mode = 'wal'").unwrap();
        }

        let db = open_vacuum_db(path, passive);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(
            get_rows(&conn, "PRAGMA journal_mode")[0][0].to_string(),
            "wal",
            "{context}"
        );
        assert_eq!(
            get_rows(&conn, "SELECT x FROM b"),
            vec![vec![Value::from_i64(1)]],
            "{context}"
        );
        assert_eq!(
            get_rows(&conn, "SELECT * FROM e"),
            Vec::<Vec<Value>>::new(),
            "{context}"
        );
        assert_integrity_ok(&conn);
    }
}

/// When `PRAGMA journal_mode = 'wal'` is dropped after it submitted its write of page 1, the file
/// says WAL. The MV store must then stay closed, because a commit to its log is lost.
#[test]
fn journal_mode_wal_dropped_at_any_io_keeps_later_commits() {
    for passive in [false, true] {
        let mut modes = Vec::new();
        for steps in 1.. {
            let context = format!("passive: {passive}, dropped after {steps} steps");
            let path = format!("journal-mode-wal-dropped-{passive}-{steps}.db");
            let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
            let db = open_vacuum_db_with_io(io.clone(), &path, passive);
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            conn.execute("CREATE TABLE t(x)").unwrap();
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            conn.execute("INSERT INTO t VALUES (1)").unwrap();

            let other = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            let mut pragma = other.prepare("PRAGMA journal_mode = 'wal'").unwrap();
            let mut finished = false;
            for step in 0..steps {
                if step > 0 {
                    io.step().unwrap();
                }
                match pragma.step().unwrap() {
                    StepResult::IO | StepResult::Yield => {}
                    _ => {
                        finished = true;
                        break;
                    }
                }
            }
            drop(pragma);
            if finished {
                break;
            }
            modes.push(assert_later_commits_survive(
                io, &path, passive, db, conn, other, &context,
            ));
        }
        // The drops covered the switch before and after its write of page 1.
        modes.dedup();
        assert_eq!(modes, ["mvcc", "wal"], "passive: {passive}");
    }
}

/// When the write of page 1 fails, the file can say MVCC or WAL. Later commits must survive in
/// the two cases. Here the file still says MVCC. The reported mode must be the mode in use, and
/// the next switch must complete, to WAL or back to MVCC.
#[test]
fn journal_mode_wal_with_failed_header_write_can_be_repaired() {
    for passive in [false, true] {
        for failures in [1, 2] {
            for retry in [None, Some("wal"), Some("mvcc")] {
                let context = format!("passive: {passive}, failures: {failures}, retry: {retry:?}");
                let path =
                    format!("journal-mode-wal-failed-write-{passive}-{failures}-{retry:?}.db");
                let limit = Arc::new(AtomicU64::new(u64::MAX));
                let io: Arc<dyn IO> = Arc::new(CapacityIo {
                    inner: Arc::new(MemoryYieldIO::new()),
                    db_path: path.clone(),
                    limit: limit.clone(),
                    short_write: false,
                });
                let db = open_vacuum_db_with_io(io.clone(), &path, passive);
                let conn = db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
                conn.execute("CREATE TABLE t(x)").unwrap();
                conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
                conn.execute("INSERT INTO t VALUES (1)").unwrap();

                let (other, mut pragma, _io) =
                    pause_journal_mode_wal(&db, JournalModeYieldPoint::BeforeUpdateHeader.point());
                limit.store(0, Ordering::SeqCst);
                let result = pragma.run_ignore_rows();
                assert!(
                    matches!(result, Err(LimboError::CompletionError(_))),
                    "{context}: {result:?}"
                );
                drop(pragma);
                for _ in 1..failures {
                    let result = other.execute("PRAGMA journal_mode = 'wal'");
                    assert!(
                        matches!(result, Err(LimboError::CompletionError(_))),
                        "{context}: {result:?}"
                    );
                }
                limit.store(u64::MAX, Ordering::SeqCst);

                let assert_mode = |expected: &str| {
                    for c in [&conn, &other] {
                        let mode = get_rows(c, "PRAGMA journal_mode")[0][0].to_string();
                        assert_eq!(mode, expected, "{context}");
                        let begin = c.execute("BEGIN CONCURRENT");
                        assert_eq!(begin.is_ok(), expected == "mvcc", "{context}: {begin:?}");
                        if begin.is_ok() {
                            c.execute("COMMIT").unwrap();
                        }
                    }
                };
                assert_mode("wal");
                if let Some(mode) = retry {
                    // This commit is in the WAL when the next switch starts.
                    conn.execute("INSERT INTO t VALUES (0)").unwrap();
                    conn.execute("DELETE FROM t WHERE x = 0").unwrap();
                    other
                        .execute(format!("PRAGMA journal_mode = '{mode}'"))
                        .expect(&context);
                    assert_mode(mode);
                }
                let mode =
                    assert_later_commits_survive(io, &path, passive, db, conn, other, &context);
                assert_eq!(mode, retry.unwrap_or("mvcc"), "{context}");
            }
        }
    }
}

/// The opposite switch: when its write of page 1 fails, the database stays in WAL mode, and the
/// next switch to MVCC must complete.
#[test]
fn journal_mode_mvcc_with_failed_header_write_can_be_repeated() {
    let path = "journal-mode-mvcc-failed-write.db";
    let limit = Arc::new(AtomicU64::new(u64::MAX));
    let io: Arc<dyn IO> = Arc::new(CapacityIo {
        inner: Arc::new(MemoryYieldIO::new()),
        db_path: path.to_string(),
        limit: limit.clone(),
        short_write: false,
    });
    let db = open_vacuum_db_with_io(io.clone(), path, false);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    // With an empty WAL, the first write to the database file is the write of page 1.
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let mode = || get_rows(&conn, "PRAGMA journal_mode")[0][0].to_string();

    limit.store(0, Ordering::SeqCst);
    let result = conn.execute("PRAGMA journal_mode = 'mvcc'");
    assert!(
        matches!(result, Err(LimboError::CompletionError(_))),
        "{result:?}"
    );
    limit.store(u64::MAX, Ordering::SeqCst);
    assert_eq!(mode(), "wal");

    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    assert_eq!(mode(), "mvcc");
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("COMMIT").unwrap();
    let other = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let mode = assert_later_commits_survive(io, path, false, db, conn, other, "mvcc");
    assert_eq!(mode, "mvcc");
}

/// The opposite switch runs a WAL checkpoint. When the statement is dropped during that
/// checkpoint, the connection must release the WAL locks. Before, every later write returned Busy.
#[test]
fn journal_mode_mvcc_dropped_during_its_checkpoint_releases_wal_locks() {
    let mut dropped = 0;
    for steps in 1.. {
        let context = format!("dropped after {steps} steps");
        let path = format!("journal-mode-mvcc-dropped-{steps}.db");
        let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
        let db = open_vacuum_db_with_io(io.clone(), &path, false);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();

        let other = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let mut pragma = other.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
        for step in 0..steps {
            if step > 0 {
                io.step().unwrap();
            }
            assert!(
                matches!(pragma.step().unwrap(), StepResult::IO | StepResult::Yield),
                "{context}"
            );
        }
        // After the checkpoint, the switch writes page 1.
        if !other.get_pager().is_checkpointing() {
            break;
        }
        drop(pragma);
        dropped += 1;

        let mode = assert_later_commits_survive(io, &path, false, db, conn, other, &context);
        assert_eq!(mode, "wal", "{context}");
    }
    assert!(dropped > 1, "dropped: {dropped}");
}

/// An open read makes the WAL checkpoint of the switch return Busy. The pager must then leave the
/// checkpoint. Before, the next checkpoint of the connection continued the failed one.
#[test]
fn journal_mode_mvcc_with_busy_checkpoint_can_be_repeated() {
    for same_connection in [false, true] {
        let path = format!("journal-mode-mvcc-busy-{same_connection}.db");
        let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
        let db = open_vacuum_db_with_io(io.clone(), &path, false);
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let other = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        let reader = if same_connection { &conn } else { &other };
        let mut select = reader.prepare("SELECT x FROM t").unwrap();
        while !matches!(select.step().unwrap(), StepResult::Row) {
            io.step().unwrap();
        }

        let result = conn.execute("PRAGMA journal_mode = 'mvcc'");
        if same_connection {
            assert!(
                matches!(result, Err(LimboError::StatementsInProgress(_))),
                "{result:?}"
            );
        } else {
            assert!(matches!(result, Err(LimboError::Busy)), "{result:?}");
        }
        assert!(!conn.get_pager().is_checkpointing());
        drop(select);

        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        let mode = assert_later_commits_survive(io, &path, false, db, conn, other, &path);
        assert_eq!(mode, "mvcc");
    }
}

/// Commits on the two connections after a `PRAGMA journal_mode` ended early.
/// Checks that table `t`, which has the row 1, has every row after a reopen. Returns the journal
/// mode after the reopen.
fn assert_later_commits_survive(
    io: Arc<dyn IO>,
    path: &str,
    passive: bool,
    db: Arc<Database>,
    conn: Arc<Connection>,
    other: Arc<Connection>,
    context: &str,
) -> String {
    conn.execute("INSERT INTO t VALUES (2)").expect(context);
    other.execute("INSERT INTO t VALUES (3)").expect(context);
    // This changes page 1.
    conn.execute("CREATE TABLE u(x)").expect(context);
    other.execute("INSERT INTO u VALUES (4)").expect(context);
    drop((conn, other, db));

    let db = open_vacuum_db_with_io(io, path, passive);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT x FROM t UNION ALL SELECT x FROM u"),
        [1, 2, 3, 4].map(|x| vec![Value::from_i64(x)]),
        "{context}"
    );
    assert_integrity_ok(&conn);
    get_rows(&conn, "PRAGMA journal_mode")[0][0].to_string()
}

/// Opens the database at `path` as `open_vacuum_db` does. On the first open, creates tables in which VACUUM moves `__turso_internal_mvcc_meta` from root page 4 to
/// root page 3 and gives root page 4 to the empty table `e`, and checkpoints them.
fn open_db_with_meta_table_after_user_tables(path: &str, passive: bool) -> Arc<Database> {
    let db = open_vacuum_db(path, passive);
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    if get_rows(&conn, "SELECT name FROM sqlite_schema WHERE name = 'b'").is_empty() {
        // Tables from before the switch to MVCC put the meta table after them.
        conn.execute("CREATE TABLE a(x)").unwrap();
        conn.execute("CREATE TABLE b(x)").unwrap();
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.execute("CREATE TABLE e(k TEXT, v INTEGER)").unwrap();
        conn.execute("DROP TABLE a").unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
    db
}

/// Opens the database at `path` with VACUUM on, and with the passive checkpoint if `passive`.
fn open_vacuum_db(path: &str, passive: bool) -> Arc<Database> {
    open_vacuum_db_with_io(Arc::new(PlatformIO::new().unwrap()), path, passive)
}

/// Opens the database as `open_vacuum_db` does, with `io`.
fn open_vacuum_db_with_io(io: Arc<dyn IO>, path: &str, passive: bool) -> Arc<Database> {
    Database::open_file_with_flags(
        io,
        path,
        OpenFlags::default(),
        DatabaseOpts::new()
            .with_experimental_mvcc_passive_checkpoint(passive)
            .with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap()
}

/// Starts `PRAGMA journal_mode = 'wal'`, which runs a checkpoint, on a new connection and
/// stops it at `point`. Returns the connection, the statement and the I/O to finish it with.
fn pause_journal_mode_wal(
    db: &Arc<Database>,
    point: YieldPoint,
) -> (Arc<Connection>, turso_core::Statement, Arc<dyn IO>) {
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let injector = FixedYieldInjector::new([point]);
    conn.set_yield_injector(Some(injector.clone()));
    let mut pragma = conn.prepare("PRAGMA journal_mode = 'wal'").unwrap();
    let io = conn.get_pager().io.clone();
    while !injector.is_empty() {
        match pragma.step().unwrap() {
            StepResult::IO => io.step().unwrap(),
            StepResult::Yield => {}
            r => panic!("PRAGMA did not stop at {point:?}: {r:?}"),
        }
    }
    conn.set_yield_injector(None);
    (conn, pragma, io)
}
