use super::checkpoint::{get_rows, FixedYieldInjector};
use super::database::MvccTestDb;
use crate::mvcc::test_db::MvccTestDbNoConn;
use std::sync::Arc;
use turso_core::mvcc::clock::MvccClock;
use turso_core::mvcc::database::*;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::types::IOResult;
use turso_core::types::ImmutableRecord;
use turso_core::Connection;
use turso_core::Result;
use turso_core::{ConnectOpts, LimboError};

pub(super) fn generate_simple_string_row(table_id: MVTableId, id: i64, data: &str) -> Row {
    let record =
        ImmutableRecord::from_values(&[Value::Text(Text::new(data.to_string()))], 1).unwrap();
    Row::new_table_row(RowID::new(table_id, RowKey::Int(id)), record.as_blob()).unwrap()
}

/// What this test checks: Startup recovery reconciles WAL/log artifacts into one consistent MVCC state and replay boundary.
/// Why this matters: This path runs automatically after crashes; errors here can duplicate effects or drop durable data.
#[test]
fn test_recovery_clock_monotonicity() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let max_commit_ts = {
        let conn = db.connect();
        conn.execute("CREATE TABLE test(id INTEGER PRIMARY KEY, data TEXT)")
            .unwrap();
        conn.execute("INSERT INTO test(id, data) VALUES (1, 'foo')")
            .unwrap();
        let mvcc_store = db.get_mvcc_store();
        mvcc_store.watermarks().last_committed_tx_ts
    };

    db.restart();
    let conn = db.connect();
    let pager = conn.get_pager();
    let mvcc_store = db.get_mvcc_store();
    let tx_id = mvcc_store.begin_tx(pager).unwrap();
    let tx = mvcc_store
        .tx_snapshot(tx_id)
        .expect("transaction should exist");
    assert!(
        tx.begin_ts > max_commit_ts,
        "expected begin_ts {} to be > max_commit_ts {}",
        tx.begin_ts,
        max_commit_ts
    );
}

/// What this test checks: Recovery after checkpoint (empty log) seeds new tx timestamps above durable metadata boundary.
/// Why this matters: Timestamp rewind below checkpointed boundary would break MVCC ordering.
#[test]
fn test_empty_log_recovery_loads_checkpoint_watermark() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    let persistent_tx_ts_max = {
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        conn.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
        let mvcc_store = db.get_mvcc_store();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        assert_eq!(
            mvcc_store.get_logical_log_file().size().unwrap(),
            0,
            "logical log should be truncated to 0 after checkpoint"
        );
        let meta = get_rows(
            &conn,
            "SELECT v FROM __turso_internal_mvcc_meta WHERE k = 'persistent_tx_ts_max'",
        );
        assert_eq!(meta.len(), 1);
        meta[0][0].as_int().unwrap() as u64
    };

    db.restart();
    let conn = db.connect();
    let pager = conn.get_pager();
    let mvcc_store = db.get_mvcc_store();
    let tx_id = mvcc_store.begin_tx(pager).unwrap();
    let tx = mvcc_store
        .tx_snapshot(tx_id)
        .expect("transaction should exist");
    assert!(
        tx.begin_ts > persistent_tx_ts_max,
        "expected begin_ts {} > persistent_tx_ts_max {}",
        tx.begin_ts,
        persistent_tx_ts_max
    );
}

/// What this test checks: Core MVCC read/write semantics hold for this operation sequence.
/// Why this matters: These are foundational invariants; regressions here invalidate higher-level SQL behavior.
#[test]
fn test_insert_read() {
    let db = MvccTestDb::new();

    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    let tx2 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
}

/// What this test checks: Core MVCC read/write semantics hold for this operation sequence.
/// Why this matters: These are foundational invariants; regressions here invalidate higher-level SQL behavior.
#[test]
fn test_read_nonexistent() {
    let db = MvccTestDb::new();
    let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row = db.mvcc_store.read(
        tx,
        &RowID {
            table_id: (-2).into(),
            row_id: RowKey::Int(1),
        },
    );
    assert!(row.unwrap().is_none());
}

/// What this test checks: Core MVCC read/write semantics hold for this operation sequence.
/// Why this matters: These are foundational invariants; regressions here invalidate higher-level SQL behavior.
#[test]
fn test_delete() {
    let db = MvccTestDb::new();

    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
    db.mvcc_store
        .delete(
            tx1,
            RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap();
    assert!(row.is_none());
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    let tx2 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap();
    assert!(row.is_none());
}

/// What this test checks: Core MVCC read/write semantics hold for this operation sequence.
/// Why this matters: These are foundational invariants; regressions here invalidate higher-level SQL behavior.
#[test]
fn test_delete_nonexistent() {
    let db = MvccTestDb::new();
    let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    assert!(!db
        .mvcc_store
        .delete(
            tx,
            RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1)
            },
        )
        .unwrap());
}

/// What this test checks: Core MVCC read/write semantics hold for this operation sequence.
/// Why this matters: These are foundational invariants; regressions here invalidate higher-level SQL behavior.
#[test]
fn test_commit() {
    let db = MvccTestDb::new();
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
    let tx1_updated_row = generate_simple_string_row((-2).into(), 1, "World");
    db.mvcc_store.update(tx1, tx1_updated_row.clone()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_updated_row, row);
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    let tx2 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx2).unwrap();
    assert_eq!(tx1_updated_row, row);
    db.mvcc_store.drop_unused_row_versions();
}

/// What this test checks: Rollback/savepoint behavior restores exactly the intended state when statements or transactions fail.
/// Why this matters: Partial rollback mistakes leave data in impossible intermediate states.
#[test]
fn test_rollback() {
    let db = MvccTestDb::new();
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row1 = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, row1.clone()).unwrap();
    let row2 = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(row1, row2);
    let row3 = generate_simple_string_row((-2).into(), 1, "World");
    db.mvcc_store.update(tx1, row3.clone()).unwrap();
    let row4 = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(row3, row4);
    db.mvcc_store
        .rollback_tx(tx1, db.conn.get_pager(), &db.conn, turso_core::MAIN_DB_ID);
    let tx2 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row5 = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap();
    assert_eq!(row5, None);
}

/// What this test checks: MVCC transaction visibility and conflict handling follow the intended isolation behavior.
/// Why this matters: Concurrency bugs are correctness bugs: they create anomalies users can observe as wrong query results.
#[test]
fn test_dirty_write() {
    let db = MvccTestDb::new();

    // T1 inserts a row with ID 1, but does not commit.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);

    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // T2 attempts to delete row with ID 1, but fails because T1 has not committed.
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    let tx2_row = generate_simple_string_row((-2).into(), 1, "World");
    assert!(!db.mvcc_store.update(tx2, tx2_row).unwrap());

    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
}

/// What this test checks: MVCC transaction visibility and conflict handling follow the intended isolation behavior.
/// Why this matters: Concurrency bugs are correctness bugs: they create anomalies users can observe as wrong query results.
#[test]
fn test_dirty_read() {
    let db = MvccTestDb::new();

    // T1 inserts a row with ID 1, but does not commit.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row1 = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, row1).unwrap();

    // T2 attempts to read row with ID 1, but doesn't see one because T1 has not committed.
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    let row2 = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap();
    assert_eq!(row2, None);
}

/// What this test checks: MVCC transaction visibility and conflict handling follow the intended isolation behavior.
/// Why this matters: Concurrency bugs are correctness bugs: they create anomalies users can observe as wrong query results.
#[test]
fn test_dirty_read_deleted() {
    let db = MvccTestDb::new();

    // T1 inserts a row with ID 1 and commits.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2 deletes row with ID 1, but does not commit.
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    assert!(db
        .mvcc_store
        .delete(
            tx2,
            RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1)
            },
        )
        .unwrap());

    // T3 reads row with ID 1, but doesn't see the delete because T2 hasn't committed.
    let conn3 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx3 = db.mvcc_store.begin_tx(conn3.get_pager()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx3,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
}

/// What this test checks: Core MVCC read/write semantics hold for this operation sequence.
/// Why this matters: These are foundational invariants; regressions here invalidate higher-level SQL behavior.
#[test]
fn test_fuzzy_read() {
    let db = MvccTestDb::new();

    // T1 inserts a row with ID 1 and commits.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "First");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2 reads the row with ID 1 within an active transaction.
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);

    // T3 updates the row and commits.
    let conn3 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx3 = db.mvcc_store.begin_tx(conn3.get_pager()).unwrap();
    let tx3_row = generate_simple_string_row((-2).into(), 1, "Second");
    db.mvcc_store.update(tx3, tx3_row).unwrap();
    commit_tx(db.mvcc_store.clone(), &conn3, tx3).unwrap();

    // T2 still reads the same version of the row as before.
    let row = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);

    // T2 tries to update the row, but fails because T3 has already committed an update to the row,
    // so T2 trying to write would violate snapshot isolation if it succeeded.
    let tx2_newrow = generate_simple_string_row((-2).into(), 1, "Third");
    let update_result = db.mvcc_store.update(tx2, tx2_newrow);
    assert!(matches!(update_result, Err(LimboError::WriteWriteConflict)));
}

/// What this test checks: MVCC transaction visibility and conflict handling follow the intended isolation behavior.
/// Why this matters: Concurrency bugs are correctness bugs: they create anomalies users can observe as wrong query results.
#[test]
fn test_lost_update() {
    let db = MvccTestDb::new();

    // T1 inserts a row with ID 1 and commits.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2 attempts to update row ID 1 within an active transaction.
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    let tx2_row = generate_simple_string_row((-2).into(), 1, "World");
    assert!(db.mvcc_store.update(tx2, tx2_row.clone()).unwrap());

    // T3 also attempts to update row ID 1 within an active transaction.
    let conn3 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx3 = db.mvcc_store.begin_tx(conn3.get_pager()).unwrap();
    let tx3_row = generate_simple_string_row((-2).into(), 1, "Hello, world!");
    assert!(matches!(
        db.mvcc_store.update(tx3, tx3_row),
        Err(LimboError::WriteWriteConflict)
    ));
    // hack: in the actual tursodb database we rollback the mvcc tx ourselves, so manually roll it back here
    db.mvcc_store
        .rollback_tx(tx3, conn3.get_pager(), &conn3, turso_core::MAIN_DB_ID);

    commit_tx(db.mvcc_store.clone(), &conn2, tx2).unwrap();
    assert!(matches!(
        commit_tx(db.mvcc_store.clone(), &conn3, tx3),
        Err(LimboError::TxTerminated)
    ));

    let conn4 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx4 = db.mvcc_store.begin_tx(conn4.get_pager()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx4,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx2_row, row);
}

// Test for the visibility to check if a new transaction can see old committed values.
// This test checks for the typo present in the paper, explained in https://github.com/penberg/mvcc-rs/issues/15
#[test]
fn test_committed_visibility() {
    let db = MvccTestDb::new();

    // let's add $10 to my account since I like money
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx1_row = generate_simple_string_row((-2).into(), 1, "10");
    db.mvcc_store.insert(tx1, tx1_row.clone()).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // but I like more money, so let me try adding $10 more
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    let tx2_row = generate_simple_string_row((-2).into(), 1, "20");
    assert!(db.mvcc_store.update(tx2, tx2_row.clone()).unwrap());
    let row = db
        .mvcc_store
        .read(
            tx2,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(row, tx2_row);

    // can I check how much money I have?
    let conn3 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx3 = db.mvcc_store.begin_tx(conn3.get_pager()).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx3,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(tx1_row, row);
}

// Test to check if a older transaction can see (un)committed future rows
#[test]
fn test_future_row() {
    let db = MvccTestDb::new();

    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();

    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    let tx2_row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx2, tx2_row).unwrap();

    // transaction in progress, so tx1 shouldn't be able to see the value
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap();
    assert_eq!(row, None);

    // lets commit the transaction and check if tx1 can see it
    commit_tx(db.mvcc_store.clone(), &conn2, tx2).unwrap();
    let row = db
        .mvcc_store
        .read(
            tx1,
            &RowID {
                table_id: (-2).into(),
                row_id: RowKey::Int(1),
            },
        )
        .unwrap();
    assert_eq!(row, None);
}

use turso_core::mvcc::database::{MvStore, Row, RowID};

use turso_core::security::roles::SessionRole;

use turso_core::types::Text;

use turso_core::Value;

use turso_core::ValueRef;

pub(super) fn commit_tx(
    mv_store: Arc<
        turso_core::mvcc::MvStore<turso_core::mvcc::MvccClock, turso_core::alloc::DynAllocator>,
    >,
    conn: &Arc<Connection>,
    tx_id: u64,
) -> Result<()> {
    let mut sm = mv_store
        .commit_tx(tx_id, conn, turso_core::MAIN_DB_ID)
        .unwrap();
    // TODO: sync IO hack
    loop {
        let res = sm.step(&mv_store)?;
        match res {
            IOResult::IO(io) => {
                io.wait(conn.db.io.as_ref())?;
            }
            IOResult::Done(_) => break,
        }
    }
    assert!(sm.is_finalized());
    Ok(())
}

#[test]
fn test_sequence_watermark_tracks_lowest_active_allocation() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    let mv_store = db.get_mvcc_store();
    let pager = conn.get_pager();

    mv_store.set_sequence_watermark(
        turso_core::schema::ident::SqliteIdentRules::get(),
        "turso_cdc_pk_autoincrement",
        13,
    );
    let tx1 = mv_store.begin_tx(pager.clone()).unwrap();
    let tx2 = mv_store.begin_tx(pager.clone()).unwrap();
    mv_store
        .register_sequence_allocation(
            turso_core::schema::ident::SqliteIdentRules::get(),
            tx1,
            "turso_cdc_pk_autoincrement",
            10,
        )
        .unwrap();
    mv_store
        .register_sequence_allocation(
            turso_core::schema::ident::SqliteIdentRules::get(),
            tx2,
            "turso_cdc_pk_autoincrement",
            12,
        )
        .unwrap();
    mv_store
        .register_sequence_allocation(
            turso_core::schema::ident::SqliteIdentRules::get(),
            tx1,
            "turso_cdc_pk_autoincrement",
            11,
        )
        .unwrap();

    assert_eq!(
        mv_store.sequence_watermark(
            turso_core::schema::ident::SqliteIdentRules::get(),
            "turso_cdc_pk_autoincrement"
        ),
        Some(10)
    );

    commit_tx(mv_store.clone(), &conn, tx1).unwrap();
    assert_eq!(
        mv_store.sequence_watermark(
            turso_core::schema::ident::SqliteIdentRules::get(),
            "turso_cdc_pk_autoincrement"
        ),
        Some(12)
    );

    mv_store.rollback_tx(tx2, pager, conn.as_ref(), turso_core::MAIN_DB_ID);
    assert_eq!(
        mv_store.sequence_watermark(
            turso_core::schema::ident::SqliteIdentRules::get(),
            "turso_cdc_pk_autoincrement"
        ),
        Some(13)
    );
}

#[test]
fn test_sequence_watermark_function_returns_current_watermark_without_active_allocations() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    let mv_store = db.get_mvcc_store();
    let pager = conn.get_pager();

    conn.execute("CREATE SEQUENCE s").unwrap();
    mv_store.set_sequence_watermark(turso_core::schema::ident::SqliteIdentRules::get(), "s", 42);
    let rows = get_rows(&conn, "SELECT sequence_watermark_experimental('s')");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 42);

    let tx_id = mv_store.begin_tx(pager.clone()).unwrap();
    mv_store
        .register_sequence_allocation(
            turso_core::schema::ident::SqliteIdentRules::get(),
            tx_id,
            "s",
            10,
        )
        .unwrap();
    let rows = get_rows(&conn, "SELECT sequence_watermark_experimental('s')");

    assert_eq!(rows[0][0].as_int().unwrap(), 10);

    mv_store.rollback_tx(tx_id, pager, conn.as_ref(), turso_core::MAIN_DB_ID);
    let rows = get_rows(&conn, "SELECT sequence_watermark_experimental('s')");

    assert_eq!(rows[0][0].as_int().unwrap(), 42);
}

/// Insert a synthetic table and a single row via the MVCC store, then commit.
/// Used by restart / recovery tests to seed durable state before a restart cycle.
pub(super) fn write_synthetic_row(db: &MvccTestDbNoConn, value: &str) {
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();
    let max_root_page = get_rows(
        &conn,
        "SELECT COALESCE(MAX(rootpage), 0) FROM sqlite_schema WHERE rootpage > 0",
    )[0][0]
        .as_int()
        .unwrap();
    let next_schema_rowid = get_rows(
        &conn,
        "SELECT COALESCE(MAX(rowid), 0) + 1 FROM sqlite_schema",
    )[0][0]
        .as_int()
        .unwrap();
    let synthetic_root = -(max_root_page + 100);
    let synthetic_table_id = MVTableId::new(synthetic_root);
    let tx_id = mvcc_store.begin_tx(conn.get_pager()).unwrap();
    let data = ImmutableRecord::from_values(
        &[
            Value::Text(Text::new("table")),
            Value::Text(Text::new("test")),
            Value::Text(Text::new("test")),
            Value::from_i64(synthetic_root),
            Value::Text(Text::new(
                "CREATE TABLE test(id INTEGER PRIMARY KEY, data TEXT)",
            )),
        ],
        5,
    )
    .unwrap();
    mvcc_store
        .insert(
            tx_id,
            Row::new_table_row(
                RowID::new((-1).into(), RowKey::Int(next_schema_rowid)),
                data.as_blob(),
            )
            .unwrap(),
        )
        .unwrap();
    let row = generate_simple_string_row(synthetic_table_id, 1, value);
    mvcc_store.insert(tx_id, row).unwrap();
    commit_tx(mvcc_store, &conn, tx_id).unwrap();
    conn.close().unwrap();
}

/// What this test checks: Startup recovery reconciles WAL/log artifacts into one consistent MVCC state and replay boundary.
/// Why this matters: This path runs automatically after crashes; errors here can duplicate effects or drop durable data.
#[test]
fn test_restart() {
    let mut db = MvccTestDbNoConn::new_with_random_db();
    write_synthetic_row(&db, "foo");
    db.restart();

    {
        let conn = db.connect();
        let mvcc_store = db.get_mvcc_store();
        let max_root_page = get_rows(
            &conn,
            "SELECT COALESCE(MAX(rootpage), 0) FROM sqlite_schema WHERE rootpage > 0",
        )[0][0]
            .as_int()
            .unwrap();
        let synthetic_table_id = MVTableId::new(-(max_root_page + 100));
        let tx_id = mvcc_store.begin_tx(conn.get_pager()).unwrap();
        let row = generate_simple_string_row(synthetic_table_id, 2, "bar");

        mvcc_store.insert(tx_id, row).unwrap();
        commit_tx(mvcc_store.clone(), &conn, tx_id).unwrap();

        let tx_id = mvcc_store.begin_tx(conn.get_pager()).unwrap();
        let row = mvcc_store
            .read(tx_id, &RowID::new(synthetic_table_id, RowKey::Int(2)))
            .unwrap()
            .unwrap();
        let record = get_record_value(&row);
        match record.get_value(0).unwrap() {
            ValueRef::Text(text) => {
                assert_eq!(text.as_str(), "bar");
            }
            _ => panic!("Expected Text value"),
        }
        conn.close().unwrap();
    }
}

pub(super) fn get_record_value(row: &Row) -> ImmutableRecord {
    let mut record = ImmutableRecord::new(1024).unwrap();
    record.start_serialization(row.payload()).unwrap();
    record
}

/// What this test checks: Checkpoint transitions preserve DB/WAL/log ordering and watermark updates for the tested edge case.
/// Why this matters: Incorrect ordering breaks crash safety, replay boundaries, or durability guarantees.
#[test]
fn test_auto_checkpoint_busy_is_ignored() {
    let db = MvccTestDb::new();
    db.mvcc_store.set_checkpoint_threshold(0);

    // Keep a second transaction open to hold the checkpoint read lock.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let tx2 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();

    let row = generate_simple_string_row((-2).into(), 1, "Hello");
    db.mvcc_store.insert(tx1, row).unwrap();

    // Regression: auto-checkpoint returning Busy used to bubble up and cause
    // statement abort/rollback after the tx was removed.
    // Commit should succeed even if the auto-checkpoint is busy.
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // Cleanup: release the read lock held by tx2.
    db.mvcc_store
        .rollback_tx(tx2, db.conn.get_pager(), &db.conn, turso_core::MAIN_DB_ID);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// End-to-end at the MvStore level: insert a row, commit, and run GC. Without a
/// checkpoint the version is not yet in the B-tree, so Rule 3 doesn't fire and
/// the version survives. Verifies the full insert→commit→GC pipeline.
fn test_gc_integration_insert_commit_gc() {
    let db = MvccTestDb::new();

    // Insert and commit a row.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row = generate_simple_string_row((-2).into(), 1, "gc_test");
    db.mvcc_store.insert(tx1, row).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // Row should be in the MvStore.
    assert!(!db.mvcc_store.rows.is_empty());

    // No active transactions → LWM = u64::MAX.
    // ckpt_max = 0 (no checkpoint yet), so rule 3 won't fire (b > ckpt_max).
    let dropped = db.mvcc_store.drop_unused_row_versions();
    assert_eq!(dropped, 0);
    assert!(!db.mvcc_store.rows.is_empty());
}

#[test]
fn transaction_rollback_removes_created_versions_immediately() {
    let db = MvccTestDb::new();
    let row_id = RowID::new((-2).into(), RowKey::Int(1));

    for _ in 0..100 {
        let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
        let row = generate_simple_string_row((-2).into(), 1, "will_rollback");
        db.mvcc_store.insert(tx, row).unwrap();
        db.mvcc_store
            .rollback_tx(tx, db.conn.get_pager(), &db.conn, turso_core::MAIN_DB_ID);
    }

    let entry = db.mvcc_store.rows.get(&row_id);
    assert!(entry.is_some());
    assert!(entry.unwrap().value().read().is_empty());
    assert_eq!(db.mvcc_store.live_version_count_approx(), 0);
    let dropped = db.mvcc_store.drop_unused_row_versions();
    assert_eq!(dropped, 0);
}

/// Most chains hold one or two versions, so a short chain must not keep the
/// four-slot minimum capacity of amortized `Vec` growth.
#[test]
fn test_short_version_chain_has_no_unused_capacity() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();
    let row_id = RowID::new(table_id, RowKey::Int(1));
    let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    db.mvcc_store
        .insert(tx, generate_simple_string_row(table_id, 1, "version_0"))
        .unwrap();
    let chain_len_and_capacity = || {
        let entry = db.mvcc_store.rows.get(&row_id).unwrap();
        let versions = entry.value().read();
        (versions.len(), versions.capacity())
    };
    assert_eq!(chain_len_and_capacity(), (1, 1));

    for version in 1..4 {
        let row = generate_simple_string_row(table_id, 1, &format!("version_{version}"));
        assert!(db.mvcc_store.update(tx, row).unwrap());
        assert_eq!(chain_len_and_capacity(), (version + 1, version + 1));
    }
}

/// `drop_unused_row_versions_unlink_empty_at` removes emptied SkipMap entries.
#[test]
fn test_gc_with_slot_removal_drops_empty_skipmap_entries() {
    let db = MvccTestDb::new();

    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row = generate_simple_string_row((-2).into(), 1, "will_rollback");
    db.mvcc_store.insert(tx1, row).unwrap();
    db.mvcc_store
        .rollback_tx(tx1, db.conn.get_pager(), &db.conn, turso_core::MAIN_DB_ID);

    let row_id = RowID::new((-2).into(), RowKey::Int(1));
    let entry = db.mvcc_store.rows.get(&row_id).unwrap();
    db.mvcc_store
        .insert_version_raw(&mut entry.value().write(), make_rv(None, None))
        .unwrap();

    // The slot-removing GC variant collects the garbage AND drops the slot.
    // No concurrent writers exist in this test, satisfying the caller contract.
    let dropped = db
        .mvcc_store
        .drop_unused_row_versions_unlink_empty_at(WalPos::STAGED);
    assert_eq!(dropped, 1);
    assert!(
        db.mvcc_store.rows.get(&row_id).is_none(),
        "empty chain slot should be removed from the SkipMap"
    );
}

/// The low-water mark (LWM) is the minimum begin_ts of all active readers. GC
/// must not remove any version that an active reader might still need. This test
/// opens a reader, writes a new version that supersedes the reader's snapshot,
/// and runs GC — the old version must survive. After the reader closes, GC runs
/// again and reclaims it. This is the core safety property of LWM-based GC.
#[test]
fn test_gc_active_reader_pins_lwm() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    // T1 inserts a row and commits.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row_v1 = generate_simple_string_row(table_id, 1, "version_1");
    db.mvcc_store.insert(tx1, row_v1.clone()).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2 begins a read transaction — pins LWM at T2's begin_ts.
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();
    let tx2_begin_ts = db.mvcc_store.tx_snapshot(tx2).unwrap().begin_ts;

    // T3 updates the row and commits, creating a superseded version.
    let conn3 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx3 = db.mvcc_store.begin_tx(conn3.get_pager()).unwrap();
    let row_v2 = generate_simple_string_row(table_id, 1, "version_2");
    db.mvcc_store.update(tx3, row_v2).unwrap();
    commit_tx(db.mvcc_store.clone(), &conn3, tx3).unwrap();

    // LWM should be T2's begin_ts (the active reader).
    let lwm = db.mvcc_store.compute_lwm();
    assert_eq!(
        lwm, tx2_begin_ts,
        "LWM should equal the active reader's begin_ts"
    );

    // GC should NOT remove the superseded version (its end_ts > lwm).
    let row_id = RowID::new(table_id, RowKey::Int(1));
    let dropped = db.mvcc_store.drop_unused_row_versions();
    assert_eq!(
        dropped, 0,
        "GC should not remove versions visible to active reader"
    );
    {
        let entry = db.mvcc_store.rows.get(&row_id).unwrap();
        let versions = entry.value().read();
        assert_eq!(versions.len(), 2, "both versions should be retained");
    }

    // T2 still sees the old version.
    let read_row = db.mvcc_store.read(tx2, &row_id).unwrap().unwrap();
    assert_eq!(
        read_row, row_v1,
        "active reader should still see the old version"
    );

    // Close the reader transaction.
    db.mvcc_store.remove_tx(tx2);

    // LWM should now be u64::MAX.
    assert_eq!(db.mvcc_store.compute_lwm(), u64::MAX);

    // GC should now remove the superseded version.
    let dropped = db.mvcc_store.drop_unused_row_versions();
    assert_eq!(
        dropped, 1,
        "superseded version should be reclaimed after reader closes"
    );
    {
        let entry = db.mvcc_store.rows.get(&row_id).unwrap();
        let versions = entry.value().read();
        assert_eq!(versions.len(), 1, "only current version should remain");
    }
}

/// The live-version counter is the heuristic that gates inline GC. It must
/// increment on every committed insert/update and decrement when GC reclaims a
/// version. Exactness here is convenient for the test but only approximate
/// accuracy is required by the engine.
#[test]
fn test_live_version_count_approx_tracks_inserts_and_gc() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();
    let start = db.mvcc_store.live_version_count_approx();

    // Insert a row + commit -> one live version.
    let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    db.mvcc_store
        .insert(tx, generate_simple_string_row(table_id, 1, "v1"))
        .unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();
    assert_eq!(db.mvcc_store.live_version_count_approx(), start + 1);

    // Update the row + commit -> a second version (old one superseded, not
    // removed, so the count grows to two).
    let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    db.mvcc_store
        .update(tx, generate_simple_string_row(table_id, 1, "v2"))
        .unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();
    assert_eq!(db.mvcc_store.live_version_count_approx(), start + 2);

    // No active readers -> the superseded version is reclaimable. GC drops it
    // and the counter follows.
    let dropped = db.mvcc_store.drop_unused_row_versions();
    assert_eq!(dropped, 1);
    assert_eq!(db.mvcc_store.live_version_count_approx(), start + 1);
}

/// `should_gc` fires once live-version growth since the last pass crosses the
/// threshold; a pass resets the baseline; -1 disables it entirely.
#[test]
fn test_should_gc_threshold_and_reset() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    db.mvcc_store.set_gc_threshold(5);
    assert_eq!(db.mvcc_store.gc_threshold(), 5);
    assert!(!db.mvcc_store.should_gc());

    // Insert 5 versions in a single open (uncommitted) transaction so we drive
    // the counter directly without going through the commit path's own inline
    // GC trigger.
    let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    for i in 1..=5 {
        db.mvcc_store
            .insert(tx, generate_simple_string_row(table_id, i, "x"))
            .unwrap();
    }
    assert!(
        db.mvcc_store.should_gc(),
        "growth of 5 versions should reach the threshold"
    );

    // A pass resets the baseline (regardless of how much it reclaimed — the
    // open txn pins the LWM, so nothing is reclaimable here).
    db.mvcc_store
        .gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC);
    assert!(
        !db.mvcc_store.should_gc(),
        "baseline should reset after a GC pass"
    );

    // A negative threshold disables inline GC even past the old threshold.
    db.mvcc_store.set_gc_threshold(-1);
    for i in 6..=20 {
        db.mvcc_store
            .insert(tx, generate_simple_string_row(table_id, i, "x"))
            .unwrap();
    }
    assert!(
        !db.mvcc_store.should_gc(),
        "negative threshold disables inline GC"
    );
}

/// A `SELECT` continues to read after the `COMMIT` or `ROLLBACK` of its own connection, so
/// GC keeps the versions that it sees.
#[test]
fn test_gc_keeps_rows_of_select_open_across_end_of_transaction() {
    for end in ["COMMIT", "ROLLBACK"] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let writer = db.connect();
        writer.execute("PRAGMA mvcc_gc_threshold = 1").unwrap();
        writer
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
            .unwrap();
        writer
            .execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")
            .unwrap();

        let reader = db.connect();
        reader.execute("BEGIN CONCURRENT").unwrap();
        let mut select = reader.prepare("SELECT id, v FROM t").unwrap();
        let mut rows = Vec::new();
        select
            .run_with_row_callback(|row| {
                rows.push((row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()));
                if rows.len() == 1 {
                    reader.execute(end).unwrap();
                    writer.execute("UPDATE t SET v = 1 WHERE id = 2").unwrap();
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, [(1, 0), (2, 0), (3, 0)], "{end}");
        assert_eq!(db.get_mvcc_store().compute_lwm(), u64::MAX, "{end}");
    }
}

/// A `SELECT` that reads after the `COMMIT` or `ROLLBACK` of its own connection checks a
/// checkpointed table row or index key against the versions that GC keeps for it, without
/// its transaction. The checkpoint of the other connection waits for the `SELECT`.
#[test]
fn test_select_open_across_end_of_transaction_reads_rows_that_a_checkpoint_wrote() {
    let table_scan = "SELECT id, v FROM t";
    let index_scan = "SELECT id, v FROM t WHERE v >= 0 ORDER BY v, id";
    for (select, end) in [
        (table_scan, "COMMIT"),
        (table_scan, "ROLLBACK"),
        (index_scan, "COMMIT"),
        (index_scan, "ROLLBACK"),
    ] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let writer = db.connect();
        writer
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
            .unwrap();
        writer.execute("CREATE INDEX tv ON t(v)").unwrap();
        writer
            .execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")
            .unwrap();
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        let reader = db.connect();
        reader.execute("BEGIN CONCURRENT").unwrap();
        let mut statement = reader.prepare(select).unwrap();
        let mut rows = Vec::new();
        statement
            .run_with_row_callback(|row| {
                rows.push((row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()));
                if rows.len() == 1 {
                    reader.execute(end).unwrap();
                    writer.execute("UPDATE t SET v = 1 WHERE id = 2").unwrap();
                    assert!(matches!(
                        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
                        Err(LimboError::Busy)
                    ));
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, [(1, 0), (2, 0), (3, 0)], "{select} {end}");
    }
}

/// VACUUM removes every version, so it waits for a `SELECT` that reads after its
/// transaction ended.
#[test]
fn test_vacuum_is_busy_while_select_reads_after_end_of_transaction() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(
        turso_core::DatabaseOpts::new().with_vacuum(true),
    );
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 0), (2, 0)").unwrap();
    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT v FROM t").unwrap();
    loop {
        match select.step().unwrap() {
            turso_core::StepResult::Row => break,
            turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
            result => panic!("{result:?}"),
        }
    }
    reader.execute("ROLLBACK").unwrap();

    assert!(matches!(conn.execute("VACUUM"), Err(LimboError::Busy)));
    drop(select);
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("VACUUM").unwrap();
    assert_eq!(
        get_rows(&conn, "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(2)]]
    );
}

/// An interrupted `SELECT` continues its scan when it is stepped again, also after the
/// `COMMIT` of its own connection, so GC keeps the versions that it sees.
#[test]
fn test_gc_keeps_rows_of_interrupted_select_stepped_again_after_commit() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")
        .unwrap();
    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id, v FROM t").unwrap();
    let mut rows = Vec::new();
    let mut interrupted = false;
    loop {
        match select.step().unwrap() {
            turso_core::StepResult::Row => {
                let row = select.row().unwrap();
                rows.push((row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()));
                if !interrupted {
                    select.interrupt();
                }
            }
            turso_core::StepResult::Interrupt => {
                interrupted = true;
                reader.execute("COMMIT").unwrap();
                for v in 1..=10 {
                    writer
                        .execute(format!("UPDATE t SET v = {v} WHERE id = 2"))
                        .unwrap();
                }
            }
            turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
            turso_core::StepResult::Done => break,
            result => panic!("{result:?}"),
        }
    }
    assert!(interrupted);
    assert_eq!(rows, [(1, 0), (2, 0), (3, 0)]);
}

/// A `SELECT` that fails after the `COMMIT` of its own connection does not continue its
/// scan. Each later step returns the same error until a reset, and a run after the reset
/// reads the new rows.
#[test]
fn test_failed_select_fails_again_until_reset() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    writer.execute("CREATE INDEX tv ON t(v)").unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 0), (2, -9223372036854775808), (3, 0), (5, 0)")
        .unwrap();
    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id, abs(v) FROM t").unwrap();
    let mut rows = Vec::new();
    let step = |select: &mut turso_core::Statement, rows: &mut Vec<(i64, i64)>| loop {
        match select.step()? {
            turso_core::StepResult::Row => {
                let row = select.row().unwrap();
                rows.push((row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()));
                return Ok(false);
            }
            turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
            turso_core::StepResult::Done => return Ok(true),
            result => panic!("{result:?}"),
        }
    };
    assert!(!step(&mut select, &mut rows).unwrap());
    reader.execute("COMMIT").unwrap();

    let error: LimboError = step(&mut select, &mut rows).unwrap_err();
    assert!(error.to_string().contains("integer overflow"), "{error}");
    for id in [3, 2] {
        for v in 2..10 {
            writer
                .execute(format!("UPDATE t SET v = {v} WHERE id = {id}"))
                .unwrap();
        }
    }

    let error = step(&mut select, &mut rows).unwrap_err();
    assert!(error.to_string().contains("integer overflow"), "{error}");
    assert_eq!(rows, [(1, 0)]);
    assert_eq!(db.get_mvcc_store().compute_lwm(), u64::MAX);
    select.reset().unwrap();
    rows.clear();
    while !step(&mut select, &mut rows).unwrap() {}
    assert_eq!(rows, [(1, 0), (2, 9), (3, 9), (5, 0)]);
}

/// A failed statement stops keeping the row versions of its snapshot, as a reset does.
#[test]
fn test_failed_select_releases_versions() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(
        turso_core::DatabaseOpts::new().with_vacuum(true),
    );
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1), (2, -9223372036854775808), (3, 3)")
        .unwrap();
    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id, abs(v) FROM t").unwrap();
    let error = loop {
        match select.step() {
            Ok(turso_core::StepResult::Row) => {}
            Ok(turso_core::StepResult::IO) => db.get_db().io.step().unwrap(),
            Ok(result) => panic!("{result:?}"),
            Err(error) => break error,
        }
    };
    assert!(error.to_string().contains("integer overflow"), "{error}");
    reader.execute("ROLLBACK").unwrap();

    assert_eq!(db.get_mvcc_store().compute_lwm(), u64::MAX);
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute("VACUUM").unwrap();
    drop(select);
}

/// A prepared `INSERT` that an application keeps after a UNIQUE error does not keep row
/// versions from GC, also when the error happens inside an explicit transaction.
#[test]
fn test_kept_failed_insert_does_not_keep_versions() {
    for explicit in [false, true] {
        let db = MvccTestDbNoConn::new_with_random_db_with_opts(
            turso_core::DatabaseOpts::new().with_vacuum(true),
        );
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 0)").unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        let mut insert = conn.prepare("INSERT INTO t VALUES (1, 0)").unwrap();
        let error = loop {
            match insert.step() {
                Ok(turso_core::StepResult::IO) => db.get_db().io.step().unwrap(),
                Ok(result) => panic!("{result:?}"),
                Err(error) => break error,
            }
        };
        assert!(error.to_string().contains("UNIQUE"), "{error}");
        // A later step returns the same error, as in SQLite.
        let again = insert.step().unwrap_err();
        assert_eq!(again.to_string(), error.to_string());
        assert_eq!(again.sqlite_result_code(), 19);
        if explicit {
            conn.execute("COMMIT").unwrap();
        }

        for v in 1..=600 {
            conn.execute(format!("UPDATE t SET v = {v} WHERE id = 1"))
                .unwrap();
        }
        assert_eq!(db.get_mvcc_store().compute_lwm(), u64::MAX, "{explicit}");
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let snapshot = db.get_mvcc_store().debug_gc_snapshot();
        assert_eq!(snapshot.rows_versions, 0, "{explicit}: {snapshot:?}");
        conn.execute("VACUUM").unwrap();
        drop(insert);
    }
}

/// A statement that returns busy keeps its state, so a step after the busy result runs it.
/// A failed statement does not.
#[test]
fn test_statement_runs_again_after_busy_error() {
    let db = MvccTestDbNoConn::new_with_random_db_with_opts(
        turso_core::DatabaseOpts::new().with_vacuum(true),
    );
    let conn = db.connect();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 0), (2, 0)").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id FROM t").unwrap();
    loop {
        match select.step().unwrap() {
            turso_core::StepResult::Row => break,
            turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
            result => panic!("{result:?}"),
        }
    }
    reader.execute("COMMIT").unwrap();

    let mut vacuum = conn.prepare("VACUUM").unwrap();
    let mut step_vacuum = || loop {
        match vacuum.step().unwrap() {
            turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
            result => return result,
        }
    };
    assert!(matches!(step_vacuum(), turso_core::StepResult::Busy));
    drop(select);
    assert!(matches!(step_vacuum(), turso_core::StepResult::Done));
}

/// A `SELECT` that continues after the `COMMIT` of its transaction sees the writes of the
/// transaction, as it did before the `COMMIT`. It does not see a later write of another
/// connection, committed or not. Scans, row id lookups, joins, compound selects and index scans all read so,
/// with rows in the B-tree or only in the MvStore. The cursors of each query open before the
/// `COMMIT`.
#[test]
fn test_select_after_commit_reads_writes_of_its_transaction() {
    for checkpointed in [true, false] {
        for write in [
            "INSERT INTO t VALUES (5, 5, 5)",
            "UPDATE t SET v = v + 100, w = 4 - id",
            "DELETE FROM t WHERE id = 3",
        ] {
            for query in [
                "SELECT id, v FROM t",
                "SELECT id, v FROM t WHERE id IN (1, 2, 3, 5)",
                "SELECT t.id, t.v FROM t JOIN t AS u ON u.id = t.id",
                "SELECT id, v FROM t WHERE id < 0 UNION ALL SELECT id, v FROM t",
                "SELECT id, v FROM t INDEXED BY t_w WHERE w >= 0",
            ] {
                let db = MvccTestDbNoConn::new_with_random_db();
                let conn = db.connect();
                conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v, w)")
                    .unwrap();
                conn.execute("CREATE INDEX t_w ON t(w)").unwrap();
                conn.execute("INSERT INTO t VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 4, 0)")
                    .unwrap();
                if checkpointed {
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
                }

                conn.execute("BEGIN CONCURRENT").unwrap();
                conn.execute(write).unwrap();
                let mut expected = Vec::new();
                let mut select = conn.prepare(query).unwrap();
                while !step_id_v(&db, &mut select, &mut expected) {}
                let mut select = conn.prepare(query).unwrap();
                let mut rows = Vec::new();
                assert!(!step_id_v(&db, &mut select, &mut rows));
                conn.execute("COMMIT").unwrap();
                let other = db.connect();
                other.execute("UPDATE t SET v = -1").unwrap();
                other.execute("INSERT INTO t VALUES (6, 6, 6)").unwrap();
                let pending = db.connect();
                pending.execute("BEGIN CONCURRENT").unwrap();
                pending.execute("UPDATE t SET v = -2 WHERE id = 2").unwrap();
                pending.execute("DELETE FROM t WHERE id = 4").unwrap();
                pending.execute("INSERT INTO t VALUES (7, 7, 7)").unwrap();
                while !step_id_v(&db, &mut select, &mut rows) {}
                assert_eq!(
                    rows, expected,
                    "checkpointed {checkpointed}; {write}; {query}"
                );
            }
        }
    }
}

/// The automatic checkpoint after the `COMMIT` does not run while a `SELECT` of the same
/// connection continues. The `SELECT` then reads the rows that its transaction updated
/// from the MvStore, with their new values.
#[test]
fn test_select_after_commit_with_automatic_checkpoint_reads_writes_of_its_transaction() {
    for threshold in [Some(0), None] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let conn = db.connect();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)")
            .unwrap();
        if let Some(threshold) = threshold {
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            conn.execute(format!("PRAGMA mvcc_checkpoint_threshold = {threshold}"))
                .unwrap();
        }
        conn.execute("BEGIN").unwrap();
        conn.execute("UPDATE t SET v = v + 100").unwrap();
        let mut select = conn.prepare("SELECT id, v FROM t").unwrap();
        let mut rows = Vec::new();
        assert!(!step_id_v(&db, &mut select, &mut rows));
        conn.execute("COMMIT").unwrap();
        while !step_id_v(&db, &mut select, &mut rows) {}
        assert_eq!(rows, [(1, 101), (2, 102), (3, 103)], "{threshold:?}");
    }
}

/// Another connection started its COMMIT before the transaction of a `SELECT` began, and
/// its commit is still in progress at the `COMMIT` of the `SELECT`'s transaction. That
/// commit lands in the snapshot of the `SELECT`, so the `COMMIT` waits for it. Then the
/// `SELECT` continues after the `COMMIT` and reads the row of the other connection.
#[test]
fn test_commit_waits_for_older_commit_that_select_reads_after() {
    for reader_writes in [false, true] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let writer = db.connect();
        writer
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
            .unwrap();
        writer
            .execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")
            .unwrap();
        writer.execute("BEGIN CONCURRENT").unwrap();
        writer.execute("UPDATE t SET v = 5 WHERE id = 2").unwrap();
        writer.set_yield_injector(Some(FixedYieldInjector::new([
            CommitYieldPoint::WaitForDependencies.point(),
        ])));
        let mut writer_commit = writer.prepare("COMMIT").unwrap();
        assert!(matches!(
            writer_commit.step().unwrap(),
            turso_core::StepResult::Yield
        ));

        let reader = db.connect();
        reader.execute("BEGIN CONCURRENT").unwrap();
        if reader_writes {
            reader.execute("UPDATE t SET v = 7 WHERE id = 3").unwrap();
        }
        let mut select = reader.prepare("SELECT id, v FROM t").unwrap();
        let mut rows = Vec::new();
        assert!(!step_id_v(&db, &mut select, &mut rows));
        let mut reader_commit = reader.prepare("COMMIT").unwrap();
        let mut waits = 0;
        loop {
            match reader_commit.step().unwrap() {
                turso_core::StepResult::Done => break,
                turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
                turso_core::StepResult::Yield => {}
                result => panic!("{result:?}"),
            }
            waits += 1;
            if waits == 10 {
                writer.set_yield_injector(None);
                loop {
                    match writer_commit.step().unwrap() {
                        turso_core::StepResult::Done => break,
                        turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
                        turso_core::StepResult::Yield => {}
                        result => panic!("{result:?}"),
                    }
                }
            }
        }
        while !step_id_v(&db, &mut select, &mut rows) {}
        let v3 = if reader_writes { 7 } else { 0 };
        assert_eq!(rows, [(1, 0), (2, 5), (3, v3)], "{reader_writes}");
    }
}

/// Steps `stmt` and adds the `(id, v)` row it returns to `rows`. Returns whether the
/// statement is done.
fn step_id_v(
    db: &MvccTestDbNoConn,
    stmt: &mut turso_core::Statement,
    rows: &mut Vec<(i64, i64)>,
) -> bool {
    loop {
        match stmt.step().unwrap() {
            turso_core::StepResult::Row => {
                let row = stmt.row().unwrap();
                rows.push((row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()));
                return false;
            }
            turso_core::StepResult::IO => db.get_db().io.step().unwrap(),
            turso_core::StepResult::Done => return true,
            result => panic!("{result:?}"),
        }
    }
}

/// A TRUNCATE checkpoint rewrites the B-tree pages that a `SELECT` reads after the `COMMIT`
/// of its connection, so the checkpoint waits until the `SELECT` is done.
#[test]
fn test_checkpoint_is_busy_while_select_reads_after_end_of_transaction() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    let values: Vec<String> = (1..=3000).map(|id| format!("({id}, 0)")).collect();
    writer
        .execute(format!("INSERT INTO t VALUES {}", values.join(",")))
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id, v FROM t").unwrap();
    let mut rows = Vec::new();
    assert!(!step_id_v(&db, &mut select, &mut rows));
    reader.execute("COMMIT").unwrap();

    writer.execute("INSERT INTO t VALUES (0, 0)").unwrap();
    assert!(matches!(
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
        Err(LimboError::Busy)
    ));
    while !step_id_v(&db, &mut select, &mut rows) {}
    assert_eq!(rows, (1..=3000).map(|id| (id, 0)).collect::<Vec<_>>());
    drop(select);
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

/// A `SELECT` from a materialized view that read its last row does not keep row versions
/// after the `COMMIT` of its connection, also before its reset. So it does not block a
/// checkpoint.
#[test]
fn test_done_select_from_materialized_view_does_not_block_checkpoint() {
    // MVCC mode refuses CREATE MATERIALIZED VIEW, so the view comes before the switch.
    let db = crate::common::TempDatabase::builder()
        .with_views(true)
        .build();
    let writer = db.connect_limbo();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    writer
        .execute("CREATE MATERIALIZED VIEW m AS SELECT id, v FROM t")
        .unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 1), (2, 2)")
        .unwrap();
    writer.execute("PRAGMA journal_mode = 'mvcc'").unwrap();

    let reader = db.connect_limbo();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id, v FROM m").unwrap();
    let mut rows = Vec::new();
    loop {
        match select.step().unwrap() {
            turso_core::StepResult::Row => {
                let row = select.row().unwrap();
                rows.push((row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap()));
            }
            turso_core::StepResult::IO => db.io.step().unwrap(),
            turso_core::StepResult::Done => break,
            step => panic!("unexpected step result {step:?}"),
        }
    }
    reader.execute("COMMIT").unwrap();

    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(rows, vec![(1, 1), (2, 2)]);
}

/// A passive checkpoint does not wait for a `SELECT` that reads after the `COMMIT` of its
/// connection. The checkpoint keeps the versions that hide the old B-tree rows from the
/// `SELECT`, so the `SELECT` does not return a row that a commit before its snapshot deleted
/// or updated.
#[test]
fn test_select_after_commit_with_passive_checkpoint_does_not_read_removed_rows() {
    let cases = [
        ("DELETE FROM t WHERE id = 3", "SELECT id, v FROM t"),
        (
            "UPDATE t SET v = v + 10 WHERE id = 3",
            "SELECT id, v FROM t INDEXED BY t_v WHERE v >= 0",
        ),
        (
            "UPDATE t SET v = v + 10 WHERE id = 3",
            "SELECT id, v FROM t INDEXED BY t_v WHERE v >= 0 ORDER BY v DESC",
        ),
    ];
    for (write, query) in cases {
        let db = MvccTestDbNoConn::new_with_random_db_passive();
        let writer = db.connect();
        writer
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        writer.execute("CREATE INDEX t_v ON t(v)").unwrap();
        writer
            .execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4)")
            .unwrap();
        writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        writer.execute(write).unwrap();

        let reader = db.connect();
        let mut expected = Vec::new();
        let mut select = reader.prepare(query).unwrap();
        while !step_id_v(&db, &mut select, &mut expected) {}

        reader.execute("BEGIN CONCURRENT").unwrap();
        let mut select = reader.prepare(query).unwrap();
        let mut rows = Vec::new();
        assert!(!step_id_v(&db, &mut select, &mut rows));
        reader.execute("COMMIT").unwrap();
        writer.execute("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
        while !step_id_v(&db, &mut select, &mut rows) {}
        assert_eq!(rows, expected, "{write}; {query}");
    }
}

/// The `t` table with an index on `v`, three checkpointed rows, and a reader whose index
/// `SELECT` read one row and continues after the `COMMIT` of its connection.
fn index_select_after_end_of_transaction(
    db: &MvccTestDbNoConn,
) -> (Arc<Connection>, turso_core::Statement, Vec<(i64, i64)>) {
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    writer.execute("CREATE INDEX t_v ON t(v)").unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader
        .prepare("SELECT id, v FROM t INDEXED BY t_v WHERE v > 0 ORDER BY v")
        .unwrap();
    let mut rows = Vec::new();
    assert!(!step_id_v(db, &mut select, &mut rows));
    reader.execute("COMMIT").unwrap();
    (writer, select, rows)
}

/// An index scan that continues after the `COMMIT` of its connection reads B-tree pages of
/// the index. A checkpoint of another connection waits for it, so the scan returns each row
/// once, with the values of its snapshot.
#[test]
fn test_index_select_after_end_of_transaction_reads_its_snapshot() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let (writer, mut select, mut rows) = index_select_after_end_of_transaction(&db);
    writer.execute("UPDATE t SET v = v + 10").unwrap();
    assert!(matches!(
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
        Err(LimboError::Busy)
    ));
    while !step_id_v(&db, &mut select, &mut rows) {}
    assert_eq!(rows, [(1, 1), (2, 2), (3, 3)]);
    drop(select);
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

/// In MVCC mode, each checkpoint mode waits for a `SELECT` that reads after the end of its
/// transaction. `FULL`, `RESTART` and a checkpoint without a mode run as `TRUNCATE`.
/// `PASSIVE` needs the experimental passive checkpoint.
#[test]
fn test_each_checkpoint_mode_is_busy_while_select_reads_after_end_of_transaction() {
    for mode in ["(FULL)", "(RESTART)", "(TRUNCATE)", ""] {
        let db = MvccTestDbNoConn::new_with_random_db();
        let (writer, select, _) = index_select_after_end_of_transaction(&db);
        writer.execute("INSERT INTO t VALUES (4, 4)").unwrap();
        let checkpoint = format!("PRAGMA wal_checkpoint{mode}");
        assert!(
            matches!(writer.execute(&checkpoint), Err(LimboError::Busy)),
            "{mode}"
        );
        drop(select);
        writer.execute(&checkpoint).unwrap();
    }
}

/// The automatic checkpoint after a commit also waits for a `SELECT` that reads after the
/// end of its transaction. The checkpoint does not run, and the `COMMIT` succeeds.
#[test]
fn test_commit_succeeds_while_select_reads_after_end_of_transaction() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let (writer, mut select, mut rows) = index_select_after_end_of_transaction(&db);
    writer
        .execute("PRAGMA mvcc_checkpoint_threshold = 1")
        .unwrap();
    for id in 4..=6 {
        writer
            .execute(format!("INSERT INTO t VALUES ({id}, {id})"))
            .unwrap();
    }
    while !step_id_v(&db, &mut select, &mut rows) {}
    assert_eq!(rows, [(1, 1), (2, 2), (3, 3)]);
    drop(select);
    assert_eq!(
        get_rows(&writer, "SELECT count(*) FROM t"),
        vec![vec![Value::from_i64(6)]]
    );
}

/// A `SELECT` whose transaction is still open holds the checkpoint lock for reads, so a
/// checkpoint of another connection returns Busy, as on `main`. This is also true for the
/// implicit transaction of a `SELECT` outside `BEGIN`.
#[test]
fn test_checkpoint_is_busy_while_select_of_open_transaction_reads() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let (writer, select, _) = index_select_after_end_of_transaction(&db);
    drop(select);
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    for begin in [Some("BEGIN CONCURRENT"), Some("BEGIN"), None] {
        let reader = db.connect();
        if let Some(begin) = begin {
            reader.execute(begin).unwrap();
        }
        let mut select = reader.prepare("SELECT id, v FROM t").unwrap();
        assert!(!step_id_v(&db, &mut select, &mut Vec::new()));
        assert!(
            matches!(
                writer.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
                Err(LimboError::Busy)
            ),
            "{begin:?}"
        );
        drop(select);
        if begin.is_some() {
            reader.execute("COMMIT").unwrap();
        }
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    }
}

/// A read-only `SELECT` that continues after the `COMMIT` of its connection reads its
/// snapshot, also when another connection updated the rows. The checkpoint of the other
/// connection waits for the `SELECT`.
#[test]
fn test_select_after_end_of_transaction_reads_its_snapshot_after_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id, v FROM t").unwrap();
    let mut rows = Vec::new();
    assert!(!step_id_v(&db, &mut select, &mut rows));
    reader.execute("COMMIT").unwrap();
    writer.execute("UPDATE t SET v = 1").unwrap();
    assert!(matches!(
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
        Err(LimboError::Busy)
    ));
    while !step_id_v(&db, &mut select, &mut rows) {}
    assert_eq!(rows, [(1, 0), (2, 0), (3, 0)]);
}

/// A `SELECT` that continues after the `COMMIT` of its connection reads a checkpointed row
/// that was updated before the transaction began. All versions of the row have timestamps,
/// so the `SELECT` does not need its transaction.
#[test]
fn test_select_after_end_of_transaction_reads_row_updated_after_checkpoint() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 0), (2, 0)")
        .unwrap();
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    writer.execute("UPDATE t SET v = 9 WHERE id = 2").unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut select = reader.prepare("SELECT id, v FROM t").unwrap();
    let mut rows = Vec::new();
    assert!(!step_id_v(&db, &mut select, &mut rows));
    reader.execute("COMMIT").unwrap();
    while !step_id_v(&db, &mut select, &mut rows) {}
    assert_eq!(rows, [(1, 0), (2, 9)]);
}

/// A `SELECT` continues after the `COMMIT` of a transaction that wrote only to another
/// table. No version of `t` is a write of the transaction, so its snapshot reads `t`
/// correctly. The checkpoint returns Busy while another `SELECT` reads after the end of its
/// transaction.
#[test]
fn test_select_after_commit_of_writes_to_other_table_reads_its_rows() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let writer = db.connect();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)")
        .unwrap();
    writer.execute("CREATE TABLE u(x)").unwrap();
    writer
        .execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0)")
        .unwrap();

    let reader = db.connect();
    reader.execute("BEGIN CONCURRENT").unwrap();
    let mut open_select = reader.prepare("SELECT id, v FROM t").unwrap();
    assert!(!step_id_v(&db, &mut open_select, &mut Vec::new()));
    reader.execute("COMMIT").unwrap();
    assert!(matches!(
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)"),
        Err(LimboError::Busy)
    ));

    writer.execute("BEGIN CONCURRENT").unwrap();
    writer.execute("INSERT INTO u VALUES (1)").unwrap();
    let mut select = writer.prepare("SELECT id, v FROM t").unwrap();
    let mut rows = Vec::new();
    assert!(!step_id_v(&db, &mut select, &mut rows));
    writer.execute("COMMIT").unwrap();
    while !step_id_v(&db, &mut select, &mut rows) {}
    assert_eq!(rows, [(1, 0), (2, 0), (3, 0)]);
    drop(open_select);
}

/// Incremental GC must reclaim exactly what the full sweep would, just spread
/// across resumable bounded passes whose cursor wraps at the end.
#[test]
fn test_gc_incremental_reclaims_like_full_sweep() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    // Build many chains, each with one reclaimable superseded version
    // (insert+commit then update+commit).
    let n: i64 = 20;
    for i in 1..=n {
        let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
        db.mvcc_store
            .insert(tx, generate_simple_string_row(table_id, i, "v1"))
            .unwrap();
        commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();

        let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
        db.mvcc_store
            .update(tx, generate_simple_string_row(table_id, i, "v2"))
            .unwrap();
        commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();
    }

    // No active readers -> every superseded version is reclaimable.
    assert_eq!(db.mvcc_store.compute_lwm(), u64::MAX);

    // Drive GC in tiny chunks (3 chains/pass) until it converges: no versions
    // reclaimed AND the cursor has wrapped back to the start.
    let mut total = 0;
    let mut passes = 0;
    loop {
        let dropped = db.mvcc_store.gc_incremental(3);
        total += dropped;
        passes += 1;
        if dropped == 0 && !db.mvcc_store.debug_gc_snapshot().table_sweep_unfinished {
            break;
        }
        assert!(passes < 10_000, "incremental GC failed to converge");
    }
    assert!(
        total >= n as usize,
        "incremental GC should reclaim at least the {n} superseded versions, got {total}"
    );

    // A full sweep now finds nothing: incremental GC already reclaimed
    // everything the full sweep would have.
    assert_eq!(
        db.mvcc_store.drop_unused_row_versions(),
        0,
        "full sweep should find nothing left after incremental GC converges"
    );

    // Each chain keeps exactly its surviving current version.
    for i in 1..=n {
        let entry = db
            .mvcc_store
            .rows
            .get(&RowID::new(table_id, RowKey::Int(i)))
            .unwrap();
        assert_eq!(entry.value().read().len(), 1);
    }
}

/// Concurrency safety. Many connections share one `MvStore` and each commit
/// calls `gc_incremental` with no global lock held, so several threads can run
/// GC at once. The single-flight gate keeps only one pass active, but the
/// stronger guarantee is that concurrent passes can never corrupt a chain or
/// the live-version counter. Hammer GC from many threads, then assert the
/// outcome equals a single full sweep and that the (heuristic) counter still
/// exactly matches the live versions — proving no double/missed decrement.
#[test]
fn test_gc_incremental_concurrent_is_safe() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    // Each row: insert+commit (v1) then update+commit (v2) -> one reclaimable
    // superseded version per chain. No readers stay open, so LWM = MAX.
    let n: i64 = 200;
    for i in 1..=n {
        let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
        db.mvcc_store
            .insert(tx, generate_simple_string_row(table_id, i, "v1"))
            .unwrap();
        commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();

        let tx = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
        db.mvcc_store
            .update(tx, generate_simple_string_row(table_id, i, "v2"))
            .unwrap();
        commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();
    }
    assert_eq!(db.mvcc_store.compute_lwm(), u64::MAX);

    // 8 threads each run many small bounded passes concurrently.
    let mut handles = Vec::new();
    for _ in 0..8 {
        let store = db.mvcc_store.clone();
        handles.push(std::thread::spawn(move || {
            for _ in 0..500 {
                store.gc_incremental(8);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // Drain anything the bounded passes didn't reach (single-threaded now).
    while db
        .mvcc_store
        .gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC)
        > 0
    {}

    // A full sweep finds nothing left, and each chain kept exactly its current
    // version — concurrent GC reclaimed precisely what one sweep would.
    assert_eq!(db.mvcc_store.drop_unused_row_versions(), 0);
    for i in 1..=n {
        let entry = db
            .mvcc_store
            .rows
            .get(&RowID::new(table_id, RowKey::Int(i)))
            .unwrap();
        assert_eq!(entry.value().read().len(), 1);
    }

    // The heuristic counter exactly matches the live versions still in memory:
    // no decrement was lost or double-applied under concurrency.
    let table_live: usize = db
        .mvcc_store
        .rows
        .iter()
        .map(|e| e.value().read().len())
        .sum();
    let index_live: usize = db
        .mvcc_store
        .index_rows
        .iter()
        .map(|outer| {
            outer
                .value()
                .iter()
                .map(|inner| inner.value().read().len())
                .sum::<usize>()
        })
        .sum();
    assert_eq!(
        db.mvcc_store.live_version_count_approx(),
        table_live + index_live,
        "live-version counter drifted from actual chain contents"
    );
}

/// Index chains are swept by their own bounded, resumable cursor
/// (`gc_index_cursor`), just like table rows — a single huge index can't force
/// an unbounded pass. Aborted index garbage (Rule 1) is reclaimable
/// unconditionally, so it lets us exercise the index sweep without depending on
/// checkpoint timing. This asserts the sweep is resumable mid-pass and that
/// driving it in tiny chunks reclaims exactly what a full sweep would.
#[test]
fn test_gc_incremental_reclaims_index_chains_resumably() {
    let db = MvccTestDb::new();
    let conn = &db.conn;
    // Drive GC manually: disable both the checkpoint and the inline-GC trigger.
    conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    conn.execute("PRAGMA mvcc_gc_threshold = -1").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX idx_v ON t(v)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'keep')").unwrap();

    // Insert many indexed rows in one transaction, then roll back. Rollback
    // keeps the empty slots but removes their versions immediately.
    conn.execute("BEGIN").unwrap();
    for i in 100..200 {
        conn.execute(format!("INSERT INTO t VALUES ({i}, 'g{i}')"))
            .unwrap();
    }
    conn.execute("ROLLBACK").unwrap();

    // Populate the empty slots with stale versions to exercise the GC cursor
    // directly rather than relying on rollback to manufacture garbage.
    for outer in db.mvcc_store.index_rows.iter() {
        for inner in outer.value().iter() {
            let mut versions = inner.value().write();
            if versions.is_empty() {
                db.mvcc_store
                    .insert_version_raw(&mut versions, make_rv(None, None))
                    .unwrap();
            }
        }
    }

    let count_index_versions = || -> usize {
        db.mvcc_store
            .index_rows
            .iter()
            .map(|outer| {
                outer
                    .value()
                    .iter()
                    .map(|inner| inner.value().read().len())
                    .sum::<usize>()
            })
            .sum()
    };
    let before = count_index_versions();
    assert!(
        before > 8,
        "expected accumulated index garbage chains, got {before}"
    );
    assert_eq!(db.mvcc_store.compute_lwm(), u64::MAX);

    // A single tiny pass is bounded and leaves the index sweep mid-flight —
    // the cursor is parked partway through (there are far more than 4 chains).
    db.mvcc_store.gc_incremental(4);
    assert!(
        db.mvcc_store.debug_gc_snapshot().index_sweep_unfinished,
        "index sweep should resume from a saved cursor, not restart each pass"
    );

    // Drive to convergence in 4-chain chunks: done when a pass reclaims nothing
    // and both cursors have wrapped back to the start.
    let mut passes = 0;
    loop {
        let dropped = db.mvcc_store.gc_incremental(4);
        passes += 1;
        if dropped == 0 {
            let sweeps = db.mvcc_store.debug_gc_snapshot();
            if !sweeps.table_sweep_unfinished && !sweeps.index_sweep_unfinished {
                break;
            }
        }
        assert!(passes < 100_000, "incremental GC failed to converge");
    }

    // Everything the full sweep would reclaim is already gone (table + index).
    assert_eq!(db.mvcc_store.drop_unused_row_versions(), 0);
    let after = count_index_versions();
    assert!(
        after < before,
        "index versions should shrink: before={before} after={after}"
    );

    // The surviving committed row is still correct and index-readable.
    let rows = get_rows(conn, "SELECT id FROM t WHERE v = 'keep'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int().unwrap(), 1);
}

/// Passive incremental GC empties a chain's version vec but leaves the (now empty)
/// SkipMap slot; Finalize `unlink_empty` unlinks slots. Truncate incremental unlinks.
#[test]
fn test_gc_incremental_lazy_leaves_empty_slots() {
    let db = MvccTestDbNoConn::new_with_random_db_passive();
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();
    let table_id: MVTableId = (-2).into();

    // Rollback keeps an empty SkipMap slot. Add stale data to that slot so the
    // incremental GC path is what empties the chain.
    let tx = mvcc_store.begin_tx(conn.get_pager()).unwrap();
    mvcc_store
        .insert(tx, generate_simple_string_row(table_id, 1, "rollback"))
        .unwrap();
    mvcc_store.rollback_tx(tx, conn.get_pager(), &conn, turso_core::MAIN_DB_ID);

    let row_id = RowID::new(table_id, RowKey::Int(1));
    let entry = mvcc_store.rows.get(&row_id).unwrap();
    mvcc_store
        .insert_version_raw(&mut entry.value().write(), make_rv(None, None))
        .unwrap();

    // Drive incremental GC to completion.
    for _ in 0..4 {
        mvcc_store.gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC);
    }

    let entry = mvcc_store.rows.get(&row_id);
    assert!(
        entry.is_some(),
        "Passive lazy path keeps the SkipMap slot in place"
    );
    assert!(
        entry.unwrap().value().read().is_empty(),
        "but the version vec is emptied"
    );
}

fn make_rv(begin: Option<TxTimestampOrID>, end: Option<TxTimestampOrID>) -> RowVersion {
    RowVersion::new(
        0,
        begin,
        end,
        generate_simple_string_row((-2).into(), 1, "gc_test").data,
        false,
    )
}

/// Overlapping transactions: a committed-and-superseded version is reclaimed by
/// inline incremental GC (no checkpoint), but only after the snapshot that
/// pinned the LWM ends. While the reader is open, GC must not touch its version.
#[test]
fn test_gc_incremental_respects_held_snapshot() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();
    let row_id = RowID::new(table_id, RowKey::Int(1));

    // T1 inserts and commits v1.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row_v1 = generate_simple_string_row(table_id, 1, "version_1");
    db.mvcc_store.insert(tx1, row_v1.clone()).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2 opens a read snapshot and pins the LWM.
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();

    // T3 updates and commits v2, superseding v1.
    let conn3 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx3 = db.mvcc_store.begin_tx(conn3.get_pager()).unwrap();
    db.mvcc_store
        .update(tx3, generate_simple_string_row(table_id, 1, "version_2"))
        .unwrap();
    commit_tx(db.mvcc_store.clone(), &conn3, tx3).unwrap();

    // Incremental GC while T2 is open must NOT reclaim v1.
    assert_eq!(
        db.mvcc_store
            .gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC),
        0,
        "held snapshot pins the LWM; nothing reclaimable"
    );
    assert_eq!(
        db.mvcc_store
            .rows
            .get(&row_id)
            .unwrap()
            .value()
            .read()
            .len(),
        2
    );
    // T2 still sees its snapshot version.
    assert_eq!(db.mvcc_store.read(tx2, &row_id).unwrap().unwrap(), row_v1);

    // Close the snapshot; now incremental GC reclaims the superseded v1
    // without any checkpoint having run.
    db.mvcc_store.remove_tx(tx2);
    assert_eq!(
        db.mvcc_store
            .gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC),
        1,
        "superseded version reclaimed by inline GC after snapshot ends"
    );
    assert_eq!(
        db.mvcc_store
            .rows
            .get(&row_id)
            .unwrap()
            .value()
            .read()
            .len(),
        1,
        "only the current version remains"
    );
}

/// Regression test: speculative delete by an active transaction must not hide a
/// committed version from commit-time conflict checks.
///
/// Previously, `check_version_conflicts` skipped any version with `end.is_some()`,
/// including versions where `end` was `TxID` of an active (uncommitted) transaction.
/// This allowed T2 to commit without detecting the write-write conflict with T1.
///
/// Minimal reproduction using the MvStore API directly (no SQL, no restart, no UPSERT).
/// Note: T2 begins after T1 commits, so T2 *can* see T1 under SI. We call
/// `insert_btree_resident` directly to simulate the UPSERT code path where the
/// cursor doesn't go through normal read visibility.
///
/// Timeline:
///   T1: insert row 1, commit
///   T2: begin (will write later)
///   T3: begin, update row 1 → sets end=TxID(T3) on T1's version
///   T2: insert_btree_resident row 1 (via API, bypassing read visibility)
///   T2: commit → must detect conflict with T1
#[test]
fn test_speculative_delete_hides_committed_version() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    // T1: insert row 1 and commit.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row_v1 = generate_simple_string_row(table_id, 1, "v1");
    db.mvcc_store.insert(tx1, row_v1).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2: begin (will write later).
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();

    // T3: begin, update row 1 → delete sets end=TxID(T3) on T1's version.
    let conn3 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx3 = db.mvcc_store.begin_tx(conn3.get_pager()).unwrap();
    let row_v3 = generate_simple_string_row(table_id, 1, "v3");
    assert!(db.mvcc_store.update(tx3, row_v3).unwrap());

    // T2: insert_btree_resident for the same row (called directly via API to
    // simulate the UPSERT code path that bypasses eager conflict detection).
    let row_v2 = generate_simple_string_row(table_id, 1, "v2");
    db.mvcc_store
        .insert_btree_resident_to_table_or_index(tx2, row_v2, None)
        .unwrap();

    // T2: commit → must fail with WriteWriteConflict.
    let result = commit_tx(db.mvcc_store, &conn2, tx2);
    assert!(
        matches!(&result, Err(LimboError::WriteWriteConflict)),
        "Expected WriteWriteConflict, got: {result:?}. \
         T3's speculative delete (end=TxID) on T1's version must not hide it from conflict checks."
    );
}

/// Verify that a committed pure delete (tombstone) is detected as a conflict.
///
/// Scenario: Td deletes a row and commits. Between Td's Commit and CommitEnd
/// (when TxID→Timestamp conversion happens), the tombstone still has
/// end=TxID(Td). T2 does insert_btree_resident for the same row and tries to
/// commit. The tombstone's begin=None, end=TxID(Td) should be caught by the
/// B-tree tombstone check in check_version_conflicts.
///
/// Timeline:
///   T1: insert row 1, commit
///   T2: begin (will write later)
///   Td: delete row 1, commit
///   T2: insert_btree_resident row 1
///   T2: commit → must detect conflict with Td's tombstone
#[test]
fn test_committed_delete_tombstone_conflict() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    // T1: insert row 1 and commit.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row_v1 = generate_simple_string_row(table_id, 1, "v1");
    db.mvcc_store.insert(tx1, row_v1).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2: begin (will write later).
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();

    // Td: delete row 1 and commit.
    let conn_d = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx_d = db.mvcc_store.begin_tx(conn_d.get_pager()).unwrap();
    assert!(db
        .mvcc_store
        .delete(tx_d, RowID::new(table_id, RowKey::Int(1)))
        .unwrap());
    commit_tx(db.mvcc_store.clone(), &conn_d, tx_d).unwrap();

    // T2: insert_btree_resident for the same row.
    let row_v2 = generate_simple_string_row(table_id, 1, "v2");
    db.mvcc_store
        .insert_btree_resident_to_table_or_index(tx2, row_v2, None)
        .unwrap();

    // T2: commit → must detect conflict with Td.
    let result = commit_tx(db.mvcc_store, &conn2, tx2);
    assert!(
        matches!(&result, Err(LimboError::WriteWriteConflict)),
        "Expected WriteWriteConflict, got: {result:?}. \
         Td's committed delete (tombstone) must be detected as a conflict."
    );
}

/// Verify that when a transaction (Td) updates a row and commits, another
/// transaction (T2) that also writes to the same row detects the conflict —
/// even though T1's version has end=TxID(Td) with Td committed.
///
/// This tests the `Committed(_) => continue` branch in `check_version_conflicts`:
/// skipping T1's version is safe because Td's NEW version (begin=TxID(Td)) catches
/// the conflict.
///
/// Timeline:
///   T1: insert row 1, commit
///   T2: begin (will write later)
///   Td: update row 1 (sets end=TxID(Td) on T1's version, creates new version), commit
///   T2: insert_btree_resident row 1
///   T2: commit → must detect conflict with Td's new version
#[test]
fn test_committed_update_version_conflict() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    // T1: insert row 1 and commit.
    let tx1 = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    let row_v1 = generate_simple_string_row(table_id, 1, "v1");
    db.mvcc_store.insert(tx1, row_v1).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2: begin (will write later).
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.get_pager()).unwrap();

    // Td: update row 1 and commit.
    let conn_d = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx_d = db.mvcc_store.begin_tx(conn_d.get_pager()).unwrap();
    let row_vd = generate_simple_string_row(table_id, 1, "vd");
    assert!(db.mvcc_store.update(tx_d, row_vd).unwrap());
    commit_tx(db.mvcc_store.clone(), &conn_d, tx_d).unwrap();

    // T2: insert_btree_resident for the same row.
    let row_v2 = generate_simple_string_row(table_id, 1, "v2");
    db.mvcc_store
        .insert_btree_resident_to_table_or_index(tx2, row_v2, None)
        .unwrap();

    // T2: commit → must detect conflict with Td.
    let result = commit_tx(db.mvcc_store, &conn2, tx2);
    assert!(
        matches!(&result, Err(LimboError::WriteWriteConflict)),
        "Expected WriteWriteConflict, got: {result:?}. \
         Td's committed update must be detected via Td's new version."
    );
}

/// A transaction adds a version chain to its write set only on its first write
/// to the chain. Later writes to the same table row or index key find a version
/// of the transaction in the chain and add nothing.
#[test]
fn test_write_set_has_one_entry_for_each_written_chain() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();

    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    conn.execute("UPDATE t SET v = 'b' WHERE id = 1").unwrap();
    conn.execute("DELETE FROM t WHERE id = 1").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    let tx_id = conn.get_mv_tx().map(|(tx_id, _)| tx_id).unwrap();
    // The table row 1 and the index keys 'a' and 'b'.
    assert_eq!(mvcc_store.write_set_counts_for_testing(tx_id), (3, 3));
    conn.execute("COMMIT").unwrap();

    let rows = get_rows(&conn, "SELECT id, v FROM t");
    assert_eq!(rows, vec![vec![Value::from_i64(1), Value::build_text("a")]]);
}

/// A rollback to a savepoint removes the chains that the savepoint added to the
/// write set. A chain that the transaction wrote before the savepoint stays,
/// also when the savepoint wrote to it again. A second rollback to the same
/// savepoint removes the chains that were added after the first rollback.
#[test]
fn test_savepoint_rollback_removes_only_the_chains_that_the_savepoint_added() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        .unwrap();

    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
    let tx_id = conn.get_mv_tx().map(|(tx_id, _)| tx_id).unwrap();
    assert_eq!(mvcc_store.write_set_counts_for_testing(tx_id), (2, 2));

    conn.execute("SAVEPOINT sp").unwrap();
    conn.execute("UPDATE t SET v = 'b' WHERE id = 1").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'c')").unwrap();
    assert_eq!(mvcc_store.write_set_counts_for_testing(tx_id), (5, 5));
    conn.execute("ROLLBACK TO sp").unwrap();
    assert_eq!(mvcc_store.write_set_counts_for_testing(tx_id), (2, 2));

    conn.execute("INSERT INTO t VALUES (3, 'd')").unwrap();
    assert_eq!(mvcc_store.write_set_counts_for_testing(tx_id), (4, 4));
    conn.execute("ROLLBACK TO sp").unwrap();
    assert_eq!(mvcc_store.write_set_counts_for_testing(tx_id), (2, 2));

    conn.execute("RELEASE sp").unwrap();
    conn.execute("COMMIT").unwrap();
    let rows = get_rows(&conn, "SELECT id, v FROM t");
    assert_eq!(rows, vec![vec![Value::from_i64(1), Value::build_text("a")]]);
}

/// A statement that fails with CommitDependencyAborted rolls back its whole
/// transaction, like WriteWriteConflict: the transaction depends on an aborted
/// one and can never commit. A single-row UPDATE has no statement savepoint, and
/// under MVCC its Insert step can raise this error after its Delete step wrote.
#[test]
fn test_commit_dependency_aborted_statement_rolls_back_txn() {
    let db = MvccTestDbNoConn::new_with_random_db();
    {
        let conn = db.connect();
        conn.execute("CREATE TABLE hot (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO hot VALUES (1, 0)").unwrap();
        conn.close().unwrap();
    }
    let mvcc_store = db.get_mvcc_store();

    let writer_conn = db.connect();
    writer_conn.execute("BEGIN CONCURRENT").unwrap();
    writer_conn
        .execute("UPDATE hot SET n = 100 WHERE id = 1")
        .unwrap();
    let writer_tx_id = writer_conn.get_mv_tx().unwrap().0;
    mvcc_store.start_commit_for_testing(writer_tx_id);

    let updater_conn = db.connect();
    updater_conn.execute("BEGIN CONCURRENT").unwrap();
    updater_conn
        .execute("INSERT INTO hot VALUES (2, 0)")
        .unwrap();
    let rows = get_rows(&updater_conn, "SELECT n FROM hot WHERE id = 1");
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(100)]],
        "the updater should read the Preparing writer's version"
    );

    mvcc_store.rollback_tx(
        writer_tx_id,
        writer_conn.get_pager(),
        &writer_conn,
        turso_core::MAIN_DB_ID,
    );

    let result = updater_conn.execute("UPDATE hot SET n = n + 1 WHERE id = 1");
    assert!(
        matches!(result, Err(LimboError::CommitDependencyAborted)),
        "expected CommitDependencyAborted, got {result:?}"
    );
    assert!(
        updater_conn.get_auto_commit(),
        "the updater's transaction should be rolled back"
    );

    let rows = get_rows(&updater_conn, "SELECT id, n FROM hot ORDER BY id");
    assert_eq!(rows, vec![vec![Value::from_i64(1), Value::from_i64(0)]]);
}

/// Writer A deletes key 1 and is Preparing in its COMMIT. Writer B begins after A's
/// end_ts, so A's delete is in B's snapshot, and inserts key 1. B's COMMIT waits for A
/// and then commits.
#[test]
fn insert_after_preparing_delete_commits_when_delete_commits() {
    let (b_result, rows) = commit_insert_after_preparing_delete(false, PreparingDeleteEnd::Commit);
    assert!(b_result.is_ok(), "B's COMMIT failed: {b_result:?}");
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(1), Value::build_text("new")]]
    );
}

/// Same as above, but A aborts while B waits for it. B must abort too, or the table
/// would hold two rows with id 1.
#[test]
fn insert_after_preparing_delete_aborts_when_delete_aborts() {
    let (b_result, rows) = commit_insert_after_preparing_delete(false, PreparingDeleteEnd::Abort);
    assert!(
        matches!(b_result, Err(LimboError::CommitDependencyAborted)),
        "expected CommitDependencyAborted, got: {b_result:?}"
    );
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(1), Value::build_text("old")]]
    );
}

/// The row is checkpointed before A deletes it, so A's delete is a B-tree tombstone
/// (begin: None, end: TxID(A)).
#[test]
fn insert_after_preparing_btree_delete_commits_when_delete_commits() {
    let (b_result, rows) = commit_insert_after_preparing_delete(true, PreparingDeleteEnd::Commit);
    assert!(b_result.is_ok(), "B's COMMIT failed: {b_result:?}");
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(1), Value::build_text("new")]]
    );
}

#[test]
fn insert_after_preparing_btree_delete_aborts_when_delete_aborts() {
    let (b_result, rows) = commit_insert_after_preparing_delete(true, PreparingDeleteEnd::Abort);
    assert!(
        matches!(b_result, Err(LimboError::CommitDependencyAborted)),
        "expected CommitDependencyAborted, got: {b_result:?}"
    );
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(1), Value::build_text("old")]]
    );
}

/// A deletes the row with unique value 'u' and B inserts another row with 'u', so the
/// conflict check runs on the unique index key.
#[test]
fn unique_insert_after_preparing_delete_commits_when_delete_commits() {
    let (b_result, rows) = commit_unique_insert_after_preparing_delete(PreparingDeleteEnd::Commit);
    assert!(b_result.is_ok(), "B's COMMIT failed: {b_result:?}");
    assert_eq!(rows, vec![vec![Value::from_i64(2), Value::build_text("u")]]);
}

#[test]
fn unique_insert_after_preparing_delete_aborts_when_delete_aborts() {
    let (b_result, rows) = commit_unique_insert_after_preparing_delete(PreparingDeleteEnd::Abort);
    assert!(
        matches!(b_result, Err(LimboError::CommitDependencyAborted)),
        "expected CommitDependencyAborted, got: {b_result:?}"
    );
    assert_eq!(rows, vec![vec![Value::from_i64(1), Value::build_text("u")]]);
}

/// A deletes more B-tree-resident rows than `MVCC_COMMIT_BATCH_SIZE` and pauses
/// between chunks of RewriteLiveVersions. A is Committed, but the tombstone of the
/// last row still ends with TxID(A). B begins after A committed and inserts that row.
#[test]
fn insert_after_committed_btree_delete_with_txid_end_commits() {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn_a = db.connect();
    let conn_b = db.connect();
    let last = MVCC_COMMIT_BATCH_SIZE as i64 + 1;
    conn_a
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn_a
        .execute(format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {last}) \
             INSERT INTO t SELECT x, 'old' FROM c"
        ))
        .unwrap();
    conn_a.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    conn_a.execute("BEGIN CONCURRENT").unwrap();
    conn_a.execute("DELETE FROM t").unwrap();
    let tx_a = conn_a.get_mv_tx().unwrap().0;
    let mvcc_store = db.get_mvcc_store();
    let root_page = get_rows(
        &conn_a,
        "SELECT rootpage FROM sqlite_schema WHERE name = 't'",
    )[0][0]
        .as_int()
        .unwrap();
    let table_id = mvcc_store.get_table_id_from_root_page(root_page);
    let last_row = RowID::new(table_id, RowKey::Int(last));
    let mut commit_a = conn_a.prepare("COMMIT").unwrap();
    loop {
        let a_committed = matches!(
            mvcc_store.tx_snapshot(tx_a).unwrap().state,
            TransactionState::Committed(_)
        );
        if a_committed {
            break;
        }
        match commit_a.step().unwrap() {
            turso_core::StepResult::IO => commit_a._io().step().unwrap(),
            turso_core::StepResult::Done => panic!("A finished its COMMIT without a pause"),
            _ => {}
        }
    }
    let last_row_versions = mvcc_store.rows.get(&last_row).unwrap();
    assert_eq!(
        last_row_versions
            .value()
            .read()
            .iter()
            .map(|v| (v.begin(), v.end()))
            .collect::<Vec<_>>(),
        vec![(None, Some(TxTimestampOrID::TxID(tx_a)))]
    );

    conn_b.execute("BEGIN CONCURRENT").unwrap();
    conn_b
        .execute(format!("INSERT INTO t VALUES ({last}, 'new')"))
        .unwrap();
    // B's COMMIT runs its conflict check first, then waits for A to release the
    // commit lock.
    let mut commit_b = conn_b.prepare("COMMIT").unwrap();
    let b_result = commit_b.step();
    assert!(
        matches!(b_result, Ok(turso_core::StepResult::IO)),
        "B's COMMIT failed: {b_result:?}"
    );
    step_until_done(&mut commit_a).unwrap();
    step_until_done(&mut commit_b).unwrap();

    let rows = get_rows(&conn_a, "SELECT id, v FROM t");
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(last), Value::build_text("new")]]
    );
}

#[derive(Clone, Copy)]
enum PreparingDeleteEnd {
    Commit,
    Abort,
}

fn commit_insert_after_preparing_delete(
    checkpoint_before_delete: bool,
    a_end: PreparingDeleteEnd,
) -> (Result<()>, Vec<Vec<Value>>) {
    let setup: &[&str] = if checkpoint_before_delete {
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO t VALUES (1, 'old')",
            "PRAGMA wal_checkpoint(TRUNCATE)",
        ]
    } else {
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO t VALUES (1, 'old')",
        ]
    };
    commit_write_after_preparing_delete(
        setup,
        "DELETE FROM t WHERE id = 1",
        "INSERT INTO t VALUES (1, 'new')",
        a_end,
    )
}

fn commit_unique_insert_after_preparing_delete(
    a_end: PreparingDeleteEnd,
) -> (Result<()>, Vec<Vec<Value>>) {
    commit_write_after_preparing_delete(
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)",
            "INSERT INTO t VALUES (1, 'u')",
        ],
        "DELETE FROM t WHERE id = 1",
        "INSERT INTO t VALUES (2, 'u')",
        a_end,
    )
}

/// Runs `setup`, then A runs `a_delete` in BEGIN CONCURRENT and pauses its COMMIT right
/// after the conflict check, so A is Preparing. B begins, runs `b_write` and starts its
/// COMMIT, which must wait for A. Then A commits or aborts and B's COMMIT finishes.
/// Returns B's COMMIT result and the rows of `t`.
fn commit_write_after_preparing_delete(
    setup: &[&str],
    a_delete: &str,
    b_write: &str,
    a_end: PreparingDeleteEnd,
) -> (Result<()>, Vec<Vec<Value>>) {
    let db = MvccTestDbNoConn::new_with_random_db();
    let conn_a = db.connect();
    let conn_b = db.connect();
    for sql in setup {
        conn_a.execute(sql).unwrap();
    }

    conn_a.execute("BEGIN CONCURRENT").unwrap();
    conn_a.execute(a_delete).unwrap();
    let tx_a = conn_a.get_mv_tx().unwrap().0;
    conn_a.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::WaitForDependencies.point(),
    ])));
    let mut commit_a = conn_a.prepare("COMMIT").unwrap();
    assert!(matches!(
        commit_a.step().unwrap(),
        turso_core::StepResult::Yield
    ));

    let mvcc_store = db.get_mvcc_store();
    let TransactionState::Preparing(a_end_ts) = mvcc_store.tx_snapshot(tx_a).unwrap().state else {
        panic!("A should be Preparing");
    };

    conn_b.execute("BEGIN CONCURRENT").unwrap();
    conn_b.execute(b_write).unwrap();
    let tx_b = conn_b.get_mv_tx().unwrap().0;
    assert!(mvcc_store.tx_snapshot(tx_b).unwrap().begin_ts > a_end_ts);
    let mut commit_b = conn_b.prepare("COMMIT").unwrap();
    // B's conflict check passes and B waits for A.
    assert!(matches!(
        commit_b.step().unwrap(),
        turso_core::StepResult::Yield
    ));
    assert_eq!(mvcc_store.tx_snapshot(tx_b).unwrap().commit_dep_count, 1);

    match a_end {
        PreparingDeleteEnd::Commit => step_until_done(&mut commit_a).unwrap(),
        PreparingDeleteEnd::Abort => {
            drop(commit_a);
            conn_a.close().unwrap();
            assert!(mvcc_store.tx_snapshot(tx_a).is_none_or(|tx| matches!(
                tx.state,
                TransactionState::Aborted | TransactionState::Terminated
            )));
        }
    }
    let b_result = step_until_done(&mut commit_b);
    drop(commit_b);
    if b_result.is_err() {
        conn_b.close().unwrap();
    }

    let observer = db.connect();
    let rows = get_rows(&observer, "SELECT id, v FROM t ORDER BY id");
    (b_result, rows)
}

fn step_until_done(stmt: &mut turso_core::Statement) -> Result<()> {
    loop {
        match stmt.step()? {
            turso_core::StepResult::Done => return Ok(()),
            turso_core::StepResult::IO => stmt._io().step()?,
            _ => {}
        }
    }
}
