use crate::dialect::cannot_parse::DialectThatCannotParse;
use crate::schema::{ident::Ident, Index};
use rustc_hash::FxHashSet as HashSet;

use super::*;
use crate::alloc::{TursoAllocator, TursoIteratorExt, TursoTryWithCapacityExt};
use crate::io::IO;
use crate::mvcc::clock::MvccClock;
use crate::mvcc::cursor::{CursorYieldPoint, MvccCursorType};
use crate::mvcc::database::read_set::CursorMark;
use crate::mvcc::database::CommitYieldPoint;
#[cfg(feature = "conn_raw_api")]
use crate::mvcc::portable_logical::{PortableLogicalBuilder, PortableObjectMapEntry};
use crate::mvcc::yield_hooks::YieldPointMarker;
use crate::mvcc::yield_points::{YieldInjector, YieldPoint};
use crate::storage::sqlite3_ondisk::DatabaseHeader;
use crate::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use crate::sync::Mutex;
use crate::sync::RwLock;
use crate::{ConnectOpts, DatabaseOpts, LimboError, OpenFlags};
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::sync::Arc;

pub(crate) struct MvccTestDbNoConn {
    pub(crate) db: Option<Arc<Database>>,
}
pub(crate) struct MvccTestDb {
    pub(crate) mvcc_store: Arc<crate::MvStore>,
    pub(crate) db: Arc<Database>,
    conn: Arc<Connection>,
}

#[derive(Debug)]
struct FixedYieldInjector {
    remaining: Mutex<HashSet<YieldPoint>>,
}

impl FixedYieldInjector {
    fn new(points: impl IntoIterator<Item = YieldPoint>) -> Arc<Self> {
        Arc::new(Self {
            remaining: Mutex::new(points.into_iter().collect()),
        })
    }
}

impl YieldInjector for FixedYieldInjector {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        self.remaining.lock().remove(&point)
    }
}

#[derive(Clone, Default)]
struct FailOnDemandAlloc {
    fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl FailOnDemandAlloc {
    fn fail_allocations(&self, fail: bool) {
        self.fail.store(fail, std::sync::atomic::Ordering::Relaxed);
    }
}

#[test]
fn write_set_take_transfers_entries_without_cloning() {
    let mut write_set = WriteSet::<TursoAllocator>::new();
    let row_versions: RowVersions<TursoAllocator> = Arc::new(RwLock::new(empty_version_chain()));
    let row_id = RowID::new(MVTableId::from(-2), RowKey::Int(1));

    write_set.push(row_id, Arc::clone(&row_versions));
    let entries_ptr = write_set.entries.as_ptr();
    let entries_capacity = write_set.entries.capacity();
    let strong_count = Arc::strong_count(&row_versions);

    let transferred = write_set.take();

    assert!(write_set.entries.is_empty());
    assert_eq!(transferred.entries.as_ptr(), entries_ptr);
    assert_eq!(transferred.entries.capacity(), entries_capacity);
    assert_eq!(Arc::strong_count(&row_versions), strong_count);
    assert!(Arc::ptr_eq(&transferred.entries[0].1, &row_versions));
}

#[test]
#[should_panic(expected = "write set cannot be modified unless transaction is active")]
fn aborted_transaction_rejects_write_set_insert() {
    let tx = new_tx(1, 1, TransactionState::Aborted);
    let row_versions: RowVersions<TursoAllocator> = Arc::new(RwLock::new(empty_version_chain()));
    let row_id = RowID::new(MVTableId::from(-2), RowKey::Int(1));

    tx.add_to_write_set(row_id, row_versions);
}

#[test]
fn rollback_only_reports_rowids_restored_by_a_delete() {
    let tx_id = 1;
    let row_id = RowID::new(MVTableId::from(-2), RowKey::Int(666));
    let row = Row::new_table_row(row_id, &[]).unwrap();

    let replacement = RowVersion::new(
        1,
        Some(TxTimestampOrID::TxID(tx_id)),
        None,
        row.data.clone(),
        true,
    );
    assert!(!rollback_restores_rowid(tx_id, &replacement));

    let deleted_existing_row = RowVersion::new(
        2,
        Some(TxTimestampOrID::Timestamp(1)),
        Some(TxTimestampOrID::TxID(tx_id)),
        row.data.clone(),
        true,
    );
    assert!(rollback_restores_rowid(tx_id, &deleted_existing_row));

    let deleted_btree_row = RowVersion::new(
        3,
        None,
        Some(TxTimestampOrID::TxID(tx_id)),
        row.data.clone(),
        true,
    );
    assert!(rollback_restores_rowid(tx_id, &deleted_btree_row));

    let deleted_replacement = RowVersion::new(
        4,
        Some(TxTimestampOrID::TxID(tx_id)),
        Some(TxTimestampOrID::TxID(tx_id)),
        row.data.clone(),
        true,
    );
    assert!(rollback_restores_rowid(tx_id, &deleted_replacement));

    let inserted_then_deleted = RowVersion::new(
        5,
        Some(TxTimestampOrID::TxID(tx_id)),
        Some(TxTimestampOrID::TxID(tx_id)),
        row.data,
        false,
    );
    assert!(!rollback_restores_rowid(tx_id, &inserted_then_deleted));
}

unsafe impl crate::alloc::ApiAllocator for FailOnDemandAlloc {
    fn allocate(
        &self,
        layout: crate::alloc::Layout,
    ) -> std::result::Result<std::ptr::NonNull<[u8]>, crate::alloc::AllocError> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::alloc::AllocError);
        }
        <crate::alloc::TursoAllocator as crate::alloc::ApiAllocator>::allocate(
            &crate::alloc::TursoAllocator,
            layout,
        )
    }

    unsafe fn deallocate(&self, ptr: std::ptr::NonNull<u8>, layout: crate::alloc::Layout) {
        unsafe {
            <crate::alloc::TursoAllocator as crate::alloc::ApiAllocator>::deallocate(
                &crate::alloc::TursoAllocator,
                ptr,
                layout,
            )
        }
    }
}

fn test_mvcc_storage(name: &str) -> Arc<dyn crate::mvcc::persistent_storage::DurableStorage> {
    let io = Arc::new(MemoryIO::new());
    let file = io.open_file(name, OpenFlags::Create, false).unwrap();
    Arc::new(crate::mvcc::persistent_storage::Storage::new(
        file, io, None,
    ))
}

#[test]
fn mv_store_skiplist_allocations_are_fallible() {
    let alloc = FailOnDemandAlloc::default();
    alloc.fail_allocations(true);
    let store = MvStore::new_in(
        MvccClock::new(),
        test_mvcc_storage("mv-store-oom-new.db-log"),
        alloc.clone(),
        false,
    );
    assert!(matches!(store, Err(LimboError::OutOfMemory)));

    alloc.fail_allocations(false);
    let store = MvStore::new_in(
        MvccClock::new(),
        test_mvcc_storage("mv-store-oom-insert.db-log"),
        alloc.clone(),
        false,
    )
    .unwrap();
    alloc.fail_allocations(true);

    let row_id = RowID::new(MVTableId::from(-2), RowKey::Int(1));
    let row_version = RowVersion {
        id: 1,
        begin: PackedTs::pack(Some(TxTimestampOrID::TxID(1))),
        end: PackedTs::pack(None),
        data: Row::new_table_row(row_id.clone(), &[]).unwrap().data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };
    let result = store.insert_version(row_id, row_version);
    assert!(matches!(result, Err(crate::alloc::TryReserveError)));
    assert!(store.rows.is_empty());
}

/// GC can unlink an empty version chain while a writer waits for the write lock of the chain.
/// The writer must then put its version into a new chain that the map holds. A version in the
/// unlinked chain is lost, because no search finds that chain again.
#[test]
fn insert_version_retries_when_gc_unlinks_the_chain_during_the_lock_wait() {
    let store = MvStore::new_in(
        MvccClock::new(),
        test_mvcc_storage("mv-store-unlinked-chain.db-log"),
        FailOnDemandAlloc::default(),
        false,
    )
    .unwrap();
    let row_id = RowID::new(MVTableId::from(-2), RowKey::Int(1));
    let unlinked = store
        .get_or_create_table_row_entry(row_id.clone())
        .unwrap()
        .value()
        .clone();

    let inserted_into = std::thread::scope(|scope| {
        // GC locks an empty chain, and unlinks it while it holds the lock.
        let gc_lock = unlinked.write();
        let writer = scope.spawn(|| {
            let row_version = RowVersion {
                id: 1,
                begin: PackedTs::pack(Some(TxTimestampOrID::TxID(1))),
                end: PackedTs::pack(None),
                data: Row::new_table_row(row_id.clone(), &[]).unwrap().data,
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            };
            store.insert_version(row_id.clone(), row_version).unwrap().0
        });
        // The writer finds the chain and then waits for its lock. If the writer is slower and
        // finds no chain, it creates a new one, and the assertions also hold.
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(store.rows.get(&row_id).unwrap().remove());
        drop(gc_lock);
        writer.join().unwrap()
    });

    assert!(!Arc::ptr_eq(&inserted_into, &unlinked));
    assert!(unlinked.read().is_empty());
    let mapped = store.rows.get(&row_id).unwrap();
    assert!(Arc::ptr_eq(mapped.value(), &inserted_into));
    assert_eq!(mapped.value().read().len(), 1);
}

#[cfg(nightly)]
#[test]
fn row_payload_allocation_uses_passed_allocator() {
    let alloc = FailOnDemandAlloc::default();
    let row_id = RowID::new(MVTableId::from(-2), RowKey::Int(1));

    alloc.fail_allocations(true);
    let result = Row::new_table_row_in(row_id.clone(), &[1, 2, 3], alloc.clone());
    assert!(matches!(result, Err(crate::alloc::TryReserveError)));

    alloc.fail_allocations(false);
    let row = Row::new_table_row_in(row_id, &[1, 2, 3], alloc).unwrap();
    assert_eq!(row.payload(), &[1, 2, 3]);
}

#[cfg(nightly)]
#[test]
fn index_key_payload_allocation_uses_passed_allocator() {
    let alloc = FailOnDemandAlloc::default();
    let record = ImmutableRecord::from_values(&[Value::from_i64(42)], 1).unwrap();
    let record_ref = ImmutableRecordRef::from_bin_record(record.get_payload());
    let index_info = Arc::new(
        IndexInfo::new(
            [crate::types::KeyInfo {
                sort_order: crate::ast::SortOrder::Asc,
                collation: crate::translate::collate::CollationSeq::BINARY,
                nulls_order: None,
            }],
            false,
            1,
            false,
        )
        .unwrap(),
    );

    alloc.fail_allocations(true);
    let result = SortableIndexKey::new_from_payload_in(&record, index_info.clone(), alloc.clone());
    assert!(matches!(result, Err(crate::LimboError::OutOfMemory)));

    alloc.fail_allocations(false);
    let key = SortableIndexKey::new_from_payload_in(record_ref, index_info, alloc).unwrap();
    assert_eq!(key.key.get_payload(), record.get_payload());
}

/// `SortableIndexKey` compares two integers, and two texts under BINARY,
/// without decoding them into values. The order must be the order of
/// `compare_immutable` on the decoded values, for integers of every serial
/// type, for texts of one-byte and two-byte serial types, for values of
/// different kinds, for both sort orders, for another collation and for
/// keys of different lengths. An `IndexKeyProbe` gives the same order.
#[test]
fn index_key_order_matches_compare_immutable() {
    use crate::ast::SortOrder;
    use crate::translate::collate::CollationSeq;

    let integers = [
        0,
        1,
        -1,
        2,
        127,
        -128,
        128,
        32_767,
        -32_768,
        32_768,
        8_388_607,
        -8_388_608,
        8_388_608,
        2_147_483_647,
        -2_147_483_648,
        2_147_483_648,
        140_737_488_355_327,
        -140_737_488_355_328,
        140_737_488_355_328,
        i64::MAX,
        i64::MIN,
    ];
    let mut values: Vec<Value> = integers.iter().map(|&i| Value::from_i64(i)).collect();
    values.extend([
        Value::Null,
        Value::from_f64(-0.5),
        Value::from_f64(1.0),
        Value::from_f64(1.5),
        Value::from_f64(9.3e18),
        Value::build_text("1"),
        Value::build_text("a"),
        Value::build_text("A"),
        Value::build_text(""),
        Value::build_text("ab"),
        Value::build_text("b"),
        Value::build_text("é"),
        // Longer than 57 bytes, so the serial type takes two bytes.
        Value::build_text("x".repeat(100)),
        Value::build_text(format!("{}y", "x".repeat(99))),
        Value::from_slice(b"1").unwrap(),
    ]);

    let index_info = |sort_orders: &[SortOrder], collation: CollationSeq, num_cols: usize| {
        Arc::new(
            IndexInfo::new(
                sort_orders.iter().map(|&sort_order| crate::types::KeyInfo {
                    sort_order,
                    collation: collation.clone(),
                    nulls_order: None,
                }),
                true,
                num_cols,
                false,
            )
            .unwrap(),
        )
    };
    let key = |values: &[Value], info: &Arc<IndexInfo>| {
        let record = ImmutableRecord::from_values(values, values.len()).unwrap();
        SortableIndexKey::new_from_payload_in(&record, info.clone(), TursoAllocator).unwrap()
    };
    let expected = |lhs: &SortableIndexKey, rhs: &SortableIndexKey| {
        let num_cols = lhs.metadata.num_cols.min(rhs.metadata.num_cols);
        let lhs_values = lhs.key.get_values().unwrap();
        let rhs_values = rhs.key.get_values().unwrap();
        compare_immutable(
            &lhs_values[..num_cols],
            &rhs_values[..num_cols],
            &lhs.metadata.key_info[..num_cols],
        )
        .unwrap()
    };

    // A probe gives the order of its key. A key of an index map gives the reverse order
    // relative to the probe, and is equivalent to the probe when the keys are equal.
    let assert_probe_order = |lhs: &SortableIndexKey, rhs: &SortableIndexKey| {
        let order = expected(lhs, rhs);
        assert_eq!(IndexKeyProbe::new(lhs).cmp(rhs), order);
        let map_key = Arc::new(rhs.clone());
        assert_eq!(
            Comparable::compare(&map_key, &IndexKeyProbe::new(lhs)),
            order.reverse()
        );
        assert_eq!(
            Equivalent::equivalent(&map_key, &IndexKeyProbe::new(lhs)),
            order.is_eq()
        );
    };

    for (first_order, second_order, collation) in [
        (SortOrder::Asc, SortOrder::Asc, CollationSeq::BINARY),
        (SortOrder::Asc, SortOrder::Desc, CollationSeq::BINARY),
        (SortOrder::Desc, SortOrder::Asc, CollationSeq::BINARY),
        (SortOrder::Desc, SortOrder::Desc, CollationSeq::BINARY),
        (SortOrder::Asc, SortOrder::Asc, CollationSeq::NOCASE),
        (SortOrder::Desc, SortOrder::Asc, CollationSeq::NOCASE),
    ] {
        let sort_orders = [first_order, second_order];
        let full = index_info(&sort_orders, collation.clone(), 2);
        let prefix = index_info(&sort_orders, collation, 1);
        for a in &values {
            for b in &values {
                for (a_second, b_second) in [(1, 1), (1, 2), (3, 2)] {
                    let lhs = key(&[a.clone(), Value::from_i64(a_second)], &full);
                    let rhs = key(&[b.clone(), Value::from_i64(b_second)], &full);
                    assert_eq!(lhs.cmp(&rhs), expected(&lhs, &rhs), "{a:?} {b:?}");
                    assert_eq!(lhs == rhs, expected(&lhs, &rhs).is_eq());
                    assert_probe_order(&lhs, &rhs);
                }
                let lhs = key(&[a.clone()], &prefix);
                let rhs = key(&[b.clone(), Value::build_text("x")], &full);
                assert_eq!(lhs.cmp(&rhs), expected(&lhs, &rhs), "{a:?} {b:?}");
                assert_eq!(rhs.cmp(&lhs), expected(&rhs, &lhs), "{a:?} {b:?}");
                assert_probe_order(&lhs, &rhs);
                assert_probe_order(&rhs, &lhs);
            }
        }
    }
}

/// A TEXT that is not valid UTF-8 and an integer with missing bytes do not
/// take the fast paths of `SortableIndexKey::compare`: the comparison gives
/// the error of the general path, from both sides.
#[test]
fn index_key_compare_reports_corrupt_values() {
    use crate::ast::SortOrder;
    use crate::translate::collate::CollationSeq;

    let info = Arc::new(
        IndexInfo::new(
            [crate::types::KeyInfo {
                sort_order: SortOrder::Asc,
                collation: CollationSeq::BINARY,
                nulls_order: None,
            }],
            false,
            1,
            false,
        )
        .unwrap(),
    );
    let key = |payload: &[u8]| {
        SortableIndexKey::new_from_payload_in(payload, info.clone(), TursoAllocator).unwrap()
    };
    // Header size 2, then the serial type of a 2-byte TEXT, then 0xff 0xfe.
    let invalid_text = key(&[2, 17, 0xff, 0xfe]);
    // Header size 2, then the serial type of an 8-byte integer, then 3 bytes.
    let truncated_integer = key(&[2, 6, 0, 0, 1]);
    let text_record = ImmutableRecord::from_values(&[Value::build_text("ab")], 1).unwrap();
    let text = key(text_record.get_payload());
    let integer_record = ImmutableRecord::from_values(&[Value::from_i64(i64::MAX)], 1).unwrap();
    let integer = key(integer_record.get_payload());

    for (lhs, rhs) in [
        (&invalid_text, &text),
        (&text, &invalid_text),
        (&truncated_integer, &integer),
        (&integer, &truncated_integer),
    ] {
        assert!(
            matches!(lhs.compare(rhs), Err(LimboError::Corrupt(_))),
            "{:?}",
            lhs.compare(rhs)
        );
    }
}

#[cfg(nightly)]
#[test]
#[should_panic(expected = "empty tombstone row")]
fn seqcompact_tombstone_payload_uses_store_allocator() {
    let alloc = FailOnDemandAlloc::default();
    let store = MvStore::new_in(
        MvccClock::new(),
        test_mvcc_storage("mv-store-seqcompact-allocator.db-log"),
        alloc.clone(),
        false,
    )
    .unwrap();
    let row_id = RowID::new(MVTableId::from(-2), RowKey::Int(1));
    let versions = store
        .get_or_create_table_row_entry(row_id.clone())
        .unwrap()
        .value()
        .clone();
    versions.write().try_reserve(1).unwrap();

    alloc.fail_allocations(true);
    store.seqcompact_commit_delete(row_id, 10);
}

#[test]
fn mv_store_insert_allocation_failure_leaves_tx_state_untouched() {
    let alloc = FailOnDemandAlloc::default();
    let store = MvStore::new_in(
        MvccClock::new(),
        test_mvcc_storage("mv-store-oom-insert-ordering.db-log"),
        alloc.clone(),
        false,
    )
    .unwrap();

    let tx_id = 7;
    let tx = new_tx_in::<FailOnDemandAlloc>(tx_id, 1, TransactionState::Active);
    tx.begin_savepoint();
    store.txs.try_insert(tx_id, tx).unwrap();

    let table_id = MVTableId::from(-2);
    let row_id = RowID::new(table_id, RowKey::Int(42));
    let row = Row::new_table_row(row_id.clone(), &[]).unwrap();
    let allocator = store.get_rowid_allocator(&table_id);

    alloc.fail_allocations(true);
    let result = store.insert(tx_id, row);
    assert!(matches!(result, Err(LimboError::OutOfMemory)));

    assert!(store.rows.get(&row_id).is_none());
    assert_eq!(
        allocator.max_rowid.load(Ordering::SeqCst),
        RowidAllocator::NO_ROWID
    );

    let tx = store.txs.get(&tx_id).unwrap();
    let tx = tx.value();
    assert!(tx.write_set.lock().is_empty());

    let savepoints = tx.savepoint_stack.read();
    let savepoint = savepoints.last().unwrap();
    assert!(savepoint.created_table_versions.is_empty());
}

impl MvccTestDb {
    pub fn new() -> Self {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open(
            io,
            ":memory:",
            crate::OpenOptions::new(Arc::new(DialectThatCannotParse))
                .db_opts(DatabaseOpts::new().with_mvcc(true)),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let mvcc_store = db.get_mv_store().clone().unwrap();
        Self {
            mvcc_store,
            db,
            conn,
        }
    }
}

#[test]
fn mvcc_active_read_tx_blocks_vacuum_gate() {
    let db = MvccTestDb::new();
    let pager = db.conn.pager.load().clone();
    let tx_id = db.mvcc_store.begin_tx(pager).unwrap();

    assert!(matches!(
        db.mvcc_store.try_begin_vacuum_gate(),
        Err(LimboError::Busy)
    ));

    db.mvcc_store.remove_tx(tx_id);
    db.mvcc_store.try_begin_vacuum_gate().unwrap();
    db.mvcc_store.release_vacuum_gate();
}

#[test]
fn mvcc_active_write_tx_blocks_vacuum_gate() {
    let db = MvccTestDb::new();
    let pager = db.conn.pager.load().clone();
    let tx_id = db
        .mvcc_store
        .begin_exclusive_tx(pager.clone(), None, &db.conn, None)
        .unwrap();

    assert!(matches!(
        db.mvcc_store.try_begin_vacuum_gate(),
        Err(LimboError::Busy)
    ));

    db.mvcc_store
        .rollback_tx(tx_id, pager, &db.conn, crate::MAIN_DB_ID);
    db.mvcc_store.try_begin_vacuum_gate().unwrap();
    db.mvcc_store.release_vacuum_gate();
}

#[test]
fn mvcc_vacuum_gate_blocks_new_read_and_write_tx() {
    let db = MvccTestDb::new();
    let pager = db.conn.pager.load().clone();

    db.mvcc_store.try_begin_vacuum_gate().unwrap();

    assert!(matches!(
        db.mvcc_store.begin_tx(pager.clone()),
        Err(LimboError::Busy)
    ));
    assert!(matches!(
        db.mvcc_store
            .begin_exclusive_tx(pager, None, &db.conn, None),
        Err(LimboError::Busy)
    ));

    db.mvcc_store.release_vacuum_gate();
}

#[test]
fn mvcc_passive_gc_retains_until_reader_mark_reaches_materialization() {
    use crate::mvcc::database::WalPos;
    let frame = |f: u64| WalPos {
        checkpoint_seq: 1,
        frame: f,
    };

    // Sole current insert (begin=Ts(5), end=None), materialized at WAL frame 100.
    let stamped_insert = || -> RowVersionChain {
        let mut rv = make_rv(ts(5), None);
        rv.set_materialized_at(frame(100));
        crate::alloc::vec![rv].into()
    };
    // Superseded delete (begin=Ts(3), end=Ts(5)<=lwm), materialized at frame 100.
    let stamped_delete = || -> RowVersionChain {
        let mut rv = make_rv(ts(3), ts(5));
        rv.set_materialized_at(frame(100));
        crate::alloc::vec![rv].into()
    };

    // Reader pinned below the materialization frame: keep both current and delete.
    for mut v in [stamped_insert(), stamped_delete()] {
        let dropped = MvStore::<MvccClock>::gc_version_chain(&mut v, 10, 10, true, frame(50));
        assert_eq!(
            dropped, 0,
            "version needed by a reader pinned below frame 100 must be kept"
        );
        assert_eq!(v.len(), 1);
    }

    // Readers at the materialization frame: Rule 2 drops deletes; Rule 3 drops
    // currents only once no snapshot is open.
    let mut deleted = stamped_delete();
    let dropped = MvStore::<MvccClock>::gc_version_chain(&mut deleted, 10, 10, true, frame(100));
    assert_eq!(
        dropped, 1,
        "materialized + reader-reachable superseded delete must be reclaimed"
    );
    assert!(deleted.is_empty());

    let mut current = stamped_insert();
    let dropped = MvStore::<MvccClock>::gc_version_chain(&mut current, 10, 10, true, frame(100));
    assert_eq!(
        dropped, 0,
        "Passive keeps a live copy while a snapshot is open, even when materialized"
    );
    assert_eq!(current.len(), 1);

    let mut current = stamped_insert();
    let dropped =
        MvStore::<MvccClock>::gc_version_chain(&mut current, u64::MAX, 10, true, frame(100));
    assert_eq!(
        dropped, 1,
        "Passive Rule 3 drops a materialized current once no snapshot is open"
    );
    assert!(current.is_empty());

    // Unmaterialized versions are never reclaimed on the Passive path.
    let mut v: RowVersionChain = crate::alloc::vec![make_rv(ts(5), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(&mut v, 10, 10, true, WalPos::STAGED);
    assert_eq!(
        dropped, 0,
        "passive GC must not reclaim a version not yet in the B-tree"
    );
    assert_eq!(v.len(), 1);
}

#[test]
fn gc_keeps_sole_current_version_for_reader_that_began_after_lwm_sample() {
    use crate::alloc::{DynAllocator, TursoVecInExt};
    use crate::mvcc::database::WalPos;

    let store = empty_mv_store();
    let lwm_sampled_while_idle = store.sample_gc_lwm();
    assert_eq!(lwm_sampled_while_idle, u64::MAX);

    let reader_id: TxID = 9_000_100;
    store.txs.insert(
        reader_id,
        new_tx_in::<DynAllocator>(reader_id, 100, TransactionState::Active),
    );

    let materialized_at = WalPos {
        checkpoint_seq: 1,
        frame: 100,
    };
    let mut current = make_rv(ts(5), None);
    current.set_materialized_at(materialized_at);
    let mut chain =
        <RowVersionChain<DynAllocator> as TursoVecInExt<RowVersion, DynAllocator>>::new_in(
            DynAllocator::default(),
        );
    chain.push(current);

    let dropped = store.gc_chain_now(&mut chain, lwm_sampled_while_idle, 10, materialized_at);
    assert_eq!(
        dropped, 0,
        "GC dropped the only current version while a reader that began after the LWM sample was open"
    );
    assert_eq!(chain.len(), 1);
}

impl MvccTestDbNoConn {
    pub fn new() -> Self {
        Self::new_with_opts(DatabaseOpts::new().with_mvcc(true))
    }

    pub(super) fn new_passive() -> Self {
        Self::new_with_opts(
            DatabaseOpts::new()
                .with_mvcc(true)
                .with_experimental_mvcc_passive_checkpoint(true),
        )
    }

    fn new_with_opts(opts: DatabaseOpts) -> Self {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file_with_flags(
            io,
            ":memory:",
            OpenFlags::default(),
            opts,
            None,
            Arc::new(DialectThatCannotParse),
        )
        .unwrap();
        Self { db: Some(db) }
    }

    /// Asumes there is a database open
    fn get_db(&self) -> Arc<Database> {
        self.db.as_ref().unwrap().clone()
    }

    pub fn connect(&self) -> Arc<Connection> {
        self.get_db()
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
    }

    pub(super) fn get_mvcc_store(&self) -> Arc<crate::MvStore> {
        self.get_db().get_mv_store().clone().unwrap()
    }
}

pub(in crate::mvcc) fn generate_simple_string_row(table_id: MVTableId, id: i64, data: &str) -> Row {
    let record =
        ImmutableRecord::from_values(&[Value::Text(Text::new(data.to_string()))], 1).unwrap();
    Row::new_table_row(RowID::new(table_id, RowKey::Int(id)), record.as_blob()).unwrap()
}

fn generate_simple_string_record(data: &str) -> ImmutableRecord {
    ImmutableRecord::from_values(&[Value::Text(Text::new(data.to_string()))], 1).unwrap()
}

/// `checkpoint_snapshot_ts` must clamp the published checkpoint boundary below any
/// in-flight (Preparing) commit. `last_committed_tx_ts` is a fetch_max high-water mark,
/// so a commit that assigned a LOWER end_ts and is still Preparing (commits finalize out
/// of timestamp order) sits below it; a checkpoint that published a boundary above that
/// end_ts and skipped the commit (not yet Committed) would lose it on reopen. Regression
/// for the boundary-straddle data-loss path (review finding #1).
#[test]
fn test_checkpoint_snapshot_ts_clamps_below_inflight_preparing() {
    let store = empty_mv_store();
    let inflight: TxID = 1;
    store.txs.insert(
        inflight,
        new_tx_in::<crate::alloc::DynAllocator>(inflight, 1, TransactionState::Active),
    );

    // Out-of-order finalize: a higher-ts commit advanced the watermark to 1000 while
    // `inflight` is still Preparing at the lower end_ts 500.
    store.last_committed_tx_ts.store(1000, Ordering::SeqCst);
    store
        .txs
        .get(&inflight)
        .unwrap()
        .value()
        .shared
        .state
        .store(TransactionState::Preparing(500));
    assert_eq!(
        store.checkpoint_snapshot_ts(),
        499,
        "boundary must clamp below in-flight Preparing(500), not reach last_committed=1000"
    );

    // Once it commits, the clamp lifts back to the watermark.
    store
        .txs
        .get(&inflight)
        .unwrap()
        .value()
        .shared
        .state
        .store(TransactionState::Committed(500));
    assert_eq!(store.checkpoint_snapshot_ts(), 1000);
}

use crate::mvcc::cursor::MvccLazyCursor;
use crate::mvcc::database::{MvStore, Row, RowID};
use crate::schema::IndexColumn;
use crate::security::roles::SessionRole;
use crate::types::Text;
use crate::types::{SeekKey, SeekOp};
use crate::Database;
use crate::MemoryIO;
use crate::Value;
// Simple atomic clock implementation for testing

fn setup_lazy_db(initial_keys: &[i64]) -> (MvccTestDb, u64, MVTableId, i64) {
    let db = MvccTestDb::new();
    let table_id = new_uncheckpointed_table_id(&db);
    let btree_root_page = -i64::from(table_id);

    let tx_id = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();

    for i in initial_keys {
        let id = RowID::new(table_id, RowKey::Int(*i));
        let data = format!("row{i}");
        let record = ImmutableRecord::from_values(&[Value::Text(Text::new(data))], 1).unwrap();
        let row = Row::new_table_row(id, record.as_blob()).unwrap();
        db.mvcc_store.insert(tx_id, row).unwrap();
    }

    commit_tx(db.mvcc_store.clone(), &db.conn, tx_id).unwrap();

    let tx_id = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();
    (db, tx_id, table_id, btree_root_page)
}

#[test]
fn test_mvcc_cursor_next_yields_with_injected_yield() {
    let db = MvccTestDb::new();
    let table_id = new_uncheckpointed_table_id(&db);
    let tx_id = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();
    db.conn.set_yield_injector(Some(FixedYieldInjector::new([
        CursorYieldPoint::NextStart.point()
    ])));

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            -i64::from(table_id),
            1,
        )),
        CursorMark::TransactionDefault,
    )
    .unwrap();

    let saw_yield = matches!(
        cursor.next().unwrap(),
        IOResult::IO(io) if io.is_explicit_yield()
    );
    db.mvcc_store
        .rollback_tx(tx_id, db.conn.pager.load().clone(), db.conn.as_ref(), 0);

    assert!(
        saw_yield,
        "MVCC cursor should inject an explicit yield on the first next() transition",
    );
}

/// Allocates a table id the way CREATE TABLE does in MVCC mode: the table has
/// no B-tree until a checkpoint gives it one, and its root page in
/// sqlite_schema is the table id.
fn new_uncheckpointed_table_id(db: &MvccTestDb) -> MVTableId {
    MVTableId::from(db.mvcc_store.get_next_table_id())
}

fn commit_tx(mv_store: Arc<crate::MvStore>, conn: &Arc<Connection>, tx_id: u64) -> Result<()> {
    let mut sm = mv_store.commit_tx(tx_id, conn, crate::MAIN_DB_ID).unwrap();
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

/// What this test checks: Cursor traversal and seek operations honor MVCC visibility and key ordering under updates/deletes.
/// Why this matters: Read-path correctness is critical: wrong cursor semantics directly surface as wrong query answers.
#[test]
fn test_lazy_scan_cursor_basic() {
    let (db, tx_id, table_id, btree_root_page) = setup_lazy_db(&[1, 2, 3, 4, 5]);

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            btree_root_page,
            1,
        )),
        CursorMark::TransactionDefault,
    )
    .unwrap();

    // Check first row
    let res = cursor.next().unwrap();
    assert!(matches!(res, IOResult::Done(())));
    assert!(cursor.has_record());
    assert!(!cursor.is_empty());
    let row = cursor.read_mvcc_current_row().unwrap().unwrap();
    assert_eq!(row.id.row_id.to_int_or_panic(), 1);

    // Iterate through all rows
    let mut count = 1;
    loop {
        let res = cursor.next().unwrap();
        let IOResult::Done(()) = res else {
            panic!("unexpected next result {res:?}");
        };
        if !cursor.has_record() {
            break;
        }
        count += 1;
        let row = cursor.read_mvcc_current_row().unwrap().unwrap();
        assert_eq!(row.id.row_id.to_int_or_panic(), count);
    }

    // Should have found 5 rows
    assert_eq!(count, 5);

    // After the last row, is_empty should return true
    let res = cursor.next().unwrap();
    assert!(matches!(res, IOResult::Done(())));
    assert!(!cursor.has_record());
    assert!(cursor.is_empty());
}

/// What this test checks: a cursor that forgets its position gives no row and no rowid, and a
/// rewind positions it again.
/// Why this matters: OpenRead uses an open cursor again for the next run of a subquery, and a
/// read before the next seek must not see the row of the last run.
#[test]
fn test_lazy_cursor_clear_position() {
    let (db, tx_id, table_id, btree_root_page) = setup_lazy_db(&[1, 2, 3, 4, 5]);

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            btree_root_page,
            1,
        )),
        CursorMark::TransactionDefault,
    )
    .unwrap();

    let res = cursor
        .seek(
            crate::types::SeekKey::TableRowId(3),
            crate::types::SeekOp::GE { eq_only: true },
        )
        .unwrap();
    assert!(matches!(res, IOResult::Done(_)));
    assert!(matches!(cursor.rowid().unwrap(), IOResult::Done(Some(3))));

    cursor.clear_position();

    assert!(!cursor.has_record());
    assert!(matches!(cursor.rowid().unwrap(), IOResult::Done(None)));
    assert!(matches!(cursor.record().unwrap(), IOResult::Done(None)));
    let res = cursor.rewind().unwrap();
    assert!(matches!(res, IOResult::Done(())));
    assert!(matches!(cursor.rowid().unwrap(), IOResult::Done(Some(1))));
}

/// What this test checks: Cursor traversal and seek operations honor MVCC visibility and key ordering under updates/deletes.
/// Why this matters: Read-path correctness is critical: wrong cursor semantics directly surface as wrong query answers.
#[test]
fn test_lazy_scan_cursor_with_gaps() {
    let (db, tx_id, table_id, btree_root_page) = setup_lazy_db(&[5, 10, 15, 20, 30]);

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            btree_root_page,
            1,
        )),
        CursorMark::TransactionDefault,
    )
    .unwrap();

    // Check first row
    let res = cursor.next().unwrap();
    assert!(matches!(res, IOResult::Done(())));
    assert!(cursor.has_record());
    assert!(!cursor.is_empty());
    let row = cursor.read_mvcc_current_row().unwrap().unwrap();
    assert_eq!(row.id.row_id.to_int_or_panic(), 5);

    // Test moving forward and checking IDs
    let expected_ids = [5, 10, 15, 20, 30];
    let mut index = 0;

    let IOResult::Done(rowid) = cursor.rowid().unwrap() else {
        unreachable!();
    };
    let rowid = rowid.unwrap();
    assert_eq!(rowid, expected_ids[index]);

    loop {
        let res = cursor.next().unwrap();
        let IOResult::Done(()) = res else {
            panic!("unexpected next result {res:?}");
        };
        if !cursor.has_record() {
            break;
        }
        index += 1;
        if index < expected_ids.len() {
            let IOResult::Done(rowid) = cursor.rowid().unwrap() else {
                unreachable!();
            };
            let rowid = rowid.unwrap();
            assert_eq!(rowid, expected_ids[index]);
        }
    }

    // Should have found all 5 rows
    assert_eq!(index, expected_ids.len() - 1);
}

/// What this test checks: Cursor traversal and seek operations honor MVCC visibility and key ordering under updates/deletes.
/// Why this matters: Read-path correctness is critical: wrong cursor semantics directly surface as wrong query answers.
#[test]
fn test_cursor_basic() {
    let (db, tx_id, table_id, btree_root_page) = setup_lazy_db(&[1, 2, 3, 4, 5]);

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            btree_root_page,
            1,
        )),
        CursorMark::TransactionDefault,
    )
    .unwrap();

    let _ = cursor.next().unwrap();

    // Check first row
    assert!(!cursor.is_empty());
    let row = cursor.read_mvcc_current_row().unwrap().unwrap();
    assert_eq!(row.id.row_id.to_int_or_panic(), 1);

    // Iterate through all rows
    let mut count = 1;
    loop {
        let res = cursor.next().unwrap();
        let IOResult::Done(()) = res else {
            panic!("unexpected next result {res:?}");
        };
        if !cursor.has_record() {
            break;
        }
        count += 1;
        let row = cursor.read_mvcc_current_row().unwrap().unwrap();
        assert_eq!(row.id.row_id.to_int_or_panic(), count);
    }

    // Should have found 5 rows
    assert_eq!(count, 5);

    // After the last row, is_empty should return true
    let res = cursor.next().unwrap();
    assert!(matches!(res, IOResult::Done(())));
    assert!(!cursor.has_record());
    assert!(cursor.is_empty());
}

/// What this test checks: prev() after an exists() that did not find the key moves the cursor
/// to the last visible row and then backwards through the table, as after last().
/// Why this matters: exists() leaves the cursor at End with no peek values, and prev() from that
/// position used to call last() while its own state was set, which failed an assertion.
#[test]
fn test_prev_after_failed_exists_does_not_panic() {
    let (db, tx_id, table_id, btree_root_page) = setup_lazy_db(&[1, 2, 3, 4]);
    // The last row is not visible to this transaction, so prev() must skip it.
    assert!(db
        .mvcc_store
        .delete(tx_id, RowID::new(table_id, RowKey::Int(4)))
        .unwrap());
    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            btree_root_page,
            1,
        )),
        CursorMark::TransactionDefault,
    )
    .unwrap();

    let found = cursor.exists(&Value::from_i64(99)).unwrap();
    assert!(matches!(found, IOResult::Done(false)));

    let mut rowids = Vec::new();
    loop {
        let res = cursor.prev().unwrap();
        assert!(matches!(res, IOResult::Done(())));
        if !cursor.has_record() {
            break;
        }
        let IOResult::Done(Some(rowid)) = cursor.rowid().unwrap() else {
            panic!("cursor has a record but no rowid");
        };
        rowids.push(rowid);
    }
    assert_eq!(rowids, vec![3, 2, 1]);
}

/// Commits a table with `keys`, then begins a transaction that records the
/// reads of its foreign key cursors, as a BEGIN CONCURRENT transaction does.
fn setup_recording_db(keys: &[i64]) -> (MvccTestDb, u64, MVTableId) {
    let (db, plain_tx_id, table_id, _) = setup_lazy_db(keys);
    let pager = db.conn.pager.load().clone();
    db.mvcc_store
        .rollback_tx(plain_tx_id, pager.clone(), db.conn.as_ref(), 0);
    let tx_id = db
        .mvcc_store
        .begin_tx_with_schema_generation_and_checkpoint_read_guard(
            pager,
            None,
            CheckpointReadLockState::NotHeld,
            false,
            ReadTracking::MarkedOnly,
        )
        .unwrap();

    (db, tx_id, table_id)
}

/// A table cursor that records its reads.
fn recording_table_cursor(
    db: &MvccTestDb,
    tx_id: u64,
    table_id: MVTableId,
) -> MvccLazyCursor<MvccClock, crate::alloc::DynAllocator> {
    MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            -i64::from(table_id),
            1,
        )),
        CursorMark::Check(read_set::CommitCheck::AnyChange),
    )
    .unwrap()
}

/// A read range of rowids: its lower and upper bound.
type IntRange = (Bound<i64>, Bound<i64>);

/// The ranges that the closed cursors of `tx_id` recorded for `table_id`, as
/// integer bounds, and whether they are the whole table.
fn recorded_int_ranges(db: &MvccTestDb, tx_id: u64, table_id: MVTableId) -> (Vec<IntRange>, bool) {
    let shared = db.mvcc_store.tx_shared_state(tx_id).unwrap();
    let read_set = shared.read_set.lock();
    let (ranges, whole_table, recording_cursors) = read_set
        .table_ranges(table_id, read_set::CommitCheck::AnyChange)
        .unwrap();
    assert_eq!(recording_cursors, 0, "a cursor is still open");
    let int = |bound: &Bound<RowKey>| bound.as_ref().map(RowKey::to_int_or_panic);
    let ranges = ranges
        .iter()
        .map(|range| (int(&range.lo), int(&range.hi)))
        .collect();

    (ranges, whole_table)
}

fn step_n(cursor: &mut impl CursorTrait, dir: IterationDirection, n: usize) {
    for _ in 0..n {
        let res = match dir {
            IterationDirection::Forwards => cursor.next(),
            IterationDirection::Backwards => cursor.prev(),
        };
        assert!(matches!(res.unwrap(), IOResult::Done(())));
    }
}

fn current_rowid(cursor: &mut impl CursorTrait) -> Option<i64> {
    let IOResult::Done(rowid) = cursor.rowid().unwrap() else {
        panic!("rowid needs no IO for an MvStore row");
    };

    rowid
}

/// A forward seek records one range from the seek key to the row where the
/// cursor stops, and the steps in between record nothing.
#[test]
fn test_read_range_of_forward_seek_ends_at_last_row() {
    let (db, tx_id, table_id) = setup_recording_db(&(1..=12).collect::<Vec<_>>());
    let mut cursor = recording_table_cursor(&db, tx_id, table_id);
    let found = cursor
        .seek(SeekKey::TableRowId(5), SeekOp::GE { eq_only: false })
        .unwrap();
    assert!(matches!(found, IOResult::Done(SeekResult::Found)));
    step_n(&mut cursor, IterationDirection::Forwards, 4);
    assert_eq!(current_rowid(&mut cursor), Some(9));
    drop(cursor);
    assert_eq!(
        recorded_int_ranges(&db, tx_id, table_id),
        (vec![(Bound::Included(5), Bound::Included(9))], false)
    );
}

/// A backward walk records its range with the low key first.
#[test]
fn test_read_range_of_backward_seek_is_ordered_by_key() {
    let (db, tx_id, table_id) = setup_recording_db(&(1..=12).collect::<Vec<_>>());
    let mut cursor = recording_table_cursor(&db, tx_id, table_id);
    let found = cursor
        .seek(SeekKey::TableRowId(9), SeekOp::LE { eq_only: false })
        .unwrap();
    assert!(matches!(found, IOResult::Done(SeekResult::Found)));
    step_n(&mut cursor, IterationDirection::Backwards, 4);
    assert_eq!(current_rowid(&mut cursor), Some(5));
    drop(cursor);
    assert_eq!(
        recorded_int_ranges(&db, tx_id, table_id),
        (vec![(Bound::Included(5), Bound::Included(9))], false)
    );
}

/// An equality seek that finds no row records the point of its key.
#[test]
fn test_read_range_of_missed_equality_seek_is_its_key() {
    let (db, tx_id, table_id) = setup_recording_db(&[1, 2, 3, 4, 5, 6, 8, 9]);
    let mut cursor = recording_table_cursor(&db, tx_id, table_id);
    let found = cursor
        .seek(SeekKey::TableRowId(7), SeekOp::GE { eq_only: true })
        .unwrap();
    assert!(matches!(found, IOResult::Done(SeekResult::NotFound)));
    drop(cursor);
    assert_eq!(
        recorded_int_ranges(&db, tx_id, table_id),
        (vec![(Bound::Included(7), Bound::Included(7))], false)
    );
}

/// A rewind and a walk to the end record the whole key space of the table.
#[test]
fn test_read_range_of_full_scan_is_the_whole_table() {
    let (db, tx_id, table_id) = setup_recording_db(&[1, 2, 3]);
    let mut cursor = recording_table_cursor(&db, tx_id, table_id);
    assert!(matches!(cursor.rewind().unwrap(), IOResult::Done(())));
    step_n(&mut cursor, IterationDirection::Forwards, 3);
    assert!(!cursor.has_record());
    drop(cursor);
    assert_eq!(recorded_int_ranges(&db, tx_id, table_id), (vec![], true));
}

/// A walk that turns ends its range where it turns and starts a range there in
/// the other direction.
#[test]
fn test_read_range_ends_where_walk_turns() {
    let (db, tx_id, table_id) = setup_recording_db(&(1..=12).collect::<Vec<_>>());
    let mut cursor = recording_table_cursor(&db, tx_id, table_id);
    let found = cursor
        .seek(SeekKey::TableRowId(5), SeekOp::GE { eq_only: false })
        .unwrap();
    assert!(matches!(found, IOResult::Done(SeekResult::Found)));
    step_n(&mut cursor, IterationDirection::Forwards, 1);
    step_n(&mut cursor, IterationDirection::Backwards, 2);
    assert_eq!(current_rowid(&mut cursor), Some(4));
    drop(cursor);
    assert_eq!(
        recorded_int_ranges(&db, tx_id, table_id),
        (
            vec![
                (Bound::Included(5), Bound::Included(6)),
                (Bound::Included(4), Bound::Included(6)),
            ],
            false
        )
    );
}

/// An equality seek to the current row keeps the walk of the cursor. The range
/// covers the keys that the walk reads after the seek, also when the walk goes
/// against the direction of the seek.
#[test]
fn test_read_range_follows_walk_against_seek_to_current_row() {
    let (db, tx_id, table_id) = setup_recording_db(&[1, 3, 5]);
    let mut cursor = recording_table_cursor(&db, tx_id, table_id);
    step_n(&mut cursor, IterationDirection::Forwards, 2);
    let found = cursor
        .seek(SeekKey::TableRowId(3), SeekOp::LE { eq_only: true })
        .unwrap();
    assert!(matches!(found, IOResult::Done(SeekResult::Found)));
    step_n(&mut cursor, IterationDirection::Forwards, 2);
    assert!(!cursor.has_record());
    drop(cursor);
    assert_eq!(recorded_int_ranges(&db, tx_id, table_id), (vec![], true));
}

/// When COMMIT accepts a transaction, a change that another transaction
/// committed after the snapshot changes no answer that a cursor gave. The cases
/// are random: the key that changes, the moves and writes of the cursor, and
/// which rows are in the B-tree, in the MvStore, or deleted. The case number is
/// the seed of the case.
#[test]
fn test_accepted_commit_has_answers_that_still_hold() {
    let (mut accepted, mut refused) = (0, 0);

    for seed in 0..1500 {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let kind = if rng.random_bool(0.5) {
            WalkedTree::Table
        } else {
            WalkedTree::Index
        };
        let mut some_keys =
            |odds| -> Vec<i64> { WALKED_KEYS.filter(|_| rng.random_bool(odds)).collect() };
        let stored = some_keys(0.4);
        let mut changes = some_keys(0.3);
        let moves: Vec<_> = (0..rng.random_range(1..8))
            .map(|_| CursorMove::random(&mut rng))
            .collect();
        let changed_key = rng.random_range(WALKED_KEYS);
        let case = format!("seed {seed}: {kind:?}, B-tree {stored:?}, changes {changes:?}, {moves:?}, then change {changed_key}");

        let db = WalkedDb::new(kind, &stored, &changes);
        let (conn, tx_id) = db.begin();
        let answers = db.walk(&conn, tx_id, &moves);

        match db.change_key(changed_key) {
            Ok(()) => {}
            // Both transactions wrote the same key.
            Err(LimboError::WriteWriteConflict) => continue,
            Err(error) => panic!("{case}: {error}"),
        }

        // COMMIT checks the reads only of a transaction that wrote.
        let row = generate_simple_string_row(db.other_table_id, 1, "written");
        db.db.mvcc_store.insert(tx_id, row).unwrap();

        match commit_tx(db.db.mvcc_store.clone(), &conn, tx_id) {
            Ok(()) => accepted += 1,
            Err(LimboError::ReadWriteConflict { .. }) => {
                refused += 1;
                continue;
            }
            // Both transactions wrote the same key.
            Err(LimboError::WriteWriteConflict) => continue,
            Err(error) => panic!("{case}: {error}"),
        }

        changes.push(changed_key);
        let changed_db = WalkedDb::new(kind, &stored, &changes);
        let (conn, tx_id) = changed_db.begin();
        assert_eq!(changed_db.walk(&conn, tx_id, &moves), answers, "{case}");
    }

    assert!(
        accepted > 300 && refused > 300,
        "the cases must reach both outcomes: {accepted} accepted, {refused} refused"
    );
}

/// An equality seek that lands on the already-loaded unique row still enforces
/// `keep_eq_bound` on the following step (including tightening an earlier kept
/// prefix bound and recording a UNIQUE prefix range), while an unkept in-place
/// seek (such as `IdxDelete`) preserves an outer kept prefix bound.
#[test]
fn test_kept_eq_bound_holds_when_seek_stays_on_current_row() {
    for (stored, changes) in [(&[3, 7][..], &[4][..]), (&[4][..], &[3, 7][..])] {
        for kind in [WalkedTree::Table, WalkedTree::Index] {
            let db = WalkedDb::new(kind, stored, changes);
            let (conn, tx_id) = db.begin();
            assert_eq!(
                db.walk(
                    &conn,
                    tx_id,
                    &[
                        CursorMove::Rewind,
                        CursorMove::Seek {
                            key: 3,
                            op: SeekOp::GE { eq_only: true },
                            prefix: false,
                            keep_bound: true,
                        },
                        CursorMove::Next,
                    ],
                ),
                vec![
                    (None, Some(3)),
                    (Some(SeekResult::Found), Some(3)),
                    (None, None),
                ],
                "{kind:?}, stored {stored:?}"
            );

            assert_eq!(
                db.walk(
                    &conn,
                    tx_id,
                    &[
                        CursorMove::Rewind,
                        CursorMove::Next,
                        CursorMove::Seek {
                            key: 4,
                            op: SeekOp::LE { eq_only: true },
                            prefix: false,
                            keep_bound: true,
                        },
                        CursorMove::Prev,
                    ],
                ),
                vec![
                    (None, Some(3)),
                    (None, Some(4)),
                    (Some(SeekResult::Found), Some(4)),
                    (None, None),
                ],
                "{kind:?}, stored {stored:?}"
            );

            assert_eq!(
                db.walk(
                    &conn,
                    tx_id,
                    &[
                        CursorMove::Last,
                        CursorMove::Seek {
                            key: 7,
                            op: SeekOp::LE { eq_only: true },
                            prefix: false,
                            keep_bound: true,
                        },
                        CursorMove::Prev,
                    ],
                ),
                vec![
                    (None, Some(7)),
                    (Some(SeekResult::Found), Some(7)),
                    (None, None),
                ],
                "{kind:?}, stored {stored:?}"
            );
        }

        // Index keys 3 -> (1, 3), 4 -> (1, 4), 7 -> (2, 7).
        let index_db = WalkedDb::new(WalkedTree::Index, stored, changes);
        let (conn, tx_id) = index_db.begin();
        // A kept full-key in-place seek tightens a prior kept prefix bound (1).
        assert_eq!(
            index_db.walk(
                &conn,
                tx_id,
                &[
                    CursorMove::Seek {
                        key: 3,
                        op: SeekOp::GE { eq_only: true },
                        prefix: true,
                        keep_bound: true,
                    },
                    CursorMove::Seek {
                        key: 3,
                        op: SeekOp::GE { eq_only: true },
                        prefix: false,
                        keep_bound: true,
                    },
                    CursorMove::Next,
                ],
            ),
            vec![
                (Some(SeekResult::Found), Some(3)),
                (Some(SeekResult::Found), Some(3)),
                (None, None),
            ],
        );

        // An unkept full-key in-place seek (such as IdxDelete) keeps the outer
        // prefix bound (1) intact, stopping before (2, 7).
        assert_eq!(
            index_db.walk(
                &conn,
                tx_id,
                &[
                    CursorMove::Seek {
                        key: 3,
                        op: SeekOp::GE { eq_only: true },
                        prefix: true,
                        keep_bound: true,
                    },
                    CursorMove::Seek {
                        key: 3,
                        op: SeekOp::GE { eq_only: true },
                        prefix: false,
                        keep_bound: false,
                    },
                    CursorMove::Next,
                    CursorMove::Next,
                ],
            ),
            vec![
                (Some(SeekResult::Found), Some(3)),
                (Some(SeekResult::Found), Some(3)),
                (None, Some(4)),
                (None, None),
            ],
        );
    }

    // A kept prefix seek on a UNIQUE index that stays on the current row must
    // record the prefix [3, 3], not [3, (3, 1)].
    let db = MvccTestDb::new();
    let index_id = new_uncheckpointed_table_id(&db);
    let unique_info = Arc::new(
        IndexInfo::new(
            std::array::from_fn::<_, 2, _>(|_| crate::types::KeyInfo {
                sort_order: crate::ast::SortOrder::Asc,
                collation: CollationSeq::BINARY,
                nulls_order: None,
            }),
            true,
            2,
            true,
        )
        .unwrap(),
    );
    let pager = db.conn.pager.load().clone();
    let writer = db.mvcc_store.begin_tx(pager.clone()).unwrap();

    for key in [[3, 1], [4, 1]] {
        let values: Vec<Value> = key.iter().map(|v| Value::from_i64(*v)).collect();
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
        let sortable = Arc::new(
            SortableIndexKey::new_from_payload_in(
                record.get_payload(),
                unique_info.clone(),
                crate::alloc::TursoAllocator,
            )
            .unwrap(),
        );

        let row = Row::new_index_row(RowID::new(index_id, RowKey::Record(sortable)));
        db.mvcc_store
            .insert_to_table_or_index(writer, row, Some(index_id))
            .unwrap();
    }

    commit_tx(db.mvcc_store.clone(), &db.conn, writer).unwrap();

    let tx_id = db
        .mvcc_store
        .begin_tx_with_schema_generation_and_checkpoint_read_guard(
            pager.clone(),
            None,
            CheckpointReadLockState::NotHeld,
            false,
            ReadTracking::MarkedOnly,
        )
        .unwrap();

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(index_id),
        MvccCursorType::Index(unique_info),
        Box::new(BTreeCursor::new(pager.clone(), -i64::from(index_id), 2)),
        CursorMark::Check(read_set::CommitCheck::AnyChange),
    )
    .unwrap();
    pager.io.block(|| cursor.rewind()).unwrap();
    let prefix = ImmutableRecord::from_values(&[Value::from_i64(3)], 1).unwrap();
    let found = pager
        .io
        .block(|| {
            cursor.seek(
                SeekKey::IndexKey(prefix.as_record_ref()),
                SeekOp::GE { eq_only: true },
            )
        })
        .unwrap();
    assert_eq!(found, SeekResult::Found);
    cursor.keep_eq_bound();
    step_n(&mut cursor, IterationDirection::Forwards, 1);
    assert!(!cursor.has_record());
    drop(cursor);

    let shared = db.mvcc_store.tx_shared_state(tx_id).unwrap();
    let read_set = shared.read_set.lock();
    let (ranges, whole_table, _) = read_set
        .table_ranges(index_id, read_set::CommitCheck::AnyChange)
        .unwrap();
    assert!(!whole_table);
    let values = |bound: &Bound<RowKey>| match bound {
        Bound::Included(RowKey::Record(key)) => key
            .key
            .get_values_owned()
            .unwrap()
            .iter()
            .map(|value| value.as_int().unwrap())
            .collect::<Vec<i64>>(),
        Bound::Unbounded => vec![],
        other => panic!("unexpected bound: {other:?}"),
    };

    let ranges: Vec<_> = ranges
        .iter()
        .map(|range| (values(&range.lo), values(&range.hi)))
        .collect();
    // `[Unbounded, (3, 1)]` from `Rewind` joins `[(3), (3)]` into
    // `[Unbounded, (3)]`, widening the upper bound from `(3, 1)` to the full
    // `(3)` prefix.
    assert_eq!(ranges, vec![(vec![], vec![3])]);
}

/// Stepping from the opposite edge after a missed equality probe closes the
/// probe's `[key, key]` read range before dropping `eq_bound`, rather than
/// widening the missed probe to `[key, Unbounded]`.
#[test]
fn test_step_from_missed_eq_probe_closes_probed_key_range_before_edge_walk() {
    let (db, tx_id, table_id) = setup_recording_db(&[1, 5, 9]);
    let mut cursor = recording_table_cursor(&db, tx_id, table_id);
    let missed = cursor
        .seek(SeekKey::TableRowId(3), SeekOp::GE { eq_only: true })
        .unwrap();
    assert!(matches!(missed, IOResult::Done(SeekResult::NotFound)));
    step_n(&mut cursor, IterationDirection::Backwards, 1);
    assert!(matches!(cursor.rowid().unwrap(), IOResult::Done(Some(9))));
    drop(cursor);

    assert_eq!(
        recorded_int_ranges(&db, tx_id, table_id),
        (
            vec![
                (Bound::Included(3), Bound::Included(3)),
                (Bound::Included(9), Bound::Unbounded),
            ],
            false,
        )
    );
}

/// The keys that the rows, the moves and the changes of a case use.
const WALKED_KEYS: std::ops::RangeInclusive<i64> = 0..=10;

#[derive(Debug, Clone, Copy)]
enum WalkedTree {
    Table,
    /// An index on (rowid / 3), so that a prefix of a key matches many rows.
    Index,
}

#[derive(Debug, Clone, Copy)]
enum CursorMove {
    Seek {
        key: i64,
        op: SeekOp,
        /// Seek an index with the first column only.
        prefix: bool,
        /// Keep the bound of an equality seek, as the VDBE does.
        keep_bound: bool,
    },
    Exists(i64),
    Next,
    Prev,
    Rewind,
    Last,
    Insert(i64),
    /// Delete the current row, if there is one.
    Delete,
}

impl CursorMove {
    fn random(rng: &mut ChaCha8Rng) -> Self {
        let key = rng.random_range(WALKED_KEYS);

        match rng.random_range(0..16) {
            0..=5 => Self::Seek {
                key,
                op: [
                    SeekOp::GE { eq_only: true },
                    SeekOp::LE { eq_only: true },
                    SeekOp::GE { eq_only: false },
                    SeekOp::LE { eq_only: false },
                    SeekOp::GT,
                    SeekOp::LT,
                ][rng.random_range(0..6)],
                prefix: rng.random_bool(0.5),
                keep_bound: rng.random_bool(0.5),
            },
            6 => Self::Exists(key),
            7..=9 => Self::Next,
            10..=11 => Self::Prev,
            12 => Self::Rewind,
            13 => Self::Last,
            14 => Self::Insert(key),
            _ => Self::Delete,
        }
    }
}

/// A database with one table or index that has rows in its B-tree.
struct WalkedDb {
    db: MvccTestDb,
    kind: WalkedTree,
    index: Index,
    root_page: i64,
    /// A table that no cursor reads.
    other_table_id: MVTableId,
}

impl WalkedDb {
    /// Writes a row to the B-tree for each key in `stored`. Then changes each
    /// key in `changes` in its own transaction, as [`Self::change_key`] does.
    fn new(kind: WalkedTree, stored: &[i64], changes: &[i64]) -> Self {
        let db = MvccTestDb::new();
        let index = Index {
            name: Ident::internal("walked".to_string()),
            table_name: "t".to_string(),
            root_page: 0,
            columns: IndexColumn::new_many(vec!["third"]),
            unique: false,
            ephemeral: false,
            has_rowid: true,
            where_clause: None,
            prefilter: None,
            index_method: None,
            on_conflict: None,
            constraint: None,
            bound: None,
        };
        let pager = db.conn.pager.load().clone();
        let io = pager.io.clone();
        pager.begin_read_tx().unwrap();
        io.block(|| pager.begin_write_tx(crate::storage::wal::WalAutoActions::all_enabled()))
            .unwrap();
        let flags = match kind {
            WalkedTree::Table => crate::storage::pager::CreateBTreeFlags::new_table(),
            WalkedTree::Index => crate::storage::pager::CreateBTreeFlags::new_index(),
        };
        let root_page = i64::from(io.block(|| pager.btree_create(&flags)).unwrap());
        let table_id = new_uncheckpointed_table_id(&db);
        let other_table_id = new_uncheckpointed_table_id(&db);
        let walked = Self {
            db,
            kind,
            index,
            root_page,
            other_table_id,
        };
        let mut btree = walked.btree_cursor(&walked.db.conn);

        for key in stored {
            // A B-tree cursor inserts at its position.
            let op = SeekOp::GE { eq_only: true };
            walked.seek(&mut *btree, &io, *key, op, false);
            walked.insert(&mut *btree, &io, *key).unwrap();
        }

        io.block(|| pager.commit_tx(&walked.db.conn, walked.db.conn.get_sync_mode(), true))
            .unwrap();
        walked
            .db
            .mvcc_store
            .insert_table_id_to_rootpage(table_id, Some(root_page as u64));

        for key in changes {
            walked.change_key(*key).unwrap();
        }

        walked
    }

    /// Begins a transaction that records its reads, on its own connection.
    fn begin(&self) -> (Arc<Connection>, TxID) {
        let conn = self
            .db
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let tx_id = self
            .db
            .mvcc_store
            .begin_tx_with_schema_generation_and_checkpoint_read_guard(
                conn.pager.load().clone(),
                None,
                CheckpointReadLockState::NotHeld,
                false,
                ReadTracking::MarkedOnly,
            )
            .unwrap();

        (conn, tx_id)
    }

    /// Makes `moves` with a new cursor. Returns the result and the current row
    /// after each move.
    fn walk(
        &self,
        conn: &Arc<Connection>,
        tx_id: TxID,
        moves: &[CursorMove],
    ) -> Vec<(Option<SeekResult>, Option<i64>)> {
        let io = conn.pager.load().io.clone();
        let mut cursor = self.cursor(conn, tx_id);

        moves
            .iter()
            .map(|cursor_move| {
                let result = match *cursor_move {
                    CursorMove::Seek {
                        key,
                        op,
                        prefix,
                        keep_bound,
                    } => {
                        let result = self.seek(&mut cursor, &io, key, op, prefix);

                        if op.eq_only() && keep_bound {
                            cursor.keep_eq_bound();
                        }

                        Some(result)
                    }
                    CursorMove::Exists(key) => Some(match self.kind {
                        WalkedTree::Table => {
                            if io.block(|| cursor.exists(&Value::from_i64(key))).unwrap() {
                                SeekResult::Found
                            } else {
                                SeekResult::NotFound
                            }
                        }
                        // Only a table cursor has an existence probe.
                        WalkedTree::Index => {
                            let op = SeekOp::GE { eq_only: true };
                            self.seek(&mut cursor, &io, key, op, false)
                        }
                    }),
                    CursorMove::Next => {
                        io.block(|| cursor.next()).unwrap();
                        None
                    }
                    CursorMove::Prev => {
                        io.block(|| cursor.prev()).unwrap();
                        None
                    }
                    CursorMove::Rewind => {
                        io.block(|| cursor.rewind()).unwrap();
                        None
                    }
                    CursorMove::Last => {
                        io.block(|| cursor.last()).unwrap();
                        None
                    }
                    CursorMove::Insert(key) => {
                        self.insert(&mut cursor, &io, key).unwrap();
                        None
                    }
                    CursorMove::Delete => {
                        if cursor.has_record() {
                            io.block(|| cursor.delete()).unwrap();
                        }

                        None
                    }
                };
                let current_row = if cursor.has_record() {
                    io.block(|| cursor.rowid()).unwrap()
                } else {
                    None
                };

                (result, current_row)
            })
            .collect()
    }

    /// Commits a transaction that deletes the row `key`, or inserts it if it
    /// does not exist.
    fn change_key(&self, key: i64) -> Result<()> {
        let (conn, tx_id) = self.begin();
        let io = conn.pager.load().io.clone();
        let mut cursor = self.cursor(&conn, tx_id);
        let op = SeekOp::GE { eq_only: true };

        match self.seek(&mut cursor, &io, key, op, false) {
            SeekResult::Found => io.block(|| cursor.delete())?,
            _ => self.insert(&mut cursor, &io, key)?,
        }

        drop(cursor);
        commit_tx(self.db.mvcc_store.clone(), &conn, tx_id)
    }

    fn cursor(
        &self,
        conn: &Arc<Connection>,
        tx_id: TxID,
    ) -> MvccLazyCursor<MvccClock, crate::alloc::DynAllocator> {
        let mvcc_store = self.db.mvcc_store.clone();
        let btree = self.btree_cursor(conn);
        let mark = CursorMark::Check(read_set::CommitCheck::AnyChange);

        match self.kind {
            WalkedTree::Table => MvccLazyCursor::new(
                mvcc_store,
                conn,
                tx_id,
                self.root_page,
                MvccCursorType::Table,
                btree,
                mark,
            ),
            WalkedTree::Index => MvccLazyCursor::new_on_index(
                mvcc_store,
                conn,
                tx_id,
                self.root_page,
                &self.index,
                btree,
                mark,
            ),
        }
        .unwrap()
    }

    fn btree_cursor(&self, conn: &Arc<Connection>) -> Box<BTreeCursor> {
        let pager = conn.pager.load().clone();

        Box::new(match self.kind {
            WalkedTree::Table => BTreeCursor::new_table(pager, self.root_page, 1),
            WalkedTree::Index => {
                BTreeCursor::new_index(pager, self.root_page, &self.index, 2).unwrap()
            }
        })
    }

    fn seek(
        &self,
        cursor: &mut impl CursorTrait,
        io: &Arc<dyn IO>,
        key: i64,
        op: SeekOp,
        prefix: bool,
    ) -> SeekResult {
        let index_key = self.record(key, if prefix { 1 } else { 2 });

        io.block(|| {
            let seek_key = match self.kind {
                WalkedTree::Table => SeekKey::TableRowId(key),
                WalkedTree::Index => SeekKey::IndexKey(index_key.as_record_ref()),
            };

            cursor.seek(seek_key, op)
        })
        .unwrap()
    }

    fn insert(&self, cursor: &mut impl CursorTrait, io: &Arc<dyn IO>, key: i64) -> Result<()> {
        let record = self.record(key, 2);

        io.block(|| {
            cursor.insert(&match self.kind {
                WalkedTree::Table => BTreeKey::new_table_rowid(key, Some(&record)),
                WalkedTree::Index => BTreeKey::new_index_key(record.as_record_ref()),
            })
        })
    }

    /// The first `columns` values of the index entry of the row `key`.
    fn record(&self, key: i64, columns: usize) -> ImmutableRecord {
        let values = [Value::from_i64(key / 3), Value::from_i64(key)];

        ImmutableRecord::from_values(&values[..columns], columns).unwrap()
    }
}

/// The read set of a transaction that ended has no range, although its shared
/// state is still in use, and a cursor that closes after the end adds none.
#[test]
fn test_read_set_is_freed_when_its_transaction_ends() {
    let (db, tx_id, table_id) = setup_recording_db(&[1, 2, 3]);
    let probe = |key| {
        let mut cursor = recording_table_cursor(&db, tx_id, table_id);
        let found = cursor
            .seek(SeekKey::TableRowId(key), SeekOp::GE { eq_only: true })
            .unwrap();
        assert!(matches!(found, IOResult::Done(SeekResult::Found)));
        cursor
    };
    drop(probe(1));
    let open_cursor = probe(3);
    let shared = db.mvcc_store.tx_shared_state(tx_id).unwrap();
    let ranges = || {
        shared
            .read_set
            .lock()
            .table_ranges(table_id, read_set::CommitCheck::AnyChange)
            .map(|(ranges, _, recording_cursors)| (ranges.len(), recording_cursors))
    };
    assert_eq!(ranges(), Some((1, 1)));

    db.mvcc_store
        .rollback_tx(tx_id, db.conn.pager.load().clone(), db.conn.as_ref(), 0);
    assert_eq!(ranges(), Some((0, 1)));

    drop(open_cursor);
    assert_eq!(ranges(), Some((0, 0)));
}

/// The transaction keeps each probed key once, also keys that follow each
/// other. A cursor with more than `MAX_RANGES_PER_CURSOR` ranges moves them to
/// its transaction, and no number of probed keys makes the transaction read the
/// whole table.
#[test]
fn test_probed_keys_do_not_join_or_widen() {
    let (db, tx_id, table_id) = setup_recording_db(&(1..=12).collect::<Vec<_>>());

    for keys in [&[2, 3, 4, 8][..], &[8]] {
        let mut cursor = recording_table_cursor(&db, tx_id, table_id);

        for key in keys {
            let found = cursor
                .seek(SeekKey::TableRowId(*key), SeekOp::GE { eq_only: true })
                .unwrap();
            assert!(matches!(found, IOResult::Done(SeekResult::Found)));
        }
    }

    let probed = [2, 3, 4, 8].map(|key| (Bound::Included(key), Bound::Included(key)));
    assert_eq!(
        recorded_int_ranges(&db, tx_id, table_id),
        (probed.to_vec(), false)
    );

    let probes = 2 * read_set::MAX_RANGES_PER_TABLE as i64;

    // The second cursor probes the same keys again, which adds nothing.
    for _ in 0..2 {
        let mut cursor = recording_table_cursor(&db, tx_id, table_id);

        for i in 0..probes {
            let found = cursor
                .seek(
                    SeekKey::TableRowId(1000 + 2 * i),
                    SeekOp::GE { eq_only: true },
                )
                .unwrap();
            assert!(matches!(found, IOResult::Done(SeekResult::NotFound)));
        }
    }

    let (ranges, whole_table) = recorded_int_ranges(&db, tx_id, table_id);
    assert!(!whole_table);
    assert_eq!(ranges.len(), probed.len() + probes as usize);
}

/// The transaction keeps up to `MAX_RANGES_PER_TABLE` ranges of more than one
/// key that do not join. Past that number, it reads the whole table.
#[test]
fn test_read_ranges_of_many_walks_widen_to_whole_table() {
    let walks = read_set::MAX_RANGES_PER_TABLE as i64;
    let (db, tx_id, table_id) = setup_recording_db(&(1..=3 * (walks + 1)).collect::<Vec<_>>());
    // Walk `i` reads the keys 3i+1 and 3i+2. The key 3i+3 is between two walks.
    let walk = |i: i64| {
        let mut cursor = recording_table_cursor(&db, tx_id, table_id);
        let found = cursor
            .seek(
                SeekKey::TableRowId(3 * i + 1),
                SeekOp::GE { eq_only: false },
            )
            .unwrap();
        assert!(matches!(found, IOResult::Done(SeekResult::Found)));
        step_n(&mut cursor, IterationDirection::Forwards, 1);
    };
    (0..walks).for_each(walk);
    let (ranges, whole_table) = recorded_int_ranges(&db, tx_id, table_id);
    assert!(!whole_table);
    assert_eq!(ranges.len(), walks as usize);

    walk(walks);
    assert_eq!(recorded_int_ranges(&db, tx_id, table_id), (vec![], true));
}

/// An equality seek with a prefix of an index key records the prefix at both
/// ends, so the range covers each entry with that prefix.
#[test]
fn test_read_range_of_index_prefix_seek_is_the_prefix() {
    let db = MvccTestDb::new();
    let index_id = new_uncheckpointed_table_id(&db);
    let index_info = Arc::new(
        IndexInfo::new(
            std::array::from_fn::<_, 2, _>(|_| crate::types::KeyInfo {
                sort_order: crate::ast::SortOrder::Asc,
                collation: CollationSeq::BINARY,
                nulls_order: None,
            }),
            true,
            2,
            false,
        )
        .unwrap(),
    );
    let index_key = |values: &[i64]| {
        let values: Vec<Value> = values.iter().map(|v| Value::from_i64(*v)).collect();
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();

        Arc::new(
            SortableIndexKey::new_from_payload_in(
                record.get_payload(),
                index_info.clone(),
                crate::alloc::TursoAllocator,
            )
            .unwrap(),
        )
    };
    let pager = db.conn.pager.load().clone();
    let writer = db.mvcc_store.begin_tx(pager.clone()).unwrap();

    for key in [[2, 1], [3, 1], [3, 2], [4, 1]] {
        let row = Row::new_index_row(RowID::new(index_id, RowKey::Record(index_key(&key))));
        db.mvcc_store
            .insert_to_table_or_index(writer, row, Some(index_id))
            .unwrap();
    }

    commit_tx(db.mvcc_store.clone(), &db.conn, writer).unwrap();
    let tx_id = db
        .mvcc_store
        .begin_tx_with_schema_generation_and_checkpoint_read_guard(
            pager.clone(),
            None,
            CheckpointReadLockState::NotHeld,
            false,
            ReadTracking::MarkedOnly,
        )
        .unwrap();

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(index_id),
        MvccCursorType::Index(index_info.clone()),
        Box::new(BTreeCursor::new(pager, -i64::from(index_id), 2)),
        CursorMark::Check(read_set::CommitCheck::AnyChange),
    )
    .unwrap();
    let prefix = ImmutableRecord::from_values(&[Value::from_i64(3)], 1).unwrap();
    let found = cursor
        .seek(
            SeekKey::IndexKey(prefix.as_record_ref()),
            SeekOp::GE { eq_only: true },
        )
        .unwrap();
    assert!(matches!(found, IOResult::Done(SeekResult::Found)));
    // The VDBE keeps the bound of SeekGE, so the loop ends at the first key
    // past it.
    cursor.keep_eq_bound();
    step_n(&mut cursor, IterationDirection::Forwards, 2);
    assert!(!cursor.has_record());
    drop(cursor);

    let shared = db.mvcc_store.tx_shared_state(tx_id).unwrap();
    let read_set = shared.read_set.lock();
    let (ranges, whole_table, recording_cursors) = read_set
        .table_ranges(index_id, read_set::CommitCheck::AnyChange)
        .unwrap();
    assert_eq!((whole_table, recording_cursors), (false, 0));
    // With `--cfg nightly`, the values are in a vector of the Turso allocator,
    // which does not compare with a `Vec`.
    let values = |bound: &Bound<RowKey>| match bound {
        Bound::Included(RowKey::Record(key)) => key
            .key
            .get_values_owned()
            .unwrap()
            .iter()
            .map(|value| value.as_int().unwrap())
            .collect::<Vec<i64>>(),
        other => panic!("expected an included index key, got {other:?}"),
    };
    let ranges: Vec<_> = ranges
        .iter()
        .map(|range| (values(&range.lo), values(&range.hi)))
        .collect();
    assert_eq!(ranges, vec![(vec![3], vec![3])]);
}

/// A prefix key compares equal to each key that starts with it. A range of a
/// prefix starts before and ends after each key with that prefix, so a join
/// must not keep the bounds of a range of such keys.
#[test]
fn test_read_ranges_of_prefix_join_at_the_bounds_of_the_prefix() {
    // As the cursor does for a seek key, a key has the IndexInfo of its own
    // length.
    let index_key = |values: &[i64]| {
        let index_info = Arc::new(
            IndexInfo::new(
                std::array::from_fn::<_, 2, _>(|_| crate::types::KeyInfo {
                    sort_order: crate::ast::SortOrder::Asc,
                    collation: CollationSeq::BINARY,
                    nulls_order: None,
                }),
                true,
                values.len(),
                false,
            )
            .unwrap(),
        );
        let values: Vec<Value> = values.iter().map(|v| Value::from_i64(*v)).collect();
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();

        RowKey::Record(Arc::new(
            SortableIndexKey::new_from_payload_in(
                record.get_payload(),
                index_info,
                crate::alloc::TursoAllocator,
            )
            .unwrap(),
        ))
    };
    let mut ranges = read_set::CursorReadRanges::new(read_set::CommitCheck::AnyChange);
    let forwards = IterationDirection::Forwards;
    assert!(ranges.push(
        Bound::Included(index_key(&[3, 7])),
        Bound::Included(index_key(&[3, 9])),
        forwards,
    ));
    assert!(ranges.push(
        Bound::Included(index_key(&[3])),
        Bound::Included(index_key(&[3])),
        forwards,
    ));
    // This range starts in the prefix range and ends past it, so it widens it.
    assert!(ranges.push(
        Bound::Included(index_key(&[3, 2])),
        Bound::Included(index_key(&[4, 1])),
        forwards,
    ));

    let values = |bound: &Bound<RowKey>| match bound {
        Bound::Included(RowKey::Record(key)) => key
            .key
            .get_values_owned()
            .unwrap()
            .iter()
            .map(|value| value.as_int().unwrap())
            .collect::<Vec<i64>>(),
        other => panic!("expected an included index key, got {other:?}"),
    };
    let ranges: Vec<_> = ranges
        .ranges
        .iter()
        .map(|range| (values(&range.lo), values(&range.hi)))
        .collect();
    assert_eq!(
        ranges,
        vec![(vec![3, 7], vec![3, 9]), (vec![3], vec![4, 1])]
    );
}

/// What this test checks: Cursor traversal and seek operations honor MVCC visibility and key ordering under updates/deletes.
/// Why this matters: Read-path correctness is critical: wrong cursor semantics directly surface as wrong query answers.
#[test]
fn test_cursor_with_empty_table() {
    let db = MvccTestDb::new();
    {
        // FIXME: force page 1 initialization
        let pager = db.conn.pager.load().clone();
        let tx_id = db.mvcc_store.begin_tx(pager).unwrap();
        commit_tx(db.mvcc_store.clone(), &db.conn, tx_id).unwrap();
    }
    let tx_id = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();
    let table_id = -1; // Empty table

    // Test LazyScanCursor with empty table
    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        table_id,
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(db.conn.pager.load().clone(), -table_id, 1)),
        CursorMark::TransactionDefault,
    )
    .unwrap();
    assert!(cursor.is_empty());
    let rowid = cursor.rowid().unwrap();
    assert!(matches!(rowid, IOResult::Done(None)));
}

/// What this test checks: Cursor traversal and seek operations honor MVCC visibility and key ordering under updates/deletes.
/// Why this matters: Read-path correctness is critical: wrong cursor semantics directly surface as wrong query answers.
#[test]
fn test_cursor_modification_during_scan() {
    let _ = tracing_subscriber::fmt::try_init();
    let (db, tx_id, table_id, btree_root_page) = setup_lazy_db(&[1, 2, 4, 5]);

    let mut cursor = MvccLazyCursor::new(
        db.mvcc_store.clone(),
        &db.conn,
        tx_id,
        i64::from(table_id),
        MvccCursorType::Table,
        Box::new(BTreeCursor::new(
            db.conn.pager.load().clone(),
            btree_root_page,
            1,
        )),
        CursorMark::TransactionDefault,
    )
    .unwrap();

    // Read first row
    let res = cursor.next().unwrap();
    assert!(matches!(res, IOResult::Done(())));
    assert!(cursor.has_record());
    let first_row = cursor.read_mvcc_current_row().unwrap().unwrap();
    assert_eq!(first_row.id.row_id.to_int_or_panic(), 1);

    // Insert a new row with ID between existing rows
    let new_row_id = RowID::new(table_id, RowKey::Int(3));
    let new_row = generate_simple_string_record("new_row");

    let _ = cursor
        .insert(&BTreeKey::TableRowId((
            new_row_id.row_id.to_int_or_panic(),
            Some(&new_row),
        )))
        .unwrap();

    // `insert` leaves the cursor on the inserted row, so the scan continues after 3.
    let mut read_rowids = vec![];
    loop {
        let res = cursor.next().unwrap();
        let IOResult::Done(()) = res else {
            panic!("unexpected next result {res:?}");
        };
        if !cursor.has_record() {
            break;
        }
        read_rowids.push(
            cursor
                .read_mvcc_current_row()
                .unwrap()
                .unwrap()
                .id
                .row_id
                .to_int_or_panic(),
        );
    }
    assert_eq!(read_rowids, vec![4, 5]);
    let res = cursor.next().unwrap();
    assert!(matches!(res, IOResult::Done(())));
    assert!(!cursor.has_record());
    assert!(cursor.is_empty());
}

/* States described in the Hekaton paper *for serializability*:

Table 1: Case analysis of action to take when version V’s
Begin field contains the ID of transaction TB
------------------------------------------------------------------------------------------------------
TB’s state   | TB’s end timestamp | Action to take when transaction T checks visibility of version V.
------------------------------------------------------------------------------------------------------
Active       | Not set            | V is visible only if TB=T and V’s end timestamp equals infinity.
------------------------------------------------------------------------------------------------------
Preparing    | TS                 | V’s begin timestamp will be TS ut V is not yet committed. Use TS
                                  | as V’s begin time when testing visibility. If the test is true,
                                  | allow T to speculatively read V. Committed TS V’s begin timestamp
                                  | will be TS and V is committed. Use TS as V’s begin time to test
                                  | visibility.
------------------------------------------------------------------------------------------------------
Committed    | TS                 | V’s begin timestamp will be TS and V is committed. Use TS as V’s
                                  | begin time to test visibility.
------------------------------------------------------------------------------------------------------
Aborted      | Irrelevant         | Ignore V; it’s a garbage version.
------------------------------------------------------------------------------------------------------
Terminated   | Irrelevant         | Reread V’s Begin field. TB has terminated so it must have finalized
or not found |                    | the timestamp.
------------------------------------------------------------------------------------------------------

Table 2: Case analysis of action to take when V's End field
contains a transaction ID TE.
------------------------------------------------------------------------------------------------------
TE’s state   | TE’s end timestamp | Action to take when transaction T checks visibility of a version V
             |                    | as of read time RT.
------------------------------------------------------------------------------------------------------
Active       | Not set            | V is visible only if TE is not T.
------------------------------------------------------------------------------------------------------
Preparing    | TS                 | V’s end timestamp will be TS provided that TE commits. If TS > RT,
                                  | V is visible to T. If TS < RT, T speculatively ignores V.
------------------------------------------------------------------------------------------------------
Committed    | TS                 | V’s end timestamp will be TS and V is committed. Use TS as V’s end
                                  | timestamp when testing visibility.
------------------------------------------------------------------------------------------------------
Aborted      | Irrelevant         | V is visible.
------------------------------------------------------------------------------------------------------
Terminated   | Irrelevant         | Reread V’s End field. TE has terminated so it must have finalized
or not found |                    | the timestamp.
*/

fn new_tx(tx_id: TxID, begin_ts: u64, state: TransactionState) -> Transaction {
    new_tx_in(tx_id, begin_ts, state)
}

fn new_tx_in<A: super::RowVersionAllocator>(
    tx_id: TxID,
    begin_ts: u64,
    state: TransactionState,
) -> Transaction<A> {
    Transaction {
        tx_id,
        begin_ts,
        write_set: Mutex::new(WriteSet::new()),
        header: RwLock::new(DatabaseHeader::default()),
        header_dirty: AtomicBool::new(false),
        savepoint_stack: RwLock::new(Vec::new()),
        pager_commit_lock_held: AtomicBool::new(false),
        log_appended: AtomicBool::new(false),
        commit_dep_counter: AtomicU64::new(0),
        commit_dep_set: Mutex::new(HashSet::default()),
        holds_blocking_checkpoint_read: AtomicBool::new(false),
        shared: Arc::new(super::TxSharedState::new(state, super::ReadTracking::Off)),
        read_mark: crate::mvcc::database::WalPos::ORIGIN,
        created_table_ids: Mutex::new(Vec::new()),
        portable_logical_changes: false,
    }
}

/// What this test checks: MVCC transaction visibility and conflict handling follow the intended isolation behavior.
/// Why this matters: Concurrency bugs are correctness bugs: they create anomalies users can observe as wrong query results.
#[test]
fn test_snapshot_isolation_tx_visible1() {
    let txs: SkipMap<TxID, Transaction> = SkipMap::from_iter([
        (1, new_tx(1, 1, TransactionState::Committed(2))),
        (2, new_tx(2, 2, TransactionState::Committed(5))),
        (3, new_tx(3, 3, TransactionState::Aborted)),
        (5, new_tx(5, 5, TransactionState::Preparing(8))),
        (6, new_tx(6, 6, TransactionState::Committed(10))),
        (7, new_tx(7, 7, TransactionState::Active)),
        // tx 8 with Preparing(3): current_tx (begin_ts=4) can speculatively read
        (8, new_tx(8, 1, TransactionState::Preparing(3))),
    ]);
    let finalized_tx_states: SkipMap<TxID, TransactionState> = SkipMap::new();

    let current_tx = new_tx(4, 4, TransactionState::Preparing(7));

    let rv_visible = |begin: Option<TxTimestampOrID>, end: Option<TxTimestampOrID>| {
        let row_version = RowVersion {
            id: 0, // Dummy ID for visibility tests
            begin: crate::mvcc::database::PackedTs::pack(begin),
            end: crate::mvcc::database::PackedTs::pack(end),
            data: generate_simple_string_row((-2).into(), 1, "testme").data,
            btree_resident: false,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        tracing::debug!("Testing visibility of {row_version:?}");
        row_version.is_visible_to(&current_tx, &txs, &finalized_tx_states)
    };

    // begin visible:   transaction committed with ts < current_tx.begin_ts
    // end visible:     inf
    assert!(rv_visible(Some(TxTimestampOrID::TxID(1)), None));

    // begin invisible: transaction committed with ts > current_tx.begin_ts
    assert!(!rv_visible(Some(TxTimestampOrID::TxID(2)), None));

    // begin invisible: transaction aborted
    assert!(!rv_visible(Some(TxTimestampOrID::TxID(3)), None));

    // begin visible:   timestamp < current_tx.begin_ts
    // end invisible:   transaction committed with ts > current_tx.begin_ts
    assert!(!rv_visible(
        Some(TxTimestampOrID::Timestamp(0)),
        Some(TxTimestampOrID::TxID(1))
    ));

    // begin visible:   timestamp < current_tx.begin_ts
    // end visible:     transaction committed with ts < current_tx.begin_ts
    assert!(rv_visible(
        Some(TxTimestampOrID::Timestamp(0)),
        Some(TxTimestampOrID::TxID(2))
    ));

    // begin visible:   timestamp < current_tx.begin_ts
    // end visible:     transaction aborted, delete never happened (Table 2)
    assert!(rv_visible(
        Some(TxTimestampOrID::Timestamp(0)),
        Some(TxTimestampOrID::TxID(3))
    ));

    // begin invisible: transaction preparing with end_ts(8) > begin_ts(4)
    // Speculative read condition (begin_ts >= end_ts) is false: 4 >= 8 is false
    assert!(!rv_visible(Some(TxTimestampOrID::TxID(5)), None));

    // begin VISIBLE via speculative read: tx 8 is Preparing(3), begin_ts(4) >= end_ts(3)
    // Hekaton Table 1: speculatively read and register commit dependency
    assert!(rv_visible(Some(TxTimestampOrID::TxID(8)), None));
    // Verify dependency was registered via register-and-report protocol
    assert_eq!(
        current_tx.commit_dep_counter.load(Ordering::Acquire),
        1,
        "speculative read should register a commit dependency"
    );

    // begin invisible: transaction committed with ts > current_tx.begin_ts
    assert!(!rv_visible(Some(TxTimestampOrID::TxID(6)), None));

    // begin invisible: transaction active
    assert!(!rv_visible(Some(TxTimestampOrID::TxID(7)), None));

    // begin invisible: transaction committed with ts > current_tx.begin_ts
    assert!(!rv_visible(Some(TxTimestampOrID::TxID(6)), None));

    // begin invisible:   transaction active
    assert!(!rv_visible(Some(TxTimestampOrID::TxID(7)), None));

    // begin visible:   timestamp < current_tx.begin_ts
    // end visible:     transaction preparing with TS(8) > RT(4) (Table 2)
    assert!(rv_visible(
        Some(TxTimestampOrID::Timestamp(0)),
        Some(TxTimestampOrID::TxID(5))
    ));

    // begin invisible: timestamp > current_tx.begin_ts
    assert!(!rv_visible(
        Some(TxTimestampOrID::Timestamp(6)),
        Some(TxTimestampOrID::TxID(6))
    ));

    // begin visible:   timestamp < current_tx.begin_ts
    // end visible:     some active transaction will eventually overwrite this version,
    //                  but that hasn't happened
    //                  (this is the https://avi.im/blag/2023/hekaton-paper-typo/ case, I believe!)
    assert!(rv_visible(
        Some(TxTimestampOrID::Timestamp(0)),
        Some(TxTimestampOrID::TxID(7))
    ));

    assert!(!rv_visible(None, None));
}

#[test]
fn test_visibility_uses_finalized_state_for_removed_committed_tx() {
    let txs: SkipMap<TxID, Transaction> = SkipMap::new();
    let finalized_tx_states: SkipMap<TxID, TransactionState> =
        SkipMap::from_iter([(42, TransactionState::Committed(5))]);
    let reader = new_tx(7, 10, TransactionState::Active);

    let inserted_row = RowVersion {
        id: 1,
        begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::TxID(42))),
        end: crate::mvcc::database::PackedTs::pack(None),
        data: generate_simple_string_row((-2).into(), 1, "x").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };
    assert!(
        inserted_row.is_visible_to(&reader, &txs, &finalized_tx_states),
        "stale begin=TxID should resolve via finalized committed state"
    );

    let deleted_row = RowVersion {
        id: 2,
        begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(1))),
        end: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::TxID(42))),
        data: generate_simple_string_row((-2).into(), 2, "y").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };
    assert!(
        !deleted_row.is_visible_to(&reader, &txs, &finalized_tx_states),
        "stale end=TxID should resolve via finalized committed state"
    );
}

#[test]
fn test_gc_keeps_finalized_tx_state_of_tx_still_in_txs() {
    let db = MvccTestDbNoConn::new();
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();

    let tx_id = mvcc_store.begin_tx(conn.pager.load().clone()).unwrap();
    mvcc_store
        .insert(tx_id, generate_simple_string_row((-2).into(), 1, "1"))
        .unwrap();
    conn.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::BeforeFinishCommittedTx.point(),
    ])));
    let mut commit = mvcc_store
        .commit_tx(tx_id, &conn, crate::MAIN_DB_ID)
        .unwrap();
    loop {
        match commit.step(&mvcc_store).unwrap() {
            IOResult::IO(io) if io.is_explicit_yield() => break,
            IOResult::IO(io) => io.wait(conn.db.io.as_ref()).unwrap(),
            IOResult::Done(_) => panic!("commit finished without the injected yield"),
        }
    }

    let commit_ts = match mvcc_store
        .txs
        .get(&tx_id)
        .unwrap()
        .value()
        .shared
        .state
        .load()
    {
        TransactionState::Committed(ts) => ts,
        other => panic!("writer should be committed, got {other:?}"),
    };
    mvcc_store
        .insert_finalized_tx_state(tx_id, commit_ts)
        .unwrap();
    mvcc_store.drop_unused_row_versions();

    assert!(
        lookup_finalized_tx_state(&mvcc_store.finalized_tx_states, tx_id).is_some(),
        "GC removed the finalized state of a writer that is still in txs"
    );
}

/// A writer raises the commit stamp of each table that it writes to its end_ts
/// when it reaches Preparing, before it commits. The COMMIT check of read
/// ranges counts a Preparing writer with a lower end_ts as committed, so the
/// stamp must already show that writer.
#[test]
fn test_commit_stamp_is_bumped_at_preparing() {
    let db = MvccTestDbNoConn::new();
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();
    let written: MVTableId = (-2).into();
    let untouched: MVTableId = (-3).into();

    let tx_id = mvcc_store.begin_tx(conn.pager.load().clone()).unwrap();
    mvcc_store
        .insert(tx_id, generate_simple_string_row(written, 1, "1"))
        .unwrap();
    conn.set_yield_injector(Some(FixedYieldInjector::new([
        CommitYieldPoint::CommitValidation.point(),
    ])));
    let mut commit = mvcc_store
        .commit_tx(tx_id, &conn, crate::MAIN_DB_ID)
        .unwrap();

    loop {
        match commit.step(&mvcc_store).unwrap() {
            IOResult::IO(io) if io.is_explicit_yield() => break,
            IOResult::IO(io) => io.wait(conn.db.io.as_ref()).unwrap(),
            IOResult::Done(_) => panic!("commit finished without the injected yield"),
        }
    }

    let TransactionState::Preparing(end_ts) = mvcc_store
        .txs
        .get(&tx_id)
        .unwrap()
        .value()
        .shared
        .state
        .load()
    else {
        panic!("the writer should be Preparing");
    };

    let stamp = |table_id| mvcc_store.table_commit_stamps.last_writer_ts(table_id);
    assert_eq!(stamp(written), end_ts);
    assert_eq!(stamp(untouched), 0);

    while let IOResult::IO(io) = commit.step(&mvcc_store).unwrap() {
        io.wait(conn.db.io.as_ref()).unwrap();
    }

    assert_eq!(stamp(written), end_ts);
}

/// The commit stamp of a dropped table goes away with its root page, once no
/// transaction can still read the table. So an application that creates and
/// drops tables does not make the map of stamps grow.
#[test]
fn test_gc_removes_the_commit_stamp_of_a_dropped_table() {
    let db = MvccTestDbNoConn::new();
    let mvcc_store = db.get_mvcc_store();
    let dropped: MVTableId = (-50).into();
    let kept: MVTableId = (-51).into();

    for (table_id, root_page) in [(dropped, 50), (kept, 51)] {
        mvcc_store.insert_table_id_to_rootpage(table_id, Some(root_page));
        mvcc_store.table_commit_stamps.get_or_create(table_id);
    }

    let has_stamp = |table_id| {
        let stamps = mvcc_store.table_commit_stamps.0.read();
        stamps.contains_key(&table_id)
    };

    mvcc_store.retire_rootpage(dropped, 7);
    mvcc_store.gc_rootpage_entries(6);
    assert!(has_stamp(dropped), "a transaction can still read the table");
    mvcc_store.gc_rootpage_entries(7);
    assert!(!has_stamp(dropped));
    assert!(has_stamp(kept));
}

/// The COMMIT check of read ranges sees a change of a key in the window of the
/// checking transaction (begin_ts 10, end_ts 20): a commit or a Preparing
/// writer with a timestamp in the window, or a writer with an unknown state.
/// `AnyChange` sees each change. `KeyExistence` sees only a change of the
/// existence of the key, so a non-key update is no change. A Preparing writer
/// can still abort, so `KeyExistence` sees a change if the key changes in one
/// of the two outcomes.
#[test]
fn test_read_check_key_changed() {
    use super::read_set::CommitCheck::{AnyChange, KeyExistence};
    use TxTimestampOrID::{Timestamp, TxID};
    const OWN: u64 = 1;
    const PREPARING_IN_WINDOW: u64 = 2;
    const PREPARING_AFTER: u64 = 3;
    const ACTIVE: u64 = 4;
    const ABORTED: u64 = 5;
    const MISSING: u64 = 6;
    const OTHER_PREPARING_IN_WINDOW: u64 = 7;
    let db = MvccTestDbNoConn::new();
    let store = db.get_mvcc_store();

    for (tx_id, state) in [
        (OWN, TransactionState::Preparing(20)),
        (PREPARING_IN_WINDOW, TransactionState::Preparing(17)),
        (OTHER_PREPARING_IN_WINDOW, TransactionState::Preparing(18)),
        (PREPARING_AFTER, TransactionState::Preparing(22)),
        (ACTIVE, TransactionState::Active),
        (ABORTED, TransactionState::Aborted),
    ] {
        store.txs.insert(tx_id, new_tx_in(tx_id, 10, state));
    }

    let checker = store.txs.get(&OWN).unwrap();
    let checker = checker.value();
    let version = |begin: Option<TxTimestampOrID>, end: Option<TxTimestampOrID>| RowVersion {
        id: 1,
        begin: crate::mvcc::database::PackedTs::pack(begin),
        end: crate::mvcc::database::PackedTs::pack(end),
        data: generate_simple_string_row((-2).into(), 1, "x").data,
        btree_resident: begin.is_none(),
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };
    /// The begin and the end of each version of a chain.
    type Chain = [(Option<TxTimestampOrID>, Option<TxTimestampOrID>)];
    let versions_of = |chain: &Chain| -> Vec<RowVersion> {
        chain
            .iter()
            .map(|(begin, end)| version(*begin, *end))
            .collect()
    };
    let changed = |check, chain: &[RowVersion]| store.key_changed(checker, 20, check, chain);

    // A version with a begin that replaced the row of the B-tree, as the DO
    // UPDATE of an UPSERT writes it. No version has the end of the row of the
    // B-tree.
    let existence_changed_by_upsert = |others: &Chain, begin, end| {
        let mut chain = versions_of(others);
        chain.push(RowVersion {
            btree_resident: true,
            ..version(Some(begin), end)
        });

        changed(KeyExistence, &chain)
    };
    assert!(!existence_changed_by_upsert(&[], Timestamp(15), None));
    assert!(existence_changed_by_upsert(
        &[],
        Timestamp(15),
        Some(Timestamp(17))
    ));
    assert!(existence_changed_by_upsert(
        &[],
        Timestamp(15),
        Some(TxID(PREPARING_IN_WINDOW))
    ));
    assert!(!existence_changed_by_upsert(
        &[],
        TxID(PREPARING_IN_WINDOW),
        None
    ));
    assert!(!existence_changed_by_upsert(&[], TxID(ACTIVE), None));
    // The active writer wrote on an old snapshot, after another writer deleted
    // the row.
    assert!(existence_changed_by_upsert(
        &[(None, Some(Timestamp(15)))],
        TxID(ACTIVE),
        None
    ));

    let cases: &[(&str, &Chain, bool, bool)] = &[
        // (what, chain, AnyChange sees a change, KeyExistence sees a change)
        (
            "committed before",
            &[(Some(Timestamp(5)), None)],
            false,
            false,
        ),
        (
            "inserted in the window",
            &[(Some(Timestamp(15)), None)],
            true,
            true,
        ),
        (
            "committed after",
            &[(Some(Timestamp(25)), None)],
            false,
            false,
        ),
        (
            "deleted in the window",
            &[(Some(Timestamp(5)), Some(Timestamp(15)))],
            true,
            true,
        ),
        (
            "updated in the window",
            &[
                (Some(Timestamp(5)), Some(Timestamp(15))),
                (Some(Timestamp(15)), None),
            ],
            true,
            false,
        ),
        (
            "B-tree row deleted in the window",
            &[(None, Some(Timestamp(15)))],
            true,
            true,
        ),
        (
            "B-tree row deleted before",
            &[(None, Some(Timestamp(5)))],
            false,
            false,
        ),
        (
            "inserted by a Preparing writer in the window",
            &[(Some(TxID(PREPARING_IN_WINDOW)), None)],
            true,
            true,
        ),
        (
            "inserted by a Preparing writer after",
            &[(Some(TxID(PREPARING_AFTER)), None)],
            false,
            false,
        ),
        (
            "deleted by a Preparing writer in the window",
            &[(Some(Timestamp(5)), Some(TxID(PREPARING_IN_WINDOW)))],
            true,
            true,
        ),
        (
            "updated by a Preparing writer in the window",
            &[
                (Some(Timestamp(5)), Some(TxID(PREPARING_IN_WINDOW))),
                (Some(TxID(PREPARING_IN_WINDOW)), None),
            ],
            true,
            false,
        ),
        (
            "updated by a Preparing writer in the window and by a later Preparing writer",
            &[
                (Some(Timestamp(5)), Some(TxID(PREPARING_IN_WINDOW))),
                (Some(TxID(PREPARING_IN_WINDOW)), Some(TxID(PREPARING_AFTER))),
                (Some(TxID(PREPARING_AFTER)), None),
            ],
            true,
            false,
        ),
        (
            "deleted in the window, inserted again by a Preparing writer",
            &[
                (Some(Timestamp(5)), Some(Timestamp(15))),
                (Some(TxID(PREPARING_IN_WINDOW)), None),
            ],
            true,
            true,
        ),
        (
            "inserted by an active writer",
            &[(Some(TxID(ACTIVE)), None)],
            false,
            false,
        ),
        (
            "inserted by an aborted writer",
            &[(Some(TxID(ABORTED)), None)],
            false,
            false,
        ),
        (
            "inserted by an unknown writer",
            &[(Some(TxID(MISSING)), None)],
            true,
            true,
        ),
        (
            "inserted by the checker",
            &[(Some(TxID(OWN)), None)],
            false,
            false,
        ),
        (
            "B-tree row deleted by the checker",
            &[(None, Some(TxID(OWN)))],
            false,
            false,
        ),
        (
            "deleted by one Preparing writer, inserted again by another one",
            &[
                (Some(Timestamp(5)), Some(TxID(PREPARING_IN_WINDOW))),
                (Some(TxID(OTHER_PREPARING_IN_WINDOW)), None),
            ],
            true,
            true,
        ),
        (
            "B-tree row deleted and inserted again before, deleted in the window",
            &[
                (None, Some(Timestamp(5))),
                (Some(Timestamp(6)), Some(Timestamp(7))),
                (Some(Timestamp(7)), Some(Timestamp(15))),
            ],
            true,
            true,
        ),
        (
            "B-tree row deleted and inserted again before, updated in the window",
            &[
                (None, Some(Timestamp(5))),
                (Some(Timestamp(6)), Some(Timestamp(7))),
                (Some(Timestamp(7)), Some(Timestamp(15))),
                (Some(Timestamp(15)), None),
            ],
            true,
            false,
        ),
        (
            "B-tree row deleted before, inserted in the window",
            &[(None, Some(Timestamp(5))), (Some(Timestamp(15)), None)],
            true,
            true,
        ),
        ("rollback garbage", &[(None, None)], false, false),
    ];

    for (what, chain, versions, existence) in cases {
        let chain = versions_of(chain);
        assert_eq!(changed(AnyChange, &chain), *versions, "AnyChange: {what}");
        assert_eq!(
            changed(KeyExistence, &chain),
            *existence,
            "KeyExistence: {what}"
        );
    }
}

/// Test Hekaton register-and-report: speculative read increments CommitDepCounter
/// and adds to CommitDepSet.
#[test]
fn test_commit_dependency_speculative_read() {
    let txs: SkipMap<TxID, Transaction> =
        SkipMap::from_iter([(1, new_tx(1, 1, TransactionState::Preparing(5)))]);
    let finalized_tx_states: SkipMap<TxID, TransactionState> = SkipMap::new();

    // Reader with begin_ts=10 > end_ts=5 → speculative read → dependency
    let reader = new_tx(2, 10, TransactionState::Active);

    let rv = RowVersion {
        id: 0,
        begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::TxID(1))),
        end: crate::mvcc::database::PackedTs::pack(None),
        data: generate_simple_string_row((-2).into(), 1, "test").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };

    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 0);

    // Speculative read: begin_ts(10) >= end_ts(5) → visible, dependency registered
    assert!(rv.is_visible_to(&reader, &txs, &finalized_tx_states));
    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 1);

    // Verify tx 1's CommitDepSet contains reader's tx_id
    let dep_set = txs.get(&1).unwrap();
    assert_eq!(
        *dep_set.value().commit_dep_set.lock(),
        HashSet::from_iter([2])
    );
}

/// Test cascade abort: when depended-on tx aborts, it sets AbortNow on dependents
/// and decrements their CommitDepCounter.
#[test]
fn test_commit_dependency_cascade_abort() {
    let txs: SkipMap<TxID, Transaction> =
        SkipMap::from_iter([(1, new_tx(1, 1, TransactionState::Preparing(5)))]);
    let finalized_tx_states: SkipMap<TxID, TransactionState> = SkipMap::new();

    let reader = new_tx(2, 10, TransactionState::Active);

    let rv = RowVersion {
        id: 0,
        begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::TxID(1))),
        end: crate::mvcc::database::PackedTs::pack(None),
        data: generate_simple_string_row((-2).into(), 1, "test").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };

    // Speculative read registers dependency
    assert!(rv.is_visible_to(&reader, &txs, &finalized_tx_states));
    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 1);
    assert!(!reader.shared.abort_now.load(Ordering::Acquire));

    // Simulate tx 1 aborting and cascading to dependents
    let tx1 = txs.get(&1).unwrap();
    let tx1 = tx1.value();
    tx1.shared.state.store(TransactionState::Aborted);

    // Add reader to txs so cascade can find it
    txs.insert(2, reader);

    for dep_tx_id in tx1.commit_dep_set.lock().drain() {
        if let Some(dep_tx_entry) = txs.get(&dep_tx_id) {
            let dep_tx = dep_tx_entry.value();
            dep_tx.shared.abort_now.store(true, Ordering::Release);
            dep_tx.commit_dep_counter.fetch_sub(1, Ordering::AcqRel);
        }
    }

    let reader = txs.get(&2).unwrap();
    let reader = reader.value();
    assert!(reader.shared.abort_now.load(Ordering::Acquire));
    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 0);
}

/// Test that registering a dependency on an already-committed tx is a no-op.
#[test]
fn test_commit_dependency_already_committed() {
    let txs: SkipMap<TxID, Transaction> =
        SkipMap::from_iter([(1, new_tx(1, 1, TransactionState::Committed(5)))]);

    let reader = new_tx(2, 10, TransactionState::Active);

    register_commit_dependency(&txs, &reader, 1);

    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 0);
    assert!(!reader.shared.abort_now.load(Ordering::Acquire));
}

/// Test that registering a dependency on an already-aborted tx sets AbortNow.
#[test]
fn test_commit_dependency_already_aborted() {
    let txs: SkipMap<TxID, Transaction> =
        SkipMap::from_iter([(1, new_tx(1, 1, TransactionState::Aborted))]);

    let reader = new_tx(2, 10, TransactionState::Active);

    register_commit_dependency(&txs, &reader, 1);

    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 0);
    assert!(reader.shared.abort_now.load(Ordering::Acquire));
}

/// Test speculative ignore in is_end_visible registers dependency.
#[test]
fn test_commit_dependency_speculative_ignore() {
    let txs: SkipMap<TxID, Transaction> = SkipMap::from_iter([
        (1, new_tx(1, 1, TransactionState::Committed(2))),
        (3, new_tx(3, 3, TransactionState::Preparing(5))),
    ]);
    let finalized_tx_states: SkipMap<TxID, TransactionState> = SkipMap::new();

    // Reader with begin_ts=10 > end_ts=5: will speculatively ignore (treat as deleted)
    let reader = new_tx(4, 10, TransactionState::Active);

    let rv = RowVersion {
        id: 0,
        begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(2))),
        end: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::TxID(3))),
        data: generate_simple_string_row((-2).into(), 1, "test").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };

    // is_end_visible: Preparing(5), begin_ts(10) < 5 = false → deletion visible
    // is_begin_visible: Timestamp(2), 10 >= 2 = true
    // Combined: true && false = false (row not visible because it was deleted)
    assert!(!rv.is_visible_to(&reader, &txs, &finalized_tx_states));
    assert_eq!(
        reader.commit_dep_counter.load(Ordering::Acquire),
        1,
        "speculative ignore should register a commit dependency"
    );
}

/// Regression: the forward-scan [`IndexShadowScan`] must NOT evaluate the
/// shadow predicate (and thus must not fire its `register_commit_dependency`
/// side effect) for index versions whose keys it merely *steps over*, i.e.
/// MVCC-only keys with no matching B-tree row. The authoritative
/// `query_btree_version_is_valid` path only ever evaluates the version chain for
/// keys that exactly match a B-tree row (`index_rows.get(btree_key)`), so an
/// eager scan that resolved the shadow bit on every advance would register a
/// commit dependency on a `Preparing` writer for a row the scan never observes.
/// That spurious dependency cascade-aborts the reader if that writer aborts.
///
/// Setup: B-tree keys 10 and 30 (no MVCC versions), plus a single MVCC-only
/// tombstone at key 20 deleted by a `Preparing` writer that the reader would
/// speculatively invalidate. A forward scan checks 10 (scan ahead → visible)
/// then 30 (scan behind → steps over key 20). Key 20 is never an exact match,
/// so no dependency may be registered.
#[test]
fn test_index_shadow_scan_no_spurious_dep_on_stepped_over_key() {
    use crate::mvcc::cursor::IndexShadowScan;

    let store = empty_mv_store();
    let table_id = MVTableId::from(-999_i64);

    // Single-column ascending integer index key.
    let info = std::sync::Arc::new(
        crate::types::IndexInfo::new(
            crate::alloc::vec![crate::types::KeyInfo {
                sort_order: crate::ast::SortOrder::Asc,
                collation: crate::translate::collate::CollationSeq::BINARY,
                nulls_order: None,
            }],
            false,
            1,
            false,
        )
        .unwrap(),
    );
    let idx_key = |v: i64| {
        let rec = crate::types::ImmutableRecord::from_values(&[Value::from_i64(v)], 1).unwrap();
        std::sync::Arc::new(
            SortableIndexKey::new_from_payload_in(&rec, info.clone(), crate::alloc::TursoAllocator)
                .unwrap(),
        )
    };

    // Reader started after the writer's prepared end_ts → speculatively
    // invalidates the writer's tombstone (the dependency-registering path).
    let reader_id: TxID = 9_000_100;
    let writer_id: TxID = 9_000_050;
    store.txs.insert(
        writer_id,
        new_tx_in::<crate::alloc::DynAllocator>(writer_id, 1, TransactionState::Preparing(40)),
    );
    store.txs.insert(
        reader_id,
        new_tx_in::<crate::alloc::DynAllocator>(reader_id, 100, TransactionState::Active),
    );

    // MVCC-only tombstone at key 20: committed insert (begin Timestamp) deleted
    // by the Preparing writer (end TxID). Not present in the B-tree.
    let key20 = idx_key(20);
    let row_id = RowID::new(table_id, RowKey::Record(key20.clone()));
    let tombstone = RowVersion {
        id: 20,
        begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(5))),
        end: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::TxID(writer_id))),
        data: Row::new_index_row(row_id).data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };
    let mut tombstone_versions =
        <RowVersionChain<crate::alloc::DynAllocator> as crate::alloc::TursoVecInExt<
            RowVersion,
            crate::alloc::DynAllocator,
        >>::new_in(crate::alloc::DynAllocator::default());
    tombstone_versions.push(tombstone);
    store
        .get_or_create_index_rows(table_id)
        .unwrap()
        .value()
        .insert(key20, Arc::new(RwLock::new(tombstone_versions)));

    let mut scan = IndexShadowScan::default();
    // B-tree key 10: scan seeds at the first index key >= 10 (key 20), which is
    // ahead → row visible, predicate not evaluated.
    assert!(scan
        .btree_row_is_valid(
            &store,
            table_id,
            reader_id,
            &idx_key(10),
            crate::vdbe::metrics::CursorWorkRef::new(
                &crate::vdbe::metrics::new_cursor_work_handle()
            ),
        )
        .unwrap());
    // B-tree key 30: scan (at key 20) is behind → steps over the tombstone.
    // It must advance past it WITHOUT evaluating the shadow predicate.
    assert!(scan
        .btree_row_is_valid(
            &store,
            table_id,
            reader_id,
            &idx_key(30),
            crate::vdbe::metrics::CursorWorkRef::new(
                &crate::vdbe::metrics::new_cursor_work_handle()
            ),
        )
        .unwrap());

    let reader = store.txs.get(&reader_id).unwrap();
    assert_eq!(
        reader.value().commit_dep_counter.load(Ordering::Acquire),
        0,
        "scan registered a spurious commit dependency for a key it only stepped over"
    );
    let writer = store.txs.get(&writer_id).unwrap();
    assert!(
        writer.value().commit_dep_set.lock().is_empty(),
        "writer's commit-dep set must stay empty: reader never observed the tombstoned row"
    );
}

/// Test that multiple speculative reads from the same preparing tx only
/// register one commit dependency (dedup).
#[test]
fn test_commit_dependency_multiple_reads_dedup() {
    let txs: SkipMap<TxID, Transaction> =
        SkipMap::from_iter([(1, new_tx(1, 1, TransactionState::Preparing(5)))]);
    let finalized_tx_states: SkipMap<TxID, TransactionState> = SkipMap::new();

    let reader = new_tx(2, 10, TransactionState::Active);

    let make_rv = |row_id: i64| RowVersion {
        id: row_id as u64,
        begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::TxID(1))),
        end: crate::mvcc::database::PackedTs::pack(None),
        data: generate_simple_string_row((-2).into(), row_id, "test").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };

    // Read 3 rows from the same preparing tx — dependency is deduplicated
    assert!(make_rv(1).is_visible_to(&reader, &txs, &finalized_tx_states));
    assert!(make_rv(2).is_visible_to(&reader, &txs, &finalized_tx_states));
    assert!(make_rv(3).is_visible_to(&reader, &txs, &finalized_tx_states));

    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 1);

    // tx 1's CommitDepSet has 1 entry for reader (deduplicated)
    let dep_set = txs.get(&1).unwrap();
    assert_eq!(dep_set.value().commit_dep_set.lock().len(), 1);
}

/// Hekaton §2.7 cascade abort with real connections and threads.
///
/// A Preparing writer is speculatively read by a reader on another thread.
/// When the writer aborts, the reader's commit must fail with
/// CommitDependencyAborted (cascade abort via AbortNow).
///
/// Sequence:
///   1. Writer: begin → update row 1
///   2. Writer state manually set to Preparing(end_ts)
///   3. Reader thread: begin → read row 1 (speculative read → dependency) → insert
///   4. Main thread: rollback writer → cascade abort via AbortNow
///   5. Reader commit → CommitDependencyAborted
#[test]
fn test_commit_dep_threaded_abort_cascades() {
    let db = MvccTestDbNoConn::new();
    let mvcc_store = db.get_mvcc_store();
    commit_dep_insert_initial_row(&db);

    let writer_conn = db.connect();
    let writer_tx_id = commit_dep_begin_preparing_writer(&mvcc_store, &writer_conn, "modified");

    // Reader signals after speculative read so main thread can abort writer.
    let (signal_tx, signal_rx) = std::sync::mpsc::channel();

    let db_arc = db.get_db();
    let reader_handle = std::thread::spawn(move || {
        let reader_conn = db_arc
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let mvcc_store = db_arc.get_mv_store().clone().unwrap();
        let reader_tx_id = mvcc_store
            .begin_tx(reader_conn.pager.load().clone())
            .unwrap();

        // The read is speculative: reader.begin_ts >= writer.end_ts
        // → Hekaton Table 1: visible, register commit dependency
        let row = mvcc_store
            .read(reader_tx_id, &commit_dep_row_id(1))
            .unwrap();

        // Write so the commit exercises the full commit state machine path.
        mvcc_store
            .insert(
                reader_tx_id,
                generate_simple_string_row(COMMIT_DEP_TABLE_ID.into(), 2, "reader_data"),
            )
            .unwrap();

        // Signal: speculative read done, dependency registered
        signal_tx.send(()).unwrap();

        // The commit waits in WaitForDependencies until the writer resolves.
        // Writer will abort → AbortNow set → CommitDependencyAborted.
        let commit_result = commit_tx(mvcc_store, &reader_conn, reader_tx_id);
        let _ = reader_conn.close();
        (row, commit_result)
    });

    // Wait for reader to complete speculative read
    signal_rx.recv().unwrap();

    // Abort writer → cascade: sets AbortNow on reader, decrements counter
    mvcc_store.rollback_tx(
        writer_tx_id,
        writer_conn.pager.load().clone(),
        &writer_conn,
        crate::MAIN_DB_ID,
    );

    let (row, commit_result) = reader_handle.join().unwrap();

    // Reader saw the writer's modified value via speculative read
    assert_eq!(
        row,
        Some(commit_dep_row(1, "modified")),
        "reader should have speculatively read the Preparing writer's value"
    );

    // Reader's commit must fail: depended-on writer aborted
    assert!(
        matches!(commit_result, Err(LimboError::CommitDependencyAborted)),
        "expected CommitDependencyAborted, got: {commit_result:?}",
    );

    // Verify database consistency: only the initial value remains, and the
    // reader's insert is not visible (cascade-aborted).
    assert_eq!(
        commit_dep_read_committed(&db, &[1, 2]),
        vec![Some(commit_dep_row(1, "initial")), None],
        "reader's write should not be visible after cascade abort"
    );
}

/// Hekaton §2.7: multiple readers depending on the same Preparing writer
/// all cascade-abort when the writer aborts.
#[test]
fn test_commit_dep_threaded_multiple_dependents_abort() {
    let db = MvccTestDbNoConn::new();
    let mvcc_store = db.get_mvcc_store();
    commit_dep_insert_initial_row(&db);

    let writer_conn = db.connect();
    let writer_tx_id = commit_dep_begin_preparing_writer(&mvcc_store, &writer_conn, "modified");

    let num_readers = 4;
    // Barrier: all readers + main thread synchronize after speculative reads
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(num_readers + 1));

    let mut handles = Vec::new();
    for i in 0..num_readers {
        let db_arc = db.get_db();
        let barrier_clone = barrier.clone();
        handles.push(std::thread::spawn(move || {
            let conn = db_arc
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            let mvcc_store = db_arc.get_mv_store().clone().unwrap();
            let tx_id = mvcc_store.begin_tx(conn.pager.load().clone()).unwrap();

            // Speculative read from Preparing writer
            let row = mvcc_store.read(tx_id, &commit_dep_row_id(1)).unwrap();

            // Each reader writes to a unique row (no conflicts)
            mvcc_store
                .insert(
                    tx_id,
                    generate_simple_string_row(
                        COMMIT_DEP_TABLE_ID.into(),
                        i as i64 + 10,
                        &format!("reader_{i}"),
                    ),
                )
                .unwrap();

            // Signal: all readers done with speculative reads
            barrier_clone.wait();

            let commit_result = commit_tx(mvcc_store, &conn, tx_id);
            let _ = conn.close();
            (row, commit_result)
        }));
    }

    // Wait for all readers to complete speculative reads
    barrier.wait();

    // Abort writer → cascade to ALL readers
    mvcc_store.rollback_tx(
        writer_tx_id,
        writer_conn.pager.load().clone(),
        &writer_conn,
        crate::MAIN_DB_ID,
    );

    for handle in handles {
        let (row, commit_result) = handle.join().unwrap();
        assert_eq!(row, Some(commit_dep_row(1, "modified")));
        assert!(
            matches!(commit_result, Err(LimboError::CommitDependencyAborted)),
            "expected CommitDependencyAborted, got: {commit_result:?}",
        );
    }

    // All reader writes should be invisible — only the initial row remains
    assert_eq!(
        commit_dep_read_committed(&db, &[1, 10, 11, 12, 13]),
        vec![Some(commit_dep_row(1, "initial")), None, None, None, None]
    );
}

/// Hekaton §2.7 happy path: when a Preparing writer commits, the dependent
/// reader's CommitDepCounter is decremented and the reader can proceed.
#[test]
fn test_commit_dep_threaded_commit_resolves() {
    let db = MvccTestDbNoConn::new();
    let mvcc_store = db.get_mvcc_store();
    commit_dep_insert_initial_row(&db);

    let writer_conn = db.connect();
    let writer_tx_id = commit_dep_begin_preparing_writer(&mvcc_store, &writer_conn, "committed");

    let (signal_tx, signal_rx) = std::sync::mpsc::channel();

    let db_arc = db.get_db();
    let reader_handle = std::thread::spawn(move || {
        let reader_conn = db_arc
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let mvcc_store = db_arc.get_mv_store().clone().unwrap();
        let reader_tx_id = mvcc_store
            .begin_tx(reader_conn.pager.load().clone())
            .unwrap();

        let row = mvcc_store
            .read(reader_tx_id, &commit_dep_row_id(1))
            .unwrap();

        mvcc_store
            .insert(
                reader_tx_id,
                generate_simple_string_row(COMMIT_DEP_TABLE_ID.into(), 2, "reader_data"),
            )
            .unwrap();

        signal_tx.send(()).unwrap();

        // The commit waits in WaitForDependencies. Writer will commit →
        // counter decremented → reader proceeds.
        let commit_result = commit_tx(mvcc_store, &reader_conn, reader_tx_id);
        let _ = reader_conn.close();
        (row, commit_result)
    });

    signal_rx.recv().unwrap();

    // Complete the writer's commit manually (postprocessing):
    // 1. Convert TxID → Timestamp in row versions (Hekaton §3.3)
    // 2. Set state to Committed
    // 3. Drain CommitDepSet, decrement dependents' counters
    commit_dep_finish_writer_commit(&mvcc_store, writer_tx_id);

    let (row, commit_result) = reader_handle.join().unwrap();

    // Reader speculatively read the writer's value
    assert_eq!(row, Some(commit_dep_row(1, "committed")));

    // Reader's commit succeeds: dependency resolved by writer's commit
    assert!(
        commit_result.is_ok(),
        "expected reader commit to succeed, got: {commit_result:?}",
    );

    // Both writes are visible
    assert_eq!(
        commit_dep_read_committed(&db, &[1, 2]),
        vec![
            Some(commit_dep_row(1, "committed")),
            Some(commit_dep_row(2, "reader_data"))
        ]
    );
}

/// Regression: the write_set.is_empty() fast path used to commit read-only
/// transactions without checking commit dependencies. A read-only tx that
/// speculatively read from a Preparing writer must still honour AbortNow.
#[test]
fn test_commit_dep_threaded_readonly_abort_cascades() {
    let db = MvccTestDbNoConn::new();
    let mvcc_store = db.get_mvcc_store();
    commit_dep_insert_initial_row(&db);

    let writer_conn = db.connect();
    let writer_tx_id = commit_dep_begin_preparing_writer(&mvcc_store, &writer_conn, "modified");

    let (signal_tx, signal_rx) = std::sync::mpsc::channel();

    let db_arc = db.get_db();
    let reader_handle = std::thread::spawn(move || {
        let reader_conn = db_arc
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let mvcc_store = db_arc.get_mv_store().clone().unwrap();
        let reader_tx_id = mvcc_store
            .begin_tx(reader_conn.pager.load().clone())
            .unwrap();

        // Read-only: no writes, only a read → triggers speculative read
        let row = mvcc_store
            .read(reader_tx_id, &commit_dep_row_id(1))
            .unwrap();

        signal_tx.send(()).unwrap();

        // Committing a read-only tx hits the write_set.is_empty() fast path.
        // It must still check commit dependencies.
        let commit_result = commit_tx(mvcc_store, &reader_conn, reader_tx_id);
        let _ = reader_conn.close();
        (row, commit_result)
    });

    signal_rx.recv().unwrap();

    // Abort writer → cascade to read-only reader
    mvcc_store.rollback_tx(
        writer_tx_id,
        writer_conn.pager.load().clone(),
        &writer_conn,
        crate::MAIN_DB_ID,
    );

    let (row, commit_result) = reader_handle.join().unwrap();

    assert_eq!(row, Some(commit_dep_row(1, "modified")));

    // Read-only tx must still fail when its dependency aborts
    assert!(
        matches!(commit_result, Err(LimboError::CommitDependencyAborted)),
        "read-only tx should fail with CommitDependencyAborted, got: {commit_result:?}",
    );
}

/// Test that register_commit_dependency increments counter before pushing to
/// dep_set, preventing underflow. If counter is incremented after push+unlock,
/// a concurrent drain could fetch_sub(1) on a zero counter, wrapping to MAX.
#[test]
fn test_commit_dependency_counter_no_underflow() {
    let txs: SkipMap<TxID, Transaction> =
        SkipMap::from_iter([(1, new_tx(1, 1, TransactionState::Preparing(5)))]);
    let reader = new_tx(2, 10, TransactionState::Active);

    // Register dependency: counter should go 0 → 1
    register_commit_dependency(&txs, &reader, 1);
    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 1);

    // Simulate drain (as in CommitEnd): fetch_sub should go 1 → 0, not wrap
    reader.commit_dep_counter.fetch_sub(1, Ordering::AcqRel);
    assert_eq!(
        reader.commit_dep_counter.load(Ordering::Acquire),
        0,
        "counter should be exactly 0, not u64::MAX (underflow)"
    );
}

/// Test that registering a dependency on a Terminated (aborted+removed from map)
/// transaction correctly sets AbortNow. Before the fix, rollback_tx removed the
/// tx from txs, so register_commit_dependency saw None and assumed "committed."
#[test]
fn test_commit_dependency_terminated_tx_sets_abort() {
    let txs: SkipMap<TxID, Transaction> =
        SkipMap::from_iter([(1, new_tx(1, 1, TransactionState::Terminated))]);

    let reader = new_tx(2, 10, TransactionState::Active);
    register_commit_dependency(&txs, &reader, 1);

    // Terminated means the tx aborted — must set abort_now
    assert!(
        reader.shared.abort_now.load(Ordering::Acquire),
        "dependency on Terminated tx should set abort_now"
    );
    assert_eq!(
        reader.commit_dep_counter.load(Ordering::Acquire),
        0,
        "no counter increment for aborted/terminated dependency"
    );
}

/// Test that when tx is NOT in the map (removed), register_commit_dependency
/// treats it as committed (no abort_now, no counter increment). This is correct
/// only for committed transactions. Aborted transactions should NOT be removed
/// from the map (Issue #3 fix ensures this).
#[test]
fn test_commit_dependency_missing_tx_assumes_committed() {
    let txs: SkipMap<TxID, Transaction> = SkipMap::new();

    let reader = new_tx(2, 10, TransactionState::Active);
    register_commit_dependency(&txs, &reader, 99);

    assert!(
        !reader.shared.abort_now.load(Ordering::Acquire),
        "missing tx (committed+removed) should not set abort_now"
    );
    assert_eq!(reader.commit_dep_counter.load(Ordering::Acquire), 0);
}

/// `MvccCursor::insert` reads the row and then calls `update_to_table_or_index`
/// without holding the row's version chain lock in between. If the version it
/// read belongs to a committing writer that aborts in between, the update finds
/// no visible version. It must fail with CommitDependencyAborted instead of
/// returning false, which made the cursor panic.
#[test]
fn test_update_fails_when_speculatively_read_writer_aborts() {
    // The writer either inserts row 1, or updates row 1 while it exists only in
    // the B-tree. After its rollback, neither leaves a version the updater can see.
    for btree_resident in [false, true] {
        let db = MvccTestDb::new();
        let table_id: MVTableId = (-2).into();
        let id = RowID::new(table_id, RowKey::Int(1));

        let writer_conn = db
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let writer = db
            .mvcc_store
            .begin_tx(writer_conn.pager.load().clone())
            .unwrap();
        let written = generate_simple_string_row(table_id, 1, "writer");
        if btree_resident {
            db.mvcc_store
                .insert_btree_resident_to_table_or_index(writer, written, None)
                .unwrap();
        } else {
            db.mvcc_store.insert(writer, written).unwrap();
        }
        db.mvcc_store.get_commit_timestamp(|ts| {
            db.mvcc_store
                .txs
                .get(&writer)
                .unwrap()
                .value()
                .shared
                .state
                .store(TransactionState::Preparing(ts));
        });

        let updater_conn = db
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let updater = db
            .mvcc_store
            .begin_tx(updater_conn.pager.load().clone())
            .unwrap();
        let read = db.mvcc_store.read(updater, &id).unwrap();
        assert_eq!(
            read,
            Some(generate_simple_string_row(table_id, 1, "writer")),
            "the updater should read the Preparing writer's version"
        );

        db.mvcc_store.rollback_tx(
            writer,
            writer_conn.pager.load().clone(),
            &writer_conn,
            crate::MAIN_DB_ID,
        );

        let result = db
            .mvcc_store
            .update(updater, generate_simple_string_row(table_id, 1, "updater"));
        assert!(
            matches!(result, Err(LimboError::CommitDependencyAborted)),
            "btree_resident={btree_resident}: expected CommitDependencyAborted, got {result:?}"
        );
        let commit_result = commit_tx(db.mvcc_store.clone(), &updater_conn, updater);
        assert!(
            matches!(commit_result, Err(LimboError::CommitDependencyAborted)),
            "btree_resident={btree_resident}: expected CommitDependencyAborted, got {commit_result:?}"
        );
    }
}

/// Test that read-only transactions with resolved dependencies do NOT advance
/// last_committed_tx_ts. A read-only tx going through WaitForDependencies →
/// CommitEnd would update last_committed_tx_ts, causing spurious Busy errors
/// from acquire_exclusive_tx.
#[test]
fn test_commit_dep_readonly_does_not_advance_timestamp() {
    let db = MvccTestDbNoConn::new();
    let mvcc_store = db.get_mvcc_store();
    commit_dep_insert_initial_row(&db);

    let ts_before = mvcc_store.last_committed_tx_ts.load(Ordering::Acquire);

    let writer_conn = db.connect();
    let writer_tx_id = commit_dep_begin_preparing_writer(&mvcc_store, &writer_conn, "modified");

    let (signal_tx, signal_rx) = std::sync::mpsc::channel();

    let db_arc = db.get_db();
    let reader_handle = std::thread::spawn(move || {
        let reader_conn = db_arc
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let mvcc_store = db_arc.get_mv_store().clone().unwrap();
        let reader_tx_id = mvcc_store
            .begin_tx(reader_conn.pager.load().clone())
            .unwrap();

        // Read-only: a read only → speculative read registers dependency
        let _row = mvcc_store
            .read(reader_tx_id, &commit_dep_row_id(1))
            .unwrap();

        signal_tx.send(()).unwrap();

        // Commit: read-only with dependency → WaitForDependencies
        let commit_result = commit_tx(mvcc_store, &reader_conn, reader_tx_id);
        let _ = reader_conn.close();
        commit_result
    });

    signal_rx.recv().unwrap();

    commit_dep_finish_writer_commit(&mvcc_store, writer_tx_id);

    let commit_result = reader_handle.join().unwrap();
    assert!(
        commit_result.is_ok(),
        "read-only tx with resolved dependency should commit: {commit_result:?}",
    );

    let ts_after = mvcc_store.last_committed_tx_ts.load(Ordering::Acquire);
    assert_eq!(
        ts_before, ts_after,
        "read-only tx should NOT advance last_committed_tx_ts (was {ts_before}, now {ts_after})"
    );
}

/// Test that a new transaction can still acquire the exclusive lock after a
/// read-only dependent tx commits. Before the fix, the read-only tx would
/// advance last_committed_tx_ts via CommitEnd, making acquire_exclusive_tx
/// return Busy for transactions that started before the read.
#[test]
fn test_commit_dep_readonly_does_not_cause_spurious_busy() {
    let db = MvccTestDbNoConn::new();
    let mvcc_store = db.get_mvcc_store();
    commit_dep_insert_initial_row(&db);

    let writer_conn = db.connect();
    let writer_tx_id = commit_dep_begin_preparing_writer(&mvcc_store, &writer_conn, "modified");

    // Start a tx that will try to get the exclusive lock later. Its begin_ts
    // must be assigned now, before the read-only tx commits.
    let exclusive_conn = db.connect();
    let exclusive_tx_id = mvcc_store
        .begin_tx(exclusive_conn.pager.load().clone())
        .unwrap();

    let (signal_tx, signal_rx) = std::sync::mpsc::channel();

    let db_arc = db.get_db();
    let reader_handle = std::thread::spawn(move || {
        let reader_conn = db_arc
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let mvcc_store = db_arc.get_mv_store().clone().unwrap();
        let reader_tx_id = mvcc_store
            .begin_tx(reader_conn.pager.load().clone())
            .unwrap();

        let _row = mvcc_store
            .read(reader_tx_id, &commit_dep_row_id(1))
            .unwrap();

        signal_tx.send(()).unwrap();

        let commit_result = commit_tx(mvcc_store, &reader_conn, reader_tx_id);
        let _ = reader_conn.close();
        commit_result
    });

    signal_rx.recv().unwrap();

    // Resolve the writer's commit (unblocks reader's WaitForDependencies)
    commit_dep_finish_writer_commit(&mvcc_store, writer_tx_id);

    let commit_result = reader_handle.join().unwrap();
    assert!(commit_result.is_ok());

    // Now try to acquire exclusive lock for the tx that started before the
    // read-only dependent committed. Should succeed because the read-only tx
    // did not advance last_committed_tx_ts.
    let acquire_result = mvcc_store.acquire_exclusive_tx(&exclusive_tx_id, None);
    assert!(
        acquire_result.is_ok(),
        "acquire_exclusive_tx should not return Busy after a read-only dependent committed: {acquire_result:?}",
    );
    mvcc_store.release_exclusive_tx(&exclusive_tx_id);
}

/// The table the commit dependency tests write to. It has no schema entry; the
/// tests read and write its rows through `MvStore`.
const COMMIT_DEP_TABLE_ID: i64 = -2;

fn commit_dep_row_id(id: i64) -> RowID {
    RowID::new(COMMIT_DEP_TABLE_ID.into(), RowKey::Int(id))
}

fn commit_dep_row(id: i64, value: &str) -> Row {
    generate_simple_string_row(COMMIT_DEP_TABLE_ID.into(), id, value)
}

/// Commits row 1 with the value "initial".
fn commit_dep_insert_initial_row(db: &MvccTestDbNoConn) {
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();
    let tx_id = mvcc_store.begin_tx(conn.pager.load().clone()).unwrap();
    mvcc_store
        .insert(tx_id, commit_dep_row(1, "initial"))
        .unwrap();
    commit_tx(mvcc_store, &conn, tx_id).unwrap();
    conn.close().unwrap();
}

/// Updates row 1 to `value` in a new transaction and moves that transaction to
/// Preparing, as if it were in the middle of its commit. Its end_ts comes from
/// the global clock, so a transaction that begins later has begin_ts >= end_ts,
/// which is the speculative read condition (Hekaton Table 1).
fn commit_dep_begin_preparing_writer(
    mvcc_store: &Arc<crate::MvStore>,
    conn: &Arc<Connection>,
    value: &str,
) -> TxID {
    let tx_id = mvcc_store.begin_tx(conn.pager.load().clone()).unwrap();
    assert!(mvcc_store.update(tx_id, commit_dep_row(1, value)).unwrap());
    mvcc_store.get_commit_timestamp(|ts| {
        mvcc_store
            .txs
            .get(&tx_id)
            .unwrap()
            .value()
            .shared
            .state
            .store(TransactionState::Preparing(ts));
    });
    tx_id
}

/// Completes the commit of a Preparing writer by hand: its row versions get
/// its end_ts, it becomes Committed, and its dependents' counters go down.
fn commit_dep_finish_writer_commit(mvcc_store: &Arc<crate::MvStore>, writer_tx_id: TxID) {
    let writer_tx = mvcc_store.txs.get(&writer_tx_id).unwrap();
    let writer_tx = writer_tx.value();
    let TransactionState::Preparing(end_ts) = writer_tx.shared.state.load() else {
        panic!("writer should be preparing");
    };
    for entry in mvcc_store.rows.iter() {
        let mut rvs = entry.value().write();
        for rv in rvs.iter_mut() {
            if rv.begin() == Some(TxTimestampOrID::TxID(writer_tx_id)) {
                rv.set_begin(Some(TxTimestampOrID::Timestamp(end_ts)));
            }
            if rv.end() == Some(TxTimestampOrID::TxID(writer_tx_id)) {
                rv.set_end(Some(TxTimestampOrID::Timestamp(end_ts)));
            }
        }
    }
    writer_tx
        .shared
        .state
        .store(TransactionState::Committed(end_ts));
    for dep_tx_id in writer_tx.commit_dep_set.lock().drain() {
        if let Some(dep_tx_entry) = mvcc_store.txs.get(&dep_tx_id) {
            dep_tx_entry
                .value()
                .commit_dep_counter
                .fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Reads the given rows in a new transaction on a new connection.
fn commit_dep_read_committed(db: &MvccTestDbNoConn, ids: &[i64]) -> Vec<Option<Row>> {
    let conn = db.connect();
    let mvcc_store = db.get_mvcc_store();
    let tx_id = mvcc_store.begin_tx(conn.pager.load().clone()).unwrap();
    let rows = ids
        .iter()
        .map(|id| mvcc_store.read(tx_id, &commit_dep_row_id(*id)).unwrap())
        .collect();
    mvcc_store.rollback_tx(tx_id, conn.pager.load().clone(), &conn, crate::MAIN_DB_ID);
    conn.close().unwrap();
    rows
}

/// The implementation maintains the intended invariant for this scenario.
#[test]
fn transaction_display() {
    let tx_id = 42;
    let begin_ts = 20250914;

    let empty_versions = || Arc::new(RwLock::new(empty_version_chain()));
    let write_set = Mutex::new({
        let mut write_set: WriteSet = WriteSet::new();
        write_set.push(RowID::new((-2).into(), RowKey::Int(11)), empty_versions());
        write_set.push(RowID::new((-2).into(), RowKey::Int(13)), empty_versions());
        write_set
    });

    let tx = Transaction {
        tx_id,
        begin_ts,
        write_set,
        header: RwLock::new(DatabaseHeader::default()),
        header_dirty: AtomicBool::new(false),
        savepoint_stack: RwLock::new(Vec::new()),
        pager_commit_lock_held: AtomicBool::new(false),
        log_appended: AtomicBool::new(false),
        commit_dep_counter: AtomicU64::new(0),
        commit_dep_set: Mutex::new(HashSet::default()),
        holds_blocking_checkpoint_read: AtomicBool::new(false),
        shared: Arc::new(super::TxSharedState::new(
            TransactionState::Preparing(20250915),
            super::ReadTracking::Off,
        )),
        read_mark: crate::mvcc::database::WalPos::ORIGIN,
        created_table_ids: Mutex::new(Vec::new()),
        portable_logical_changes: false,
    };

    let expected = "{ state: Preparing(20250915), id: 42, begin_ts: 20250914, write_set: [RowID { table_id: MVTableId(-2), row_id: Int(11) }, RowID { table_id: MVTableId(-2), row_id: Int(13) }] }";
    let output = format!("{tx}");
    assert_eq!(output, expected);
}

pub fn rng_from_time_or_env() -> (ChaCha8Rng, u64) {
    let seed = std::env::var("SEED").map_or(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
        |v| {
            v.parse()
                .expect("Failed to parse SEED environment variable as u64")
        },
    );
    let rng = ChaCha8Rng::seed_from_u64(seed as u64);
    (rng, seed as u64)
}

#[test]
fn test_checkpoint_index_writer_overwrites_existing_interior_key() {
    fn run_pager_until_done<T>(
        mut action: impl FnMut() -> IOResultOr<T>,
        pager: &Pager,
    ) -> Result<T> {
        loop {
            match action()? {
                IOResult::Done(value) => return Ok(value),
                IOResult::IO(io) => io.wait(pager.io.as_ref())?,
            }
        }
    }

    let db = MvccTestDb::new();
    let pager = db.conn.pager.load().clone();
    let index = crate::schema::Index {
        name: Ident::internal("testindex".to_string()),
        table_name: "test".to_string(),
        root_page: 0,
        columns: IndexColumn::new_many(vec!["id"]),
        unique: true,
        ephemeral: false,
        has_rowid: true,
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint: None,
        bound: None,
    };

    pager.begin_read_tx().unwrap();
    run_pager_until_done(
        || pager.begin_write_tx(crate::storage::wal::WalAutoActions::all_enabled()),
        pager.as_ref(),
    )
    .unwrap();
    let root_page = pager
        .io
        .block(|| pager.btree_create(&crate::storage::pager::CreateBTreeFlags::new_index()))
        .unwrap() as i64;
    let cursor = Arc::new(RwLock::new(
        BTreeCursor::new_index(pager.clone(), root_page, &index, index.columns.len()).unwrap(),
    ));

    for key in 1..=600 {
        let record =
            ImmutableRecord::from_values(&[Value::from_i64(key), Value::from_i64(key)], 2).unwrap();
        let seek_result = run_pager_until_done(
            || {
                cursor.write().seek(
                    crate::types::SeekKey::IndexKey(record.as_record_ref()),
                    crate::types::SeekOp::GE { eq_only: true },
                )
            },
            pager.as_ref(),
        )
        .unwrap();
        if matches!(seek_result, SeekResult::TryAdvance) {
            run_pager_until_done(|| cursor.write().next(), pager.as_ref()).unwrap();
        }
        run_pager_until_done(
            || {
                cursor
                    .write()
                    .insert(&BTreeKey::new_index_key(record.as_record_ref()))
            },
            pager.as_ref(),
        )
        .unwrap();
    }
    run_pager_until_done(
        || pager.commit_tx(&db.conn, db.conn.get_sync_mode(), true),
        pager.as_ref(),
    )
    .unwrap();

    pager.begin_read_tx().unwrap();
    let mut interior_key = None;
    for key in 1..=600 {
        let record =
            ImmutableRecord::from_values(&[Value::from_i64(key), Value::from_i64(key)], 2).unwrap();
        let seek_result = run_pager_until_done(
            || {
                cursor.write().seek(
                    crate::types::SeekKey::IndexKey(record.as_record_ref()),
                    crate::types::SeekOp::GE { eq_only: true },
                )
            },
            pager.as_ref(),
        )
        .unwrap();
        if matches!(seek_result, SeekResult::TryAdvance) {
            interior_key = Some(key);
            break;
        }
    }
    let interior_key = interior_key.expect("test setup should create an index interior key");
    let count_before = run_pager_until_done(|| cursor.write().count(), pager.as_ref()).unwrap();

    run_pager_until_done(
        || pager.begin_write_tx(crate::storage::wal::WalAutoActions::all_enabled()),
        pager.as_ref(),
    )
    .unwrap();
    let index_info = Arc::new(IndexInfo::new_from_index(&index).unwrap());
    let record = ImmutableRecord::from_values(
        &[Value::from_i64(interior_key), Value::from_i64(interior_key)],
        2,
    )
    .unwrap();
    let row_key =
        SortableIndexKey::new_from_payload_in(&record, index_info, crate::alloc::TursoAllocator)
            .unwrap();
    let row = Row::new_index_row(RowID::new(
        MVTableId::new(-42),
        RowKey::Record(Arc::new(row_key)),
    ));
    let mut write_row_sm = db
        .mvcc_store
        .write_row_to_pager(&row, cursor.clone(), true)
        .unwrap();
    loop {
        match write_row_sm.step(&()).unwrap() {
            IOResult::Done(()) => break,
            IOResult::IO(io) => io.wait(pager.io.as_ref()).unwrap(),
        }
    }
    run_pager_until_done(
        || pager.commit_tx(&db.conn, db.conn.get_sync_mode(), true),
        pager.as_ref(),
    )
    .unwrap();

    pager.begin_read_tx().unwrap();
    let count_after = run_pager_until_done(|| cursor.write().count(), pager.as_ref()).unwrap();
    assert_eq!(
        count_after, count_before,
        "checkpoint index writer should overwrite an existing interior key, not insert a duplicate"
    );
}

// ─── GC helpers ───────────────────────────────────────────────────────────

fn make_rv(begin: Option<TxTimestampOrID>, end: Option<TxTimestampOrID>) -> RowVersion {
    RowVersion {
        id: 0,
        begin: crate::mvcc::database::PackedTs::pack(begin),
        end: crate::mvcc::database::PackedTs::pack(end),
        data: generate_simple_string_row((-2).into(), 1, "gc_test").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    }
}

/// [`make_rv`] for a version a checkpoint already wrote to the B-tree, which is
/// what Rule 3 requires before it may drop the last SkipMap copy.
fn make_materialized_rv(
    begin: Option<TxTimestampOrID>,
    end: Option<TxTimestampOrID>,
) -> RowVersion {
    let mut rv = make_rv(begin, end);
    rv.set_materialized_at(crate::mvcc::database::WalPos {
        checkpoint_seq: 1,
        frame: 1,
    });
    rv
}

fn ts(v: u64) -> Option<TxTimestampOrID> {
    Some(TxTimestampOrID::Timestamp(v))
}

fn txid(v: u64) -> Option<TxTimestampOrID> {
    Some(TxTimestampOrID::TxID(v))
}

// ─── GC unit tests ───────────────────────────────────────────────────────

#[test]
/// Rolled-back transactions leave versions with begin=None, end=None. These are
/// invisible to every transaction and must be removed unconditionally by Rule 1.
fn test_gc_rule1_aborted_garbage_removed() {
    let mut versions: RowVersionChain = crate::alloc::vec![make_rv(None, None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1);
    assert!(versions.is_empty());
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Rule 1 removes only aborted garbage, leaving live and superseded versions intact.
fn test_gc_rule1_aborted_among_live_versions() {
    let mut versions: RowVersionChain = crate::alloc::vec![
        make_rv(ts(5), None),  // current
        make_rv(None, None),   // aborted
        make_rv(ts(3), ts(5)), // superseded
    ]
    .into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        2,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    // Only aborted removed; superseded has e=5 > lwm=2 so retained
    assert_eq!(dropped, 1);
    assert_eq!(versions.len(), 2);
    assert!(versions
        .iter()
        .all(|rv| rv.begin().is_some() || rv.end().is_some()));
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// A superseded version whose end timestamp is at or below the low-water mark is
/// invisible to all active readers. When a committed current version exists to
/// take over B-tree invalidation, the superseded version is safely removable.
fn test_gc_rule2_superseded_below_lwm_with_current() {
    // Superseded version (end=Timestamp(3)) below LWM=10, and there's a current version.
    let mut versions: RowVersionChain = crate::alloc::vec![
        make_rv(ts(3), ts(5)), // superseded, e=5 <= lwm=10
        make_rv(ts(5), None),  // current
    ]
    .into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1);
    assert_eq!(versions.len(), 1);
    assert!(versions[0].end().is_none()); // only current remains
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// A superseded version whose end timestamp exceeds the LWM may still be visible
/// to an active reader. It must be retained regardless of other conditions.
fn test_gc_rule2_superseded_above_lwm_retained() {
    // Superseded version (end=Timestamp(15)) above LWM=10 — must be retained.
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_rv(ts(3), ts(15)), make_rv(ts(15), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 2);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// When a row was deleted but the deletion hasn't been checkpointed to the B-tree
/// yet (e > ckpt_max), the tombstone is the only thing hiding the stale B-tree
/// row. Removing it would resurrect a deleted row. Must be retained.
fn test_gc_rule2_tombstone_guard_uncheckpointed() {
    // Tombstone: end is set, no current version, and e > ckpt_max.
    // Must be retained to prevent row resurrection via dual cursor.
    let mut versions: RowVersionChain = crate::alloc::vec![
        make_rv(ts(3), ts(5)), // tombstone (sole version, no current)
    ]
    .into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        2,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    // e=5 > ckpt_max=2, no current → tombstone guard retains it
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 1);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Once the deletion has been checkpointed (e <= ckpt_max), the B-tree no longer
/// contains the row, so the tombstone is safe to remove.
fn test_gc_rule2_tombstone_guard_checkpointed() {
    // Tombstone with e <= ckpt_max — deletion is checkpointed, safe to remove.
    let mut versions: RowVersionChain = crate::alloc::vec![make_rv(ts(3), ts(5))].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    // e=5 <= ckpt_max=5, e=5 <= lwm=10 → removable
    assert_eq!(dropped, 1);
    assert!(versions.is_empty());
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// A current version that's been checkpointed to B-tree, with no other versions in
/// the chain and no transaction open at all, is redundant. The dual cursor will
/// fall through to the B-tree which has identical data. Safe to remove.
fn test_gc_rule3_drop_current_when_in_btree() {
    // Single stamped current with b <= ckpt_max, and no transaction open
    // (lwm == u64::MAX).
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_materialized_rv(ts(5), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1);
    assert!(versions.is_empty());
}

/// Truncate Rule 3 matches Passive: sole stamped currents clear only when idle.
#[test]
fn test_gc_rule3_truncate_idle_only() {
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_materialized_rv(ts(5), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0, "open snapshot must block Truncate Rule 3 clear");
    assert_eq!(versions.len(), 1);

    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1);
    assert!(versions.is_empty());
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// A current version not yet checkpointed (b > ckpt_max) cannot be removed —
/// the B-tree doesn't have the data, so fallthrough would return stale results.
fn test_gc_rule3_not_checkpointed_retained() {
    // Single current version with b > ckpt_max — B-tree doesn't have it yet.
    // Nothing is open (lwm == u64::MAX), so ckpt_max is the only thing holding
    // this version back.
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_materialized_rv(ts(5), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        3,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 1);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Any finite LWM means some transaction is still open, and an open snapshot may
/// be running a dual-cursor scan that would lose this row if the chain emptied
/// under it. Rule 3 only fires when nothing is open, so this is retained.
fn test_gc_rule3_visible_to_active_tx_retained() {
    // Single stamped current, already inside ckpt_max, but a transaction is open.
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_materialized_rv(ts(5), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        5,
        10,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    // lwm=5 != u64::MAX, so a transaction is open and Rule 3 must not fire.
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 1);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// A current version cannot be removed before checkpoint has persisted it.
fn test_gc_rule3_current_retained_before_first_checkpoint() {
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_materialized_rv(ts(1), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 1);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Once checkpoint has persisted a sole current version, it becomes GC-eligible.
fn test_gc_rule3_current_collected_after_checkpoint() {
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_materialized_rv(ts(1), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1);
    assert_eq!(versions.len(), 0);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Rule 3 only drops the last remaining current version. After Rule 2 removes
/// superseded history, Rule 3 can then drop that current.
fn test_gc_rule3_after_history_reclaimed() {
    // Rule 3 only fires when exactly one version remains after rules 1 & 2.
    let mut versions: RowVersionChain =
        crate::alloc::vec![make_rv(ts(3), ts(5)), make_materialized_rv(ts(5), None)].into();
    // Both versions are inside ckpt_max and nothing is open, but the chain
    // starts with 2 entries. Rule 2 removes the superseded one
    // (has_current=true), then Rule 3 drops the remaining current.
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 2);
    assert!(versions.is_empty());
}

/// Rule 3 drops a sole current only once a checkpoint stamped it. A high
/// `ckpt_max` says a checkpoint ran, not that this row reached a B-tree leaf.
#[test]
fn test_gc_rule3_keeps_unstamped_current_and_drops_stamped_one() {
    let mut versions: RowVersionChain = crate::alloc::vec![make_rv(ts(5), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        10,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 1);

    versions[0].set_materialized_at(crate::mvcc::database::WalPos {
        checkpoint_seq: 1,
        frame: 7,
    });
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        10,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1);
    assert!(versions.is_empty());
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Versions referencing an active transaction (begin=TxID) represent uncommitted
/// inserts. They don't match any removal rule and must always be retained.
fn test_gc_txid_refs_retained() {
    // Versions with TxID (uncommitted) references are never collected.
    let mut versions: RowVersionChain = crate::alloc::vec![make_rv(txid(99), None)].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        u64::MAX,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 1);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Versions with end=TxID represent an uncommitted deletion. Rule 2 only matches
/// end=Timestamp, so these are never collected until the deleting tx resolves.
fn test_gc_txid_end_retained() {
    // end=TxID means the deletion is uncommitted; rule 2 only matches Timestamp.
    let mut versions: RowVersionChain = crate::alloc::vec![make_rv(ts(3), txid(50))].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        u64::MAX,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 1);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// A pending insert (begin=TxID) must NOT count as a "committed current version"
/// for the tombstone guard. If it rolled back, the tombstone would be the only
/// thing hiding the stale B-tree row, and removing it would resurrect deleted data.
fn test_gc_rule2_pending_insert_does_not_disable_tombstone_guard() {
    // A pending insert (begin=TxID, end=None) coexists with a tombstone.
    // has_current must NOT count the pending insert — if it rolls back,
    // the tombstone is the only thing hiding the B-tree row.
    let mut versions: RowVersionChain = crate::alloc::vec![
        make_rv(ts(3), ts(5)), // tombstone: deletion at e=5, not checkpointed (ckpt_max=2)
        make_rv(txid(99), None), // pending insert (uncommitted)
    ]
    .into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        2,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    // Tombstone must be retained: e=5 > ckpt_max=2, and pending insert doesn't count.
    // Only nothing changes (pending insert is not aborted garbage either).
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 2);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// When a committed current version exists (begin=Timestamp, end=None), it takes
/// over MVCC visibility from a non-B-tree superseded version. The tombstone guard
/// is no longer needed, so the superseded version can be safely removed.
fn test_gc_rule2_committed_current_disables_non_btree_tombstone_guard() {
    // A committed current version (begin=Timestamp, end=None) means the row
    // has a live successor — the tombstone can safely be removed.
    let mut versions: RowVersionChain = crate::alloc::vec![
        make_rv(ts(3), ts(5)), // superseded, e=5 <= lwm=10
        make_rv(ts(5), None),  // committed current
    ]
    .into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        2,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    // Superseded removed (has_current=true for committed version), current remains.
    assert_eq!(dropped, 1);
    assert_eq!(versions.len(), 1);
    assert!(versions[0].end().is_none());
}

/// A B-tree-resident version whose ending timestamp has not been checkpointed
/// still records a required physical B-tree delete or overwrite. A committed
/// replacement can hide it from readers but cannot make it GC-eligible until
/// checkpoint makes that physical change durable.
#[test]
fn test_gc_rule2_btree_resident_marker_with_current_retained_until_checkpoint() {
    let mut tombstone = make_rv(None, ts(5));
    tombstone.btree_resident = true;
    let current = make_materialized_rv(ts(5), None);
    let mut versions: RowVersionChain = crate::alloc::vec![tombstone, current.clone()].into();

    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        2,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 2);
    assert!(versions[0].btree_resident);

    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 2);
    assert!(versions.is_empty());

    let mut rewritten_btree_row = make_rv(ts(3), ts(5));
    rewritten_btree_row.btree_resident = true;
    let mut versions: RowVersionChain = crate::alloc::vec![rewritten_btree_row, current].into();

    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        2,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 2);
    assert!(versions[0].btree_resident);

    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 2);
    assert!(versions.is_empty());
}

/// A superseded version whose insert was checkpointed (begin <= ckpt_max) is
/// physically in the B-tree even when its `btree_resident` flag is unset (the
/// flag is only seeded by the dual cursor, not by checkpoint). Until its
/// overwrite/delete is checkpointed (end > ckpt_max), it must be retained even
/// with a committed current replacement: the checkpointer derives DB-file
/// existence from begin/end timestamps against the durable boundary, so
/// removing this version would make a later delete skip the B-tree write and
/// resurrect the row (issue #7638).
#[test]
fn test_gc_rule2_checkpointed_insert_with_current_retained_until_checkpoint() {
    // begin=2 <= ckpt_max=2 (insert checkpointed), end=5 > ckpt_max (overwrite not).
    let checkpointed_btree_row = make_rv(ts(2), ts(5));
    let current = make_materialized_rv(ts(5), None);
    let mut versions: RowVersionChain = crate::alloc::vec![checkpointed_btree_row, current].into();

    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        2,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 2);

    // Once the overwrite is checkpointed (end <= ckpt_max), both versions are
    // reclaimable (rule 2 for the superseded, rule 3 for the current).
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 2);
    assert!(versions.is_empty());
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// B-tree tombstones (begin=None, end=e) represent rows that existed in the B-tree
/// before MVCC was enabled and were then deleted. Before checkpoint writes the
/// deletion, the tombstone hides the stale B-tree row. After checkpoint, it's safe
/// to remove. Tests the full lifecycle: retained → checkpointed → collected.
fn test_gc_rule2_btree_tombstone_lifecycle() {
    // B-tree tombstone: begin=None, end=Timestamp(e) where e > 0.
    // Represents a row deleted in MVCC that existed in B-tree before MVCC.
    // Before checkpoint (ckpt_max < e): tombstone must be retained.
    let mut versions: RowVersionChain = crate::alloc::vec![make_rv(None, ts(5))].into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        3,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0, "tombstone retained: e=5 > ckpt_max=3");
    assert_eq!(versions.len(), 1);

    // After checkpoint (ckpt_max >= e): tombstone is collected.
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1, "tombstone collected: e=5 <= ckpt_max=5");
    assert_eq!(versions.len(), 0);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// Rule 3 must never fire when superseded versions remain in the chain — removing
/// the current version would leave orphaned superseded versions that "poison" the
/// dual cursor, making it hide the B-tree row without providing a replacement.
fn test_gc_rule3_not_firing_with_unremovable_superseded() {
    // Two versions: superseded with e > lwm (can't remove), and current.
    // Rule 2 can't remove the superseded one, so 2 versions remain.
    // Rule 3 needs a single remaining current, so it must NOT fire.
    let mut versions: RowVersionChain = crate::alloc::vec![
        make_rv(ts(3), ts(15)),             // e=15 > lwm=10 — retained
        make_materialized_rv(ts(15), None), // current
    ]
    .into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        20,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
    assert_eq!(versions.len(), 2);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// GC on an empty version chain is a no-op. Verifies no panics or off-by-one errors.
fn test_gc_noop_on_empty() {
    let mut versions = empty_version_chain();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        10,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 0);
}

/// Garbage collection removes only versions that are provably unreachable and keeps versions still required for visibility and safety.
#[test]
/// All three rules fire together with nothing open: aborted garbage (Rule 1), two
/// checkpointed superseded versions with a committed current (Rule 2), and the sole
/// surviving stamped current inside `ckpt_max` (Rule 3). The chain is fully reclaimed.
fn test_gc_combined_rules() {
    let mut versions: RowVersionChain = crate::alloc::vec![
        make_rv(None, None),   // aborted → rule 1
        make_rv(ts(1), ts(3)), // superseded, e=3 <= ckpt_max=5 → rule 2 (has_current=true)
        make_rv(ts(3), ts(5)), // superseded, e=5 <= ckpt_max=5 → rule 2
        // current, stamped, b=5 <= ckpt_max=5, nothing open → rule 3
        make_materialized_rv(ts(5), None),
    ]
    .into();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        u64::MAX,
        5,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 4);
    assert!(versions.is_empty());
}

/// GC trims chains with retain()/clear(), which keeps the Vec's allocation.
/// After a burst of versions is collected, the chain's capacity must be
/// released down to a quarter of its previous value (deliberately not to fit)
/// so a hot row doesn't pin its peak allocation forever.
#[test]
fn test_gc_shrinks_version_chain_capacity() {
    let make_version = |begin, end| RowVersion {
        id: 0,
        begin: crate::mvcc::database::PackedTs::pack(begin),
        end: crate::mvcc::database::PackedTs::pack(end),
        data: generate_simple_string_row((-2).into(), 1, "shrink").data,
        btree_resident: false,
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    };

    // One committed current version that survives GC (b=1 > ckpt_max=0, so
    // rule 3 doesn't fire), plus a burst of aborted garbage (always removed).
    let mut versions: RowVersionChain<TursoAllocator> =
        std::iter::once(make_version(Some(TxTimestampOrID::Timestamp(1)), None))
            .chain((0..1023).map(|_| make_version(None, None)))
            .try_collect()
            .unwrap();
    let capacity_before = versions.capacity();
    assert!(capacity_before >= 1024);

    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        0,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1023);
    assert_eq!(versions.len(), 1);
    assert!(
        versions.capacity() <= capacity_before / 4,
        "chain capacity should shrink to a quarter of {capacity_before}, got {}",
        versions.capacity()
    );

    // A chain emptied entirely also releases its allocation.
    let mut versions: RowVersionChain<TursoAllocator> = (0..1024)
        .map(|_| make_version(None, None))
        .try_collect()
        .unwrap();
    let capacity_before = versions.capacity();
    let dropped = MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        0,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert_eq!(dropped, 1024);
    assert!(versions.is_empty());
    assert!(
        versions.capacity() <= capacity_before / 4,
        "empty chain capacity should shrink to a quarter of {capacity_before}, got {}",
        versions.capacity()
    );

    // Small chains are not worth a realloc: capacity at or below the minimum
    // threshold is left untouched even when fully emptied.
    let mut small: RowVersionChain<TursoAllocator> =
        <RowVersionChain<TursoAllocator> as TursoTryWithCapacityExt>::try_with_capacity_ext(16)
            .unwrap();
    small.push(make_version(None, None));
    let capacity_before = small.capacity();
    MvStore::<MvccClock>::gc_version_chain(
        &mut small,
        0,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    assert!(small.is_empty());
    // A `Vec` keeps a small allocation. The stable build keeps one version
    // inline, so its chain frees the buffer when one version or none remains.
    #[cfg(nightly)]
    assert_eq!(small.capacity(), capacity_before);
    #[cfg(not(nightly))]
    {
        assert_eq!(capacity_before, 16);
        assert_eq!(small.capacity(), 1);
    }
}

/// Most chains hold one version. The stable build stores that version inside
/// the chain, in the allocation of the `Arc` of the chain, so a new row needs
/// no second allocation.
#[cfg(not(nightly))]
#[test]
fn test_one_version_is_stored_inside_its_chain() {
    let store = empty_mv_store();
    let table_id: MVTableId = (-2).into();
    let row_id = RowID::new(table_id, RowKey::Int(1));
    let tx: TxID = 1;
    store.txs.insert(
        tx,
        new_tx_in::<crate::alloc::DynAllocator>(tx, 1, TransactionState::Active),
    );
    store
        .insert(tx, generate_simple_string_row(table_id, 1, "version_0"))
        .unwrap();
    let entry = store.rows.get(&row_id).unwrap();
    let versions = entry.value().read();
    let chain_start = std::ptr::addr_of!(*versions) as usize;
    let chain = chain_start..chain_start + std::mem::size_of_val(&*versions);
    assert!(chain.contains(&(versions.as_ptr() as usize)));
}

/// An MVCC store that belongs to no database.
fn empty_mv_store() -> crate::MvStore {
    MvStore::new_in(
        MvccClock::new(),
        test_mvcc_storage("empty-mv-store.db-log"),
        crate::alloc::DynAllocator::default(),
        false,
    )
    .unwrap()
}

/// A version chain stores its versions inline, so the size of `RowVersion` is a
/// large part of the heap that MVCC uses for each row. The nightly build stores
/// an allocator in each payload, so its sizes are different.
#[cfg(not(nightly))]
#[test]
fn test_row_version_size() {
    assert_eq!(std::mem::size_of::<WalPos>(), 12);
    assert_eq!(std::mem::size_of::<RowVersion>(), 56);
}

/// A version does not store its column count. It reads the count from its
/// record, and a tombstone with an empty payload has no columns.
#[test]
fn test_row_version_column_count_comes_from_the_record() {
    let id = RowID::new(MVTableId::from(-2), RowKey::Int(1));
    let record =
        ImmutableRecord::from_values(&[Value::from_i64(7), Value::build_text("seven")], 2).unwrap();
    let row = Row::new_table_row(id.clone(), record.as_blob()).unwrap();
    let version = RowVersion::new(
        1,
        Some(TxTimestampOrID::Timestamp(1)),
        None,
        row.data,
        false,
    );
    assert_eq!(version.column_count(&id), 2);
    let empty = Row::new_table_row(id.clone(), &[]).unwrap();
    let tombstone = RowVersion::new(
        2,
        None,
        Some(TxTimestampOrID::Timestamp(2)),
        empty.data,
        true,
    );
    assert_eq!(tombstone.column_count(&id), 0);
}

/// Inline GC must never run concurrently with a stop-the-world checkpoint:
/// the checkpoint reads version chains to flush them to the B-tree and removes
/// empty slots, so a concurrent GC mutating those chains would corrupt the
/// on-disk image (e.g. drop an index version before the checkpoint flushed it,
/// leaving a table row without its index entry). `gc_incremental` enforces this
/// by holding the checkpoint read lock; if the checkpoint holds the write lock,
/// GC must skip entirely. Regression test for the Antithesis integrity-check
/// failure ("row N missing from index ...").
#[test]
fn test_gc_incremental_skips_while_checkpoint_holds_write_lock() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();

    // One reclaimable superseded version (insert+commit, then update+commit).
    let tx = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();
    db.mvcc_store
        .insert(tx, generate_simple_string_row(table_id, 1, "v1"))
        .unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();
    let tx = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();
    db.mvcc_store
        .update(tx, generate_simple_string_row(table_id, 1, "v2"))
        .unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx).unwrap();
    // No active txns -> all reader read-locks released, LWM = MAX.
    assert_eq!(db.mvcc_store.compute_lwm(), u64::MAX);

    let row_id = RowID::new(table_id, RowKey::Int(1));

    // Simulate a stop-the-world checkpoint by taking the write lock.
    assert!(
        db.mvcc_store.blocking_checkpoint_lock.write(),
        "no readers should remain after commits, so write lock is acquirable"
    );

    // GC cannot take the read lock -> it must skip and reclaim nothing.
    assert_eq!(
        db.mvcc_store
            .gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC),
        0,
        "GC must not run while a checkpoint holds the write lock"
    );
    assert_eq!(
        db.mvcc_store
            .rows
            .get(&row_id)
            .unwrap()
            .value()
            .read()
            .len(),
        2,
        "superseded version must survive while the checkpoint holds the lock"
    );

    // Once the checkpoint releases, GC runs and reclaims the superseded version.
    db.mvcc_store.blocking_checkpoint_lock.unlock();
    assert_eq!(
        db.mvcc_store
            .gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC),
        1,
        "GC runs once the checkpoint lock is released"
    );
    assert_eq!(
        db.mvcc_store
            .rows
            .get(&row_id)
            .unwrap()
            .value()
            .read()
            .len(),
        1
    );
}

/// SkipMap `read` after incremental GC on a chain no checkpoint wrote. Dropping
/// the sole current here would make this return None.
#[test]
fn test_gc_incremental_keeps_held_reader_row() {
    let db = MvccTestDb::new();
    let table_id: MVTableId = (-2).into();
    let row_id = RowID::new(table_id, RowKey::Int(1));

    let tx1 = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();
    let row = generate_simple_string_row(table_id, 1, "keep_me");
    db.mvcc_store.insert(tx1, row.clone()).unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    db.mvcc_store
        .durable_txid_max
        .store(u64::MAX, Ordering::SeqCst);

    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.pager.load().clone()).unwrap();
    assert_eq!(db.mvcc_store.read(tx2, &row_id).unwrap().unwrap(), row);

    db.mvcc_store
        .gc_incremental(MvStore::<MvccClock>::MAX_CHAINS_PER_GC);
    db.mvcc_store.drop_unused_row_versions();

    assert_eq!(
        db.mvcc_store.read(tx2, &row_id).unwrap().unwrap(),
        row,
        "held reader still reads the current version"
    );
    let versions = db.mvcc_store.rows.get(&row_id).unwrap();
    let versions = versions.value().read();
    assert_eq!(versions.len(), 1);
    assert_eq!(
        versions[0].materialized_at(),
        crate::mvcc::database::WalPos::ORIGIN
    );
    assert_eq!(versions[0].end(), None);
}

// ─── GC quickcheck property tests ────────────────────────────────────────

/// Represents a version chain entry for quickcheck.
#[derive(Debug, Clone)]
struct ArbitraryVersionChain {
    versions: RowVersionChain<TursoAllocator>,
    lwm: u64,
    ckpt_max: u64,
}

/// Generates RowVersions matching realistic MVCC states.
/// Only produces valid (begin, end) combinations that can actually occur.
fn arbitrary_row_version(g: &mut Gen) -> RowVersion {
    // Weight toward realistic states:
    // 32% current (Timestamp, None), 24% superseded (Timestamp, Timestamp),
    // 8% aborted (None, None), 8% pending insert (TxID, None),
    // 8% pending delete (Timestamp, TxID), 20% B-tree tombstone (None, Timestamp)
    let kind = u8::arbitrary(g) % 25;
    let (begin, end) = match kind {
        0..=7 => {
            // Current committed version
            let b = u64::arbitrary(g) % 20 + 1;
            (Some(TxTimestampOrID::Timestamp(b)), None)
        }
        8..=13 => {
            // Superseded version
            let b = u64::arbitrary(g) % 15 + 1;
            let e = b + u64::arbitrary(g) % 10 + 1;
            (
                Some(TxTimestampOrID::Timestamp(b)),
                Some(TxTimestampOrID::Timestamp(e)),
            )
        }
        14..=15 => {
            // Aborted garbage
            (None, None)
        }
        16..=17 => {
            // Pending insert
            let t = u64::arbitrary(g) % 20 + 1;
            (Some(TxTimestampOrID::TxID(t)), None)
        }
        18..=19 => {
            // Pending delete
            let b = u64::arbitrary(g) % 15 + 1;
            let t = u64::arbitrary(g) % 20 + 1;
            (
                Some(TxTimestampOrID::Timestamp(b)),
                Some(TxTimestampOrID::TxID(t)),
            )
        }
        20..=24 => {
            // B-tree tombstone (begin=None, end=e) — row existed before MVCC, then deleted
            let e = u64::arbitrary(g) % 20 + 1;
            (None, Some(TxTimestampOrID::Timestamp(e)))
        }
        _ => unreachable!(),
    };

    RowVersion {
        id: 0,
        begin: crate::mvcc::database::PackedTs::pack(begin),
        end: crate::mvcc::database::PackedTs::pack(end),
        data: generate_simple_string_row((-2).into(), 1, "qc").data,
        btree_resident: bool::arbitrary(g),
        materialized_at: crate::mvcc::database::WalPos::ORIGIN,
    }
}

impl Arbitrary for ArbitraryVersionChain {
    fn arbitrary(g: &mut Gen) -> Self {
        // 1..8 versions (no empty chains — they trivially pass all properties)
        let len = usize::arbitrary(g) % 8 + 1;
        let versions: RowVersionChain<TursoAllocator> = (0..len)
            .map(|_| arbitrary_row_version(g))
            .try_collect()
            .unwrap();
        // Include boundary values with ~20% probability each.
        let lwm = match u8::arbitrary(g) % 5 {
            0 => 0,
            1 => u64::MAX, // blocking checkpoint case
            _ => u64::arbitrary(g) % 30,
        };
        let ckpt_max = match u8::arbitrary(g) % 5 {
            0 => 0,        // no checkpoint has run
            1 => u64::MAX, // everything checkpointed
            _ => u64::arbitrary(g) % 30,
        };
        Self {
            versions,
            lwm,
            ckpt_max,
        }
    }
}

/// The COMMIT check of an open transaction reads only the versions in memory.
/// So GC must not change what the check finds, for each LWM at or below the
/// snapshot of the transaction.
#[test]
fn gc_keeps_what_the_commit_check_of_an_open_transaction_finds() {
    let store = empty_mv_store();
    let mut removed = 0;

    for seed in 0..20_000 {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let ckpt_max = rng.random_range(0..25);
        let (mut versions, last_ts) = random_history_of_a_key(&mut rng, ckpt_max);
        let begin_ts = rng.random_range(0..=last_ts);
        let end_ts = last_ts + 1;
        let lwm = begin_ts.saturating_sub(rng.random_range(0..4));
        let passive = rng.random_bool(0.5);
        let tx = new_tx_in::<crate::alloc::DynAllocator>(
            1,
            begin_ts,
            TransactionState::Preparing(end_ts),
        );
        let changes = |versions: &[RowVersion]| {
            [
                read_set::CommitCheck::AnyChange,
                read_set::CommitCheck::KeyExistence,
            ]
            .map(|check| store.key_changed(&tx, end_ts, check, versions))
        };
        let changes_before = changes(&versions);
        removed += MvStore::<MvccClock>::gc_version_chain(
            &mut versions,
            lwm,
            ckpt_max,
            passive,
            WalPos::STAGED,
        );
        assert_eq!(
            changes(&versions),
            changes_before,
            "seed {seed}: begin_ts {begin_ts}, lwm {lwm}, ckpt_max {ckpt_max}, passive {passive}, left {versions:?}"
        );
    }

    assert!(removed > 5_000, "GC removed only {removed} versions");
}

/// The versions of a key that committed transactions inserted, updated and
/// deleted, and the timestamp of the last of them. The key can have a B-tree
/// row from before the first of them. A checkpoint wrote each change up to
/// `ckpt_max`.
fn random_history_of_a_key(
    rng: &mut ChaCha8Rng,
    ckpt_max: u64,
) -> (RowVersionChain<TursoAllocator>, u64) {
    let mut versions = Vec::new();
    let mut push = |begin: Option<u64>, end: Option<u64>| {
        let pack = |ts: Option<u64>| {
            crate::mvcc::database::PackedTs::pack(ts.map(TxTimestampOrID::Timestamp))
        };
        let last_change = end.or(begin).expect("a version began or ended");
        versions.push(RowVersion {
            id: versions.len() as u64,
            begin: pack(begin),
            end: pack(end),
            data: generate_simple_string_row((-2).into(), 1, "history").data,
            btree_resident: begin.is_none(),
            materialized_at: if last_change <= ckpt_max {
                WalPos::from_pair((1, 1))
            } else {
                WalPos::ORIGIN
            },
        });
    };
    // The row that exists now, as the begin of its version. A B-tree row has no
    // begin.
    let mut current = rng.random_bool(0.5).then_some(None);
    let mut ts = 0;

    for _ in 0..rng.random_range(1..7) {
        ts += rng.random_range(1..4);
        let row_exists = match current {
            Some(begin) => {
                push(begin, Some(ts));
                rng.random_bool(0.6)
            }
            None => true,
        };
        current = row_exists.then_some(Some(ts));
    }

    if let Some(Some(begin)) = current {
        push(Some(begin), None);
    }

    (versions.into_iter().try_collect().unwrap(), ts)
}

/// GC only removes versions — it never synthesizes new ones. For any input chain,
/// the output must be a subset (same length or shorter).
#[quickcheck]
fn prop_gc_never_increases_version_count(chain: ArbitraryVersionChain) -> bool {
    let before = chain.versions.len();
    let mut versions = chain.versions;
    MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    versions.len() <= before
}

/// Running GC twice with the same LWM and ckpt_max must produce the same result
/// as running it once. A non-idempotent GC would indicate that GC output triggers
/// further removals on re-evaluation, which means the first pass missed something.
/// Compares actual version content (begin/end), not just chain length.
#[quickcheck]
fn prop_gc_is_idempotent(chain: ArbitraryVersionChain) -> bool {
    let mut v1 = chain.versions.clone();
    MvStore::<MvccClock>::gc_version_chain(
        &mut v1,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    let snapshot = v1.clone();
    MvStore::<MvccClock>::gc_version_chain(
        &mut v1,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    // Compare content, not just length — a swap bug would pass a length-only check.
    v1.len() == snapshot.len()
        && v1
            .iter()
            .zip(snapshot.iter())
            .all(|(a, b)| a.begin() == b.begin() && a.end() == b.end())
}

/// Aborted garbage (begin=None, end=None) is invisible to every transaction and
/// has no B-tree implications. GC must remove all of it unconditionally (Rule 1).
/// No aborted garbage should survive a GC pass, regardless of LWM or ckpt_max.
#[quickcheck]
fn prop_gc_removes_all_aborted_garbage(chain: ArbitraryVersionChain) -> bool {
    let mut versions = chain.versions;
    MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    versions
        .iter()
        .all(|rv| !matches!((&rv.begin(), &rv.end()), (None, None)))
}

/// Uncommitted inserts (begin=TxID, end=None) belong to an in-flight transaction.
/// GC cannot know whether it will commit or abort, so it must never touch them.
/// Verifies all such versions survive GC regardless of other chain contents.
#[quickcheck]
fn prop_gc_retains_txid_begins(chain: ArbitraryVersionChain) -> bool {
    let txid_begins_before: usize = chain
        .versions
        .iter()
        .filter(|rv| matches!(&rv.begin(), Some(TxTimestampOrID::TxID(_))) && rv.end().is_none())
        .count();
    let mut versions = chain.versions;
    MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    let txid_begins_after: usize = versions
        .iter()
        .filter(|rv| matches!(&rv.begin(), Some(TxTimestampOrID::TxID(_))) && rv.end().is_none())
        .count();
    // Active uncommitted versions (begin=TxID, end=None) are never aborted garbage
    // and don't match rule 2 or 3, so they should be retained.
    txid_begins_after == txid_begins_before
}

/// Uncommitted deletions (end=TxID) represent a pending delete by an in-flight
/// transaction. Rule 2 only matches end=Timestamp, so these must be retained.
/// Verifies GC never removes versions with TxID end markers.
#[quickcheck]
fn prop_gc_retains_txid_ends(chain: ArbitraryVersionChain) -> bool {
    // Versions with end=TxID and non-None begin are not matched by any removal
    // rule (rule 1 requires (None,None), rule 2 requires end=Timestamp).
    let filter = |rv: &&RowVersion| {
        matches!(&rv.end(), Some(TxTimestampOrID::TxID(_))) && rv.begin().is_some()
    };
    let txid_ends_before: usize = chain.versions.iter().filter(filter).count();
    let mut versions = chain.versions;
    MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    let txid_ends_after: usize = versions.iter().filter(filter).count();
    txid_ends_after == txid_ends_before
}

/// Current versions (begin=Timestamp(b), end=None) are not removable before they
/// are checkpointed. Forces ckpt_max=0 and verifies all committed current versions
/// survive.
#[quickcheck]
fn prop_gc_current_versions_protected_before_checkpoint(chain: ArbitraryVersionChain) -> bool {
    let current_before: usize = chain
        .versions
        .iter()
        .filter(|rv| {
            matches!(
                (&rv.begin(), &rv.end()),
                (Some(TxTimestampOrID::Timestamp(_)), None)
            )
        })
        .count();
    let mut versions = chain.versions;
    MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        chain.lwm,
        0,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );
    let current_after: usize = versions
        .iter()
        .filter(|rv| {
            matches!(
                (&rv.begin(), &rv.end()),
                (Some(TxTimestampOrID::Timestamp(_)), None)
            )
        })
        .count();
    current_after == current_before
}

/// When a row has been deleted but the deletion isn't checkpointed yet, the
/// tombstone (superseded version with end > ckpt_max) is the only thing preventing
/// the dual cursor from reading a stale B-tree row. If GC empties such a chain,
/// the deleted row reappears. Verifies GC never empties a chain that has
/// uncheckpointed tombstones and no committed current version to take over.
#[quickcheck]
fn prop_gc_tombstone_guard_preserves_btree_safety(chain: ArbitraryVersionChain) -> bool {
    // If a chain has only superseded versions (no committed current) and at
    // least one has e > ckpt_max, GC must not empty the chain — removing all
    // versions would let the dual cursor fall through to a stale B-tree row.
    let mut versions = chain.versions.clone();
    MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );

    // Check: if pre-GC chain had no committed current version AND had a
    // superseded version with e > ckpt_max, post-GC chain must not be empty.
    let had_committed_current = chain
        .versions
        .iter()
        .any(|rv| rv.end().is_none() && matches!(&rv.begin(), Some(TxTimestampOrID::Timestamp(_))));
    let had_uncheckpointed_tombstone = chain
        .versions
        .iter()
        .any(|rv| matches!(&rv.end(), Some(TxTimestampOrID::Timestamp(e)) if *e > chain.ckpt_max));
    // Only non-garbage versions matter (aborted garbage is always removed first)
    let had_non_garbage = chain
        .versions
        .iter()
        .any(|rv| !matches!((&rv.begin(), &rv.end()), (None, None)));

    if !had_committed_current && had_uncheckpointed_tombstone && had_non_garbage {
        !versions.is_empty()
    } else {
        true // no constraint in this case
    }
}

/// Superseded versions without a committed current version are dangerous — their
/// presence tells the dual cursor "this row was modified" but there's no current
/// version to serve reads. GC must only leave such orphans when they're justifiably
/// retained: still visible to a reader (e > lwm), guarding an uncheckpointed
/// deletion (e > ckpt_max).
#[quickcheck]
fn prop_gc_no_orphaned_superseded_versions(chain: ArbitraryVersionChain) -> bool {
    // After GC, if a chain has superseded versions without a committed current
    // version, each superseded version must be justifiably retained:
    // - e > lwm (Rule 2 didn't fire — still visible to some reader)
    // - e > ckpt_max (tombstone guard — deletion not yet in B-tree)
    let mut versions = chain.versions;
    MvStore::<MvccClock>::gc_version_chain(
        &mut versions,
        chain.lwm,
        chain.ckpt_max,
        false,
        crate::mvcc::database::WalPos::STAGED,
    );

    let has_committed_current = versions
        .iter()
        .any(|rv| rv.end().is_none() && matches!(&rv.begin(), Some(TxTimestampOrID::Timestamp(_))));
    let has_superseded = versions.iter().any(|rv| {
        matches!(
            (&rv.begin(), &rv.end()),
            (
                Some(TxTimestampOrID::Timestamp(_)),
                Some(TxTimestampOrID::Timestamp(_))
            )
        )
    });

    if has_superseded && !has_committed_current {
        versions
            .iter()
            .filter(|rv| {
                matches!(
                    (&rv.begin(), &rv.end()),
                    (
                        Some(TxTimestampOrID::Timestamp(_)),
                        Some(TxTimestampOrID::Timestamp(_))
                    )
                )
            })
            .all(|rv| {
                if let Some(TxTimestampOrID::Timestamp(e)) = &rv.end() {
                    *e > chain.lwm || *e > chain.ckpt_max
                } else {
                    false
                }
            })
    } else {
        true
    }
}

#[cfg(feature = "conn_raw_api")]
#[test]
fn test_mvcc_portable_changes_encoder_matches_metadata_wire_golden() {
    let mut builder = PortableLogicalBuilder::new();
    builder.add_metadata("client", "client-a").unwrap();
    builder
        .add_object_map(PortableObjectMapEntry {
            mv_table_id: -5,
            name: "items",
        })
        .unwrap();
    let encoded = builder.finish().unwrap();

    assert_eq!(
        encoded,
        vec![
            0x62, 0x06, b'c', b'l', b'i', b'e', b'n', b't', 0x62, 0x08, b'c', b'l', b'i', b'e',
            b'n', b't', b'-', b'a', 0x62, 0x05, b'i', b't', b'e', b'm', b's', 0x6a, 0x04, 0x08,
            0x09, // mv_table_id = -5
            0x10, 0x02, // name_ref = "items"
            0x72, 0x04, 0x08, 0x00, // metadata key_ref = "client"
            0x10, 0x01, // metadata value_ref = "client-a"
        ]
    );
}

/// `begin_tx`'s schema-generation gate: a begin whose caller validated its prepared schema at a
/// generation that no longer matches the store's current `schema_generation` (a passive checkpoint
/// republished roots in the begin window) must fail with `SchemaUpdated` so the statement
/// reprepares rather than begin against stale physical roots. A matching generation (or no gate)
/// begins normally.
#[test]
fn test_begin_tx_schema_generation_gate() {
    let db = MvccTestDb::new();
    let pager = db.conn.pager.load().clone();
    let generation = db.mvcc_store.schema_generation();

    // Matching generation: begins normally.
    let tx = db
        .mvcc_store
        .begin_tx_with_schema_generation(pager.clone(), Some(generation))
        .unwrap();
    db.mvcc_store
        .rollback_tx(tx, pager.clone(), &db.conn, crate::MAIN_DB_ID);

    // Stale (mismatched) generation: forced reprepare.
    let err = db
        .mvcc_store
        .begin_tx_with_schema_generation(pager.clone(), Some(generation + 1))
        .unwrap_err();
    assert!(
        matches!(err, LimboError::SchemaUpdated),
        "stale schema generation should force reprepare, got {err:?}"
    );

    // No gate: begins normally.
    let tx = db
        .mvcc_store
        .begin_tx_with_schema_generation(pager.clone(), None)
        .unwrap();
    db.mvcc_store
        .rollback_tx(tx, pager, &db.conn, crate::MAIN_DB_ID);
}

// https://github.com/tursodatabase/turso/issues/6752

// https://github.com/tursodatabase/turso/issues/6757

// https://github.com/tursodatabase/turso/issues/6755

/// Unlocking before `on_checkpoint_end` races writers and the next checkpoint.
#[test]
fn on_checkpoint_end_runs_before_blocking_checkpoint_unlock() {
    use crate::mvcc;
    use crate::mvcc::persistent_storage::DurableStorage;
    use crate::storage::wal::{CheckpointMode, TursoRwLock};
    use crate::{CheckpointResult, Result, IO};

    #[derive(Debug)]
    struct ObserveCheckpointEndStorage {
        inner: Arc<dyn DurableStorage>,
        /// Set after open; probed from `on_checkpoint_end`.
        lock: Mutex<Option<Arc<TursoRwLock>>>,
        lock_held_during_end: AtomicBool,
        end_called: AtomicBool,
    }

    impl ObserveCheckpointEndStorage {
        fn new(inner: Arc<dyn DurableStorage>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                lock: Mutex::new(None),
                lock_held_during_end: AtomicBool::new(false),
                end_called: AtomicBool::new(false),
            })
        }

        fn set_lock(&self, lock: Arc<TursoRwLock>) {
            *self.lock.lock() = Some(lock);
        }
    }

    #[turso_macros::delegate(to = *self.inner)]
    impl DurableStorage for ObserveCheckpointEndStorage {
        fn on_checkpoint_end(&self, r: Result<&CheckpointResult>) -> Result<()> {
            self.end_called.store(true, Ordering::Release);
            let held = match self.lock.lock().as_ref() {
                Some(lock) => {
                    // write() fails if the checkpoint still holds the lock.
                    if lock.write() {
                        lock.unlock();
                        false
                    } else {
                        true
                    }
                }
                None => false,
            };
            self.lock_held_during_end.store(held, Ordering::Release);
            self.inner.on_checkpoint_end(r)
        }
    }

    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let log_file = io
        .open_file("test.db-log", OpenFlags::default(), false)
        .unwrap();
    let inner_storage: Arc<dyn DurableStorage> = Arc::new(mvcc::persistent_storage::Storage::new(
        log_file,
        io.clone(),
        None,
    ));
    let observe = ObserveCheckpointEndStorage::new(inner_storage);
    let db = Database::open(
        io,
        ":memory:",
        crate::OpenOptions::new(Arc::new(DialectThatCannotParse))
            .db_opts(DatabaseOpts::new().with_mvcc(true))
            .durable_storage(observe.clone() as Arc<dyn DurableStorage>),
    )
    .unwrap();

    let mv_store = db.get_mv_store().clone().unwrap();
    observe.set_lock(mv_store.blocking_checkpoint_lock.clone());

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx_id = mv_store
        .begin_exclusive_tx(conn.pager.load().clone(), None, &conn, None)
        .unwrap();
    mv_store
        .with_header_mut(|header| header.user_version = 1.into(), Some(&tx_id))
        .unwrap();
    commit_tx(mv_store.clone(), &conn, tx_id).unwrap();
    conn.checkpoint(CheckpointMode::Truncate {
        upper_bound_inclusive: None,
    })
    .unwrap();

    assert!(
        observe.end_called.load(Ordering::Acquire),
        "on_checkpoint_end must run for a successful truncate checkpoint"
    );
    assert!(
        observe.lock_held_during_end.load(Ordering::Acquire),
        "blocking_checkpoint_lock must still be held during on_checkpoint_end"
    );
    assert!(
        mv_store.blocking_checkpoint_lock.write(),
        "blocking_checkpoint_lock must be released after checkpoint returns"
    );
    mv_store.blocking_checkpoint_lock.unlock();
}

/// What this test checks: commit-time conflict validation reports a
/// write-write conflict, instead of panicking, when it meets an in-flight
/// B-tree tombstone whose writer has already been evicted from the live
/// transaction map into `finalized_tx_states`.
/// Why this matters: eviction (`remove_tx`) runs concurrently with other
/// transactions' commit validation. Validation reads the tombstone's TxID
/// marker first and looks the writer up second, so the writer can move maps
/// in between; this used to panic with "tombstone end TxID not found in txn
/// map" and take the process down. Found by the FTS concurrent-writers fuzz
/// soak.
#[test]
fn commit_validation_reports_conflict_for_evicted_tombstone_writer() {
    let db = MvccTestDb::new();

    // T1 creates the row so a version chain exists.
    let tx1 = db
        .mvcc_store
        .begin_tx(db.conn.pager.load().clone())
        .unwrap();
    db.mvcc_store
        .insert(tx1, generate_simple_string_row((-2).into(), 1, "original"))
        .unwrap();
    commit_tx(db.mvcc_store.clone(), &db.conn, tx1).unwrap();

    // T2 updates the row, putting it into T2's write set so T2's commit
    // walks this version chain.
    let conn2 = db
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let tx2 = db.mvcc_store.begin_tx(conn2.pager.load().clone()).unwrap();
    assert!(db
        .mvcc_store
        .update(tx2, generate_simple_string_row((-2).into(), 1, "updated"))
        .unwrap());

    // Recreate the state T2's validation observes mid-race: another
    // transaction deleted the B-tree-resident row, its tombstone still
    // carries the in-flight TxID marker, and the writer itself has already
    // committed and been evicted from `txs` into `finalized_tx_states`.
    let evicted_writer: TxID = 9999;
    db.mvcc_store
        .insert_finalized_tx_state(evicted_writer, 1000)
        .unwrap();
    let row_id = RowID {
        table_id: (-2).into(),
        row_id: RowKey::Int(1),
    };
    let entry = db.mvcc_store.rows.get(&row_id).unwrap();
    entry.value().write().push(RowVersion {
        id: 0,
        begin: PackedTs::pack(None),
        end: PackedTs::pack(Some(TxTimestampOrID::TxID(evicted_writer))),
        data: generate_simple_string_row((-2).into(), 1, "original").data,
        btree_resident: true,
        materialized_at: WalPos::ORIGIN,
    });
    drop(entry);

    // The evicted writer committed, so T2 must lose with a write-write
    // conflict — not a panic.
    assert!(matches!(
        commit_tx(db.mvcc_store.clone(), &conn2, tx2),
        Err(LimboError::WriteWriteConflict)
    ));
}

#[path = "group_commit_tests.rs"]
mod group_commit_tests;

fn empty_version_chain() -> RowVersionChain<TursoAllocator> {
    <RowVersionChain<TursoAllocator> as TursoVecInExt<RowVersion, TursoAllocator>>::new_in(
        TursoAllocator,
    )
}

#[cfg(shuttle)]
mod shuttle_tests {
    use super::*;
    use crate::thread;

    /// A passive checkpoint publish calls `record_rootpage_alloc` while a CREATE TABLE in
    /// another thread calls `get_next_table_id`. The bump must not move `next_table_id`
    /// up again, else one table id goes to two tables.
    #[test]
    fn shuttle_record_rootpage_alloc_races_get_next_table_id() {
        shuttle::check_random(
            || {
                let store = Arc::new(empty_mv_store());
                assert_eq!(store.next_table_id.load(Ordering::SeqCst), -2);
                let checkpoint = {
                    let store = store.clone();
                    thread::spawn(move || {
                        store.record_rootpage_alloc(MVTableId::from(-4), 4, 1, WalPos::ORIGIN);
                    })
                };
                let create_table = {
                    let store = store.clone();
                    thread::spawn(move || (0..4).map(|_| store.get_next_table_id()).collect())
                };
                checkpoint.join().unwrap();
                let mut ids: Vec<i64> = create_table.join().unwrap();
                ids.extend((0..3).map(|_| store.get_next_table_id()));
                let mut sorted = ids.clone();
                sorted.sort_unstable();
                sorted.dedup();
                assert_eq!(sorted.len(), ids.len(), "duplicate table ids: {ids:?}");
            },
            1000,
        );
    }
}
