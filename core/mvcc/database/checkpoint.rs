use crate::alloc::{
    ConcurrentAllocator, TryReserveError, TursoAllocator, TursoIteratorExt, TursoTryNewExt,
    TursoVecExt, Vec, ALLOC_ERR_MSG,
};
use crate::mvcc::clock::LogicalClock;
use crate::mvcc::database::{
    DeleteRowStateMachine, DialectStateRows, IndexRowsEntry, MVTableId, MvStore, RowID, RowKey,
    RowVersion, RowVersions, SortableIndexKey, TxTimestampOrID, WalPos, WriteRowStateMachine,
    MVCC_META_KEY_PERSISTENT_TX_TS_MAX, MVCC_META_TABLE_NAME, SQLITE_SCHEMA_MVCC_TABLE_ID,
};
use crate::mvcc::sqlite_schema_row::{
    state_table_root_pages, SqliteSchemaRow, SQLITE_SCHEMA_COLUMN_COUNT,
};
#[cfg(any(test, injected_yields))]
use crate::mvcc::yield_hooks::{ProvidesYieldContext, YieldContext, YieldPointMarker};
use crate::mvcc::yield_points::{inject_transition_failure, inject_transition_yield};
use crate::namespace::{mangle_name, NamespaceId};
use crate::schema::{Index, Schema, Table};
use crate::skiplist::base::RefEntry;
use crate::skiplist::comparator::{BasicComparator, Comparator};
use crate::skiplist::{SkipMap, SkiplistAllocator};
use crate::state_machine::{StateMachine, StateTransition, TransitionResult};
use crate::storage::btree::{BTreeCursor, CursorTrait};
use crate::storage::pager::CreateBTreeFlags;
use crate::storage::sqlite3_ondisk::DatabaseHeader;
use crate::storage::wal::{CheckpointMode, TursoRwLock, WalAutoActions};
use crate::sync::atomic::Ordering;
use crate::sync::Arc;
use crate::sync::RwLock;
use crate::types::IOResultOr;
use crate::types::{IOCompletions, IOResult, ImmutableRecord, ImmutableRecordRef};
use crate::{turso_assert, turso_assert_eq};
use crate::{
    CheckpointResult, Completion, Connection, Database, IOExt, LimboError, Pager, Result, SyncMode,
    TransactionState, Value,
};
use crossbeam_epoch as epoch;
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::num::NonZeroU64;
use std::ops::Bound;
#[cfg(any(test, injected_yields))]
use strum::EnumCount;
use turso_macros::spec;

use super::lookup_tx_state;
/// A checkpoint step that walks rows yields after it has visited this many, so that a large
/// store does not keep the caller from doing other work.
pub const COLLECT_PREEMPTION_THRESHOLD: usize = 1024;

macro_rules! with_mvcc_checkpoint_allocation_site {
    ($site:ident, $expr:expr) => {{
        #[cfg(feature = "allocation_metric")]
        let _turso_allocation_site_guard =
            crate::alloc::enter_allocation_site(crate::alloc::MvccCheckpointAllocationSite::$site);
        $expr
    }};
}

/// Root page of the `sqlite_schema` B-tree in the database file.
const SQLITE_SCHEMA_ROOT_PAGE: i64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CollectTablePhase {
    Schema,
    User,
    DirtyStamps,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CollectIndexPhase {
    Rows,
    DirtyStamps,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirtyMap {
    Table,
    Index,
}

fn sqlite_schema_row_range_start() -> RowID {
    RowID::new(SQLITE_SCHEMA_MVCC_TABLE_ID, RowKey::Int(i64::MIN))
}

fn sqlite_schema_row_range_bounds() -> (Bound<RowID>, Bound<RowID>) {
    (
        Bound::Included(sqlite_schema_row_range_start()),
        Bound::Unbounded,
    )
}

fn next_table_start(table_id: MVTableId) -> Option<RowID> {
    if table_id == SQLITE_SCHEMA_MVCC_TABLE_ID {
        return None;
    }
    let next = MVTableId::from(i64::from(table_id) + 1);
    Some(RowID::new(next, RowKey::Int(i64::MIN)))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct TableWalkCursor {
    last_visited: Option<RowID>,
    table_end: Option<RowID>,
}

impl TableWalkCursor {
    fn table_is_done(&self) -> bool {
        self.last_visited.is_some() && self.last_visited == self.table_end
    }
}

fn walk_table_keys<V, A: SkiplistAllocator>(
    map: &SkipMap<RowID, V, BasicComparator, A>,
    guard: &epoch::Guard,
    cursor: &mut TableWalkCursor,
    bounds: (Bound<RowID>, Bound<RowID>),
    mut visit: impl FnMut(&RowID, &V) -> Result<bool>,
) -> Result<bool> {
    loop {
        let lower = match &cursor.last_visited {
            None => bounds.0.clone(),
            Some(last) if cursor.table_is_done() => match next_table_start(last.table_id) {
                Some(start) => Bound::Included(start),
                None => return Ok(false),
            },
            Some(last) => Bound::Excluded(last.clone()),
        };
        if cursor.table_end.is_none() || cursor.table_is_done() {
            let Some(table_end) =
                last_key_of_first_table(map, guard, (lower.clone(), bounds.1.clone()))
            else {
                return Ok(false);
            };
            cursor.table_end = Some(table_end);
        }
        let table_end = cursor.table_end.clone().expect("set above");
        let mut range = map.range((lower, Bound::Included(table_end.clone())));
        while let Some(pinned) = range.inner.next(guard) {
            let entry = CollectEntry::new(pinned, guard);
            cursor.last_visited = Some(entry.key().clone());
            if visit(entry.key(), entry.value())? {
                return Ok(true);
            }
        }
        cursor.last_visited = Some(table_end);
    }
}

fn last_key_of_first_table<V, A: SkiplistAllocator>(
    map: &SkipMap<RowID, V, BasicComparator, A>,
    guard: &epoch::Guard,
    bounds: (Bound<RowID>, Bound<RowID>),
) -> Option<RowID> {
    let first = CollectEntry::new(map.range(bounds).inner.next(guard)?, guard);
    let table_bounds = (
        Bound::Included(first.key().clone()),
        match next_table_start(first.key().table_id) {
            Some(start) => Bound::Excluded(start),
            None => Bound::Unbounded,
        },
    );
    let last = map
        .range(table_bounds)
        .inner
        .next_back(guard)
        .map(|last| CollectEntry::new(last, guard).key().clone());
    Some(last.unwrap_or_else(|| first.key().clone()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointState {
    PrepareCheckpoint,
    AcquireLock,
    BuildLocalSchemaView,
    CollectTableRows,
    CollectIndexRows,
    BeginPagerTxn,
    WriteRow {
        write_set_index: usize,
        requires_seek: bool,
    },
    WriteRowStateMachine {
        write_set_index: usize,
    },
    DeleteRowStateMachine {
        write_set_index: usize,
    },
    WriteIndexRow {
        index_write_set_index: usize,
        requires_seek: bool,
    },
    WriteIndexRowStateMachine {
        index_write_set_index: usize,
    },
    DeleteIndexRowStateMachine {
        index_write_set_index: usize,
    },
    /// Compact each non-CYCLE sequence backing table down to a single
    /// watermark row. CYCLE seqs are skipped — they manage wrap
    /// correctness via inline compaction in the nextval bytecode and
    /// already stay at one row in steady state. Non-CYCLE seqs grow
    /// monotonically (one row per nextval) since inline compaction
    /// was removed from the hot path to eliminate shared-row WW
    /// conflicts; checkpoint reclaims the historical rows here, via
    /// `SeqCompactDriver` which drives `BTreeCursor` ops with normal
    /// `IOResult` propagation (no `io.block` / `wait_for_completion`).
    CompactSequences,
    CommitPagerTxn,
    CheckpointWal,
    /// Fsync the database file after checkpoint, before truncating WAL.
    /// This ensures durability: if we crash after WAL truncation but before DB fsync,
    /// the data would be lost.
    SyncDbFile,
    /// Truncate the logical log. The log needs no fsync after this: if a crash loses the
    /// truncation, the old frames come back, but their `commit_ts` is at or below
    /// `persistent_tx_ts_max`, so recovery skips them.
    TruncateLogicalLog,
    /// Apply the finished truncate of the logical log to the in-memory log
    /// state. A truncate that completes after `DurableStorage::truncate`
    /// returned leaves the old log offset in place until this step.
    FinishTruncateLogicalLog,
    /// Truncate the WAL file after the DB file is durable.
    TruncateWal,
    GcTableRows {
        next_index: usize,
        lwm: u64,
    },
    GcIndexRows {
        next_index: usize,
        lwm: u64,
    },
    PruneDirtyKeys,
    Finalize,
}

#[cfg(any(test, injected_yields))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum_macros::EnumCount)]
#[repr(u8)]
pub enum CheckpointYieldPoint {
    BeforeAcquireLock,
    AfterDurableBoundaryAdvanced,
    AfterCollectTableRows,
    BeforePagerCommit,
    BeforePublishWindow,
    BeforeCollectTableRows,
}

#[cfg(any(test, injected_yields))]
impl YieldPointMarker for CheckpointYieldPoint {
    const POINT_COUNT: u8 = Self::COUNT as u8;

    fn ordinal(self) -> u8 {
        self as u8
    }
}

#[cfg(any(test, injected_yields))]
fn checkpoint_yield_key() -> u64 {
    const CHECKPOINT_SELECTION_TAG: u64 = 0xC4EC_9011_C4EC_9011;
    CHECKPOINT_SELECTION_TAG
}

/// Root-map mutation staged during collection; applied in the publish window.
enum RootMapOp {
    /// Insert a new (checkpointed) root binding for `id` at `root` (STAGED → published).
    Alloc { id: MVTableId, root: u64 },
    /// Set the `end` ts of `id`'s binding (DROP of a checkpointed object).
    Retire { id: MVTableId, end_ts: u64 },
    /// Remove `id`'s binding entirely (DROP of a never-checkpointed object).
    Remove { id: MVTableId },
}

/// The states of the locks held by the state machine - these are tracked for error handling so that they are
/// released if the state machine fails.
pub struct LockStates {
    blocking_checkpoint_lock_held: bool,
    pager_read_tx: bool,
    pager_write_tx: bool,
}

/// A state machine that performs a complete checkpoint operation on the MVCC store.
///
/// The checkpoint process:
/// 1. Takes a blocking lock on the database so that no other transactions can run during the checkpoint.
/// 2. Determines which row versions should be written to the B-tree.
/// 3. Begins a pager transaction
/// 4. Writes all the selected row versions to the B-tree.
/// 5. Commits the pager transaction, effectively flushing to the WAL
/// 6. Immediately does a TRUNCATE checkpoint from the WAL to the DB
/// 7. Fsync the DB file
/// 8. Truncate logical log to 0 (salt regenerated in memory), then truncate WAL
/// 9. Calls `on_checkpoint_end`, then releases checkpoint locks
///
/// Passive mode defers step 1 until publish and runs collection/write concurrently; the durable
/// outcome (WAL backfill, log truncate, metadata) is the same.
pub struct CheckpointStateMachine<Clock: LogicalClock, A: ConcurrentAllocator = TursoAllocator> {
    /// The current state of the state machine
    state: CheckpointState,
    /// The states of the locks held by the state machine - these are tracked for error handling so that they are
    /// released if the state machine fails.
    lock_states: LockStates,
    /// The highest transaction ID that has been made durable in the WAL in a previous checkpoint.
    durable_txid_max_old: Option<NonZeroU64>,
    /// The highest transaction ID that will be made durable in the WAL in the current checkpoint.
    durable_txid_max_new: u64,
    /// Pager used for writing to the B-tree
    pager: Arc<Pager>,
    /// MVCC store containing the row versions.
    mvstore: Arc<MvStore<Clock, A>>,
    /// Connection to the database
    connection: Arc<Connection>,
    /// Database whose pager and schema this checkpoint is writing.
    database: Arc<Database>,
    database_id: usize,
    #[cfg(any(test, injected_yields))]
    yield_instance_id: u64,
    /// Lock used to block other transactions from running during the checkpoint
    checkpoint_lock: Arc<TursoRwLock>,
    /// All committed versions to write to the B-tree, with the `RowID` of their chain.
    /// In the case of CREATE TABLE / DROP TABLE ops, contains a [SpecialWrite] to create/destroy the B-tree.
    /// The [SpecialWrite] is boxed: few versions have one, and the list has an entry for
    /// each version that the checkpoint writes.
    write_set: Vec<(RowID, RowVersion, Option<Box<SpecialWrite>>)>,
    /// State machine for writing rows to the B-tree
    write_row_state_machine: Option<StateMachine<WriteRowStateMachine>>,
    /// State machine for deleting rows from the B-tree
    delete_row_state_machine: Option<StateMachine<DeleteRowStateMachine>>,
    /// Cursors for the B-trees
    cursors: HashMap<u64, Arc<RwLock<BTreeCursor>>>,
    /// Tables or indexes that were created in this checkpoint
    /// key is the rowid in the sqlite_schema table
    created_btrees: HashMap<i64, CreatedBtree>,
    /// Tables that were destroyed in this checkpoint
    destroyed_tables: HashSet<MVTableId>,
    /// Indexes that were destroyed in this checkpoint
    destroyed_indexes: HashSet<MVTableId>,
    /// Index row changes to write: (row_id, row_version, is_delete). The table id of
    /// `row_id` is the index id.
    index_write_set: Vec<(RowID, RowVersion, bool)>,
    /// Map from index_id to Index struct (for creating cursors)
    /// This is populated when we process sqlite_schema rows for indexes
    index_id_to_index: HashMap<MVTableId, Arc<Index>>,
    /// Result of the checkpoint
    checkpoint_result: Option<CheckpointResult>,
    /// Update connection's transaction state on checkpoint. If checkpoint was called as automatic
    /// process in a transaction we don't want to change the state as we assume we are already on a
    /// write transaction and any failure will be cleared on vdbe error handling.
    update_transaction_state: bool,
    /// The synchronous mode for fsync operations. When set to Off, fsync is skipped.
    sync_mode: SyncMode,
    /// Checkpoint mode. `should_restart_log()` (Truncate/Restart) gates the WAL
    /// truncation in `TruncateWal`; Passive leaves the WAL non-empty (restart-on-write).
    mode: CheckpointMode,
    /// Internal metadata table info for persisting `persistent_tx_ts_max` atomically with pager commit.
    mvcc_meta_table: Option<(MVTableId, usize)>,
    /// File-backed databases must persist replay boundary durably.
    durable_mvcc_metadata: bool,
    /// Header staged into pager page 1 before commit; published to global_header on success.
    staged_checkpoint_header: Option<DatabaseHeader>,
    /// Guard to avoid restaging page 1 across CommitPagerTxn async retries.
    header_staged_for_commit: bool,
    /// Set after `pager.commit_tx` succeeds; the publish window may still be pending (auto passive
    /// retries acquiring the brief write lock without re-committing).
    pager_commit_done: bool,
    /// The I/O that `pager.commit_tx` waits for. Its WAL frames can be written already.
    pager_commit_io: Option<Completion>,
    /// Root-map ops staged during collection; applied at publish.
    pending_rootmap_ops: Vec<RootMapOp>,
    /// Roots allocated this checkpoint; resolved until publish.
    pending_alloc_roots: std::collections::HashMap<MVTableId, u64>,
    collect_table_cursor: TableWalkCursor,
    collect_table_phase: CollectTablePhase,
    collect_index_tableid_cursor: Option<MVTableId>,
    collect_index_key_cursor: Option<Arc<SortableIndexKey>>,
    collect_index_key_end: Option<Arc<SortableIndexKey>>,
    collect_dirty_index_cursor: TableWalkCursor,
    collect_index_phase: CollectIndexPhase,
    full_scan_generation: Option<NonZeroU64>,
    prune_candidates: Vec<(RowID, u64)>,
    prune_cursor: usize,
    /// Async driver for `CheckpointState::CompactSequences`. Lazily set
    /// on first entry to that state; cleared when the driver completes.
    seq_compact: Option<SeqCompactDriver<Clock, A>>,
    /// Sequence deletes recorded in passive mode; applied in the publish window.
    pending_seq_deletes: Vec<RowID>,
    /// Collection upper bound (`last_committed_tx_ts` at snapshot). `u64::MAX` = no bound.
    snapshot_ts: u64,
    build_local_schema_sm: Option<StateMachine<BuildLocalSchemaViewStateMachine<Clock, A>>>,
    build_local_schema_began_read_tx: bool,
    /// Snapshot-consistent schema built at `snapshot_ts`; drives `index_id_to_index` in PASSIVE mode.
    local_schema: Option<Arc<Schema>>,
    owns_checkpoint_in_progress: bool,
    /// Roots allocated this checkpoint; published with `visible_from = durable_txid_max_new`.
    staged_roots: Vec<MVTableId>,
    /// Positive roots materialized this pass whose schema version was already ended
    /// (e.g. DROP after our snapshot). Tracked in `dropped_root_pages` until a later
    /// checkpoint frees the btree.
    ended_created_roots: HashSet<i64>,
    /// Positive roots whose btrees were destroyed in this checkpoint's pager write.
    /// Only these may be removed from `dropped_root_pages` at publish.
    freed_root_pages: HashSet<i64>,
    /// For each entry of `write_set`, whether it is a table row whose pager write
    /// or delete finished this checkpoint. GC stamps only these rows, after pager
    /// commit. Stamping a skip-write makes scans fall through to a B-tree that
    /// never got the row. The write set is sorted by row, so all the entries of a
    /// row are next to each other, and a row is written when one of its entries is.
    /// One flag for each entry takes a byte, where a set of rowids took 17 bytes
    /// or more for each row.
    written_table_rows: crate::alloc::Vec<bool>,
    /// For each entry of `index_write_set`, whether its pager write or delete
    /// finished this checkpoint. GC stamps only these index rows, for the reason
    /// that `written_table_rows` gives. One flag for each entry takes a byte,
    /// where a set of positions took 9 bytes or more for each entry.
    written_index_rows: crate::alloc::Vec<bool>,
    /// Table rows that need no pager write because the B-tree already matches them after
    /// this checkpoint: rows of tables destroyed by it, and rows deleted before they were
    /// ever written. GC stamps them like written rows, otherwise it never reclaims them.
    unwritten_table_rows: Vec<RowID>,
    /// Index rows that need no pager write, for the same reasons as `unwritten_table_rows`.
    unwritten_index_rows: Vec<(MVTableId, Arc<SortableIndexKey>)>,
}

/// One pending compaction job in the per-checkpoint sequence sweep.
#[derive(Debug, Clone, Copy)]
struct SeqCompaction {
    backing_root: i64,
    backing_num_cols: usize,
    /// MVCC table id derived from `backing_root` at sweep-plan time.
    /// Cached here so the per-row purge in `ScanDelete` doesn't re-scan
    /// `mvstore.table_id_to_rootpage` on every deletion. The driver uses
    /// it together with the deleted row's `value` (= rowid alias) to
    /// build the `RowID` it passes to
    /// `MvStore::purge_row_versions_during_checkpoint`.
    table_id: MVTableId,
    /// `true` for ascending sequences (watermark = `Last`), `false` for
    /// descending (watermark = `Rewind`). Direction-aware because the
    /// "current value" of a sequence is the max for ascending and the
    /// min for descending — keeping the wrong end as the watermark
    /// after compaction would lose the last emitted value across
    /// restart.
    increment_positive: bool,
}

/// Per-row scan phase within `SeqCompactDriver`. Each backing table is
/// walked end-to-end: a watermark seek (Last/Rewind) followed by a
/// from-start scan that deletes every row whose key (= value = rowid,
/// since `value` is `INTEGER PRIMARY KEY`) differs from the watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeqCompactPhase {
    /// `cursor.last()` for ascending, `cursor.rewind()` for descending.
    /// Yields IOResult::IO on page reads.
    SeekWatermark,
    /// `cursor.rowid()` to capture the watermark key. Yields IO on
    /// further reads. If the cursor has no record (empty backing
    /// table), advances to next sequence without scanning.
    ReadWatermarkRowid,
    /// `cursor.rewind()` to start the from-start scan. Yields IO.
    ScanRewind,
    /// `cursor.rowid()` on the current scan row. Yields IO.
    ScanReadRowid,
    /// `cursor.delete()` when the current row's key differs from the
    /// watermark. Yields IO.
    ScanDelete,
    /// `cursor.next()` to advance the scan. Yields IO. Re-enters
    /// `ScanReadRowid` when the cursor still has a record, otherwise
    /// advances to the next sequence.
    ScanNext,
}

/// Walks each pending sequence backing table and deletes every row
/// that is not the current watermark. Pure `IOResult` plumbing — every
/// cursor op yields up to the caller on page IO, so a `step()` call
/// from inside the checkpoint state machine can propagate a yield
/// upward without ever blocking the executor.
///
/// Generic over `Clock` so it can hold an `Arc<MvStore<Clock, A>>` — the
/// driver paired-deletes from the B-tree (via the cursor) AND from the
/// MVCC version chain (via `purge_row_versions_during_checkpoint`) so
/// the two layers stay consistent. Skipping the version-chain purge
/// would leave entries with `btree_resident: true` pointing at B-tree
/// rows that no longer exist, surviving until `drop_unused_row_versions`
/// Rule 3 catches up.
struct SeqCompactDriver<Clock: LogicalClock, A: ConcurrentAllocator = TursoAllocator> {
    /// Remaining backing tables to compact, in arbitrary order.
    pending: Vec<SeqCompaction>,
    /// Index of the in-flight compaction within `pending`.
    current_idx: usize,
    /// Cursor on the in-flight backing table. Constructed on entry to
    /// `SeekWatermark`, dropped on transition to the next sequence.
    cursor: Option<BTreeCursor>,
    /// Current scan phase for the in-flight backing table.
    phase: SeqCompactPhase,
    /// The watermark key captured in `ReadWatermarkRowid`. The scan
    /// keeps the row at this key and deletes all others.
    watermark_key: Option<i64>,
    /// Row key (= `value` column, since `value INTEGER PRIMARY KEY`)
    /// captured in `ScanReadRowid` when we decide the current row must
    /// go. Consumed by `ScanDelete` AFTER `cursor.delete()` returns
    /// `Done` to build the matching `RowID` for the MVCC purge call.
    /// Stored on the driver (not as a phase payload) so a yield mid-
    /// `cursor.delete()` doesn't lose the rowid across re-entry.
    pending_delete_rowid: Option<i64>,
    /// Cached pager handle so cursor construction matches the original
    /// `BTreeCursor::new_table` signature.
    pager: Arc<Pager>,
    /// MVCC store used to purge version-chain entries paired with each
    /// B-tree delete. See the struct-level comment for the invariant.
    mvstore: Arc<MvStore<Clock, A>>,
    /// Passive mode: record deletes for `seqcompact_commit_delete` instead of purging inline.
    passive: bool,
    /// Rows recorded for deletion in passive mode (drained by the checkpoint
    /// state machine into its publish window).
    compacted: Vec<RowID>,
}

#[cfg(any(test, injected_yields))]
impl<Clock: LogicalClock, A: ConcurrentAllocator> ProvidesYieldContext
    for CheckpointStateMachine<Clock, A>
{
    fn yield_context(&self) -> YieldContext {
        YieldContext::new(
            self.connection.yield_injector(),
            self.connection.failure_injector(),
            self.yield_instance_id,
            checkpoint_yield_key(),
        )
    }
}

/// A table or index whose B-tree this checkpoint created.
struct CreatedBtree {
    table_id: MVTableId,
    root_page: u64,
    /// The `sqlite_schema` row of the table or index, with `root_page` as its rootpage.
    sqlite_schema_row: RowVersion,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
/// Special writes for CREATE TABLE / DROP TABLE / CREATE INDEX / DROP INDEX ops.
/// These are used to create/destroy B-trees during pager ops.
pub enum SpecialWrite {
    BTreeCreate {
        table_id: MVTableId,
        sqlite_schema_rowid: i64,
    },
    BTreeDestroy {
        table_id: MVTableId,
        root_page: u64,
        num_columns: usize,
    },
    BTreeCreateIndex {
        index_id: MVTableId,
        sqlite_schema_rowid: i64,
    },
    BTreeDestroyIndex {
        index_id: MVTableId,
        root_page: u64,
        num_columns: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqliteSchemaBtreeKind {
    Table,
    Index,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqliteSchemaBtreeIdentity {
    kind: SqliteSchemaBtreeKind,
    pub root_page: i64,
}

/// Identity of a sqlite_schema row version that refers to a B-tree-backed object.
/// Schema rewrites that preserve this identity are metadata-only and should not be
/// treated as create/drop lifecycle changes.
#[aristo::intent(
    "Recovery never replays a sqlite_schema delete as an empty payload; it keeps the row's pre-delete record, so every recovered schema row still has a decodable (type, rootpage)",
    id = "mvcc_recovered_schema_record_wellformed",
    verify = "full"
)]
pub fn sqlite_schema_btree_identity(
    table_id: MVTableId,
    version: &RowVersion,
) -> Result<Option<SqliteSchemaBtreeIdentity>> {
    if table_id != SQLITE_SCHEMA_MVCC_TABLE_ID {
        return Ok(None);
    }

    // Recovery can synthesize payload-less sqlite_schema tombstones when the
    // pre-delete record is no longer available. Those versions do not carry
    // enough information to recover B-tree identity.
    let payload = version
        .data
        .as_deref()
        .expect("sqlite_schema rows are table rows");
    if payload.is_empty() {
        return Ok(None);
    }

    let row = SqliteSchemaRow::from_record_bytes(payload)?;
    let kind = match row.row_type {
        "table" => SqliteSchemaBtreeKind::Table,
        "index" => SqliteSchemaBtreeKind::Index,
        _ => return Ok(None),
    };
    if row.root_page == 0 {
        return Ok(None);
    }

    Ok(Some(SqliteSchemaBtreeIdentity {
        kind,
        root_page: row.root_page,
    }))
}

/// `lhs` and `rhs` are versions of a `sqlite_schema` row.
fn sqlite_schema_versions_refer_to_btree(lhs: &RowVersion, rhs: &RowVersion) -> Result<bool> {
    let lhs_id = sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, lhs)?;
    let rhs_id = sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, rhs)?;
    Ok(lhs_id.is_some() && lhs_id == rhs_id)
}

/// A single `sqlite_schema` rowid can be reused across multiple row versions. Some of those
/// transitions are metadata-only rewrites of the same B-tree object, while others represent a
/// real change that mutates the BTREE.
///
/// Checkpoint needs to preserve ended schema versions only for the types of changes so it can
/// register destroyed tables/indexes and skip stale recovered rows. Same-object rewrites, such as
/// `ALTER TABLE ... RENAME COLUMN`, must collapse to the latest version; otherwise checkpoint
/// treats one schema row chain as a DROP+CREATE pair and emits duplicate work for the same rowid.
fn is_schema_metadata_only_rewrite(
    current: &RowVersion,
    next: Option<&RowVersion>,
) -> Result<bool> {
    if current.end().is_none() {
        return Ok(false);
    }

    if sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, current)?.is_none() {
        return Ok(false);
    }

    match next {
        Some(next) => Ok(!sqlite_schema_versions_refer_to_btree(current, next)?),
        None => Ok(true),
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> SeqCompactDriver<Clock, A> {
    /// Drive one step of the compaction sweep. Returns `IOResult::IO` on
    /// any cursor page IO so the caller can yield up; returns
    /// `IOResult::Done(())` when every pending backing table has been
    /// compacted to its single watermark row.
    fn step(&mut self) -> IOResultOr<()> {
        loop {
            let Some(seq) = self.pending.get(self.current_idx).copied() else {
                return Ok(IOResult::Done(()));
            };
            if self.cursor.is_none() {
                self.cursor = Some(BTreeCursor::new_table(
                    self.pager.clone(),
                    seq.backing_root,
                    seq.backing_num_cols,
                ));
                self.phase = SeqCompactPhase::SeekWatermark;
                self.watermark_key = None;
                self.pending_delete_rowid = None;
            }
            let cursor = self
                .cursor
                .as_mut()
                .expect("cursor must be set in active compaction");
            match self.phase {
                SeqCompactPhase::SeekWatermark => {
                    let r = if seq.increment_positive {
                        cursor.last()?
                    } else {
                        cursor.rewind()?
                    };
                    if let IOResult::IO(io) = r {
                        return Ok(IOResult::IO(io));
                    }
                    self.phase = SeqCompactPhase::ReadWatermarkRowid;
                }
                SeqCompactPhase::ReadWatermarkRowid => {
                    let r = cursor.rowid()?;
                    let key = match r {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(opt) => opt,
                    };
                    match key {
                        Some(k) => {
                            self.watermark_key = Some(k);
                            self.phase = SeqCompactPhase::ScanRewind;
                        }
                        None => {
                            // Empty backing table — nothing to compact.
                            self.advance_to_next_sequence();
                        }
                    }
                }
                SeqCompactPhase::ScanRewind => {
                    let r = cursor.rewind()?;
                    if let IOResult::IO(io) = r {
                        return Ok(IOResult::IO(io));
                    }
                    self.phase = SeqCompactPhase::ScanReadRowid;
                }
                SeqCompactPhase::ScanReadRowid => {
                    let r = cursor.rowid()?;
                    let key = match r {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(opt) => opt,
                    };
                    match key {
                        Some(k) if Some(k) == self.watermark_key => {
                            self.phase = SeqCompactPhase::ScanNext;
                        }
                        Some(k) => {
                            if self.passive {
                                // Passive: don't touch the B-tree or purge the chain here (the
                                // purge contract needs the lock). Record the row; the publish
                                // window turns it into a proper end-stamped delete and a later
                                // checkpoint materializes the physical delete.
                                self.compacted.push(RowID {
                                    table_id: seq.table_id,
                                    row_id: RowKey::Int(k),
                                });
                                self.phase = SeqCompactPhase::ScanNext;
                            } else {
                                // Stash the key for the paired MVCC purge that
                                // ScanDelete performs after `cursor.delete()`
                                // returns Done. This branch and the transition
                                // are synchronous (no yield between them), so
                                // ScanDelete is guaranteed to observe
                                // `pending_delete_rowid = Some(k)` on the
                                // current iteration.
                                self.pending_delete_rowid = Some(k);
                                self.phase = SeqCompactPhase::ScanDelete;
                            }
                        }
                        None => {
                            self.advance_to_next_sequence();
                        }
                    }
                }
                SeqCompactPhase::ScanDelete => {
                    let r = cursor.delete()?;
                    if let IOResult::IO(io) = r {
                        return Ok(IOResult::IO(io));
                    }
                    // Pair the B-tree delete with the MVCC version-chain
                    // purge so a snapshot reader can't observe the row
                    // via `RowVersion.row` after the B-tree row is gone.
                    // `pending_delete_rowid` was set in ScanReadRowid for
                    // the row the cursor was on when we entered this
                    // phase; consume it with `take()` so it doesn't leak
                    // into the next scan iteration. See the
                    // `purge_row_versions_during_checkpoint` doc comment
                    // for the caller contract this depends on
                    // (pager_commit_lock serializing nextval allocators).
                    let rowid = self
                        .pending_delete_rowid
                        .take()
                        .expect("pending_delete_rowid must be set when ScanDelete completes");
                    self.mvstore.purge_row_versions_during_checkpoint(RowID {
                        table_id: seq.table_id,
                        row_id: RowKey::Int(rowid),
                    });
                    // After Delete the cursor is positioned at the slot
                    // the deleted row used to occupy; the next Next
                    // advances to the following row.
                    self.phase = SeqCompactPhase::ScanNext;
                }
                SeqCompactPhase::ScanNext => {
                    let r = cursor.next()?;
                    if let IOResult::IO(io) = r {
                        return Ok(IOResult::IO(io));
                    }
                    // `cursor.next()` leaves `has_record()` false at EOF
                    // and the next `rowid()` returns Done(None); rely on
                    // ScanReadRowid's None branch to advance.
                    self.phase = SeqCompactPhase::ScanReadRowid;
                }
            }
        }
    }

    fn advance_to_next_sequence(&mut self) {
        self.cursor = None;
        self.watermark_key = None;
        self.pending_delete_rowid = None;
        self.current_idx += 1;
        self.phase = SeqCompactPhase::SeekWatermark;
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> CheckpointStateMachine<Clock, A> {
    /// Build the per-checkpoint list of non-CYCLE sequence backing tables
    /// to compact. CYCLE seqs are skipped — they keep themselves at one
    /// row via inline compaction in the nextval bytecode and using
    /// MAX/MIN-based compaction after a wrap would lose the post-wrap
    /// "current" value. Reads the live root page from the MVCC store
    /// when the schema still carries the uncheckpointed-negative
    /// sentinel; tables that have no real root yet (created and
    /// immediately dropped in this checkpoint) are filtered out.
    fn pending_sequence_compactions(&self) -> Result<Vec<SeqCompaction>> {
        let resolve_root = |schema_root: i64| -> Option<i64> {
            if schema_root > 0 {
                return Some(schema_root);
            }
            if schema_root == 0 {
                return None;
            }
            let table_id = self.mvstore.get_table_id_from_root_page(schema_root);
            self.mvstore
                .current_root_page(&table_id)
                .map(|rp| rp as i64)
        };
        Ok(self
            .connection
            .with_schema(self.database_id, |schema| {
                crate::without_allocation_faults!(
                    // Checkpoint has already written table/index rows by the time sequence
                    // compaction setup runs. An injected fault here can abort before the
                    // checkpoint reaches its normal pager cleanup/retry path.
                    // TODO: make sequence compaction setup resumable before re-enabling
                    // fault injection for this collection.
                    schema
                        .all_sequences()
                        .filter(|(_, seq)| !seq.cycle)
                        .filter_map(|(namespace, seq)| {
                            let backing_name =
                                crate::translate::sequence::sequence_backing_table_name(
                                    &mangle_name(namespace, &seq.name),
                                );
                            let bt = schema.get_btree_table(NamespaceId::ROOT, &backing_name)?;
                            let backing_root = resolve_root(bt.root_page)?;
                            // Resolve the MVCC table_id once per sequence so the
                            // per-row purge in `ScanDelete` doesn't re-scan
                            // `table_id_to_rootpage` on every deletion. Uses the
                            // schema-side root (pre-resolve) because
                            // `get_table_id_from_root_page` already understands
                            // the negative uncheckpointed-sentinel encoding.
                            let table_id = self.mvstore.get_table_id_from_root_page(bt.root_page);
                            Some(SeqCompaction {
                                backing_root,
                                backing_num_cols: bt.columns().len(),
                                table_id,
                                increment_positive: seq.increment_by >= 0,
                            })
                        })
                        .try_collect()
                )
            })
            .expect(ALLOC_ERR_MSG))
    }

    fn refresh_checkpoint_bounds(&mut self) {
        let durable_tx_max = self.mvstore.durable_txid_max.load(Ordering::SeqCst);
        self.durable_txid_max_old = NonZeroU64::new(durable_tx_max);
        self.durable_txid_max_new = durable_tx_max;
    }

    fn refresh_schema_metadata(&mut self) {
        let schema = self.connection.clone_shared_schema(self.database_id);
        self.index_id_to_index = schema
            .all_indexes()
            .filter(|index| index.is_btree_backed())
            .map(|index| {
                turso_assert!(index.root_page != 0, "index root_page must be non-zero");
                (
                    self.mvstore.get_table_id_from_root_page(index.root_page),
                    index.clone(),
                )
            })
            .collect();
        self.mvcc_meta_table = schema
            .get_btree_table(NamespaceId::ROOT, MVCC_META_TABLE_NAME)
            .map(|table| {
                turso_assert!(
                    table.root_page != 0,
                    "mvcc meta table root_page must be non-zero"
                );
                (
                    self.mvstore.get_table_id_from_root_page(table.root_page),
                    table.columns().len(),
                )
            });
        self.durable_mvcc_metadata =
            !self.database.is_in_memory_db() && self.mvcc_meta_table.is_some();
    }

    pub fn new(
        pager: Arc<Pager>,
        mvstore: Arc<MvStore<Clock, A>>,
        connection: Arc<Connection>,
        update_transaction_state: bool,
        sync_mode: SyncMode,
        database_id: usize,
        mode: CheckpointMode,
    ) -> Self {
        assert!(
            !matches!(mode, CheckpointMode::Passive { .. }) || mvstore.uses_passive_checkpoint(),
            "passive checkpoint mode requires experimental_mvcc_passive_checkpoint"
        );
        // MVCC supports only Passive (no blocking lock, requires the experimental flag) and
        // Truncate (blocking). Full/Restart map to Truncate — the pre-feature baseline
        // always checkpointed via TRUNCATE.
        let mode = match mode {
            CheckpointMode::Passive { .. } | CheckpointMode::Truncate { .. } => mode,
            CheckpointMode::Full | CheckpointMode::Restart => CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            },
        };
        let checkpoint_lock = mvstore.blocking_checkpoint_lock.clone();
        let database = connection.get_source_database(database_id);
        // Use the shared DB schema (not the per-connection cache, which may be
        // stale) for the database whose pager we're checkpointing. Unlike WAL
        // mode, MVCC checkpoint writes from the mv store back to the pager —
        // so the schema must match the pager being checkpointed.
        let schema = connection.clone_shared_schema(database_id);
        let index_id_to_index = if mvstore.uses_passive_checkpoint() {
            HashMap::default()
        } else {
            schema
                .all_indexes()
                .filter(|index| index.is_btree_backed())
                .map(|index| {
                    turso_assert!(index.root_page != 0, "index root_page must be non-zero");
                    (
                        mvstore.get_table_id_from_root_page(index.root_page),
                        index.clone(),
                    )
                })
                .collect()
        };

        let mvcc_meta_table = schema
            .get_btree_table(NamespaceId::ROOT, MVCC_META_TABLE_NAME)
            .map(|table| {
                turso_assert!(
                    table.root_page != 0,
                    "mvcc meta table root_page must be non-zero"
                );
                (
                    mvstore.get_table_id_from_root_page(table.root_page),
                    table.columns().len(),
                )
            });
        let durable_mvcc_metadata = !database.is_in_memory_db() && mvcc_meta_table.is_some();
        let durable_tx_max = mvstore.durable_txid_max.load(Ordering::SeqCst);
        let durable_txid_max_old = NonZeroU64::new(durable_tx_max);
        #[cfg(any(test, injected_yields))]
        let yield_instance_id = connection.next_yield_instance_id();
        Self {
            state: CheckpointState::PrepareCheckpoint,
            lock_states: LockStates {
                blocking_checkpoint_lock_held: false,
                pager_read_tx: false,
                pager_write_tx: false,
            },
            pager,
            durable_txid_max_old,
            durable_txid_max_new: durable_tx_max,
            mvstore,
            connection,
            database,
            database_id,
            #[cfg(any(test, injected_yields))]
            yield_instance_id,
            checkpoint_lock,
            write_set: crate::alloc::vec![],
            write_row_state_machine: None,
            delete_row_state_machine: None,
            cursors: HashMap::default(),
            created_btrees: HashMap::default(),
            destroyed_tables: HashSet::default(),
            destroyed_indexes: HashSet::default(),
            index_write_set: crate::alloc::vec![],
            index_id_to_index,
            checkpoint_result: None,
            update_transaction_state,
            sync_mode,
            mode,
            mvcc_meta_table,
            durable_mvcc_metadata,
            staged_checkpoint_header: None,
            header_staged_for_commit: false,
            pager_commit_done: false,
            pager_commit_io: None,
            pending_rootmap_ops: crate::alloc::vec![],
            pending_alloc_roots: std::collections::HashMap::new(),
            collect_table_cursor: TableWalkCursor::default(),
            collect_table_phase: CollectTablePhase::Schema,
            collect_index_tableid_cursor: None,
            collect_index_key_cursor: None,
            collect_index_key_end: None,
            collect_dirty_index_cursor: TableWalkCursor::default(),
            collect_index_phase: CollectIndexPhase::Rows,
            full_scan_generation: None,
            prune_candidates: crate::alloc::vec![],
            prune_cursor: 0,
            seq_compact: None,
            pending_seq_deletes: crate::alloc::vec![],
            // Set in PrepareCheckpoint once the collection snapshot is taken; until
            // then `u64::MAX` disables the upper-bound filter (collect everything).
            snapshot_ts: u64::MAX,
            build_local_schema_sm: None,
            build_local_schema_began_read_tx: false,
            local_schema: None,
            owns_checkpoint_in_progress: false,
            staged_roots: crate::alloc::vec![],
            ended_created_roots: HashSet::default(),
            freed_root_pages: HashSet::default(),
            written_table_rows: crate::alloc::vec![],
            written_index_rows: crate::alloc::vec![],
            unwritten_table_rows: crate::alloc::vec![],
            unwritten_index_rows: crate::alloc::vec![],
        }
    }

    /// The step the checkpoint is at.
    pub fn state(&self) -> CheckpointState {
        self.state
    }

    /// The commit timestamps this checkpoint covers: the highest one an earlier checkpoint
    /// wrote, if any, and the highest one this checkpoint writes.
    pub fn bounds(&self) -> (Option<u64>, u64) {
        (
            self.durable_txid_max_old.map(u64::from),
            self.durable_txid_max_new,
        )
    }

    /// The table rows this checkpoint has chosen so far to write to the database file.
    /// A version with an end timestamp is written as a delete.
    pub fn collected_table_rows(&self) -> impl Iterator<Item = (&RowID, &RowVersion)> {
        self.write_set
            .iter()
            .map(|(row_id, version, _)| (row_id, version))
    }

    /// The index rows this checkpoint has chosen so far to write to the database file.
    /// The table id of each `RowID` is the index id.
    pub fn collected_index_rows(&self) -> impl Iterator<Item = (&RowID, &RowVersion)> {
        self.index_write_set
            .iter()
            .map(|(row_id, version, _)| (row_id, version))
    }

    /// Whether this checkpoint has found that `table_id` was dropped.
    pub fn collected_table_drop(&self, table_id: MVTableId) -> bool {
        self.destroyed_tables.contains(&table_id)
    }

    /// Drop checkpoint locks. Call only after `on_checkpoint_end`.
    fn release_checkpoint_locks_if_needed(&mut self) {
        if self.lock_states.blocking_checkpoint_lock_held {
            tracing::debug!("Releasing blocking checkpoint lock");
            self.checkpoint_lock.unlock();
            self.lock_states.blocking_checkpoint_lock_held = false;
        }
        if self.owns_checkpoint_in_progress {
            self.mvstore
                .checkpoint_in_progress
                .store(false, Ordering::Release);
            self.owns_checkpoint_in_progress = false;
        }
    }

    /// Cleanup path for I/O errors that happen while waiting on completions outside
    /// of `step()`. This mirrors `step()` error handling and also resets pager/WAL
    /// checkpoint bookkeeping.
    pub fn cleanup_after_external_io_error(&mut self, err: LimboError) -> Result<()> {
        // A pager commit that waits for I/O can have written its WAL frames, including the
        // commit frame. A WAL rollback does not remove frames from the WAL file, so recovery
        // can read them and get the new root pages and durable boundary of this checkpoint.
        // Thus finish the commit, and then publish it below like a commit that is done.
        // Continue only if the I/O that the commit waits for did not fail: the pager commit
        // does not check all of its writes, so after a failed WAL header write it would write
        // frames that recovery cannot read. A failed commit rolls back as before.
        let mut commit_result = Ok(());
        let commit_io = self.pager_commit_io.take();
        if let (Some(commit_io), CheckpointState::CommitPagerTxn) = (commit_io, &self.state) {
            commit_result = self.pager.io.wait_for_completion(commit_io).and_then(|()| {
                self.pager.io.block(|| {
                    self.pager.commit_tx(
                        &self.connection,
                        self.sync_mode,
                        self.update_transaction_state,
                    )
                })
            });
            if commit_result.is_ok() {
                self.pager_commit_done = true;
                self.lock_states.pager_read_tx = false;
                self.lock_states.pager_write_tx = false;
            }
        }
        // The pager commit made this checkpoint durable: the database file has its new root
        // pages and its durable boundary. A checkpoint that stops before its publish window,
        // for example because its statement is dropped at a yield point, must still publish
        // them. Otherwise the root-page map does not know these root pages, CREATE TABLE can
        // get the table id `-root_page` of one of them, and recovery finds a sqlite_schema row
        // with that negative root page next to the same positive root page.
        let publish_result =
            if self.pager_commit_done && matches!(self.state, CheckpointState::CommitPagerTxn) {
                let materialized_at = WalPos::from_pair(self.pager.wal_pos());
                if matches!(self.mode, CheckpointMode::Passive { .. }) {
                    // This checkpoint owns `checkpoint_in_progress`, so no other publish window
                    // can be open.
                    turso_assert!(
                        self.mvstore.try_begin_passive_publish_window(),
                        "passive publish window is busy while its only checkpoint cleans up"
                    );
                    self.apply_passive_publish_window_ordered(materialized_at)
                } else {
                    turso_assert!(
                        self.lock_states.blocking_checkpoint_lock_held,
                        "blocking checkpoint committed its pager txn without the checkpoint lock"
                    );
                    self.apply_checkpoint_publish_window(materialized_at, None)
                }
            } else {
                Ok(())
            };

        // run storage cleanup within proper checkpoint context (e.g. pager has pending read/write txn)
        let result = self.mvstore.storage.on_checkpoint_end(Err(err));

        // Drop this checkpoint's staged (not-yet-applied) root-map mutations. They were never
        // written to the shared map (deferred to the post-commit publish window), so a failed
        // checkpoint simply discards them — no revert, no divergence. A post-commit failure
        // publishes them above, so nothing is dropped.
        self.pending_rootmap_ops.clear();
        self.pending_alloc_roots.clear();

        if self.lock_states.pager_write_tx {
            self.pager.rollback_attached();
            if self.update_transaction_state {
                self.connection.set_tx_state(TransactionState::None);
            }
            self.lock_states.pager_write_tx = false;
            self.lock_states.pager_read_tx = false;
        } else if self.lock_states.pager_read_tx {
            self.pager.end_read_tx();
            if self.update_transaction_state {
                self.connection.set_tx_state(TransactionState::None);
            }
            self.lock_states.pager_read_tx = false;
        }

        // MVCC checkpointing drives WAL checkpoint directly; on errors we must
        // explicitly reset both pager and WAL checkpoint states.
        self.pager.clear_checkpoint_state();
        if let Some(wal) = self.pager.wal.as_ref() {
            wal.abort_checkpoint();
        }

        self.release_checkpoint_locks_if_needed();

        commit_result.and(publish_result).and(result)
    }

    /// Returns all checkpointable [RowVersion]s for that `table_id`, and whether the row is in
    /// the database file before this checkpoint writes anything.
    fn maybe_get_checkpointable_versions(
        &self,
        versions: &[RowVersion],
        table_id: MVTableId,
    ) -> Result<(smallvec::SmallVec<[RowVersion; 1]>, RowLocation)> {
        checkpointable_versions(
            versions,
            table_id,
            self.durable_txid_max_old,
            self.snapshot_ts,
            |ts_or_id| self.committed_ts(ts_or_id),
        )
    }

    /// Resolve the table/index id whose B-tree binding owned `root_page` at the moment of the
    /// drop carried by `version` (a `sqlite_schema` DELETE). Selects the binding that COVERS the
    /// drop timestamp (`begin < drop_ts <= end`) rather than "any live binding at this root":
    /// under concurrent page reuse a freed root page can already belong to a newer live object, and
    /// destroying that one would corrupt a live btree. Returns `None` when no binding owned the
    /// page at the drop ts — the object was already destroyed by an earlier checkpoint and this
    /// schema-delete version merely lingered in the store and got recollected.
    fn resolve_dropped_binding(&self, root_page: u64, version: &RowVersion) -> Option<MVTableId> {
        let drop_ts = match version.end() {
            Some(TxTimestampOrID::Timestamp(t)) => t,
            _ => self.snapshot_ts,
        };
        self.mvstore
            .table_id_to_rootpage
            .iter()
            .find(|entry| {
                let e = entry.value();
                e.root_page == Some(root_page) && e.begin < drop_ts && drop_ts <= e.end
            })
            .map(|entry| *entry.key())
    }

    /// Resolve a table/index root during collection (`pending_alloc_roots` or shared map).
    fn resolve_checkpoint_root(&self, table_id: MVTableId) -> Option<u64> {
        self.pending_alloc_roots
            .get(&table_id)
            .copied()
            .or_else(|| self.mvstore.current_root_page(&table_id))
    }

    fn table_exists_for_snapshot(&self, table_id: MVTableId) -> bool {
        if self.pending_alloc_roots.contains_key(&table_id) {
            return true;
        }
        self.mvstore
            .table_id_to_rootpage
            .get(&table_id)
            .is_some_and(|entry| {
                let e = entry.value();
                e.root_page.is_some() && e.covers(self.snapshot_ts)
            })
    }

    /// Stage a newly-created root for deferred publication. The write phase resolves it via
    /// [`Self::resolve_checkpoint_root`]; it is inserted into the shared map only at commit.
    fn ckpt_rootmap_alloc(&mut self, table_id: MVTableId, root_page: u64) {
        self.pending_alloc_roots.insert(table_id, root_page);
        self.pending_rootmap_ops.push(RootMapOp::Alloc {
            id: table_id,
            root: root_page,
        });
    }

    /// Stage a root-binding retirement for deferred application at commit.
    fn ckpt_rootmap_retire(&mut self, table_id: MVTableId, end_ts: u64) {
        self.pending_rootmap_ops.push(RootMapOp::Retire {
            id: table_id,
            end_ts,
        });
    }

    /// Stage a root-binding removal for deferred application at commit.
    fn ckpt_rootmap_remove(&mut self, table_id: MVTableId) {
        self.pending_rootmap_ops
            .push(RootMapOp::Remove { id: table_id });
    }

    /// Collect all committed versions that need to be written to the B-tree.
    /// We must only write to the B-tree if:
    /// 1. The row has not already been checkpointed in a previous checkpoint.
    ///    TODO: garbage collect row versions after checkpointing.
    /// 2. Either:
    ///    * The row is not a delete (we inserted or changed an existing row), OR
    ///    * The row is a delete AND it exists in the database file already.
    ///      If the row didn't exist in the database file and was deleted, we can simply not write it.
    fn collect_table_rows(&mut self) -> Result<Option<IOCompletions>> {
        let mut processed = 0;
        loop {
            let full_scan = self.full_scan_generation.is_some();
            let must_yield = match (full_scan, self.collect_table_phase) {
                (true, CollectTablePhase::DirtyStamps) => {
                    self.record_dirty_stamps(DirtyMap::Table, &mut processed)?
                }
                (true, _) => self.collect_table_rows_from_store(&mut processed)?,
                (false, _) => self.collect_table_rows_from_dirty_keys(&mut processed)?,
            };
            if must_yield {
                return Ok(Some(IOCompletions(Completion::new_yield())));
            }
            let next_phase = match self.collect_table_phase {
                CollectTablePhase::Schema => Some(CollectTablePhase::User),
                CollectTablePhase::User if full_scan => Some(CollectTablePhase::DirtyStamps),
                CollectTablePhase::User | CollectTablePhase::DirtyStamps => None,
            };
            match next_phase {
                Some(phase) => {
                    self.collect_table_phase = phase;
                    self.collect_table_cursor = TableWalkCursor::default();
                }
                None => break,
            }
        }
        #[cfg(debug_assertions)]
        if self.full_scan_generation.is_none() {
            self.debug_assert_checkpointable_table_keys_are_dirty()?;
        }
        Self::sort_write_set(&mut self.write_set)?;
        Ok(None)
    }

    /// Sorts the write set by table id, descending, so that the schema changes come first,
    /// and then by row id, ascending. The sort is stable: the versions of one row keep their
    /// order.
    ///
    /// A stable sort of the entries allocates scratch space for a copy of all of them, which
    /// was the largest allocation of a checkpoint. This sorts the positions of the entries,
    /// and then moves each entry to its place along the cycles of the permutation.
    ///
    /// The positions are all different, thus an unstable sort that compares equal entries by
    /// position gives the order of a stable sort. Unlike a stable sort, it needs no scratch
    /// space.
    #[turso_macros::spec(ensures: |out| out.is_err()
        || write_set.is_sorted_by(|a, b| Self::write_set_order(a) <= Self::write_set_order(b)))]
    fn sort_write_set(
        write_set: &mut [(RowID, RowVersion, Option<Box<SpecialWrite>>)],
    ) -> std::result::Result<(), TryReserveError> {
        let mut order: Vec<usize> = (0..write_set.len()).try_collect()?;
        order.sort_unstable_by(|&a, &b| {
            Self::write_set_order(&write_set[a])
                .cmp(&Self::write_set_order(&write_set[b]))
                .then(a.cmp(&b))
        });
        // `order[i]` is the position of the entry that goes to position `i`. Each step of a
        // cycle moves one entry to its place, and marks the place as done.
        for start in 0..order.len() {
            let mut current = start;
            while order[current] != start {
                let next = order[current];
                write_set.swap(current, next);
                order[current] = current;
                current = next;
            }
            order[current] = current;
        }
        Ok(())
    }

    /// The sort key of an entry of the write set: the table id, descending, and then the row
    /// id.
    fn write_set_order(
        (row_id, _, _): &(RowID, RowVersion, Option<Box<SpecialWrite>>),
    ) -> (std::cmp::Reverse<MVTableId>, &RowKey) {
        (std::cmp::Reverse(row_id.table_id), &row_id.row_id)
    }

    fn collect_table_rows_from_store(&mut self, processed: &mut usize) -> Result<bool> {
        let bounds = self.collect_table_bounds();
        let mvstore = self.mvstore.clone();
        let guard = epoch::pin();
        let mut cursor = std::mem::take(&mut self.collect_table_cursor);
        let result = walk_table_keys(&mvstore.rows, &guard, &mut cursor, bounds, |key, chain| {
            tracing::trace!("collecting {key:?}");
            let row_versions = chain.read();
            self.collect_table_row_versions(key, &row_versions)?;
            *processed += 1;
            Ok(*processed >= COLLECT_PREEMPTION_THRESHOLD)
        });
        self.collect_table_cursor = cursor;
        result
    }

    fn collect_table_rows_from_dirty_keys(&mut self, processed: &mut usize) -> Result<bool> {
        let bounds = self.collect_table_bounds();
        let mvstore = self.mvstore.clone();
        let guard = epoch::pin();
        let mut rows = LockstepCursor::new(&mvstore.rows, &guard);
        let mut cursor = std::mem::take(&mut self.collect_table_cursor);
        let result = walk_table_keys(
            &mvstore.checkpoint_dirty_table_keys,
            &guard,
            &mut cursor,
            bounds,
            |key, stamp| {
                tracing::trace!("collecting dirty {key:?}");
                *processed += 1;
                self.record_prune_candidate(key, stamp.load(Ordering::Acquire))?;
                if let Some(chain) = rows.advance_to(key) {
                    let row_versions = chain.read();
                    self.collect_table_row_versions(key, &row_versions)?;
                }
                Ok(*processed >= COLLECT_PREEMPTION_THRESHOLD)
            },
        );
        self.collect_table_cursor = cursor;
        result
    }

    fn collect_table_row_versions(
        &mut self,
        key: &RowID,
        row_versions: &[RowVersion],
    ) -> Result<()> {
        if self.destroyed_tables.contains(&key.table_id) {
            // We won't checkpoint rows for tables that will be destroyed in this checkpoint.
            // There's two forms of destroyed table:
            // 1. A non-checkpointed table that was created in the logical log and then destroyed. We don't need to do anything about this table in the pager/btree layer.
            // 2. A checkpointed table that was destroyed in the logical log. We need to destroy the btree in the pager/btree layer.
            tracing::trace!("skipping {key:?}");
            with_mvcc_checkpoint_allocation_site!(CheckpointWriteSet, {
                self.unwritten_table_rows.try_push(key.clone())?;
            });
            return Ok(());
        }
        let write_set_len_before = self.write_set.len();
        // A sqlite_schema rowid can hold several objects over time, because a new object can
        // reuse the rowid of a dropped one after a restart. The versions below can then be
        // deletes of different objects. Only the row that is in the database file must be
        // deleted, and only once. Thus this tracks whether the rowid has a row in the database
        // file while the versions are added to the write set.
        let (versions_to_checkpoint, mut row_location) =
            self.maybe_get_checkpointable_versions(row_versions, key.table_id)?;
        for version in versions_to_checkpoint {
            let is_delete = version.end().is_some();

            let mut special_write = None;
            // Set to false for deletes that have no row to remove from the B-tree, e.g. a schema
            // delete of a rowid that has no row in the database file.
            let mut should_write_to_btree = true;

            if let Some(schema_identity) = sqlite_schema_btree_identity(key.table_id, &version)? {
                let root_page = schema_identity.root_page;
                match schema_identity.kind {
                    SqliteSchemaBtreeKind::Index => {
                        // This is an index schema change
                        if is_delete {
                            // DROP INDEX
                            if root_page < 0 {
                                // Index was never checkpointed - derive index_id directly from root_page.
                                // No BTreeDestroyIndex needed since there's no physical B-tree.
                                let index_id = MVTableId(root_page);
                                self.destroyed_indexes.insert(index_id);
                                self.pending_rootmap_ops
                                    .push(RootMapOp::Remove { id: index_id });
                                // The index row is not in the database file, but the row of an
                                // older object with the same rowid can be.
                                should_write_to_btree = row_location == RowLocation::InBtree;
                            } else if let Some(index_id) =
                                self.resolve_dropped_binding(root_page as u64, &version)
                            {
                                // DROP INDEX - index was checkpointed. Resolve the dropped
                                // index from the binding that owned this root at the drop ts.
                                self.destroyed_indexes.insert(index_id);

                                // DROP INDEX during checkpoint: schema may no longer contain the index definition.
                                // Fixes DROP INDEX during checkpoint when the schema cache no longer
                                // contains the index metadata; we only need a cursor to destroy pages so num_columns is not important.
                                let num_columns = self
                                    .index_id_to_index
                                    .get(&index_id)
                                    .map(|index| index.columns.len())
                                    .unwrap_or(0);

                                special_write = Some(SpecialWrite::BTreeDestroyIndex {
                                    index_id,
                                    root_page: root_page as u64,
                                    num_columns,
                                });
                            } else {
                                // No binding owned this root at the drop ts: the index was
                                // already destroyed by an earlier checkpoint and this
                                // schema-delete lingered in the store. Nothing to destroy.
                                should_write_to_btree = false;
                            }
                        } else if root_page < 0 {
                            // CREATE INDEX (root page is negative so the index has not been checkpointed yet).
                            let index_id = MVTableId::from(root_page);
                            let sqlite_schema_rowid = key.row_id.to_int_or_panic();
                            special_write = Some(SpecialWrite::BTreeCreateIndex {
                                index_id,
                                sqlite_schema_rowid,
                            });
                        } else {
                            // Index schema row update (e.g. ALTER TABLE RENAME COLUMN propagates
                            // to index SQL). No B-tree creation needed; the row itself is written
                            // to sqlite_schema below. See: test_checkpoint_allows_index_schema_update_after_rename_column.
                        }
                    }
                    SqliteSchemaBtreeKind::Table => {
                        // This is a table schema change (existing logic)
                        tracing::trace!(
                            "table schema change with root page {root_page}, is_delete={is_delete}"
                        );
                        if is_delete {
                            if root_page < 0 {
                                // Table was never checkpointed - derive table_id directly from root_page.
                                // No BTreeDestroy needed since there's no physical B-tree.
                                let table_id = MVTableId::from(root_page);
                                self.destroyed_tables.insert(table_id);
                                self.pending_rootmap_ops
                                    .push(RootMapOp::Remove { id: table_id });
                                // The table row is not in the database file, but the row of an
                                // older object with the same rowid can be.
                                should_write_to_btree = row_location == RowLocation::InBtree;
                            } else if let Some(table_id) =
                                self.resolve_dropped_binding(root_page as u64, &version)
                            {
                                // Table was checkpointed - resolve from the binding that owned
                                // this root at the drop ts (snapshot-consistent under reuse).
                                self.destroyed_tables.insert(table_id);

                                // Destroy the B-tree in the pager during checkpoint
                                special_write = Some(SpecialWrite::BTreeDestroy {
                                    table_id,
                                    root_page: root_page as u64,
                                    num_columns: version.column_count(key),
                                });
                            }
                        } else if root_page < 0 {
                            // CREATE TABLE (root page is negative so the table has not been checkpointed yet).
                            let table_id = MVTableId::from(root_page);
                            let sqlite_schema_rowid = key.row_id.to_int_or_panic();
                            special_write = Some(SpecialWrite::BTreeCreate {
                                table_id,
                                sqlite_schema_rowid,
                            });
                        } else {
                            // ALTER TABLE. No "special write is needed"; we'll just update the row in sqlite_schema.
                        }
                    }
                }
            } else if is_delete {
                // this is a delete without a schema b-tree identity (sequence, trigger, view...)
                should_write_to_btree = row_location == RowLocation::InBtree
                    && self.table_exists_for_snapshot(key.table_id);
            }
            if should_write_to_btree && key.table_id == SQLITE_SCHEMA_MVCC_TABLE_ID {
                // record the effect of this iteration for the next iterations (later versions of
                // the same rowid)
                row_location = if is_delete {
                    RowLocation::NotInBtree
                } else {
                    RowLocation::InBtree
                };
            }
            if should_write_to_btree {
                tracing::trace!("adding to write_set {:?}", (key, &version, &special_write));
                with_mvcc_checkpoint_allocation_site!(CheckpointWriteSet, {
                    let special_write = special_write
                        .map(<Box<SpecialWrite> as TursoTryNewExt<_>>::try_new)
                        .transpose()?;
                    self.write_set
                        .try_push((key.clone(), version, special_write))?;
                });
            }
        }
        if self.write_set.len() == write_set_len_before
            && self.deleted_since_last_checkpoint(row_versions)
        {
            with_mvcc_checkpoint_allocation_site!(CheckpointWriteSet, {
                self.unwritten_table_rows.try_push(key.clone())?;
            });
        }
        Ok(())
    }

    fn collect_table_bounds(&self) -> (Bound<RowID>, Bound<RowID>) {
        match self.collect_table_phase {
            CollectTablePhase::Schema => sqlite_schema_row_range_bounds(),
            CollectTablePhase::User => (
                Bound::Unbounded,
                Bound::Excluded(sqlite_schema_row_range_start()),
            ),
            CollectTablePhase::DirtyStamps => (Bound::Unbounded, Bound::Unbounded),
        }
    }

    fn record_dirty_stamps(&mut self, map: DirtyMap, processed: &mut usize) -> Result<bool> {
        let mvstore = self.mvstore.clone();
        let (dirty_keys, mut cursor) = match map {
            DirtyMap::Table => (
                &mvstore.checkpoint_dirty_table_keys,
                std::mem::take(&mut self.collect_table_cursor),
            ),
            DirtyMap::Index => (
                &mvstore.checkpoint_dirty_index_keys,
                std::mem::take(&mut self.collect_dirty_index_cursor),
            ),
        };
        let guard = epoch::pin();
        let result = walk_table_keys(
            dirty_keys,
            &guard,
            &mut cursor,
            (Bound::Unbounded, Bound::Unbounded),
            |key, stamp| {
                *processed += 1;
                self.record_prune_candidate(key, stamp.load(Ordering::Acquire))?;
                Ok(*processed >= COLLECT_PREEMPTION_THRESHOLD)
            },
        );
        match map {
            DirtyMap::Table => self.collect_table_cursor = cursor,
            DirtyMap::Index => self.collect_dirty_index_cursor = cursor,
        }
        result
    }

    /// Collect all committed index row versions that need to be written to the B-tree.
    /// Index rows are stored separately from table rows and must be checkpointed independently.
    /// We must only write to the B-tree if:
    /// 1. The row has not already been checkpointed in a previous checkpoint.
    /// 2. Either:
    ///    * The row is not a delete (we inserted or changed an existing row), OR
    ///    * The row is a delete AND it exists in the database file already.
    fn collect_index_rows(&mut self) -> Result<Option<IOCompletions>> {
        loop {
            let full_scan = self.full_scan_generation.is_some();
            let must_yield = match (full_scan, self.collect_index_phase) {
                (true, CollectIndexPhase::Rows) => self.collect_index_rows_from_store()?,
                (true, CollectIndexPhase::DirtyStamps) => {
                    let mut processed = 0;
                    self.record_dirty_stamps(DirtyMap::Index, &mut processed)?
                }
                (false, _) => self.collect_index_rows_from_dirty_keys()?,
            };
            if must_yield {
                return Ok(Some(IOCompletions(Completion::new_yield())));
            }
            if full_scan && self.collect_index_phase == CollectIndexPhase::Rows {
                self.collect_index_phase = CollectIndexPhase::DirtyStamps;
                continue;
            }
            break;
        }
        #[cfg(debug_assertions)]
        if self.full_scan_generation.is_none() {
            self.debug_assert_checkpointable_index_keys_are_dirty()?;
        }
        Ok(None)
    }

    fn collect_index_rows_from_store(&mut self) -> Result<bool> {
        let outer_bounds: (Bound<MVTableId>, Bound<MVTableId>) =
            match self.collect_index_tableid_cursor {
                None => (Bound::Unbounded, Bound::Unbounded),
                Some(last) if self.collect_index_key_cursor.is_none() => {
                    (Bound::Excluded(last), Bound::Unbounded)
                }
                Some(last) => (Bound::Included(last), Bound::Unbounded),
            };
        let mut processed = 0;
        let mvstore = self.mvstore.clone();
        let guard = epoch::pin();
        let mut outer_range = mvstore.index_rows.range(outer_bounds);
        while let Some(pinned) = outer_range.inner.next(&guard) {
            let outer = CollectEntry::new(pinned, &guard);
            let index_id = *outer.key();
            let index_rows_map = outer.value();
            let key_end = match (&self.collect_index_key_cursor, &self.collect_index_key_end) {
                (Some(_), Some(end)) => end.clone(),
                _ => match index_rows_map.back() {
                    Some(last) => last.key().clone(),
                    None => {
                        self.finish_index_scan(index_id);
                        continue;
                    }
                },
            };
            self.collect_index_key_end = Some(key_end.clone());
            let inner_bounds: (Bound<Arc<SortableIndexKey>>, Bound<Arc<SortableIndexKey>>) =
                match self.collect_index_key_cursor.clone() {
                    None => (Bound::Unbounded, Bound::Included(key_end)),
                    Some(last) => (Bound::Excluded(last), Bound::Included(key_end)),
                };
            let mut inner_range = index_rows_map.range(inner_bounds);
            while let Some(pinned) = inner_range.inner.next(&guard) {
                let entry = CollectEntry::new(pinned, &guard);
                let versions = entry.value().read();
                self.collect_index_tableid_cursor = Some(index_id);
                self.collect_index_key_cursor = Some(entry.key().clone());
                self.collect_index_row_versions(index_id, entry.key(), &versions)?;
                processed += 1;
                if processed >= COLLECT_PREEMPTION_THRESHOLD {
                    return Ok(true);
                }
            }
            self.finish_index_scan(index_id);
        }
        Ok(false)
    }

    fn finish_index_scan(&mut self, index_id: MVTableId) {
        self.collect_index_tableid_cursor = Some(index_id);
        self.collect_index_key_cursor = None;
        self.collect_index_key_end = None;
    }

    fn collect_index_rows_from_dirty_keys(&mut self) -> Result<bool> {
        let mut processed = 0;
        let mvstore = self.mvstore.clone();
        let guard = epoch::pin();
        let mut current_index: Option<(
            MVTableId,
            IndexRowsEntry<'_, A>,
            IndexKeyCursor<'_, '_, A>,
        )> = None;
        let mut cursor = std::mem::take(&mut self.collect_dirty_index_cursor);
        let result = walk_table_keys(
            &mvstore.checkpoint_dirty_index_keys,
            &guard,
            &mut cursor,
            (Bound::Unbounded, Bound::Unbounded),
            |key, stamp| {
                processed += 1;
                self.record_prune_candidate(key, stamp.load(Ordering::Acquire))?;
                let index_id = key.table_id;
                let RowKey::Record(index_key) = &key.row_id else {
                    unreachable!("dirty index keys always carry a Record key");
                };
                if current_index
                    .as_ref()
                    .is_none_or(|(id, _, _)| *id != index_id)
                {
                    current_index = new_index_key_cursor(&mvstore, index_id, &guard);
                }
                if let Some((_, _, keys)) = current_index.as_mut() {
                    if let Some(chain) = keys.advance_to(index_key) {
                        let versions = chain.read();
                        self.collect_index_row_versions(index_id, index_key, &versions)?;
                    }
                }
                Ok(processed >= COLLECT_PREEMPTION_THRESHOLD)
            },
        );
        self.collect_dirty_index_cursor = cursor;
        result
    }

    fn collect_index_row_versions(
        &mut self,
        index_id: MVTableId,
        index_key: &Arc<SortableIndexKey>,
        versions: &[RowVersion],
    ) -> Result<()> {
        // We won't checkpoint rows for indexes that will be destroyed in this checkpoint.
        let index_destroyed = self.destroyed_indexes.contains(&index_id);
        let index_write_set_len_before = self.index_write_set.len();
        if !index_destroyed {
            for version in self
                .maybe_get_checkpointable_versions(versions, index_id)?
                .0
            {
                let is_delete = version.end().is_some();
                if is_delete && !self.table_exists_for_snapshot(index_id) {
                    continue;
                }

                // Only write the row to the B-tree if it is not a delete, or if it is a delete and it exists in
                // the database file.
                with_mvcc_checkpoint_allocation_site!(CheckpointIndexWriteSet, {
                    self.index_write_set.try_push((
                        RowID::new(index_id, RowKey::Record(index_key.clone())),
                        version,
                        is_delete,
                    ))?;
                });
            }
        }
        if index_destroyed
            || (self.index_write_set.len() == index_write_set_len_before
                && self.deleted_since_last_checkpoint(versions))
        {
            with_mvcc_checkpoint_allocation_site!(CheckpointIndexWriteSet, {
                self.unwritten_index_rows
                    .try_push((index_id, index_key.clone()))?;
            });
        }
        Ok(())
    }

    fn record_prune_candidate(&mut self, key: &RowID, stamp: u64) -> Result<()> {
        if stamp <= self.snapshot_ts {
            self.prune_candidates.try_push((key.clone(), stamp))?;
        }
        Ok(())
    }

    fn prune_dirty_keys(&mut self) -> Option<IOCompletions> {
        let mvstore = self.mvstore.clone();
        let end = self.prune_candidates.len().min(
            self.prune_cursor
                .saturating_add(COLLECT_PREEMPTION_THRESHOLD),
        );
        for (key, stamp) in &self.prune_candidates[self.prune_cursor..end] {
            let Some(latest) = mvstore.unmark_checkpoint_dirty_key(key) else {
                continue;
            };
            if latest != *stamp && mvstore.mark_checkpoint_dirty_key(key, latest).is_err() {
                mvstore.require_checkpoint_full_scan(latest);
            }
        }
        self.prune_cursor = end;
        if end < self.prune_candidates.len() {
            return Some(IOCompletions(Completion::new_yield()));
        }
        None
    }

    #[cfg(debug_assertions)]
    fn debug_assert_checkpointable_table_keys_are_dirty(&self) -> Result<()> {
        if self.mvstore.checkpoint_full_scan_generation().is_some() {
            return Ok(());
        }
        for entry in self.mvstore.rows.iter() {
            let key = entry.key();
            if self.destroyed_tables.contains(&key.table_id) {
                continue;
            }
            let versions = entry.value().read();
            if self
                .maybe_get_checkpointable_versions(&versions, key.table_id)?
                .0
                .is_empty()
            {
                continue;
            }
            debug_assert!(
                self.mvstore.checkpoint_dirty_table_keys.contains_key(key),
                "checkpointable row {key:?} is missing from the dirty keys"
            );
        }
        Ok(())
    }

    #[cfg(debug_assertions)]
    fn debug_assert_checkpointable_index_keys_are_dirty(&self) -> Result<()> {
        if self.mvstore.checkpoint_full_scan_generation().is_some() {
            return Ok(());
        }
        for index in self.mvstore.index_rows.iter() {
            let index_id = *index.key();
            if self.destroyed_indexes.contains(&index_id) {
                continue;
            }
            for entry in index.value().iter() {
                let versions = entry.value().read();
                if self
                    .maybe_get_checkpointable_versions(&versions, index_id)?
                    .0
                    .is_empty()
                {
                    continue;
                }
                let key = RowID::new(index_id, RowKey::Record(entry.key().clone()));
                debug_assert!(
                    self.mvstore.checkpoint_dirty_index_keys.contains_key(&key),
                    "checkpointable index row {key:?} is missing from the dirty keys"
                );
            }
        }
        Ok(())
    }

    /// True when a version of the chain was deleted after the last checkpoint and at or
    /// before this checkpoint's snapshot.
    fn deleted_since_last_checkpoint(&self, versions: &[RowVersion]) -> bool {
        versions.iter().any(|version| {
            self.committed_ts(version.end()).is_some_and(|end_ts| {
                end_ts <= self.snapshot_ts
                    && self
                        .durable_txid_max_old
                        .is_none_or(|txid_max_old| end_ts > u64::from(txid_max_old))
            })
        })
    }

    /// The commit timestamp of a begin or end marker, or `None` if it has no committed transaction.
    fn committed_ts(&self, ts_or_id: Option<TxTimestampOrID>) -> Option<u64> {
        match ts_or_id {
            Some(TxTimestampOrID::Timestamp(ts)) => Some(ts),
            Some(TxTimestampOrID::TxID(tx_id)) => {
                match lookup_tx_state(&self.mvstore.txs, &self.mvstore.finalized_tx_states, tx_id) {
                    Some(crate::mvcc::database::TransactionState::Committed(ts)) => Some(ts),
                    _ => None,
                }
            }
            None => None,
        }
    }

    #[cfg(any(test, debug_assertions))]
    fn max_collected_version_timestamp(&self) -> u64 {
        fn max_version_timestamp(version: &RowVersion) -> u64 {
            [version.begin().as_ref(), version.end().as_ref()]
                .into_iter()
                .filter_map(|ts| match ts {
                    Some(TxTimestampOrID::Timestamp(ts)) => Some(*ts),
                    _ => None,
                })
                .max()
                .unwrap_or_default()
        }

        let table_max = self
            .write_set
            .iter()
            .map(|(_, version, _)| max_version_timestamp(version))
            .max()
            .unwrap_or_default();
        let index_max = self
            .index_write_set
            .iter()
            .map(|(_, version, _)| max_version_timestamp(version))
            .max()
            .unwrap_or_default();
        table_max.max(index_max)
    }

    /// Get the current row version to write to the B-tree
    fn get_current_row_version(
        &self,
        write_set_index: usize,
    ) -> Option<&(RowID, RowVersion, Option<Box<SpecialWrite>>)> {
        self.write_set.get(write_set_index)
    }

    /// Mutably get the current row version to write to the B-tree
    fn get_current_row_version_mut(
        &mut self,
        write_set_index: usize,
    ) -> Option<&mut (RowID, RowVersion, Option<Box<SpecialWrite>>)> {
        self.write_set.get_mut(write_set_index)
    }

    /// Check if we have more rows to write
    fn has_more_rows(&self, write_set_index: usize) -> bool {
        write_set_index < self.write_set.len()
    }

    fn next_requires_seek_after_insert(&self, current_idx: usize) -> bool {
        let Some(curr) = self.write_set.get(current_idx) else {
            return true;
        };
        let Some(next) = self.write_set.get(current_idx + 1) else {
            return true;
        };
        // Table not the same, then seek
        if curr.0.table_id != next.0.table_id {
            return true;
        }
        // If we have special write then seek
        if curr.2.is_some() || next.2.is_some() {
            return true;
        }
        let (RowKey::Int(prev_id), RowKey::Int(next_id)) = (&curr.0.row_id, &next.0.row_id) else {
            return true;
        };
        // if next id is strictly prev_id + 1 then we don't need to seek
        if next_id.checked_sub(*prev_id) != Some(1) {
            return true;
        }
        false
    }

    fn truncate_logical_log(&self) -> Result<Completion> {
        use crate::mvcc::persistent_storage::LogicalLogTruncateOutcome;
        let boundary = if self.clears_whole_logical_log() {
            u64::MAX
        } else {
            self.durable_txid_max_new
        };
        let (c, outcome) = self.mvstore.storage.truncate(boundary)?;
        if self.clears_whole_logical_log() {
            turso_assert!(
                matches!(outcome, LogicalLogTruncateOutcome::Truncated),
                "TRUNCATE checkpoint must clear the logical log"
            );
        }
        Ok(c)
    }

    /// A TRUNCATE checkpoint may clear the whole logical log only when it holds the
    /// blocking checkpoint lock from before `snapshot_ts` and writers respect it. Then
    /// every frame in the log was written to the B-tree by this checkpoint. With
    /// `experimental_mvcc_passive_checkpoint` enabled, the checkpoint collects rows before
    /// taking the lock and writers never take it, so writers can commit after the
    /// snapshot and those frames must stay in the log.
    fn clears_whole_logical_log(&self) -> bool {
        self.mode.should_restart_log() && !self.mvstore.uses_passive_checkpoint()
    }

    /// Perform a TRUNCATE checkpoint on the WAL
    fn checkpoint_wal(&self) -> IOResultOr<CheckpointResult> {
        let Some(wal) = &self.pager.wal else {
            panic!("No WAL to checkpoint");
        };
        match wal.checkpoint(&self.pager, self.mode, self.sync_mode)? {
            IOResult::Done(result) => Ok(IOResult::Done(result)),
            IOResult::IO(io) => Ok(IOResult::IO(io)),
        }
    }

    /// Publish `nbackfills` after Passive backfill + DB sync. Skip Truncate/Restart.
    /// Drop exclusive `read_locks[0]` first so `BEGIN CONCURRENT` is not forced
    /// onto slot 0 while the checkpointer still holds it.
    fn publish_wal_backfill_if_needed(&mut self) {
        if self.mode.should_restart_log() {
            return;
        }
        let (max_frame, backfilled) = {
            let Some(result) = self.checkpoint_result.as_ref() else {
                return;
            };
            if result.wal_checkpoint_backfilled == 0 {
                return;
            }
            (
                result.wal_total_backfilled,
                result.wal_checkpoint_backfilled,
            )
        };
        if let Some(result) = self.checkpoint_result.as_mut() {
            result.release_guard();
        }
        turso_assert!(self.pager.wal.is_some(), "No WAL to publish backfill");
        let wal = self.pager.wal.as_ref().unwrap();
        tracing::debug!(
            max_frame,
            backfilled,
            "publishing WAL backfill after MVCC checkpoint"
        );
        wal.publish_backfill(max_frame);
    }

    fn has_unpublished_schema_changes(&self) -> bool {
        let schema = self.database.schema.lock();
        if !schema.dropped_root_pages.is_empty() {
            return true;
        }
        // A negative root page is "unpublished" only if THIS checkpoint materialized the
        // object (has a real root page in `table_id_to_rootpage` not yet written back to
        // the schema). Objects created after our snapshot are deferred to a later
        // checkpoint and have no mapping yet, so their placeholders aren't our work —
        // counting them was the false-positive that panicked the TruncateWal assert.
        let owned_negative = |root_page: i64| -> bool {
            root_page < 0
                && self
                    .mvstore
                    .table_id_to_rootpage
                    .get(&MVTableId::from(root_page))
                    .and_then(|entry| entry.value().root_page)
                    .is_some()
        };
        schema.all_tables().any(|table| {
            table
                .btree()
                .is_some_and(|btree| owned_negative(btree.root_page))
        }) || schema
            .all_indexes()
            .any(|index| owned_negative(index.root_page))
    }

    fn has_pending_root_publication(&self) -> bool {
        !self.created_btrees.is_empty() || self.has_unpublished_schema_changes()
    }

    fn publish_checkpointed_schema_roots(&mut self) -> Result<(), TryReserveError> {
        if !self.has_pending_root_publication() {
            return Ok(());
        }

        // Patch sqlite_schema rows in the MV store to use positive rootpages for the btrees
        // flushed to the physical database.
        for (sqlite_schema_rowid, created_btree) in self.created_btrees.drain() {
            let CreatedBtree {
                table_id,
                root_page,
                sqlite_schema_row: row_version,
            } = created_btree;
            let key = RowID {
                table_id: SQLITE_SCHEMA_MVCC_TABLE_ID,
                row_id: RowKey::Int(sqlite_schema_rowid),
            };
            let sqlite_schema_row = self
                .mvstore
                .rows
                .get(&key)
                .expect("sqlite_schema row not found");
            let mut row_versions = sqlite_schema_row.value().write();
            // Patch payloads in place (same version ids), don't append: a duplicate
            // (id, begin, end) would leave a phantom current version after a later
            // DELETE (which ends only the first match), causing spurious write-write
            // conflicts at commit time.
            //
            // Only replace the row payload (positive rootpage). Preserve begin/end so a
            // DROP that committed after our snapshot keeps its end stamp — wholesale
            // replace of the collected clone would resurrect the table (#7956).
            //
            // Patch every version that still has the placeholder rootpage, not only the
            // collected one: an ALTER TABLE that wrote this row after our snapshot copied
            // the placeholder into its version. If that version kept it, the next checkpoint
            // would take the patched version for a DROP and the ALTER's version for a CREATE,
            // and replace the B-tree with an empty one (#8077).
            let mut newest_patched_ended = None;
            for existing in row_versions.iter_mut() {
                let refers_to_created_btree = existing.id == row_version.id
                    || sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, existing)
                        .expect("sqlite_schema rows in the MVCC store are valid records")
                        .is_some_and(|identity| identity.root_page == i64::from(table_id));
                if !refers_to_created_btree {
                    continue;
                }
                let record = SqliteSchemaRow::from_record_bytes(existing.payload(&key))
                    .and_then(|row| row.with_root_page(root_page as i64).to_record())
                    .expect("sqlite_schema rows in the MVCC store are valid records");
                existing.data = Some(crate::alloc::try_arc_slice_from_slice_in(
                    record.get_payload(),
                    self.mvstore.allocator(),
                )?);
                newest_patched_ended = Some(existing.end().is_some());
            }
            match newest_patched_ended {
                Some(true) => {
                    self.ended_created_roots.insert(root_page as i64);
                }
                Some(false) => {}
                None => self
                    .mvstore
                    .insert_version_raw(&mut row_versions, row_version)?,
            }
        }

        if !self.has_unpublished_schema_changes()
            && self.ended_created_roots.is_empty()
            && self.freed_root_pages.is_empty()
        {
            return Ok(());
        }

        // Patch the live db.schema (not local_schema, the checkpoint's private snapshot) so
        // clone_schema() propagates real root pages; negative placeholders would orphan the
        // new btree pages.
        let mut schema_ref = self.database.schema.lock();
        let schema = Schema::try_make_mut(&mut schema_ref)?;
        #[cfg(feature = "conn_raw_api")]
        let mut moved_root_pages = Vec::new();
        for (_, name, table) in schema.all_tables_mut() {
            #[cfg(not(feature = "conn_raw_api"))]
            let _ = name;
            let Table::BTree(btree_table) = table.as_ref() else {
                continue;
            };
            if btree_table.root_page >= 0 {
                continue;
            }
            let old_root_page = btree_table.root_page;
            let table_id = MVTableId::from(old_root_page);
            // Only tables this pass materialized; ones created after our snapshot stay
            // negative for a later pass.
            let Some(root_page) = self
                .mvstore
                .table_id_to_rootpage
                .get(&table_id)
                .and_then(|entry| entry.value().root_page)
            else {
                continue;
            };
            // Copy only the tables that change, because other schemas share them.
            let btree_table = Arc::make_mut(
                Arc::make_mut(table)
                    .btree_mut()
                    .expect("the table was a B-tree table above"),
            );
            btree_table.root_page = root_page as i64;
            #[cfg(feature = "conn_raw_api")]
            moved_root_pages.push((old_root_page, btree_table.root_page, name.to_string()));
        }
        #[cfg(feature = "conn_raw_api")]
        for (old_root_page, new_root_page, name) in moved_root_pages {
            schema.table_names_by_root_page.remove(&old_root_page);
            schema.table_names_by_root_page.insert(new_root_page, name);
        }
        for index in schema.all_indexes_mut() {
            if index.root_page < 0 {
                let table_id = MVTableId::from(index.root_page);
                // Same as tables: skip indexes not materialized by this pass.
                if let Some(root_page) = self
                    .mvstore
                    .table_id_to_rootpage
                    .get(&table_id)
                    .and_then(|entry| entry.value().root_page)
                {
                    let index = Arc::make_mut(index);
                    index.root_page = root_page as i64;
                }
            }
        }

        // Only forget roots whose btrees this checkpoint actually freed. A concurrent
        // DROP after our snapshot may have added roots we did not destroy (#7957).
        for root in std::mem::take(&mut self.freed_root_pages) {
            schema.dropped_root_pages.remove(&root);
        }
        // Roots we materialized whose schema versions were already ended are still
        // allocated and must stay accounted for until a later destroy (#7956).
        schema
            .dropped_root_pages
            .extend(std::mem::take(&mut self.ended_created_roots));
        drop(schema_ref);
        let schema = self.database.clone_schema();
        if self.database_id == crate::MAIN_DB_ID {
            *self.connection.schema.write() = schema;
        } else {
            self.connection
                .database_schemas()
                .write()
                .insert(self.database_id, schema);
        }
        self.connection.bump_prepare_context_generation();
        self.mvstore.bump_schema_generation();
        Ok(())
    }

    /// Apply deferred root-map mutations, advance `durable_txid_max`, and publish the staged
    /// page-1 header + schema roots. Caller must either hold `blocking_checkpoint_lock` write
    /// (truncate / explicit passive) or run inside `MvStore::finish_passive_publish_window`.
    #[spec(
        requires: self.durable_txid_max_new
            >= self.mvstore.durable_txid_max.load(Ordering::SeqCst),
    )]
    fn apply_checkpoint_publish_window(
        &mut self,
        materialized_at: WalPos,
        seq_delete_ts: Option<u64>,
    ) -> Result<()> {
        // PASSIVE sequence compaction (Option B): turn the rows the sweep recorded into proper
        // end-stamped deletes, using the publish-window timestamp. It is allocated under the same
        // clock as concurrent `begin_tx`, so it is > every concurrent reader's begin (they see the
        // row live and conflict, never re-synthesize a tombstone) and > durable_txid_max_new (the
        // boundary stored below), so the next checkpoint still materializes the physical delete.
        if let Some(ts) = seq_delete_ts {
            for rowid in std::mem::replace(&mut self.pending_seq_deletes, crate::alloc::vec![]) {
                self.mvstore.seqcompact_commit_delete(rowid, ts);
            }
        }
        let ops = std::mem::replace(&mut self.pending_rootmap_ops, crate::alloc::vec![]);
        for op in &ops {
            match op {
                RootMapOp::Retire { id, end_ts } => self.mvstore.retire_rootpage(*id, *end_ts),
                RootMapOp::Remove { id } => self.mvstore.remove_table_id_to_rootpage(id),
                RootMapOp::Alloc { .. } => {}
            }
        }
        for op in &ops {
            if let RootMapOp::Alloc { id, root } = op {
                self.mvstore
                    .record_rootpage_alloc(*id, *root, self.snapshot_ts, WalPos::STAGED);
            }
        }
        self.pending_alloc_roots.clear();
        for table_id in std::mem::replace(&mut self.staged_roots, crate::alloc::vec![]) {
            self.mvstore
                .publish_rootpage_visible(table_id, materialized_at);
        }
        self.mvstore
            .durable_txid_max
            .store(self.durable_txid_max_new, Ordering::SeqCst);
        self.state = CheckpointState::CheckpointWal;
        self.lock_states.pager_read_tx = false;
        self.lock_states.pager_write_tx = false;
        let header = self.staged_checkpoint_header.take().ok_or_else(|| {
            LimboError::InternalError(
                "checkpoint header was not staged before pager commit".to_string(),
            )
        })?;
        self.mvstore.global_header.write().replace(header);
        crate::without_allocation_faults!(self
            .publish_checkpointed_schema_roots()
            .expect(crate::alloc::ALLOC_ERR_MSG));
        Ok(())
    }

    /// Passive auto-checkpoint publish: clock-ordered apply (no RW lock). Caller must have
    /// already acquired the publish drain bit via `try_begin_passive_publish_window`.
    #[spec(requires: self.mvstore.checkpoint_publish_in_progress.load(Ordering::Acquire))]
    fn apply_passive_publish_window_ordered(&mut self, materialized_at: WalPos) -> Result<()> {
        let mut publish_err = None;
        // SAFETY: `apply_checkpoint_publish_window` mutates only this state machine and the
        // mvstore. The clock lock excludes concurrent `begin_tx` publication; the publish
        // drain bit excludes new begins before they reach the clock lock.
        let sm = self as *mut Self;
        self.mvstore.clock.get_timestamp(|ts| {
            // SAFETY: see above. `ts` is this publish's clock timestamp; pass it as the commit ts
            // for passive sequence-compaction deletes (see apply_checkpoint_publish_window).
            if let Err(err) =
                unsafe { (*sm).apply_checkpoint_publish_window(materialized_at, Some(ts)) }
            {
                publish_err = Some(err);
            }
        });
        self.mvstore.end_passive_publish_window();
        if let Some(err) = publish_err {
            return Err(err);
        }
        Ok(())
    }

    /// The version-store GC floor mark for the passive checkpoint: the lowest of the published
    /// MVCC readers' marks AND any reader pinned at the pager/WAL level (via `begin_read_tx`) that
    /// has not yet published an MVCC transaction. The latter closes the begin-tx publish window —
    /// without it, a reader that pinned an old WAL frame but is not yet in `txs` is invisible to
    /// `compute_min_reader_mark`, so its still-needed versions get reclaimed and it then reads a
    /// stale btree (the delete/index desync). The WAL read lock is held from `begin_read_tx`, so
    /// this catches it.
    fn gc_floor_reader_mark(&self) -> WalPos {
        let mvcc = self.mvstore.compute_min_reader_mark();
        let readers = match self.pager.min_pinned_read_frame() {
            Some(frame) => {
                let (seq, _) = self.pager.wal_pos();
                mvcc.min(WalPos::from_pair((seq, frame)))
            }
            None => mvcc,
        };
        // Bound by the backfill boundary: a version still materialized in un-backfilled WAL
        // frames is unreachable by a db-file reader (present or future), so never reclaim it
        // until backfilled. This is the true floor and subsumes the live-reader marks.
        readers.min(*self.mvstore.backfill_floor.read())
    }

    fn gc_checkpointed_table_versions(&mut self) -> Option<IOCompletions> {
        // Keep empty SkipMap slots; Truncate Finalize `_and_slots` unlinks them later.
        let ckpt_max = self.durable_txid_max_new;
        // Includes pager/WAL-pinned readers not yet in `txs` (begin-tx publish window).
        let min_reader_mark = self.gc_floor_reader_mark();
        // WAL pos this checkpoint made durable; stamp just-materialized versions with it
        // (unchanged since CommitPagerTxn — single orchestrator).
        let materialized_frame = WalPos::from_pair(self.pager.wal_pos());
        let snapshot_ts = self.snapshot_ts;
        let CheckpointState::GcTableRows { next_index, lwm } = self.state else {
            unreachable!("gc_checkpointed_table_versions runs only in GcTableRows");
        };
        let mut index = next_index;
        let mut processed = 0;
        let total = self.write_set.len() + self.unwritten_table_rows.len();
        // The write set has the rows of each table in key order, so a cursor
        // that walks the rows map gets to each row in a few steps, where a
        // lookup searches from the head of the map. `seek` also finds a row
        // that the cursor has passed, as at the start of the next table.
        let mvstore = self.mvstore.clone();
        let guard = epoch::pin();
        let mut rows = LockstepCursor::new(&mvstore.rows, &guard);
        while index < total {
            let current = index;
            index += 1;
            let (row_id, stamp) = if current < self.write_set.len() {
                if current > 0 && self.write_set[current - 1].0 == self.write_set[current].0 {
                    continue;
                }
                let row_id = &self.write_set[current].0;
                let written = match row_id.row_id {
                    RowKey::Int(_) => self.write_set[current..]
                        .iter()
                        .zip(&self.written_table_rows[current..])
                        .take_while(|((entry_row_id, _, _), _)| entry_row_id == row_id)
                        .any(|(_, written)| *written),
                    RowKey::Record(_) => false,
                };
                (row_id, written)
            } else {
                (
                    &self.unwritten_table_rows[current - self.write_set.len()],
                    true,
                )
            };
            if let Some(chain) = rows.seek(row_id) {
                let mut versions = chain.write();
                if stamp {
                    self.mvstore.stamp_chain_materialized(
                        &mut versions,
                        materialized_frame,
                        snapshot_ts,
                    );
                }
                let dropped =
                    self.mvstore
                        .gc_chain_now(&mut versions, lwm, ckpt_max, min_reader_mark);
                self.mvstore.dec_live_version_count_approx(dropped);
            } else {
                // The MVCC metadata table row (persistent_tx_ts_max) is staged
                // directly into the write set by maybe_stage_mvcc_metadata_write() and do not
                // have a backing in-memory MVCC version chain. Skip GC for these.
                assert!(
                    self.mvcc_meta_table
                        .is_some_and(|(tid, _)| tid == row_id.table_id),
                    "row {row_id:?} missing from MVCC store but is not an MVCC metadata table row"
                );
            }
            processed += 1;
            if processed >= COLLECT_PREEMPTION_THRESHOLD {
                break;
            }
        }
        if index < total {
            let CheckpointState::GcTableRows { next_index, .. } = &mut self.state else {
                unreachable!("gc_checkpointed_table_versions runs only in GcTableRows");
            };
            *next_index = index;

            Some(IOCompletions(Completion::new_yield()))
        } else {
            None
        }
    }

    fn gc_checkpointed_index_versions(&mut self) -> Option<IOCompletions> {
        // Same as table GC: keep empty SkipMap slots; Truncate Finalize unlinks later.
        let ckpt_max = self.durable_txid_max_new;
        let min_reader_mark = self.gc_floor_reader_mark();
        let materialized_frame = WalPos::from_pair(self.pager.wal_pos());
        let snapshot_ts = self.snapshot_ts;
        let CheckpointState::GcIndexRows { next_index, lwm } = self.state else {
            unreachable!("gc_checkpointed_index_versions runs only in GcIndexRows");
        };
        let mut index = next_index;
        let mut processed = 0;
        let total = self.index_write_set.len() + self.unwritten_index_rows.len();
        // See gc_checkpointed_table_versions: the write set has the keys of
        // each index in key order, so a cursor that walks the keys of the
        // index gets to each key in a few steps. Another index starts a new
        // cursor. `seek` also finds a key that the cursor has passed, for
        // example a key of `unwritten_index_rows`, which come after the write
        // set.
        let mvstore = self.mvstore.clone();
        let guard = epoch::pin();
        let mut current_index: Option<(
            MVTableId,
            IndexRowsEntry<'_, A>,
            IndexKeyCursor<'_, '_, A>,
        )> = None;
        while index < total {
            let current = index;
            index += 1;
            {
                let (index_id, sortable_key, stamp) = if current < self.index_write_set.len() {
                    let (row_id, _row_version, _is_delete) = &self.index_write_set[current];
                    let RowKey::Record(sortable_key) = &row_id.row_id else {
                        unreachable!("index row versions always have Record keys");
                    };
                    (
                        row_id.table_id,
                        sortable_key,
                        self.written_index_rows[current],
                    )
                } else {
                    let (index_id, sortable_key) =
                        &self.unwritten_index_rows[current - self.index_write_set.len()];
                    (*index_id, sortable_key, true)
                };
                if current_index
                    .as_ref()
                    .is_none_or(|(id, _, _)| *id != index_id)
                {
                    current_index = Some(
                        new_index_key_cursor(&mvstore, index_id, &guard)
                            .expect("index_id from write set must exist in index_rows"),
                    );
                }
                let (_, _, keys) = current_index
                    .as_mut()
                    .expect("the cursor of the index was set above");
                let chain = keys
                    .seek(sortable_key)
                    .expect("index row from write set must exist in inner map");
                let mut versions = chain.write();
                if stamp {
                    self.mvstore.stamp_chain_materialized(
                        &mut versions,
                        materialized_frame,
                        snapshot_ts,
                    );
                }
                let dropped =
                    self.mvstore
                        .gc_chain_now(&mut versions, lwm, ckpt_max, min_reader_mark);
                self.mvstore.dec_live_version_count_approx(dropped);
            }
            processed += 1;
            if processed >= COLLECT_PREEMPTION_THRESHOLD {
                break;
            }
        }
        if index < total {
            let CheckpointState::GcIndexRows { next_index, .. } = &mut self.state else {
                unreachable!("gc_checkpointed_index_versions runs only in GcIndexRows");
            };
            *next_index = index;
            Some(IOCompletions(Completion::new_yield()))
        } else {
            None
        }
    }

    fn record_written_table_row(&mut self, write_set_index: usize) {
        let Some((row_id, _, _)) = self.get_current_row_version(write_set_index) else {
            return;
        };
        if !matches!(row_id.row_id, RowKey::Int(_)) {
            return;
        }
        // BeginPagerTxn made a flag for each entry of the write set.
        self.written_table_rows[write_set_index] = true;
    }

    /// Stages synthetic `persistent_tx_ts_max` row into the checkpoint write set
    /// so it is committed atomically with all other data in the same pager transaction.
    /// This is the mechanism that advances the durable replay boundary; on recovery, only
    /// logical-log frames with `commit_ts > persistent_tx_ts_max` are replayed.
    /// No-op when metadata hasn't advanced or when running in-memory (no durable metadata).
    fn maybe_stage_mvcc_metadata_write(&mut self) -> Result<()> {
        if !self.durable_mvcc_metadata {
            return Ok(());
        }
        let old = self.durable_txid_max_old.map(u64::from).unwrap_or_default();
        let new = self.durable_txid_max_new;
        if new <= old {
            return Ok(());
        }

        let (table_id, _) = self.mvcc_meta_table.ok_or_else(|| {
            LimboError::Corrupt(format!(
                "Missing required internal metadata table {MVCC_META_TABLE_NAME}"
            ))
        })?;
        let new_i64 = i64::try_from(new).map_err(|_| {
            LimboError::Corrupt(format!("MVCC checkpoint timestamp does not fit i64: {new}"))
        })?;
        let record = with_mvcc_checkpoint_allocation_site!(
            CheckpointMetadataPayload,
            ImmutableRecord::from_values(
                &[
                    Value::build_text(MVCC_META_KEY_PERSISTENT_TX_TS_MAX),
                    Value::from_i64(new_i64),
                ],
                2,
            )?
        );
        let data = with_mvcc_checkpoint_allocation_site!(
            CheckpointMetadataPayload,
            crate::alloc::try_arc_slice_from_slice_in(
                record.get_payload(),
                self.mvstore.allocator(),
            )?
        );
        with_mvcc_checkpoint_allocation_site!(CheckpointWriteSet, {
            self.write_set.try_push((
                RowID::new(table_id, RowKey::Int(1)),
                RowVersion {
                    id: 0,
                    begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(
                        new,
                    ))),
                    end: crate::mvcc::database::PackedTs::pack(None),
                    data: Some(data),
                    btree_resident: true,
                    materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                },
                None,
            ))?;
        });
        Ok(())
    }

    fn step_inner(&mut self, _context: &()) -> Result<TransitionResult<CheckpointResult>> {
        match &self.state {
            CheckpointState::PrepareCheckpoint => {
                let passive = self.mvstore.uses_passive_checkpoint();
                if passive {
                    // The passive checkpoint acquires the blocking lock only after
                    // collection, so it needs an explicit single-orchestrator gate. The
                    // blocking (flag-off) path takes the lock up front and gets that
                    // invariant — plus Busy-on-contention — from the lock itself, so it
                    // does not use this gate.
                    if self
                        .mvstore
                        .checkpoint_in_progress
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                    {
                        // Another checkpoint is already running. Only the commit
                        // auto-checkpoint (PASSIVE, `update_transaction_state` false) does
                        // no work, because the running checkpoint moves the rows. An
                        // explicit checkpoint returns Busy, as on the flag-off path. A
                        // no-op result would be `0|0|0`, the same result as a checkpoint
                        // that empties the log, so the caller could not see that nothing
                        // occurred.
                        let auto_checkpoint = matches!(self.mode, CheckpointMode::Passive { .. })
                            && !self.update_transaction_state;
                        if !auto_checkpoint {
                            return Err(crate::LimboError::Busy);
                        }
                        self.state = CheckpointState::Finalize;
                        return Ok(TransitionResult::Done(CheckpointResult::default()));
                    }
                    self.owns_checkpoint_in_progress = true;
                }

                if passive {
                    self.snapshot_ts = self.mvstore.checkpoint_snapshot_ts();
                    self.full_scan_generation = self.mvstore.checkpoint_full_scan_generation();
                    // Checkpoint state machines can be created before they are run.
                    // Resample after serializing so already-durable index deletes are not replayed.
                    self.refresh_checkpoint_bounds();
                    self.state = CheckpointState::BuildLocalSchemaView;
                } else {
                    self.state = CheckpointState::AcquireLock;
                }
                Ok(TransitionResult::Continue)
            }
            CheckpointState::AcquireLock => {
                inject_transition_yield!(self, CheckpointYieldPoint::BeforeAcquireLock);

                tracing::debug!("Acquiring blocking checkpoint lock");
                if !self.lock_states.blocking_checkpoint_lock_held {
                    let locked = self.checkpoint_lock.write();
                    if !locked {
                        return Err(crate::LimboError::Busy);
                    }
                    self.lock_states.blocking_checkpoint_lock_held = true;
                }

                // Sample the snapshot only after the stop-the-world lock: no concurrent
                // commits can land between snapshot_ts and collection on this path.
                self.snapshot_ts = self.mvstore.checkpoint_snapshot_ts();
                self.full_scan_generation = self.mvstore.checkpoint_full_scan_generation();
                // Checkpoint state machines can be created before they are run.
                // Resample after serializing with other checkpoints so already-durable
                // index deletes are not replayed, and keep schema-derived index metadata
                // aligned with the refreshed durable boundary.
                self.refresh_checkpoint_bounds();
                self.refresh_schema_metadata();
                self.state = CheckpointState::CollectTableRows;
                Ok(TransitionResult::Continue)
            }
            CheckpointState::BuildLocalSchemaView => {
                if self.build_local_schema_sm.is_none() {
                    let began = !self
                        .pager
                        .wal
                        .as_ref()
                        .is_some_and(|wal| wal.holds_read_lock());
                    if began {
                        self.pager.begin_read_tx()?;
                    }
                    self.build_local_schema_began_read_tx = began;
                    self.build_local_schema_sm =
                        Some(StateMachine::new(BuildLocalSchemaViewStateMachine::new(
                            self.pager.clone(),
                            self.mvstore.clone(),
                            self.connection.clone(),
                            self.snapshot_ts,
                        )));
                }
                let sm = self
                    .build_local_schema_sm
                    .as_mut()
                    .expect("build_local_schema_sm just set");
                match sm.step(&())? {
                    IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                    IOResult::Done(schema) => {
                        self.local_schema = Some(schema);
                        let local = self
                            .local_schema
                            .as_ref()
                            .expect("local_schema just set")
                            .clone();
                        // Key each index by the binding that owns its root page AT snapshot_ts —
                        // the same id collect_index_rows uses (mvstore.index_rows is keyed by the
                        // owning id). Resolving at the *current* owner (u64::MAX) instead would,
                        // under concurrent page reuse, key a present index under a different (reused)
                        // id, so WriteIndexRow would fail to find its Index struct and drop real
                        // entries ("row N missing from index"). filter_map: an index whose root has
                        // no binding covering the snapshot is not part of this snapshot.
                        self.index_id_to_index = local
                            .all_indexes()
                            .filter(|index| index.is_btree_backed())
                            .filter_map(|index| {
                                turso_assert!(
                                    index.root_page != 0,
                                    "index root_page must be non-zero"
                                );
                                self.mvstore
                                    .try_get_table_id_from_root_page_at(
                                        index.root_page,
                                        self.snapshot_ts,
                                    )
                                    .map(|id| (id, index.clone()))
                            })
                            .collect();
                        self.build_local_schema_sm = None;
                        if self.build_local_schema_began_read_tx {
                            self.pager.end_read_tx();
                            self.build_local_schema_began_read_tx = false;
                        }
                        self.state = CheckpointState::CollectTableRows;
                        Ok(TransitionResult::Continue)
                    }
                }
            }
            CheckpointState::CollectTableRows => {
                inject_transition_yield!(self, CheckpointYieldPoint::BeforeCollectTableRows);
                if let Some(io) = self.collect_table_rows()? {
                    return Ok(TransitionResult::Io(io));
                }
                tracing::debug!("Collected {} committed versions", self.write_set.len());
                self.state = CheckpointState::CollectIndexRows;
                inject_transition_yield!(self, CheckpointYieldPoint::AfterCollectTableRows);
                Ok(TransitionResult::Continue)
            }
            CheckpointState::CollectIndexRows => {
                if let Some(io) = self.collect_index_rows()? {
                    return Ok(TransitionResult::Io(io));
                }
                tracing::debug!("Collected {} index row changes", self.index_write_set.len());

                let passive = self.mvstore.uses_passive_checkpoint();
                if passive {
                    inject_transition_yield!(self, CheckpointYieldPoint::BeforeAcquireLock);
                    // Passive path: collection AND the btree write phase run without the
                    // blocking lock. The only serialized point is the brief publish window in
                    // CommitPagerTxn.
                }

                let durable_old = self.durable_txid_max_old.map(u64::from).unwrap_or_default();
                #[cfg(any(test, debug_assertions))]
                {
                    let collected_max = self.max_collected_version_timestamp();
                    turso_assert!(
                        self.snapshot_ts >= collected_max,
                        "MVCC checkpoint collected version timestamp above snapshot",
                        { "collected_max": collected_max, "snapshot_ts": self.snapshot_ts }
                    );
                }
                self.durable_txid_max_new = durable_old.max(self.snapshot_ts);
                self.maybe_stage_mvcc_metadata_write()?;

                self.mvstore.storage.on_checkpoint_start()?;

                if self.write_set.is_empty() && self.index_write_set.is_empty() {
                    // Nothing to checkpoint, skip pager txn and go straight to WAL checkpoint.
                    self.state = CheckpointState::CheckpointWal;
                } else {
                    self.state = CheckpointState::BeginPagerTxn;
                }
                Ok(TransitionResult::Continue)
            }
            CheckpointState::BeginPagerTxn => {
                tracing::debug!("Beginning pager transaction");
                // Start a pager transaction to write committed versions to B-tree
                let read_tx_active = self
                    .pager
                    .wal
                    .as_ref()
                    .is_some_and(|wal| wal.holds_read_lock());
                if !read_tx_active {
                    self.pager.begin_read_tx()?;
                    self.lock_states.pager_read_tx = true;
                }

                self.pager
                    .io
                    .block(|| self.pager.begin_write_tx(WalAutoActions::all_enabled()))?;
                if self.update_transaction_state {
                    self.connection.set_tx_state(TransactionState::Write {
                        schema_did_change: false,
                    }); // TODO: schema_did_change??
                }
                self.lock_states.pager_write_tx = true;
                // The write sets grow by doubling while the versions are collected, and they
                // do not change from here. The writes and the GC after them keep the write
                // sets, so free the room that they do not use.
                self.write_set.shrink_to_fit();
                self.index_write_set.shrink_to_fit();
                // Each table row and index row that the next states write or delete sets
                // its flag.
                self.written_table_rows = crate::alloc::try_vec![false; self.write_set.len()]?;
                self.written_index_rows =
                    crate::alloc::try_vec![false; self.index_write_set.len()]?;
                self.state = CheckpointState::WriteRow {
                    write_set_index: 0,
                    requires_seek: true,
                };
                Ok(TransitionResult::Continue)
            }

            CheckpointState::WriteRow {
                write_set_index,
                requires_seek,
            } => {
                let write_set_index = *write_set_index;
                let requires_seek = *requires_seek;

                if !self.has_more_rows(write_set_index) {
                    // Done writing all table rows, now process index rows
                    if self.index_write_set.is_empty() {
                        // No index rows to write, compact sequence
                        // backing tables, then commit.
                        self.state = CheckpointState::CompactSequences;
                    } else {
                        // Start writing index rows
                        self.state = CheckpointState::WriteIndexRow {
                            index_write_set_index: 0,
                            requires_seek: true,
                        };
                    }
                    return Ok(TransitionResult::Continue);
                }

                let (num_columns, table_id, special_write, drop_ts) = {
                    let (row_id, row_version, special_write) = self
                        .get_current_row_version(write_set_index)
                        .ok_or_else(|| {
                            LimboError::InternalError(
                                "row version not found in write set".to_string(),
                            )
                        })?;
                    tracing::trace!("checkpointing row {row_version:?} ");
                    // Commit ts of the tombstone driving a destroy, so a dropped checkpointed
                    // object can be retired into `retired_rootpages` for readers still at an
                    // older snapshot (see the BTreeDestroy/BTreeDestroyIndex arms below).
                    let drop_ts = match row_version.end() {
                        Some(TxTimestampOrID::Timestamp(ts)) => Some(ts),
                        _ => None,
                    };
                    (
                        row_version.column_count(row_id),
                        row_id.table_id,
                        special_write.as_deref().copied(),
                        drop_ts,
                    )
                };
                tracing::debug!(
                    "WriteRow: num_columns={num_columns}, table_id={table_id:?}, special_write={special_write:?}"
                );

                // Handle CREATE TABLE / DROP TABLE / CREATE INDEX / DROP INDEX ops
                if let Some(special_write) = special_write {
                    match special_write {
                        SpecialWrite::BTreeCreate { table_id, .. } => {
                            let created_root_page: u32 = self.pager.io.block(|| {
                                self.pager.btree_create(&CreateBTreeFlags::new_table())
                            })?;
                            // STAGE the binding: the checkpoint must resolve table_id -> root while
                            // writing rows below, but the pages are not durable until
                            // CommitPagerTxn, so it stays physically invisible to readers
                            // (visible_from = u64::MAX) until the post-commit publish window.
                            // Undo-logged: reverted if the checkpoint fails before commit.
                            self.ckpt_rootmap_alloc(table_id, created_root_page as u64);
                            self.staged_roots.push(table_id);
                        }
                        SpecialWrite::BTreeDestroy {
                            table_id,
                            root_page,
                            num_columns,
                        } => {
                            let known_root_page = self
                                .mvstore
                                .current_root_page(&table_id)
                                .expect("Table ID does not have a root page");
                            turso_assert_eq!(
                                known_root_page,
                                root_page,
                                "checkpoint root page mismatch for BTreeDestroy",
                                { "known_root_page": known_root_page, "schema_root_page": root_page }
                            );
                            let cursor = if let Some(cursor) = self.cursors.get(&known_root_page) {
                                cursor.clone()
                            } else {
                                let cursor = BTreeCursor::new_table(
                                    self.pager.clone(),
                                    known_root_page as i64,
                                    num_columns,
                                );
                                let cursor = Arc::new(RwLock::new(cursor));
                                self.cursors.insert(root_page, cursor.clone());
                                cursor
                            };
                            self.pager.io.block(|| cursor.write().btree_destroy())?;
                            // Evict stale cursor.
                            self.cursors.remove(&root_page);
                            self.destroyed_tables.insert(table_id);
                            self.freed_root_pages.insert(root_page as i64);
                            // Deferred destroy: retire the binding (set its `end` to the drop ts)
                            // but keep it, so a transaction still scanning this table at an older
                            // snapshot resolves the (read-mark-protected) root page. GC'd once
                            // `lwm` passes the drop. Defensively remove if the drop ts is unknown.
                            if let Some(drop_ts) = drop_ts {
                                self.ckpt_rootmap_retire(table_id, drop_ts);
                            } else {
                                self.ckpt_rootmap_remove(table_id);
                            }
                        }
                        SpecialWrite::BTreeCreateIndex { index_id, .. } => {
                            let created_root_page: u32 = self.pager.io.block(|| {
                                self.pager.btree_create(&CreateBTreeFlags::new_index())
                            })?;
                            // Staged (see BTreeCreate); published in the post-commit window.
                            // Undo-logged: reverted if the checkpoint fails before commit.
                            self.ckpt_rootmap_alloc(index_id, created_root_page as u64);
                            self.staged_roots.push(index_id);
                            // Index struct should already be stored in index_id_to_index from collect_committed_versions
                            turso_assert!(
                                self.index_id_to_index.contains_key(&index_id),
                                "checkpoint index struct missing before BTreeCreateIndex",
                                { "index_id": i64::from(index_id) }
                            );
                        }
                        SpecialWrite::BTreeDestroyIndex {
                            index_id,
                            root_page,
                            num_columns,
                        } => {
                            let known_root_page = self
                                .mvstore
                                .current_root_page(&index_id)
                                .expect("Index ID does not have a root page");
                            turso_assert_eq!(
                                known_root_page,
                                root_page,
                                "checkpoint root page mismatch for BTreeDestroyIndex",
                                { "known_root_page": known_root_page, "schema_root_page": root_page }
                            );

                            let cursor = if let Some(cursor) = self.cursors.get(&known_root_page) {
                                cursor.clone()
                            } else if let Some(index) = self.index_id_to_index.get(&index_id) {
                                let cursor = BTreeCursor::new_index(
                                    self.pager.clone(),
                                    known_root_page as i64,
                                    index.as_ref(),
                                    num_columns,
                                )?;
                                let cursor = Arc::new(RwLock::new(cursor));
                                self.cursors.insert(root_page, cursor.clone());
                                cursor
                            } else {
                                // DROP INDEX destroy path: schema may no longer contain the index definition.
                                // We only need a cursor to destroy pages so num_columns is not important.
                                Arc::new(RwLock::new(BTreeCursor::new_table(
                                    self.pager.clone(),
                                    known_root_page as i64,
                                    num_columns,
                                )))
                            };
                            self.pager.io.block(|| cursor.write().btree_destroy())?;
                            // Evict stale cursor.
                            self.cursors.remove(&root_page);
                            self.destroyed_indexes.insert(index_id);
                            self.freed_root_pages.insert(root_page as i64);
                            // Deferred destroy: retire the binding (set its `end`) but keep it so
                            // a transaction still scanning this index at an older snapshot resolves
                            // the (read-mark-protected) root page. GC'd once `lwm` passes the drop.
                            if let Some(drop_ts) = drop_ts {
                                self.ckpt_rootmap_retire(index_id, drop_ts);
                            } else {
                                self.ckpt_rootmap_remove(index_id);
                            }
                        }
                    }
                }

                if self.destroyed_tables.contains(&table_id) {
                    // Don't write rows for tables that will be destroyed in this checkpoint.
                    self.state = CheckpointState::WriteRow {
                        write_set_index: write_set_index + 1,
                        requires_seek: true,
                    };
                    return Ok(TransitionResult::Continue);
                }

                let is_delete = self
                    .get_current_row_version(write_set_index)
                    .is_some_and(|(_, v, _)| v.end().is_some());
                if is_delete && !self.table_exists_for_snapshot(table_id) {
                    self.state = CheckpointState::WriteRow {
                        write_set_index: write_set_index + 1,
                        requires_seek: true,
                    };
                    return Ok(TransitionResult::Continue);
                }

                let root_page = self.resolve_checkpoint_root(table_id).unwrap_or_else(|| {
                    panic!(
                        "Table ID does not have a root page: {table_id}, row_version: {:?}",
                        self.get_current_row_version(write_set_index)
                            .expect("row version should exist")
                    )
                });

                tracing::debug!("WriteRow: resolved root page: root_page={root_page}");

                // If a table was created, it now has a real root page allocated for it, but the 'root_page' field in the sqlite_schema record is still the table id.
                // So we need to rewrite the row version to use the real root page.
                if let Some(SpecialWrite::BTreeCreate {
                    table_id,
                    sqlite_schema_rowid,
                }) = special_write
                {
                    let root_page = self
                        .resolve_checkpoint_root(table_id)
                        .expect("Table ID does not have a root page");
                    let row_version = {
                        let alloc = self.mvstore.allocator();
                        let (row_id, row_version, _) = self
                            .get_current_row_version_mut(write_set_index)
                            .ok_or_else(|| {
                                LimboError::InternalError(
                                    "row version not found in write set".to_string(),
                                )
                            })?;
                        let record =
                            SqliteSchemaRow::from_record_bytes(row_version.payload(row_id))?
                                .with_root_page(root_page as i64)
                                .to_record()?;
                        // Btree creation has already happened by this point; an injected fault
                        // while publishing the sqlite_schema root page can leave retry state with
                        // a durable btree and a stale rootpage=0 schema row.
                        // TODO: make this rewrite resumable before re-enabling fault injection.
                        row_version.data = Some(crate::without_allocation_faults!(
                            crate::alloc::try_arc_slice_from_slice_in(record.get_payload(), alloc)?
                        ));
                        row_version.clone()
                    };
                    self.created_btrees.insert(
                        sqlite_schema_rowid,
                        CreatedBtree {
                            table_id,
                            root_page,
                            sqlite_schema_row: row_version,
                        },
                    );
                } else if let Some(SpecialWrite::BTreeCreateIndex {
                    index_id,
                    sqlite_schema_rowid,
                }) = special_write
                {
                    // Same for index btrees.
                    let root_page = self
                        .resolve_checkpoint_root(index_id)
                        .expect("Index ID does not have a root page");
                    let row_version = {
                        let alloc = self.mvstore.allocator();
                        let (row_id, row_version, _) = self
                            .get_current_row_version_mut(write_set_index)
                            .ok_or_else(|| {
                                LimboError::InternalError(
                                    "row version not found in write set".to_string(),
                                )
                            })?;
                        let record =
                            SqliteSchemaRow::from_record_bytes(row_version.payload(row_id))?
                                .with_root_page(root_page as i64)
                                .to_record()?;
                        // Btree creation has already happened by this point; an injected fault
                        // while publishing the sqlite_schema root page can leave retry state with
                        // a durable btree and a stale rootpage=0 schema row.
                        // TODO: make this rewrite resumable before re-enabling fault injection.
                        row_version.data = Some(crate::without_allocation_faults!(
                            crate::alloc::try_arc_slice_from_slice_in(record.get_payload(), alloc)?
                        ));
                        row_version.clone()
                    };

                    self.created_btrees.insert(
                        sqlite_schema_rowid,
                        CreatedBtree {
                            table_id: index_id,
                            root_page,
                            sqlite_schema_row: row_version,
                        },
                    );
                }

                // Get or create cursor for this table
                let cursor = if let Some(cursor) = self.cursors.get(&root_page) {
                    cursor.clone()
                } else {
                    let cursor =
                        BTreeCursor::new_table(self.pager.clone(), root_page as i64, num_columns);
                    let cursor = Arc::new(RwLock::new(cursor));
                    self.cursors.insert(root_page, cursor.clone());
                    cursor
                };

                let (row_id, row_version, _) = self
                    .get_current_row_version(write_set_index)
                    .ok_or_else(|| {
                        LimboError::InternalError("row version not found in write set".to_string())
                    })?;

                // Check if this is an insert or delete
                if row_version.end().is_some() {
                    // This is a delete operation.
                    // Don't write the deletion record to the b-tree if the b-tree was just created; we can no-op in this case,
                    // since there is no existing row to delete.
                    if self
                        .created_btrees
                        .values()
                        .any(|created| created.table_id == row_id.table_id)
                    {
                        self.state = CheckpointState::WriteRow {
                            write_set_index: write_set_index + 1,
                            requires_seek: true,
                        };
                        return Ok(TransitionResult::Continue);
                    }
                    let state_machine =
                        self.mvstore.delete_row_from_pager(row_id.clone(), cursor)?;
                    self.delete_row_state_machine = Some(state_machine);
                    self.state = CheckpointState::DeleteRowStateMachine { write_set_index };
                } else {
                    // This is an insert/update operation
                    let state_machine = self.mvstore.write_row_to_pager(
                        &row_version.row(row_id),
                        cursor,
                        requires_seek,
                    )?;
                    self.write_row_state_machine = Some(state_machine);
                    self.state = CheckpointState::WriteRowStateMachine { write_set_index };
                }

                Ok(TransitionResult::Continue)
            }

            CheckpointState::WriteRowStateMachine { write_set_index } => {
                let write_set_index = *write_set_index;
                let write_row_state_machine =
                    self.write_row_state_machine.as_mut().ok_or_else(|| {
                        LimboError::InternalError(
                            "write_row_state_machine not initialized".to_string(),
                        )
                    })?;

                match write_row_state_machine.step(&())? {
                    IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                    IOResult::Done(_) => {
                        self.record_written_table_row(write_set_index);
                        let requires_seek = self.next_requires_seek_after_insert(write_set_index);
                        self.state = CheckpointState::WriteRow {
                            write_set_index: write_set_index + 1,
                            requires_seek,
                        };
                        Ok(TransitionResult::Continue)
                    }
                }
            }

            CheckpointState::DeleteRowStateMachine { write_set_index } => {
                let write_set_index = *write_set_index;
                let delete_row_state_machine =
                    self.delete_row_state_machine.as_mut().ok_or_else(|| {
                        LimboError::InternalError(
                            "delete_row_state_machine not initialized".to_string(),
                        )
                    })?;

                match delete_row_state_machine.step(&())? {
                    IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                    IOResult::Done(_) => {
                        self.record_written_table_row(write_set_index);
                        self.state = CheckpointState::WriteRow {
                            write_set_index: write_set_index + 1,
                            requires_seek: true,
                        };
                        Ok(TransitionResult::Continue)
                    }
                }
            }

            CheckpointState::WriteIndexRow {
                index_write_set_index,
                requires_seek,
            } => {
                let index_write_set_index = *index_write_set_index;
                let requires_seek = *requires_seek;

                if index_write_set_index >= self.index_write_set.len() {
                    // Done writing all index rows, compact sequence
                    // backing tables, then commit.
                    self.state = CheckpointState::CompactSequences;
                    return Ok(TransitionResult::Continue);
                }

                let (row_id, row_version, is_delete) = &self.index_write_set[index_write_set_index];
                let index_id = &row_id.table_id;

                // Skip destroyed indexes
                if self.destroyed_indexes.contains(index_id) {
                    self.state = CheckpointState::WriteIndexRow {
                        index_write_set_index: index_write_set_index + 1,
                        requires_seek: true,
                    };
                    return Ok(TransitionResult::Continue);
                }

                // The index is absent from the snapshot schema (index_id_to_index is built from
                // local_schema at snapshot_ts). That means the index does not exist at the
                // checkpoint snapshot — it was dropped — so its whole btree is (or will be)
                // destroyed wholesale. DROP does not tombstone each in-memory index-entry
                // version, so collect_index_rows still picks them up as live inserts/tombstones;
                // materializing them into the (possibly reused) root page would corrupt. Skip
                // every entry for a snapshot-absent index, mirroring the destroyed_indexes skip.
                let Some(index) = self.index_id_to_index.get(index_id) else {
                    self.state = CheckpointState::WriteIndexRow {
                        index_write_set_index: index_write_set_index + 1,
                        requires_seek: true,
                    };
                    return Ok(TransitionResult::Continue);
                };

                if *is_delete && !self.table_exists_for_snapshot(*index_id) {
                    self.state = CheckpointState::WriteIndexRow {
                        index_write_set_index: index_write_set_index + 1,
                        requires_seek: true,
                    };
                    return Ok(TransitionResult::Continue);
                }

                // Get root page for this index
                let root_page = self
                    .resolve_checkpoint_root(*index_id)
                    .unwrap_or_else(|| panic!("Index ID {index_id} does not have a root page"));

                // Get or create cursor for this index
                let cursor = if let Some(cursor) = self.cursors.get(&root_page) {
                    cursor.clone()
                } else {
                    let cursor = BTreeCursor::new_index(
                        self.pager.clone(),
                        root_page as i64,
                        index.as_ref(),
                        index.columns.len(),
                    )?;
                    let cursor = Arc::new(RwLock::new(cursor));
                    self.cursors.insert(root_page, cursor.clone());
                    cursor
                };

                // Check if this is an insert or delete
                if *is_delete {
                    // This is a delete operation. Don't write the deletion record to the b-tree if the b-tree was just created; we can no-op in this case,
                    // since there is no existing row to delete.
                    if self
                        .created_btrees
                        .values()
                        .any(|created| created.table_id == row_id.table_id)
                    {
                        self.state = CheckpointState::WriteIndexRow {
                            index_write_set_index: index_write_set_index + 1,
                            requires_seek: true,
                        };
                        return Ok(TransitionResult::Continue);
                    }
                    let state_machine =
                        self.mvstore.delete_row_from_pager(row_id.clone(), cursor)?;
                    self.delete_row_state_machine = Some(state_machine);
                    self.state = CheckpointState::DeleteIndexRowStateMachine {
                        index_write_set_index,
                    };
                } else {
                    // This is an insert/update operation
                    let state_machine = self.mvstore.write_row_to_pager(
                        &row_version.row(row_id),
                        cursor,
                        requires_seek,
                    )?;
                    self.write_row_state_machine = Some(state_machine);
                    self.state = CheckpointState::WriteIndexRowStateMachine {
                        index_write_set_index,
                    };
                }

                Ok(TransitionResult::Continue)
            }

            CheckpointState::WriteIndexRowStateMachine {
                index_write_set_index,
            } => {
                let index_write_set_index = *index_write_set_index;
                let write_row_state_machine =
                    self.write_row_state_machine.as_mut().ok_or_else(|| {
                        LimboError::InternalError(
                            "write_row_state_machine not initialized".to_string(),
                        )
                    })?;

                match write_row_state_machine.step(&())? {
                    IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                    IOResult::Done(_) => {
                        self.written_index_rows[index_write_set_index] = true;
                        self.state = CheckpointState::WriteIndexRow {
                            index_write_set_index: index_write_set_index + 1,
                            requires_seek: true,
                        };
                        Ok(TransitionResult::Continue)
                    }
                }
            }

            CheckpointState::DeleteIndexRowStateMachine {
                index_write_set_index,
            } => {
                let index_write_set_index = *index_write_set_index;
                let delete_row_state_machine =
                    self.delete_row_state_machine.as_mut().ok_or_else(|| {
                        LimboError::InternalError(
                            "delete_row_state_machine not initialized".to_string(),
                        )
                    })?;

                match delete_row_state_machine.step(&())? {
                    IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                    IOResult::Done(_) => {
                        self.written_index_rows[index_write_set_index] = true;
                        self.state = CheckpointState::WriteIndexRow {
                            index_write_set_index: index_write_set_index + 1,
                            requires_seek: true,
                        };
                        Ok(TransitionResult::Continue)
                    }
                }
            }

            CheckpointState::CompactSequences => {
                if self.seq_compact.is_none() {
                    let pending = self.pending_sequence_compactions()?;
                    if pending.is_empty() {
                        self.state = CheckpointState::CommitPagerTxn;
                        return Ok(TransitionResult::Continue);
                    }
                    self.seq_compact = Some(SeqCompactDriver {
                        pending,
                        current_idx: 0,
                        cursor: None,
                        phase: SeqCompactPhase::SeekWatermark,
                        watermark_key: None,
                        pending_delete_rowid: None,
                        pager: self.pager.clone(),
                        mvstore: self.mvstore.clone(),
                        passive: matches!(self.mode, CheckpointMode::Passive { .. }),
                        compacted: crate::alloc::vec![],
                    });
                }
                let driver = self.seq_compact.as_mut().expect("seq_compact set above");
                match driver.step()? {
                    IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                    IOResult::Done(()) => {
                        // Passive recorded its deletes instead of applying them; carry them to the
                        // clock-ordered publish window. Blocking applied them directly (empty).
                        let driver = self.seq_compact.take().expect("seq_compact set above");
                        self.pending_seq_deletes = driver.compacted;
                        self.state = CheckpointState::CommitPagerTxn;
                        Ok(TransitionResult::Continue)
                    }
                }
            }
            CheckpointState::CommitPagerTxn => {
                inject_transition_yield!(self, CheckpointYieldPoint::BeforePagerCommit);
                let passive = matches!(self.mode, CheckpointMode::Passive { .. });
                let passive_auto_publish_retry = passive && !self.update_transaction_state;
                // Passive: btree commit and publish run off the RW lock (drain bit only).
                let lock_before_commit = !passive;
                if lock_before_commit && !self.lock_states.blocking_checkpoint_lock_held {
                    if !self.checkpoint_lock.write() {
                        return Err(crate::LimboError::Busy);
                    }
                    self.lock_states.blocking_checkpoint_lock_held = true;
                }
                if !self.pager_commit_done {
                    if !self.header_staged_for_commit {
                        let mut checkpoint_header =
                            *self.mvstore.global_header.read().as_ref().ok_or_else(|| {
                                LimboError::InternalError(
                                    "global_header not initialized during checkpoint".to_string(),
                                )
                            })?;
                        checkpoint_header.schema_cookie =
                            self.database.schema.lock().schema_version.into();
                        let staged_header = self.pager.io.block(|| {
                            self.pager.with_header_mut(|header| {
                                // Keep pager-maintained fields (for example database_size/change_counter)
                                // intact, and apply only MVCC header mutations that are authored via
                                // SetCookie/PRAGMA paths.
                                header.schema_cookie = checkpoint_header.schema_cookie;
                                header.user_version = checkpoint_header.user_version;
                                header.application_id = checkpoint_header.application_id;
                                header.vacuum_mode_largest_root_page =
                                    checkpoint_header.vacuum_mode_largest_root_page;
                                header.incremental_vacuum_enabled =
                                    checkpoint_header.incremental_vacuum_enabled;
                                *header
                            })
                        })?;
                        self.staged_checkpoint_header = Some(staged_header);
                        self.header_staged_for_commit = true;
                    }
                    // On commit_tx failure the `?` rolls back the pager txn; durable_txid_max and
                    // the log offset stay put, so a retry re-stages from the previous boundary.
                    tracing::debug!("Committing pager transaction");
                    let commit_result = self.pager.commit_tx(
                        &self.connection,
                        self.sync_mode,
                        self.update_transaction_state,
                    );
                    self.pager_commit_io = match &commit_result {
                        Ok(IOResult::IO(io)) => Some(io.0.clone()),
                        _ => None,
                    };
                    match commit_result? {
                        IOResult::Done(_) => {
                            self.pager_commit_done = true;
                            self.lock_states.pager_read_tx = false;
                            self.lock_states.pager_write_tx = false;
                        }
                        IOResult::IO(io) => return Ok(TransitionResult::Io(io)),
                    }
                }
                inject_transition_yield!(self, CheckpointYieldPoint::BeforePublishWindow);
                if passive {
                    if !self.mvstore.try_begin_passive_publish_window() {
                        if passive_auto_publish_retry {
                            tracing::debug!(
                                "passive checkpoint publish contended; yielding for retry"
                            );
                            return Ok(TransitionResult::Io(
                                IOCompletions(Completion::new_yield()),
                            ));
                        }
                        return Err(crate::LimboError::Busy);
                    }
                    let materialized_at = WalPos::from_pair(self.pager.wal_pos());
                    self.apply_passive_publish_window_ordered(materialized_at)?;
                } else if !self.lock_states.blocking_checkpoint_lock_held {
                    if !self.checkpoint_lock.write() {
                        return Err(crate::LimboError::Busy);
                    }
                    self.lock_states.blocking_checkpoint_lock_held = true;
                    let materialized_at = WalPos::from_pair(self.pager.wal_pos());
                    // Blocking holds the lock: SeqCompact applied its deletes+purge directly under
                    // the contract, so there are no recorded passive deletes to publish (None).
                    self.apply_checkpoint_publish_window(materialized_at, None)?;
                } else {
                    let materialized_at = WalPos::from_pair(self.pager.wal_pos());
                    self.apply_checkpoint_publish_window(materialized_at, None)?;
                }
                inject_transition_failure!(
                    self,
                    CheckpointYieldPoint::AfterDurableBoundaryAdvanced
                );
                inject_transition_yield!(self, CheckpointYieldPoint::AfterDurableBoundaryAdvanced);
                Ok(TransitionResult::Continue)
            }

            CheckpointState::TruncateLogicalLog => {
                tracing::debug!("Truncating logical log file");
                let c = self.truncate_logical_log()?;
                self.state = CheckpointState::FinishTruncateLogicalLog;
                // if Completion Completed without errors we can continue
                if c.succeeded() {
                    Ok(TransitionResult::Continue)
                } else {
                    Ok(TransitionResult::Io(IOCompletions(c)))
                }
            }

            CheckpointState::FinishTruncateLogicalLog => {
                self.mvstore.storage.finish_truncate();
                if self.clears_whole_logical_log() {
                    turso_assert!(
                        self.mvstore.storage.logical_log_offset() == 0,
                        "TRUNCATE checkpoint must reset logical log offset to 0"
                    );
                    turso_assert!(
                        self.mvstore
                            .get_logical_log_file()
                            .size()
                            .expect("logical log file size should be readable after truncate")
                            == 0,
                        "TRUNCATE checkpoint must zero the logical log file"
                    );
                }
                self.state = CheckpointState::TruncateWal;
                Ok(TransitionResult::Continue)
            }

            CheckpointState::CheckpointWal => {
                tracing::debug!("Performing checkpoint on WAL");
                match self.checkpoint_wal() {
                    Ok(IOResult::Done(result)) => {
                        self.checkpoint_result = Some(result);
                        self.state = CheckpointState::SyncDbFile;
                        Ok(TransitionResult::Continue)
                    }
                    Ok(IOResult::IO(io)) => Ok(TransitionResult::Io(io)),
                    // Busy under a DbFile reader: finish without publishing nbackfills.
                    Err(err)
                        if matches!(*err, crate::LimboError::Busy)
                            && matches!(self.mode, CheckpointMode::Passive { .. }) =>
                    {
                        tracing::debug!(
                            "Passive WAL checkpoint Busy under pinned DbFile reader; continuing without backfill"
                        );
                        let (max_frame, nbackfills) = self
                            .pager
                            .wal
                            .as_ref()
                            .map(|wal| (wal.get_max_frame_in_wal(), wal.backfill_frame()))
                            .unwrap_or((0, 0));
                        self.checkpoint_result =
                            Some(CheckpointResult::new(max_frame, nbackfills, 0));
                        self.state = CheckpointState::TruncateLogicalLog;
                        Ok(TransitionResult::Continue)
                    }
                    Err(e) => Err(*e),
                }
            }

            CheckpointState::SyncDbFile => {
                // Fsync DB before WAL truncate / publish_backfill (pager PublishBackfill order).
                // Crash after truncate but before fsync would lose checkpointed data.
                if self.sync_mode == SyncMode::Off {
                    tracing::debug!("Skipping fsync of database file (synchronous=off)");
                    self.publish_wal_backfill_if_needed();
                    self.state = CheckpointState::TruncateLogicalLog;
                    return Ok(TransitionResult::Continue);
                }

                let checkpoint_result = self
                    .checkpoint_result
                    .as_mut()
                    .expect("checkpoint_result should be set");

                // Only sync if we actually backfilled any frames
                if checkpoint_result.wal_checkpoint_backfilled == 0 {
                    self.state = CheckpointState::TruncateLogicalLog;
                    return Ok(TransitionResult::Continue);
                }

                // Check if we already sent the sync
                if checkpoint_result.db_sync_sent {
                    self.publish_wal_backfill_if_needed();
                    self.state = CheckpointState::TruncateLogicalLog;
                    return Ok(TransitionResult::Continue);
                }

                tracing::debug!("Fsyncing database file before WAL truncation");
                let c = self
                    .pager
                    .db_file
                    .sync(Completion::new_sync(|_| {}), self.pager.get_sync_type())?;
                checkpoint_result.db_sync_sent = true;
                Ok(TransitionResult::Io(IOCompletions(c)))
            }

            CheckpointState::TruncateWal => {
                if self.mode.should_restart_log() {
                    // Truncate/Restart renumbers WAL frames — only safe stop-the-world. Acquire
                    // the lock if the blocking path didn't already. Passive never restarts the
                    // log, so it skips this branch and stays lock-free.
                    if !self.lock_states.blocking_checkpoint_lock_held {
                        if !self.checkpoint_lock.write() {
                            return Err(crate::LimboError::Busy);
                        }
                        self.lock_states.blocking_checkpoint_lock_held = true;
                    }
                    // Zero the WAL file explicitly: MVCC calls wal.checkpoint() directly,
                    // bypassing the pager's TruncateWalFile. Resumable on IO until Done.
                    let Some(wal) = &self.pager.wal else {
                        panic!("No WAL to truncate");
                    };
                    let checkpoint_result = self
                        .checkpoint_result
                        .as_mut()
                        .expect("checkpoint_result should be set");
                    if let IOResult::IO(io) =
                        wal.truncate_wal(checkpoint_result, self.pager.get_sync_type())?
                    {
                        return Ok(TransitionResult::Io(io));
                    }
                }
                // Passive leaves the WAL non-empty; the logical log is already truncated, so
                // recovery sees NoLog + committed WAL — the normal passive steady state.
                // Scope to THIS checkpoint's own staged work: a no-op (nothing-to-write) pass
                // staged nothing, and a real publish drains both. A global schema scan would
                // false-trip on owned-negative leftovers from an earlier checkpoint that mapped
                // a root positive but couldn't patch the (not-yet-adopted) live schema — benign,
                // since cursors resolve negative->positive via table_id_to_rootpage.
                turso_assert!(
                    self.created_btrees.is_empty() && self.staged_roots.is_empty(),
                    "checkpoint finalized with un-published staged schema roots"
                );
                self.mvstore
                    .durable_txid_max
                    .store(self.durable_txid_max_new, Ordering::SeqCst);
                // Publish the WAL backfill boundary as the passive checkpoint GC floor: a version
                // materialized at or below it is durable in the DB file, hence reachable by
                // every snapshot. Un-backfilled ones stay retained for low-frame readers.
                let (seq, _) = self.pager.wal_pos();
                let backfill =
                    WalPos::from_pair((seq, self.pager.wal_backfill_frame().unwrap_or(0)));
                *self.mvstore.backfill_floor.write() = backfill;
                let lwm = self.mvstore.sample_gc_lwm();
                // Reclaim retired root-page bindings no transaction can still see (end <= lwm).
                self.mvstore.gc_rootpage_entries(lwm);
                self.state = CheckpointState::GcTableRows { next_index: 0, lwm };
                Ok(TransitionResult::Continue)
            }

            CheckpointState::GcTableRows { .. } => {
                if let Some(io) = self.gc_checkpointed_table_versions() {
                    return Ok(TransitionResult::Io(io));
                }
                let CheckpointState::GcTableRows { lwm, .. } = self.state else {
                    unreachable!("state is GcTableRows here");
                };
                self.state = CheckpointState::GcIndexRows { next_index: 0, lwm };
                Ok(TransitionResult::Continue)
            }

            CheckpointState::GcIndexRows { .. } => {
                if let Some(io) = self.gc_checkpointed_index_versions() {
                    return Ok(TransitionResult::Io(io));
                }
                // With the passive checkpoint off, commits record no dirty keys, and the
                // full-scan request is never cleared, so every checkpoint reads every key.
                self.state = if self.mvstore.uses_passive_checkpoint() {
                    CheckpointState::PruneDirtyKeys
                } else {
                    CheckpointState::Finalize
                };
                Ok(TransitionResult::Continue)
            }

            CheckpointState::PruneDirtyKeys => {
                if let Some(io) = self.prune_dirty_keys() {
                    return Ok(TransitionResult::Io(io));
                }
                if let Some(generation) = self.full_scan_generation {
                    self.mvstore
                        .clear_checkpoint_full_scan(generation, self.snapshot_ts);
                }
                self.state = CheckpointState::Finalize;
                Ok(TransitionResult::Continue)
            }

            CheckpointState::Finalize => {
                if self.lock_states.blocking_checkpoint_lock_held {
                    // Truncate: under the blocking lock, drop last SkipMap copies and empty slots.
                    // That lock waits out open MVCC txs, so no old reader can see a later rewrite.
                    self.mvstore
                        .drop_unused_row_versions_unlink_empty_at(WalPos::STAGED);
                } else {
                    // Passive: drop superseded history and empty slots. Rule 3 also
                    // drops last currents when idle (`lwm == MAX`); with open
                    // snapshots those stay in the SkipMap. Use the pager reader
                    // mark so we don't GC versions a brand-new reader still needs
                    // before its MVCC tx is registered.
                    self.mvstore
                        .drop_unused_row_versions_unlink_empty_at(self.gc_floor_reader_mark());
                }
                // Locks stay held until `step()` runs `on_checkpoint_end`, then
                // `release_checkpoint_locks_if_needed`.
                self.finalize(&())?;
                Ok(TransitionResult::Done(
                    self.checkpoint_result.take().ok_or_else(|| {
                        LimboError::InternalError("checkpoint_result not set".to_string())
                    })?,
                ))
            }
        }
    }
}

/// Tells whether a row is in the B-tree of the database file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowLocation {
    InBtree,
    NotInBtree,
}

/// Returns the versions of one row that a checkpoint has to write to the database file, and
/// whether the row is in the database file before this checkpoint writes anything.
///
/// `versions` is the row's version chain from oldest to newest. `durable_txid_max_old` is the
/// highest commit timestamp an earlier checkpoint already wrote, and `snapshot_ts` is the highest
/// commit timestamp this checkpoint writes. `committed_ts` gives the commit timestamp of a begin
/// or end marker, or `None` if its transaction has not committed.
fn checkpointable_versions(
    versions: &[RowVersion],
    table_id: MVTableId,
    durable_txid_max_old: Option<NonZeroU64>,
    snapshot_ts: u64,
    committed_ts: impl Fn(Option<TxTimestampOrID>) -> Option<u64>,
) -> Result<(smallvec::SmallVec<[RowVersion; 1]>, RowLocation)> {
    let mut versions_to_checkpoint: smallvec::SmallVec<[_; 1]> =
        smallvec::SmallVec::with_capacity(1);
    let mut row_location = RowLocation::NotInBtree;
    // Iterate versions from oldest-to-newest to determine if the row exists in the database file and whether the newest version should be checkpointed.
    for version in versions.iter() {
        // A row is in the database file if:
        // There is a version whose begin timestamp is <= than the last checkpoint timestamp, AND
        // There is NO version whose END timestamp is <= than the last checkpoint timestamp.
        // Resolve in-flight TxID begin/end markers to the owning tx's true state
        // (concurrent collection may not have rewritten the chain to a Timestamp yet).
        // Only a Committed tx contributes a timestamp; others resolve to None.
        let begin_ts = committed_ts(version.begin());
        let mut end_ts = committed_ts(version.end());
        // Insert not visible at our snapshot (committed during the collection
        // phase): defer to the next pass and don't let it affect DB-file existence now.
        if begin_ts.is_some_and(|b| b > snapshot_ts) {
            continue;
        }
        // Tombstone committed after our snapshot: clamp to "live" (end=None) so the
        // row is checkpointed as PRESENT, not stranded; a later pass (delete <=
        // snapshot) checkpoints the deletion. Fixes the future-tombstone orphan bug.
        let future_committed_tombstone = end_ts.is_some_and(|e| e > snapshot_ts);
        if future_committed_tombstone {
            end_ts = None;
        }
        if begin_ts.is_none() && end_ts.is_none() {
            // Rolled-back garbage and active TxID-only placeholders are not part of
            // the durable row history, so they must not influence DB-file existence.
            continue;
        }
        // Rows marked btree_resident existed in the DB file before MVCC tracked them.
        // This also applies to synthetic tombstones that use begin=None.
        if version.btree_resident {
            row_location = RowLocation::InBtree;
        }
        // A row exists in the DB file if it was checkpointed in a previous checkpoint.
        // For btree_resident rows we seed row_location above, regardless of begin encoding.
        // These timestamp-derived transitions must run after the btree_resident seed so a
        // checkpointed tombstone can clear DB-file existence on a retry checkpoint.
        if durable_txid_max_old
            .is_some_and(|txid_max_old| begin_ts.is_some_and(|b| b <= u64::from(txid_max_old)))
        {
            row_location = RowLocation::InBtree;
        }
        if durable_txid_max_old
            .is_some_and(|txid_max_old| end_ts.is_some_and(|e| e <= u64::from(txid_max_old)))
        {
            row_location = RowLocation::NotInBtree;
        }
        // Should checkpoint the newest version if:
        // - It is not a delete and it hasn't been checkpointed yet OR (begin_ts > max_old)
        // We need the `durable_txid_max_old.is_none()` check because before
        // the first checkpoint there is no persisted MVCC watermark.
        let is_uncheckpointed_insert = end_ts.is_none()
            && durable_txid_max_old
                .is_none_or(|txid_max_old| begin_ts.is_some_and(|b| b > u64::from(txid_max_old)));
        // - It is a delete, AND some version of the row exists in the database file.
        let is_delete_and_exists_in_db_file =
            end_ts.is_some() && row_location == RowLocation::InBtree;
        // - It is a delete of an uncheckpointed sqlite_schema row for a
        //   table or index. The schema row itself is not in the DB file, but
        //   checkpoint still needs it so it can remember that the table or
        //   index was destroyed and skip that object's data/index rows.
        //   Views and triggers have rootpage=0, so their uncheckpointed
        //   deletes can be ignored here: there is no B-tree to destroy, and
        //   deleting a missing sqlite_schema row would be wrong.
        let is_schema_delete = table_id == SQLITE_SCHEMA_MVCC_TABLE_ID
            && row_location == RowLocation::NotInBtree
            && sqlite_schema_btree_identity(table_id, version)?.is_some()
            && durable_txid_max_old
                .is_none_or(|txid_max_old| end_ts.is_some_and(|e| e > u64::from(txid_max_old)));
        let should_checkpoint =
            is_uncheckpointed_insert || is_delete_and_exists_in_db_file || is_schema_delete;
        if should_checkpoint {
            // Future tombstone: push a clamped clone so the B-tree write sees a live insert.
            let checkpoint_version = if future_committed_tombstone {
                let mut v = version.clone();
                v.set_end(None);
                v
            } else {
                let mut version = version.clone();
                // Normalize the clone's end to the resolved end_ts so downstream
                // is_delete is consistent (in-flight/aborted end -> live insert).
                version.set_end(end_ts.map(TxTimestampOrID::Timestamp));
                version
            };
            if table_id != SQLITE_SCHEMA_MVCC_TABLE_ID {
                if versions_to_checkpoint.is_empty() {
                    versions_to_checkpoint.push(checkpoint_version)
                } else {
                    versions_to_checkpoint[0] = checkpoint_version
                }
                continue;
            }

            if let Some(previous_version) = versions_to_checkpoint.last() {
                let should_drop_previous = previous_version.end().is_some()
                    && !is_schema_metadata_only_rewrite(previous_version, Some(version))?;
                if should_drop_previous {
                    versions_to_checkpoint.pop();
                }
            }

            versions_to_checkpoint.push(checkpoint_version);
        }
    }

    // A version that begins after `durable_txid_max_old` also ends after it, so it does not
    // change `row_location`. Thus, after the walk, the value tells whether the row is in
    // the database file as of the previous checkpoint.
    Ok((versions_to_checkpoint, row_location))
}

struct CollectEntry<'a, 'g, K, V, C, A: SkiplistAllocator> {
    entry: Option<RefEntry<'a, K, V, C, A>>,
    guard: &'g epoch::Guard,
}

impl<'a, 'g, K, V, C, A: SkiplistAllocator> CollectEntry<'a, 'g, K, V, C, A> {
    fn new(entry: RefEntry<'a, K, V, C, A>, guard: &'g epoch::Guard) -> Self {
        Self {
            entry: Some(entry),
            guard,
        }
    }

    fn key(&self) -> &'a K {
        self.entry.as_ref().expect("collect entry still held").key()
    }

    fn value(&self) -> &'a V {
        self.entry
            .as_ref()
            .expect("collect entry still held")
            .value()
    }
}

impl<K, V, C, A: SkiplistAllocator> Drop for CollectEntry<'_, '_, K, V, C, A> {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            entry.release(self.guard);
        }
    }
}

impl<'a, 'g, K, V, C: Comparator<K>, A: SkiplistAllocator> CollectEntry<'a, 'g, K, V, C, A> {
    fn next(&self) -> Option<Self> {
        self.entry
            .as_ref()
            .expect("collect entry still held")
            .next(self.guard)
            .map(|entry| Self::new(entry, self.guard))
    }
}

type IndexKeyCursor<'a, 'g, A> = LockstepCursor<'a, 'g, Arc<SortableIndexKey>, RowVersions<A>, A>;

/// A cursor at the start of the keys of the index `index_id`, with the
/// entry of the index in the index map, which the cursor walks. None if the
/// index map has no entry for `index_id`.
fn new_index_key_cursor<'a, 'g, Clock: LogicalClock, A: ConcurrentAllocator>(
    mvstore: &'a MvStore<Clock, A>,
    index_id: MVTableId,
    guard: &'g epoch::Guard,
) -> Option<(MVTableId, IndexRowsEntry<'a, A>, IndexKeyCursor<'a, 'g, A>)> {
    let index = mvstore.index_rows.get(&index_id)?;
    let keys = LockstepCursor::new(index.value(), guard);
    Some((index_id, index, keys))
}

struct LockstepCursor<'a, 'g, K, V, A: SkiplistAllocator> {
    map: &'a SkipMap<K, V, BasicComparator, A>,
    current: Option<CollectEntry<'a, 'g, K, V, BasicComparator, A>>,
    guard: &'g epoch::Guard,
}

impl<'a, 'g, K: Ord + Clone, V, A: SkiplistAllocator> LockstepCursor<'a, 'g, K, V, A> {
    const NEAR_STEPS: usize = 8;

    fn new(map: &'a SkipMap<K, V, BasicComparator, A>, guard: &'g epoch::Guard) -> Self {
        Self {
            map,
            current: None,
            guard,
        }
    }

    /// The value of `key`, as `SkipMap::get` gives it. `advance_to` only
    /// walks forward, so it gives None for a key that the cursor has passed.
    /// Thus after a None from `advance_to`, this function searches again from
    /// the head of the map.
    fn seek(&mut self, key: &K) -> Option<&'a V> {
        if let Some(value) = self.advance_to(key) {
            return Some(value);
        }
        // Without a current entry, `advance_to` searches the map.
        self.current = None;
        self.advance_to(key)
    }

    fn advance_to(&mut self, key: &K) -> Option<&'a V> {
        let mut steps = 0;
        loop {
            let Some(current) = self.current.as_ref() else {
                break;
            };
            match current.key().cmp(key) {
                std::cmp::Ordering::Equal => return Some(current.value()),
                std::cmp::Ordering::Greater => return None,
                std::cmp::Ordering::Less if steps < Self::NEAR_STEPS => {
                    let next = current.next();
                    self.current = next;
                    steps += 1;
                }
                std::cmp::Ordering::Less => break,
            }
        }
        self.current = self
            .map
            .range((Bound::Included(key.clone()), Bound::Unbounded))
            .inner
            .next(self.guard)
            .map(|entry| CollectEntry::new(entry, self.guard));
        self.current
            .as_ref()
            .filter(|current| current.key() == key)
            .map(|current| current.value())
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> StateTransition
    for CheckpointStateMachine<Clock, A>
{
    type Context = ();
    type SMResult = CheckpointResult;

    fn step(&mut self, _context: &Self::Context) -> Result<TransitionResult<Self::SMResult>> {
        let res = self.step_inner(&());
        match res {
            Err(ref err) => {
                tracing::debug!("Error in checkpoint state machine: {err}");
                // cleanup already calls on_checkpoint_end + unlock
                self.cleanup_after_external_io_error(err.clone())?;
                res
            }
            Ok(TransitionResult::Done(ref result)) => {
                // End hook before unlock so storage cannot race the next writer/checkpoint.
                let end = self.mvstore.storage.on_checkpoint_end(Ok(result));
                self.release_checkpoint_locks_if_needed();
                end?;
                res
            }
            Ok(result) => Ok(result),
        }
    }

    fn finalize(&mut self, _context: &Self::Context) -> Result<()> {
        Ok(())
    }

    fn is_finalized(&self) -> bool {
        matches!(self.state, CheckpointState::Finalize)
    }
}

/// Re-entrant state machine that builds a snapshot-consistent `Schema` for the
/// checkpoint: scans the on-disk `sqlite_schema` B-tree (root page 1) and overlays the
/// MVCC delta visible at `snapshot_ts`, matching exactly the rows the checkpoint
/// collects. The live schema would include post-snapshot objects and mis-map index ids.
/// It then reads the dialect's state tables ([crate::dialect::SchemaFacts::state_tables])
/// the same way, because indexes take their columns' types, such as a domain or an enum,
/// from the dialect state. The connection that runs the checkpoint can have older types.
enum BuildLocalSchemaViewState {
    Rewind,
    ReadRowid,
    ReadRecord { rowid: i64 },
    Advance,
    MergeMvccDelta,
    StartNextScan,
    Done,
}

/// A state table that the checkpoint reads after `sqlite_schema`.
struct StateTableScan {
    table: &'static str,
    table_id: MVTableId,
    /// The root page of its B-tree. None when no checkpoint has written the table yet.
    btree_root_page: Option<i64>,
}

struct BuildLocalSchemaViewStateMachine<
    Clock: LogicalClock,
    A: ConcurrentAllocator = TursoAllocator,
> {
    pager: Arc<Pager>,
    /// Cursor over the B-tree of the table being scanned.
    cursor: BTreeCursor,
    /// The table being scanned: sqlite_schema, then each state table.
    table_id: MVTableId,
    mvstore: Arc<MvStore<Clock, A>>,
    connection: Arc<Connection>,
    snapshot_ts: u64,
    state: BuildLocalSchemaViewState,
    /// Rows of the table being scanned, by rowid.
    rows: HashMap<i64, ImmutableRecordRef<'static>>,
    /// The sqlite_schema rows, once that scan is done.
    schema_rows: Option<HashMap<i64, ImmutableRecordRef<'static>>>,
    /// The state tables still to scan, the next one last.
    state_scans: std::vec::Vec<StateTableScan>,
    /// The state table being scanned.
    state_table: Option<&'static str>,
    /// All rows of the state tables at `snapshot_ts`.
    state_rows: std::vec::Vec<crate::dialect::SchemaStateRow>,
    finalized: bool,
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> BuildLocalSchemaViewStateMachine<Clock, A> {
    fn new(
        pager: Arc<Pager>,
        mvstore: Arc<MvStore<Clock, A>>,
        connection: Arc<Connection>,
        snapshot_ts: u64,
    ) -> Self {
        let cursor = BTreeCursor::new_table(
            pager.clone(),
            SQLITE_SCHEMA_ROOT_PAGE,
            SQLITE_SCHEMA_COLUMN_COUNT,
        );
        Self {
            pager,
            cursor,
            table_id: SQLITE_SCHEMA_MVCC_TABLE_ID,
            mvstore,
            connection,
            snapshot_ts,
            state: BuildLocalSchemaViewState::Rewind,
            rows: HashMap::default(),
            schema_rows: None,
            state_scans: std::vec::Vec::new(),
            state_table: None,
            state_rows: std::vec::Vec::new(),
            finalized: false,
        }
    }

    /// The state tables in the snapshot's `sqlite_schema` rows, in the order of
    /// [crate::dialect::SchemaFacts::state_tables], the first one last.
    fn state_table_scans(
        &self,
        schema_rows: &HashMap<i64, ImmutableRecordRef<'static>>,
    ) -> Result<std::vec::Vec<StateTableScan>> {
        let state_tables = self.connection.dialect().facts().schema.state_tables;
        let mut scans = std::vec::Vec::new();
        let records = schema_rows.values().map(|record| record.get_payload());
        for (table, root_page) in state_table_root_pages(state_tables, records)? {
            let table_id = self
                .mvstore
                .try_get_table_id_from_root_page_at(root_page, self.snapshot_ts)
                .expect("a state table in the snapshot's sqlite_schema must have a table id");
            let btree_root_page = self.mvstore.resolve_root_page(root_page);
            scans.push(StateTableScan {
                table,
                table_id,
                btree_root_page: (btree_root_page > 0).then_some(btree_root_page),
            });
        }
        scans.sort_by_key(|scan| {
            std::cmp::Reverse(
                state_tables
                    .iter()
                    .position(|table| *table == scan.table)
                    .expect("the scan is of a state table"),
            )
        });
        Ok(scans)
    }

    /// Overlay the in-memory MVCC versions of the scanned table onto the rows read
    /// from the B-tree, keeping only the version live at `snapshot_ts` and removing
    /// rows whose live-at-snapshot state is a delete.
    fn merge_mvcc_delta(&mut self) {
        let snapshot_ts = self.snapshot_ts;
        let start = Bound::Included(RowID::new(self.table_id, RowKey::Int(i64::MIN)));
        let end = next_table_start(self.table_id).map_or(Bound::Unbounded, Bound::Excluded);
        for entry in self.mvstore.rows.range((start, end)) {
            let key = entry.key();
            let rowid = key.row_id.to_int_or_panic();
            let versions = entry.value().read();
            let present = versions.iter().find(|version| {
                let begin_committed = matches!(
                    version.begin(),
                    Some(TxTimestampOrID::Timestamp(b)) if b <= snapshot_ts
                );
                if !begin_committed {
                    return false;
                }
                match version.end() {
                    None => true,
                    Some(TxTimestampOrID::Timestamp(e)) => e > snapshot_ts,
                    Some(TxTimestampOrID::TxID(_)) => true,
                }
            });
            match present {
                Some(version) => {
                    let data = version
                        .data
                        .as_ref()
                        .expect("present row version must carry row data at snapshot_ts");
                    self.rows
                        .insert(rowid, ImmutableRecordRef::from_shared_record(data.clone()));
                }
                None => {
                    let existed_and_gone = versions.iter().any(|version| {
                        matches!(
                            version.begin(),
                            Some(TxTimestampOrID::Timestamp(b)) if b <= snapshot_ts
                        ) || matches!(
                            version.end(),
                            Some(TxTimestampOrID::Timestamp(e)) if e <= snapshot_ts
                        )
                    });
                    if existed_and_gone {
                        self.rows.remove(&rowid);
                    }
                }
            }
        }
    }
}

impl<Clock: LogicalClock, A: ConcurrentAllocator> StateTransition
    for BuildLocalSchemaViewStateMachine<Clock, A>
{
    type Context = ();
    type SMResult = Arc<Schema>;

    fn step(&mut self, _context: &()) -> Result<TransitionResult<Self::SMResult>> {
        match self.state {
            BuildLocalSchemaViewState::Rewind => match self.cursor.rewind()? {
                IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                IOResult::Done(()) => {
                    self.state = BuildLocalSchemaViewState::ReadRowid;
                    Ok(TransitionResult::Continue)
                }
            },
            BuildLocalSchemaViewState::ReadRowid => {
                if !self.cursor.has_record() {
                    self.state = BuildLocalSchemaViewState::MergeMvccDelta;
                    return Ok(TransitionResult::Continue);
                }
                match self.cursor.rowid()? {
                    IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                    IOResult::Done(Some(rowid)) => {
                        self.state = BuildLocalSchemaViewState::ReadRecord { rowid };
                        Ok(TransitionResult::Continue)
                    }
                    IOResult::Done(None) => {
                        self.state = BuildLocalSchemaViewState::Advance;
                        Ok(TransitionResult::Continue)
                    }
                }
            }
            BuildLocalSchemaViewState::ReadRecord { rowid } => {
                let record = match self.cursor.record()? {
                    IOResult::IO(io) => return Ok(TransitionResult::Io(io)),
                    IOResult::Done(Some(record)) => Some(record.clone()),
                    IOResult::Done(None) => None,
                };
                if let Some(record) = record {
                    self.rows
                        .insert(rowid, ImmutableRecordRef::from_owned_record(record));
                }
                self.state = BuildLocalSchemaViewState::Advance;
                Ok(TransitionResult::Continue)
            }
            BuildLocalSchemaViewState::Advance => match self.cursor.next()? {
                IOResult::IO(io) => Ok(TransitionResult::Io(io)),
                IOResult::Done(()) => {
                    self.state = BuildLocalSchemaViewState::ReadRowid;
                    Ok(TransitionResult::Continue)
                }
            },
            BuildLocalSchemaViewState::MergeMvccDelta => {
                self.merge_mvcc_delta();
                let rows = std::mem::take(&mut self.rows);
                match self.state_table {
                    None => {
                        self.state_scans = self.state_table_scans(&rows)?;
                        self.schema_rows = Some(rows);
                    }
                    Some(table) => {
                        let mut rows: std::vec::Vec<_> = rows.into_iter().collect();
                        rows.sort_unstable_by_key(|(rowid, _)| *rowid);
                        for (rowid, record) in rows {
                            self.state_rows.push(crate::dialect::SchemaStateRow {
                                table,
                                rowid,
                                // The dialect API takes a std Vec and the record gives a Vec
                                // of core's allocator. On stable they are the same type.
                                values: Some(record.get_values_owned()?.into_iter().collect()),
                            });
                        }
                    }
                }
                self.state = BuildLocalSchemaViewState::StartNextScan;
                Ok(TransitionResult::Continue)
            }
            BuildLocalSchemaViewState::StartNextScan => {
                let Some(scan) = self.state_scans.pop() else {
                    self.state = BuildLocalSchemaViewState::Done;
                    return Ok(TransitionResult::Continue);
                };
                self.state_table = Some(scan.table);
                self.table_id = scan.table_id;
                // A state table that no checkpoint has written yet has no B-tree.
                self.state = match scan.btree_root_page {
                    Some(root_page) => {
                        // BTreeCursor does not use the column count.
                        self.cursor = BTreeCursor::new_table(self.pager.clone(), root_page, 0);
                        BuildLocalSchemaViewState::Rewind
                    }
                    None => BuildLocalSchemaViewState::MergeMvccDelta,
                };
                Ok(TransitionResult::Continue)
            }
            BuildLocalSchemaViewState::Done => {
                self.finalized = true;
                let schema_rows = self
                    .schema_rows
                    .as_ref()
                    .expect("sqlite_schema is scanned before the state tables");
                let tvfs = MvStore::<Clock, A>::capture_table_valued_functions(
                    &self.connection.schema.read(),
                );
                let schema_cookie = match self.mvstore.global_schema_cookie() {
                    Some(schema_cookie) => schema_cookie,
                    None => {
                        let pager = self.connection.pager.load().clone();
                        pager
                            .io
                            .block(|| pager.with_header(|header| header.schema_cookie))?
                            .get()
                    }
                };
                let schema = self.mvstore.build_schema_from_rows(
                    &self.connection,
                    schema_rows
                        .iter()
                        .map(|(rowid, record)| (*rowid, record.get_payload())),
                    DialectStateRows::All(&self.state_rows),
                    schema_cookie,
                    &tvfs,
                )?;
                Ok(TransitionResult::Done(schema))
            }
        }
    }

    fn finalize(&mut self, _context: &()) -> Result<()> {
        self.finalized = true;
        Ok(())
    }

    fn is_finalized(&self) -> bool {
        self.finalized
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alloc::vec;
    use crate::ast::SortOrder;
    use crate::mvcc::database::tests::MvccTestDbNoConn;
    use crate::mvcc::database::{Row, SortableIndexKey};
    use crate::translate::collate::CollationSeq;
    use crate::types::{IndexInfo, KeyInfo};

    fn sqlite_schema_row_version(
        rowid: i64,
        entry_type: &'static str,
        name: &'static str,
        table_name: &'static str,
        root_page: i64,
        begin: Option<u64>,
        end: Option<u64>,
    ) -> RowVersion {
        let record = ImmutableRecord::from_values(
            &[
                Value::build_text(entry_type),
                Value::build_text(name),
                Value::build_text(table_name),
                Value::from_i64(root_page),
                Value::build_text(format!("sql:{entry_type}:{name}:{root_page}")),
            ],
            5,
        )
        .unwrap();
        RowVersion {
            id: 1,
            begin: crate::mvcc::database::PackedTs::pack(begin.map(TxTimestampOrID::Timestamp)),
            end: crate::mvcc::database::PackedTs::pack(end.map(TxTimestampOrID::Timestamp)),
            data: Row::new_table_row(
                RowID::new(SQLITE_SCHEMA_MVCC_TABLE_ID, RowKey::Int(rowid)),
                record.as_blob(),
            )
            .unwrap()
            .data,
            btree_resident: false,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        }
    }

    /// The write set gets the order of a stable sort, also for the versions of one row.
    #[test]
    fn sort_write_set_gives_the_order_of_a_stable_sort() {
        // Rows of the schema table (-1) and of two other tables. Some rows have several
        // versions, which must keep their order.
        let keys = [
            (-3, 7),
            (-1, 2),
            (-3, 1),
            (-2, 5),
            (-1, 2),
            (-3, 7),
            (-2, 5),
            (-1, 1),
            (-3, 7),
            (-2, 4),
            (-1, 2),
            (-3, 1),
        ];
        let mut write_set: std::vec::Vec<(RowID, RowVersion, Option<Box<SpecialWrite>>)> = keys
            .iter()
            .enumerate()
            .map(|(id, &(table_id, row_id))| {
                let version = RowVersion {
                    id: id as u64,
                    begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(
                        1,
                    ))),
                    end: crate::mvcc::database::PackedTs::pack(None),
                    data: None,
                    btree_resident: false,
                    materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                };
                (
                    RowID::new(MVTableId(table_id), RowKey::Int(row_id)),
                    version,
                    None,
                )
            })
            .collect();
        let mut expected = write_set.clone();
        expected.sort_by_key(|(row_id, _, _)| {
            (std::cmp::Reverse(row_id.table_id), row_id.row_id.clone())
        });

        CheckpointStateMachine::<crate::mvcc::clock::MvccClock>::sort_write_set(&mut write_set)
            .unwrap();

        let version_ids = |set: &[(RowID, RowVersion, Option<Box<SpecialWrite>>)]| {
            set.iter()
                .map(|(_, version, _)| version.id)
                .collect::<std::vec::Vec<_>>()
        };
        assert_eq!(version_ids(&write_set), version_ids(&expected));
        assert_eq!(
            version_ids(&write_set),
            [7, 1, 4, 10, 9, 3, 6, 2, 11, 0, 5, 8]
        );
    }

    #[test]
    fn local_schema_record_shares_mvcc_payload() {
        let version = sqlite_schema_row_version(2, "table", "t", "t", -2, Some(1), None);
        let payload = version.data.as_ref().unwrap();
        let payload_ptr = payload.as_ptr();

        let record = ImmutableRecordRef::from_shared_record(payload.clone());

        assert_eq!(record.get_payload().as_ptr(), payload_ptr);
        assert_eq!(record.column_count(), SQLITE_SCHEMA_COLUMN_COUNT);
    }

    #[test]
    fn sqlite_schema_identity_treats_index_sql_rewrite_as_same_object() {
        let old = sqlite_schema_row_version(3, "index", "idx_t_a", "t", 7, Some(1), Some(2));
        let new = sqlite_schema_row_version(3, "index", "idx_t_a", "t", 7, Some(2), None);

        assert_eq!(
            sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, &old).unwrap(),
            Some(SqliteSchemaBtreeIdentity {
                kind: SqliteSchemaBtreeKind::Index,
                root_page: 7,
            })
        );
        assert!(sqlite_schema_versions_refer_to_btree(&old, &new).unwrap());
        assert!(!is_schema_metadata_only_rewrite(&old, Some(&new)).unwrap());
    }

    #[test]
    fn sqlite_schema_identity_treats_table_sql_rewrite_as_same_object() {
        let old = sqlite_schema_row_version(2, "table", "t", "t", 5, Some(1), Some(2));
        let new = sqlite_schema_row_version(2, "table", "t", "t", 5, Some(2), None);

        assert!(sqlite_schema_versions_refer_to_btree(&old, &new).unwrap());
        assert!(!is_schema_metadata_only_rewrite(&old, Some(&new)).unwrap());
    }

    #[test]
    fn sqlite_schema_identity_detects_drop_recreate_as_different_objects() {
        let dropped = sqlite_schema_row_version(3, "index", "idx_t_v", "t", -4, Some(1), Some(2));
        let recreated = sqlite_schema_row_version(3, "index", "idx_t_v", "t", -5, Some(2), None);

        assert!(!sqlite_schema_versions_refer_to_btree(&dropped, &recreated).unwrap());
        assert!(is_schema_metadata_only_rewrite(&dropped, Some(&recreated)).unwrap());
    }

    #[test]
    fn sqlite_schema_identity_detects_drop_without_successor() {
        let dropped = sqlite_schema_row_version(3, "index", "idx_t_v", "t", 11, Some(1), Some(2));

        assert!(is_schema_metadata_only_rewrite(&dropped, None).unwrap());
    }

    #[test]
    fn sqlite_schema_identity_ignores_non_btree_schema_entries() {
        let trigger = sqlite_schema_row_version(9, "trigger", "trg_t", "t", 0, Some(1), Some(2));
        let rewritten_trigger =
            sqlite_schema_row_version(9, "trigger", "trg_t", "t", 0, Some(2), None);

        assert_eq!(
            sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, &trigger).unwrap(),
            None
        );
        assert!(!sqlite_schema_versions_refer_to_btree(&trigger, &rewritten_trigger).unwrap());
        assert!(!is_schema_metadata_only_rewrite(&trigger, Some(&rewritten_trigger)).unwrap());
    }

    #[test]
    fn sqlite_schema_identity_ignores_payloadless_tombstones() {
        let tombstone = RowVersion {
            id: 1,
            begin: crate::mvcc::database::PackedTs::pack(None),
            end: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(2))),
            data: Row::new_table_row(RowID::new(SQLITE_SCHEMA_MVCC_TABLE_ID, RowKey::Int(9)), &[])
                .unwrap()
                .data,
            btree_resident: false,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };

        assert_eq!(
            sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, &tombstone).unwrap(),
            None
        );
        assert!(!is_schema_metadata_only_rewrite(&tombstone, None).unwrap());
    }

    #[test]
    fn sqlite_schema_identity_reports_a_malformed_row_as_corrupt() {
        let record =
            ImmutableRecord::from_values(&[Value::build_text("table"), Value::build_text("t")], 2)
                .unwrap();
        let malformed = RowVersion {
            id: 1,
            begin: crate::mvcc::database::PackedTs::pack(Some(TxTimestampOrID::Timestamp(1))),
            end: crate::mvcc::database::PackedTs::pack(None),
            data: Row::new_table_row(
                RowID::new(SQLITE_SCHEMA_MVCC_TABLE_ID, RowKey::Int(2)),
                record.as_blob(),
            )
            .unwrap()
            .data,
            btree_resident: false,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };

        let err =
            sqlite_schema_btree_identity(SQLITE_SCHEMA_MVCC_TABLE_ID, &malformed).unwrap_err();
        assert!(matches!(err, LimboError::Corrupt(_)), "{err:?}");
    }

    fn index_row_version(
        key_text: &str,
        rowid: i64,
        version_id: u64,
        begin: Option<u64>,
        end: Option<u64>,
        btree_resident: bool,
    ) -> (Arc<SortableIndexKey>, RowVersion) {
        let index_info = Arc::new(
            IndexInfo::new(
                vec![
                    KeyInfo {
                        sort_order: SortOrder::Asc,
                        collation: CollationSeq::BINARY,
                        nulls_order: None,
                    },
                    KeyInfo {
                        sort_order: SortOrder::Asc,
                        collation: CollationSeq::BINARY,
                        nulls_order: None,
                    },
                ],
                true,
                2,
                true,
            )
            .unwrap(),
        );
        let key_record = ImmutableRecord::from_values(
            &[
                Value::Text(crate::types::Text::new(key_text.to_string())),
                Value::from_i64(rowid),
            ],
            2,
        )
        .unwrap();
        let sortable_key =
            SortableIndexKey::new_from_payload_in(&key_record, index_info, TursoAllocator).unwrap();
        let key_arc = Arc::new(sortable_key);
        let row_version = RowVersion {
            id: version_id,
            begin: crate::mvcc::database::PackedTs::pack(begin.map(TxTimestampOrID::Timestamp)),
            end: crate::mvcc::database::PackedTs::pack(end.map(TxTimestampOrID::Timestamp)),
            data: None,
            btree_resident,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        (key_arc, row_version)
    }

    fn committed_table_row_version(table_id: MVTableId, rowid: i64) -> (RowID, RowVersion) {
        table_row_version(table_id, rowid, 1, Some(5), None, false)
    }

    fn table_row_version(
        table_id: MVTableId,
        rowid: i64,
        version_id: u64,
        begin: Option<u64>,
        end: Option<u64>,
        btree_resident: bool,
    ) -> (RowID, RowVersion) {
        let record = ImmutableRecord::from_values(&[Value::from_i64(rowid)], 1).unwrap();
        let row =
            Row::new_table_row(RowID::new(table_id, RowKey::Int(rowid)), record.as_blob()).unwrap();
        let version = RowVersion {
            id: version_id,
            begin: crate::mvcc::database::PackedTs::pack(begin.map(TxTimestampOrID::Timestamp)),
            end: crate::mvcc::database::PackedTs::pack(end.map(TxTimestampOrID::Timestamp)),
            data: row.data,
            btree_resident,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        (row.id, version)
    }

    /// A checkpoint on a store with the passive checkpoint on, because only that store walks
    /// the dirty keys.
    fn checkpoint_for_collect_tests(
    ) -> CheckpointStateMachine<crate::mvcc::clock::MvccClock, crate::alloc::DynAllocator> {
        let db = MvccTestDbNoConn::new_passive();
        let conn = db.connect();
        let mvstore = db.get_mvcc_store();
        let pager = conn.pager.load().clone();
        let mut checkpoint = CheckpointStateMachine::new(
            pager,
            mvstore,
            conn.clone(),
            true,
            conn.get_sync_mode(),
            crate::MAIN_DB_ID,
            CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            },
        );
        checkpoint.durable_txid_max_old = NonZeroU64::new(2);
        checkpoint
    }

    #[test]
    fn checkpoint_collection_uses_btree_marker_for_existence_but_writes_surviving_replacement() {
        let table_id = MVTableId::from(-2);
        let (_, btree_tombstone) = table_row_version(table_id, 1, 1, None, Some(5), true);
        let (_, replacement) = table_row_version(table_id, 1, 2, Some(5), None, false);

        let checkpointable = versions_to_write(&[btree_tombstone, replacement], table_id, 2);

        assert_eq!(checkpointable.len(), 1);
        assert_eq!(checkpointable[0].id, 2);
        assert_eq!(checkpointable[0].end(), None);
    }

    #[test]
    fn checkpoint_collection_uses_btree_marker_for_later_delete_of_replacement() {
        let table_id = MVTableId::from(-2);
        let (_, btree_tombstone) = table_row_version(table_id, 1, 1, None, Some(5), true);
        let (_, deleted_replacement) = table_row_version(table_id, 1, 2, Some(5), Some(6), false);

        let checkpointable =
            versions_to_write(&[btree_tombstone, deleted_replacement], table_id, 2);

        assert_eq!(checkpointable.len(), 1);
        assert_eq!(checkpointable[0].id, 2);
        assert_eq!(checkpointable[0].end(), Some(TxTimestampOrID::Timestamp(6)));
    }

    #[test]
    fn checkpoint_collection_skips_delete_of_never_checkpointed_replacement_without_btree_marker() {
        let table_id = MVTableId::from(-2);
        let (_, deleted_replacement) = table_row_version(table_id, 1, 2, Some(5), Some(6), false);

        let checkpointable = versions_to_write(&[deleted_replacement], table_id, 2);

        assert!(checkpointable.is_empty());
    }

    #[test]
    fn retry_checkpoint_does_not_replay_checkpointed_btree_resident_delete() {
        let index_id = MVTableId::from(-42);
        let (_, garbage_version) = index_row_version("blue_river_906", 75, 1, None, None, true);
        let (_, tombstone_version) =
            index_row_version("blue_river_906", 75, 2, None, Some(10), true);

        let to_write = versions_to_write(&[garbage_version, tombstone_version], index_id, 10);

        assert!(
            to_write.is_empty(),
            "a retry checkpoint must not replay a delete whose btree_resident tombstone was already made durable"
        );
    }

    /// The versions a checkpoint writes when an earlier checkpoint wrote everything up to
    /// `last_checkpoint_ts`.
    fn versions_to_write(
        versions: &[RowVersion],
        table_id: MVTableId,
        last_checkpoint_ts: u64,
    ) -> smallvec::SmallVec<[RowVersion; 1]> {
        checkpointable_versions(
            versions,
            table_id,
            NonZeroU64::new(last_checkpoint_ts),
            u64::MAX,
            |marker| match marker {
                Some(TxTimestampOrID::Timestamp(ts)) => Some(ts),
                _ => None,
            },
        )
        .unwrap()
        .0
    }

    fn insert_row_version(
        mvstore: &crate::sync::Arc<
            MvStore<crate::mvcc::clock::MvccClock, crate::alloc::DynAllocator>,
        >,
        (key, version): (RowID, RowVersion),
    ) {
        let mut versions =
            <crate::mvcc::database::RowVersionChain<crate::alloc::DynAllocator> as crate::alloc::TursoVecInExt<
                RowVersion,
                crate::alloc::DynAllocator,
            >>::new_in(crate::alloc::DynAllocator::default());
        let stamp = version_stamp(&version);
        versions.push(version);
        mvstore
            .rows
            .insert(key.clone(), Arc::new(RwLock::new(versions)));
        mvstore.mark_checkpoint_dirty_key(&key, stamp).unwrap();
    }

    fn version_stamp(version: &RowVersion) -> u64 {
        [version.begin(), version.end()]
            .into_iter()
            .filter_map(|stamp| match stamp {
                Some(TxTimestampOrID::Timestamp(ts)) => Some(ts),
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }

    fn insert_clean_row_version(
        mvstore: &crate::sync::Arc<
            MvStore<crate::mvcc::clock::MvccClock, crate::alloc::DynAllocator>,
        >,
        (key, version): (RowID, RowVersion),
    ) {
        let mut versions =
            <crate::mvcc::database::RowVersionChain<crate::alloc::DynAllocator> as crate::alloc::TursoVecInExt<
                RowVersion,
                crate::alloc::DynAllocator,
            >>::new_in(crate::alloc::DynAllocator::default());
        versions.push(version);
        mvstore.rows.insert(key, Arc::new(RwLock::new(versions)));
    }

    fn dirty_table_key(
        mvstore: &crate::sync::Arc<
            MvStore<crate::mvcc::clock::MvccClock, crate::alloc::DynAllocator>,
        >,
        table_id: MVTableId,
        rowid: i64,
    ) -> bool {
        mvstore
            .checkpoint_dirty_table_keys
            .contains_key(&RowID::new(table_id, RowKey::Int(rowid)))
    }

    #[test]
    fn collect_table_rows_tolerates_dirty_key_without_chain() {
        let mut checkpoint = checkpoint_for_collect_tests();
        let mvstore = checkpoint.mvstore.clone();
        let table_id = MVTableId::from(-2);
        mvstore
            .mark_checkpoint_dirty_key(&RowID::new(table_id, RowKey::Int(7)), 5)
            .unwrap();
        checkpoint.snapshot_ts = 10;

        while checkpoint.collect_table_rows().unwrap().is_some() {}
        assert!(checkpoint.write_set.is_empty());

        assert!(checkpoint.prune_dirty_keys().is_none());
        assert!(!dirty_table_key(&mvstore, table_id, 7));
    }

    #[test]
    fn dirty_walk_finds_near_and_far_keys_and_skips_missing_chains() {
        let mut checkpoint = checkpoint_for_collect_tests();
        let mvstore = checkpoint.mvstore.clone();
        let table_id = MVTableId::from(-2);
        for rowid in 1..=200 {
            insert_clean_row_version(
                &mvstore,
                table_row_version(table_id, rowid, 1, Some(1), None, false),
            );
        }
        for rowid in [1, 2, 3, 150, 200] {
            insert_row_version(&mvstore, committed_table_row_version(table_id, rowid));
        }
        mvstore
            .mark_checkpoint_dirty_key(&RowID::new(table_id, RowKey::Int(60)), 5)
            .unwrap();
        mvstore.rows.remove(&RowID::new(table_id, RowKey::Int(60)));

        while checkpoint.collect_table_rows().unwrap().is_some() {}

        let collected: std::vec::Vec<i64> = checkpoint
            .write_set
            .iter()
            .map(|(row_id, _, _)| row_id.row_id.to_int_or_panic())
            .collect();
        assert_eq!(collected, vec![1, 2, 3, 150, 200]);
    }
}
