//! Local WAL subscriptions to the result of a prepared SELECT.
//!
//! The writer retains signed input rows until commit. The consumer runs the
//! DBSP program on a private in-memory connection. No callback, query, or
//! aggregate maintenance runs under the writer's lock for a live reader.
use crate::alloc::TursoIteratorExt;
use crate::ast::{Cmd, OneSelect, SelectTable, Stmt};
use crate::incremental::view::{CapturedDelta, ChangeEvent, TableChangeId, TransactionChanges};
use crate::namespace::NamespaceId;
use crate::statement::StatementOrigin;
use crate::sync::atomic::{AtomicBool, Ordering};
use crate::sync::{Arc, Mutex};
use crate::types::{ImmutableRecord, ValueBlob};
use crate::{
    ConnectOpts, Database, LimboError, MemoryIO, OpenOptions, QueryMode, Result, SessionRole,
    Statement, StepResult, TransactionState, Value,
};
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::time::{Duration, Instant};

const MAX_COMMITS: usize = 32;
const MAX_BATCHES: usize = 128;
// These are serialized input bytes. The limits on counts bound the number
// of allocations even when the rows are tiny.
const MAX_INPUT_BYTES: usize = 4 * 1024 * 1024;
const SEED_ROWS: usize = 1024;

type Batch = Arc<Vec<ChangeEvent>>;
type Changes = BTreeMap<ValueBlob, LiveRow>;

/// One change in the result multiset. A negative weight retracts copies.
#[derive(Debug, Clone, PartialEq)]
pub struct LiveRow {
    pub values: Vec<Value>,
    pub weight: i64,
}

/// A local, unordered result stream. Drop it to unsubscribe.
///
/// The caller owns the initial snapshot and applies each committed patch in
/// sequence. After an error, drop this handle and start a new watch.
pub struct LiveQuery {
    db: Arc<Database>,
    root: i64,
    inbox: Reader,
    wake: Receiver<()>,
    program: Statement,
    transaction: Option<Box<WorkerTransaction>>,
    initial: Option<Vec<LiveRow>>,
}

// The private database has a single owner and a fixed schema. Reuse its
// transaction programs instead of parsing two SQL strings for every patch.
struct WorkerTransaction {
    begin: Statement,
    commit: Statement,
}

impl Statement {
    /// Subscribe to a single-table SELECT with its current bindings.
    /// The connection must be idle and use single-process WAL.
    pub fn watch(mut self) -> Result<LiveQuery> {
        let source = self.get_connection().clone();
        if !self.program.readonly
            || self.get_query_mode() != QueryMode::Normal
            || !source.get_auto_commit()
            || source.get_tx_state() != TransactionState::None
            || source.has_active_root_statement()
            || !source.current_role_is_superuser()
            || source.mvcc_enabled()
            || source.db.opts.enable_multiprocess_wal
            || source.dialect().supports_namespaces()
        {
            return Err(unsupported(
                "requires an idle local SQLite WAL connection with full access",
            ));
        }
        let Some(Cmd::Stmt(Stmt::Select(select))) = source.parse_sql(self.get_sql())?.0 else {
            return Err(unsupported("expected a SELECT"));
        };
        let OneSelect::Select {
            from: Some(from), ..
        } = &select.body.select
        else {
            return Err(unsupported("missing FROM"));
        };
        let SelectTable::Table(name, _, _) = from.select.as_ref() else {
            return Err(unsupported("expected an ordinary table"));
        };
        if !from.joins.is_empty()
            || select.with.is_some()
            || !select.body.compounds.is_empty()
            || !select.order_by.is_empty()
            || select.limit.is_some()
            || name
                .namespace
                .as_ref()
                .is_some_and(|db| !db.as_str().eq_ignore_ascii_case("main"))
        {
            return Err(unsupported("expected an unordered single-table SELECT"));
        }

        let connect = || ConnectOpts::new(SessionRole::Superuser);
        let worker = Database::open(
            Arc::new(MemoryIO::new()),
            ":memory:",
            OpenOptions::new(source.dialect()),
        )?
        .connect(connect())?;
        // Plan and create private state before reserving the WAL writer.
        // Recheck the schema after pinning the snapshot in case DDL raced us.
        source.maybe_update_schema();
        let schema = source.current_schema();
        let generation = source.prepare_context_generation();
        let (table, code, stateful) =
            crate::incremental::vdbe_maintenance::compile_live(&source, &worker, &select)?;
        if !table.name.as_str().eq_ignore_ascii_case(name.name.as_str())
            || schema.is_materialized_view(NamespaceId::ROOT, table.name.as_str())
            || !schema
                .get_btree_table(NamespaceId::ROOT, table.name.as_str())
                .is_some_and(|t| Arc::ptr_eq(&t, &table))
            || table.get_column("_rowid_").is_some()
            || table.columns().iter().any(|c| c.hidden())
        {
            return Err(unsupported(
                "expected an ordinary main table with an accessible rowid",
            ));
        }
        let mut program = Statement::new_with_origin(
            code,
            worker.clone(),
            worker.get_pager(),
            QueryMode::Normal,
            0,
            StatementOrigin::Subprogram,
            false,
        )?;
        for i in 1..=self.parameters_count() {
            let index = NonZeroUsize::new(i).expect("parameter indices start at one");
            program.bind_at(index, self.parameter_value(index))?;
        }
        let transaction = if stateful {
            Some(Box::new(WorkerTransaction {
                begin: worker.prepare("BEGIN IMMEDIATE")?,
                commit: worker.prepare("COMMIT")?,
            }))
        } else {
            None
        };
        // Reserve the WAL writer while pinning the source snapshot and
        // registering. Release the reservation before scanning the table.
        let barrier = source.db.connect(connect())?;
        barrier.execute("BEGIN IMMEDIATE")?;
        source.execute("BEGIN")?;
        let result = (|| {
            source.execute("SELECT rootpage FROM main.sqlite_schema LIMIT 1")?;
            if source.get_tx_state() != TransactionState::Read {
                return Err(unsupported("could not pin source snapshot"));
            }
            if source.mvcc_enabled()
                || generation != source.prepare_context_generation()
                || !Arc::ptr_eq(&schema, &source.current_schema())
                || source.read_current_schema_cookie()? != schema.schema_version
            {
                return Err(LimboError::SchemaUpdated);
            }
            let (notify, wake) = sync_channel(1);
            let inbox = Arc::new(Mutex::new(Inbox {
                notify,
                transactions: VecDeque::new(),
                bytes: 0,
                invalid: None,
            }));
            let root = table.root_page;
            source.db.live.register(root, inbox.clone());
            let mut live = LiveQuery {
                db: source.db.clone(),
                root,
                inbox,
                wake,
                program,
                transaction,
                initial: None,
            };
            barrier.execute("COMMIT")?;
            live.initial = Some(if stateful {
                let seed = source.prepare(format!(
                    "SELECT _rowid_, * FROM main.{}",
                    crate::util::quote_identifier(table.name.as_str())
                ))?;
                live.seed_groups(seed)?
            } else {
                // Stateless plans can use the original SELECT's indexes at startup.
                self.reset()?;
                let mut snapshot = Vec::new();
                self.run_with_row_callback(|row| {
                    snapshot.push(LiveRow {
                        values: row.get_values().cloned().collect(),
                        weight: 1,
                    });
                    Ok(())
                })?;
                snapshot
            });
            source.execute("COMMIT")?;
            Ok(live)
        })();
        if result.is_err() {
            if !barrier.get_auto_commit() {
                barrier.execute("ROLLBACK")?;
            }
            if !source.get_auto_commit() {
                source.execute("ROLLBACK")?;
            }
        }
        result
    }
}

impl Drop for LiveQuery {
    fn drop(&mut self) {
        self.db.live.remove(self.root, &self.inbox);
    }
}

impl LiveQuery {
    /// Transfer the initial snapshot once, including an empty result.
    pub fn take_initial(&mut self) -> Option<Vec<LiveRow>> {
        self.initial.take()
    }

    /// Wait for a result change without polling SQL. This blocks the calling thread.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Vec<LiveRow>>> {
        let start = Instant::now();
        loop {
            if let Some(patch) = self.try_next()? {
                return Ok(Some(patch));
            }
            let Some(remaining) = timeout.checked_sub(start.elapsed()) else {
                return Ok(None);
            };
            if self.wake.recv_timeout(remaining).is_err() {
                return Ok(None);
            }
        }
    }

    /// Consume up to one inbox of commits, stopping at the first changed result.
    /// An update may retract an old tuple and insert a new one in the same patch.
    pub fn try_next(&mut self) -> Result<Option<Vec<LiveRow>>> {
        for _ in 0..MAX_COMMITS {
            let tx = {
                let mut q = self.inbox.lock();
                if let Some(reason) = q.invalid {
                    return Err(LimboError::LiveQueryInvalidated(reason));
                }
                let Some(tx) = q.transactions.pop_front() else {
                    return Ok(None);
                };
                q.bytes -= tx.bytes;
                tx
            };
            let input = if tx.batches.len() == 1 {
                tx.batches[0].rows.clone()
            } else {
                Arc::new(
                    tx.batches
                        .iter()
                        .flat_map(|b| b.rows.iter())
                        .filter(|event| event.table_id == TableChangeId::RootPage(self.root))
                        .cloned()
                        .collect(),
                )
            };
            let mut changes = Changes::new();
            if let Err(e) = self.evaluate(input, &mut changes) {
                self.db.live.remove(self.root, &self.inbox);
                self.inbox.lock().invalidate("evaluation failed");
                return Err(e);
            }
            if !changes.is_empty() {
                return Ok(Some(changes.into_values().collect()));
            }
        }
        Ok(None)
    }

    // A grouped result needs its accumulator state. Process the pinned
    // snapshot in chunks so the worker never holds a full source copy.
    fn seed_groups(&mut self, mut seed: Statement) -> Result<Vec<LiveRow>> {
        let mut changes = Changes::new();
        let mut rows = Vec::new();
        seed.run_with_row_callback(|row| {
            let mut values = row.get_values();
            let rowid = values
                .next()
                .and_then(Value::as_int)
                .ok_or_else(|| unsupported("expected rowid"))?;
            rows.push(ChangeEvent {
                table_id: TableChangeId::RootPage(self.root),
                rowid,
                values: values.cloned().try_collect()?,
                weight: 1,
            });
            if rows.len() == SEED_ROWS {
                self.evaluate(Arc::new(std::mem::take(&mut rows)), &mut changes)?;
            }
            Ok(())
        })?;
        if !rows.is_empty() {
            self.evaluate(Arc::new(rows), &mut changes)?;
        }
        Ok(changes.into_values().collect())
    }

    fn evaluate(&mut self, input: Batch, changes: &mut Changes) -> Result<()> {
        let worker = self.program.get_connection().clone();
        if let Some(tx) = &mut self.transaction {
            tx.begin.reset()?;
            tx.begin.run_ignore_rows()?;
        }
        *worker.live.input.lock() = Some(CapturedDelta {
            tail: input,
            table_id: Some(TableChangeId::RootPage(self.root)),
            ..CapturedDelta::empty()
        });
        let result = self.run_delta(changes);
        self.program.reset_for_subprogram_reuse();
        worker.live.input.lock().take();
        if let Some(tx) = &mut self.transaction {
            if result.is_ok() {
                tx.commit.reset()?;
                tx.commit.run_ignore_rows()?;
            } else {
                worker.execute("ROLLBACK")?;
            }
        }
        result
    }

    fn run_delta(&mut self, changes: &mut Changes) -> Result<()> {
        loop {
            match self.program.step_subprogram()? {
                StepResult::Done => return Ok(()),
                StepResult::Row => {
                    let mut values: Vec<_> = self
                        .program
                        .row()
                        .expect("ResultRow")
                        .get_values()
                        .cloned()
                        .collect();
                    let weight = values
                        .pop()
                        .and_then(|v| v.as_int())
                        .ok_or_else(|| unsupported("invalid weight"))?;
                    // Keep integer 1 distinct from real 1.0. Cancel intermediate
                    // versions even across successive chunks of the initial scan.
                    let key =
                        ImmutableRecord::from_values(values.iter(), values.len())?.into_payload();
                    match changes.entry(key) {
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            entry.insert(LiveRow { values, weight });
                        }
                        std::collections::btree_map::Entry::Occupied(mut entry) => {
                            entry.get_mut().weight += weight;
                            if entry.get().weight == 0 {
                                entry.remove();
                            }
                        }
                    }
                }
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    self.program.get_connection().db.io.step()?
                }
                StepResult::Busy => return Err(LimboError::Busy),
                StepResult::Interrupt => return Err(LimboError::Interrupt),
            }
        }
    }
}

fn unsupported(reason: &str) -> LimboError {
    LimboError::NotSupported(format!("live: {reason}"))
}

struct Inbox {
    notify: SyncSender<()>,
    transactions: VecDeque<Arc<TableChanges>>,
    bytes: usize,
    invalid: Option<&'static str>,
}

impl Inbox {
    fn invalidate(&mut self, reason: &'static str) {
        self.transactions.clear();
        self.bytes = 0;
        self.invalid = Some(reason);
        let _ = self.notify.try_send(());
    }
}

type Reader = Arc<Mutex<Inbox>>;

#[derive(Default)]
pub(crate) struct Registry {
    active: AtomicBool,
    readers: Mutex<BTreeMap<i64, Vec<Reader>>>,
}

impl Registry {
    pub(crate) fn active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    pub(crate) fn watched(&self, root: i64) -> bool {
        self.active() && self.readers.lock().contains_key(&root)
    }

    fn register(&self, root: i64, inbox: Reader) {
        let mut readers = self.readers.lock();
        readers.entry(root).or_default().push(inbox);
        self.active.store(true, Ordering::Release);
    }

    fn remove(&self, root: i64, inbox: &Reader) {
        let mut readers = self.readers.lock();
        if let Some(group) = readers.get_mut(&root) {
            group.retain(|item| !Arc::ptr_eq(item, inbox));
            if group.is_empty() {
                readers.remove(&root);
                self.active.store(!readers.is_empty(), Ordering::Release);
            }
        }
    }

    pub(crate) fn invalidate_all(&self, reason: &'static str) {
        let mut readers = self.readers.lock();
        for inbox in readers.values().flatten() {
            inbox.lock().invalidate(reason);
        }
        readers.clear();
        self.active.store(false, Ordering::Release);
    }

    // Only lock queues for tables present in this commit. Remove failed
    // subscriptions immediately, even when their owners never poll again.
    fn publish(&self, tables: BTreeMap<i64, TableChanges>) {
        let mut readers = self.readers.lock();
        for (root, changes) in tables {
            let Some(group) = readers.get_mut(&root) else {
                continue;
            };
            let tx = Arc::new(changes);
            group.retain(|reader| {
                let mut q = reader.lock();
                if let Some((_, reason)) = tx.gap {
                    q.invalidate(reason);
                    return false;
                }
                if q.transactions.len() == MAX_COMMITS || q.bytes + tx.bytes > MAX_INPUT_BYTES {
                    q.invalidate("reader queue overflow");
                    return false;
                }
                q.bytes += tx.bytes;
                q.transactions.push_back(tx.clone());
                let _ = q.notify.try_send(());
                true
            });
            if group.is_empty() {
                readers.remove(&root);
            }
        }
        self.active.store(!readers.is_empty(), Ordering::Release);
    }
}

struct InputBatch {
    position: usize,
    bytes: usize,
    rows: Batch,
}

#[derive(Default)]
struct TableChanges {
    batches: smallvec::SmallVec<[InputBatch; 1]>,
    bytes: usize,
    // Preserve earlier batches until commit because ROLLBACK TO can undo a gap.
    gap: Option<(usize, &'static str)>,
}

#[derive(Default)]
struct Staging {
    tables: BTreeMap<i64, TableChanges>,
    position: usize,
    statement: usize,
}

impl Staging {
    fn push(&mut self, root: i64, batch: std::result::Result<(&Batch, usize), &'static str>) {
        let changes = self.tables.entry(root).or_default();
        if changes.gap.is_some() {
            return;
        }
        let position = self.position;
        self.position += 1;
        match batch {
            Ok((rows, bytes))
                if changes.batches.len() < MAX_BATCHES
                    && changes.bytes + bytes <= MAX_INPUT_BYTES =>
            {
                changes.bytes += bytes;
                changes.batches.push(InputBatch {
                    position,
                    bytes,
                    rows: rows.clone(),
                });
            }
            Ok(_) => changes.gap = Some((position, "transaction exceeds input limit")),
            Err(reason) => changes.gap = Some((position, reason)),
        }
    }

    fn rewind(&mut self, position: usize) {
        self.tables.retain(|_, changes| {
            if changes.gap.is_some_and(|(at, _)| at >= position) {
                changes.gap = None;
            }
            while changes
                .batches
                .last()
                .is_some_and(|batch| batch.position >= position)
            {
                changes.bytes -= changes.batches.pop().expect("checked last batch").bytes;
            }
            changes.gap.is_some() || !changes.batches.is_empty()
        });
        self.position = position;
    }
}

#[derive(Default)]
pub(crate) struct Pending {
    staging: Mutex<Staging>,
    pub(crate) input: Mutex<Option<CapturedDelta>>,
}

impl Pending {
    pub(crate) fn stage(&self, registry: &Registry, changes: &TransactionChanges) {
        let mut staging = self.staging.lock();
        changes.visit_live_inputs(|root, batch| {
            if registry.watched(root) {
                staging.push(root, batch);
            }
        });
    }

    pub(crate) fn invalidate(&self, root: i64, reason: &'static str) {
        self.staging.lock().push(root, Err(reason));
    }

    pub(crate) fn begin_write(&self) {
        let mut s = self.staging.lock();
        s.statement = s.position;
    }

    pub(crate) fn abort_write(&self) {
        let mut s = self.staging.lock();
        let pos = s.statement;
        s.rewind(pos);
    }

    pub(crate) fn position(&self) -> usize {
        self.staging.lock().position
    }

    pub(crate) fn rewind(&self, pos: usize) {
        self.staging.lock().rewind(pos);
    }

    pub(crate) fn discard(&self) {
        *self.staging.lock() = Staging::default();
    }

    pub(crate) fn publish(&self, registry: &Registry, ddl: bool) {
        let pending = std::mem::take(&mut *self.staging.lock());
        if !registry.active() {
            return;
        }
        if ddl {
            registry.invalidate_all("schema changed");
        } else if !pending.tables.is_empty() {
            registry.publish(pending.tables);
        }
    }
}

#[cfg(feature = "test_helper")]
impl Database {
    pub fn live_query_count(&self) -> usize {
        self.live.readers.lock().values().map(Vec::len).sum()
    }
}
