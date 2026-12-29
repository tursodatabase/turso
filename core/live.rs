//! Local WAL subscriptions to the result of a prepared SELECT.
//!
//! The writer retains signed input rows until commit. The consumer runs the
//! DBSP program on a private in-memory connection. No callback, query, or
//! aggregate maintenance runs under the writer's lock for a live reader.
use crate::alloc::TursoIteratorExt;
use crate::ast::{Cmd, OneSelect, SelectTable, Stmt};
use crate::incremental::vdbe_maintenance::{compile_live, LivePlan};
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
use smallvec::{smallvec, SmallVec};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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
type Inputs = SmallVec<[(i64, Batch); 2]>;
type Commit = SmallVec<[(i64, Arc<TableChanges>); 2]>;
type Readers = BTreeMap<i64, Vec<Arc<Reader>>>;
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
    reader: Arc<Reader>,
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
    /// Subscribe to a SELECT over one table or a two-table inner join.
    /// The connection must be idle and use single-process WAL.
    pub fn watch(mut self) -> Result<LiveQuery> {
        let source = self.get_connection().clone();
        if !self.program.is_readonly()
            || self.get_query_mode() != QueryMode::Normal
            || !source.get_auto_commit()
            || source.get_tx_state() != TransactionState::None
            || source.has_active_root_statement()
            || !source.current_role_is_superuser()
            || source.mvcc_enabled()
            || source.db.opts.enable_multiprocess_wal
            || source.dialect().facts().schema.supports_namespaces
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
        if from.joins.len() > 1
            || select.with.is_some()
            || !select.body.compounds.is_empty()
            || !select.order_by.is_empty()
            || select.limit.is_some()
        {
            return Err(unsupported(
                "expected an unordered SELECT with at most one join",
            ));
        }
        let mut names = SmallVec::<[&str; 2]>::new();
        for item in std::iter::once(&*from.select).chain(from.joins.iter().map(|j| &*j.table)) {
            let SelectTable::Table(name, _, _) = item else {
                return Err(unsupported("expected an ordinary table"));
            };
            if name
                .namespace
                .as_ref()
                .is_some_and(|db| !db.as_str().eq_ignore_ascii_case("main"))
            {
                return Err(unsupported("expected a main table"));
            }
            names.push(name.name.as_str());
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
        let LivePlan {
            mut tables,
            code,
            stateful,
        } = compile_live(&source, &worker, &select)?;
        for table in &tables {
            let name = table.name.as_str();
            let Some(index) = names.iter().position(|n| n.eq_ignore_ascii_case(name)) else {
                return Err(unsupported("expected a direct table reference"));
            };
            names.swap_remove(index);
            if schema.is_materialized_view(NamespaceId::ROOT, name)
                || !schema
                    .get_btree_table(NamespaceId::ROOT, name)
                    .is_some_and(|t| Arc::ptr_eq(&t, table))
                || table.get_column("_rowid_").is_some()
                || table.columns().iter().any(|c| c.hidden())
            {
                return Err(unsupported(
                    "expected an ordinary main table with an accessible rowid",
                ));
            }
        }
        if !names.is_empty() {
            return Err(unsupported("missing table input"));
        }
        // A self-join has two scans, but only one feed and one source snapshot.
        tables.dedup_by_key(|table| table.root_page);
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
            let reader = Arc::new(Reader {
                roots: tables.iter().map(|table| table.root_page).collect(),
                inbox: Mutex::new(Inbox {
                    notify,
                    transactions: VecDeque::new(),
                    bytes: 0,
                    invalid: None,
                }),
            });
            source.db.live.register(&reader);
            let mut live = LiveQuery {
                db: source.db.clone(),
                reader,
                wake,
                program,
                transaction,
                initial: None,
            };
            barrier.execute("COMMIT")?;
            live.initial = Some(if stateful {
                let mut changes = Changes::new();
                for table in &tables {
                    let seed = source.prepare(format!(
                        "SELECT _rowid_, * FROM main.{}",
                        crate::util::quote_identifier(table.name.as_str())
                    ))?;
                    live.seed(table.root_page, seed, &mut changes)?;
                }
                changes.into_values().collect()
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
        self.db.live.remove(&self.reader);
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
                let mut q = self.reader.inbox.lock();
                if let Some(reason) = q.invalid {
                    return Err(LimboError::LiveQueryInvalidated(reason));
                }
                let Some(tx) = q.transactions.pop_front() else {
                    return Ok(None);
                };
                q.bytes -= tx.iter().map(|(_, changes)| changes.bytes).sum::<usize>();
                tx
            };
            let input = tx
                .into_iter()
                .map(|(root, changes)| (root, changes.rows(root)))
                .collect();
            let mut changes = Changes::new();
            if let Err(e) = self.evaluate(input, &mut changes) {
                self.db.live.remove(&self.reader);
                self.reader.inbox.lock().invalidate("evaluation failed");
                return Err(e);
            }
            if !changes.is_empty() {
                return Ok(Some(changes.into_values().collect()));
            }
        }
        Ok(None)
    }

    // Seed the private state in chunks from the same pinned snapshot.
    fn seed(&mut self, root: i64, mut seed: Statement, changes: &mut Changes) -> Result<()> {
        let mut rows = Vec::new();
        seed.run_with_row_callback(|row| {
            let mut values = row.get_values();
            let rowid = values
                .next()
                .and_then(Value::as_int)
                .ok_or_else(|| unsupported("expected rowid"))?;
            rows.push(ChangeEvent {
                table_id: TableChangeId::RootPage(root),
                rowid,
                values: values.cloned().try_collect()?,
                weight: 1,
            });
            if rows.len() == SEED_ROWS {
                self.evaluate(
                    smallvec![(root, Arc::new(std::mem::take(&mut rows)))],
                    changes,
                )?;
            }
            Ok(())
        })?;
        if !rows.is_empty() {
            self.evaluate(smallvec![(root, Arc::new(rows))], changes)?;
        }
        Ok(())
    }

    fn evaluate(&mut self, input: Inputs, changes: &mut Changes) -> Result<()> {
        let worker = self.program.get_connection().clone();
        if let Some(tx) = &mut self.transaction {
            tx.begin.reset()?;
            tx.begin.run_ignore_rows()?;
        }
        *worker.live.input.lock() = input;
        let result = self.run_delta(changes);
        self.program.reset_for_subprogram_reuse();
        worker.live.input.lock().clear();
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
    transactions: VecDeque<Commit>,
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

struct Reader {
    roots: SmallVec<[i64; 2]>,
    inbox: Mutex<Inbox>,
}

impl Reader {
    fn enqueue(&self, tx: Commit) -> bool {
        let mut q = self.inbox.lock();
        let mut bytes = 0;
        for (_, changes) in &tx {
            if let Some((_, reason)) = changes.gap {
                q.invalidate(reason);
                return false;
            }
            bytes += changes.bytes;
        }
        if q.transactions.len() == MAX_COMMITS || q.bytes + bytes > MAX_INPUT_BYTES {
            q.invalidate("reader queue overflow");
            return false;
        }
        q.bytes += bytes;
        q.transactions.push_back(tx);
        let _ = q.notify.try_send(());
        true
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    active: AtomicBool,
    readers: Mutex<Readers>,
}

impl Registry {
    pub(crate) fn active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    pub(crate) fn watched(&self, root: i64) -> bool {
        self.active() && self.readers.lock().contains_key(&root)
    }

    fn register(&self, reader: &Arc<Reader>) {
        let mut readers = self.readers.lock();
        for &root in &reader.roots {
            readers.entry(root).or_default().push(reader.clone());
        }
        self.active.store(true, Ordering::Release);
    }

    fn remove(&self, reader: &Arc<Reader>) {
        let mut readers = self.readers.lock();

        for root in &reader.roots {
            if let Some(group) = readers.get_mut(root) {
                group.retain(|item| !Arc::ptr_eq(item, reader));
                if group.is_empty() {
                    readers.remove(root);
                }
            }
        }
        self.active.store(!readers.is_empty(), Ordering::Release);
    }

    pub(crate) fn invalidate_all(&self, reason: &'static str) {
        let mut readers = self.readers.lock();
        for (&root, group) in readers.iter() {
            for reader in group {
                if reader.roots[0] == root {
                    reader.inbox.lock().invalidate(reason);
                }
            }
        }
        readers.clear();
        self.active.store(false, Ordering::Release);
    }

    fn publish(&self, tables: BTreeMap<i64, Arc<TableChanges>>) {
        let mut readers = self.readers.lock();
        let mut expired_roots = BTreeSet::new();
        for (&root, changes) in &tables {
            let Some(group) = readers.get(&root) else {
                continue;
            };
            for reader in group {
                // The first changed input delivers the entire commit. A join
                // must see both deltas in one evaluation, even for triggers.
                let mut commit = Commit::new();
                if let [left, right] = &reader.roots[..] {
                    if root == *right && tables.contains_key(left) {
                        continue;
                    }
                    if root == *left {
                        if let Some(other) = tables.get(right) {
                            commit.push((*right, other.clone()));
                        }
                    }
                }
                commit.push((root, changes.clone()));
                if !reader.enqueue(commit) {
                    expired_roots.extend(reader.roots.iter().copied());
                }
            }
        }
        // A large transaction can expire every reader at once. Sweep each
        // affected list once, including the unchanged side of a join.
        for root in expired_roots {
            if let Some(group) = readers.get_mut(&root) {
                group.retain(|reader| reader.inbox.lock().invalid.is_none());
                if group.is_empty() {
                    readers.remove(&root);
                }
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
    batches: SmallVec<[InputBatch; 1]>,
    bytes: usize,
    // Preserve earlier batches until commit because ROLLBACK TO can undo a gap.
    gap: Option<(usize, &'static str)>,
}

impl TableChanges {
    fn rows(&self, root: i64) -> Batch {
        if self.batches.len() == 1 {
            return self.batches[0].rows.clone();
        }
        Arc::new(
            self.batches
                .iter()
                .flat_map(|b| b.rows.iter())
                .filter(|event| event.table_id == TableChangeId::RootPage(root))
                .cloned()
                .collect(),
        )
    }
}

#[derive(Default)]
struct Staging {
    tables: BTreeMap<i64, Arc<TableChanges>>,
    position: usize,
    statement: usize,
}

impl Staging {
    fn push(&mut self, root: i64, batch: std::result::Result<(&Batch, usize), &'static str>) {
        let changes = Arc::get_mut(self.tables.entry(root).or_default())
            .expect("unpublished changes are private");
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
            let changes = Arc::get_mut(changes).expect("unpublished changes are private");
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
    input: Mutex<Inputs>,
}

impl Pending {
    pub(crate) fn delta(&self, root: i64) -> Option<CapturedDelta> {
        self.input
            .lock()
            .iter()
            .find(|(r, _)| *r == root)
            .map(|(_, rows)| CapturedDelta {
                tail: rows.clone(),
                table_id: Some(TableChangeId::RootPage(root)),
                file: None,
                spilled: Vec::new(),
            })
    }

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
        self.live
            .readers
            .lock()
            .iter()
            .map(|(root, group)| group.iter().filter(|r| r.roots[0] == *root).count())
            .sum()
    }
}
