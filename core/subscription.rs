//! Process-local invalidations for committed writes to the main database.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::task::{Poll, Waker};

use either::Either;
// The blocking receiver needs a condition variable, which `crate::sync` does
// not adapt for shuttle. These primitives are outside the async engine state
// machines and are never held across an IO yield.
use parking_lot::{Condvar, Mutex};

use crate::numeric::Numeric;
use crate::schema::ident::{IdentRules, SqliteIdentRules};
use crate::schema::{BTreeTable, Column, Schema};
use crate::sync::atomic::{AtomicBool, Ordering};
use crate::sync::{Arc, Weak};
use crate::translate::collate::CollationSeq;
use crate::types::{ImmutableRecord, ValueRef};
use crate::vdbe::affinity::{apply_integer_affinity, Affinity};
use crate::{Database, LimboError, Result, Value};

/// The identity of a table in a [`ChangeFilter`] or a [`ChangeBatch`].
///
/// The identity is the pair of the stored namespace name and the stored table
/// name. The root namespace has no name, so `namespace` is `None`. Names are
/// matched under the identifier rules of the database dialect.
///
/// `TableId::from(&str)` splits the text at the first dot. Use [`TableId::new`]
/// for a table name that contains a dot or for explicit parts.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableId {
    namespace: Option<String>,
    table: String,
}

impl TableId {
    /// Makes a table identity from a namespace name and a table name.
    /// Use `None` for the root namespace. For SQLite, `main` resolves to the
    /// root namespace. For PostgreSQL, `public` is a namespace name.
    pub fn new(namespace: Option<&str>, table: impl Into<String>) -> Self {
        Self {
            namespace: namespace.map(str::to_owned),
            table: table.into(),
        }
    }

    /// The stored namespace name, or `None` for the root namespace.
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    /// The stored table name.
    pub fn table(&self) -> &str {
        &self.table
    }
}

impl From<&str> for TableId {
    fn from(text: &str) -> Self {
        match text.split_once('.') {
            Some((namespace, table)) => Self::new(Some(namespace), table),
            None => Self::new(None, text),
        }
    }
}

impl From<String> for TableId {
    fn from(text: String) -> Self {
        Self::from(text.as_str())
    }
}

/// A dialect-normalized table name used only for listener lookup.
/// Batches keep the stored [`TableId`] names that the writer saw.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct TableLookup {
    namespace: Option<String>,
    table: String,
}

impl TableLookup {
    fn new(rules: &dyn IdentRules, table: &TableId) -> Self {
        Self {
            namespace: table.namespace().map(|name| rules.key(name).into_owned()),
            table: rules.key(table.table()).into_owned(),
        }
    }
}

crate::assert::assert_send_sync!(TableId, ChangeFilter, ChangedKeys, ChangeBatch);

/// A row key is a tuple of stored SQL values, in PRIMARY KEY declaration order.
/// For a table with an INTEGER PRIMARY KEY, the tuple contains the rowid.
/// For an ordinary table with no declared key, the tuple contains the rowid.
///
/// A row filter is checked against the table when it registers. Key values are
/// converted with the affinity of each key column. A row filter cannot name a
/// key column with a collation other than BINARY, because SQL equality under
/// another collation differs from `Value` equality. Use a table filter for
/// such a table.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeFilter {
    /// Every committed write to every subscribed table.
    All,
    /// Every committed write to one table.
    Table {
        /// The table to watch.
        table: TableId,
    },
    /// A committed write that can change one row.
    Row {
        /// The table to watch.
        table: TableId,
        /// The row key in `Value` equality order.
        primary_key: Vec<Value>,
    },
}

/// Rows to reread from one table.
///
/// The set holds stored key values. When a key is uncertain, when the key values
/// exceed the per-table bound, or when a write changes hidden rowids, the
/// changed keys collapse to [`ChangedKeys::All`]. This is a table-wide
/// invalidation, not a full [`ChangeBatch::Refresh`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangedKeys {
    /// The keys that changed in the table.
    Keys(BTreeSet<Vec<Value>>),
    /// Reread the whole table.
    All,
}

/// One committed transaction's invalidations.
///
/// A batch is delivered once per commit. Several changes in one transaction to
/// the same table coalesce into one entry. If the pending key set or the
/// receiver queue grows past its bound, the batch becomes
/// [`ChangeBatch::Refresh`] or the receiver gets a single `Refresh` in place of
/// the queued batches.
///
/// [`ChangeBatch::Refresh`] asks the consumer to reread its entire filter. It
/// coalesces all earlier undelivered results: after it, the consumer only needs
/// one reread. It is used for schema changes, VACUUM, writes that storage
/// committed without row capture, and receiver queue overflow.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeBatch {
    /// Changes grouped by table.
    Tables(BTreeMap<TableId, ChangedKeys>),
    /// Reread the entire filter.
    Refresh,
}

impl Default for ChangeBatch {
    /// An empty table batch. It tells the consumer that no row changed, so it
    /// does not need to reread anything.
    fn default() -> Self {
        Self::Tables(BTreeMap::new())
    }
}

const MAX_TABLES: usize = 32;
const MAX_KEYS_PER_TABLE: usize = 128;
const MAX_KEY_BYTES: usize = 1024;
const MAX_BATCHES: usize = 8;

impl ChangeBatch {
    /// Returns whether another key could make the invalidation more precise.
    fn record(&mut self, table: &TableId, key: Option<Vec<Value>>) -> bool {
        let Self::Tables(tables) = self else {
            return false;
        };
        if tables.len() >= MAX_TABLES && !tables.contains_key(table) {
            *self = Self::Refresh;
            return false;
        }
        let entry = if let Some(entry) = tables.get_mut(table) {
            entry
        } else {
            tables
                .entry(table.clone())
                .or_insert_with(|| ChangedKeys::Keys(BTreeSet::new()))
        };
        if let ChangedKeys::Keys(keys) = entry {
            if let Some(key) = key {
                keys.insert(key);
                if keys.len() <= MAX_KEYS_PER_TABLE {
                    return true;
                }
            }
            *entry = ChangedKeys::All;
        }
        false
    }

    fn merge(&mut self, other: Self) {
        let Self::Tables(tables) = other else {
            *self = Self::Refresh;
            return;
        };
        for (table, keys) in tables {
            match keys {
                ChangedKeys::All => {
                    self.record(&table, None);
                }
                ChangedKeys::Keys(keys) => {
                    for key in keys {
                        if !self.record(&table, Some(key)) {
                            break;
                        }
                    }
                }
            }
        }
    }
}

// The writer shares one immutable batch across all matching inboxes. The receiver
// copies only its requested keys, after releasing the inbox lock.
enum Delivery {
    Refresh,
    Batch(Arc<ChangeBatch>),
}

impl Delivery {
    fn into_batch(self, listener: &Listener) -> ChangeBatch {
        let Self::Batch(batch) = self else {
            return ChangeBatch::Refresh;
        };
        if matches!(listener.filter, ChangeFilter::All) {
            return Arc::unwrap_or_clone(batch);
        }
        let (table, keys) = listener.table_entry(&batch).expect("queued matching batch");
        let keys = match (&listener.filter, keys) {
            (ChangeFilter::Row { primary_key, .. }, ChangedKeys::Keys(_)) => {
                ChangedKeys::Keys(BTreeSet::from([primary_key.clone()]))
            }
            _ => keys.clone(),
        };
        ChangeBatch::Tables(BTreeMap::from([(table.clone(), keys)]))
    }
}

#[derive(Default)]
struct Inbox {
    batches: VecDeque<Delivery>,
    waker: Option<Waker>,
    closed: bool,
}

struct Listener {
    id: u64,
    filter: ChangeFilter,
    lookup: Option<TableLookup>,
    rules: &'static dyn IdentRules,
    // A schema change can change the affinity or collation of a row key. Once
    // it does, deliver a full refresh for writes to this table instead of
    // matching with an obsolete normalized key.
    stale_row_filter: AtomicBool,
    inbox: Mutex<Inbox>,
    ready: Condvar,
}

/// A bounded receiver. Dropping it unregisters the filter.
///
/// `recv` and `try_recv` take `&self`. `recv_async` takes `&mut self` because
/// a listener stores one waker: only one async receive may wait on a
/// subscription at a time. Cancelling an async receive removes that waker and
/// leaves the next invalidation in the inbox.
pub struct ChangeSubscription {
    listener: Arc<Listener>,
    registry: Weak<ChangeRegistry>,
}

crate::assert::assert_send_sync!(ChangeSubscription);

impl ChangeSubscription {
    /// Wait for a committed invalidation. Returns None once the database is
    /// dropped and its pending notifications have been drained.
    pub fn recv(&self) -> Option<ChangeBatch> {
        let mut inbox = self.listener.inbox.lock();
        while inbox.batches.is_empty() && !inbox.closed {
            self.listener.ready.wait(&mut inbox);
        }
        let delivery = inbox.batches.pop_front();
        drop(inbox);
        delivery.map(|d| d.into_batch(&self.listener))
    }

    /// Await a committed invalidation without blocking the executor thread.
    /// Cancelling a pending receive leaves the next invalidation in the inbox.
    /// Only one future may wait on this receiver. The future replaces the
    /// stored waker when it wakes on a different waker, and drops the waker on
    /// cancellation so a later receive registers its own.
    pub async fn recv_async(&mut self) -> Option<ChangeBatch> {
        let waiter = AsyncWaiter(&self.listener);
        let delivery = std::future::poll_fn(|cx| {
            let mut inbox = waiter.0.inbox.lock();
            if let Some(delivery) = inbox.batches.pop_front() {
                Poll::Ready(Some(delivery))
            } else if inbox.closed {
                Poll::Ready(None)
            } else {
                if !inbox
                    .waker
                    .as_ref()
                    .is_some_and(|w| w.will_wake(cx.waker()))
                {
                    inbox.waker = Some(cx.waker().clone());
                }
                Poll::Pending
            }
        })
        .await;
        delivery.map(|d| d.into_batch(&self.listener))
    }

    /// Take a pending invalidation without blocking.
    pub fn try_recv(&self) -> Option<ChangeBatch> {
        let delivery = self.listener.inbox.lock().batches.pop_front();
        delivery.map(|d| d.into_batch(&self.listener))
    }
}

struct AsyncWaiter<'a>(&'a Listener);

impl Drop for AsyncWaiter<'_> {
    fn drop(&mut self) {
        let waker = self.0.inbox.lock().waker.take();
        drop(waker);
    }
}

impl Drop for ChangeSubscription {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let mut state = registry.state.lock();
            let bucket_key = self.listener.lookup.clone();
            let bucket = state
                .buckets
                .get_mut(&bucket_key)
                .expect("registered listener");
            bucket.retain(|listener| listener.id != self.listener.id);
            if bucket.is_empty() {
                state.buckets.remove(&bucket_key);
            }
            registry
                .active
                .store(!state.buckets.is_empty(), Ordering::Release);
        }
    }
}

pub(crate) struct ChangeRegistry {
    active: AtomicBool,
    ident_rules: &'static dyn IdentRules,
    state: Mutex<RegistryState>,
    #[cfg(test)]
    registration_hook: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    registration_inserted_hook: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    schema_changed_hook: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

impl Default for ChangeRegistry {
    fn default() -> Self {
        Self::new(SqliteIdentRules::get())
    }
}

#[cfg(test)]
fn run_test_hook(slot: &Mutex<Option<Box<dyn Fn() + Send + Sync>>>) {
    let hook = slot.lock().take();
    if let Some(hook) = hook {
        hook();
    }
}

impl ChangeRegistry {
    pub(crate) fn new(ident_rules: &'static dyn IdentRules) -> Self {
        Self {
            active: AtomicBool::new(false),
            ident_rules,
            state: Mutex::default(),
            #[cfg(test)]
            registration_hook: Mutex::new(None),
            #[cfg(test)]
            registration_inserted_hook: Mutex::new(None),
            #[cfg(test)]
            schema_changed_hook: Mutex::new(None),
        }
    }

    #[cfg(test)]
    fn run_registration_hook(&self) {
        run_test_hook(&self.registration_hook);
    }

    #[cfg(test)]
    fn run_registration_inserted_hook(&self) {
        run_test_hook(&self.registration_inserted_hook);
    }

    #[cfg(test)]
    pub(crate) fn set_registration_hook_for_test(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self.registration_hook.lock() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(crate) fn set_registration_inserted_hook_for_test(
        &self,
        hook: impl Fn() + Send + Sync + 'static,
    ) {
        *self.registration_inserted_hook.lock() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(crate) fn set_schema_changed_hook_for_test(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self.schema_changed_hook.lock() = Some(Box::new(hook));
    }

    pub(crate) fn active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// Marks every row filter conservative after the shared schema changes.
    /// The database schema mutex stays held around this call, so a concurrent
    /// registration either sees the new schema or is marked stale here.
    pub(crate) fn schema_changed(&self) {
        let state = self.state.lock();
        for listener in state.buckets.values().flatten() {
            if matches!(listener.filter, ChangeFilter::Row { .. }) {
                listener.stale_row_filter.store(true, Ordering::Release);
            }
        }
        #[cfg(test)]
        run_test_hook(&self.schema_changed_hook);
    }
}

crate::assert::assert_send_sync!(ChangeRegistry);

#[derive(Default)]
struct RegistryState {
    generation: u64,
    // None holds the database-wide filters.
    buckets: BTreeMap<Option<TableLookup>, Vec<Arc<Listener>>>,
}

impl ChangeFilter {
    fn lookup(&self, rules: &dyn IdentRules) -> Option<TableLookup> {
        match self {
            Self::All => None,
            Self::Table { table } | Self::Row { table, .. } => Some(TableLookup::new(rules, table)),
        }
    }
}

fn is_subscribable_table(table: &BTreeTable) -> bool {
    table.root_page != 1 && !crate::schema::is_system_table(table.name.as_str())
}

fn resolve_table(schema: &Schema, requested: &TableId) -> Result<(TableId, Arc<BTreeTable>)> {
    let rules = schema.ident_rules();
    let name = requested.table();
    if let Some(requested_namespace) = requested.namespace() {
        let namespace = schema
            .namespaces()
            .find(|(_, name)| crate::schema::ident::same(rules, name, requested_namespace))
            .map(|(id, _)| id)
            .or_else(|| {
                (!schema.supports_namespaces() && rules.same_name("main", requested_namespace))
                    .then_some(crate::namespace::NamespaceId::ROOT)
            });
        let Some(namespace) = namespace else {
            return Err(LimboError::InvalidArgument(format!(
                "no such namespace for subscription: {requested_namespace}"
            )));
        };
        let Some(table) = schema.get_table(namespace, name) else {
            return Err(LimboError::InvalidArgument(format!(
                "no such table for subscription: {requested_namespace}.{name}"
            )));
        };
        let Some(btree) = table.btree() else {
            return Err(LimboError::InvalidArgument(format!(
                "subscriptions need a B-tree table, but {requested_namespace}.{name} is a virtual table"
            )));
        };
        if !is_subscribable_table(&btree) {
            return Err(LimboError::InvalidArgument(format!(
                "table {requested_namespace}.{name} is internal and is not part of the subscription feed"
            )));
        }
        let id = TableId::new(schema.namespace_name(namespace), btree.name.as_str());
        return Ok((id, btree));
    }

    let mut matches = Vec::new();
    let mut has_virtual = false;
    let mut has_internal = false;
    for namespace in schema.namespace_ids() {
        if let Some(table) = schema.get_table(namespace, name) {
            if let Some(btree) = table.btree() {
                if is_subscribable_table(&btree) {
                    matches.push((namespace, btree));
                } else {
                    has_internal = true;
                }
            } else {
                has_virtual = true;
            }
        }
    }
    match matches.len() {
        0 if has_internal => Err(LimboError::InvalidArgument(format!(
            "table {name} is internal and is not part of the subscription feed"
        ))),
        0 if has_virtual => Err(LimboError::InvalidArgument(format!(
            "subscriptions need a B-tree table, but {name} is a virtual table"
        ))),
        0 => Err(LimboError::InvalidArgument(format!(
            "no such table for subscription: {name}"
        ))),
        1 => {
            let (namespace, btree) = matches.pop().expect("one match");
            let id = TableId::new(schema.namespace_name(namespace), btree.name.as_str());
            Ok((id, btree))
        }
        _ => Err(LimboError::InvalidArgument(format!(
            "table name for subscription is ambiguous without a namespace: {name}"
        ))),
    }
}

fn normalize_value_affinity(mut value: Value, affinity: Affinity) -> Value {
    if let Some(converted) = affinity.convert(&value) {
        value = match converted {
            Either::Left(ValueRef::Numeric(numeric)) => Value::from(numeric),
            Either::Left(_) => unreachable!("affinity conversion returned borrowed non-numeric"),
            Either::Right(value) => value,
        };
    }
    if matches!(affinity, Affinity::Integer | Affinity::Numeric) {
        if let Value::Numeric(_) = value {
            if let Some(ValueRef::Numeric(Numeric::Integer(int))) =
                apply_integer_affinity(value.as_ref())
            {
                value = Value::from_i64(int);
            }
        }
    }
    value
}

fn normalize_rowid_key(value: Value) -> Result<Value> {
    let value = match value {
        Value::Text(_) => match Affinity::Integer.convert(&value) {
            Some(Either::Right(value)) => value,
            Some(Either::Left(ValueRef::Numeric(numeric))) => Value::from(numeric),
            _ => value,
        },
        value => value,
    };
    let int = match value {
        Value::Numeric(Numeric::Integer(int)) => Some(int),
        Value::Numeric(Numeric::Float(_)) => match apply_integer_affinity(value.as_ref()) {
            Some(ValueRef::Numeric(Numeric::Integer(int))) => Some(int),
            _ => None,
        },
        _ => None,
    };
    int.map(Value::from_i64).ok_or_else(|| {
        LimboError::InvalidArgument(
            "a row filter for a rowid key needs one integer value".to_string(),
        )
    })
}

fn normalize_primary_key(table: &BTreeTable, values: Vec<Value>) -> Result<Vec<Value>> {
    let rowid_key =
        table.primary_key_columns.is_empty() || table.get_rowid_alias_column().is_some();
    if rowid_key {
        if values.len() != 1 {
            return Err(LimboError::InvalidArgument(format!(
                "row filter for table {} needs 1 rowid key, got {}",
                table.name.as_str(),
                values.len()
            )));
        }
        return Ok(vec![normalize_rowid_key(
            values.into_iter().next().expect("one key"),
        )?]);
    }

    if values.len() != table.primary_key_columns.len() {
        return Err(LimboError::InvalidArgument(format!(
            "row filter for table {} needs {} key values, got {}",
            table.name.as_str(),
            table.primary_key_columns.len(),
            values.len()
        )));
    }

    let mut normalized = Vec::with_capacity(values.len());
    for ((column_name, _), value) in table.primary_key_columns.iter().zip(values) {
        let Some((_, column)) = table.get_column(column_name) else {
            return Err(LimboError::InvalidArgument(format!(
                "primary key column {column_name} of table {} is missing",
                table.name.as_str()
            )));
        };
        if key_collation(table, column_name, column) != CollationSeq::BINARY {
            return Err(LimboError::InvalidArgument(format!(
                "row filters need BINARY primary key collation; use a table filter for {}.{column_name}",
                table.name.as_str()
            )));
        }
        normalized.push(normalize_value_affinity(value, column.affinity()));
    }
    Ok(normalized)
}

fn key_collation(table: &BTreeTable, column_name: &str, column: &Column) -> CollationSeq {
    table
        .primary_key_constraint_collation(column_name)
        .map(CollationSeq::Text)
        .unwrap_or_else(|| column.collation())
}

impl ChangeFilter {
    fn normalize(self, schema: &Schema) -> Result<Self> {
        match self {
            Self::All => Ok(Self::All),
            Self::Table { table } => {
                let (table, _) = resolve_table(schema, &table)?;
                Ok(Self::Table { table })
            }
            Self::Row { table, primary_key } => {
                let (table_id, table_def) = resolve_table(schema, &table)?;
                let primary_key = normalize_primary_key(&table_def, primary_key)?;
                Ok(Self::Row {
                    table: table_id,
                    primary_key,
                })
            }
        }
    }
}

impl Database {
    /// Subscribe before reading an initial snapshot. A commit racing the read
    /// may cause an extra refresh. A new subscriber can receive Refresh for
    /// writes that a transaction made before it registered. The feed covers SQL and
    /// incremental blob writes to ordinary B-tree tables in this instance's main
    /// database. If storage commits writes with no recorded changes, subscribers
    /// receive `Refresh`. This can happen when a WAL commit writes back pages restored
    /// by a savepoint. A commit that publishes frames imported through the connection
    /// WAL API causes a full refresh. Writes made through another connection's
    /// `ATTACH` alias are outside this feed.
    /// Connections sharing this Database see each other's commits. Other processes
    /// are outside the feed. Notifications are transient and carry no replay cursor.
    ///
    /// The filter names a table by its stored namespace and table names. The
    /// root namespace has no name, so `t` and `main.t` are the same table in
    /// SQLite and both use `TableId::new(None, "t")` in batches. PostgreSQL
    /// schema names, such as `app.t`, are namespace names. Names are matched
    /// with the dialect identifier rules; quoted case is distinct in
    /// PostgreSQL.
    ///
    /// A row filter is checked when it registers. Its key count must match the
    /// table primary key, or be one integer rowid for a table with no key or
    /// an INTEGER PRIMARY KEY. Key values are converted with the column
    /// affinity. A row filter is refused for a primary key with a collation
    /// other than BINARY, and an unknown table or namespace is an error.
    ///
    /// The feed bounds its work. A commit keeps at most 32 tables and 128 keys
    /// per table. A table past its key bound becomes [`ChangedKeys::All`], and
    /// a batch past its table bound becomes [`ChangeBatch::Refresh`]. Each
    /// receiver holds at most 8 batches; a new batch replaces full queues with
    /// one `Refresh`.
    ///
    /// ```
    /// use turso_core::{ChangeBatch, ChangeFilter, Database, TableId, Value};
    ///
    /// // For a table declared with PRIMARY KEY (org_id, user_id).
    /// async fn wait_for_member(db: &Database) -> Option<ChangeBatch> {
    ///     let mut sub = db.subscribe_changes(ChangeFilter::Row {
    ///         table: TableId::new(None, "membership"),
    ///         primary_key: vec![Value::from_i64(7), Value::build_text("sam")],
    ///     }).expect("valid filter");
    ///     sub.recv_async().await
    /// }
    /// ```
    pub fn subscribe_changes(&self, filter: ChangeFilter) -> Result<ChangeSubscription> {
        // Hold the shared schema lock through registration. A concurrent
        // schema replacement takes the same lock before it marks listeners
        // stale, so this filter cannot become visible after that marking pass.
        let schema = self.schema.lock();
        let filter = filter.normalize(&schema)?;
        let rules = schema.ident_rules();
        let lookup = filter.lookup(rules);
        #[cfg(test)]
        self.subscriptions.run_registration_hook();
        {
            let mut state = self.subscriptions.state.lock();
            state.generation = state
                .generation
                .checked_add(1)
                .expect("subscription ID exhausted");
            let listener = Arc::new(Listener {
                id: state.generation,
                filter,
                lookup,
                rules,
                stale_row_filter: AtomicBool::new(false),
                inbox: Mutex::default(),
                ready: Condvar::new(),
            });
            state
                .buckets
                .entry(listener.lookup.clone())
                .or_default()
                .push(listener.clone());
            self.subscriptions.active.store(true, Ordering::Release);
            drop(state);
            #[cfg(test)]
            self.subscriptions.run_registration_inserted_hook();
            Ok(ChangeSubscription {
                listener,
                registry: Arc::downgrade(&self.subscriptions),
            })
        }
    }
}

impl ChangeRegistry {
    pub(crate) fn route(&self, table: impl FnOnce() -> TableId) -> Capture {
        if !self.active() {
            return Capture::Unwatched(0);
        }
        let table = table();
        let key = TableLookup::new(self.ident_rules, &table);
        let state = self.state.lock();
        if state.buckets.contains_key(&None) || state.buckets.contains_key(&Some(key)) {
            Capture::Keys {
                table,
                through: state.generation,
            }
        } else {
            Capture::Unwatched(state.generation)
        }
    }

    fn refresh(&self) {
        if !self.active() {
            return;
        }
        let state = self.state.lock();
        let mut wakers = Vec::new();
        for listener in state.buckets.values().flatten() {
            listener.enqueue(Delivery::Refresh, &mut wakers);
        }
        drop(state);
        for waker in wakers {
            waker.wake();
        }
    }

    fn publish(&self, through: u64, batch: Option<&Arc<ChangeBatch>>) {
        if !self.active() {
            return;
        }
        let state = self.state.lock();
        let mut wakers = Vec::new();
        if state.generation > through
            || matches!(batch.map(Arc::as_ref), Some(ChangeBatch::Refresh))
        {
            for listener in state.buckets.values().flatten() {
                if listener.id > through {
                    listener.enqueue(Delivery::Refresh, &mut wakers);
                } else if let Some(batch) = batch {
                    listener.deliver(batch, &mut wakers);
                }
            }
        } else if let Some(batch) = batch {
            let ChangeBatch::Tables(tables) = batch.as_ref() else {
                unreachable!()
            };
            for listener in state.buckets.get(&None).into_iter().flatten() {
                listener.deliver(batch, &mut wakers);
            }
            for table in tables.keys() {
                let key = TableLookup::new(self.ident_rules, table);
                for listener in state.buckets.get(&Some(key)).into_iter().flatten() {
                    listener.deliver(batch, &mut wakers);
                }
            }
        }
        drop(state);
        for waker in wakers {
            waker.wake();
        }
    }
}

impl Listener {
    /// Finds this listener's table in a batch using dialect-normalized names.
    /// The returned table keeps the stored name that the writer saw.
    fn table_entry<'a>(&self, batch: &'a ChangeBatch) -> Option<(&'a TableId, &'a ChangedKeys)> {
        let lookup = self.lookup.as_ref()?;
        let ChangeBatch::Tables(tables) = batch else {
            return None;
        };
        tables
            .iter()
            .find(|(table, _)| TableLookup::new(self.rules, table) == *lookup)
    }

    fn deliver(&self, batch: &Arc<ChangeBatch>, wakers: &mut Vec<Waker>) {
        if matches!(batch.as_ref(), ChangeBatch::Refresh) {
            self.enqueue(Delivery::Refresh, wakers);
            return;
        }
        if matches!(self.filter, ChangeFilter::All) {
            self.enqueue(Delivery::Batch(batch.clone()), wakers);
            return;
        }
        let Some((_, keys)) = self.table_entry(batch) else {
            return;
        };
        if self.stale_row_filter.load(Ordering::Acquire) {
            self.enqueue(Delivery::Refresh, wakers);
            return;
        }
        if let (ChangeFilter::Row { primary_key, .. }, ChangedKeys::Keys(keys)) =
            (&self.filter, keys)
        {
            if !keys.contains(primary_key) {
                return;
            }
        }
        self.enqueue(Delivery::Batch(batch.clone()), wakers);
    }

    fn enqueue(&self, delivery: Delivery, wakers: &mut Vec<Waker>) {
        let mut inbox = self.inbox.lock();
        if inbox.batches.len() == MAX_BATCHES {
            inbox.batches.clear();
            inbox.batches.push_back(Delivery::Refresh);
        } else {
            inbox.batches.push_back(delivery);
        }
        wakers.extend(inbox.waker.take());
        self.ready.notify_one();
    }
}

impl Drop for ChangeRegistry {
    fn drop(&mut self) {
        for listener in self.state.get_mut().buckets.values().flatten() {
            let mut inbox = listener.inbox.lock();
            inbox.closed = true;
            let waker = inbox.waker.take();
            drop(inbox);
            listener.ready.notify_all();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

impl crate::Connection {
    pub(crate) fn subscription_route(&self, table: &BTreeTable) -> Capture {
        if !is_subscribable_table(table) {
            return Capture::AccountedSilent;
        }
        self.db.subscriptions.route(|| {
            let schema = self.schema.read();
            let namespace = schema
                .btree_table_with_root(table.name.as_str(), table.root_page)
                .and_then(|(id, _)| schema.namespace_name(id));
            TableId::new(namespace, table.name.as_str())
        })
    }

    pub(crate) fn subscription_route_by_root(&self, root_page: i64) -> Option<Capture> {
        let table = {
            let schema = self.schema.read();
            schema.btree_table_by_root_page(root_page)?
        };
        Some(self.subscription_route(&table))
    }

    /// Takes the notification of a WAL commit so the caller can publish it
    /// after storage released its resources. `wrote` says whether the commit
    /// published any new data.
    pub(crate) fn take_wal_commit(&self, wrote: bool) -> Option<CommitNotification> {
        self.pending_changes
            .take_for_commit(TransactionId::Wal, wrote, &self.db.subscriptions)
    }

    /// Publishes the result of a WAL commit after storage released its
    /// resources.
    pub(crate) fn publish_wal_commit(&self, wrote: bool) {
        if let Some(notification) = self.take_wal_commit(wrote) {
            notification.publish();
        }
    }

    /// An imported commit frame can replace pages without row keys. Publish
    /// one full refresh and discard any pending SQL capture of this session.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub(crate) fn publish_wal_import_commit(&self) {
        self.pending_changes.discard(TransactionId::Wal);
        self.publish_wal_commit(true);
    }
}

/// Each write cursor resolves its filter once per execution. A listener added
/// later must reread its filter when this transaction commits.
#[derive(Debug, Default)]
pub(crate) enum Capture {
    #[default]
    Ignore,
    /// The write is outside the public feed and needs no notification, even for
    /// a listener that registers later.
    AccountedSilent,
    Unwatched(u64),
    Keys {
        table: TableId,
        through: u64,
    },
}

impl Capture {
    pub(crate) fn wants_keys(&self) -> bool {
        matches!(self, Self::Keys { .. })
    }

    pub(crate) fn record(&mut self, conn: &crate::Connection, key: Option<Vec<Value>>) {
        let transaction = TransactionId::of(conn);
        match self {
            Self::Ignore => {}
            Self::AccountedSilent => {
                conn.pending_changes.record_silent(transaction);
                *self = Self::Ignore;
            }
            Self::Unwatched(through) => {
                conn.pending_changes
                    .record(transaction, *through, None, None);
                // The first successful write covers all later writes on this cursor.
                *self = Self::Ignore;
            }
            Self::Keys { table, through } => {
                if !conn
                    .pending_changes
                    .record(transaction, *through, Some(table), key)
                {
                    *self = Self::Ignore;
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub(crate) enum TransactionId {
    Wal,
    Mvcc(u64),
}

impl TransactionId {
    pub(crate) fn of(conn: &crate::Connection) -> Self {
        match conn.get_mv_tx_id() {
            Some(tx_id) => Self::Mvcc(tx_id),
            None => Self::Wal,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct ChangeSnapshot {
    // The snapshot recorded a write, including a silent write.
    wrote: bool,
    // The write needs a full refresh, for example a schema change.
    refresh: bool,
    // Listeners registered after this ID may have missed a public write.
    through: Option<u64>,
    batch: Option<Arc<ChangeBatch>>,
}

impl ChangeSnapshot {
    fn record_generation(&mut self, through: u64) {
        self.wrote = true;
        self.through = Some(self.through.map_or(through, |old| old.min(through)));
    }

    fn record_silent(&mut self) {
        self.wrote = true;
    }

    fn record_refresh(&mut self) {
        self.wrote = true;
        self.refresh = true;
    }

    fn merge(&mut self, other: Self) {
        self.wrote |= other.wrote;
        self.refresh |= other.refresh;
        if let Some(through) = other.through {
            self.through = Some(self.through.map_or(through, |old| old.min(through)));
        }
        if let Some(delta) = other.batch {
            if let Some(batch) = &mut self.batch {
                Arc::make_mut(batch).merge(Arc::unwrap_or_clone(delta));
            } else {
                self.batch = Some(delta);
            }
        }
    }

    fn is_empty(&self) -> bool {
        !self.wrote
    }
}

#[derive(Default, Debug)]
struct PendingTransaction {
    // Each frame holds the changes preceding its named savepoint. The current
    // transaction delta contains only changes since the newest savepoint.
    saved: Vec<ChangeSnapshot>,
    // Changes of finished statements in this transaction.
    current: ChangeSnapshot,
}

impl PendingTransaction {
    fn is_empty(&self) -> bool {
        self.saved.is_empty() && self.current.is_empty()
    }
}

#[derive(Debug)]
enum Publication {
    Changes(ChangeSnapshot),
    Refresh,
}

/// A commit's invalidation, held until the transaction finishes its storage
/// cleanup, then published once.
#[derive(Debug)]
pub(crate) struct CommitNotification {
    registry: Weak<ChangeRegistry>,
    publication: Publication,
}

crate::assert::assert_send_sync!(CommitNotification);

impl CommitNotification {
    pub(crate) fn publish(self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        match self.publication {
            Publication::Changes(changes) => {
                // A captured public write always has a generation. Refresh
                // every listener registered after the capture.
                let through = changes.through.expect("public capture has a generation");
                registry.publish(through, changes.batch.as_ref());
            }
            Publication::Refresh => registry.refresh(),
        }
    }
}

#[derive(Default, Debug)]
pub(crate) struct PendingChanges(Mutex<PendingState>);

crate::assert::assert_send_sync!(PendingChanges);

#[derive(Default, Debug)]
struct PendingState {
    transactions: BTreeMap<TransactionId, PendingTransaction>,
    // The statement active on the connection and the transaction that owns
    // it. An MVCC sequence inner transaction commits in the middle of the
    // statement and must leave this entry alone.
    statement: Option<(TransactionId, ChangeSnapshot)>,
}

impl PendingChanges {
    pub(crate) fn begin_statement(&self, transaction: TransactionId) {
        let mut pending = self.0.lock();
        debug_assert!(pending.statement.is_none());
        pending.statement = Some((transaction, ChangeSnapshot::default()));
    }

    /// Ends the active statement. A rolled-back statement discards its own
    /// delta and leaves the transaction delta in place.
    pub(crate) fn end_statement(&self, rolled_back: bool) {
        let mut pending = self.0.lock();
        let Some((owner, statement)) = pending.statement.take() else {
            return;
        };
        if rolled_back {
            return;
        }
        let tx = pending.transactions.entry(owner).or_default();
        tx.current.merge(statement);
        if tx.is_empty() {
            pending.transactions.remove(&owner);
        }
    }

    pub(crate) fn open_savepoint(&self, transaction: TransactionId) {
        let mut pending = self.0.lock();
        let tx = pending.transactions.entry(transaction).or_default();
        let prefix = std::mem::take(&mut tx.current);
        tx.saved.push(prefix);
    }

    pub(crate) fn release_savepoints(&self, transaction: TransactionId, depth: usize) {
        let mut pending = self.0.lock();
        let Some(tx) = pending.transactions.get_mut(&transaction) else {
            return;
        };
        while tx.saved.len() > depth {
            let mut prefix = tx.saved.pop().expect("named savepoint");
            prefix.merge(std::mem::take(&mut tx.current));
            tx.current = prefix;
        }
        if tx.is_empty() {
            pending.transactions.remove(&transaction);
        }
    }

    pub(crate) fn rollback_to_savepoint(&self, transaction: TransactionId, depth: usize) {
        let mut pending = self.0.lock();
        let Some(tx) = pending.transactions.get_mut(&transaction) else {
            return;
        };
        tx.saved.truncate(depth + 1);
        tx.current = ChangeSnapshot::default();
        if tx.is_empty() {
            pending.transactions.remove(&transaction);
        }
    }

    fn record(
        &self,
        transaction: TransactionId,
        through: u64,
        table: Option<&TableId>,
        key: Option<Vec<Value>>,
    ) -> bool {
        let mut pending = self.0.lock();
        let changes = match pending.statement.as_mut() {
            Some((owner, statement)) if *owner == transaction => statement,
            _ => &mut pending.transactions.entry(transaction).or_default().current,
        };
        changes.record_generation(through);
        table.is_some_and(|table| {
            Arc::make_mut(changes.batch.get_or_insert_with(Arc::default)).record(table, key)
        })
    }

    fn record_silent(&self, transaction: TransactionId) {
        let mut pending = self.0.lock();
        let changes = match pending.statement.as_mut() {
            Some((owner, statement)) if *owner == transaction => statement,
            _ => &mut pending.transactions.entry(transaction).or_default().current,
        };
        changes.record_silent();
    }

    pub(crate) fn record_refresh(&self, conn: &crate::Connection) {
        let transaction = TransactionId::of(conn);
        let mut pending = self.0.lock();
        let changes = match pending.statement.as_mut() {
            Some((owner, statement)) if *owner == transaction => statement,
            _ => &mut pending.transactions.entry(transaction).or_default().current,
        };
        changes.record_refresh();
    }

    /// Removes the subscription state of a transaction that did not commit.
    pub(crate) fn discard(&self, transaction: TransactionId) {
        let mut pending = self.0.lock();
        pending.transactions.remove(&transaction);
        if pending
            .statement
            .as_ref()
            .is_some_and(|(owner, _)| *owner == transaction)
        {
            pending.statement = None;
        }
    }

    /// Removes the subscription state of a committed transaction and computes
    /// its one publication. `wrote` says whether storage changed anything for
    /// this transaction even when no capture path recorded a write.
    ///
    /// The result distinguishes four states:
    /// - Captured writes produce `Changes`. A conservative public capture
    ///   (`Unwatched`) has a generation and no batch, so only a listener that
    ///   registered after the capture receives `Refresh`.
    /// - Writes that every capture path accounted for as silent produce
    ///   `None`.
    /// - Storage writes that no capture path saw produce `Refresh`.
    /// - A transaction with no writes produces `None`.
    pub(crate) fn take_for_commit(
        &self,
        transaction: TransactionId,
        wrote: bool,
        registry: &Arc<ChangeRegistry>,
    ) -> Option<CommitNotification> {
        let mut pending = self.0.lock();
        let mut changes = ChangeSnapshot::default();
        if pending
            .statement
            .as_ref()
            .is_some_and(|(owner, _)| *owner == transaction)
        {
            let (_, statement) = pending.statement.take().expect("checked statement");
            changes.merge(statement);
        }
        if let Some(tx) = pending.transactions.remove(&transaction) {
            for prefix in tx.saved {
                changes.merge(prefix);
            }
            changes.merge(tx.current);
        }
        let publication = if changes.refresh {
            Some(Publication::Refresh)
        } else if changes.wrote && changes.through.is_some() {
            Some(Publication::Changes(changes))
        } else if changes.wrote || !wrote {
            // Every write was accounted for as silent, or nothing wrote.
            None
        } else {
            // Storage wrote data, but no capture path saw it.
            Some(Publication::Refresh)
        }?;
        Some(CommitNotification {
            registry: Arc::downgrade(registry),
            publication,
        })
    }

    pub(crate) fn take_for_mvcc_commit(
        &self,
        tx_id: u64,
        wrote: bool,
        registry: &Arc<ChangeRegistry>,
    ) -> Option<CommitNotification> {
        self.take_for_commit(TransactionId::Mvcc(tx_id), wrote, registry)
    }
}

/// Unknown or ambiguous keys invalidate the table. This includes collations
/// whose SQL equality differs from Rust's ordered Value representation.
pub(crate) fn primary_key(
    table: &BTreeTable,
    rowid: Option<i64>,
    record: Option<&ImmutableRecord>,
) -> Option<Vec<Value>> {
    if table.primary_key_columns.is_empty() || table.get_rowid_alias_column().is_some() {
        return Some(vec![Value::from_i64(rowid?)]);
    }
    let record = record?;
    let mut remaining = MAX_KEY_BYTES;
    let mut key = Vec::new();
    for (name, _) in &table.primary_key_columns {
        let (logical, column) = table.get_column(name)?;
        let collation = key_collation(table, name, column);
        if collation != CollationSeq::BINARY {
            return None;
        }
        let value = record.get_value_opt(table.logical_to_physical_column(logical))?;
        let bytes = match value {
            ValueRef::Null => return None,
            ValueRef::Blob(b) => b.len(),
            ValueRef::Text(t) => t.as_str().len(),
            ValueRef::Numeric(_) => 8,
        };
        remaining = remaining.checked_sub(bytes + std::mem::size_of::<Value>())?;
        // A stored value and the corresponding SQL lookup may have different
        // storage classes, e.g. a numeric string in an integer key column.
        if matches!(
            (column.affinity(), value),
            (
                Affinity::Integer | Affinity::Numeric | Affinity::Real,
                ValueRef::Text(_)
            ) | (Affinity::Text, ValueRef::Numeric(_))
        ) {
            return None;
        }
        key.push(value.to_owned().ok()?);
    }
    Some(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialect::cannot_parse::DialectThatCannotParse;
    use crate::schema::{BTreeCharacteristics, ColDef, ColDefFlags, Type};
    use crate::sync::RwLock;

    #[derive(Debug)]
    struct DummyVirtualTable;

    impl crate::vtab::InternalVirtualTable for DummyVirtualTable {
        fn name(&self) -> String {
            "dup".to_string()
        }

        fn open(
            &self,
            _conn: Arc<crate::Connection>,
        ) -> crate::Result<Arc<RwLock<dyn crate::vtab::InternalVirtualTableCursor>>> {
            unreachable!("test virtual table is never queried")
        }

        fn best_index(
            &self,
            _constraints: &[turso_ext::ConstraintInfo],
            _order_by: &[turso_ext::OrderByInfo],
        ) -> std::result::Result<turso_ext::IndexInfo, turso_ext::ResultCode> {
            unreachable!("test virtual table is never queried")
        }

        fn columns(&self) -> Vec<crate::ast::ColumnDefinition> {
            vec![crate::vtab::column_definition("x", "INTEGER")]
        }

        fn superuser_only(&self) -> bool {
            false
        }
    }

    fn dummy_virtual_table() -> Arc<crate::vtab::VirtualTable> {
        let columns = [crate::vtab::column_definition("x", "INTEGER")];
        let table: Arc<RwLock<dyn crate::vtab::InternalVirtualTable>> =
            Arc::new(RwLock::new(DummyVirtualTable));
        Arc::new(
            crate::vtab::VirtualTable::new_internal(
                "dup".to_string(),
                &columns,
                turso_ext::VTabKind::TableValuedFunction,
                table,
                SqliteIdentRules::get(),
            )
            .unwrap(),
        )
    }

    fn schema_with_table(name: &str, ty_str: &str, ty: Type) -> Schema {
        let mut schema = Schema::new();
        schema.schema_version = 1;
        let mut coldef = ColDef::default();
        coldef.flags.insert(ColDefFlags::PrimaryKey);
        if ty == Type::Integer {
            coldef.flags.insert(ColDefFlags::RowIdAlias);
        }
        let column = Column::new(
            "k".to_string(),
            ty_str.to_string(),
            None,
            None,
            ty,
            None,
            coldef,
        );
        let table = BTreeTable::new(
            SqliteIdentRules::get(),
            2,
            name.to_string(),
            crate::alloc::vec![("k".to_string(), crate::ast::SortOrder::Asc)],
            crate::alloc::vec![column],
            BTreeCharacteristics::HAS_ROWID,
            crate::alloc::vec![],
            crate::alloc::vec![],
            crate::alloc::vec![],
            None,
        );
        schema
            .add_btree_table(crate::namespace::NamespaceId::ROOT, Arc::new(table))
            .unwrap();
        schema
    }

    #[test]
    fn registration_holds_schema_lock_until_registry_insertion() {
        let io: Arc<dyn crate::IO> = Arc::new(crate::MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(DialectThatCannotParse)).unwrap();
        db.replace_schema(Arc::new(schema_with_table("t", "TEXT", Type::Text)));

        let reached = Arc::new(std::sync::Barrier::new(2));
        let release = Arc::new(std::sync::Barrier::new(2));
        {
            let reached = reached.clone();
            let release = release.clone();
            db.subscriptions.set_registration_hook_for_test(move || {
                reached.wait();
                release.wait();
            });
        }
        let state_guard = db.subscriptions.state.lock();
        let waiting_db = db.clone();
        let registration = std::thread::spawn(move || {
            waiting_db.subscribe_changes(ChangeFilter::Row {
                table: "t".into(),
                primary_key: vec![Value::from_i64(5)],
            })
        });
        reached.wait();
        let held = !db.schema_lock_is_free_for_test();

        let replacement_db = db.clone();
        let replacement = std::thread::spawn(move || {
            replacement_db.replace_schema(Arc::new(schema_with_table(
                "t",
                "INTEGER",
                Type::Integer,
            )));
        });
        release.wait();
        drop(state_guard);
        let subscription = registration.join().unwrap().unwrap();
        replacement.join().unwrap();
        assert!(
            held,
            "registration must hold the schema lock while it waits for registry state"
        );

        assert!(
            subscription
                .listener
                .stale_row_filter
                .load(Ordering::Acquire),
            "the pending replacement must mark the registered row filter stale"
        );
        assert_eq!(
            subscription.listener.filter,
            ChangeFilter::Row {
                table: TableId::new(None, "t"),
                primary_key: vec![Value::build_text("5")],
            }
        );
    }

    #[test]
    fn registration_insertion_holds_schema_lock() {
        let io: Arc<dyn crate::IO> = Arc::new(crate::MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(DialectThatCannotParse)).unwrap();
        db.replace_schema(Arc::new(schema_with_table("t", "TEXT", Type::Text)));
        let hook_db = Arc::downgrade(&db);
        db.subscriptions
            .set_registration_inserted_hook_for_test(move || {
                let db = hook_db.upgrade().expect("database is alive");
                assert!(
                    !db.schema_lock_is_free_for_test(),
                    "registration must hold the schema lock when it inserts the listener"
                );
            });
        db.subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(5)],
        })
        .unwrap();
    }

    #[test]
    fn schema_replacement_holds_lock_through_listener_invalidation() {
        let io: Arc<dyn crate::IO> = Arc::new(crate::MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(DialectThatCannotParse)).unwrap();
        db.replace_schema(Arc::new(schema_with_table("t", "TEXT", Type::Text)));
        let subscription = db
            .subscribe_changes(ChangeFilter::Row {
                table: "t".into(),
                primary_key: vec![Value::from_i64(5)],
            })
            .unwrap();
        let hook_db = Arc::downgrade(&db);
        db.subscriptions.set_schema_changed_hook_for_test(move || {
            let db = hook_db.upgrade().expect("database is alive");
            assert!(
                !db.schema_lock_is_free_for_test(),
                "schema replacement must hold the schema lock through listener invalidation"
            );
        });
        db.replace_schema(Arc::new(schema_with_table("t", "INTEGER", Type::Integer)));
        assert!(subscription
            .listener
            .stale_row_filter
            .load(Ordering::Acquire));
    }

    #[test]
    fn failed_schema_mutation_keeps_schema_and_filters_exact() {
        let io: Arc<dyn crate::IO> = Arc::new(crate::MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(DialectThatCannotParse)).unwrap();
        db.replace_schema(Arc::new(schema_with_table("t", "TEXT", Type::Text)));
        let subscription = db
            .subscribe_changes(ChangeFilter::Row {
                table: "t".into(),
                primary_key: vec![Value::from_i64(5)],
            })
            .unwrap();

        let schema_before = db.clone_schema();
        let error = db
            .with_schema_mut::<()>(|schema| {
                schema.schema_version = 99;
                Err(crate::LimboError::Busy)
            })
            .unwrap_err();
        assert!(matches!(error, crate::LimboError::Busy));
        assert!(
            Arc::ptr_eq(&schema_before, &db.clone_schema()),
            "a failed mutation must leave the shared schema unchanged"
        );
        assert_eq!(db.clone_schema().schema_version, 1);
        assert!(!subscription
            .listener
            .stale_row_filter
            .load(Ordering::Acquire));

        db.register_virtual_table(dummy_virtual_table()).unwrap();
        assert!(
            subscription
                .listener
                .stale_row_filter
                .load(Ordering::Acquire),
            "a successful registration must invalidate existing row filters"
        );
        let fresh = db
            .subscribe_changes(ChangeFilter::Row {
                table: "t".into(),
                primary_key: vec![Value::from_i64(5)],
            })
            .unwrap();
        let schema_before_duplicate = db.clone_schema();
        assert!(
            db.register_virtual_table(dummy_virtual_table()).is_err(),
            "duplicate virtual table registration must fail"
        );
        assert!(
            Arc::ptr_eq(&schema_before_duplicate, &db.clone_schema()),
            "a duplicate registration must leave the shared schema unchanged"
        );
        assert!(!fresh.listener.stale_row_filter.load(Ordering::Acquire));
    }

    #[test]
    fn a_table_key_bound_collapses_to_all_and_stops_recording() {
        let table = TableId::new(None, "t");
        let mut batch = ChangeBatch::default();
        for i in 0..MAX_KEYS_PER_TABLE {
            assert!(batch.record(&table, Some(vec![Value::from_i64(i as i64)])));
        }
        assert!(!batch.record(&table, Some(vec![Value::from_i64(999)])));
        let ChangeBatch::Tables(tables) = &batch else {
            panic!("expected table batch");
        };
        assert_eq!(tables.get(&table), Some(&ChangedKeys::All));
        assert!(!batch.record(&table, Some(vec![Value::from_i64(1000)])));
        assert_eq!(batch, {
            let mut expected = ChangeBatch::default();
            expected.record(&table, None);
            expected
        });
    }

    #[test]
    fn a_table_count_bound_collapses_to_refresh() {
        let mut batch = ChangeBatch::default();
        for i in 0..MAX_TABLES {
            let table = TableId::new(None, format!("t{i}"));
            assert!(batch.record(&table, Some(vec![Value::from_i64(1)])));
        }
        let extra = TableId::new(None, "extra");
        assert!(!batch.record(&extra, Some(vec![Value::from_i64(1)])));
        assert_eq!(batch, ChangeBatch::Refresh);
    }

    #[test]
    fn inner_transaction_commit_keeps_the_outer_statement() {
        let pending = PendingChanges::default();
        let registry = Arc::new(ChangeRegistry::default());
        let outer = TransactionId::Mvcc(1);
        let inner = TransactionId::Mvcc(2);
        let table = TableId::new(None, "t");
        let key = vec![Value::from_i64(7)];

        pending.begin_statement(outer);
        assert!(pending.record(outer, 4, Some(&table), Some(key.clone())));
        pending.record_silent(inner);
        let TransactionId::Mvcc(inner_id) = inner else {
            unreachable!()
        };
        assert!(pending
            .take_for_mvcc_commit(inner_id, true, &registry)
            .is_none());

        // The outer statement still owns its captured key.
        pending.end_statement(false);
        let notification = pending
            .take_for_commit(outer, false, &registry)
            .expect("outer captured key");
        let Publication::Changes(changes) = notification.publication else {
            panic!("expected captured changes");
        };
        assert_eq!(changes.through, Some(4));

        let pending = PendingChanges::default();
        pending.begin_statement(outer);
        assert!(pending.record(outer, 4, Some(&table), Some(key)));
        pending.end_statement(true);
        assert!(pending.take_for_commit(outer, false, &registry).is_none());
    }

    #[test]
    fn silent_transaction_does_not_publish() {
        let pending = PendingChanges::default();
        let registry = Arc::new(ChangeRegistry::default());
        let tx = TransactionId::Mvcc(3);
        pending.begin_statement(tx);
        pending.record_silent(tx);
        pending.end_statement(false);
        assert!(pending.take_for_commit(tx, true, &registry).is_none());
    }
}
