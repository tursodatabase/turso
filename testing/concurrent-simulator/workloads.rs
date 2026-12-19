//! Workload definitions for the simulator.

use std::any::Any;

use rand::{Rng, seq::IndexedRandom};
use rand_chacha::ChaCha8Rng;
use sql_generation::{
    generation::{Arbitrary, GenerationContext, Opts},
    model::{
        query::{
            create_index::CreateIndex, delete::Delete, drop_index::DropIndex, insert::Insert,
            select::Select, update::Update,
        },
        table::Table,
    },
};

use crate::elle::{ELLE_LIST_APPEND_KEY_COUNT, ELLE_RW_REGISTER_KEY_COUNT, elle_key_name};
use crate::operations::{Operation, TxMode};
use crate::{FiberState, SimulatorState};

/// Context passed to workloads for generating operations.
/// Note: `rng` is passed separately to `Workload::generate` to avoid borrow conflicts
/// when calling `Arbitrary::arbitrary(rng, ctx)` which needs both `&mut rng` and `&ctx`.
pub struct WorkloadContext<'a> {
    pub(crate) fiber_state: &'a FiberState,
    pub(crate) sim_state: &'a SimulatorState,
    pub(crate) opts: &'a Opts,
    pub(crate) enable_mvcc: bool,
    /// Tables vec built from sim_state.tables for GenerationContext
    pub(crate) tables_vec: Vec<Table>,
}

impl GenerationContext for WorkloadContext<'_> {
    fn tables(&self) -> &Vec<Table> {
        &self.tables_vec
    }

    fn opts(&self) -> &Opts {
        self.opts
    }
}

/// A workload generates operations to be executed on a fiber.
/// Returns Some(Operation) if an operation was generated, None if this
/// workload couldn't be applied and another should be tried.
pub trait Workload: Any + Send + Sync {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation>;

    /// True for a read-only workload whose results a property examines. Swarm
    /// testing never turns such a workload off. A write workload, such as
    /// NextVal, can be off even if a property examines its results. Then the run
    /// does not use that feature, so there is nothing to examine.
    fn checks_results(&self) -> bool {
        false
    }

    /// The type name without its module path and `Workload` suffix, for example `Begin`.
    fn name(&self) -> &'static str {
        let path = std::any::type_name::<Self>();
        let name = path.rsplit_once("::").map_or(path, |(_, name)| name);
        name.strip_suffix("Workload").unwrap_or(name)
    }
}

// ============================================================================
// Default Workload Implementations
// ============================================================================

/// Begin a new transaction.
pub struct BeginWorkload;

impl Workload for BeginWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        let mode = if ctx.enable_mvcc {
            *[TxMode::Deferred, TxMode::Immediate, TxMode::Concurrent]
                .choose(rng)
                .expect("array is not empty")
        } else {
            TxMode::Default
        };
        Some(Operation::Begin { mode })
    }
}

/// Run PRAGMA integrity_check.
pub struct IntegrityCheckWorkload;

impl Workload for IntegrityCheckWorkload {
    fn generate(&self, ctx: &WorkloadContext, _rng: &mut ChaCha8Rng) -> Option<Operation> {
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        Some(Operation::IntegrityCheck)
    }

    fn checks_results(&self) -> bool {
        true
    }
}

/// Create a new simple key-value table and record its name in state.
pub struct CreateSimpleTableWorkload;

impl Workload for CreateSimpleTableWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // Only create tables outside of transactions
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        let table_name = format!("simple_kv_{}", rng.random_range(0..100000));
        Some(Operation::CreateSimpleTable { table_name })
    }
}

/// Execute a simple SELECT by key on a random simple table (point lookup).
pub struct SimpleSelectWorkload;

impl Workload for SimpleSelectWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.simple_tables.is_empty() {
            return None;
        }
        let table_name = match ctx.sim_state.simple_tables.pick(rng) {
            Some((name, _)) => name.clone(),
            None => return None,
        };

        // 70% chance to use a known inserted key if available
        let key = if rng.random_bool(0.7) {
            ctx.sim_state
                .simple_tables_keys
                .get(&table_name)
                .and_then(|keys| keys.pick(rng).cloned())
                .unwrap_or_else(|| format!("key_{}", rng.random_range(0..10000)))
        } else {
            format!("key_{}", rng.random_range(0..10000))
        };

        Some(Operation::SimpleSelect { table_name, key })
    }

    fn checks_results(&self) -> bool {
        true
    }
}

/// Execute a simple INSERT into a random simple table.
pub struct SimpleInsertWorkload;

impl Workload for SimpleInsertWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.simple_tables.is_empty() {
            return None;
        }
        let table_name = match ctx.sim_state.simple_tables.pick(rng) {
            Some((name, _)) => name.clone(),
            None => return None,
        };
        let key = format!("key_{}", rng.random_range(0..10000));
        let value_length = rng.random_range(10..16 * 1024);

        Some(Operation::SimpleInsert {
            table_name,
            key,
            value_length,
        })
    }
}

/// Execute a SELECT query (works in both Idle and InTx states).
pub struct SelectWorkload;

impl Workload for SelectWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let select = Select::arbitrary(rng, ctx);
        let sql = select.to_string();
        Some(Operation::Select { sql })
    }
}

const JSON_WORKLOAD_VARIANT_COUNT: usize = 6;

/// Exercise JSON text, JSONB, aggregate, and virtual-table functions.
pub struct JsonWorkload;

impl Workload for JsonWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let id = rng.random_range(0..1_000_000_i64);
        let first = rng.random_range(-1_000_000..=1_000_000_i64);
        let second = rng.random_range(-1_000_000..=1_000_000_i64);
        let third = rng.random_range(-1_000_000..=1_000_000_i64);
        let active = rng.random_bool(0.5);
        let payload = "x".repeat(rng.random_range(8..=512));
        let document = format!(
            r#"{{"id":{id},"meta":{{"active":{active},"label":"item_{id}","payload":"{payload}"}},"items":[{first},{second},{{"value":{third}}}],"nullable":null}}"#
        );
        let replacement = rng.random_range(-1_000_000..=1_000_000_i64);
        let patch = format!(r#"{{"patched":true,"revision":{replacement}}}"#);
        let variant = rng.random_range(0..JSON_WORKLOAD_VARIANT_COUNT);

        Some(Operation::Select {
            sql: json_workload_sql(variant, &document, &patch, replacement),
        })
    }
}

fn json_workload_sql(variant: usize, document: &str, patch: &str, replacement: i64) -> String {
    match variant {
        0 => format!(
            "WITH input(doc) AS (VALUES ('{document}')) \
             SELECT json(doc), \
                    json_extract(doc, '$.id'), \
                    json_extract(doc, '$.items[2].value'), \
                    json_type(doc, '$.meta.active'), \
                    json_array_length(doc, '$.items'), \
                    json_valid(doc), \
                    json_error_position(doc) \
             FROM input"
        ),
        1 => format!(
            "WITH input(doc) AS (VALUES ('{document}')) \
             SELECT json_set(doc, '$.meta.active', {}, '$.items[#]', {replacement}), \
                    json_insert(doc, '$.created', json_object('step', {replacement})), \
                    json_replace(doc, '$.meta.label', json_quote('label_{replacement}')), \
                    json_remove(doc, '$.nullable'), \
                    json_patch(doc, '{patch}'), \
                    json_pretty(doc) \
             FROM input",
            replacement & 1
        ),
        2 => format!(
            "WITH input(doc) AS (VALUES ('{document}')) \
             SELECT hex(jsonb(doc)), \
                    json(jsonb_extract(doc, '$.items')), \
                    json(jsonb_set(doc, '$.id', {replacement})), \
                    json(jsonb_insert(doc, '$.created', jsonb_object('step', {replacement}))), \
                    json(jsonb_replace(doc, '$.meta.label', jsonb_array('label', {replacement}))), \
                    json(jsonb_remove(doc, '$.nullable')), \
                    json(jsonb_patch(doc, '{patch}')) \
             FROM input"
        ),
        3 => format!(
            "SELECT json_array({replacement}, 'item_{replacement}', NULL), \
                    json_object('id', {replacement}, 'nested', json_array(1, 2, 3)), \
                    json(jsonb_array({replacement}, json(jsonb_object('active', true)))), \
                    json(jsonb_object('id', {replacement}, 'values', json(jsonb_array(1, 2, 3)))), \
                    json_quote('payload_{replacement}')"
        ),
        4 => format!(
            "WITH input(doc) AS (VALUES ('{document}')) \
             SELECT jt.fullkey, jt.type, jt.atom \
             FROM input, json_tree(input.doc) AS jt \
             WHERE jt.atom IS NOT NULL \
             UNION ALL \
             SELECT '$.items[' || je.key || ']', je.type, je.atom \
             FROM input, json_each(input.doc, '$.items') AS je \
             WHERE je.atom IS NOT NULL"
        ),
        5 => format!(
            "WITH input_rows(id, label) AS ( \
                 VALUES ({replacement}, 'a_{replacement}'), \
                        ({}, 'b_{replacement}'), \
                        ({}, 'c_{replacement}') \
             ) \
             SELECT json_group_array(json_object('id', id, 'label', label)), \
                    json_group_object(label, json_array(id, id + 1)), \
                    json(jsonb_group_array(jsonb_object('id', id, 'label', label))), \
                    json(jsonb_group_object(label, jsonb_array(id, id + 1))) \
             FROM input_rows",
            replacement + 1,
            replacement + 2
        ),
        _ => unreachable!("JSON workload variant is selected from a bounded range"),
    }
}

/// Execute an INSERT statement (works in both Idle and InTx states).
pub struct InsertWorkload;

impl Workload for InsertWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let insert = Insert::arbitrary(rng, ctx);
        let sql = insert.to_string();
        Some(Operation::Insert { sql })
    }
}

/// Execute an UPDATE statement (works in both Idle and InTx states).
pub struct UpdateWorkload;

impl Workload for UpdateWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let update = Update::arbitrary(rng, ctx);
        let sql = update.to_string();
        Some(Operation::Update { sql })
    }
}

/// Execute a DELETE statement (works in both Idle and InTx states).
pub struct DeleteWorkload;

impl Workload for DeleteWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let delete = Delete::arbitrary(rng, ctx);
        let sql = delete.to_string();
        Some(Operation::Delete { sql })
    }
}

/// Create a new index (works in both Idle and InTx states).
pub struct CreateIndexWorkload;

impl Workload for CreateIndexWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // DDL is not allowed inside concurrent transactions
        if *ctx.fiber_state == FiberState::InConcurrentTx {
            return None;
        }
        let create_index = CreateIndex::arbitrary(rng, ctx);
        let sql = create_index.to_string();
        Some(Operation::CreateIndex {
            sql,
            index_name: create_index.index_name.clone(),
            table_name: create_index.index.table_name.clone(),
        })
    }
}

/// Drop an existing index (works in both Idle and InTx states).
pub struct DropIndexWorkload;

impl Workload for DropIndexWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // DDL is not allowed inside concurrent transactions
        if *ctx.fiber_state == FiberState::InConcurrentTx {
            return None;
        }
        if ctx.sim_state.indexes.is_empty() {
            return None;
        }
        let (index_name, table_name) = match ctx.sim_state.indexes.pick(rng) {
            Some((idx_name, tbl_name)) => (idx_name.clone(), tbl_name.clone()),
            None => return None,
        };
        let drop_index = DropIndex {
            table_name,
            index_name: index_name.clone(),
        };
        let sql = drop_index.to_string();
        Some(Operation::DropIndex { sql, index_name })
    }
}

/// Run WAL checkpoint with a randomly selected mode.
pub struct WalCheckpointWorkload {
    pub allow_passive: bool,
}

impl Workload for WalCheckpointWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // Checkpoint should only run when not in a transaction
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        let modes: &[&str] = if self.allow_passive {
            &["PASSIVE"]
        } else {
            &["FULL", "RESTART", "TRUNCATE"]
        };
        let mode = modes.choose(rng).expect("array is not empty");
        Some(Operation::WalCheckpoint {
            mode: mode.to_string(),
        })
    }
}

/// Run the checkpoint mode that is valid for both WAL and MVCC.
pub struct TruncateCheckpointWorkload;

impl Workload for TruncateCheckpointWorkload {
    fn generate(&self, ctx: &WorkloadContext, _rng: &mut ChaCha8Rng) -> Option<Operation> {
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        Some(Operation::WalCheckpoint {
            mode: "TRUNCATE".to_string(),
        })
    }
}

/// Churn schema objects to force schema copy-on-write under allocation faults.
pub struct SchemaChurnWorkload;

impl Workload for SchemaChurnWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if *ctx.fiber_state == FiberState::InConcurrentTx {
            return None;
        }

        let table_id = rng.random_range(0..64);
        let index_id = rng.random_range(0..256);
        let sql = match rng.random_range(0..12) {
            0..=2 => schema_churn_create_table_sql(table_id),
            3..=4 => schema_churn_create_index_sql(table_id, index_id),
            5 => schema_churn_create_view_sql(table_id),
            6 => schema_churn_create_trigger_sql(table_id),
            7 => schema_churn_drop_index_sql(table_id, index_id),
            8 => schema_churn_drop_view_sql(table_id),
            9 => schema_churn_schema_read_sql(table_id),
            10 => existing_table_index_sql(&ctx.tables_vec, index_id, rng)
                .unwrap_or_else(|| schema_churn_create_table_sql(table_id)),
            _ => "SELECT name, sql FROM sqlite_schema WHERE name LIKE 'schema_clone_%' ORDER BY name LIMIT 8".to_string(),
        };
        Some(Operation::Execute { sql })
    }
}

fn schema_churn_table_name(table_id: u32) -> String {
    format!("schema_clone_t_{table_id}")
}

fn schema_churn_create_table_sql(table_id: u32) -> String {
    let table_name = schema_churn_table_name(table_id);
    format!(
        "CREATE TABLE IF NOT EXISTS {table_name} (\
         id INTEGER PRIMARY KEY, \
         k TEXT NOT NULL DEFAULT 'k', \
         v INTEGER NOT NULL DEFAULT 0, \
         payload BLOB, \
         CHECK (v >= 0), \
         UNIQUE (k, v))"
    )
}

fn schema_churn_create_index_sql(table_id: u32, index_id: u32) -> String {
    let table_name = schema_churn_table_name(table_id);
    format!(
        "CREATE INDEX IF NOT EXISTS schema_clone_idx_{table_id}_{index_id} \
         ON {table_name}(k, v) WHERE v >= 0"
    )
}

fn schema_churn_create_view_sql(table_id: u32) -> String {
    let table_name = schema_churn_table_name(table_id);
    format!(
        "CREATE VIEW IF NOT EXISTS schema_clone_v_{table_id} AS \
         SELECT id, k, v FROM {table_name} WHERE v >= 0"
    )
}

fn schema_churn_create_trigger_sql(table_id: u32) -> String {
    let table_name = schema_churn_table_name(table_id);
    format!(
        "CREATE TRIGGER IF NOT EXISTS schema_clone_tr_{table_id} \
         AFTER INSERT ON {table_name} \
         WHEN new.v > 100 \
         BEGIN \
             UPDATE {table_name} SET v = new.v WHERE id = new.id; \
         END"
    )
}

fn schema_churn_drop_index_sql(table_id: u32, index_id: u32) -> String {
    format!("DROP INDEX IF EXISTS schema_clone_idx_{table_id}_{index_id}")
}

fn schema_churn_drop_view_sql(table_id: u32) -> String {
    format!("DROP VIEW IF EXISTS schema_clone_v_{table_id}")
}

fn schema_churn_schema_read_sql(table_id: u32) -> String {
    let table_name = schema_churn_table_name(table_id);
    format!("PRAGMA table_info('{table_name}')")
}

fn existing_table_index_sql(
    tables: &[Table],
    index_id: u32,
    rng: &mut ChaCha8Rng,
) -> Option<String> {
    let table = tables.choose(rng)?;
    let column = table.columns.choose(rng)?;
    Some(format!(
        "CREATE INDEX IF NOT EXISTS schema_clone_existing_idx_{}_{} ON {}({})",
        table.name, index_id, table.name, column.name
    ))
}

/// Commit the current transaction.
pub struct CommitWorkload;

impl Workload for CommitWorkload {
    fn generate(&self, ctx: &WorkloadContext, _rng: &mut ChaCha8Rng) -> Option<Operation> {
        if !ctx.fiber_state.is_in_tx() {
            return None;
        }
        Some(Operation::Commit)
    }
}

/// Rollback the current transaction.
pub struct RollbackWorkload;

impl Workload for RollbackWorkload {
    fn generate(&self, ctx: &WorkloadContext, _rng: &mut ChaCha8Rng) -> Option<Operation> {
        if !ctx.fiber_state.is_in_tx() {
            return None;
        }
        Some(Operation::Rollback)
    }
}

// ============================================================================
// Elle Workloads for Consistency Checking
// ============================================================================

/// Create Elle list table for consistency checking.
pub struct CreateElleTableWorkload;

impl Workload for CreateElleTableWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // Only create tables outside of transactions
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        let table_name = format!("elle_lists_{}", rng.random_range(0..100));
        Some(Operation::CreateElleTable { table_name })
    }
}

/// Append to a random key in an Elle table.
pub struct ElleAppendWorkload {
    /// Counter for generating unique append values
    value_counter: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl ElleAppendWorkload {
    pub fn new() -> Self {
        Self {
            value_counter: std::sync::Arc::new(std::sync::atomic::AtomicI64::new(1)),
        }
    }

    /// Create with a shared counter (for coordinating with chaotic Elle workloads).
    pub fn with_counter(counter: std::sync::Arc<std::sync::atomic::AtomicI64>) -> Self {
        Self {
            value_counter: counter,
        }
    }
}

impl Default for ElleAppendWorkload {
    fn default() -> Self {
        Self::new()
    }
}

impl Workload for ElleAppendWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.elle_tables.is_empty() {
            return None;
        }
        let table_name = ctx.sim_state.elle_tables.pick(rng)?.0.clone();
        let key = elle_key_name(rng.random_range(0..ELLE_LIST_APPEND_KEY_COUNT));
        let value = self
            .value_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        Some(Operation::ElleAppend {
            table_name,
            key,
            value,
        })
    }
}

/// Read a random key from an Elle table.
pub struct ElleReadWorkload;

impl Workload for ElleReadWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.elle_tables.is_empty() {
            return None;
        }
        let table_name = ctx.sim_state.elle_tables.pick(rng)?.0.clone();
        let key = elle_key_name(rng.random_range(0..ELLE_LIST_APPEND_KEY_COUNT));

        Some(Operation::ElleRead { table_name, key })
    }
}

// ============================================================================
// Elle Rw-Register Workloads for Consistency Checking
// ============================================================================

/// Write a single value to a random key in an Elle rw-register table.
pub struct ElleRwWriteWorkload {
    /// Counter for generating unique write values
    value_counter: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl ElleRwWriteWorkload {
    /// Create with a shared counter (for coordinating with chaotic Elle workloads).
    pub fn with_counter(counter: std::sync::Arc<std::sync::atomic::AtomicI64>) -> Self {
        Self {
            value_counter: counter,
        }
    }
}

impl Workload for ElleRwWriteWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.elle_tables.is_empty() {
            return None;
        }
        let table_name = ctx.sim_state.elle_tables.pick(rng)?.0.clone();
        let key = elle_key_name(rng.random_range(0..ELLE_RW_REGISTER_KEY_COUNT));
        let value = self
            .value_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        Some(Operation::ElleRwWrite {
            table_name,
            key,
            value,
        })
    }
}

/// Read a random key from an Elle rw-register table.
pub struct ElleRwReadWorkload;

impl Workload for ElleRwReadWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.elle_tables.is_empty() {
            return None;
        }
        let table_name = ctx.sim_state.elle_tables.pick(rng)?.0.clone();
        let key = elle_key_name(rng.random_range(0..ELLE_RW_REGISTER_KEY_COUNT));

        Some(Operation::ElleRwRead { table_name, key })
    }
}

// ============================================================================
// Sequence Workloads
// ============================================================================

/// Create a new sequence with random parameters including min/max/cycle.
pub struct CreateSequenceWorkload;

impl Workload for CreateSequenceWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // DDL only outside transactions
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        let seq_name = format!("seq_{}", rng.random_range(0..100000u32));
        let increments: [i64; 6] = [1, 2, 3, 5, -1, -2];
        let increment = increments[rng.random_range(0..increments.len())];

        // Randomly choose between unbounded, bounded+cycle, and bounded+no-cycle
        let arm = rng.random_range(0..4u32);
        let (start, min_value, max_value, cycle) = if arm == 0 {
            // Bounded sequence with cycle — small range to stress wrap-around
            let range_size = rng.random_range(5..20i64);
            if increment > 0 {
                let min = 1;
                let max = min + range_size * increment.abs();
                (min, min, max, true)
            } else {
                let max = -1;
                let min = max - range_size * increment.abs();
                (max, min, max, true)
            }
        } else if arm == 1 {
            // Bounded sequence without cycle — small range to stress overflow errors
            let range_size = rng.random_range(5..15i64);
            if increment > 0 {
                let min = 1;
                let max = min + range_size * increment.abs();
                (min, min, max, false)
            } else {
                let max = -1;
                let min = max - range_size * increment.abs();
                (max, min, max, false)
            }
        } else {
            // Unbounded (large range, no cycle)
            if increment > 0 {
                (increment, 1, i64::MAX, false)
            } else {
                (increment, i64::MIN + 1, -1, false)
            }
        };

        Some(Operation::CreateSequence {
            seq_name,
            start,
            increment,
            min_value,
            max_value,
            cycle,
        })
    }
}

/// Call currval() on a random existing sequence.
pub struct CurrValWorkload;

impl Workload for CurrValWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.sequences.is_empty() {
            return None;
        }
        let seq_name = ctx.sim_state.sequences.pick(rng)?.0.clone();
        Some(Operation::CurrVal { seq_name })
    }

    fn checks_results(&self) -> bool {
        true
    }
}

/// Call nextval() on a random existing sequence.
pub struct NextValWorkload;

impl Workload for NextValWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.sequences.is_empty() {
            return None;
        }
        let seq_name = ctx.sim_state.sequences.pick(rng)?.0.clone();
        Some(Operation::NextVal { seq_name })
    }
}

/// Call setval() on a random existing sequence with a random in-bounds value.
pub struct SetValWorkload;

impl Workload for SetValWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.sequences.is_empty() {
            return None;
        }
        let (seq_name, params) = ctx.sim_state.sequences.pick(rng)?;
        let seq_name = seq_name.clone();
        // Pick a value within the sequence's bounds
        let value = rng.random_range(params.min_value..=params.max_value);
        // Align to the increment grid
        let aligned = params.start + ((value - params.start) / params.increment) * params.increment;
        let aligned = aligned.clamp(params.min_value, params.max_value);
        let is_called = rng.random_range(0..2u32) == 0;
        Some(Operation::SetVal {
            seq_name,
            value: aligned,
            is_called,
        })
    }
}

/// Drop a random existing sequence.
pub struct DropSequenceWorkload;

impl Workload for DropSequenceWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // DDL only outside transactions
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        if ctx.sim_state.sequences.is_empty() {
            return None;
        }
        let seq_name = ctx.sim_state.sequences.pick(rng)?.0.clone();
        Some(Operation::DropSequence { seq_name })
    }
}

/// Create a table with a column that defaults to nextval() of an existing sequence.
pub struct CreateTableWithSeqDefaultWorkload;

impl Workload for CreateTableWithSeqDefaultWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if *ctx.fiber_state != FiberState::Idle {
            return None;
        }
        if ctx.sim_state.sequences.is_empty() {
            return None;
        }
        let seq_name = ctx.sim_state.sequences.pick(rng)?.0.clone();
        let table_name = format!("seq_tbl_{}", rng.random_range(0..100000u32));
        Some(Operation::CreateTableWithSeqDefault {
            table_name,
            seq_name,
        })
    }
}

/// Insert a row into a table that has a sequence-backed DEFAULT column.
pub struct InsertSeqDefaultWorkload;

impl Workload for InsertSeqDefaultWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        if ctx.sim_state.seq_default_tables.is_empty() {
            return None;
        }
        let table_name = ctx.sim_state.seq_default_tables.pick(rng)?.0.clone();
        Some(Operation::InsertSeqDefault { table_name })
    }
}

/// Insert a row into the AUTOINCREMENT table with a NULL rowid and
/// RETURNING id, so the `AutoincWatermarkMonotonicity` property can
/// observe the engine-assigned rowid.
pub struct AutoincInsertWorkload;

impl Workload for AutoincInsertWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let payload = format!("p{}", rng.random_range(0..1_000_000u32));
        Some(Operation::AutoincInsert { payload })
    }
}

/// Move an existing rowid in the AUTOINCREMENT table to a strictly
/// higher value. This is the historical bug class — the engine must
/// bump `sqlite_sequence.seq` so the next NULL-rowid insert in any
/// fiber returns something above the relocated id.
///
/// The chosen `new_id` is drawn from a wide range so most attempts move
/// the row past whatever the current watermark is; `old_id` is drawn
/// from a small range so it has a reasonable chance of matching some
/// recently-inserted row (early inserts use small ids). If the WHERE
/// matches zero rows the engine treats the UPDATE as a no-op and the
/// property check is satisfied trivially.
pub struct AutoincUpdateRowidWorkload;

impl Workload for AutoincUpdateRowidWorkload {
    fn generate(&self, ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        // Only generate inside an explicit tx OR outside any tx: any
        // active tx mode is fine for UPDATE, and the workload should not
        // be skipped on either.
        let _ = ctx;
        let old_id = rng.random_range(1..1_000i64);
        // Bias high so new_id is almost always above the current
        // watermark (early-run watermark is small).
        let new_id = rng.random_range(10_000..1_000_000_000i64);
        Some(Operation::AutoincUpdateRowid { old_id, new_id })
    }
}

/// Delete a row from the AUTOINCREMENT table by id. Mostly there to
/// keep the table from being a strict-monotone-growth-only workload
/// (delete-then-insert exercises the watermark-vs-btree-max interplay).
pub struct AutoincDeleteWorkload;

impl Workload for AutoincDeleteWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let id = rng.random_range(1..10_000i64);
        Some(Operation::AutoincDelete { id })
    }
}

// ============================================================================
// FTS Workloads
// ============================================================================

/// Only FTS workloads change this table.
/// Other workloads use the generated tables.
pub(crate) const FTS_SIM_TABLE: &str = "fts_docs";
pub(crate) const FTS_SIM_INDEX: &str = "fts_docs_fts";

/// SQL statements that create the FTS table and its index.
pub fn fts_sim_schema() -> Vec<(String, String)> {
    vec![
        (
            FTS_SIM_TABLE.to_string(),
            format!(
                "CREATE TABLE IF NOT EXISTS {FTS_SIM_TABLE} (id INTEGER PRIMARY KEY, body TEXT)"
            ),
        ),
        (
            FTS_SIM_INDEX.to_string(),
            format!(
                "CREATE INDEX IF NOT EXISTS {FTS_SIM_INDEX} ON {FTS_SIM_TABLE} USING fts(body)"
            ),
        ),
    ]
}

/// Fixed test words let the table scan match whole words with LIKE.
/// Documents share words because the list is short.
pub(crate) const FTS_SIM_WORDS: &[&str] = &[
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
];

/// A small range of row IDs makes connections change the same rows.
const FTS_SIM_MAX_ID: i64 = 400;

fn fts_sim_body(rng: &mut ChaCha8Rng) -> String {
    let count = rng.random_range(1..=4);
    FTS_SIM_WORDS
        .choose_multiple(rng, count)
        .copied()
        .collect::<Vec<_>>()
        .join(" ")
}

fn fts_sim_id(rng: &mut ChaCha8Rng) -> i64 {
    rng.random_range(0..FTS_SIM_MAX_ID)
}

/// Insert or replace one document in the table with the FTS index.
pub struct FtsInsertWorkload;

impl Workload for FtsInsertWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let id = fts_sim_id(rng);
        let body = fts_sim_body(rng);
        Some(Operation::Execute {
            sql: format!(
                "INSERT OR REPLACE INTO {FTS_SIM_TABLE}(id, body) VALUES ({id}, '{body}')"
            ),
        })
    }
}

/// Update one document and its FTS index entries.
pub struct FtsUpdateWorkload;

impl Workload for FtsUpdateWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let id = fts_sim_id(rng);
        let body = fts_sim_body(rng);
        Some(Operation::Execute {
            sql: format!("UPDATE {FTS_SIM_TABLE} SET body = '{body}' WHERE id = {id}"),
        })
    }
}

/// Delete one document and its FTS index entries.
pub struct FtsDeleteWorkload;

impl Workload for FtsDeleteWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let id = fts_sim_id(rng);
        Some(Operation::Execute {
            sql: format!("DELETE FROM {FTS_SIM_TABLE} WHERE id = {id}"),
        })
    }
}

/// Request a merge of the FTS index parts visible to this connection.
pub struct FtsOptimizeWorkload;

impl Workload for FtsOptimizeWorkload {
    fn generate(&self, _ctx: &WorkloadContext, _rng: &mut ChaCha8Rng) -> Option<Operation> {
        Some(Operation::Execute {
            sql: format!("OPTIMIZE INDEX {FTS_SIM_INDEX}"),
        })
    }
}

/// Compare FTS results with a table scan using [`Operation::CompareFtsResults`].
pub struct FtsMatchWorkload;

impl Workload for FtsMatchWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let word = FTS_SIM_WORDS.choose(rng).expect("test words are not empty");
        Some(Operation::CompareFtsResults {
            word: word.to_string(),
        })
    }

    fn checks_results(&self) -> bool {
        true
    }
}

const UPSERT_SIM_TABLE: &str = "upsert_unique_sim";

pub fn upsert_sim_schema() -> Vec<(String, String)> {
    vec![(
        UPSERT_SIM_TABLE.to_string(),
        format!(
            "CREATE TABLE IF NOT EXISTS {UPSERT_SIM_TABLE} (id INTEGER PRIMARY KEY, v TEXT UNIQUE)"
        ),
    )]
}

/// Insert or update rows in `UPSERT_SIM_TABLE` via `ON CONFLICT(v) DO UPDATE SET id = excluded.id`.
/// Each slot `s` in `0..16` only uses rowids congruent to `s (mod 16)` so `id` can move both
/// upward and downward across checkpoints without colliding with another slot's primary key.
pub struct UpsertRowidWorkload;

impl Workload for UpsertRowidWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let slot = rng.random_range(0..16_i64);
        let bucket = rng.random_range(0..10_000_i64);
        let id = bucket * 16 + slot;
        let sql = format!(
            "INSERT INTO {UPSERT_SIM_TABLE} VALUES ({id}, 'k_{slot}') \
             ON CONFLICT(v) DO UPDATE SET id = excluded.id"
        );
        Some(Operation::Execute { sql })
    }
}

pub(crate) const SCAN_SIM_TABLE: &str = "scan_sim";
pub(crate) const SCAN_SIM_INDEX: &str = "scan_sim_k";

/// A row of `SCAN_SIM_TABLE` with ID `id` has `u = id + SCAN_SIM_UNIQUE_OFFSET`. So the
/// UNIQUE index on `u` names one row for each ID, and an INSERT OR REPLACE never deletes a
/// row with a different ID through it.
pub(crate) const SCAN_SIM_UNIQUE_OFFSET: i64 = 1_000_000;

/// A small range of IDs and keys makes connections change the same rows and index entries.
const SCAN_SIM_MAX_ID: i64 = 300;
const SCAN_SIM_MAX_KEY: i64 = 40;

pub fn scan_sim_schema() -> Vec<(String, String)> {
    vec![
        (
            SCAN_SIM_TABLE.to_string(),
            format!(
                "CREATE TABLE IF NOT EXISTS {SCAN_SIM_TABLE} \
                 (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, u INTEGER UNIQUE)"
            ),
        ),
        (
            SCAN_SIM_INDEX.to_string(),
            format!("CREATE INDEX IF NOT EXISTS {SCAN_SIM_INDEX} ON {SCAN_SIM_TABLE}(k)"),
        ),
    ]
}

fn scan_sim_key_range(rng: &mut ChaCha8Rng) -> (i64, i64) {
    let lo = rng.random_range(-1..SCAN_SIM_MAX_KEY);
    let hi = lo + rng.random_range(0..=SCAN_SIM_MAX_KEY / 2);
    (lo, hi)
}

/// Write rows of `SCAN_SIM_TABLE`. Some writes read the table or its index in the same
/// statement: an UPDATE that changes the index key that it scans, an UPDATE with a
/// subquery that reads the rows that the statement writes, and a DELETE of a key range.
pub struct ScanSimWriteWorkload;

impl Workload for ScanSimWriteWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let (lo, hi) = scan_sim_key_range(rng);
        let operation = match rng.random_range(0..10) {
            0..=4 => {
                let id = rng.random_range(0..SCAN_SIM_MAX_ID);
                let k = if rng.random_bool(0.05) {
                    "NULL".to_string()
                } else {
                    rng.random_range(0..SCAN_SIM_MAX_KEY).to_string()
                };
                let v = rng.random_range(0..1000);
                let u = id + SCAN_SIM_UNIQUE_OFFSET;
                Operation::Execute {
                    sql: format!(
                        "INSERT OR REPLACE INTO {SCAN_SIM_TABLE} VALUES ({id}, {k}, {v}, {u})"
                    ),
                }
            }
            5..=6 => {
                let delta = *[-3, -1, 1, 2].choose(rng).expect("deltas are not empty");
                Operation::WriteScanSim {
                    sql: format!(
                        "UPDATE {SCAN_SIM_TABLE} SET k = k + {delta} \
                         WHERE k BETWEEN {lo} AND {hi} RETURNING id"
                    ),
                }
            }
            7..=8 => {
                let first = rng.random_range(0..SCAN_SIM_MAX_ID);
                let last = first + rng.random_range(0..SCAN_SIM_MAX_ID / 4);
                Operation::WriteScanSim {
                    sql: format!(
                        "UPDATE {SCAN_SIM_TABLE} SET v = \
                         (SELECT count(*) FROM {SCAN_SIM_TABLE} AS b WHERE b.k = {SCAN_SIM_TABLE}.k) \
                         WHERE id BETWEEN {first} AND {last} RETURNING id"
                    ),
                }
            }
            _ => Operation::WriteScanSim {
                sql: format!(
                    "DELETE FROM {SCAN_SIM_TABLE} WHERE k BETWEEN {lo} AND {lo} + 1 RETURNING id"
                ),
            },
        };
        Some(operation)
    }
}

/// Compare the rows of `SCAN_SIM_TABLE` that several access paths return, using
/// [`Operation::CompareScans`].
pub struct ScanSimCompareWorkload;

impl Workload for ScanSimCompareWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let (lo, hi) = scan_sim_key_range(rng);
        Some(Operation::CompareScans { lo, hi })
    }

    fn checks_results(&self) -> bool {
        true
    }
}

pub(crate) const REPLACE_SIM_TABLE: &str = "replace_sim";
pub(crate) const REPLACE_SIM_KEY_INDEX: &str = "replace_sim_k";
pub(crate) const REPLACE_SIM_VALUE_INDEX: &str = "replace_sim_v";
const REPLACE_SIM_LOG: &str = "replace_sim_log";

/// A small range of IDs and keys makes REPLACE delete the rows that other connections write.
const REPLACE_SIM_MAX_ID: i64 = 32;
const REPLACE_SIM_MAX_KEY: i64 = 32;

/// `REPLACE_SIM_TABLE` has a UNIQUE index on `k`. An UPDATE OR REPLACE that gives a row
/// the key of another row deletes that other row. With PRAGMA recursive_triggers ON,
/// the delete fires the DELETE triggers of the table while the cursor of the UPDATE is
/// pinned, as SQLite's OP_CursorLock pins it. The triggers write another table, so the
/// pin does not make them fail, and their writes can yield while the cursor is pinned.
pub fn replace_sim_schema() -> Vec<(String, String)> {
    let table = REPLACE_SIM_TABLE;
    let log = REPLACE_SIM_LOG;
    vec![
        (
            table.to_string(),
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)"
            ),
        ),
        (
            REPLACE_SIM_KEY_INDEX.to_string(),
            format!("CREATE UNIQUE INDEX IF NOT EXISTS {REPLACE_SIM_KEY_INDEX} ON {table}(k)"),
        ),
        (
            REPLACE_SIM_VALUE_INDEX.to_string(),
            format!("CREATE INDEX IF NOT EXISTS {REPLACE_SIM_VALUE_INDEX} ON {table}(v)"),
        ),
        (
            log.to_string(),
            format!("CREATE TABLE IF NOT EXISTS {log} (id INTEGER, k INTEGER, phase TEXT)"),
        ),
        (
            format!("{table}_before_delete"),
            format!(
                "CREATE TRIGGER IF NOT EXISTS {table}_before_delete BEFORE DELETE ON {table} \
                 BEGIN INSERT INTO {log} VALUES (old.id, old.k, 'before'); END"
            ),
        ),
        (
            format!("{table}_after_delete"),
            format!(
                "CREATE TRIGGER IF NOT EXISTS {table}_after_delete AFTER DELETE ON {table} \
                 BEGIN \
                     INSERT INTO {log} VALUES (old.id, old.k, 'after'); \
                     DELETE FROM {log} WHERE rowid <= (SELECT max(rowid) FROM {log}) - 64; \
                 END"
            ),
        ),
    ]
}

/// Write `REPLACE_SIM_TABLE` with REPLACE and DELETE. Each connection starts with PRAGMA
/// recursive_triggers ON, so that REPLACE fires the DELETE triggers of the table (see
/// [replace_sim_schema]). The workload sometimes turns the pragma off on its connection,
/// so that REPLACE also runs without the triggers, and turns it on again more often.
/// An UPDATE that shifts the keys of a range of rows gives many key conflicts: REPLACE
/// deletes rows, and pins the cursor, while the UPDATE scans the table. `k` and `v` are
/// never NULL or negative.
pub struct ReplaceSimWriteWorkload;

impl Workload for ReplaceSimWriteWorkload {
    fn generate(&self, _ctx: &WorkloadContext, rng: &mut ChaCha8Rng) -> Option<Operation> {
        let table = REPLACE_SIM_TABLE;
        let id = rng.random_range(0..REPLACE_SIM_MAX_ID);
        let k = rng.random_range(0..REPLACE_SIM_MAX_KEY);
        let v = rng.random_range(0..1000);
        let sql = match rng.random_range(0..10) {
            0 => {
                let on = if rng.random_bool(0.75) { "ON" } else { "OFF" };
                format!("PRAGMA recursive_triggers = {on}")
            }
            1..=2 => format!("UPDATE OR REPLACE {table} SET k = {k}, v = {v} WHERE id = {id}"),
            3..=5 => {
                let shift = rng.random_range(1..REPLACE_SIM_MAX_KEY);
                format!(
                    "UPDATE OR REPLACE {table} SET k = (k + {shift}) % {REPLACE_SIM_MAX_KEY}, \
                     v = {v} WHERE id >= {id}"
                )
            }
            6..=8 => format!("INSERT OR REPLACE INTO {table} VALUES ({id}, {k}, {v})"),
            _ => format!("DELETE FROM {table} WHERE id = {id}"),
        };
        Some(Operation::Execute { sql })
    }
}

/// Compare the rows of `REPLACE_SIM_TABLE` that a table scan and its two indexes return,
/// with [`Operation::CompareReplaceSim`].
pub struct ReplaceSimCompareWorkload;

impl Workload for ReplaceSimCompareWorkload {
    fn generate(&self, _ctx: &WorkloadContext, _rng: &mut ChaCha8Rng) -> Option<Operation> {
        Some(Operation::CompareReplaceSim)
    }

    fn checks_results(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use turso_core::SessionRole;

    use rand::SeedableRng;
    use sql_generation::{
        generation::Opts,
        model::table::{Column, ColumnType, Table},
    };
    use turso_core::{ConnectOpts, Database, MemoryIO};
    use turso_sqlite::SqliteDialect;

    use super::*;

    #[test]
    fn schema_churn_create_table_uses_schema_features() {
        let sql = schema_churn_create_table_sql(7);

        assert!(sql.contains("schema_clone_t_7"));
        assert!(sql.contains("UNIQUE"));
        assert!(sql.contains("CHECK"));
    }

    #[test]
    fn schema_churn_skips_concurrent_transactions() {
        let table = Table {
            name: "table_0".to_string(),
            columns: vec![Column {
                name: "id".to_string(),
                column_type: ColumnType::Integer,
                constraints: vec![],
            }],
            rows: vec![],
            indexes: vec![],
        };
        let state = SimulatorState::new(vec![table.clone()], vec![]);
        let opts = Opts::default();
        let tables_vec = vec![table];
        let ctx = WorkloadContext {
            fiber_state: &FiberState::InConcurrentTx,
            sim_state: &state,
            opts: &opts,
            enable_mvcc: true,
            tables_vec,
        };
        let mut rng = ChaCha8Rng::seed_from_u64(1);

        assert!(SchemaChurnWorkload.generate(&ctx, &mut rng).is_none());
    }

    #[test]
    fn existing_table_index_targets_generated_schema() {
        let table = Table {
            name: "table_0".to_string(),
            columns: vec![Column {
                name: "col_0".to_string(),
                column_type: ColumnType::Integer,
                constraints: vec![],
            }],
            rows: vec![],
            indexes: vec![],
        };
        let mut rng = ChaCha8Rng::seed_from_u64(1);

        let sql = existing_table_index_sql(&[table], 9, &mut rng).unwrap();

        assert_eq!(
            sql,
            "CREATE INDEX IF NOT EXISTS schema_clone_existing_idx_table_0_9 ON table_0(col_0)"
        );
    }

    #[test]
    fn json_workload_variants_cover_json_function_families() {
        let document =
            r#"{"id":1,"meta":{"active":true},"items":[1,2,{"value":3}],"nullable":null}"#;
        let patch = r#"{"patched":true}"#;
        let sql = (0..JSON_WORKLOAD_VARIANT_COUNT)
            .map(|variant| json_workload_sql(variant, document, patch, 7))
            .collect::<Vec<_>>()
            .join("\n");

        for function in [
            "json_extract(",
            "json_set(",
            "jsonb(",
            "jsonb_set(",
            "json_tree(",
            "json_each(",
            "json_group_array(",
            "jsonb_group_object(",
        ] {
            assert!(sql.contains(function), "missing {function}");
        }
    }

    #[test]
    fn json_workload_variants_execute() {
        let io = Arc::new(MemoryIO::new());
        let database = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let connection = database
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let document =
            r#"{"id":1,"meta":{"active":true},"items":[1,2,{"value":3}],"nullable":null}"#;
        let patch = r#"{"patched":true}"#;

        for variant in 0..JSON_WORKLOAD_VARIANT_COUNT {
            let sql = json_workload_sql(variant, document, patch, 7);
            connection
                .execute(&sql)
                .unwrap_or_else(|error| panic!("JSON workload variant {variant} failed: {error}"));
        }
    }

    #[test]
    fn json_workload_generates_select_operations() {
        let state = SimulatorState::new(vec![], vec![]);
        let opts = Opts::default();
        let ctx = WorkloadContext {
            fiber_state: &FiberState::Idle,
            sim_state: &state,
            opts: &opts,
            enable_mvcc: false,
            tables_vec: vec![],
        };
        let mut rng = ChaCha8Rng::seed_from_u64(1);

        let operation = JsonWorkload.generate(&ctx, &mut rng).unwrap();

        assert!(matches!(operation, Operation::Select { ref sql } if sql.contains("json")));
    }
}
