//! Operations that can be executed on the database.

use rand_chacha::ChaCha8Rng;
use turso_core::{LimboError, Value};

use crate::{SamplesContainer, SequenceParams, SimulatorFiber, SimulatorState, Stats};

/// Maximum number of keys to remember per table
const MAX_SAMPLE_KEYS_PER_TABLE: usize = 1000;

/// State of a simulator fiber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FiberState {
    Idle,
    InTx,
    InConcurrentTx,
}

impl FiberState {
    pub(crate) fn is_in_tx(self) -> bool {
        matches!(self, FiberState::InTx | FiberState::InConcurrentTx)
    }
}

/// Transaction begin mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxMode {
    Default,
    Deferred,
    Immediate,
    Concurrent,
}

impl TxMode {
    fn as_sql(self) -> &'static str {
        match self {
            TxMode::Default => "BEGIN",
            TxMode::Deferred => "BEGIN DEFERRED",
            TxMode::Immediate => "BEGIN IMMEDIATE",
            TxMode::Concurrent => "BEGIN CONCURRENT",
        }
    }

    pub(crate) fn is_deferred(self) -> bool {
        matches!(self, TxMode::Default | TxMode::Deferred)
    }
}

/// How [`Operation::CheckForeignKeys`] looks for child rows without a parent
/// row.
#[derive(Debug, Clone, Copy)]
pub enum ForeignKeyCheck {
    /// `PRAGMA foreign_key_check`.
    Pragma,
    /// A query that looks up the parent keys of each child row.
    ParentLookup,
}

/// An operation that can be executed on the database.
/// Operations are produced by workloads and contain all data needed for execution.
#[derive(Debug, Clone)]
pub enum Operation {
    /// Begin a transaction
    Begin { mode: TxMode },
    /// Commit current transaction
    Commit,
    /// Rollback current transaction
    Rollback,
    /// Create a savepoint within the current transaction
    Savepoint { name: String },
    /// Roll back to a savepoint without leaving the outer transaction
    RollbackToSavepoint { name: String },
    /// Release a savepoint without leaving the outer transaction
    ReleaseSavepoint { name: String },
    /// Run PRAGMA integrity_check
    IntegrityCheck,
    /// Execute a statement that does not need workload-specific state tracking.
    Execute { sql: String },
    /// Run WAL checkpoint with specified mode
    WalCheckpoint { mode: String },
    /// Create a simple key-value table
    CreateSimpleTable { table_name: String },
    /// Select from a simple table by key
    SimpleSelect { table_name: String, key: String },
    /// Insert into a simple table
    SimpleInsert {
        table_name: String,
        key: String,
        value_length: usize,
    },
    /// Generic SELECT query
    Select { sql: String },
    /// Generic INSERT query
    Insert { sql: String },
    /// Generic UPDATE query
    Update { sql: String },
    /// Generic DELETE query
    Delete { sql: String },
    /// Create an index
    CreateIndex {
        sql: String,
        index_name: String,
        table_name: String,
    },
    /// Drop an index
    DropIndex { sql: String, index_name: String },
    /// Create Elle list table for consistency checking
    CreateElleTable { table_name: String },
    /// Append value to an Elle list key
    ElleAppend {
        table_name: String,
        key: String,
        value: i64,
    },
    /// Read an Elle list by key
    ElleRead { table_name: String, key: String },
    /// Write a single value to an Elle rw-register key
    ElleRwWrite {
        table_name: String,
        key: String,
        value: i64,
    },
    /// Read a single value from an Elle rw-register key
    ElleRwRead { table_name: String, key: String },
    /// Create a sequence with specified parameters
    CreateSequence {
        seq_name: String,
        start: i64,
        increment: i64,
        min_value: i64,
        max_value: i64,
        cycle: bool,
    },
    /// Call nextval('seq_name') — returns an integer
    NextVal { seq_name: String },
    /// Call setval('seq_name', value, is_called)
    SetVal {
        seq_name: String,
        value: i64,
        is_called: bool,
    },
    /// Call currval('seq_name') — returns the last value from nextval in this session
    CurrVal { seq_name: String },
    /// Drop a sequence
    DropSequence { seq_name: String },
    /// Create a table with a column that defaults to nextval() of an existing sequence
    CreateTableWithSeqDefault {
        table_name: String,
        seq_name: String,
    },
    /// Insert a row into a table that has a sequence-backed DEFAULT column
    InsertSeqDefault { table_name: String },
    /// Insert a row into the AUTOINCREMENT table with NULL rowid.
    /// RETURNING id gives the engine-assigned rowid back so the
    /// `AutoincWatermarkMonotonicity` property can verify it strictly
    /// advanced past the previous committed max.
    AutoincInsert { payload: String },
    /// Reassign an existing rowid in the AUTOINCREMENT table to a higher
    /// value. The historical bug class: this should bump
    /// `sqlite_sequence.seq` so subsequent NULL-rowid inserts skip the
    /// reassigned region instead of colliding with it.
    AutoincUpdateRowid { old_id: i64, new_id: i64 },
    /// Delete a row from the AUTOINCREMENT table.  Mostly there to give
    /// the table some non-trivial churn so the watermark/btree interplay
    /// has fewer trivially-flat scenarios.
    AutoincDelete { id: i64 },
    /// Compare how often each row ID appears in FTS results and in a table scan.
    /// Both reads run in one statement and see the same database view.
    /// Return the row count difference, index count, and IDs whose counts differ.
    /// The first two values must be `(0, 1)`. Without an index, both reads scan the table.
    CompareFtsResults { word: String },
    /// Read the rows of `scan_sim` with `k` in `lo..=hi` through several access paths in
    /// one statement: a table scan, forward and backward index range scans, a backward
    /// rowid range scan, and joins that probe the table by rowid, the index on `k` by key,
    /// and the UNIQUE index on `u`. All the reads see the same database view, so each
    /// returns the same summary of the rows. The last two values give the smallest and
    /// largest `k` from the index and from a table scan.
    CompareScans { lo: i64, hi: i64 },
    /// A write to `scan_sim` with `RETURNING id`. A statement writes a row at most once,
    /// so an ID must not come back twice.
    WriteScanSim { sql: String },
    /// Add 1 to the counter of one row of `COUNTER_SIM_TABLE`.
    CounterIncrement { key: i64 },
    /// Read all counters of `COUNTER_SIM_TABLE` as `(key, counter)` rows.
    CounterRead,
    /// Return the child rows of the foreign key tables whose parent row does
    /// not exist. The result must be empty.
    CheckForeignKeys { check: ForeignKeyCheck },
}
pub type OpResult = Result<Vec<Vec<Value>>, LimboError>;
/// Context passed to Operation::start_op and Operation::finish_op.
pub struct OpContext<'a> {
    pub(crate) fiber: &'a mut SimulatorFiber,
    pub(crate) sim_state: &'a mut SimulatorState,
    pub(crate) stats: &'a mut Stats,
    pub(crate) rng: &'a mut ChaCha8Rng,
}

impl Operation {
    /// Get the SQL string for this operation
    pub fn sql(&self) -> String {
        match self {
            Operation::Begin { mode } => mode.as_sql().to_string(),
            Operation::Commit => "COMMIT".to_string(),
            Operation::Rollback => "ROLLBACK".to_string(),
            Operation::Savepoint { name } => format!("SAVEPOINT {name}"),
            Operation::RollbackToSavepoint { name } => format!("ROLLBACK TO SAVEPOINT {name}"),
            Operation::ReleaseSavepoint { name } => format!("RELEASE SAVEPOINT {name}"),
            Operation::IntegrityCheck => "PRAGMA integrity_check".to_string(),
            Operation::Execute { sql } => sql.clone(),
            Operation::WalCheckpoint { mode } => format!("PRAGMA wal_checkpoint({mode})"),
            Operation::CreateSimpleTable { table_name } => {
                format!(
                    "CREATE TABLE IF NOT EXISTS {table_name} (key TEXT PRIMARY KEY, value BLOB)"
                )
            }
            Operation::SimpleSelect { table_name, key } => {
                format!("SELECT key, length(value) FROM {table_name} WHERE key = '{key}'")
            }
            Operation::SimpleInsert {
                table_name,
                key,
                value_length,
            } => {
                format!(
                    "INSERT OR REPLACE INTO {table_name} (key, value) VALUES ('{key}', zeroblob({value_length}))"
                )
            }
            Operation::Select { sql } => sql.clone(),
            Operation::Insert { sql } => sql.clone(),
            Operation::Update { sql } => sql.clone(),
            Operation::Delete { sql } => sql.clone(),
            Operation::CreateIndex { sql, .. } => sql.clone(),
            Operation::DropIndex { sql, .. } => sql.clone(),
            Operation::CreateElleTable { table_name } => {
                // Store values as comma-separated integers (e.g., "1,2,3")
                // This avoids JSON function complexity while still being parseable
                format!(
                    "CREATE TABLE IF NOT EXISTS {table_name} (key TEXT PRIMARY KEY, vals TEXT DEFAULT '')"
                )
            }
            Operation::ElleAppend {
                table_name,
                key,
                value,
            } => {
                // Append value to vals column. If empty, set to value. Otherwise append with comma.
                // Uses CASE to handle empty string vs non-empty string
                format!(
                    "INSERT INTO {table_name} (key, vals) VALUES ('{key}', '{value}') \
                     ON CONFLICT(key) DO UPDATE SET vals = CASE \
                       WHEN vals = '' THEN '{value}' \
                       ELSE vals || ',' || '{value}' \
                     END"
                )
            }
            Operation::ElleRead { table_name, key } => {
                format!("SELECT vals FROM {table_name} WHERE key = '{key}'")
            }
            Operation::ElleRwWrite {
                table_name,
                key,
                value,
            } => {
                format!(
                    "INSERT INTO {table_name} (key, val) VALUES ('{key}', {value}) \
                     ON CONFLICT(key) DO UPDATE SET val = {value}"
                )
            }
            Operation::ElleRwRead { table_name, key } => {
                format!("SELECT val FROM {table_name} WHERE key = '{key}'")
            }
            Operation::CreateSequence {
                seq_name,
                start,
                increment,
                min_value,
                max_value,
                cycle,
            } => {
                let cycle_str = if *cycle { " CYCLE" } else { "" };
                format!(
                    "CREATE SEQUENCE IF NOT EXISTS {seq_name} START WITH {start} INCREMENT BY {increment} MINVALUE {min_value} MAXVALUE {max_value}{cycle_str}"
                )
            }
            Operation::NextVal { seq_name } => {
                format!("SELECT nextval('{seq_name}')")
            }
            Operation::SetVal {
                seq_name,
                value,
                is_called,
            } => {
                format!(
                    "SELECT setval('{seq_name}', {value}, {})",
                    if *is_called { "true" } else { "false" }
                )
            }
            Operation::CurrVal { seq_name } => {
                format!("SELECT currval('{seq_name}')")
            }
            Operation::DropSequence { seq_name } => {
                format!("DROP SEQUENCE IF EXISTS {seq_name}")
            }
            Operation::CreateTableWithSeqDefault {
                table_name,
                seq_name,
            } => {
                format!(
                    "CREATE TABLE IF NOT EXISTS {table_name} (id INTEGER PRIMARY KEY, seq_col INTEGER DEFAULT (nextval('{seq_name}')), data TEXT)"
                )
            }
            Operation::InsertSeqDefault { table_name } => {
                format!("INSERT INTO {table_name}(data) VALUES ('row')")
            }
            Operation::AutoincInsert { payload } => {
                format!(
                    "INSERT INTO {table}(payload) VALUES ('{payload}') RETURNING id",
                    table = crate::AUTOINC_TABLE_NAME
                )
            }
            Operation::AutoincUpdateRowid { old_id, new_id } => {
                format!(
                    "UPDATE {table} SET id = {new_id} WHERE id = {old_id} RETURNING id",
                    table = crate::AUTOINC_TABLE_NAME
                )
            }
            Operation::AutoincDelete { id } => {
                format!(
                    "DELETE FROM {table} WHERE id = {id} RETURNING id",
                    table = crate::AUTOINC_TABLE_NAME
                )
            }
            Operation::CompareFtsResults { word } => {
                let table = crate::workloads::FTS_SIM_TABLE;
                let index = crate::workloads::FTS_SIM_INDEX;
                format!(
                    "WITH fts_rows(id) AS (\
                       SELECT id FROM {table} WHERE fts_match(body, '{word}')\
                     ), scan_rows(id) AS (\
                       SELECT id FROM {table} WHERE (' '||body||' ') LIKE '% {word} %'\
                     ), counts(id, fts_count, scan_count) AS (\
                       SELECT id, count(*), 0 FROM fts_rows GROUP BY id \
                       UNION ALL \
                       SELECT id, 0, count(*) FROM scan_rows GROUP BY id\
                     ), row_counts(id, fts_count, scan_count) AS (\
                       SELECT id, sum(fts_count), sum(scan_count) FROM counts GROUP BY id\
                     ) SELECT \
                       (SELECT coalesce(sum(abs(fts_count - scan_count)), 0) \
                          FROM row_counts), \
                       (SELECT count(*) FROM sqlite_schema \
                          WHERE type = 'index' AND name = '{index}'), \
                       (SELECT group_concat(id||':'||fts_count||'/'||scan_count) \
                          FROM row_counts WHERE fts_count > scan_count), \
                       (SELECT group_concat(id||':'||fts_count||'/'||scan_count) \
                          FROM row_counts WHERE scan_count > fts_count)"
                )
            }
            Operation::CompareScans { lo, hi } => {
                let table = crate::workloads::SCAN_SIM_TABLE;
                let index = crate::workloads::SCAN_SIM_INDEX;
                let offset = crate::workloads::SCAN_SIM_UNIQUE_OFFSET;
                let summary = |t: &str| {
                    format!("count(*)||':'||total({t}id)||':'||total({t}k)||':'||total({t}v)")
                };
                let rows = summary("");
                let outer = summary("a.");
                let range = format!("k BETWEEN {lo} AND {hi}");
                // LIMIT -1 keeps each ORDER BY .. DESC subquery, so the backward scans run.
                format!(
                    "SELECT \
                       (SELECT {rows} FROM {table} NOT INDEXED WHERE {range}), \
                       (SELECT {rows} FROM {table} INDEXED BY {index} WHERE {range}), \
                       (SELECT {rows} FROM (SELECT id, k, v FROM {table} INDEXED BY {index} \
                          WHERE {range} ORDER BY k DESC LIMIT -1)), \
                       (SELECT {rows} FROM (SELECT id, k, v FROM {table} NOT INDEXED \
                          WHERE id >= 0 ORDER BY id DESC LIMIT -1) WHERE {range}), \
                       (SELECT {outer} FROM {table} AS a INDEXED BY {index} \
                          JOIN {table} AS b ON b.id = a.id WHERE a.{range}), \
                       (SELECT {outer} FROM {table} AS a NOT INDEXED \
                          JOIN {table} AS b INDEXED BY {index} ON b.k = a.k AND b.id = a.id \
                          WHERE a.{range}), \
                       (SELECT {outer} FROM {table} AS a NOT INDEXED \
                          JOIN {table} AS c ON c.u = a.id + {offset} WHERE a.{range}), \
                       (SELECT min(k)||':'||max(k) FROM {table} INDEXED BY {index}), \
                       (SELECT min(k)||':'||max(k) FROM {table} NOT INDEXED)"
                )
            }
            Operation::WriteScanSim { sql } => sql.clone(),
            Operation::CounterIncrement { key } => format!(
                "UPDATE {} SET n = n + 1 WHERE k = {key}",
                crate::workloads::COUNTER_SIM_TABLE
            ),
            Operation::CounterRead => format!(
                "SELECT k, n FROM {} ORDER BY k",
                crate::workloads::COUNTER_SIM_TABLE
            ),
            Operation::CheckForeignKeys {
                check: ForeignKeyCheck::Pragma,
            } => "PRAGMA foreign_key_check".to_string(),
            Operation::CheckForeignKeys {
                check: ForeignKeyCheck::ParentLookup,
            } => {
                let parent = crate::workloads::FK_SIM_PARENT;

                [
                    crate::workloads::FK_SIM_CASCADE_CHILD,
                    crate::workloads::FK_SIM_SET_NULL_CHILD,
                ]
                .map(|child| {
                    format!(
                        "SELECT '{child}', c.id, c.parent_id, c.parent_code FROM {child} AS c \
                         WHERE (c.parent_id IS NOT NULL AND NOT EXISTS \
                           (SELECT 1 FROM {parent} AS p WHERE p.id = c.parent_id)) \
                         OR (c.parent_code IS NOT NULL AND NOT EXISTS \
                           (SELECT 1 FROM {parent} AS p WHERE p.code = c.parent_code))"
                    )
                })
                .join(" UNION ALL ")
            }
        }
    }

    /// Prepare this operation on a connection.
    /// Returns Ok(Statement) on success, or an error.
    pub(crate) fn init_op(&self, ctx: &mut OpContext) -> Result<(), turso_core::LimboError> {
        let stmt = ctx.fiber.connection.prepare(self.sql())?;
        ctx.fiber.statement.replace(Some(stmt));
        Ok(())
    }

    /// Called when an operation finishes execution.
    /// Applies state changes based on operation type and result.
    pub(crate) fn finish_op(&self, ctx: &mut OpContext, result: &OpResult) {
        self.apply_state_changes(ctx.sim_state, ctx.stats, ctx.rng, result);
    }

    /// Apply state changes without requiring a SimulatorFiber/Connection.
    /// Used by both in-process fibers and multiprocess workers.
    pub(crate) fn apply_state_changes(
        &self,
        sim_state: &mut SimulatorState,
        stats: &mut Stats,
        rng: &mut ChaCha8Rng,
        result: &OpResult,
    ) {
        // Count the commits that failed their check of the reads of foreign key
        // checks.
        if let Err(LimboError::ReadWriteConflict { .. }) = result {
            stats.read_write_conflicts += 1;
        }

        // Only apply state changes on success
        if result.is_err() {
            return;
        }

        match self {
            Operation::CreateSimpleTable { table_name } => {
                sim_state.simple_tables.insert(table_name.clone(), ());
            }
            Operation::SimpleInsert {
                table_name, key, ..
            } => {
                let table_name = table_name.clone();
                let keys = &mut sim_state.simple_tables_keys;
                let container = keys
                    .entry(table_name)
                    .or_insert_with(|| SamplesContainer::new(MAX_SAMPLE_KEYS_PER_TABLE));
                container.add(key.clone(), rng);
                stats.inserts += 1;
            }
            Operation::Insert { .. } => {
                stats.inserts += 1;
            }
            Operation::Delete { .. } => {
                stats.deletes += 1;
            }
            Operation::Update { .. } => {
                stats.updates += 1;
            }
            Operation::IntegrityCheck => {
                stats.integrity_checks += 1;
            }
            Operation::CreateIndex {
                index_name,
                table_name,
                ..
            } => {
                let index_name = index_name.clone();
                let table_name = table_name.clone();
                sim_state.indexes.insert(index_name, table_name);
            }
            Operation::DropIndex { index_name, .. } => {
                sim_state.indexes.remove(index_name);
            }
            Operation::CreateElleTable { table_name } => {
                sim_state.elle_tables.insert(table_name.clone(), ());
            }
            Operation::ElleAppend { .. } | Operation::ElleRwWrite { .. } => {
                stats.elle_writes += 1;
            }
            Operation::ElleRead { .. } | Operation::ElleRwRead { .. } => {
                stats.elle_reads += 1;
            }
            Operation::CreateSequence {
                seq_name,
                start,
                increment,
                min_value,
                max_value,
                cycle,
            } => {
                // CREATE SEQUENCE IF NOT EXISTS is a no-op when the sequence
                // already exists, so DO NOT overwrite params we've already
                // tracked — the engine still has the original definition,
                // and the workload's new params never took effect. Without
                // this guard, subsequent NextVal results are validated
                // against the wrong bounds/start/increment and false-positive.
                if !sim_state.sequences.contains_key(seq_name) {
                    sim_state.sequences.insert(
                        seq_name.clone(),
                        SequenceParams {
                            start: *start,
                            increment: *increment,
                            min_value: *min_value,
                            max_value: *max_value,
                            cycle: *cycle,
                        },
                    );
                }
            }
            Operation::DropSequence { seq_name } => {
                sim_state.sequences.remove(seq_name);
            }
            Operation::NextVal { .. } | Operation::SetVal { .. } | Operation::CurrVal { .. } => {
                stats.sequence_nextvals += 1;
            }
            Operation::CreateTableWithSeqDefault {
                table_name,
                seq_name,
            } => {
                sim_state
                    .seq_default_tables
                    .insert(table_name.clone(), seq_name.clone());
            }
            Operation::InsertSeqDefault { .. } => {
                stats.inserts += 1;
            }
            Operation::AutoincInsert { .. } => {
                stats.inserts += 1;
            }
            Operation::AutoincUpdateRowid { .. } => {
                stats.updates += 1;
            }
            Operation::AutoincDelete { .. } => {
                stats.deletes += 1;
            }
            Operation::CompareFtsResults { .. } => {
                stats.fts_checks += 1;
            }
            Operation::CompareScans { .. } => {
                stats.scan_checks += 1;
            }
            Operation::CheckForeignKeys { .. } => {
                stats.fk_checks += 1;
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use turso_core::SessionRole;

    use turso_core::{ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenFlags, StepResult};
    use turso_sqlite::SqliteDialect;

    use super::*;

    #[test]
    fn fts_comparison_sql_detects_duplicate_match_rows() {
        let io = Arc::new(MemoryIO::new());
        let database = Database::open_file_with_flags(
            io,
            ":memory:",
            OpenFlags::default(),
            DatabaseOpts::new().with_index_method(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let connection = database
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        connection
            .execute("CREATE TABLE fts_docs (id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        connection
            .execute("CREATE INDEX fts_docs_fts ON fts_docs USING fts(body)")
            .unwrap();
        connection
            .execute("INSERT INTO fts_docs VALUES (1, 'alpha bravo'), (2, 'bravo')")
            .unwrap();

        let sql = Operation::CompareFtsResults {
            word: "alpha".to_string(),
        }
        .sql();
        let matching = query_one(&connection, &sql);
        assert_eq!(matching[0].as_int(), Some(0));
        assert_eq!(matching[1].as_int(), Some(1));

        let fts_rows = "SELECT id FROM fts_docs WHERE fts_match(body, 'alpha')";
        let duplicate_fts_rows = format!("{fts_rows} UNION ALL {fts_rows}");
        let wrong_sql = sql.replacen(fts_rows, &duplicate_fts_rows, 1);
        let duplicate = query_one(&connection, &wrong_sql);
        assert_eq!(duplicate[0].as_int(), Some(1));
        assert!(matches!(&duplicate[2], Value::Text(value) if value.as_str() == "1:2/1"));
    }

    #[test]
    fn scan_comparison_sql_returns_one_summary_for_each_access_path() {
        let io = Arc::new(MemoryIO::new());
        let database = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let connection = database
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        for (_, sql) in crate::workloads::scan_sim_schema() {
            connection.execute(&sql).unwrap();
        }
        connection
            .execute(
                "INSERT INTO scan_sim VALUES \
                 (1, 5, 10, 1000001), (2, 5, 20, 1000002), (3, 7, 30, 1000003), \
                 (4, 1, 40, 1000004), (5, NULL, 50, 1000005), (6, 9, 60, 1000006)",
            )
            .unwrap();

        let row = query_one(&connection, &Operation::CompareScans { lo: 2, hi: 8 }.sql());

        assert_eq!(row.len(), 9);
        for value in &row[..7] {
            assert!(matches!(value, Value::Text(text) if text.as_str() == "3:6.0:17.0:60.0"));
        }
        for value in &row[7..] {
            assert!(matches!(value, Value::Text(text) if text.as_str() == "1:9"));
        }
    }

    #[test]
    fn foreign_key_checks_find_child_rows_without_a_parent_row() {
        let io = Arc::new(MemoryIO::new());
        let database = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let connection = database
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();

        for (_, sql) in crate::workloads::fk_sim_schema() {
            connection.execute(&sql).unwrap();
        }

        // Foreign keys are off, so the orphan rows (2, 2, NULL) and (1, NULL,
        // 'k2') go in.
        connection
            .execute("INSERT INTO fk_parent VALUES (1, 'k1', 0), (3, NULL, 0)")
            .unwrap();
        connection
            .execute("INSERT INTO fk_child_cascade VALUES (1, 1, 'k1', 0), (2, 2, NULL, 0)")
            .unwrap();
        connection
            .execute("INSERT INTO fk_child_set_null VALUES (1, NULL, 'k2', 0), (2, 3, NULL, 0)")
            .unwrap();

        for check in [ForeignKeyCheck::Pragma, ForeignKeyCheck::ParentLookup] {
            let sql = Operation::CheckForeignKeys { check }.sql();
            let mut statement = connection.prepare(&sql).unwrap();
            let mut orphans = 0;
            statement
                .run_with_row_callback(|_| {
                    orphans += 1;
                    Ok(())
                })
                .unwrap();
            assert_eq!(orphans, 2, "{sql}");
        }
    }

    fn query_one(connection: &Arc<turso_core::Connection>, sql: &str) -> Vec<Value> {
        let mut statement = connection.prepare(sql).unwrap();
        loop {
            match statement.step().unwrap() {
                StepResult::Row => {
                    return statement.row().unwrap().get_values().cloned().collect();
                }
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    statement.get_pager().io.step().unwrap();
                }
                StepResult::Done => panic!("query returned no row"),
                StepResult::Busy | StepResult::Interrupt => panic!("query did not finish"),
            }
        }
    }
}
