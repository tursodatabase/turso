use crate::namespace::NamespaceId;
use crate::sync::Arc;
use crate::types::IOResultOr;
use rustc_hash::FxHashMap as HashMap;
use smallvec::{smallvec, SmallVec};

use crate::alloc::TursoVecExt;
use crate::column_stats::{
    has_known_shape, ColumnStats, StoredColumnStats, StoredRowSample, COLUMN_STATS_TABLE,
    KIND_COLUMN, KIND_ROW_SAMPLE,
};
use crate::schema::ident::{Ident, IdentRules, SqliteIdentRules};
use crate::schema::{Column, Schema};
use crate::statement::StatementOrigin;
use crate::types::IOResult;
use crate::util::normalize_ident;
use crate::{Connection, Result, Statement, TransactionState, Value};
pub(crate) const STATS_TABLE: &str = "sqlite_stat1";
const STATS_QUERY: &str = "SELECT tbl, idx, stat FROM sqlite_stat1";
/// The rows of the column statistics and of the row samples that this
/// version can read. A row of a different kind or format is one that a
/// later version wrote.
const COLUMN_STATS_QUERY: &str = "SELECT tbl, name, stat, kind FROM __turso_internal_stats WHERE format = 1 AND kind IN ('column', 'row_sample')";

/// Statistics produced by ANALYZE for a single index.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct IndexStat {
    /// Estimated total number of rows in the table/index when the stat was collected.
    pub total_rows: Option<u64>,
    /// Average number of rows per distinct key prefix, for each leftmost prefix
    /// of the index columns.
    ///
    /// These values come directly from sqlite_stat1's stat column (after the
    /// first number which is total_rows). For a stat string "1000 100 10 1":
    /// - total_rows = 1000
    /// - avg_rows_per_distinct_prefix = [100, 10, 1]
    ///
    /// Entry at position `i` means: on average, this many rows share the same
    /// values in the first `i + 1` columns of the index. Lower values indicate
    /// higher selectivity (more distinct prefixes).
    ///
    /// To compute number of distinct values (NDV) for prefix i:
    ///   ndv = total_rows / avg_rows_per_distinct_prefix[i]
    pub avg_rows_per_distinct_prefix: Vec<u64>,
}

/// Statistics produced by ANALYZE for a single BTree table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableStat {
    /// Estimated row count for the table (sqlite_stat1 entry with a NULL index name).
    pub row_count: Option<u64>,
    /// Per-index statistics keyed by normalized index name.
    pub index_stats: HashMap<String, IndexStat>,
}

impl TableStat {
    /// The statistics of the index named `index_name`. The case of ASCII
    /// letters in the name does not count, and the lookup does not copy the
    /// name.
    pub(crate) fn index_stat(&self, index_name: &Ident) -> Option<&IndexStat> {
        self.index_stats
            .get(index_name.rules().key(index_name.as_str()).as_ref())
    }

    /// Get or create the per-index statistics bucket for the given index name.
    fn index_stats_mut(&mut self, rules: &dyn IdentRules, index_name: &str) -> &mut IndexStat {
        let index_name = normalize_ident(rules, index_name);
        self.index_stats.entry(index_name).or_default()
    }
}

/// The stored statistics of the columns of the tables of the root namespace,
/// by normalized table name and then by normalized column name.
type ColumnStatsByTable = HashMap<String, StatisticsOfTable>;

/// The statistics of one table that ANALYZE writes with the options of
/// `PRAGMA analyze_options`.
#[derive(Clone, Debug, Default, PartialEq)]
struct StatisticsOfTable {
    /// The statistics of the columns, by normalized column name.
    columns: HashMap<String, Arc<StoredColumnStats>>,
    /// The row sample of the table (the option `row_sample_full_scan`).
    row_sample: Option<Arc<StoredRowSample>>,
}

/// Container for ANALYZE statistics across the schema.
#[derive(Clone, Debug)]
pub struct AnalyzeStats {
    rules: &'static dyn IdentRules,
    /// Per-table statistics keyed by namespace and normalized table name.
    pub tables: HashMap<(NamespaceId, String), TableStat>,
    /// The column statistics that ANALYZE with the option
    /// `column_stats_full_scan` writes. They are shared: a copy of the
    /// schema does not copy them, and a new connection takes them from the
    /// schema of the database and does not read their table again. Each
    /// statement that changes the table of the statistics changes this map
    /// in the same way and changes the schema version, so that each other
    /// connection gets the new schema.
    column_stats: Arc<ColumnStatsByTable>,
    /// `column_stats` has the rows of the table of the statistics. False for
    /// a schema that was read from the database file and has not read that
    /// table at this time.
    column_stats_loaded: bool,
}

impl Default for AnalyzeStats {
    fn default() -> Self {
        Self::new(SqliteIdentRules::get())
    }
}

impl PartialEq for AnalyzeStats {
    fn eq(&self, other: &Self) -> bool {
        self.tables == other.tables
            && self.column_stats_loaded == other.column_stats_loaded
            && (Arc::ptr_eq(&self.column_stats, &other.column_stats)
                || self.column_stats == other.column_stats)
    }
}

impl AnalyzeStats {
    pub fn new(rules: &'static dyn IdentRules) -> Self {
        Self {
            rules,
            tables: HashMap::default(),
            column_stats: Arc::default(),
            column_stats_loaded: false,
        }
    }

    pub fn needs_refresh(&self) -> bool {
        self.tables.is_empty()
    }
    /// Get the statistics for a table, if present.
    pub fn table_stats(&self, namespace: NamespaceId, table_name: &str) -> Option<&TableStat> {
        // The lookup needs a normalized copy of the name. Skip it when there
        // are no statistics.
        if self.tables.is_empty() {
            return None;
        }
        let table_name = normalize_ident(self.rules, table_name);
        self.tables.get(&(namespace, table_name))
    }

    /// Get or create the statistics bucket for a table.
    pub fn table_stats_mut(&mut self, namespace: NamespaceId, table_name: &str) -> &mut TableStat {
        let table_name = normalize_ident(self.rules, table_name);
        self.tables.entry((namespace, table_name)).or_default()
    }

    /// Remove all statistics for a table.
    pub(crate) fn remove_table(&mut self, namespace: NamespaceId, table_name: &str) {
        let table_name = normalize_ident(self.rules, table_name);
        if namespace == NamespaceId::ROOT && self.column_stats.contains_key(&table_name) {
            Arc::make_mut(&mut self.column_stats).remove(&table_name);
        }
        self.tables.remove(&(namespace, table_name));
    }

    /// Remove the statistics that a statistics table stored, after a
    /// statement dropped that table: the row counts and the index statistics
    /// for `sqlite_stat1`, and the column statistics for the table of column
    /// statistics. A different table name changes nothing.
    pub(crate) fn remove_statistics_of_dropped_table(&mut self, table_name: &str) {
        if table_name.eq_ignore_ascii_case(STATS_TABLE) {
            self.tables.clear();
        } else if table_name.eq_ignore_ascii_case(COLUMN_STATS_TABLE) {
            self.column_stats = Arc::default();
        }
    }

    /// The statistics of `column` of a table of the root namespace, if
    /// ANALYZE collected them and they still apply to the column. They apply
    /// only together with a row count of the table: the statistics have
    /// parts of the rows, and the row count of `sqlite_stat1` is the number
    /// that later runs of plain ANALYZE keep current.
    pub(crate) fn column_stats(&self, table_name: &str, column: &Column) -> Option<&ColumnStats> {
        if self.column_stats.is_empty() {
            return None;
        }
        let table_name = normalize_ident(self.rules, table_name);
        let columns = &self.column_stats.get(&table_name)?.columns;
        self.tables
            .get(&(NamespaceId::ROOT, table_name))?
            .row_count?;
        columns
            .get(self.rules.key(column.name.as_str()).as_ref())?
            .get(column)
    }

    /// The row sample of a table of the root namespace, if ANALYZE stored one
    /// and it still has each row of the table: the table has the number of
    /// rows of the sample in `sqlite_stat1`, which later runs of plain
    /// ANALYZE keep current.
    pub(crate) fn row_sample(&self, table_name: &str) -> Option<Arc<StoredRowSample>> {
        if self.column_stats.is_empty() {
            return None;
        }
        let table_name = normalize_ident(self.rules, table_name);
        let stored = self.column_stats.get(&table_name)?.row_sample.as_ref()?;
        let row_count = self
            .tables
            .get(&(NamespaceId::ROOT, table_name))?
            .row_count?;
        (stored.get()?.rows().len() as u64 == row_count).then(|| stored.clone())
    }

    /// Set the stored row sample of a table of the root namespace: the value
    /// that ANALYZE writes into the row of the sample.
    pub(crate) fn set_row_sample(&mut self, table_name: &str, stat: &[u8]) {
        let table_name = normalize_ident(self.rules, table_name);
        Arc::make_mut(&mut self.column_stats)
            .entry(table_name)
            .or_default()
            .row_sample = Some(Arc::new(StoredRowSample::new(stat)));
    }

    /// Set the stored statistics of a column of a table of the root
    /// namespace: the value that ANALYZE writes into the row of the column.
    pub(crate) fn set_column_stats(&mut self, table_name: &str, column: &str, stat: &[u8]) {
        let table_name = normalize_ident(self.rules, table_name);
        let column = normalize_ident(self.rules, column);
        Arc::make_mut(&mut self.column_stats)
            .entry(table_name)
            .or_default()
            .columns
            .insert(column, Arc::new(StoredColumnStats::new(stat)));
    }

    /// Remove the column statistics of a table of the root namespace.
    pub(crate) fn remove_column_stats_of_table(&mut self, table_name: &str) {
        let table_name = normalize_ident(self.rules, table_name);
        if self.column_stats.contains_key(&table_name) {
            Arc::make_mut(&mut self.column_stats).remove(&table_name);
        }
    }

    /// Give the column statistics of the table `from` of the root namespace
    /// to the name `to`.
    pub(crate) fn rename_column_stats_of_table(&mut self, from: &str, to: &str) {
        let from = normalize_ident(self.rules, from);
        if !self.column_stats.contains_key(&from) {
            return;
        }
        let to = normalize_ident(self.rules, to);
        let column_stats = Arc::make_mut(&mut self.column_stats);
        if let Some(columns) = column_stats.remove(&from) {
            column_stats.insert(to, columns);
        }
    }

    /// Remove the column statistics of one column of a table of the root
    /// namespace.
    pub(crate) fn remove_column(&mut self, table_name: &str, column: &str) {
        self.change_column(table_name, column, None);
    }

    /// Give the column statistics of the column `from` of a table of the
    /// root namespace to the name `to`.
    pub(crate) fn rename_column(&mut self, table_name: &str, from: &str, to: &str) {
        self.change_column(table_name, from, Some(to));
    }

    /// Remove the statistics of `column`, and give them to the name
    /// `new_name` if there is one. The table also loses its row sample: the
    /// sample has the columns of the table before the change.
    fn change_column(&mut self, table_name: &str, column: &str, new_name: Option<&str>) {
        let table_name = normalize_ident(self.rules, table_name);
        let column = normalize_ident(self.rules, column);
        if !self
            .column_stats
            .get(&table_name)
            .is_some_and(|table| table.columns.contains_key(&column) || table.row_sample.is_some())
        {
            return;
        }
        let Some(table) = Arc::make_mut(&mut self.column_stats).get_mut(&table_name) else {
            return;
        };
        table.row_sample = None;
        if let (Some(stats), Some(new_name)) = (table.columns.remove(&column), new_name) {
            table
                .columns
                .insert(normalize_ident(self.rules, new_name), stats);
        }
    }

    /// Remove statistics for a specific index on a table.
    pub(crate) fn remove_index(
        &mut self,
        namespace: NamespaceId,
        table_name: &str,
        index_name: &str,
    ) {
        let table_name = normalize_ident(self.rules, table_name);
        let index_name = normalize_ident(self.rules, index_name);
        if let Some(table_stats) = self.tables.get_mut(&(namespace, table_name)) {
            table_stats.index_stats.remove(&index_name);
        }
    }
}

/// Best-effort refresh of the connection's in-memory ANALYZE stats.
///
/// Blocking form of [`refresh_analyze_stats_nonblock`]: the same state machine,
/// driven to completion here by pumping IO. That is only correct when whatever
/// the `sqlite_stat1` scan waits for can make progress without the caller's
/// help (real I/O, or another thread). A host that schedules connections
/// cooperatively on one thread must drive the non-blocking variant itself,
/// because an explicit yield is a request to run *other* connections, which
/// `io.step()` never does; see `Database::connect_async`.
pub(crate) fn refresh_analyze_stats(conn: &Arc<Connection>) {
    let io = conn.db.io.clone();
    let mut state = RefreshAnalyzeStatsState::default();
    loop {
        let pending = match refresh_analyze_stats_nonblock(conn, &mut state) {
            Ok(IOResult::Done(())) => return,
            Ok(IOResult::IO(pending)) => pending,
            Err(e) => {
                tracing::warn!("Failed to refresh analyze stats: {e}");
                return;
            }
        };
        // An explicit yield carries nothing to wait for; give the IO one turn,
        // as the blocking runner always did, and step the scan again.
        let advanced = if pending.is_explicit_yield() {
            io.step()
        } else {
            pending.wait(io.as_ref())
        };
        if let Err(e) = advanced {
            tracing::warn!("Failed to refresh analyze stats: {e}");
            return;
        }
    }
}

/// Carries the in-progress `sqlite_stat1` scan across IO yields for
/// [`refresh_analyze_stats_nonblock`].
#[derive(Default)]
pub(crate) enum RefreshAnalyzeStatsState {
    #[default]
    Start,
    /// As `Start`, for the refresh after ANALYZE: read the table of the
    /// column statistics also when the schema has its rows. ANALYZE changes
    /// the statistics in memory as it writes them, so this read finds the
    /// same statistics. It is a check that costs little after ANALYZE.
    StartAfterAnalyze,
    Running {
        stmt: Box<Statement>,
        schema_snapshot: Arc<Schema>,
        stats: AnalyzeStats,
        /// The table that `stmt` reads.
        source: StatsSource,
        /// Read the table of the column statistics also when
        /// `schema_snapshot` has its rows.
        reads_column_stats: bool,
    },
}

/// A table from which the refresh reads statistics.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StatsSource {
    SqliteStat1,
    /// The table of the column statistics. The refresh reads it after
    /// `sqlite_stat1`.
    ColumnStats,
}

/// Non-blocking variant of [`refresh_analyze_stats`]: best-effort refresh of
/// the connection's in-memory ANALYZE stats from `sqlite_stat1`, yielding IO
/// via the supplied state instead of pumping it. Errors are swallowed (matches
/// the blocking variant's best-effort contract).
pub(crate) fn refresh_analyze_stats_nonblock(
    conn: &Arc<Connection>,
    st: &mut RefreshAnalyzeStatsState,
) -> IOResultOr<()> {
    refresh_analyze_stats_nonblock_inner(conn, st, true)
}

/// Like [`refresh_analyze_stats_nonblock`], but updates only `conn.schema` and
/// leaves `conn.db.schema` untouched. Used by schema reparse so callers that
/// keep the reparsed schema private (such as `force_reparse_schema_without_publish`
/// or a read-snapshot reparse) do not mutate or clone the shared schema.
pub(crate) fn refresh_analyze_stats_connection_only_nonblock(
    conn: &Arc<Connection>,
    st: &mut RefreshAnalyzeStatsState,
) -> IOResultOr<()> {
    refresh_analyze_stats_nonblock_inner(conn, st, false)
}

fn refresh_analyze_stats_nonblock_inner(
    conn: &Arc<Connection>,
    st: &mut RefreshAnalyzeStatsState,
    publish_to_shared: bool,
) -> IOResultOr<()> {
    loop {
        match st {
            RefreshAnalyzeStatsState::Start | RefreshAnalyzeStatsState::StartAfterAnalyze => {
                let reads_column_stats = matches!(st, RefreshAnalyzeStatsState::StartAfterAnalyze);
                if !conn.is_db_initialized() || conn.is_nested_stmt() {
                    return Ok(IOResult::Done(()));
                }
                if matches!(conn.get_tx_state(), TransactionState::Write { .. }) {
                    return Ok(IOResult::Done(()));
                }
                let schema_snapshot = { conn.schema.read().clone() };
                if schema_snapshot
                    .get_btree_table(NamespaceId::ROOT, STATS_TABLE)
                    .is_none()
                {
                    return Ok(IOResult::Done(()));
                }
                let mv_tx = conn.get_mv_tx();
                let mut stmt = match conn
                    .prepare_with_origin(STATS_QUERY, StatementOrigin::EngineMetadataRead)
                {
                    Ok(stmt) => stmt,
                    Err(e) => {
                        tracing::warn!("Failed to prepare analyze stats query: {e}");
                        return Ok(IOResult::Done(()));
                    }
                };
                stmt.set_mv_tx(mv_tx);
                *st = RefreshAnalyzeStatsState::Running {
                    stmt: Box::new(stmt),
                    schema_snapshot,
                    stats: AnalyzeStats::new(conn.ident_rules()),
                    source: StatsSource::SqliteStat1,
                    reads_column_stats,
                };
            }
            RefreshAnalyzeStatsState::Running {
                stmt,
                schema_snapshot,
                stats,
                source,
                reads_column_stats,
            } => {
                let scan = load_stats_rows_nonblock(stmt, schema_snapshot, stats, *source);
                match scan {
                    Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                    Ok(IOResult::Done(())) => {
                        let loaded = &schema_snapshot.analyze_stats;
                        if *source == StatsSource::ColumnStats {
                            stats.column_stats_loaded = true;
                        } else if loaded.column_stats_loaded && !*reads_column_stats {
                            // The schema has the rows of the table. A new
                            // connection gets here with the schema of the
                            // database, and does not read the table again.
                            stats.column_stats = loaded.column_stats.clone();
                            stats.column_stats_loaded = true;
                        } else {
                            match prepare_column_stats_query(conn, schema_snapshot) {
                                Ok(Some(column_stats_stmt)) => {
                                    **stmt = column_stats_stmt;
                                    *source = StatsSource::ColumnStats;
                                    continue;
                                }
                                // No table: the empty map is the complete load.
                                Ok(None) => stats.column_stats_loaded = true,
                                // The refresh is best-effort. The next
                                // refresh reads the table.
                                Err(e) => tracing::warn!(
                                    "Failed to prepare the column statistics query: {e}"
                                ),
                            }
                        }
                        let stats = std::mem::take(stats);
                        // Drop the statement and `schema_snapshot` before
                        // installing so a solely-owned connection schema (for
                        // example during `reparse_schema`) can be updated in
                        // place without cloning.
                        *st = RefreshAnalyzeStatsState::Start;
                        let install = if publish_to_shared {
                            install_analyze_stats(conn, stats)
                        } else {
                            conn.with_schema_mut(|schema| {
                                schema.analyze_stats = stats;
                            })
                        };
                        if let Err(e) = install {
                            tracing::warn!("Failed to refresh analyze stats: {e}");
                        }
                        return Ok(IOResult::Done(()));
                    }
                    Err(e) => {
                        tracing::warn!("Failed to refresh analyze stats: {e}");
                        *st = RefreshAnalyzeStatsState::Start;
                        return Ok(IOResult::Done(()));
                    }
                }
            }
        }
    }
}

/// Store freshly gathered stats in the connection's schema and, when the
/// connection already shares the database schema object, in the shared
/// schema too.
///
/// In MVCC mode the commit that wrote `sqlite_stat1` publishes the connection's
/// schema to the shared schema before the stats are gathered. If only the
/// connection copy were updated, the two copies would differ while having the
/// same version, and the next statement would adopt the shared copy and lose
/// the new stats.
///
/// When the connection shares the database schema object, the stats go into
/// the shared schema first and the connection is then pointed at the shared
/// schema, instead of deep-cloning the whole schema into the connection just
/// to set the stats. In that case the shared schema is only cloned when the
/// new stats actually differ from the ones it already has, so a connection
/// opened after ANALYZE normally pays nothing.
///
/// Same schema version is not enough to point a connection at the shared
/// schema: a reparse or a sync checkpoint can install a private schema at an
/// unchanged version (see `force_reparse_schema_without_publish`), and
/// pointing such a connection at the shared schema would discard it. A
/// connection whose schema is a private copy keeps the old per-connection
/// install below.
///
/// The connection schema lock and the shared schema lock are never held at
/// the same time. The connection is only pointed at the shared schema while
/// it still holds the same schema object compared against; if its schema
/// changed in the meantime, the stats are installed in the connection's own
/// copy instead.
///
/// No prepare-generation bump is needed here: the schema the connection ends
/// up with differs from its old one only in stats, which the old
/// per-connection install also left unbumped.
fn install_analyze_stats(conn: &Arc<Connection>, stats: AnalyzeStats) -> Result<()> {
    let connection_schema = conn.schema.read().clone();
    let mut shared = conn.db.schema.lock();
    if Arc::ptr_eq(&connection_schema, &shared) {
        if shared.analyze_stats != stats {
            Schema::try_make_mut(&mut shared)?.analyze_stats = stats.clone();
        }
        let shared_schema = shared.clone();
        drop(shared);
        let mut current = conn.schema.write();
        if Arc::ptr_eq(&*current, &connection_schema) {
            *current = shared_schema;
        } else {
            Schema::try_make_mut(&mut current)?.analyze_stats = stats;
        }
        return Ok(());
    }
    // The snapshot is not used below; drop it so the per-connection install
    // can still mutate a solely-owned schema in place instead of cloning it.
    drop(connection_schema);
    drop(shared);
    let schema_version = conn.with_schema_mut(|schema| {
        schema.analyze_stats = stats.clone();
        schema.schema_version
    })?;
    let mut shared = conn.db.schema.lock();
    if shared.schema_version == schema_version && shared.analyze_stats != stats {
        Schema::try_make_mut(&mut shared)?.analyze_stats = stats;
    }
    Ok(())
}

/// The statement that reads the column statistics. `None` if the database
/// has no table of column statistics, or if the table does not have the
/// columns that this version makes.
fn prepare_column_stats_query(
    conn: &Arc<Connection>,
    schema: &Schema,
) -> Result<Option<Statement>> {
    let has_table = schema
        .get_btree_table(NamespaceId::ROOT, COLUMN_STATS_TABLE)
        .is_some_and(|table| has_known_shape(&table));
    if !has_table {
        return Ok(None);
    }
    let mut stmt =
        conn.prepare_with_origin(COLUMN_STATS_QUERY, StatementOrigin::EngineMetadataRead)?;
    stmt.set_mv_tx(conn.get_mv_tx());
    Ok(Some(stmt))
}

/// Non-blocking row scan shared by [`refresh_analyze_stats_nonblock`]. Steps the
/// prepared statement on the table `source`, accumulating into `stats`.
fn load_stats_rows_nonblock(
    stmt: &mut Statement,
    schema: &Schema,
    stats: &mut AnalyzeStats,
    source: StatsSource,
) -> crate::types::IOResultOr<()> {
    crate::return_if_io!(stmt.run_with_row_callback_nonblock(|row| match source {
        StatsSource::SqliteStat1 => load_sqlite_stat1_row(row, schema, stats),
        StatsSource::ColumnStats => load_column_stats_row(row, schema, stats),
    }));
    Ok(crate::types::IOResult::Done(()))
}

/// Apply a row of the table of column statistics to the accumulating
/// [`AnalyzeStats`]. The statistics are derived data, and a different tool
/// can change the tables with no change to the rows. So a row that does not
/// apply is ignored with no error: a row with a value of a wrong type, and a
/// row of a table or of a column that the main database does not have. The
/// first use of the statistics of a column does the other checks.
fn load_column_stats_row(
    row: &crate::vdbe::Row,
    schema: &Schema,
    stats: &mut AnalyzeStats,
) -> Result<()> {
    let (Value::Text(table_name), Value::Text(column_name), Value::Blob(stat), Value::Text(kind)) = (
        row.get::<&Value>(0)?,
        row.get::<&Value>(1)?,
        row.get::<&Value>(2)?,
        row.get::<&Value>(3)?,
    ) else {
        return Ok(());
    };
    let Some(table) = schema.get_btree_table(NamespaceId::ROOT, table_name.as_str()) else {
        return Ok(());
    };
    if kind.as_str() == KIND_ROW_SAMPLE {
        // The row sample of a table has an empty name. A row with a name is
        // one that a later version wrote.
        if column_name.as_str().is_empty() {
            stats.set_row_sample(table_name.as_str(), stat);
        }
    } else if kind.as_str() == KIND_COLUMN && table.get_column(column_name.as_str()).is_some() {
        stats.set_column_stats(table_name.as_str(), column_name.as_str(), stat);
    }
    Ok(())
}

/// Apply a single `sqlite_stat1` row to the accumulating [`AnalyzeStats`].
/// Shared by the blocking and non-blocking scanners.
fn load_sqlite_stat1_row(
    row: &crate::vdbe::Row,
    schema: &Schema,
    stats: &mut AnalyzeStats,
) -> Result<()> {
    // Match SQLite's analysisLoader (sqlite3_exec / sqlite3_column_text):
    // skip rows with NULL tbl or stat and coerce non-NULL values to text
    // instead of failing the whole scan on a type mismatch.
    let Some(tbl_text) = row.get::<&Value>(0)?.cast_text_ref() else {
        return Ok(());
    };
    let (namespace, table_name) = schema.demangle_name(&tbl_text);
    let idx_name = row.get::<&Value>(1)?.cast_text_ref();
    let Some(stat) = row.get::<&Value>(2)?.cast_text_ref() else {
        return Ok(());
    };

    // Skip if table is not a regular B-tree.
    if schema.get_btree_table(namespace, table_name).is_none() {
        return Ok(());
    }
    let Some(numbers) = parse_stat_numbers(&stat) else {
        return Ok(());
    };
    if numbers.is_empty() {
        return Ok(());
    }
    // Match SQLite's analysisLoader: if idx is NULL or does not name an index
    // on this table, record the first number as the table's row count.
    let idx_name = idx_name.filter(|name| schema.get_index(namespace, table_name, name).is_some());
    let Some(idx_name) = idx_name else {
        if let Some(total_rows) = numbers.first().copied() {
            stats.table_stats_mut(namespace, table_name).row_count = Some(total_rows);
        }
        return Ok(());
    };

    let total_rows = numbers.first().copied();
    {
        let idx_stats = stats
            .table_stats_mut(namespace, table_name)
            .index_stats_mut(schema.ident_rules(), &idx_name);
        idx_stats.total_rows = total_rows;
        idx_stats.avg_rows_per_distinct_prefix = numbers.iter().skip(1).copied().collect();
    }

    // If we didn't see a table-level row yet, seed row_count from index stats.
    if let Some(total_rows) = total_rows {
        let table_stats = stats.table_stats_mut(namespace, table_name);
        if table_stats.row_count.is_none() {
            table_stats.row_count = Some(total_rows);
        }
    }
    Ok(())
}

fn parse_stat_numbers(stat: &str) -> Option<Vec<u64>> {
    stat.split_whitespace()
        .map(|s| s.parse::<u64>().ok())
        .collect()
}

/// Statistics accumulator for ANALYZE.
#[derive(Debug, Clone)]
pub struct StatAccum {
    /// Number of columns in the index (not including rowid)
    n_col: usize,
    /// Total number of rows seen
    n_row: u64,
    /// Distinct counts for each column prefix.
    /// distinct[i] = number of distinct values for columns 0..=i
    ///
    /// ANALYZE reads the accumulator from its blob for each row of the index,
    /// so the counts of most indexes stay on the stack.
    distinct: SmallVec<[u64; 4]>,
}

impl StatAccum {
    pub fn new(n_col: usize) -> Self {
        Self {
            n_col,
            n_row: 0,
            distinct: smallvec![0; n_col],
        }
    }

    /// Push a row, indicating which column (0-indexed) is the first to differ
    /// from the previous row. If this is the first row, pass 0.
    ///
    /// i_chng is the index of the leftmost column that changed:
    /// - 0 means column 0 changed (or first row)
    /// - 1 means columns 0 was same, column 1 changed
    /// - n_col means all columns were the same (duplicate row)
    pub fn push(&mut self, i_chng: usize) {
        self.n_row += 1;
        // Increment distinct counts for columns i_chng and onwards
        // because if column i changed, then prefixes (0..=i), (0..=i+1), etc. all have a new distinct value
        for i in i_chng..self.n_col {
            self.distinct[i] += 1;
        }
    }

    /// Get the stat1 string: "total avg1 avg2 ..."
    /// where avgN = ceil(total / distinctN)
    pub(crate) fn get_stat1(&self) -> String {
        if self.n_row == 0 {
            return String::new();
        }

        let mut parts = vec![self.n_row.to_string()];
        for &d in &self.distinct {
            let avg = if d > 0 {
                self.n_row.div_ceil(d)
            } else {
                self.n_row
            };
            parts.push(avg.to_string());
        }
        parts.join(" ")
    }

    /// Serialize to bytes for storage in a blob register.
    pub(crate) fn to_bytes(&self) -> crate::ValueBlob {
        let mut bytes =
            <crate::ValueBlob as TursoVecExt<u8>>::with_capacity(8 + 8 + 8 * self.n_col);
        bytes.extend_from_slice(&(self.n_col as u64).to_le_bytes());
        bytes.extend_from_slice(&self.n_row.to_le_bytes());
        for &d in &self.distinct {
            bytes.extend_from_slice(&d.to_le_bytes());
        }
        bytes
    }

    /// Deserialize from bytes.
    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 16 {
            return None;
        }
        let n_col = u64::from_le_bytes(bytes[0..8].try_into().ok()?) as usize;
        let n_row = u64::from_le_bytes(bytes[8..16].try_into().ok()?);

        if bytes.len() < 16 + 8 * n_col {
            return None;
        }
        let mut distinct = SmallVec::with_capacity(n_col);
        for i in 0..n_col {
            let start = 16 + i * 8;
            let d = u64::from_le_bytes(bytes[start..start + 8].try_into().ok()?);
            distinct.push(d);
        }
        Some(Self {
            n_col,
            n_row,
            distinct,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::parse_stat_numbers;

    #[test]
    fn parse_stat_numbers_basic() {
        assert_eq!(parse_stat_numbers("10 5 3 1").unwrap(), vec![10, 5, 3, 1]);
        assert_eq!(parse_stat_numbers("  42\t7 ").unwrap(), vec![42, 7]);
        assert!(parse_stat_numbers("abc 1").is_none());
    }
}
