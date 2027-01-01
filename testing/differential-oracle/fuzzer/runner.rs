//! Main simulation runner.
//!
//! This module orchestrates the simulation by:
//! 1. Creating both Turso and SQLite databases
//! 2. Generating and executing CREATE TABLE statements
//! 3. Generating statements (DML and DDL) using sql_gen
//! 4. Executing them on both databases
//! 5. Checking the differential oracle
//! 6. Re-introspecting schemas after DDL statements

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::Write;
use std::panic::RefUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use turso_core::ConnectOpts;
use turso_sqlite::SqliteDialect;

use anyhow::{Context, Result, bail};
use comfy_table::{Attribute, Cell, Color, ContentArrangement, Table};
use parking_lot::Mutex;
use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use sql_gen::{AvoidedGaps, KnownGap};
use turso_core::Database;

use crate::divergence::{Divergence, Failure, error_class};
use crate::engine_pair::{Checks, FOREIGN_KEYS_OFF};
use crate::findings::{Findings, KnownFailures, Origin};
use crate::fk_coverage::{FkCoverage, check_required_shapes};
use crate::generate::{
    GeneratedStatement, GeneratorKind, PropTestBackend, SqlGenBackend, SqlGenOptions, SqlGenerator,
    WeightProfile,
};
use crate::ivm::{IvmCreateOutcome, IvmState, collation_probe_bootstrap_sql};
use crate::memory::{MemorySimIO, SimIO};
use crate::oracle::{
    DifferentialOracle, HiddenRowids, OracleResult, QueryResult, check_differential,
    foreign_key_violations_differ, integrity_check_failure, table_snapshot_failure,
    transaction_ended,
};
use crate::schema::{Keys, SchemaIntrospector, TextRows, verify_schemas};
use crate::shrinker::Repro;
use crate::sqlite_lab::SqliteLab;
pub use sql_gen::TreeMode;
use turso_core::SessionRole;

const MAX_GENERATED_SQL_BYTES: usize = 64 * 1024;

/// The directory of the files that a run writes.
const OUT_DIR: &str = "simulator-output";

pub(crate) fn generated_sql_is_too_large(sql: &str) -> bool {
    sql.len() > MAX_GENERATED_SQL_BYTES
}

/// The sqlite_master query for one object kind in one database.
fn state_ddl_query(db: &str, kind: &str) -> String {
    let master = if db == "main" {
        "sqlite_master".to_string()
    } else {
        format!("{db}.sqlite_master")
    };
    format!("SELECT name, sql FROM {master} WHERE type='{kind}' AND sql IS NOT NULL")
}

/// Rewrite a stored CREATE statement so it recreates the object in the same
/// database it came from: temp tables and triggers get the TEMP keyword, temp
/// indexes and aux objects get a `temp.` or `aux.` prefix on the object name.
/// Generated names are simple unquoted identifiers, so a single textual
/// replacement is enough.
fn rewrite_state_ddl(db: &str, name: &str, sql: &str, keyword: &str) -> String {
    match (db, keyword) {
        // CREATE INDEX has no TEMP keyword.
        ("temp", "INDEX") | ("aux", _) => sql.replacen(
            &format!("{keyword} {name}"),
            &format!("{keyword} {db}.{name}"),
            1,
        ),
        ("temp", _) => sql.replacen("CREATE ", "CREATE TEMP ", 1),
        _ => sql.to_string(),
    }
}

/// Build a self-contained SQL script that reconstructs one engine's full state
/// (main, temp, and aux tables with all rows), followed by the failing
/// statement as a comment. `query` runs a text-only query against that engine.
/// With `foreign_keys`, the script inserts the data with foreign keys off,
/// so that the order of the tables does not matter. Then the script turns
/// foreign keys on, so that a replay runs with them on, as the run did.
fn build_state_dump(
    schema: &sql_gen::Schema,
    failing_sql: &str,
    query: &dyn Fn(&str) -> Vec<Vec<String>>,
    foreign_keys: bool,
) -> String {
    let mut out = String::new();
    out.push_str("-- Reconstructed engine state captured at an oracle failure.\n");
    out.push_str(&format!("{ATTACH_AUX};\n\n-- tables\n"));

    // Tables first, so the data inserts below have somewhere to go.
    for db in ["main", "temp", "aux"] {
        for row in query(&state_ddl_query(db, "table")) {
            out.push_str(&rewrite_state_ddl(db, &row[0], &row[1], "TABLE"));
            out.push_str(";\n");
        }
    }

    // Data. qualified_name() already carries the temp./aux. prefix.
    out.push_str("\n-- data\n");
    if foreign_keys {
        out.push_str("PRAGMA foreign_keys=OFF;\n");
    }
    for table in &schema.tables {
        if table.columns.is_empty() {
            continue;
        }
        let quoted: Vec<String> = table
            .columns
            .iter()
            .map(|c| format!("quote(\"{}\")", c.name))
            .collect();
        let qname = table.qualified_name();
        let insert_query = format!(
            "SELECT 'INSERT INTO {qname} VALUES(' || {} || ');' FROM {qname}",
            quoted.join(" || ',' || ")
        );
        for row in query(&insert_query) {
            out.push_str(&row[0]);
            out.push('\n');
        }
    }
    if foreign_keys {
        out.push_str("PRAGMA foreign_keys=ON;\n");
    }

    // Indexes and triggers last, so inserting the data above did not fire them.
    out.push_str("\n-- indexes and triggers\n");
    for db in ["main", "temp", "aux"] {
        for (kind, keyword) in [("index", "INDEX"), ("trigger", "TRIGGER")] {
            for row in query(&state_ddl_query(db, kind)) {
                out.push_str(&rewrite_state_ddl(db, &row[0], &row[1], keyword));
                out.push_str(";\n");
            }
        }
    }

    out.push_str("\n-- FAILING STATEMENT:\n-- ");
    out.push_str(failing_sql);
    out.push('\n');
    out
}

/// Configuration for the simulator.
#[derive(Debug, Clone)]
pub struct SimConfig {
    /// Random seed for deterministic execution.
    pub seed: u64,
    /// Number of tables to create.
    pub num_tables: usize,
    /// Number of columns per table.
    pub columns_per_table: usize,
    /// Number of statements to generate and execute.
    pub num_statements: usize,
    /// Whether to print verbose output.
    pub verbose: bool,
    /// Keep simulation databases
    pub keep_files: bool,
    /// Which SQL generator backend to use.
    pub generator: GeneratorKind,
    /// Whether to write a coverage report.
    pub coverage: bool,
    /// Coverage report tree mode.
    pub tree_mode: TreeMode,
    /// Whether to enable MVCC mode.
    pub mvcc: bool,
    /// Probability that each expression-list SELECT column is generated
    /// as a window function. 0.0 disables window-function generation
    /// entirely; values up to 1.0 weight the SELECT list heavily toward
    /// `func(...) OVER (...)` projections.
    pub window_function_probability: f64,
    /// Generate SELECT-only workloads whose CTE definitions are all recursive.
    pub recursive_cte_focus: bool,
    /// Named statement-weight mix to generate with.
    pub weight_profile: WeightProfile,
    /// Whether to enable IVM mode: create materialized views (Turso-only) and
    /// verify after every statement that each view equals a fresh evaluation
    /// of its defining query.
    pub ivm: bool,
    /// Run each SELECT again on Turso after stepping part of it and resetting
    /// it, and compare the rows with the first run.
    pub reexecution_check: bool,
    /// Run `PRAGMA integrity_check` on both engines after each committed
    /// write and at the end of the run, and require "ok".
    pub integrity_check: bool,
    /// Run with `PRAGMA foreign_keys=ON`, generate foreign keys and upserts,
    /// compare `PRAGMA foreign_key_check` of both engines after every
    /// statement, and compare the foreign keys of every table after DDL.
    pub foreign_keys: bool,
    /// In foreign key mode, fail a completed run in which no statement wrote
    /// to a table of a foreign key shape that the run must reach.
    pub require_fk_shapes: bool,
    /// The known gaps that generation steers around.
    pub avoided_gaps: AvoidedGaps,
    /// The time to shrink one failure.
    pub shrink_time_per_failure: Duration,
    /// The time to shrink all failures of the run. When it is
    /// used up, the run records the next failures without shrinking.
    pub shrink_time_for_run: Duration,
    /// The directory of the known failures. The run marks them in the
    /// findings that it writes after each failure.
    pub known_failures: PathBuf,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            seed: rand::rng().next_u64(),
            num_tables: 2,
            columns_per_table: 5,
            num_statements: 100,
            verbose: false,
            keep_files: false,
            generator: GeneratorKind::default(),
            coverage: false,
            tree_mode: TreeMode::default(),
            mvcc: false,
            window_function_probability: 0.0,
            recursive_cte_focus: false,
            weight_profile: WeightProfile::default(),
            ivm: false,
            reexecution_check: true,
            integrity_check: true,
            foreign_keys: false,
            require_fk_shapes: false,
            avoided_gaps: AvoidedGaps::all(),
            shrink_time_per_failure: Duration::from_secs(60),
            shrink_time_for_run: Duration::from_secs(300),
            known_failures: PathBuf::new(),
        }
    }
}

/// Statistics from a simulation run.
#[derive(Debug, Default)]
pub struct SimStats {
    /// Number of statements executed.
    pub statements_executed: usize,
    /// Number of statements skipped because EXPLAIN failed in at least one engine.
    pub(crate) statements_skipped: usize,
    /// Number of oracle warnings (e.g., LIMIT without ORDER BY mismatches).
    pub warnings: usize,
    /// Number of oracle failures.
    pub oracle_failures: usize,
    /// The distinct failures of the run.
    pub findings: Findings,
    /// How often the run started again with empty databases, after a
    /// failure that left the engines with different states.
    pub(crate) restarts: usize,
    /// Number of errors encountered.
    pub(crate) errors: usize,
    /// Correlated SELECTs checked with unnesting forced and disabled.
    unnesting_invariants_checked: usize,
    /// In foreign key mode, the writes to the tables of each foreign key
    /// shape.
    pub(crate) fk_coverage: Option<FkCoverage>,
    /// For each avoided known gap, how often avoiding it changed a choice of
    /// the generator, which shows what the avoidance costs in coverage.
    pub(crate) avoided_gaps: BTreeMap<KnownGap, usize>,
    /// For each known gap, how often the comparison accepted a difference
    /// that the gap causes.
    pub(crate) accepted_gap_differences: BTreeMap<KnownGap, usize>,
}

impl SimStats {
    /// The statistics of a run that has not started, with the time that
    /// `findings` allows for shrinking.
    pub(crate) fn with_findings(findings: Findings) -> Self {
        Self {
            findings,
            ..Self::default()
        }
    }

    /// Returns true if the simulation completed successfully (no failures).
    fn is_success(&self) -> bool {
        self.oracle_failures == 0
    }

    /// Create a colorful table displaying simulation results.
    fn to_table(&self, config: &SimConfig) -> Table {
        let mut table = Table::new();
        table.set_content_arrangement(ContentArrangement::Dynamic);

        // Header
        let status = if self.is_success() {
            Cell::new("PASSED")
                .fg(Color::Green)
                .add_attribute(Attribute::Bold)
        } else {
            Cell::new("FAILED")
                .fg(Color::Red)
                .add_attribute(Attribute::Bold)
        };

        table.set_header(vec![
            Cell::new("Simulation Results").add_attribute(Attribute::Bold),
            status,
        ]);

        // Config section
        table.add_row(vec![
            Cell::new("Seed").fg(Color::Cyan),
            Cell::new(config.seed),
        ]);
        table.add_row(vec![
            Cell::new("Target Statements").fg(Color::Cyan),
            Cell::new(config.num_statements),
        ]);

        // Results section
        table.add_row(vec![
            Cell::new("Statements Executed").fg(Color::Blue),
            Cell::new(self.statements_executed).fg(Color::Blue),
        ]);
        table.add_row(vec![
            Cell::new("Statements Skipped").fg(Color::Yellow),
            Cell::new(self.statements_skipped).fg(Color::Yellow),
        ]);

        // Warnings - yellow if any
        let warnings_cell = if self.warnings > 0 {
            Cell::new(self.warnings).fg(Color::Yellow)
        } else {
            Cell::new(self.warnings).fg(Color::Green)
        };
        table.add_row(vec![Cell::new("Warnings").fg(Color::Yellow), warnings_cell]);

        // Failures - red if any
        let failures_cell = if self.oracle_failures > 0 {
            Cell::new(self.oracle_failures)
                .fg(Color::Red)
                .add_attribute(Attribute::Bold)
        } else {
            Cell::new(self.oracle_failures).fg(Color::Green)
        };
        table.add_row(vec![
            Cell::new("Oracle Failures").fg(Color::Red),
            failures_cell,
        ]);

        table.add_row(vec![
            Cell::new("Distinct Failures").fg(Color::Red),
            Cell::new(self.findings.len()),
        ]);
        table.add_row(vec![
            Cell::new("Restarts after a failure").fg(Color::Blue),
            Cell::new(self.restarts),
        ]);

        // Errors - red if any
        let errors_cell = if self.errors > 0 {
            Cell::new(self.errors).fg(Color::Red)
        } else {
            Cell::new(self.errors).fg(Color::Green)
        };
        table.add_row(vec![Cell::new("Errors").fg(Color::Red), errors_cell]);
        table.add_row(vec![
            Cell::new("Unnesting invariants").fg(Color::Blue),
            Cell::new(self.unnesting_invariants_checked).fg(Color::Blue),
        ]);
        if let Some(fk_coverage) = &self.fk_coverage {
            fk_coverage.add_rows(&mut table);
        }
        for (gap, count) in &self.avoided_gaps {
            table.add_row(vec![
                Cell::new(format!("Avoided {gap:?}")).fg(Color::Magenta),
                Cell::new(count).fg(Color::Magenta),
            ]);
        }
        for (gap, count) in &self.accepted_gap_differences {
            table.add_row(vec![
                Cell::new(format!("Accepted {gap:?}")).fg(Color::Magenta),
                Cell::new(count).fg(Color::Magenta),
            ]);
        }

        table
    }

    /// Print the stats as a colorful table to stdout.
    pub(crate) fn print_table(&self, config: &SimConfig) {
        println!("\n{}", self.to_table(config));
    }
}

/// The main simulator.
pub struct Fuzzer {
    config: SimConfig,
    rng: RefCell<ChaCha8Rng>,
    turso_conn: Arc<turso_core::Connection>,
    sqlite_conn: rusqlite::Connection,
    #[expect(dead_code)]
    turso_db: Arc<Database>,
    /// In-memory IO for the Turso database.
    io: Arc<MemorySimIO>,
    /// Directory to save run artifacts
    pub out_dir: PathBuf,
    /// Captures panic hook info (location + backtrace) for the last panic.
    panic_context: Arc<Mutex<Option<String>>>,
    /// The index in the run of the first statement that these databases
    /// run. It is not 0 after a restart.
    first_statement: usize,
    /// The index of the statement that the run is at.
    current_statement: std::cell::Cell<usize>,
}

impl RefUnwindSafe for Fuzzer {}

/// The error that ends the work on one pair of databases: a failure, which
/// is in the findings already, left the engines with different states, so
/// no later comparison on them means anything. The run goes on with empty
/// databases.
#[derive(Debug)]
struct EnginesDiverged;

impl std::fmt::Display for EnginesDiverged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a failure left the engines with different states")
    }
}

impl std::error::Error for EnginesDiverged {}

/// Run `config.num_statements` statements and return the statistics with
/// the findings.
///
/// The run does not stop at a failure. After a failure of a query, the run
/// goes on with the same databases, because a query changes nothing. After
/// any other failure the engines can hold different data, so the run starts
/// again with empty databases, a new generator seed, and the statements
/// that are left.
///
/// An `Err` is an error of the fuzzer itself, not a difference between the
/// engines.
pub fn run(config: SimConfig) -> Result<SimStats> {
    let findings = Findings::new(config.shrink_time_per_failure, config.shrink_time_for_run)
        .saved_to(OUT_DIR.into(), KnownFailures::load(&config.known_failures)?);
    let mut stats = SimStats::with_findings(findings);
    let mut first_statement = 0;
    let result = loop {
        let fuzzer = Fuzzer::new_at(config.clone(), first_statement, stats.restarts)?;
        let end = fuzzer.run(&mut stats);
        let next_statement = fuzzer.current_statement.get() + 1;
        let restart = matches!(&end, Err(e) if e.is::<EnginesDiverged>())
            && next_statement < config.num_statements;
        if !restart {
            fuzzer.write_final_files();
            break match end {
                Err(e) if e.is::<EnginesDiverged>() => Ok(()),
                other => other,
            };
        }
        first_statement = next_statement;
        stats.restarts += 1;
    };
    // A run with a new failure reports the failure, not missing coverage.
    let result = result.and_then(|()| {
        if stats.findings.has_new() {
            return Ok(());
        }
        check_required_shapes(stats.fk_coverage.as_ref(), config.require_fk_shapes)
    });
    stats.print_table(&config);
    result.map(|()| stats)
}

impl Fuzzer {
    /// Create a new simulator with in-memory databases.
    ///
    /// Uses `MemorySimIO` for deterministic in-memory storage.
    pub fn new(config: SimConfig) -> Result<Self> {
        Self::new_at(config, 0, 0)
    }

    /// A simulator for the statements from `first_statement` on, after
    /// `restarts` restarts of the run. Each restart has its own generator
    /// seed, so it does not repeat the statements that led to the failure.
    fn new_at(config: SimConfig, first_statement: usize, restarts: usize) -> Result<Self> {
        let out_dir: PathBuf = OUT_DIR.into();
        let rng = ChaCha8Rng::seed_from_u64(
            config
                .seed
                .wrapping_add((restarts as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
        );

        if !out_dir.exists() {
            std::fs::create_dir_all(&out_dir)?;
        }

        if config.ivm && config.mvcc {
            bail!(
                "IVM mode is incompatible with MVCC (materialized views are not supported in MVCC mode)"
            );
        }

        // Create Turso in-memory database using MemorySimIO
        let io = Arc::new(MemorySimIO::new(config.seed));
        let opts = turso_core::DatabaseOpts::new()
            .with_attach(true)
            .with_views(config.ivm);

        let turso_db = Database::open_file_with_flags(
            io.clone(),
            out_dir.join("test.db").to_str().unwrap(),
            turso_core::OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )?;
        let turso_conn = turso_db.connect(ConnectOpts::new(SessionRole::Superuser))?;

        // Create SQLite in-memory database
        let sqlite_conn = if config.keep_files {
            let path = out_dir.join("test-sqlite.db");
            if path.exists() {
                std::fs::remove_file(&path)?;
            }
            rusqlite::Connection::open(path.to_str().unwrap())
        } else {
            rusqlite::Connection::open_in_memory()
        }
        .context("Failed to open SQLite database")?;

        // Attach an in-memory database on both connections
        turso_conn
            .execute(ATTACH_AUX)
            .context("Failed to ATTACH on Turso")?;
        sqlite_conn
            .execute(ATTACH_AUX, [])
            .context("Failed to ATTACH on SQLite")?;
        tracing::info!("Attached ':memory:' AS aux on both connections");

        // Enable MVCC after ATTACH (ATTACH is not supported in MVCC mode)
        if config.mvcc {
            turso_conn
                .execute("PRAGMA journal_mode = 'mvcc'")
                .context("Failed to enable MVCC mode")?;
        }

        if config.foreign_keys {
            Self::enable_foreign_keys(&turso_conn, &sqlite_conn)?;
        } else {
            // The SQLite of rusqlite has foreign keys on from the start and
            // Turso has them off. Both engines of a run start alike.
            sqlite_conn
                .execute(FOREIGN_KEYS_OFF, [])
                .context("Failed to turn foreign keys off on SQLite")?;
        }

        Ok(Self {
            config,
            rng: RefCell::new(rng),
            turso_conn,
            sqlite_conn,
            turso_db,
            io,
            out_dir,
            panic_context: Arc::new(Mutex::new(None)),
            first_statement,
            current_statement: std::cell::Cell::new(first_statement),
        })
    }

    /// Turn foreign keys on in both engines, and check that Turso can run
    /// `PRAGMA foreign_key_check`, which foreign key mode compares after
    /// every statement.
    fn enable_foreign_keys(
        turso_conn: &Arc<turso_core::Connection>,
        sqlite_conn: &rusqlite::Connection,
    ) -> Result<()> {
        turso_conn
            .execute(FOREIGN_KEYS_ON)
            .context("Failed to enable foreign keys on Turso")?;
        sqlite_conn
            .execute(FOREIGN_KEYS_ON, [])
            .context("Failed to enable foreign keys on SQLite")?;
        match DifferentialOracle::execute_turso(turso_conn, "PRAGMA foreign_key_check") {
            QueryResult::Error(error) => {
                bail!("Turso cannot run PRAGMA foreign_key_check: {error}")
            }
            QueryResult::Ok | QueryResult::Rows(_) => Ok(()),
        }
    }

    /// Whether the oracle compares the hidden rowids, see `HiddenRowids`.
    fn hidden_rowids(&self) -> HiddenRowids {
        HiddenRowids::for_run(self.config.mvcc, &self.config.avoided_gaps)
    }

    /// Whether schema introspection reads table keys: only foreign key mode
    /// uses them.
    fn schema_keys(&self) -> Keys {
        if self.config.foreign_keys {
            Keys::Read
        } else {
            Keys::Skip
        }
    }

    /// Persist the in-memory database files to disk.
    ///
    /// Writes `.db`, `.wal`, and `.log` files to the filesystem.
    pub fn persist_files(&self) -> Result<()> {
        self.io.persist_files()?;
        Ok(())
    }

    /// Introspect and return the current schema from the Turso
    /// database, including attached databases.
    ///
    /// Uses `from_turso_with_attached` so callers see the same view
    /// the internal schema verification path (`introspect_and_verify_schemas`)
    /// uses; otherwise the diff fuzzer's "my view of the schema" and
    /// "the schema I run integrity checks against" could silently
    /// diverge when attached databases are present.
    pub fn get_schema(&self) -> Result<sql_gen::Schema> {
        SchemaIntrospector::from_turso_with_attached(&self.turso_conn, self.schema_keys())
            .context("Failed to introspect Turso schema (with attached)")
    }

    /// Run the statements from `first_statement` on, until the last
    /// statement of the run or until a failure leaves the engines with
    /// different states ([`EnginesDiverged`]).
    fn run(&self, stats: &mut SimStats) -> Result<()> {
        let mut executed_sql = Vec::new();
        let mut coverage = None;

        let result = self.run_inner(stats, &mut executed_sql, &mut coverage);

        // Always write the SQL file, even on error.
        if let Err(e) = self.write_sql_file(&executed_sql) {
            tracing::warn!("Failed to write test.sql: {e}");
        }
        if self.config.coverage {
            if let Some(cov) = coverage {
                if let Err(e) = self.write_coverage_report(&cov) {
                    tracing::warn!("Failed to write coverage report: {e}");
                }
            }
        }
        result
    }

    /// Write the files that describe the databases at the end of the run:
    /// the database files with `keep_files`, and the schema.
    fn write_final_files(&self) {
        if self.config.keep_files {
            tracing::info!("Persisting database files to disk...");
            if let Err(e) = self.persist_files() {
                tracing::warn!("Failed to persist the database files: {e}");
            }
        }
        let written = self.get_schema().and_then(|schema| {
            let path = self.out_dir.join("schema.json");
            std::fs::write(&path, serde_json::to_string_pretty(&schema)?)?;
            tracing::info!("Wrote schema to {}", path.display());
            Ok(())
        });
        if let Err(e) = written {
            tracing::warn!("Failed to write the schema as JSON: {e}");
        }
    }

    /// Write the coverage report to simulator-output/coverage.txt
    fn write_coverage_report(&self, coverage: &sql_gen::Coverage) -> Result<()> {
        let report = coverage.report_with_mode(self.config.tree_mode);
        let full_path = self.out_dir.join("coverage.txt");
        std::fs::write(&full_path, report.to_string())?;
        tracing::info!("Wrote coverage report to {}", full_path.display());
        Ok(())
    }

    /// Write all executed SQL statements to test.sql
    fn write_sql_file(&self, statements: &[String]) -> Result<()> {
        // The statements of the first databases are in test.sql. After a
        // restart, the statements of the new databases are in a file with
        // the index of their first statement.
        let name = match self.first_statement {
            0 => "test.sql".to_string(),
            first => format!("test-from-statement-{first}.sql"),
        };
        let full_path = self.out_dir.join(name);
        let mut file = std::fs::File::create(full_path.clone())?;
        for sql in statements {
            writeln!(file, "{sql};")?;
        }
        tracing::info!(
            "Wrote {} statements to {}",
            statements.len(),
            full_path.display()
        );
        Ok(())
    }

    /// On an oracle failure, dump each engine's full state as reconstructable
    /// SQL (turso-state.sql, sqlite-state.sql). This captures main, temp, and
    /// aux tables with all rows, so a divergence that depends on accumulated
    /// state can be replayed as a small self-contained script. Returns the
    /// SQLite-side dump, which the shrinker uses as its replay baseline.
    fn dump_failure_state(&self, schema: &sql_gen::Schema, failing_sql: &str) -> String {
        let turso_conn = self.turso_conn.clone();
        let turso_query =
            move |sql: &str| dump_rows(SchemaIntrospector::turso_text_query(&turso_conn, sql));
        let turso_dump =
            build_state_dump(schema, failing_sql, &turso_query, self.config.foreign_keys);
        let sqlite_query = |sql: &str| {
            dump_rows(SchemaIntrospector::sqlite_text_query(
                &self.sqlite_conn,
                sql,
            ))
        };
        let sqlite_dump =
            build_state_dump(schema, failing_sql, &sqlite_query, self.config.foreign_keys);
        for (name, body) in [
            ("turso-state.sql", turso_dump.as_str()),
            ("sqlite-state.sql", sqlite_dump.as_str()),
        ] {
            let path = self.out_dir.join(name);
            if let Err(e) = std::fs::write(&path, body) {
                tracing::warn!("Failed to write {}: {e}", path.display());
            } else {
                tracing::info!("Wrote state dump to {}", path.display());
            }
        }
        sqlite_dump
    }

    /// The engine mode of the run, as findings name it.
    fn mode(&self) -> &'static str {
        if self.config.mvcc { "mvcc" } else { "" }
    }

    /// Put a failure of the statement `sql` with the findings of the run:
    /// mark the statement as failed in the history, dump both states, shrink
    /// the failure and give it its signature. `shrinkable` is false for a
    /// failure that a replay of the history on two engines cannot show: a
    /// materialized view, which only Turso has.
    fn record_failure(
        &self,
        stats: &mut SimStats,
        executed_sql: &mut Vec<String>,
        schema: &sql_gen::Schema,
        stmt: &GeneratedStatement,
        failure: &Failure,
        shrinkable: bool,
    ) {
        let sql = stmt.sql.as_str();
        let statement = self.current_statement.get();
        stats.oracle_failures += 1;
        if executed_sql.last().is_some_and(|last| last == sql) {
            executed_sql.pop();
        }
        tracing::error!("Oracle failure at statement {statement}: {failure}");
        if !self.config.verbose {
            tracing::error!("Failing SQL: {sql}");
        }
        let state_dump = self.dump_failure_state(schema, sql);

        let mut starts = Vec::new();
        if shrinkable {
            let with_statement = |script: &str| Repro::from_script(&format!("{script}\n{sql};\n"));
            // The dump is the state after the statement, which is the state
            // before it only for a query. The dump is shorter than the
            // history, so it comes first. It does not show a failure that
            // needs what a dump does not hold, for example the order in
            // which the rows were written.
            if stmt.is_read_only() {
                starts.extend(with_statement(&state_dump));
            }
            starts.extend(with_statement(&replay_history(executed_sql)));
        }
        executed_sql.push(format!("-- FAILED: {sql}"));

        let checks = Checks {
            rowids: self.hidden_rowids(),
            reexecution: self.config.reexecution_check,
            integrity: self.config.integrity_check && !self.config.mvcc,
        };
        let mut lab = SqliteLab::new(checks, self.config.mvcc, stmt.check_unnesting_invariant);
        let finding = stats.findings.record(
            &mut lab,
            &starts,
            failure,
            self.mode(),
            Origin {
                seed: self.config.seed,
                statement,
                sql: sql.to_string(),
            },
        );
        tracing::error!(
            "Finding {} ({} time(s) in this run): {}\n{}",
            finding.id,
            finding.occurrences,
            finding.signature,
            finding.repro.script()
        );
    }

    /// Whether the engines have the same transaction state and the same
    /// rows in every table of `schema`.
    fn states_agree(&self, schema: &sql_gen::Schema) -> bool {
        self.turso_conn.get_auto_commit() == self.sqlite_conn.is_autocommit()
            && table_snapshot_failure(
                &self.turso_conn,
                &self.sqlite_conn,
                schema,
                self.hidden_rowids(),
            )
            .is_none()
    }

    /// Run one statement the IVM mode adds on its own (not drawn from the
    /// generator) on both engines, then check every materialized view.
    fn run_ivm_statement(
        &self,
        ivm: &IvmState,
        schema: &sql_gen::Schema,
        sql: &str,
        label: &str,
        stats: &mut SimStats,
        executed_sql: &mut Vec<String>,
    ) -> Result<()> {
        let stmt = GeneratedStatement {
            sql: sql.to_string(),
            is_ddl: false,
            mutates_data: true,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
            turso_overflow_gap: None,
        };
        match check_differential(
            &self.turso_conn,
            &self.sqlite_conn,
            schema,
            &stmt,
            self.config.reexecution_check,
            self.hidden_rowids(),
        ) {
            OracleResult::Fail(failure) => {
                tracing::error!("{label} failed");
                self.record_failure(stats, executed_sql, schema, &stmt, &failure, true);
                return Err(EnginesDiverged.into());
            }
            OracleResult::Skipped(reason) => {
                executed_sql.push(format!("-- {label} SKIPPED ({reason}): {sql}"));
                return Ok(());
            }
            OracleResult::AcceptedGap(gap) => {
                unreachable!(
                    "the statement has no turso_overflow_gap, so the oracle cannot accept {gap:?}"
                )
            }
            OracleResult::Pass
            | OracleResult::PassWithUnnestingInvariant
            | OracleResult::Warning(_) => {}
        }
        executed_sql.push(format!("-- {label}"));
        executed_sql.push(sql.to_string());
        if let OracleResult::Fail(failure) = ivm.check_views(&self.turso_conn, &self.sqlite_conn) {
            tracing::error!("IVM invariant failed after {label}");
            self.record_failure(stats, executed_sql, schema, &stmt, &failure, false);
            return Err(EnginesDiverged.into());
        }
        Ok(())
    }

    fn run_inner(
        &self,
        stats: &mut SimStats,
        executed_sql: &mut Vec<String>,
        coverage_out: &mut Option<sql_gen::Coverage>,
    ) -> Result<()> {
        tracing::info!(
            "Starting simulation with seed={}, tables={}, statements={}, generator={:?}",
            self.config.seed,
            self.config.num_tables,
            self.config.num_statements,
            self.config.generator,
        );

        let mut generator: Box<dyn SqlGenerator> = match self.config.generator {
            GeneratorKind::SqlGen => {
                let seed: u64 = self.rng.borrow_mut().next_u64();
                Box::new(SqlGenBackend::new_with_options(
                    seed,
                    SqlGenOptions {
                        window_function_probability: self.config.window_function_probability,
                        profile: self.config.weight_profile,
                        ivm: self.config.ivm,
                        foreign_keys: self.config.foreign_keys,
                        dialect: sql_gen::Dialect::Sqlite,
                        avoided_gaps: self.config.avoided_gaps.clone(),
                        mvcc: self.config.mvcc,
                    },
                ))
            }
            GeneratorKind::SqlGenProp => {
                let seed_bytes: [u8; 32] = {
                    let mut bytes = [0u8; 32];
                    self.rng.borrow_mut().fill_bytes(&mut bytes);
                    bytes
                };
                Box::new(PropTestBackend::new_with_options(
                    seed_bytes,
                    self.config.recursive_cte_focus,
                    self.config.ivm,
                ))
            }
        };

        if self.config.foreign_keys {
            // The history is also a replay script, so it starts with the
            // foreign key setting of the run.
            executed_sql.push(FOREIGN_KEYS_ON.to_string());
            // A run that starts again with empty databases keeps its counts.
            stats
                .fk_coverage
                .get_or_insert_with(|| FkCoverage::new(sql_gen::Dialect::Sqlite));
        }
        let mut schema = self.introspect_and_verify_schemas()?;
        let mut ivm_state = self.config.ivm.then(IvmState::new);

        // Bootstrap the collation/mixed-type probe table on both engines, up
        // front, so it is an ordinary tracked table (read and written by the
        // regular generator too, not just the IVM-specific view generation)
        // for the rest of the run. See `ivm::collation_probe_bootstrap_sql`.
        if let Some(ivm) = ivm_state.as_mut() {
            let (create_sql, insert_sql) = collation_probe_bootstrap_sql();
            for sql in &create_sql {
                self.run_ivm_statement(
                    ivm,
                    &schema,
                    sql,
                    "IVM collation-probe setup",
                    stats,
                    executed_sql,
                )?;
            }
            schema = self.introspect_and_verify_schemas()?;
            for sql in &insert_sql {
                self.run_ivm_statement(
                    ivm,
                    &schema,
                    sql,
                    "IVM collation-probe setup",
                    stats,
                    executed_sql,
                )?;
            }
        }

        // Whether a statement wrote to either database since the last
        // integrity check. The check runs only in autocommit, so it sees
        // committed state and never runs inside a generated transaction.
        let mut unchecked_write = ivm_state.is_some();

        for i in self.first_statement..self.config.num_statements {
            self.current_statement.set(i);
            // In IVM mode, periodically create a materialized view over the
            // current schema. Turso-only: SQLite has no materialized views.
            // Only in autocommit, so a generated ROLLBACK can never undo a
            // view we keep checking for the rest of the run.
            if let Some(ivm) = ivm_state.as_mut() {
                if ivm.wants_view(i) && self.turso_conn.get_auto_commit() {
                    let outcome = {
                        let mut rng = self.rng.borrow_mut();
                        ivm.try_create_view(&self.turso_conn, &schema, &mut rng)
                    };
                    match outcome {
                        Some(IvmCreateOutcome::Created {
                            sql,
                            leaf_probes,
                            extra_setup,
                        }) => {
                            tracing::info!("IVM: created view: {sql}");
                            unchecked_write = true;
                            executed_sql.push("-- IVM (turso-only)".to_string());
                            for extra in &extra_setup {
                                executed_sql.push(extra.clone());
                            }
                            executed_sql.push(sql.clone());
                            // Check immediately so an initial-population bug is
                            // attributed to the creation, not to the next statement.
                            if let OracleResult::Fail(failure) =
                                ivm.check_views(&self.turso_conn, &self.sqlite_conn)
                            {
                                tracing::error!("IVM initial population failure");
                                self.record_failure(
                                    stats,
                                    executed_sql,
                                    &schema,
                                    &GeneratedStatement::replayed(&sql),
                                    &failure,
                                    false,
                                );
                                return Err(EnginesDiverged.into());
                            }
                            // Drive every possible base-table leaf through the
                            // maintenance graph at least once. A no-op UPDATE
                            // still captures a delete/insert pair for each row,
                            // exercising identity, arrangement, and
                            // cancellation paths without perturbing the
                            // generator's data distribution.
                            for probe_sql in &leaf_probes {
                                self.run_ivm_statement(
                                    ivm,
                                    &schema,
                                    probe_sql,
                                    "IVM leaf mutation probe",
                                    stats,
                                    executed_sql,
                                )?;
                            }
                        }
                        Some(IvmCreateOutcome::Rejected {
                            sql,
                            error,
                            must_create,
                        }) => {
                            tracing::warn!("IVM: view creation rejected: {sql}: {error}");
                            executed_sql.push(format!("-- IVM view rejected ({error}): {sql}"));
                            if must_create {
                                let failure = Failure::new(
                                    Divergence::TursoError(error_class(&error)),
                                    format!(
                                        "IVM composition unexpectedly rejected: {sql}\n{error}"
                                    ),
                                );
                                self.record_failure(
                                    stats,
                                    executed_sql,
                                    &schema,
                                    &GeneratedStatement::replayed(&sql),
                                    &failure,
                                    false,
                                );
                                return Err(EnginesDiverged.into());
                            }
                        }
                        None => {}
                    }
                }
                // Statements that fail in FAIL mode keep the rows written
                // before the error; drive them, with a savepoint, through an
                // explicit transaction. Only from autocommit, so the script
                // owns the whole transaction.
                if ivm.wants_fail_mode_transaction(i) && self.turso_conn.get_auto_commit() {
                    let script = {
                        let mut rng = self.rng.borrow_mut();
                        ivm.fail_mode_transaction(&self.turso_conn, &schema, &mut rng)
                    };
                    for sql in script.iter().flatten() {
                        unchecked_write = true;
                        self.run_ivm_statement(
                            ivm,
                            &schema,
                            sql,
                            "IVM FAIL-mode transaction",
                            stats,
                            executed_sql,
                        )?;
                    }
                }
                // Move the collation/mixed-type probe table's rows between
                // equal-but-not-identical classes, so the view's displayed
                // member keeps changing. Only from autocommit for the same
                // reason as the other IVM-driven statements above.
                if ivm.wants_collation_mutation(i) && self.turso_conn.get_auto_commit() {
                    let sql = ivm.next_collation_mutation();
                    unchecked_write = true;
                    self.run_ivm_statement(
                        ivm,
                        &schema,
                        &sql,
                        "IVM collation-probe mutation",
                        stats,
                        executed_sql,
                    )?;
                }
            }

            let in_transaction = !self.turso_conn.get_auto_commit();
            generator.set_transaction_open(in_transaction);
            let stmt = generator.generate(&schema)?;
            stats.avoided_gaps = generator.avoided_gap_counts();

            // A generated expression can branch into several subqueries at
            // each level. This occasionally produces hundreds of kilobytes of
            // SQL. Preparing such a statement uses enough recursive calls to
            // exhaust the process stack before either engine can return an
            // error. These statements add little useful coverage, so skip
            // them before passing them to either engine.
            if generated_sql_is_too_large(&stmt.sql) {
                stats.statements_skipped += 1;
                let reason = format!(
                    "Statement skipped because it is {} bytes; the limit is {MAX_GENERATED_SQL_BYTES} bytes",
                    stmt.sql.len()
                );
                push_warning_comments(executed_sql, i, &reason);
                tracing::debug!("Skipped generated statement {i}: {reason}");
                continue;
            }

            if self.config.verbose {
                let stmt_type = if stmt.is_ddl { "DDL" } else { "DML" };
                tracing::info!("Statement {} [{}]: {}", i, stmt_type, stmt.sql);
            }

            // Execute on both databases and check oracle.
            // catch_unwind so that a panic inside Turso still reports
            // stats and the offending SQL instead of just a stack trace.
            let ctx = Arc::clone(&self.panic_context);
            let prev_hook = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                let bt = std::backtrace::Backtrace::force_capture();
                *ctx.lock() = Some(format!("{info}\n{bt}"));
            }));

            let ivm_ref = ivm_state.as_ref();
            let oracle_result = std::panic::catch_unwind(|| {
                let result = check_differential(
                    &self.turso_conn,
                    &self.sqlite_conn,
                    &schema,
                    &stmt,
                    self.config.reexecution_check,
                    self.hidden_rowids(),
                );
                if result.is_fail() {
                    return result;
                }
                // The IVM invariant is checked after every statement: view
                // maintenance runs at commit, but mid-transaction reads must
                // also agree with the defining query (same uncommitted snapshot).
                if let Some(ivm) = ivm_ref {
                    let ivm_result = ivm.check_views(&self.turso_conn, &self.sqlite_conn);
                    if ivm_result.is_fail() {
                        return ivm_result;
                    }
                }
                result
            });

            std::panic::set_hook(prev_hook);

            let oracle_result = match oracle_result {
                Ok(result) => result,
                Err(panic) => {
                    let msg = panic
                        .downcast_ref::<&str>()
                        .map(|s| s.to_string())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "Unknown panic".to_string());
                    let context = self.panic_context.lock().take().unwrap_or_default();
                    tracing::error!("Panic at statement {i}: {msg}");
                    tracing::error!("Backtrace:\n{context}");
                    let failure = Failure::new(
                        Divergence::Panic(error_class(&msg)),
                        format!(
                            "Panic during statement {i}: {msg}\n  SQL: {}\n{context}",
                            stmt.sql
                        ),
                    );
                    self.record_failure(stats, executed_sql, &schema, &stmt, &failure, true);
                    // A panic can leave Turso in any state.
                    return Err(EnginesDiverged.into());
                }
            };

            match oracle_result {
                OracleResult::Pass => {
                    stats.statements_executed += 1;
                    executed_sql.push(stmt.sql.clone());
                }
                OracleResult::PassWithUnnestingInvariant => {
                    stats.statements_executed += 1;
                    stats.unnesting_invariants_checked += 1;
                    executed_sql.push(stmt.sql.clone());
                }
                OracleResult::Skipped(reason) => {
                    stats.statements_skipped += 1;
                    push_warning_comments(executed_sql, i, &reason);
                    executed_sql.push(format!("-- SKIPPED: {}", stmt.sql));
                    tracing::debug!("Skipped generated statement {i}: {reason}");
                    continue;
                }
                OracleResult::AcceptedGap(gap) => {
                    stats.statements_executed += 1;
                    *stats.accepted_gap_differences.entry(gap).or_default() += 1;
                    // SQLite did not run the statement, so a replay of the
                    // history must not run it either.
                    executed_sql.push(format!("-- KNOWN GAP {gap:?}: {}", stmt.sql));
                    tracing::debug!("Accepted known gap {gap:?} at statement {i}");
                    continue;
                }
                OracleResult::Warning(reason) => {
                    stats.statements_executed += 1;
                    stats.warnings += 1;
                    push_warning_comments(executed_sql, i, &reason);
                    executed_sql.push(stmt.sql.clone());
                    tracing::warn!("Oracle warning at statement {i}: {reason}");
                }
                OracleResult::Fail(failure) => {
                    let shrinkable = failure.divergence != Divergence::MaterializedView;
                    self.record_failure(stats, executed_sql, &schema, &stmt, &failure, shrinkable);
                    // A query changed nothing, so the databases are still
                    // good for the next statement. The comparison of the
                    // tables makes sure of it.
                    if stmt.is_read_only() && self.states_agree(&schema) {
                        continue;
                    }
                    return Err(EnginesDiverged.into());
                }
            }

            if let Some(fk_coverage) = &mut stats.fk_coverage {
                fk_coverage.record(&schema, stmt.written_table.as_deref());
            }

            if self.config.foreign_keys {
                if let Some(diff) = foreign_key_violations_differ(
                    &self.turso_conn,
                    &self.sqlite_conn,
                    self.hidden_rowids(),
                ) {
                    let failure = Failure::new(
                        Divergence::ForeignKeys,
                        format!(
                            "PRAGMA foreign_key_check differs after statement {i}:\n  SQL: {}\n{diff}",
                            stmt.sql
                        ),
                    );
                    self.record_failure(stats, executed_sql, &schema, &stmt, &failure, true);
                    return Err(EnginesDiverged.into());
                }
            }

            let rollback_ended_transaction = transaction_ended(&self.turso_conn, in_transaction);
            unchecked_write |= stmt.is_ddl || stmt.mutates_data || rollback_ended_transaction;
            if unchecked_write && self.turso_conn.get_auto_commit() {
                unchecked_write = false;
                if let Some(failure) = self.integrity_failure(&format!("statement {i}")) {
                    self.record_failure(stats, executed_sql, &schema, &stmt, &failure, true);
                    return Err(EnginesDiverged.into());
                }
            }
            if stmt.is_ddl || rollback_ended_transaction {
                schema = match self.introspect_and_verify_schemas() {
                    Ok(schema) => schema,
                    Err(e) => {
                        let failure = Failure::new(
                            Divergence::Schema,
                            format!(
                                "Schema mismatch after DDL statement {i} ({}): {e:#}",
                                stmt.sql
                            ),
                        );
                        self.record_failure(stats, executed_sql, &schema, &stmt, &failure, true);
                        return Err(EnginesDiverged.into());
                    }
                };
                tracing::debug!(
                    "Schema updated after DDL: {} tables, {} indexes",
                    schema.tables.len(),
                    schema.indexes.len()
                );
            }
        }

        if let Some(failure) = self.integrity_failure("the last statement") {
            // The statement that broke a database is one of the history, so
            // the last of them stands for the failure.
            let last = executed_sql
                .iter()
                .rposition(|sql| !sql.trim_start().starts_with("--"))
                .map(|at| executed_sql.remove(at))
                .unwrap_or_else(|| "SELECT 1".to_string());
            let stmt = GeneratedStatement::replayed(&last);
            self.record_failure(stats, executed_sql, &schema, &stmt, &failure, true);
            return Err(EnginesDiverged.into());
        }

        *coverage_out = generator.take_coverage();

        Ok(())
    }

    /// Run `PRAGMA integrity_check` on both databases. Returns the failure
    /// when either reports corruption. `after` names the statement the check
    /// follows, for the failure message.
    fn integrity_failure(&self, after: &str) -> Option<Failure> {
        if !self.config.integrity_check || self.config.mvcc {
            return None;
        }
        tracing::debug!("Running integrity check after {after}");
        integrity_check_failure(&self.turso_conn, &self.sqlite_conn).map(|reason| {
            Failure::new(
                Divergence::Integrity,
                format!("integrity check after {after}: {reason}"),
            )
        })
    }

    /// Introspect schemas from both databases and verify they match.
    fn introspect_and_verify_schemas(&self) -> Result<sql_gen::Schema> {
        verify_schemas(&self.turso_conn, &self.sqlite_conn, self.schema_keys())
    }
}

/// The rows of a state dump query with NULL as an empty string. The dump is
/// best effort, so a query that fails gives no rows.
fn dump_rows(rows: Result<TextRows>) -> Vec<Vec<String>> {
    match rows {
        Ok(rows) => rows
            .into_iter()
            .map(|row| row.into_iter().map(Option::unwrap_or_default).collect())
            .collect(),
        Err(e) => {
            tracing::warn!("State dump query failed: {e:#}");
            Vec::new()
        }
    }
}

/// The statement that turns foreign keys on in foreign key mode.
const FOREIGN_KEYS_ON: &str = "PRAGMA foreign_keys=ON";

/// The statement that attaches the `aux` database on both engines.
const ATTACH_AUX: &str = "ATTACH ':memory:' AS aux";

/// The executed statements as a replay script. Comment lines (skipped and
/// warning markers) that the runner interleaves are left out. The run
/// attached `aux` before its first statement, so the script does too; in
/// foreign key mode the history itself starts with `FOREIGN_KEYS_ON`.
fn replay_history(executed_sql: &[String]) -> String {
    std::iter::once(ATTACH_AUX)
        .chain(
            executed_sql
                .iter()
                .map(String::as_str)
                .filter(|s| !s.trim_start().starts_with("--")),
        )
        .map(|s| format!("{s};\n"))
        .collect()
}

fn push_warning_comments(executed_sql: &mut Vec<String>, stmt_idx: usize, reason: &str) {
    for (line_idx, line) in reason.lines().enumerate() {
        executed_sql.push(format!(
            "-- WARNING stmt={stmt_idx} line={line_idx}: {line}"
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_sim_config_default() {
        let config = SimConfig::default();
        // seed is now randomly generated by default
        assert!(config.seed > 0);
        assert_eq!(config.num_tables, 2);
        assert_eq!(config.num_statements, 100);
    }

    #[test]
    fn test_simulator_creation() {
        let config = SimConfig {
            seed: 12345,
            num_tables: 1,
            columns_per_table: 3,
            num_statements: 10,
            verbose: false,
            keep_files: false,
            generator: GeneratorKind::default(),
            coverage: false,
            tree_mode: TreeMode::default(),
            mvcc: false,
            window_function_probability: 0.0,
            recursive_cte_focus: false,
            weight_profile: WeightProfile::default(),
            ivm: false,
            reexecution_check: true,
            integrity_check: true,
            foreign_keys: false,
            require_fk_shapes: false,
            avoided_gaps: AvoidedGaps::all(),
            ..SimConfig::default()
        };
        let sim = Fuzzer::new(config);
        assert!(sim.is_ok());
    }

    #[test]
    fn test_push_warning_comments_multiline() {
        let mut out = Vec::new();
        push_warning_comments(&mut out, 465, "first\nsecond");
        assert_eq!(out[0], "-- WARNING stmt=465 line=0: first");
        assert_eq!(out[1], "-- WARNING stmt=465 line=1: second");
    }

    #[test]
    fn test_state_dump_replays_temp_indexes() {
        // The fuzzer creates temp indexes with the schema name before the
        // index name, because CREATE INDEX has no TEMP keyword.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TEMP TABLE tbl_a (c1, c2);
             CREATE UNIQUE INDEX temp.idx_unique ON tbl_a (c1);
             CREATE INDEX temp.idx_plain ON tbl_a (c2);",
        )
        .unwrap();
        let query = |sql: &str| dump_rows(SchemaIntrospector::sqlite_text_query(&conn, sql));
        let dump = build_state_dump(&sql_gen::Schema::default(), "SELECT 1", &query, false);

        let pair = crate::engine_pair::EnginePair::build_strict(&dump).unwrap();
        for sql in ["DROP INDEX temp.idx_unique", "DROP INDEX temp.idx_plain"] {
            let (turso, sqlite) = pair.run_both(sql);
            assert!(
                !turso.is_error() && !sqlite.is_error(),
                "{sql}: turso {turso:?}, sqlite {sqlite:?}"
            );
        }
    }

    #[test]
    fn foreign_key_state_dump_replays_with_foreign_keys_on() {
        // The dump inserts rows in table-name order, so the child "c" comes
        // before its parent "p".
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE p (id INTEGER PRIMARY KEY);
             CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id));
             INSERT INTO p VALUES (1);
             INSERT INTO c VALUES (1, 1);",
        )
        .unwrap();
        let schema = SchemaIntrospector::from_sqlite_with_attached(&conn, Keys::Read).unwrap();
        let query = |sql: &str| dump_rows(SchemaIntrospector::sqlite_text_query(&conn, sql));
        let dump = build_state_dump(&schema, "SELECT 1", &query, true);

        let pair = crate::engine_pair::EnginePair::build_strict(&dump).unwrap();
        let (turso, sqlite) = pair.run_both("DELETE FROM p");
        assert!(
            turso.is_error() && sqlite.is_error(),
            "the replay must enforce foreign keys: turso {turso:?}, sqlite {sqlite:?}"
        );
    }

    #[test]
    fn foreign_key_history_replays_with_foreign_keys_on() {
        let executed = [
            FOREIGN_KEYS_ON.to_string(),
            "CREATE TABLE p (id INTEGER PRIMARY KEY)".to_string(),
            "-- SKIPPED: SELECT 1".to_string(),
            "CREATE TABLE c (pid INTEGER REFERENCES p(id))".to_string(),
        ];
        // Without the mode line the engines would differ here: the bundled
        // SQLite enforces foreign keys by default, and Turso does not.
        let history = replay_history(&executed);
        let pair = crate::engine_pair::EnginePair::build_from_history(&history).unwrap();
        let (turso, sqlite) = pair.run_both("INSERT INTO c VALUES (1)");
        assert!(
            turso.is_error() && sqlite.is_error(),
            "the replay must enforce foreign keys: turso {turso:?}, sqlite {sqlite:?}"
        );
    }

    #[test]
    fn statements_over_64_kib_are_too_large() {
        assert!(!generated_sql_is_too_large(
            &"x".repeat(MAX_GENERATED_SQL_BYTES)
        ));
        assert!(generated_sql_is_too_large(
            &"x".repeat(MAX_GENERATED_SQL_BYTES + 1)
        ));
    }
}
