//! The PostgreSQL mode loop: generate a statement, run it on tursopg and on
//! PostgreSQL, compare, and check the state of both databases.

use std::io::Write;
use std::panic::AssertUnwindSafe;
use std::path::Path;

use anyhow::{Context, Result};
use rand::{Rng, RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;

use super::engine::{Engine, Outcome, PostgresEngine, StepResult, TursoEngine, TxState};
use super::introspect::{
    Catalog, DEFAULT_SCHEMA, SCHEMAS, catalog_to_schema, compare_catalogs, quote, read_catalog,
};
use super::oracle::{Verdict, compare_row_multisets, compare_steps};
use crate::fk_coverage::{FkCoverage, check_required_shapes};
use crate::generate::{
    GeneratedStatement, SqlGenBackend, SqlGenOptions, SqlGenerator, WeightProfile,
};
use crate::runner::{SimConfig, SimStats, generated_sql_is_too_large};
use sql_gen::{AvoidedGaps, Dialect, KnownGap};

/// Configuration of a PostgreSQL mode run.
#[derive(Debug, Clone)]
pub struct PgSimConfig {
    /// Random seed for deterministic generation.
    pub seed: u64,
    /// Number of statements to generate and execute.
    pub num_statements: usize,
    /// Log every statement.
    pub verbose: bool,
    /// Named statement-weight mix to generate with.
    pub weight_profile: WeightProfile,
    /// Generate foreign keys, upserts and values that hit parent keys.
    /// PostgreSQL always enforces foreign keys, and the runner turns them on
    /// in tursopg, whatever this flag is.
    pub foreign_keys: bool,
    /// With `foreign_keys`, fail a completed run in which no statement wrote
    /// to a table of a foreign key shape that the run must reach.
    pub require_fk_shapes: bool,
    /// The PostgreSQL server to compare against, as a `postgres://` URL.
    pub dsn: String,
    /// Probability that the next statement in an aborted transaction is a
    /// generated statement, which must fail with 25P02, instead of ROLLBACK,
    /// ROLLBACK TO SAVEPOINT or COMMIT.
    pub aborted_transaction_statement_probability: f64,
    /// The known gaps that generation steers around and the comparison
    /// accepts.
    pub avoided_gaps: AvoidedGaps,
}

impl PgSimConfig {
    /// The configuration with the default probabilities.
    pub fn new(seed: u64, num_statements: usize, dsn: String) -> Self {
        Self {
            seed,
            num_statements,
            verbose: false,
            weight_profile: WeightProfile::default(),
            foreign_keys: false,
            require_fk_shapes: false,
            dsn,
            aborted_transaction_statement_probability: 0.2,
            avoided_gaps: AvoidedGaps::all(),
        }
    }
}

/// The name of the PostgreSQL database of one run. The process id keeps
/// parallel runs with the same seed apart.
pub fn database_name(seed: u64) -> String {
    format!("dfz_{seed}_{}", std::process::id())
}

/// The statements that prepare both databases before the first generated
/// statement.
pub fn setup_statements() -> Vec<String> {
    SCHEMAS
        .iter()
        .filter(|schema| **schema != DEFAULT_SCHEMA)
        .map(|schema| format!("CREATE SCHEMA {schema}"))
        .collect()
}

/// Run the PostgreSQL mode. Always writes `test.sql` and, when the schema is
/// known, `schema.json` to `out_dir`.
pub fn run(config: &PgSimConfig, out_dir: &Path) -> Result<SimStats> {
    std::fs::create_dir_all(out_dir)?;
    tracing::info!("Starting PostgreSQL mode with config: {config:?}");
    let mut stats = SimStats::default();
    let mut history = History::new(config);
    let result = run_inner(config, &mut stats, &mut history);
    // A run that stopped on a failure reports the failure, not missing
    // coverage.
    let (result, schema) = match result {
        Ok(schema) => (
            check_required_shapes(stats.fk_coverage.as_ref(), config.require_fk_shapes),
            Some(schema),
        ),
        Err(failure) => {
            history.fail(&failure.message);
            (Err(failure.error), failure.schema)
        }
    };
    if let Err(e) = history.write(&out_dir.join("test.sql")) {
        tracing::warn!("Failed to write test.sql: {e:#}");
    }
    if let Some(schema) = schema {
        match serde_json::to_string_pretty(&schema) {
            Ok(json) => {
                if let Err(e) = std::fs::write(out_dir.join("schema.json"), json) {
                    tracing::warn!("Failed to write schema.json: {e}");
                }
            }
            Err(e) => tracing::warn!("Failed to serialize the schema: {e}"),
        }
    }
    let table_config = SimConfig {
        seed: config.seed,
        num_statements: config.num_statements,
        ..SimConfig::default()
    };
    stats.print_table(&table_config);
    result.map(|()| stats)
}

/// A failed run: the error to return, the message for `test.sql`, and the
/// last schema.
struct Failure {
    error: anyhow::Error,
    message: String,
    schema: Option<sql_gen::Schema>,
}

fn run_inner(
    config: &PgSimConfig,
    stats: &mut SimStats,
    history: &mut History,
) -> std::result::Result<sql_gen::Schema, Box<Failure>> {
    let harness = |error: anyhow::Error, schema: Option<sql_gen::Schema>| {
        Box::new(Failure {
            message: format!("harness error: {error:#}"),
            error,
            schema,
        })
    };
    let mut rng = ChaCha8Rng::seed_from_u64(config.seed);
    let mut generator = SqlGenBackend::new_with_options(
        rng.next_u64(),
        SqlGenOptions {
            window_function_probability: 0.0,
            profile: config.weight_profile,
            ivm: false,
            foreign_keys: config.foreign_keys,
            dialect: sql_gen::Dialect::Postgres,
            avoided_gaps: config.avoided_gaps.clone(),
            mvcc: false,
        },
    );

    if config.foreign_keys {
        stats.fk_coverage = Some(FkCoverage::new(sql_gen::Dialect::Postgres));
    }

    let mut session = PgSession::start(
        &config.dsn,
        &database_name(config.seed),
        config.avoided_gaps.clone(),
        history,
    )
    .map_err(|e| harness(e, None))?;

    for i in 0..config.num_statements {
        let schema = session.schema().clone();
        // After a rolled back or failed DDL statement, the generator's
        // record of the declared column types is out of date, and a value
        // that does not fit its column fails in PostgreSQL only. So read the
        // declared types from the catalog.
        for (table, column, type_name) in session.catalog().column_type_names() {
            generator.set_column_type_name(&table, column, &type_name);
        }
        let stmt = if session.tx() == TxState::Aborted
            && !rng.random_bool(config.aborted_transaction_statement_probability)
        {
            recovery_statement(&mut rng, &session.savepoints)
        } else {
            generator.set_transaction_open(session.tx() != TxState::Idle);
            generator
                .generate(&schema)
                .map_err(|e| harness(e, Some(schema.clone())))?
        };
        stats.avoided_gaps = generator.avoided_gap_counts();

        if generated_sql_is_too_large(&stmt.sql) {
            stats.statements_skipped += 1;
            history.comment(&format!("SKIPPED (too large): {} bytes", stmt.sql.len()));
            continue;
        }
        if config.verbose {
            tracing::info!("Statement {i}: {}", stmt.sql);
        }

        let report = session
            .step(&stmt, history, stats.fk_coverage.as_mut())
            .map_err(|e| harness(e, Some(schema.clone())))?;
        match report.verdict {
            Verdict::Match => stats.statements_executed += 1,
            Verdict::KnownGap(gap) => {
                stats.statements_executed += 1;
                *stats.accepted_gap_differences.entry(gap.gap).or_default() += 1;
                history.comment(&format!(
                    "KNOWN GAP {:?}: postgres {}, tursopg {}",
                    gap.gap, gap.postgres, gap.turso
                ));
            }
            Verdict::Warning(reason) => {
                stats.statements_executed += 1;
                stats.warnings += 1;
                history.comment(&format!("WARNING: {reason}"));
                tracing::warn!("Oracle warning at statement {i}: {reason}");
            }
            Verdict::Mismatch(reason) => {
                stats.oracle_failures += 1;
                let message = format!(
                    "statement {i}: {}\npostgres: {:?}\ntursopg:  {:?}\n{reason}",
                    stmt.sql, report.postgres, report.turso
                );
                tracing::error!("Oracle failure at {message}");
                return Err(Box::new(Failure {
                    error: anyhow::anyhow!("Oracle failure at {message}"),
                    message,
                    schema: Some(session.schema().clone()),
                }));
            }
        }
        if matches!(report.postgres.outcome, Outcome::Error { .. }) {
            stats.errors += 1;
        }
    }
    Ok(session.schema().clone())
}

/// A statement that ends an aborted transaction or returns it to a
/// savepoint.
fn recovery_statement(rng: &mut ChaCha8Rng, savepoints: &[String]) -> GeneratedStatement {
    let sql = match (rng.random_range(0..4), savepoints.is_empty()) {
        (0 | 1, false) => format!(
            "ROLLBACK TO SAVEPOINT {}",
            savepoints[rng.random_range(0..savepoints.len())]
        ),
        (0..=2, _) => "ROLLBACK".to_string(),
        _ => "COMMIT".to_string(),
    };
    GeneratedStatement {
        sql,
        // These statements undo changes to data and to the schema.
        is_ddl: true,
        mutates_data: true,
        has_unordered_limit: false,
        unordered_limit_reason: None,
        check_unnesting_invariant: false,
        written_table: None,
        turso_overflow_gap: None,
    }
}

/// The result of one statement on both engines.
#[derive(Debug)]
pub struct StepReport {
    pub postgres: StepResult,
    pub turso: StepResult,
    /// The verdict on the statement and on the state checks after it.
    pub verdict: Verdict,
}

/// Both engines with the same history, and what the fuzzer knows about them.
pub struct PgSession {
    postgres: PostgresEngine,
    turso: TursoEngine,
    catalog: Catalog,
    schema: sql_gen::Schema,
    tx: TxState,
    /// Savepoints that a statement created in the current transaction, for
    /// recovery statements. Some may be gone after RELEASE or ROLLBACK TO;
    /// a recovery statement on them is still a valid comparison.
    savepoints: Vec<String>,
    /// The schema may have changed since the last introspection.
    schema_unchecked: bool,
    /// The data may have changed since the last table comparison.
    data_unchecked: bool,
    /// The known gaps that the comparison accepts.
    avoided_gaps: AvoidedGaps,
}

impl PgSession {
    /// Open both engines, run the setup statements on both, and read the
    /// first schema. `history` receives the setup statements. The
    /// comparison accepts the differences of the gaps in `avoided_gaps`.
    pub fn start(
        dsn: &str,
        database: &str,
        avoided_gaps: AvoidedGaps,
        history: &mut History,
    ) -> Result<Self> {
        let turso = TursoEngine::open()?;
        let postgres = PostgresEngine::create(
            dsn,
            database,
            avoided_gaps.contains(KnownGap::TursopgComparesTextAsBytes),
        )?;
        tracing::info!("Created PostgreSQL database {}", postgres.database());
        let mut session = Self {
            postgres,
            turso,
            catalog: Catalog::default(),
            schema: sql_gen::Schema::default(),
            tx: TxState::Idle,
            savepoints: Vec::new(),
            schema_unchecked: true,
            data_unchecked: true,
            avoided_gaps,
        };
        for sql in setup_statements() {
            history.statement(&sql);
            let report = session.run_on_both(&sql)?;
            for result in [&report.0, &report.1] {
                if result.outcome != Outcome::Command {
                    anyhow::bail!("setup statement `{sql}` failed: {result:?}");
                }
            }
        }
        session
            .check_state()
            .context("the engines differ after setup")?;
        Ok(session)
    }

    /// The generator's schema, as PostgreSQL reported it last.
    pub fn schema(&self) -> &sql_gen::Schema {
        &self.schema
    }

    /// PostgreSQL's catalog, as read last.
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The transaction state after the last statement.
    pub fn tx(&self) -> TxState {
        self.tx
    }

    /// Run `stmt` on both engines and compare. After a statement that may
    /// change data or the schema, and outside an aborted transaction, also
    /// compare the schemas, every table and every foreign key's orphan count.
    /// `history` receives the statement, and `coverage` counts it as a write
    /// to its table when PostgreSQL ran it. `Err` is a harness failure.
    pub fn step(
        &mut self,
        stmt: &GeneratedStatement,
        history: &mut History,
        coverage: Option<&mut FkCoverage>,
    ) -> Result<StepReport> {
        history.statement(&stmt.sql);
        let (postgres, turso) = self.run_on_both(&stmt.sql)?;
        let mut verdict = compare_steps(
            &stmt.sql,
            &postgres,
            &turso,
            stmt.has_unordered_limit,
            &self.avoided_gaps,
        );
        if matches!(verdict, Verdict::Mismatch(_)) {
            return Ok(StepReport {
                postgres,
                turso,
                verdict,
            });
        }

        // In an aborted transaction, PostgreSQL does not run a statement that
        // writes: it fails it with 25P02.
        let ran = !matches!(
            &postgres.outcome,
            Outcome::Error { sqlstate, .. } if sqlstate == "25P02"
        );
        match coverage {
            Some(coverage) if ran => coverage.record(&self.schema, stmt.written_table.as_deref()),
            Some(_) | None => {}
        }

        // Leaving an aborted transaction undoes its changes, also through a
        // COMMIT, which the generator does not mark as undoing anything.
        let undid_aborted_transaction =
            self.tx == TxState::Aborted && postgres.tx != TxState::Aborted;
        self.tx = postgres.tx;
        match self.tx {
            TxState::Idle => self.savepoints.clear(),
            TxState::Active | TxState::Aborted => {
                if let (Outcome::Command, Some(name)) =
                    (&postgres.outcome, stmt.sql.strip_prefix("SAVEPOINT "))
                {
                    self.savepoints.push(name.trim().to_string());
                }
            }
        }
        self.schema_unchecked |= stmt.is_ddl || undid_aborted_transaction;
        self.data_unchecked |= stmt.is_ddl || stmt.mutates_data || undid_aborted_transaction;
        // In an aborted transaction every query fails with 25P02, so the
        // checks wait until the transaction is rolled back.
        if self.tx != TxState::Aborted {
            if let Err(e) = self.check_state() {
                verdict = Verdict::Mismatch(format!("{e:#}"));
            }
        }
        Ok(StepReport {
            postgres,
            turso,
            verdict,
        })
    }

    /// Run `sql` on both engines. A panic in tursopg is an outcome, so the
    /// run reports it with the statement history.
    fn run_on_both(&mut self, sql: &str) -> Result<(StepResult, StepResult)> {
        let postgres = self.postgres.run(sql)?;
        let turso = match std::panic::catch_unwind(AssertUnwindSafe(|| self.turso.run(sql))) {
            Ok(result) => result?,
            Err(panic) => {
                let message = panic
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "unknown panic".to_string());
                anyhow::bail!("tursopg panicked: {message}");
            }
        };
        Ok((postgres, turso))
    }

    /// Compare the schemas and the data, as far as they may have changed.
    fn check_state(&mut self) -> Result<()> {
        if self.schema_unchecked {
            let postgres = read_catalog(&mut self.postgres, &self.avoided_gaps)?;
            let turso = read_catalog(&mut self.turso, &self.avoided_gaps)?;
            if let Some(diff) = compare_catalogs(&postgres, &turso, &self.avoided_gaps) {
                anyhow::bail!("the schemas differ:\n{diff}");
            }
            self.schema = catalog_to_schema(&postgres)?;
            self.catalog = postgres;
            self.schema_unchecked = false;
        }
        if self.data_unchecked {
            self.check_tables()?;
            self.check_orphans()?;
            self.data_unchecked = false;
        }
        Ok(())
    }

    /// Compare the rows of every table as multisets.
    fn check_tables(&mut self) -> Result<()> {
        for table in &self.catalog.tables {
            let columns = table
                .columns
                .iter()
                .map(|column| quote(&column.name))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("SELECT {columns} FROM {}", table.sql_name());
            let postgres = self.postgres.query(&sql)?;
            let turso = self.turso.query(&sql)?;
            if let Some(diff) = compare_row_multisets(&postgres, &turso) {
                anyhow::bail!("table {}.{} differs: {diff}", table.schema, table.name);
            }
        }
        Ok(())
    }

    /// Check that no child row of any foreign key lacks its parent in
    /// tursopg. PostgreSQL needs no check: the generator makes no deferrable
    /// key in PostgreSQL mode, so PostgreSQL checks every key at the end of
    /// each statement.
    fn check_orphans(&mut self) -> Result<()> {
        for fk in &self.catalog.foreign_keys {
            let rows = self.turso.query(&fk.orphan_count_query())?;
            if rows != [vec![Some("0".to_string())]] {
                anyhow::bail!(
                    "{} has orphan rows for foreign key {}: {rows:?}",
                    self.turso.name(),
                    fk.label()
                );
            }
        }
        Ok(())
    }
}

/// The statements of a run and the comments about them, written as a
/// `test.sql` that `psql` can replay on an empty database.
pub struct History {
    lines: Vec<String>,
}

impl History {
    fn new(config: &PgSimConfig) -> Self {
        let mut history = Self { lines: Vec::new() };
        history.comment(&reproduce_command(config));
        history
            .comment("PostgreSQL mode has no shrinker: this file is the full statement history.");
        history.comment("Replay it on an empty database, e.g. psql -f test.sql.");
        if config
            .avoided_gaps
            .contains(KnownGap::TursopgComparesTextAsBytes)
        {
            history.comment(
                "The run's PostgreSQL database compares text by bytes: CREATE DATABASE ... TEMPLATE template0 LC_COLLATE 'C'.",
            );
        }
        history
    }

    /// An empty history, for callers that run statements of their own.
    pub fn empty() -> Self {
        Self { lines: Vec::new() }
    }

    fn statement(&mut self, sql: &str) {
        self.lines.push(format!("{sql};"));
    }

    fn comment(&mut self, text: &str) {
        for line in text.lines() {
            self.lines.push(format!("-- {line}"));
        }
    }

    /// Mark the last statement as the failing one.
    fn fail(&mut self, message: &str) {
        self.comment("FAILED: the statement above diverged.");
        self.comment(message);
    }

    fn write(&self, path: &Path) -> Result<()> {
        let mut file = std::fs::File::create(path)?;
        for line in &self.lines {
            writeln!(file, "{line}")?;
        }
        tracing::info!("Wrote {} lines to {}", self.lines.len(), path.display());
        Ok(())
    }
}

/// The command line that runs `config` again: every flag that changes what
/// the run generates or how it compares.
fn reproduce_command(config: &PgSimConfig) -> String {
    let profile = clap::ValueEnum::to_possible_value(&config.weight_profile)
        .expect("no WeightProfile variant is skipped by clap");
    let mut command = format!(
        "differential_fuzzer --dialect postgres --seed {} --profile {} -n {}",
        config.seed,
        profile.get_name(),
        config.num_statements
    );
    if config.foreign_keys && !config.weight_profile.requires_foreign_keys() {
        command.push_str(" --foreign-keys");
    }
    if config.require_fk_shapes {
        command.push_str(" --require-fk-shapes");
    }
    for gap in AvoidedGaps::all()
        .iter()
        .filter(|gap| gap.applies_to(Dialect::Postgres) && !config.avoided_gaps.contains(*gap))
    {
        command.push_str(&format!(" --no-avoid-known-gap {gap:?}"));
    }
    command
}
