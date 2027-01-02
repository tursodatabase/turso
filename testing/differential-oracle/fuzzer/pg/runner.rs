//! The PostgreSQL mode loop: generate a statement, run it on tursopg and on
//! PostgreSQL, compare, and check the state of both databases.

use std::io::Write;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use rand::{Rng, RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;

use super::engine::{Engine, Outcome, PostgresEngine, StepResult, TursoEngine, TxState};
use super::introspect::{
    Catalog, DEFAULT_SCHEMA, SCHEMAS, catalog_to_schema, compare_catalogs, quote, read_catalog,
};
use super::oracle::{Verdict, compare_steps, row_multiset_difference, turso_rules_out};
use crate::divergence::{Divergence, Failure, error_class};
use crate::findings::{Findings, KnownFailures, Origin};
use crate::fk_coverage::{FkCoverage, check_required_shapes};
use crate::generate::{
    GeneratedStatement, SqlGenBackend, SqlGenOptions, SqlGenerator, WeightProfile,
};
use crate::oracle::with_ties_broken;
use crate::runner::{SimConfig, SimStats, generated_sql_is_too_large};
use crate::shrinker::{Lab, Ran, RanRows, Repro};
use crate::tokens::{render, tokenize};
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
    /// The time to shrink one failure.
    pub shrink_time_per_failure: Duration,
    /// The time to shrink all failures of the run.
    pub shrink_time_for_run: Duration,
    /// The directory of the known failures. The run marks them in the
    /// findings that it writes after each failure.
    pub known_failures: PathBuf,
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
            shrink_time_per_failure: Duration::from_secs(60),
            shrink_time_for_run: Duration::from_secs(300),
            known_failures: PathBuf::new(),
        }
    }
}

/// The name of a PostgreSQL database of one run. The process id keeps
/// parallel runs with the same seed apart. The number keeps the databases
/// of one run apart: the run starts again with a new database after a
/// failure, and each replay of a failure has its own database.
fn database_name(seed: u64) -> String {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let number = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("dfz_{seed}_{}_{number}", std::process::id())
}

/// The engine mode of PostgreSQL mode, as findings name it.
pub const MODE: &str = "postgres";

/// The statements that prepare both databases before the first generated
/// statement.
fn setup_statements() -> Vec<String> {
    SCHEMAS
        .iter()
        .filter(|schema| **schema != DEFAULT_SCHEMA)
        .map(|schema| format!("CREATE SCHEMA {schema}"))
        .collect()
}

/// Run the PostgreSQL mode. Always writes `test.sql` and, when the schema is
/// known, `schema.json` to `out_dir`.
///
/// The run does not stop at a failure. After a failure of a query that
/// left both engines with the same state, the run goes on with the same
/// databases. After any other failure it starts again with empty databases,
/// a new generator seed, and the statements that are left. An `Err` is an
/// error of the fuzzer itself.
pub fn run(config: &PgSimConfig, out_dir: &Path) -> Result<SimStats> {
    std::fs::create_dir_all(out_dir)?;
    tracing::info!("Starting PostgreSQL mode with config: {config:?}");
    let findings = Findings::new(config.shrink_time_per_failure, config.shrink_time_for_run)
        .saved_to(
            out_dir.to_path_buf(),
            KnownFailures::load(&config.known_failures)?,
        );
    let mut stats = SimStats::with_findings(findings);
    let mut history = History::new(config);
    let result = run_inner(config, &mut stats, &mut history);
    // A run with a new failure reports the failure, not missing coverage.
    let (result, schema) = match result {
        Ok(schema) if stats.findings.has_new() => (Ok(()), Some(schema)),
        Ok(schema) => (
            check_required_shapes(stats.fk_coverage.as_ref(), config.require_fk_shapes),
            Some(schema),
        ),
        Err(harness) => {
            history.comment(&format!("harness error: {:#}", harness.error));
            (Err(harness.error), harness.schema)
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

/// An error of the fuzzer itself that ends the run, and the last schema.
struct HarnessError {
    error: anyhow::Error,
    schema: Option<sql_gen::Schema>,
}

/// A generator with the next seed of `rng`. The run makes a new one after
/// each restart, so that it does not repeat the statements that led to the
/// failure.
fn new_generator(config: &PgSimConfig, rng: &mut ChaCha8Rng) -> SqlGenBackend {
    SqlGenBackend::new_with_options(
        rng.next_u64(),
        SqlGenOptions {
            window_function_probability: None,
            profile: config.weight_profile,
            ivm: false,
            foreign_keys: config.foreign_keys,
            dialect: sql_gen::Dialect::Postgres,
            avoided_gaps: config.avoided_gaps.clone(),
            mvcc: false,
        },
    )
}

fn run_inner(
    config: &PgSimConfig,
    stats: &mut SimStats,
    history: &mut History,
) -> std::result::Result<sql_gen::Schema, Box<HarnessError>> {
    let harness = |error: anyhow::Error, schema: Option<sql_gen::Schema>| {
        Box::new(HarnessError { error, schema })
    };
    let mut rng = ChaCha8Rng::seed_from_u64(config.seed);
    let mut generator = new_generator(config, &mut rng);

    if config.foreign_keys {
        stats.fk_coverage = Some(FkCoverage::new(sql_gen::Dialect::Postgres));
    }

    let start = |history: &mut History| {
        PgSession::start(
            &config.dsn,
            &database_name(config.seed),
            config.avoided_gaps.clone(),
            history,
        )
    };
    let mut session = start(history).map_err(|e| harness(e, None))?;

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

        // A panic of tursopg is a failure of the statement.
        let (failure, states_agree) = match session.step(&stmt, history, stats.fk_coverage.as_mut())
        {
            Ok(report) => {
                if matches!(report.postgres.outcome, Outcome::Error { .. }) {
                    stats.errors += 1;
                }
                let same_transaction_state = report.postgres.tx == report.turso.tx;
                match report.verdict {
                    Verdict::Match => {
                        stats.statements_executed += 1;
                        continue;
                    }
                    Verdict::KnownGap(gap) => {
                        stats.statements_executed += 1;
                        *stats.accepted_gap_differences.entry(gap.gap).or_default() += 1;
                        history.comment(&format!(
                            "KNOWN GAP {:?}: postgres {}, tursopg {}",
                            gap.gap, gap.postgres, gap.turso
                        ));
                        continue;
                    }
                    Verdict::Warning(reason) => {
                        stats.statements_executed += 1;
                        stats.warnings += 1;
                        history.comment(&format!("WARNING: {reason}"));
                        tracing::warn!("Oracle warning at statement {i}: {reason}");
                        continue;
                    }
                    Verdict::Mismatch(failure) => {
                        let failure = Failure::new(
                            failure.divergence,
                            format!(
                                "statement {i}: {}\npostgres: {:?}\ntursopg:  {:?}\n{}",
                                stmt.sql, report.postgres, report.turso, failure.reason
                            ),
                        );
                        (failure, same_transaction_state)
                    }
                }
            }
            Err(error) => match error.downcast::<TursoPanic>() {
                Ok(panic) => (panic.failure(&stmt.sql), false),
                Err(error) => return Err(harness(error, Some(schema.clone()))),
            },
        };

        stats.oracle_failures += 1;
        tracing::error!("Oracle failure at {failure}");
        // The history without the statement is the setup of the failure.
        history.fail(&failure.reason);
        let starts: Vec<Repro> =
            Repro::from_script(&format!("{}\n{};\n", history.script(), stmt.sql))
                .into_iter()
                .collect();
        let mut lab = PgLab::new(config);
        let finding = stats.findings.record(
            &mut lab,
            &starts,
            &failure,
            MODE,
            Origin {
                seed: config.seed,
                statement: i,
                sql: stmt.sql.clone(),
            },
        );
        tracing::error!(
            "Finding {} ({} time(s) in this run): {}\n{}",
            finding.id,
            finding.occurrences,
            finding.signature,
            finding.repro.script()
        );

        // A query changed nothing, so the databases are still good for the
        // next statement when the engines agree on the transaction state.
        if stmt.is_read_only() && states_agree && session.tx() != TxState::Aborted {
            continue;
        }
        stats.restarts += 1;
        history.restart();
        // The server drops the old database when the old session goes.
        session = start(history).map_err(|e| harness(e, Some(schema.clone())))?;
        generator = new_generator(config, &mut rng);
    }
    Ok(session.schema().clone())
}

/// The error of a statement that made tursopg panic.
#[derive(Debug)]
struct TursoPanic(String);

impl TursoPanic {
    /// The panic as a failure of the statement `sql`.
    fn failure(&self, sql: &str) -> Failure {
        Failure::new(
            Divergence::Panic(error_class(&self.0)),
            format!("tursopg panicked: {}\n  SQL: {sql}", self.0),
        )
    }
}

impl std::fmt::Display for TursoPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tursopg panicked: {}", self.0)
    }
}

impl std::error::Error for TursoPanic {}

/// A [`Lab`] with tursopg and a PostgreSQL server.
pub struct PgLab {
    dsn: String,
    seed: u64,
    avoided_gaps: AvoidedGaps,
    /// The PostgreSQL database of the last script, which the next script
    /// empties and uses.
    postgres: Option<PostgresEngine>,
    /// The session of the last script, when its last statement was a query
    /// outside a transaction. The next script with the same setup and such
    /// a last statement runs on it, because the query changed nothing.
    reusable: Option<(Vec<String>, PgSession)>,
    /// A tursopg database after a setup, with its transaction state, that
    /// no statement changed since. [`Self::turso_outcome`] runs the next
    /// query after the same setup on it.
    turso_alone: Option<(Vec<String>, TursoEngine, TxState)>,
}

impl PgLab {
    pub fn new(config: &PgSimConfig) -> Self {
        Self {
            dsn: config.dsn.clone(),
            seed: config.seed,
            avoided_gaps: config.avoided_gaps.clone(),
            postgres: None,
            reusable: None,
            turso_alone: None,
        }
    }

    /// Start a session and run the setup. Returns `None` when the setup
    /// does not replay: a setup statement differs between the engines, or
    /// their states differ after the setup.
    fn build(&mut self, setup: &[String]) -> Option<PgSession> {
        let postgres = match self.postgres.take() {
            Some(mut postgres) => {
                postgres.reset().ok()?;
                postgres
            }
            None => PostgresEngine::create(
                &self.dsn,
                &database_name(self.seed),
                self.avoided_gaps
                    .contains(KnownGap::TursopgComparesTextAsBytes),
            )
            .ok()?,
        };
        let mut session =
            PgSession::start_on(postgres, self.avoided_gaps.clone(), &mut History::empty()).ok()?;
        if Self::replay(&mut session, setup) == Some(true) {
            Some(session)
        } else {
            self.postgres = Some(session.into_postgres());
            None
        }
    }

    /// Run the setup. Returns whether the engines agree on every statement
    /// and on the state after the last one, or `None` when a query of the
    /// fuzzer fails.
    fn replay(session: &mut PgSession, setup: &[String]) -> Option<bool> {
        for sql in setup {
            let report = session
                .run_and_compare(&GeneratedStatement::replayed(sql), None)
                .ok()?;
            if matches!(report.verdict, Verdict::Mismatch(_)) {
                return Some(false);
            }
        }
        // In an aborted transaction no check can run. The last statement
        // then shows whether the engines agree.
        Some(session.tx() == TxState::Aborted || session.check_state().ok()?.is_none())
    }
}

impl PgLab {
    /// Run the setup of `repro`, then its last statement on both engines.
    /// Returns `None` when the setup does not replay.
    fn step(&mut self, repro: &Repro) -> Option<Result<StepReport>> {
        let mut stmt = GeneratedStatement::replayed(&repro.statement);
        let mut session = match self.reusable.take() {
            Some((setup, session)) if stmt.is_read_only() && setup == repro.setup => session,
            other => {
                if let Some((_, session)) = other {
                    self.postgres = Some(session.into_postgres());
                }
                self.build(&repro.setup)?
            }
        };
        let was_idle = session.tx() == TxState::Idle;
        let mut step = session.step(&stmt, &mut History::empty(), None);
        // A statement from a script does not say whether its LIMIT has a
        // unique order, so PostgreSQL shows it. That takes two more runs
        // of the statement, and the answer changes the verdict only when
        // the rows differ.
        if let Ok(report) = &mut step {
            let rows_differ = matches!(
                &report.verdict,
                Verdict::Mismatch(failure) if matches!(failure.divergence, Divergence::Rows(_))
            );
            if rows_differ
                && stmt.is_read_only()
                && was_idle
                && session.limit_depends_on_row_order(&stmt.sql)
            {
                stmt.has_unordered_limit = true;
                report.verdict = session.compare(&stmt, &report.postgres, &report.turso);
            }
        }
        let still_idle = step.as_ref().is_ok_and(|report| {
            report.postgres.tx == TxState::Idle && report.turso.tx == TxState::Idle
        });
        if stmt.is_read_only() && was_idle && still_idle {
            self.reusable = Some((repro.setup.clone(), session));
        } else {
            self.postgres = Some(session.into_postgres());
        }
        Some(step)
    }
}

impl Lab for PgLab {
    fn failure(&mut self, repro: &Repro) -> Option<Failure> {
        match self.step(repro)? {
            Ok(report) => match report.verdict {
                Verdict::Mismatch(failure) => Some(failure),
                Verdict::Match | Verdict::KnownGap(_) | Verdict::Warning(_) => None,
            },
            Err(error) => error
                .downcast::<TursoPanic>()
                .ok()
                .map(|panic| panic.failure(&repro.statement)),
        }
    }

    fn shows(&mut self, repro: &Repro, target: &Divergence) -> bool {
        // Most scripts of a shrink are not valid SQL, or they do not fail.
        // tursopg runs in this process, so it shows that first, and only a
        // script that can still show `target` runs on the server.
        if turso_rules_out(target, || self.turso_outcome(repro)) {
            return false;
        }
        self.failure(repro)
            .is_some_and(|failure| failure.divergence == *target)
    }

    fn runtime_errors(&mut self, repro: &Repro) -> Option<(String, String)> {
        let report = self.step(repro)?.ok()?;
        match (&report.turso.outcome, &report.postgres.outcome) {
            (
                Outcome::Error {
                    sqlstate: turso,
                    message: turso_message,
                },
                Outcome::Error { sqlstate, message },
                // Class 22 is "data exception": a value makes a valid
                // statement fail.
            ) if sqlstate.starts_with("22") => Some((
                format!("{turso} {}", error_class(turso_message)),
                format!("{sqlstate} {}", error_class(message)),
            )),
            (Outcome::Command | Outcome::Rows(_) | Outcome::Error { .. }, _) => None,
        }
    }

    fn results(&mut self, repro: &Repro) -> Option<(Ran, Ran)> {
        if !GeneratedStatement::replayed(&repro.statement).is_read_only() {
            return None;
        }
        let report = self.step(repro)?.ok()?;
        let ran = |outcome: &Outcome| match outcome {
            // PostgreSQL gives each value as text, so the text of a row
            // has no second form.
            Outcome::Rows(rows) => Ran::Rows(RanRows::new(rows.iter().map(|row| {
                let text = format!("{row:?}");
                (text.clone(), text)
            }))),
            Outcome::Command => Ran::Done,
            Outcome::Error { sqlstate, message } => {
                Ran::Error(format!("{sqlstate} {}", error_class(message)))
            }
        };
        Some((ran(&report.turso.outcome), ran(&report.postgres.outcome)))
    }

    fn forget_engines(&mut self) {
        self.reusable = None;
        self.postgres = None;
        self.turso_alone = None;
    }

    fn replays_on_a_server(&self) -> bool {
        true
    }
}

impl PgLab {
    /// The outcome of the last statement of `repro` on tursopg, without a
    /// run on PostgreSQL. Returns `None` when tursopg cannot run the
    /// script, for example after a panic.
    ///
    /// The database stays for the next script with the same setup when the
    /// statement is a query that leaves the transaction as it was.
    fn turso_outcome(&mut self, repro: &Repro) -> Option<Outcome> {
        let read_only = GeneratedStatement::replayed(&repro.statement).is_read_only();
        let (mut turso, tx) = match self.turso_alone.take() {
            Some((setup, turso, tx)) if read_only && setup == repro.setup => (turso, tx),
            _ => {
                let mut turso = TursoEngine::open().ok()?;
                let mut tx = TxState::Idle;
                for sql in setup_statements().iter().chain(&repro.setup) {
                    tx = run_on_turso(&mut turso, sql).ok()?.tx;
                }
                (turso, tx)
            }
        };
        let result = run_on_turso(&mut turso, &repro.statement).ok()?;
        // A query that leaves the transaction as it was changed nothing. A
        // query that fails in a transaction aborts it.
        if read_only && result.tx == tx {
            self.turso_alone = Some((repro.setup.clone(), turso, tx));
        }
        Some(result.outcome)
    }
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
        let postgres = PostgresEngine::create(
            dsn,
            database,
            avoided_gaps.contains(KnownGap::TursopgComparesTextAsBytes),
        )?;
        tracing::info!("Created PostgreSQL database {}", postgres.database());
        Self::start_on(postgres, avoided_gaps, history)
    }

    /// Like [`Self::start`], on a PostgreSQL database that is empty.
    fn start_on(
        postgres: PostgresEngine,
        avoided_gaps: AvoidedGaps,
        history: &mut History,
    ) -> Result<Self> {
        let turso = TursoEngine::open()?;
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
        if let Some(failure) = session.check_state()? {
            anyhow::bail!("the engines differ after setup: {failure}");
        }
        Ok(session)
    }

    /// End the session and keep its PostgreSQL database for another one.
    fn into_postgres(self) -> PostgresEngine {
        self.postgres
    }

    /// The generator's schema, as PostgreSQL reported it last.
    pub fn schema(&self) -> &sql_gen::Schema {
        &self.schema
    }

    /// PostgreSQL's catalog, as read last.
    fn catalog(&self) -> &Catalog {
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
        let mut report = self.run_and_compare(stmt, coverage)?;
        // In an aborted transaction every query fails with 25P02, so the
        // checks wait until the transaction is rolled back.
        if !matches!(report.verdict, Verdict::Mismatch(_)) && self.tx != TxState::Aborted {
            match self.check_state() {
                Ok(None) => {}
                Ok(Some(failure)) => report.verdict = Verdict::Mismatch(failure),
                Err(e) => {
                    report.verdict =
                        Verdict::Mismatch(Failure::new(Divergence::Harness, format!("{e:#}")));
                }
            }
        }
        Ok(report)
    }

    /// Run `stmt` on both engines and compare the results, without the
    /// checks of the state. The checks run with the next [`Self::step`] or
    /// [`Self::check_state`].
    fn run_and_compare(
        &mut self,
        stmt: &GeneratedStatement,
        coverage: Option<&mut FkCoverage>,
    ) -> Result<StepReport> {
        let (postgres, turso) = self.run_on_both(&stmt.sql)?;
        let verdict = self.compare(stmt, &postgres, &turso);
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
        Ok(StepReport {
            postgres,
            turso,
            verdict,
        })
    }

    /// Whether the LIMIT of the query `sql` takes other rows when the rows
    /// that its ORDER BY does not order come in another order. PostgreSQL
    /// runs the query with such rows in ascending and in descending order
    /// (see [`with_ties_broken`]), and the two results show it. A statement
    /// that can write is not run.
    fn limit_depends_on_row_order(&mut self, sql: &str) -> bool {
        let tokens = tokenize(sql);
        let has = |keyword: &str| tokens.iter().any(|token| token.is_keyword(keyword));
        if !has("LIMIT") || ["INSERT", "UPDATE", "DELETE", "MERGE"].into_iter().any(has) {
            return false;
        }
        let mut rows = |direction: &str| {
            let sql = render(&with_ties_broken(&tokens, direction)?);
            match self.postgres.run(&sql).ok()?.outcome {
                Outcome::Rows(rows) => Some(rows),
                Outcome::Command | Outcome::Error { .. } => None,
            }
        };
        match (rows("ASC"), rows("DESC")) {
            (Some(ascending), Some(descending)) => {
                row_multiset_difference(&ascending, &descending).is_some()
            }
            _ => false,
        }
    }

    /// Run `sql` on both engines. A panic in tursopg is an outcome, so the
    /// run reports it with the statement history.
    fn run_on_both(&mut self, sql: &str) -> Result<(StepResult, StepResult)> {
        let postgres = self.postgres.run(sql)?;
        let turso = run_on_turso(&mut self.turso, sql)?;
        Ok((postgres, turso))
    }

    /// The verdict on the results of `stmt`.
    fn compare(
        &self,
        stmt: &GeneratedStatement,
        postgres: &StepResult,
        turso: &StepResult,
    ) -> Verdict {
        compare_steps(
            &stmt.sql,
            postgres,
            turso,
            stmt.has_unordered_limit,
            &self.avoided_gaps,
        )
    }

    /// Compare the schemas and the data, as far as they may have changed.
    /// Returns the difference, if there is one. `Err` is a query that
    /// failed.
    fn check_state(&mut self) -> Result<Option<Failure>> {
        if self.schema_unchecked {
            let postgres = read_catalog(&mut self.postgres, &self.avoided_gaps)?;
            let turso = read_catalog(&mut self.turso, &self.avoided_gaps)?;
            if let Some(diff) = compare_catalogs(&postgres, &turso, &self.avoided_gaps) {
                return Ok(Some(Failure::new(
                    Divergence::Schema,
                    format!("the schemas differ:\n{diff}"),
                )));
            }
            self.schema = catalog_to_schema(&postgres)?;
            self.catalog = postgres;
            self.schema_unchecked = false;
        }
        if self.data_unchecked {
            if let Some(failure) = self.check_tables()? {
                return Ok(Some(failure));
            }
            if let Some(failure) = self.check_orphans()? {
                return Ok(Some(failure));
            }
            self.data_unchecked = false;
        }
        Ok(None)
    }

    /// Compare the rows of every table as multisets.
    fn check_tables(&mut self) -> Result<Option<Failure>> {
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
            if let Some(diff) = row_multiset_difference(&postgres, &turso) {
                return Ok(Some(Failure::new(
                    Divergence::Tables(diff.class()),
                    format!("table {}.{} differs: {diff}", table.schema, table.name),
                )));
            }
        }
        Ok(None)
    }

    /// Check that no child row of any foreign key lacks its parent in
    /// tursopg. PostgreSQL needs no check: the generator makes no deferrable
    /// key in PostgreSQL mode, so PostgreSQL checks every key at the end of
    /// each statement.
    fn check_orphans(&mut self) -> Result<Option<Failure>> {
        for fk in &self.catalog.foreign_keys {
            let rows = self.turso.query(&fk.orphan_count_query())?;
            if rows != [vec![Some("0".to_string())]] {
                return Ok(Some(Failure::new(
                    Divergence::ForeignKeys,
                    format!(
                        "{} has orphan rows for foreign key {}: {rows:?}",
                        self.turso.name(),
                        fk.label()
                    ),
                )));
            }
        }
        Ok(None)
    }
}

/// Run `sql` on tursopg. A panic in tursopg is a [`TursoPanic`] error.
fn run_on_turso(turso: &mut TursoEngine, sql: &str) -> Result<StepResult> {
    match std::panic::catch_unwind(AssertUnwindSafe(|| turso.run(sql))) {
        Ok(result) => result,
        Err(panic) => {
            let message = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".to_string());
            Err(TursoPanic(message).into())
        }
    }
}

/// The statements of a run and the comments about them, written as a
/// `test.sql` that `psql` can replay on an empty database.
pub struct History {
    lines: Vec<String>,
    /// The index of the first line of the current databases: the run starts
    /// again with empty databases after a failure.
    start: usize,
}

impl History {
    fn new(config: &PgSimConfig) -> Self {
        let mut history = Self::empty();
        history.comment(&reproduce_command(config));
        history.comment("The statement history of the run. findings/<id>.sql has each failure as a shrunk script.");
        history.comment(
            "Replay a part between two RESTART lines on an empty database, e.g. with psql -f.",
        );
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
        Self {
            lines: Vec::new(),
            start: 0,
        }
    }

    fn statement(&mut self, sql: &str) {
        self.lines.push(format!("{sql};"));
    }

    fn comment(&mut self, text: &str) {
        for line in text.lines() {
            self.lines.push(format!("-- {line}"));
        }
    }

    /// Mark the last statement as the failing one. It becomes a comment,
    /// so that a replay of the history is the state before it.
    fn fail(&mut self, message: &str) {
        if let Some(statement) = self.lines.pop() {
            self.comment(&format!("FAILED: {statement}"));
        }
        self.comment(message);
    }

    /// Mark the start of new, empty databases.
    fn restart(&mut self) {
        self.comment("RESTART: the statements below ran on new, empty databases.");
        self.start = self.lines.len();
    }

    /// The statements of the current databases as a script.
    fn script(&self) -> String {
        self.lines[self.start..].join("\n")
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

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::divergence::RowsDifference;

    /// A lab whose server address is a socket of this test. The socket
    /// closes each connection, and the counter says how many there were.
    fn lab_that_counts_connections() -> (PgLab, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let dsn = format!(
            "postgres://postgres@{}/postgres",
            listener.local_addr().unwrap()
        );
        let connections = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&connections);
        std::thread::spawn(move || {
            for _connection in listener.incoming() {
                counter.fetch_add(1, Ordering::SeqCst);
            }
        });
        (PgLab::new(&PgSimConfig::new(1, 0, dsn)), connections)
    }

    fn script(statements: &[&str]) -> Repro {
        let text: String = statements.iter().map(|sql| format!("{sql};\n")).collect();
        Repro::from_script(&text).unwrap()
    }

    fn one_row(value: &str) -> Option<Outcome> {
        Some(Outcome::Rows(vec![vec![Some(value.to_string())]]))
    }

    fn sqlstate(outcome: Option<Outcome>) -> String {
        match outcome {
            Some(Outcome::Error { sqlstate, .. }) => sqlstate,
            other => panic!("not an error: {other:?}"),
        }
    }

    const TABLE: [&str; 2] = [
        "CREATE TABLE t (a integer)",
        "INSERT INTO t VALUES (1), (2)",
    ];

    #[test]
    fn a_script_that_tursopg_rules_out_makes_no_connection_to_the_server() {
        let (mut lab, connections) = lab_that_counts_connections();
        let rows_differ = Divergence::Rows(RowsDifference::MoreRows);
        // The statement is not valid SQL, so it does not return other rows
        // than PostgreSQL.
        let invalid = script(&[TABLE[0], TABLE[1], "SELECT a FROM t WHERE"]);
        assert!(!lab.shows(&invalid, &rows_differ));
        assert_eq!(connections.load(Ordering::SeqCst), 0);

        // tursopg returns rows, so only PostgreSQL shows whether they
        // differ.
        let valid = script(&[TABLE[0], TABLE[1], "SELECT a FROM t"]);
        assert!(!lab.shows(&valid, &rows_differ));
        assert_eq!(connections.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn tursopg_runs_the_setup_once_for_the_queries_after_it() {
        let (mut lab, _) = lab_that_counts_connections();
        let count = script(&[TABLE[0], TABLE[1], "SELECT count(*) FROM t"]);
        assert_eq!(lab.turso_outcome(&count), one_row("2"));
        assert!(lab.turso_alone.is_some());
        let invalid = script(&[TABLE[0], TABLE[1], "SELECT count(*) FROM"]);
        assert_eq!(sqlstate(lab.turso_outcome(&invalid)), "42601");
        assert!(lab.turso_alone.is_some());
        // Another setup starts a new database.
        let other = script(&[TABLE[0], "SELECT count(*) FROM t"]);
        assert_eq!(lab.turso_outcome(&other), one_row("0"));
    }

    /// [`Lab::shows`] runs tursopg first, on a database that it keeps
    /// from one script to the next. Its answer is the answer of a run of
    /// the script on both engines, on a lab that keeps nothing.
    #[test]
    fn shows_gives_the_answer_of_a_run_on_both_engines() {
        let Ok(dsn) = std::env::var("PG_DSN") else {
            eprintln!("PG_DSN is not set; skipping the PostgreSQL mode test of Lab::shows");
            return;
        };
        let config = PgSimConfig::new(1, 0, dsn);
        let open = ["BEGIN", "DELETE FROM t WHERE a = 1"];
        let scripts = [
            script(&[TABLE[0], TABLE[1], "SELECT a FROM t ORDER BY a"]),
            script(&[TABLE[0], TABLE[1], "SELECT a FROM t WHERE"]),
            script(&[TABLE[0], TABLE[1], "SELECT a / 0 FROM t"]),
            // PostgreSQL does not evaluate the division.
            script(&[
                TABLE[0],
                TABLE[1],
                "SELECT CASE WHEN TRUE THEN NULL ELSE EXISTS (SELECT WHERE a IN (0 / 0)) END FROM t",
            ]),
            script(&[TABLE[0], TABLE[1], "DELETE FROM t WHERE a = 1"]),
            script(&[TABLE[0], TABLE[1], "UPDATE t SET a = a / 0"]),
            script(&[TABLE[0], TABLE[1], "UPDATE t SET a = 3 WHERE"]),
            script(&[
                TABLE[0],
                TABLE[1],
                open[0],
                open[1],
                "SELECT count(*) FROM t",
            ]),
            script(&[TABLE[0], TABLE[1], open[0], open[1], "SELECT a / 0 FROM t"]),
            script(&[TABLE[0], TABLE[1], open[0], open[1], "DELETE FROM t"]),
            script(&[TABLE[0], TABLE[1], open[0], "SELECT 1 / 0", "SELECT 1"]),
        ];
        let failures: Vec<Option<Divergence>> = scripts
            .iter()
            .map(|repro| {
                PgLab::new(&config)
                    .failure(repro)
                    .map(|failure| failure.divergence)
            })
            .collect();
        let mut targets: Vec<Divergence> = failures.iter().flatten().cloned().collect();
        targets.extend([
            Divergence::Rows(RowsDifference::MoreRows),
            Divergence::TursoError("22012 division by zero".to_string()),
            Divergence::ReferenceError("22012 division by zero".to_string()),
            Divergence::ResultKind,
            Divergence::Tables(RowsDifference::MoreRows),
        ]);
        // One lab for all scripts, and each script twice, so that a script
        // runs on the engines that the script before it left.
        let mut lab = PgLab::new(&config);
        for target in &targets {
            for (repro, failure) in scripts
                .iter()
                .chain(&scripts)
                .zip(failures.iter().chain(&failures))
            {
                assert_eq!(
                    lab.shows(repro, target),
                    failure.as_ref() == Some(target),
                    "{target:?} for {repro:?}"
                );
            }
        }
    }
}
