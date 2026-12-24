use crate::backends::{BackendError, QueryResult, SqlBackend, execute_test_sql};
use crate::comparison::{ComparisonResult, compare};
use crate::matrix_oracle::{OracleOutcome, run_oracle};
use crate::output::OutputFormat;
use crate::parser::ast::{
    AbnormalEnd, Backend, Capability, CaseModifiers, DatabaseConfig, DatabaseLocation, Expectation,
    Requirement, Setup, SetupRef, Skip, SkipCondition, SnapshotCase, TestCase, TestFile, WireTest,
};
use crate::snapshot::{SnapshotInfo, SnapshotManager, SnapshotResult, SnapshotUpdateMode};
use async_trait::async_trait;
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

// ============================================================================
// Runnable trait and RunOptions
// ============================================================================

/// Options for running a test or snapshot
#[derive(Clone)]
pub struct RunOptions {
    /// Path to the source file
    file_path: PathBuf,
    /// Database configuration
    db_config: DatabaseConfig,
    /// Available setup blocks
    setups: HashMap<String, Setup>,
    /// Whether MVCC mode is enabled
    mvcc: bool,
    /// Global skip directives
    global_skip: Vec<Skip>,
    /// Global capability requirements (used by tests)
    global_requires: Vec<Requirement>,
    /// Backend capabilities (used by tests)
    backend_capabilities: HashSet<Capability>,
    /// Backend type (used by tests)
    backend_type: Backend,
    /// Whether this is the sqlite CLI backend
    backend_is_sqlite: bool,
    /// Whether the errors of the backend have a SQLSTATE (used by tests)
    backend_reports_sqlstate: bool,
    /// Whether the backend can run `@wire` tests
    backend_speaks_wire: bool,
    /// Snapshot update mode (used by snapshots)
    snapshot_update_mode: SnapshotUpdateMode,
    /// Path to binary used for cross-checking integrity (None = disabled)
    cross_check_binary: Option<PathBuf>,
    /// Check every live materialized view after each successful statement.
    verify_materialized_views: bool,
}

/// Trait for runnable test items (tests and snapshots)
#[async_trait]
trait Runnable: Clone + Send + 'static {
    /// Get the name of this test item
    fn name(&self) -> &str;

    /// Get the skip configuration, if any
    fn skip(&self) -> &[Skip];

    /// Get setup references
    fn setups(&self) -> &[SetupRef];

    /// Check if this test should be skipped due to additional conditions (e.g., capabilities)
    /// Returns Some(reason) if should skip, None if can proceed
    fn check_skip_conditions(&self, options: &RunOptions) -> Option<String>;

    /// Check that the backend can evaluate this item.
    /// Returns Some(reason) if it cannot. The item then fails with an error instead of a skip.
    fn check_backend_support(&self, _options: &RunOptions) -> Option<String> {
        None
    }

    /// Whether this test expects an error outcome (skip cross-check for these).
    fn expects_error(&self) -> bool {
        false
    }

    /// Whether this test should be cross-checked with another binary's integrity_check.
    fn cross_check_integrity(&self) -> bool {
        false
    }

    /// Get all SQL queries to execute.
    fn queries_to_execute(&self) -> Vec<String>;

    /// The frontend messages that a `@wire` test sends instead of its SQL.
    fn wire(&self) -> Option<&WireTest> {
        None
    }

    /// The issue that this item reproduces on the backend of `options`: the
    /// issue of an `@issue` test on a backend that runs Turso.
    fn issue(&self, _options: &RunOptions) -> Option<u64> {
        None
    }

    /// The outcome of an item whose run ended abnormally: it panicked, the
    /// backend failed to execute its SQL, or the backend timed out. `message`
    /// tells what occurred.
    fn abnormal_end_outcome(
        &self,
        _end: AbnormalEnd,
        message: &str,
        _options: &RunOptions,
    ) -> TestOutcome {
        TestOutcome::Error {
            message: message.to_string(),
        }
    }

    /// Evaluate the execution results and return the outcome.
    /// The results correspond to the queries returned by `queries_to_execute()`.
    async fn evaluate_results(
        &self,
        results: Vec<QueryResult>,
        options: &RunOptions,
    ) -> TestOutcome;
}

// ============================================================================
// Runnable implementations
// ============================================================================

#[async_trait]
impl Runnable for TestCase {
    fn name(&self) -> &str {
        &self.name
    }

    fn skip(&self) -> &[Skip] {
        &self.modifiers.skip
    }

    fn setups(&self) -> &[SetupRef] {
        &self.modifiers.setups
    }

    fn check_skip_conditions(&self, options: &RunOptions) -> Option<String> {
        // Check required capabilities (global + per-test)
        for req in options
            .global_requires
            .iter()
            .chain(self.modifiers.requires.iter())
        {
            if !options.backend_capabilities.contains(&req.capability) {
                return Some(format!("requires {}: {}", req.capability, req.reason));
            }
        }
        if self.wire.is_some() && !options.backend_speaks_wire {
            return Some(
                "@wire tests need a backend that speaks the PostgreSQL wire protocol \
                 (postgres or tursopg)"
                    .to_string(),
            );
        }
        None
    }

    fn check_backend_support(&self, options: &RunOptions) -> Option<String> {
        if self.gap.is_some()
            && !matches!(options.backend_type, Backend::Tursopg | Backend::Postgres)
        {
            return Some(format!(
                "@compat-gap tests record differences between tursopg and PostgreSQL and run only on \
                 the tursopg and postgres backends, not on the {} backend",
                options.backend_type
            ));
        }
        let expectation = self.expectations.for_backend(options.backend_type);
        if expectation.sqlstate().is_some() && !options.backend_reports_sqlstate {
            return Some(format!(
                "@sqlstate needs a backend whose errors have a SQLSTATE (tursopg or postgres), \
                 and the errors of the {} backend have none",
                options.backend_type
            ));
        }
        None
    }

    fn expects_error(&self) -> bool {
        matches!(self.expectations.default, Expectation::Error { .. })
    }

    fn cross_check_integrity(&self) -> bool {
        self.modifiers.cross_check_integrity
    }

    fn queries_to_execute(&self) -> Vec<String> {
        vec![self.sql.clone()]
    }

    fn wire(&self) -> Option<&WireTest> {
        self.wire.as_ref()
    }

    async fn evaluate_results(
        &self,
        results: Vec<QueryResult>,
        options: &RunOptions,
    ) -> TestOutcome {
        // Tests use only the first (and only) result
        assert!(results.len() == 1);
        let result = results.first().unwrap();
        if self.gap.is_some() && options.backend_type == Backend::Tursopg {
            return evaluate_gap_test(self, result);
        }
        if let Some(issue) = self.issue(options) {
            return evaluate_issue_test(self, issue, result, options.backend_type);
        }
        // The overrides of an `@issue` test are Turso answers, also the one for
        // the backend of a reference engine.
        let expectation = match self.issue {
            Some(_) => &self.expectations.default,
            None => self.expectations.for_backend(options.backend_type),
        };
        let comparison = compare(result, expectation);
        match comparison {
            ComparisonResult::Match => TestOutcome::Passed,
            ComparisonResult::Mismatch { reason } => TestOutcome::Failed { reason },
        }
    }

    fn issue(&self, options: &RunOptions) -> Option<u64> {
        self.issue.filter(|_| !runs_reference_engine(options))
    }

    /// On a Turso backend, a panic, a crash or a timeout is the end that an
    /// `expect @<backend> crash` or `hang` block records, or else a wrong
    /// answer of an `@issue` test.
    fn abnormal_end_outcome(
        &self,
        end: AbnormalEnd,
        message: &str,
        options: &RunOptions,
    ) -> TestOutcome {
        let Some(issue) = self.issue(options) else {
            return TestOutcome::Error {
                message: message.to_string(),
            };
        };
        if let Some(Expectation::AbnormalEnd(expected)) =
            self.expectations.overrides.get(&options.backend_type)
        {
            return if *expected == end {
                TestOutcome::KnownIssue { issue }
            } else {
                abnormal_end_mismatch(issue, *expected, end, message)
            };
        }
        let result = QueryResult {
            rows: Vec::new(),
            error: Some(message.to_string()),
            sqlstate: None,
        };
        evaluate_issue_test(self, issue, &result, options.backend_type)
    }
}

/// Whether the backend of a run is a reference engine. The default `expect`
/// block of an `@issue` test is the answer of the reference engine, so a
/// reference engine checks that block like a normal test. A backend that is
/// not a reference engine runs Turso.
fn runs_reference_engine(options: &RunOptions) -> bool {
    match options.backend_type {
        Backend::Postgres | Backend::Sqlite => true,
        Backend::Cli => options.backend_is_sqlite,
        Backend::Rust | Backend::Js | Backend::Tursopg => false,
    }
}

/// Evaluates an `@issue` test on a Turso backend. The default block is the
/// correct answer and is checked first, so that a fixed issue fails the run.
/// The `expect @<backend>` block, if there is one, is the current wrong answer.
/// Without that block, any answer other than the correct one reproduces the
/// issue.
fn evaluate_issue_test(
    test: &TestCase,
    issue: u64,
    result: &QueryResult,
    backend: Backend,
) -> TestOutcome {
    let correct = &test.expectations.default;
    if compare(result, correct).is_match() {
        // The regression suite of the frontend that the backend runs.
        let suite = match backend {
            Backend::Tursopg => "postgres/conformance/pg-sqltests/issues/",
            _ => "sqlite/conformance/sqlite-sqltests/issues/",
        };
        return TestOutcome::Failed {
            reason: format!(
                "issue #{issue} fixed: remove @issue and move the test to {suite}\n\
                 {backend} returns {}, the correct answer",
                crate::gap::describe_result(result)
            ),
        };
    }
    let Some(recorded) = test.expectations.overrides.get(&backend) else {
        return TestOutcome::KnownIssue { issue };
    };
    if let Expectation::AbnormalEnd(expected) = recorded {
        return TestOutcome::Failed {
            reason: format!(
                "issue #{issue}: expected {expected}, {backend} returns {}",
                crate::gap::describe_result(result)
            ),
        };
    }
    match compare(result, recorded) {
        ComparisonResult::Match => TestOutcome::KnownIssue { issue },
        ComparisonResult::Mismatch { reason } => TestOutcome::Failed {
            reason: format!(
                "issue #{issue}: {backend} returns {actual}, correct answer {correct}, recorded \
                 {backend} answer {recorded}; {backend} gives neither answer (the comparison \
                 below is against the `expect @{backend}` block)\n{reason}",
                actual = crate::gap::describe_result(result),
                correct = crate::gap::describe_expectation(correct),
                recorded = crate::gap::describe_expectation(recorded),
            ),
        },
    }
}

/// The failure of an `@issue` test whose engine ends abnormally, but not in
/// the `expected` way that its `expect @<backend> crash` or `hang` block
/// records.
fn abnormal_end_mismatch(
    issue: u64,
    expected: AbnormalEnd,
    actual: AbnormalEnd,
    message: &str,
) -> TestOutcome {
    TestOutcome::Failed {
        reason: format!("issue #{issue}: expected {expected}, got {actual}: {message}"),
    }
}

/// The message of a gap test that tursopg now answers like PostgreSQL.
const GAP_FIXED: &str = "gap fixed: remove @compat-gap and the expect @tursopg override";

/// Evaluates a gap test on the tursopg backend. The PostgreSQL answer is
/// checked first, so that a fixed gap fails the run instead of passing as a
/// known gap. Both failure messages name the tursopg and the PostgreSQL
/// answer.
fn evaluate_gap_test(test: &TestCase, result: &QueryResult) -> TestOutcome {
    let label = test
        .gap
        .as_deref()
        .expect("evaluate_gap_test runs only for @compat-gap tests");
    let actual = crate::gap::describe_result(result);
    let postgres = crate::gap::describe_expectation(&test.expectations.default);
    // The default error block may hold the PostgreSQL message, which only the
    // postgres backend checks. tursopg fixes an error gap when it returns the
    // PostgreSQL SQLSTATE, whatever its message.
    let reference = match &test.expectations.default {
        Expectation::Error { sqlstate, .. } => Cow::Owned(Expectation::Error {
            sqlstate: sqlstate.clone(),
            pattern: None,
        }),
        expectation => Cow::Borrowed(expectation),
    };
    if compare(result, &reference).is_match() {
        let message_note = if compare(result, &test.expectations.default).is_match() {
            ""
        } else {
            "\ntursopg returns the PostgreSQL SQLSTATE with another message: keep an \
             `expect @tursopg error` block with the same @sqlstate and the tursopg message"
        };
        return TestOutcome::Failed {
            reason: format!(
                "{GAP_FIXED}\n{label}: tursopg returns {actual}, PostgreSQL returns {postgres}{message_note}"
            ),
        };
    }
    let tursopg = test
        .expectations
        .overrides
        .get(&Backend::Tursopg)
        .expect("the gap lints reject a @compat-gap test without an `expect @tursopg` block");
    match compare(result, tursopg) {
        ComparisonResult::Match => TestOutcome::Passed,
        ComparisonResult::Mismatch { reason } => TestOutcome::Failed {
            reason: format!(
                "known gap {label}: tursopg returns {actual}, PostgreSQL returns {postgres}, \
                 recorded tursopg answer {recorded}; tursopg gives neither the PostgreSQL answer \
                 nor the recorded gap answer (the comparison below is against the \
                 `expect @tursopg` block)\n{reason}",
                recorded = crate::gap::describe_expectation(tursopg),
            ),
        },
    }
}

#[async_trait]
impl Runnable for SnapshotCase {
    fn name(&self) -> &str {
        &self.name
    }

    fn skip(&self) -> &[Skip] {
        &self.modifiers.skip
    }

    fn setups(&self) -> &[SetupRef] {
        &self.modifiers.setups
    }

    fn check_skip_conditions(&self, options: &RunOptions) -> Option<String> {
        // Check required capabilities (global + per-snapshot)
        for req in options
            .global_requires
            .iter()
            .chain(self.modifiers.requires.iter())
        {
            if !options.backend_capabilities.contains(&req.capability) {
                return Some(format!("requires {}: {}", req.capability, req.reason));
            }
        }
        None
    }

    fn queries_to_execute(&self) -> Vec<String> {
        if self.eqp_only {
            vec![format!("EXPLAIN QUERY PLAN {}", self.sql)]
        } else {
            vec![
                format!("EXPLAIN QUERY PLAN {}", self.sql),
                format!("EXPLAIN {}", self.sql),
            ]
        }
    }

    async fn evaluate_results(
        &self,
        results: Vec<QueryResult>,
        options: &RunOptions,
    ) -> TestOutcome {
        let eqp_result = results.first().expect("should have EQP result");

        if let Some(err) = &eqp_result.error {
            return TestOutcome::Error {
                message: format!("EXPLAIN QUERY PLAN failed: {err}"),
            };
        }

        let mut actual_output = if self.eqp_only {
            format_eqp_snapshot_content(&eqp_result.rows)
        } else {
            let explain_result = results.get(1).expect("should have EXPLAIN result");
            if let Some(err) = &explain_result.error {
                return TestOutcome::Error {
                    message: format!("EXPLAIN failed: {err}"),
                };
            }
            format_snapshot_content(&eqp_result.rows, &explain_result.rows)
        };

        if self.sqlite_reference {
            let reference = match format_sqlite_snapshot_reference(self, &results, options) {
                Ok(reference) => reference,
                Err(message) => return TestOutcome::Error { message },
            };
            actual_output.push_str(&reference);
        }

        // Build snapshot info with metadata
        let db_location_str = options.db_config.location.to_string();
        let snapshot_info = SnapshotInfo::new()
            .with_setups(
                self.modifiers
                    .setups
                    .iter()
                    .map(|s| s.name.clone())
                    .collect(),
            )
            .with_database(db_location_str);

        // Compare with snapshot
        let snapshot_manager =
            SnapshotManager::new(&options.file_path, options.snapshot_update_mode);
        let snapshot_result = snapshot_manager
            .compare(&self.name, &self.sql, &actual_output, &snapshot_info)
            .await;

        match snapshot_result {
            SnapshotResult::Match => TestOutcome::Passed,
            SnapshotResult::Mismatch {
                expected,
                actual,
                diff,
            } => TestOutcome::SnapshotMismatch {
                expected,
                actual,
                diff,
            },
            SnapshotResult::New { content } => TestOutcome::SnapshotNew { content },
            SnapshotResult::Updated { old, new } => TestOutcome::SnapshotUpdated { old, new },
            SnapshotResult::Error { msg } => TestOutcome::Error { message: msg },
        }
    }
}

/// One expansion of a `matrix` block. Runs like a test whose expectation is
/// produced at run time by the bundled-SQLite oracle: Turso and SQLite must
/// return the same rows in the same order, or both must reject the
/// statement.
#[derive(Clone)]
struct MatrixRunCase {
    name: String,
    sql: String,
    modifiers: CaseModifiers,
}

#[async_trait]
impl Runnable for MatrixRunCase {
    fn name(&self) -> &str {
        &self.name
    }

    fn skip(&self) -> &[Skip] {
        &self.modifiers.skip
    }

    fn setups(&self) -> &[SetupRef] {
        &self.modifiers.setups
    }

    fn check_skip_conditions(&self, options: &RunOptions) -> Option<String> {
        for req in options
            .global_requires
            .iter()
            .chain(self.modifiers.requires.iter())
        {
            if !options.backend_capabilities.contains(&req.capability) {
                return Some(format!("requires {}: {}", req.capability, req.reason));
            }
        }
        None
    }

    fn queries_to_execute(&self) -> Vec<String> {
        vec![self.sql.clone()]
    }

    async fn evaluate_results(
        &self,
        results: Vec<QueryResult>,
        options: &RunOptions,
    ) -> TestOutcome {
        assert!(results.len() == 1);
        let turso = results.first().unwrap();

        // Run the same setups + statement against the bundled SQLite. The
        // setup names were validated at parse time, so lookups can't miss.
        let setups: Vec<String> = self
            .modifiers
            .setups
            .iter()
            .map(|s| &options.setups[&s.name])
            .filter(|setup| setup.runs_on(options.backend_type))
            .map(|setup| setup.sql.clone())
            .collect();
        let oracle = match run_oracle(&setups, &self.sql) {
            Ok(outcome) => outcome,
            Err(message) => return TestOutcome::Error { message },
        };

        match (turso.error.as_ref(), oracle) {
            (Some(_), OracleOutcome::Error(_)) => TestOutcome::Passed,
            (Some(turso_err), OracleOutcome::Rows(rows)) => TestOutcome::Failed {
                reason: format!(
                    "Turso errored but SQLite returned {} row(s):\n  turso error: {}",
                    rows.len(),
                    turso_err
                ),
            },
            (None, OracleOutcome::Error(sqlite_err)) => TestOutcome::Failed {
                reason: format!(
                    "SQLite errored but Turso returned {} row(s):\n  sqlite error: {}",
                    turso.rows.len(),
                    sqlite_err
                ),
            },
            (None, OracleOutcome::Rows(sqlite_rows)) => {
                if turso.rows == sqlite_rows {
                    return TestOutcome::Passed;
                }
                let join = |rows: &[Vec<String>]| {
                    rows.iter()
                        .map(|r| r.join("|"))
                        .collect::<Vec<_>>()
                        .join("\n")
                };
                let sqlite_str = join(&sqlite_rows);
                let turso_str = join(&turso.rows);
                let diff = similar::TextDiff::from_lines(&sqlite_str, &turso_str);
                let mut reason = String::from("--- sqlite (oracle)\n+++ turso\n");
                for change in diff.iter_all_changes() {
                    let sign = match change.tag() {
                        similar::ChangeTag::Delete => "-",
                        similar::ChangeTag::Insert => "+",
                        similar::ChangeTag::Equal => " ",
                    };
                    reason.push_str(&format!("{sign}{change}"));
                }
                TestOutcome::Failed { reason }
            }
        }
    }
}

/// Format EQP-only snapshot content (no bytecode).
fn format_eqp_snapshot_content(eqp_rows: &[Vec<String>]) -> String {
    use crate::snapshot::format_explain_query_plan_output;

    let mut output = String::new();
    output.push_str("QUERY PLAN\n");
    output.push_str(&format_explain_query_plan_output(eqp_rows));
    output
}

/// Format the combined snapshot content with both EXPLAIN QUERY PLAN and EXPLAIN output.
fn format_snapshot_content(eqp_rows: &[Vec<String>], explain_rows: &[Vec<String>]) -> String {
    use crate::snapshot::{format_explain_output, format_explain_query_plan_output};

    let mut output = String::new();

    // EXPLAIN QUERY PLAN section
    output.push_str("QUERY PLAN\n");
    output.push_str(&format_explain_query_plan_output(eqp_rows));
    output.push_str("\n\n");

    // EXPLAIN section
    output.push_str("BYTECODE\n");
    output.push_str(&format_explain_output(explain_rows));

    output
}

fn format_sqlite_snapshot_reference(
    snapshot: &SnapshotCase,
    results: &[QueryResult],
    options: &RunOptions,
) -> Result<String, String> {
    if options.db_config.location != DatabaseLocation::Memory {
        return Err("@sqlite-reference requires @database :memory:".to_string());
    }
    let setups: Vec<String> = snapshot
        .modifiers
        .setups
        .iter()
        .map(|setup| &options.setups[&setup.name])
        .filter(|setup| setup.runs_on(options.backend_type))
        .map(|setup| setup.sql.clone())
        .collect();
    let sqlite_rows = |sql: String| match run_oracle(&setups, &sql)? {
        OracleOutcome::Rows(rows) => Ok(rows),
        OracleOutcome::Error(error) => Err(format!("SQLite EXPLAIN failed: {error}")),
    };
    let sqlite_eqp = sqlite_rows(format!("EXPLAIN QUERY PLAN {}", snapshot.sql))?;
    let mut reference = String::from("\n\nSQLITE REFERENCE\n");
    if snapshot.eqp_only {
        reference.push_str(&format_eqp_snapshot_content(&sqlite_eqp));
        return Ok(reference);
    }

    let sqlite_explain = sqlite_rows(format!("EXPLAIN {}", snapshot.sql))?;
    reference.push_str(&format_snapshot_content(&sqlite_eqp, &sqlite_explain));
    let turso_explain = &results.get(1).expect("EXPLAIN already succeeded").rows;
    let sqlite_opcodes = snapshot_opcode_names(&sqlite_explain)?;
    let turso_opcodes = snapshot_opcode_names(turso_explain)?;
    let diff = similar::TextDiff::from_lines(&sqlite_opcodes, &turso_opcodes)
        .unified_diff()
        .context_radius(1)
        .header("sqlite opcodes", "turso opcodes")
        .to_string();
    reference.push_str("\n\nOPCODE DIFF\n");
    if diff.is_empty() {
        reference.push_str("same opcode order");
    } else {
        reference.push_str(diff.trim_end());
    }
    Ok(reference)
}

fn snapshot_opcode_names(rows: &[Vec<String>]) -> Result<String, String> {
    let mut names = String::new();
    for row in rows {
        let opcode = row
            .get(1)
            .ok_or_else(|| "EXPLAIN returned a row without an opcode".to_string())?;
        names.push_str(opcode);
        names.push('\n');
    }
    Ok(names)
}

// ============================================================================
// Generic test runner
// ============================================================================

/// Run a single test item (test or snapshot)
async fn run_single<B: SqlBackend, R: Runnable>(
    backend: Arc<B>,
    test: R,
    options: RunOptions,
) -> TestResult {
    let start = Instant::now();

    // Capture info for panic recovery
    let item_name = test.name().to_string();
    let file_path_for_panic = options.file_path.clone();
    let db_config_for_panic = options.db_config.clone();
    let test_for_panic = test.clone();
    let options_for_panic = options.clone();

    let test_future = async move {
        // Check if skipped (per-item skip overrides global skip)
        for skip in test.skip().iter().chain(options.global_skip.iter()) {
            let should_skip = match &skip.condition {
                None => true, // Unconditional skip
                Some(SkipCondition::Mvcc) => options.mvcc,
                Some(SkipCondition::Sqlite) => options.backend_is_sqlite,
                Some(SkipCondition::Postgres) => options.backend_type == Backend::Postgres,
                Some(SkipCondition::Debug) => cfg!(debug_assertions),
            };
            if should_skip {
                return TestResult {
                    name: test.name().to_string(),
                    file: options.file_path,
                    database: options.db_config,
                    outcome: TestOutcome::Skipped {
                        reason: skip.reason.clone(),
                    },
                    duration: start.elapsed(),
                };
            }
        }

        // Check additional skip conditions (e.g., capabilities)
        if let Some(reason) = test.check_skip_conditions(&options) {
            return TestResult {
                name: test.name().to_string(),
                file: options.file_path,
                database: options.db_config,
                outcome: TestOutcome::Skipped { reason },
                duration: start.elapsed(),
            };
        }

        if let Some(message) = test.check_backend_support(&options) {
            return TestResult {
                name: test.name().to_string(),
                file: options.file_path,
                database: options.db_config,
                outcome: TestOutcome::Error { message },
                duration: start.elapsed(),
            };
        }

        // Create database instance
        let mut db = match backend.create_database(&options.db_config).await {
            Ok(db) => db,
            Err(e) => {
                return TestResult {
                    name: test.name().to_string(),
                    file: options.file_path,
                    database: options.db_config,
                    outcome: TestOutcome::Error {
                        message: format!("failed to create database: {e}"),
                    },
                    duration: start.elapsed(),
                };
            }
        };

        // Run setups
        for setup_ref in test.setups() {
            if let Some(setup) = options.setups.get(&setup_ref.name) {
                if !setup.runs_on(options.backend_type) {
                    continue;
                }
                if let Err(e) = db.execute_setup(&setup.sql).await {
                    let _ = db.close().await;
                    return TestResult {
                        name: test.name().to_string(),
                        file: options.file_path,
                        database: options.db_config,
                        outcome: TestOutcome::Error {
                            message: format!("setup '{}' failed: {}", setup_ref.name, e),
                        },
                        duration: start.elapsed(),
                    };
                }
            } else {
                let _ = db.close().await;
                return TestResult {
                    name: test.name().to_string(),
                    file: options.file_path,
                    database: options.db_config,
                    outcome: TestOutcome::Error {
                        message: format!("setup '{}' not found", setup_ref.name),
                    },
                    duration: start.elapsed(),
                };
            }
        }

        // Execute all SQL queries
        let queries = test.queries_to_execute();
        let mut results = Vec::with_capacity(queries.len());
        for sql in queries {
            let execution = match test.wire() {
                Some(wire) => db.execute_wire(wire).await,
                None => {
                    execute_test_sql(db.as_mut(), &sql, options.verify_materialized_views).await
                }
            };
            match execution {
                Ok(r) => results.push(r),
                Err(e) => {
                    let _ = db.close().await;
                    let message = format!("execution failed: {e}");
                    // A crash or a timeout of the engine process.
                    let outcome = match e {
                        BackendError::Execute(_) => {
                            test.abnormal_end_outcome(AbnormalEnd::Crash, &message, &options)
                        }
                        BackendError::Timeout(_) => {
                            test.abnormal_end_outcome(AbnormalEnd::Hang, &message, &options)
                        }
                        _ => TestOutcome::Error { message },
                    };
                    return TestResult {
                        name: test.name().to_string(),
                        file: options.file_path,
                        database: options.db_config,
                        outcome,
                        duration: start.elapsed(),
                    };
                }
            }
        }

        // Close database - capture the file handle to keep temp files alive
        let file_handle = match db.close().await {
            Ok(handle) => handle,
            Err(e) => {
                return TestResult {
                    name: test.name().to_string(),
                    file: options.file_path,
                    database: options.db_config,
                    outcome: TestOutcome::Error {
                        message: format!("failed to close database: {e}"),
                    },
                    duration: start.elapsed(),
                };
            }
        };

        // Evaluate results
        let mut outcome = test.evaluate_results(results, &options).await;

        // Run cross-check integrity if:
        // - test has @cross-check-integrity annotation
        // - cross-check binary is configured
        // - test passed
        // - database is not readonly (readonly DBs are pre-generated)
        // - test doesn't expect an error
        // - MVCC mode is off (MVCC databases have turso-specific format)
        if test.cross_check_integrity()
            && matches!(outcome, TestOutcome::Passed)
            && !options.db_config.readonly
            && !test.expects_error()
            && !options.mvcc
        {
            if let Some(ref binary) = options.cross_check_binary {
                if let Some(ref db_path) = file_handle.path {
                    match run_cross_check_integrity(binary, db_path).await {
                        Ok(()) => {} // integrity check passed
                        Err(msg) => {
                            outcome = TestOutcome::Failed {
                                reason: format!("cross-check integrity_check failed: {msg}"),
                            };
                        }
                    }
                }
            }
        }

        // file_handle is dropped here, cleaning up temp files
        drop(file_handle);

        TestResult {
            name: test.name().to_string(),
            file: options.file_path,
            database: options.db_config,
            outcome,
            duration: start.elapsed(),
        }
    };

    match AssertUnwindSafe(test_future).catch_unwind().await {
        Ok(result) => result,
        Err(panic_info) => {
            let panic_message = if let Some(s) = panic_info.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = panic_info.downcast_ref::<String>() {
                s.clone()
            } else {
                "unknown panic".to_string()
            };

            TestResult {
                name: item_name,
                file: file_path_for_panic,
                database: db_config_for_panic,
                outcome: test_for_panic.abnormal_end_outcome(
                    AbnormalEnd::Crash,
                    &format!("panic: {panic_message}"),
                    &options_for_panic,
                ),
                duration: start.elapsed(),
            }
        }
    }
}

/// Result of loading test files
pub struct LoadedTests {
    /// Successfully parsed test files with their paths
    pub(crate) files: Vec<(PathBuf, TestFile)>,
    /// Parse/read errors as FileResults (for reporting)
    pub(crate) errors: Vec<FileResult>,
}

impl LoadedTests {
    /// Get just the TestFile references for scanning (e.g., for default database needs)
    pub fn test_files(&self) -> impl Iterator<Item = &TestFile> {
        self.files.iter().map(|(_, tf)| tf)
    }
}

/// Load and parse test files from paths
///
/// This function handles:
/// - Resolving directories (globbing for .sqltest files)
/// - Reading and parsing each file, running `lint` on each test
/// - Collecting parse errors separately for reporting
pub async fn load_test_files(
    paths: &[PathBuf],
    lint: crate::parser::TestLint<'_>,
) -> Result<LoadedTests, BackendError> {
    let mut files = Vec::new();
    let mut errors = Vec::new();

    for path in paths {
        if path.is_dir() {
            let pattern = path.join("**/*.sqltest");
            let pattern_str = pattern.to_string_lossy();

            for entry in glob::glob(&pattern_str)
                .map_err(|e| BackendError::Execute(format!("invalid glob pattern: {e}")))?
            {
                match entry {
                    Ok(file_path) => {
                        load_single_file(&file_path, lint, &mut files, &mut errors).await;
                    }
                    Err(e) => {
                        return Err(BackendError::Execute(format!("glob error: {e}")));
                    }
                }
            }
        } else if path.is_file() {
            load_single_file(path, lint, &mut files, &mut errors).await;
        }
    }

    Ok(LoadedTests { files, errors })
}

async fn load_single_file(
    path: &PathBuf,
    lint: crate::parser::TestLint<'_>,
    files: &mut Vec<(PathBuf, TestFile)>,
    errors: &mut Vec<FileResult>,
) {
    match tokio::fs::read_to_string(path).await {
        Ok(content) => match crate::parser::parse_with_lint(&content, lint) {
            Ok(test_file) => {
                files.push((path.clone(), test_file));
            }
            Err(e) => {
                errors.push(FileResult {
                    file: path.clone(),
                    results: vec![TestResult {
                        name: "parse".to_string(),
                        file: path.clone(),
                        database: DatabaseConfig {
                            location: crate::parser::ast::DatabaseLocation::Memory,
                            readonly: false,
                        },
                        outcome: TestOutcome::Error {
                            message: format!("parse error: {e}"),
                        },
                        duration: Duration::ZERO,
                    }],
                    duration: Duration::ZERO,
                });
            }
        },
        Err(e) => {
            errors.push(FileResult {
                file: path.clone(),
                results: vec![TestResult {
                    name: "read".to_string(),
                    file: path.clone(),
                    database: DatabaseConfig {
                        location: crate::parser::ast::DatabaseLocation::Memory,
                        readonly: false,
                    },
                    outcome: TestOutcome::Error {
                        message: format!("read error: {e}"),
                    },
                    duration: Duration::ZERO,
                }],
                duration: Duration::ZERO,
            });
        }
    }
}

/// Result of running a single test
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TestResult {
    /// Test name
    pub(crate) name: String,
    /// Source file
    pub(crate) file: PathBuf,
    /// Database config used
    pub(crate) database: DatabaseConfig,
    /// Outcome
    pub(crate) outcome: TestOutcome,
    /// Execution duration
    pub(crate) duration: Duration,
}

/// Outcome of a test
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum TestOutcome {
    /// Test passed
    Passed,
    /// An `@issue` test passed: Turso still gives a wrong answer, so the
    /// issue still reproduces.
    KnownIssue { issue: u64 },
    /// Test failed (assertion)
    Failed { reason: String },
    /// Test was skipped
    Skipped { reason: String },
    /// Test encountered an error
    Error { message: String },
    /// Snapshot test: new snapshot created
    SnapshotNew { content: String },
    /// Snapshot test: snapshot updated
    SnapshotUpdated { old: String, new: String },
    /// Snapshot test: snapshot mismatch
    SnapshotMismatch {
        expected: String,
        actual: String,
        diff: String,
    },
}

impl TestOutcome {
    pub fn is_passed(&self) -> bool {
        matches!(self, TestOutcome::Passed | TestOutcome::KnownIssue { .. })
    }

    pub(crate) fn is_failed(&self) -> bool {
        matches!(
            self,
            TestOutcome::Failed { .. } | TestOutcome::SnapshotMismatch { .. }
        )
    }

    pub fn is_skipped(&self) -> bool {
        matches!(self, TestOutcome::Skipped { .. })
    }

    pub(crate) fn is_error(&self) -> bool {
        matches!(self, TestOutcome::Error { .. })
    }

    pub fn is_snapshot_new(&self) -> bool {
        matches!(self, TestOutcome::SnapshotNew { .. })
    }

    pub fn is_snapshot_updated(&self) -> bool {
        matches!(self, TestOutcome::SnapshotUpdated { .. })
    }

    pub fn is_snapshot_mismatch(&self) -> bool {
        matches!(self, TestOutcome::SnapshotMismatch { .. })
    }
}

/// Result of running all tests in a file
#[derive(Debug)]
pub struct FileResult {
    /// Source file path
    pub(crate) file: PathBuf,
    /// Individual test results
    pub(crate) results: Vec<TestResult>,
    /// Total duration
    pub duration: Duration,
}

/// Aggregated results from a test run
#[derive(Debug, Default)]
pub struct RunSummary {
    /// Total tests run
    pub(crate) total: usize,
    /// Tests passed
    pub(crate) passed: usize,
    /// Tests failed
    pub(crate) failed: usize,
    /// Tests skipped
    pub(crate) skipped: usize,
    /// Tests with errors
    pub(crate) errors: usize,
    /// Snapshots created (new)
    pub(crate) snapshots_new: usize,
    /// Snapshots updated
    pub(crate) snapshots_updated: usize,
    /// Snapshot mismatches
    snapshots_mismatch: usize,
    /// Total duration
    pub(crate) duration: Duration,
}

impl RunSummary {
    fn add(&mut self, outcome: &TestOutcome) {
        self.total += 1;
        match outcome {
            TestOutcome::Passed | TestOutcome::KnownIssue { .. } => self.passed += 1,
            TestOutcome::Failed { .. } => self.failed += 1,
            TestOutcome::Skipped { .. } => self.skipped += 1,
            TestOutcome::Error { .. } => self.errors += 1,
            TestOutcome::SnapshotNew { .. } => {
                self.snapshots_new += 1;
                // New snapshots without update mode don't fail
            }
            TestOutcome::SnapshotUpdated { .. } => {
                self.snapshots_updated += 1;
                self.passed += 1; // Count as passed since it was updated
            }
            TestOutcome::SnapshotMismatch { .. } => {
                self.snapshots_mismatch += 1;
                self.failed += 1;
            }
        }
    }

    pub(crate) fn is_success(&self) -> bool {
        self.failed == 0 && self.errors == 0
    }
}

/// Test runner configuration
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Maximum concurrent jobs
    max_jobs: usize,
    /// Test name filter (glob pattern)
    filter: Option<String>,
    /// Whether MVCC mode is enabled
    mvcc: bool,
    /// Snapshot update mode (Auto, New, Always, No)
    snapshot_update_mode: SnapshotUpdateMode,
    /// Snapshot name filter (glob pattern)
    snapshot_filter: Option<String>,
    /// Path to binary for cross-checking integrity (None = disabled).
    /// Used by tests annotated with `@cross-check-integrity`.
    cross_check_binary: Option<PathBuf>,
    /// Stop the run at the first failed test or error
    fail_fast: bool,
    /// Write a line to stdout when a test starts, for the parent of an
    /// isolated run
    report_starts: bool,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            max_jobs: num_cpus::get(),
            filter: None,
            mvcc: false,
            snapshot_update_mode: SnapshotUpdateMode::Auto,
            snapshot_filter: None,
            cross_check_binary: None,
            fail_fast: false,
            report_starts: false,
        }
    }
}

impl RunnerConfig {
    pub(crate) fn with_max_jobs(mut self, jobs: usize) -> Self {
        self.max_jobs = jobs;
        self
    }

    pub(crate) fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    pub(crate) fn with_mvcc(mut self, mvcc: bool) -> Self {
        self.mvcc = mvcc;
        self
    }

    pub(crate) fn with_snapshot_update_mode(mut self, mode: SnapshotUpdateMode) -> Self {
        self.snapshot_update_mode = mode;
        self
    }

    pub(crate) fn with_snapshot_filter(mut self, filter: impl Into<String>) -> Self {
        self.snapshot_filter = Some(filter.into());
        self
    }

    pub(crate) fn with_cross_check_binary(mut self, binary: PathBuf) -> Self {
        self.cross_check_binary = Some(binary);
        self
    }

    pub(crate) fn with_fail_fast(mut self, fail_fast: bool) -> Self {
        self.fail_fast = fail_fast;
        self
    }

    pub(crate) fn with_report_starts(mut self, report_starts: bool) -> Self {
        self.report_starts = report_starts;
        self
    }
}

/// Main test runner
pub struct TestRunner<B: SqlBackend> {
    backend: Arc<B>,
    config: RunnerConfig,
    semaphore: Arc<Semaphore>,
}

impl<B: SqlBackend + 'static> TestRunner<B> {
    pub(crate) fn new(backend: B) -> Self {
        let config = RunnerConfig::default();
        let semaphore = Arc::new(Semaphore::new(config.max_jobs));
        Self {
            backend: Arc::new(backend),
            config,
            semaphore,
        }
    }

    pub(crate) fn with_config(mut self, config: RunnerConfig) -> Self {
        self.semaphore = Arc::new(Semaphore::new(config.max_jobs));
        self.config = config;
        self
    }

    /// The tests of a parsed file that this run selects, with their options
    fn file_tests(&self, path: &Path, test_file: &TestFile) -> Vec<(TestCase, RunOptions)> {
        let mut jobs = Vec::new();
        let backend_type = self.backend.backend_type();
        let backend_capabilities = self.backend.capabilities();

        // For each database configuration
        for db_config in &test_file.databases {
            // For each test
            for test in &test_file.tests {
                // Apply filter if present
                if let Some(ref filter) = self.config.filter {
                    if !matches_filter(&test.name, filter) {
                        continue;
                    }
                }

                // Skip tests that don't match the current backend
                if let Some(required_backend) = test.modifiers.backend {
                    if required_backend != backend_type {
                        continue;
                    }
                }

                let test = test.clone();

                // Upgrade :memory: to :temp: when cross-check is enabled for this test
                let effective_db_config = maybe_upgrade_memory_to_temp(
                    db_config,
                    test.modifiers.cross_check_integrity,
                    &self.config.cross_check_binary,
                );

                let options = RunOptions {
                    file_path: path.to_path_buf(),
                    db_config: effective_db_config,
                    setups: test_file.setups.clone(),
                    mvcc: self.config.mvcc,
                    global_skip: test_file.global_skip.clone(),
                    global_requires: test_file.global_requires.clone(),
                    backend_capabilities: backend_capabilities.clone(),
                    backend_type,
                    backend_is_sqlite: self.backend.is_sqlite(),
                    backend_reports_sqlstate: self.backend.reports_sqlstate(),
                    backend_speaks_wire: self.backend.supports_wire_protocol(),
                    // Tests don't use snapshots, but we still need the field
                    snapshot_update_mode: SnapshotUpdateMode::No,
                    cross_check_binary: self.config.cross_check_binary.clone(),
                    verify_materialized_views: test_file.verify_materialized_views
                        && self.backend.supports_materialized_view_verification(),
                };

                jobs.push((test, options));
            }
        }

        jobs
    }

    /// The snapshot tests of a parsed file that this run selects, with their options
    fn snapshot_tests(&self, path: &Path, test_file: &TestFile) -> Vec<(SnapshotCase, RunOptions)> {
        let mut jobs = Vec::new();

        // Skip all snapshots if backend doesn't support them (e.g., sqlite3 CLI)
        if !self.backend.supports_snapshots() {
            return jobs;
        }

        let backend_type = self.backend.backend_type();

        let backend_capabilities = self.backend.capabilities();

        // For each database configuration (snapshots use the first one)
        if let Some(db_config) = test_file.databases.first() {
            // For each snapshot
            for snapshot in &test_file.snapshots {
                // Apply snapshot filter if present
                if let Some(ref filter) = self.config.snapshot_filter {
                    if !matches_filter(&snapshot.name, filter) {
                        continue;
                    }
                }

                // Also check the regular filter (it applies to both tests and snapshots)
                if let Some(ref filter) = self.config.filter {
                    if !matches_filter(&snapshot.name, filter) {
                        continue;
                    }
                }

                // Skip snapshots that don't match the current backend
                if let Some(required_backend) = snapshot.modifiers.backend {
                    if required_backend != backend_type {
                        continue;
                    }
                }

                let snapshot = snapshot.clone();

                let options = RunOptions {
                    file_path: path.to_path_buf(),
                    db_config: db_config.clone(),
                    setups: test_file.setups.clone(),
                    mvcc: self.config.mvcc,
                    global_skip: test_file.global_skip.clone(),
                    global_requires: test_file.global_requires.clone(),
                    backend_capabilities: backend_capabilities.clone(),
                    backend_type,
                    backend_is_sqlite: self.backend.is_sqlite(),
                    backend_reports_sqlstate: self.backend.reports_sqlstate(),
                    backend_speaks_wire: self.backend.supports_wire_protocol(),
                    snapshot_update_mode: self.config.snapshot_update_mode,
                    cross_check_binary: self.config.cross_check_binary.clone(),
                    verify_materialized_views: false,
                };

                jobs.push((snapshot, options));
            }
        }

        jobs
    }

    /// The matrix expansions of a parsed file that this run selects, with their options.
    /// Matrix cases run only on the Rust backend: the oracle comparison
    /// renders both engines' values through that backend's formatting.
    fn matrix_tests(&self, path: &Path, test_file: &TestFile) -> Vec<(MatrixRunCase, RunOptions)> {
        let mut jobs = Vec::new();
        let backend_type = self.backend.backend_type();
        if backend_type != Backend::Rust {
            return jobs;
        }
        let backend_capabilities = self.backend.capabilities();

        // Like snapshots, matrices use the first database configuration.
        if let Some(db_config) = test_file.databases.first() {
            for matrix in &test_file.matrices {
                for expansion in matrix.expand() {
                    if let Some(ref filter) = self.config.filter {
                        if !matches_filter(&expansion.name, filter) {
                            continue;
                        }
                    }

                    let case = MatrixRunCase {
                        name: expansion.name,
                        sql: expansion.sql,
                        modifiers: matrix.modifiers.clone(),
                    };

                    let options = RunOptions {
                        file_path: path.to_path_buf(),
                        db_config: db_config.clone(),
                        setups: test_file.setups.clone(),
                        mvcc: self.config.mvcc,
                        global_skip: test_file.global_skip.clone(),
                        global_requires: test_file.global_requires.clone(),
                        backend_capabilities: backend_capabilities.clone(),
                        backend_type,
                        backend_is_sqlite: self.backend.is_sqlite(),
                        backend_reports_sqlstate: self.backend.reports_sqlstate(),
                        backend_speaks_wire: self.backend.supports_wire_protocol(),
                        snapshot_update_mode: self.config.snapshot_update_mode,
                        cross_check_binary: self.config.cross_check_binary.clone(),
                        verify_materialized_views: false,
                    };

                    jobs.push((case, options));
                }
            }
        }

        jobs
    }

    /// Spawn one task for each job. A task waits for a permit of the semaphore before it runs.
    fn spawn_jobs<R: Runnable>(
        &self,
        jobs: Vec<(R, RunOptions)>,
        futures: &FuturesUnordered<tokio::task::JoinHandle<TestResult>>,
    ) {
        for (test, options) in jobs {
            let backend = Arc::clone(&self.backend);
            let semaphore = Arc::clone(&self.semaphore);
            let report_starts = self.config.report_starts;
            futures.push(tokio::spawn(async move {
                let _permit = semaphore.acquire_owned().await.unwrap();
                if report_starts {
                    crate::isolate::write_child_line(&crate::isolate::ChildLine::Started {
                        name: test.name().to_string(),
                        database: options.db_config.clone(),
                    });
                }
                run_single(backend, test, options).await
            }));
        }
    }

    /// Run all tests in a file
    pub async fn run_file(
        &self,
        path: &Path,
        test_file: &TestFile,
    ) -> Result<FileResult, BackendError> {
        let start = Instant::now();
        let mut futures = FuturesUnordered::new();
        self.spawn_jobs(self.file_tests(path, test_file), &futures);
        self.spawn_jobs(self.matrix_tests(path, test_file), &futures);

        let mut results = Vec::new();
        while let Some(result) = futures.next().await {
            match result {
                Ok(test_result) => results.push(test_result),
                Err(e) => {
                    // JoinError - task panicked
                    results.push(TestResult {
                        name: "unknown".to_string(),
                        file: path.to_path_buf(),
                        database: DatabaseConfig {
                            location: crate::parser::ast::DatabaseLocation::Memory,
                            readonly: false,
                        },
                        outcome: TestOutcome::Error {
                            message: format!("task panicked: {e}"),
                        },
                        duration: Duration::ZERO,
                    });
                }
            }
        }

        Ok(FileResult {
            file: path.to_path_buf(),
            results,
            duration: start.elapsed(),
        })
    }

    /// Run tests from multiple paths (files or directories) - all in parallel
    /// `output` gets each test result as it completes
    ///
    /// This is a convenience method that loads and runs tests in one call.
    /// For more control (e.g., to inspect files before running), use
    /// `load_test_files` followed by `run_loaded_tests`.
    #[cfg(test)]
    async fn run_paths(
        &self,
        paths: &[PathBuf],
        output: &mut dyn OutputFormat,
    ) -> Result<Vec<FileResult>, BackendError> {
        let loaded = load_test_files(paths, &crate::parser::reject_compat_gap).await?;
        self.run_loaded_tests(loaded, output).await
    }

    /// Run pre-loaded test files
    ///
    /// Use this when you need to inspect the test files before running
    /// (e.g., to check for default database needs).
    ///
    /// `output` gets the selected tests before any of them runs, and then each
    /// test result as it completes.
    pub(crate) async fn run_loaded_tests(
        &self,
        loaded: LoadedTests,
        output: &mut dyn OutputFormat,
    ) -> Result<Vec<FileResult>, BackendError> {
        let start = Instant::now();

        // Report any parse/read errors
        for error_result in &loaded.errors {
            for result in &error_result.results {
                output.write_test(result);
                output.flush();
            }
        }
        if self.config.fail_fast && !loaded.errors.is_empty() {
            return Ok(loaded.errors);
        }

        let jobs: Vec<_> = loaded
            .files
            .iter()
            .map(|(path, test_file)| {
                (
                    self.file_tests(path, test_file),
                    self.snapshot_tests(path, test_file),
                    self.matrix_tests(path, test_file),
                )
            })
            .collect();
        // Report all selected tests before the first one starts: a test can end
        // the process, and the parent of an isolated run must know which tests
        // did not report a result.
        for (tests, snapshots, matrices) in &jobs {
            let planned = tests
                .iter()
                .map(|(test, options)| planned_test(test, options))
                .chain(
                    snapshots
                        .iter()
                        .map(|(test, options)| planned_test(test, options)),
                )
                .chain(
                    matrices
                        .iter()
                        .map(|(test, options)| planned_test(test, options)),
                );
            for (name, options, issue_ends) in planned {
                output.write_planned(
                    &options.file_path,
                    name,
                    &options.db_config,
                    issue_ends.as_ref(),
                );
            }
        }
        output.flush();

        // Spawn ALL test tasks from ALL files at once into a single FuturesUnordered
        let mut all_futures: FuturesUnordered<tokio::task::JoinHandle<TestResult>> =
            FuturesUnordered::new();
        for (tests, snapshots, matrices) in jobs {
            self.spawn_jobs(tests, &all_futures);
            self.spawn_jobs(snapshots, &all_futures);
            self.spawn_jobs(matrices, &all_futures);
        }

        // Collect results, grouped by file
        let mut results_by_file: std::collections::HashMap<PathBuf, Vec<TestResult>> =
            std::collections::HashMap::new();

        while let Some(result) = all_futures.next().await {
            let test_result = match result {
                Ok(r) => r,
                Err(e) => {
                    // JoinError doesn't tell us which file, but this is rare
                    // Just report as an error without grouping
                    let result = TestResult {
                        name: "unknown".to_string(),
                        file: PathBuf::from("unknown"),
                        database: DatabaseConfig {
                            location: crate::parser::ast::DatabaseLocation::Memory,
                            readonly: false,
                        },
                        outcome: TestOutcome::Error {
                            message: format!("task panicked: {e}"),
                        },
                        duration: Duration::ZERO,
                    };
                    output.write_test(&result);
                    output.flush();
                    continue;
                }
            };

            // Call the callback with each result as it completes
            output.write_test(&test_result);
            output.flush();

            let stop = self.config.fail_fast
                && (test_result.outcome.is_failed() || test_result.outcome.is_error());

            // Use test_result.file for grouping
            let file_path = test_result.file.clone();
            results_by_file
                .entry(file_path)
                .or_default()
                .push(test_result);

            if stop {
                for handle in all_futures.iter() {
                    handle.abort();
                }
                break;
            }
        }

        // Convert to FileResults
        let mut all_results = loaded.errors;
        let total_duration = start.elapsed();

        for (path, results) in results_by_file {
            all_results.push(FileResult {
                file: path,
                results,
                duration: total_duration, // Approximate - all ran in parallel
            });
        }

        Ok(all_results)
    }
}

/// Upgrade :memory: databases to :temp: when a test has `@cross-check-integrity`
/// and a cross-check binary is configured, so there is a file on disk to check.
fn maybe_upgrade_memory_to_temp(
    config: &DatabaseConfig,
    cross_check_integrity: bool,
    cross_check_binary: &Option<PathBuf>,
) -> DatabaseConfig {
    if cross_check_integrity
        && cross_check_binary.is_some()
        && config.location == DatabaseLocation::Memory
    {
        DatabaseConfig {
            location: DatabaseLocation::TempFile,
            readonly: config.readonly,
        }
    } else {
        config.clone()
    }
}

/// Check if test name matches filter pattern
fn matches_filter(name: &str, pattern: &str) -> bool {
    // Simple glob matching: * matches anything
    if pattern.contains('*') {
        let parts: Vec<&str> = pattern.split('*').collect();
        if parts.len() == 2 {
            // prefix* or *suffix or prefix*suffix
            let prefix = parts[0];
            let suffix = parts[1];
            name.starts_with(prefix) && name.ends_with(suffix)
        } else {
            // Multiple * - just check contains for now
            parts
                .iter()
                .all(|part| part.is_empty() || name.contains(part))
        }
    } else {
        // Exact match
        name == pattern
    }
}

/// Run `PRAGMA integrity_check` on a database file using an external binary.
/// Returns Ok(()) if the check passes ("ok"), or Err(message) with details.
async fn run_cross_check_integrity(binary: &Path, db_path: &Path) -> Result<(), String> {
    use tokio::process::Command;

    let mut cmd = Command::new(binary);

    // Detect if binary is tursodb (needs -q and list mode flags)
    let is_turso = binary
        .file_name()
        .and_then(|n| n.to_str())
        .map(|name| name.starts_with("tursodb") || name.starts_with("turso"))
        .unwrap_or(false);

    cmd.arg(db_path);

    if is_turso {
        cmd.arg("-q");
        cmd.arg("-m").arg("list");
    }

    cmd.arg("PRAGMA integrity_check;");

    let output = cmd
        .output()
        .await
        .map_err(|e| format!("failed to run {}: {e}", binary.display()))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    if !output.status.success() {
        return Err(format!(
            "{} exited with {}: {}{}",
            binary.display(),
            output.status,
            stderr.trim(),
            if !stdout.trim().is_empty() {
                format!("\n{}", stdout.trim())
            } else {
                String::new()
            }
        ));
    }

    let result = stdout.trim();
    if result == "ok" {
        Ok(())
    } else {
        Err(result.to_string())
    }
}

/// Compute summary from file results
pub fn summarize(start: Instant, results: &[FileResult]) -> RunSummary {
    let mut summary = RunSummary::default();

    for file_result in results {
        for test_result in &file_result.results {
            summary.add(&test_result.outcome);
        }
    }

    summary.duration = start.elapsed();
    summary
}

/// The name of a selected test and how a crash or a timeout of the test
/// counts, if it reproduces an issue.
fn planned_test<'a, T: Runnable>(
    test: &'a T,
    options: &'a RunOptions,
) -> (&'a str, &'a RunOptions, Option<IssueEnds>) {
    let issue_ends = test.issue(options).map(|issue| IssueEnds {
        issue,
        reproduced_by: [AbnormalEnd::Crash, AbnormalEnd::Hang]
            .into_iter()
            .filter(|end| {
                matches!(
                    test.abnormal_end_outcome(*end, "the process ended", options),
                    TestOutcome::KnownIssue { .. }
                )
            })
            .collect(),
    });
    (test.name(), options, issue_ends)
}

/// How a crash or a timeout of the process that runs an `@issue` test counts,
/// for the parent of an isolated run, which does not have the test.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct IssueEnds {
    issue: u64,
    /// The ends that reproduce the issue. A test with an
    /// `expect @<backend> crash` or `hang` block has only that end here.
    reproduced_by: Vec<AbnormalEnd>,
}

impl IssueEnds {
    /// The outcome of the test when the process ended with `end`. `reason`
    /// tells what occurred.
    pub(crate) fn outcome(&self, end: AbnormalEnd, reason: String) -> TestOutcome {
        if self.reproduced_by.contains(&end) {
            return TestOutcome::KnownIssue { issue: self.issue };
        }
        match self.reproduced_by.as_slice() {
            [expected] => abnormal_end_mismatch(self.issue, *expected, end, &reason),
            _ => TestOutcome::Failed { reason },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_matches_filter_exact() {
        assert!(matches_filter("select-test", "select-test"));
        assert!(!matches_filter("select-test", "other-test"));
    }

    #[test]
    fn test_matches_filter_prefix() {
        assert!(matches_filter("select-test", "select-*"));
        assert!(matches_filter("select-anything", "select-*"));
        assert!(!matches_filter("other-test", "select-*"));
    }

    #[test]
    fn test_matches_filter_suffix() {
        assert!(matches_filter("select-test", "*-test"));
        assert!(matches_filter("other-test", "*-test"));
        assert!(!matches_filter("select-thing", "*-test"));
    }

    #[test]
    fn test_matches_filter_contains() {
        assert!(matches_filter("select-join-test", "*join*"));
        assert!(!matches_filter("select-test", "*join*"));
    }

    #[test]
    fn test_summary_add() {
        let mut summary = RunSummary::default();
        summary.add(&TestOutcome::Passed);
        summary.add(&TestOutcome::Passed);
        summary.add(&TestOutcome::Failed {
            reason: "mismatch".to_string(),
        });
        summary.add(&TestOutcome::Skipped {
            reason: "skip".to_string(),
        });

        assert_eq!(summary.total, 4);
        assert_eq!(summary.passed, 2);
        assert_eq!(summary.failed, 1);
        assert_eq!(summary.skipped, 1);
        assert!(!summary.is_success());
    }

    #[tokio::test]
    async fn fail_fast_runs_no_tests_when_a_file_does_not_parse() {
        let broken = r#"
@database :memory:

test broken {
"#;
        let passes = r#"
@database :memory:

test passes {
    SELECT 1;
}
expect {
    1
}
"#;
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("broken.sqltest"), broken).unwrap();
        std::fs::write(dir.path().join("passes.sqltest"), passes).unwrap();
        let config = RunnerConfig::default().with_fail_fast(true);
        let runner = TestRunner::new(OneRowBackend {
            backend_type: Backend::Rust,
        })
        .with_config(config);

        let results = runner
            .run_paths(
                &[dir.path().to_path_buf()],
                crate::create_output(crate::Format::Json).as_mut(),
            )
            .await
            .unwrap();

        let summary = summarize(Instant::now(), &results);
        assert_eq!(summary.errors, 1);
        assert_eq!(summary.total, 1);
    }

    #[tokio::test]
    async fn fail_fast_stops_after_the_first_failed_test() {
        let source = r#"
@database :memory:

test fails {
    SELECT 1;
}
expect {
    2
}

test passes-1 {
    SELECT 1;
}
expect {
    1
}

test passes-2 {
    SELECT 1;
}
expect {
    1
}
"#;
        let loaded = LoadedTests {
            files: vec![(
                PathBuf::from("fail-fast.sqltest"),
                crate::parse(source).unwrap(),
            )],
            errors: vec![],
        };
        let config = RunnerConfig::default()
            .with_max_jobs(1)
            .with_fail_fast(true);
        let runner = TestRunner::new(OneRowBackend {
            backend_type: Backend::Rust,
        })
        .with_config(config);

        let results = runner
            .run_loaded_tests(loaded, crate::create_output(crate::Format::Json).as_mut())
            .await
            .unwrap();

        let summary = summarize(Instant::now(), &results);
        assert_eq!(summary.failed, 1);
        assert!(summary.total < 3, "ran {} of 3 tests", summary.total);
    }

    #[tokio::test]
    async fn skip_if_postgres_skips_only_on_the_postgres_backend() {
        let file = crate::parser::parse(
            r#"
@database :memory:

@skip-if postgres "EXPLAIN shows the Turso query plan"
test select-1 {
    SELECT 1;
}
expect {
    1
}
"#,
        )
        .unwrap();

        for backend_type in Backend::ALL.iter().copied() {
            let options = RunOptions {
                file_path: PathBuf::from("skip.sqltest"),
                db_config: file.databases[0].clone(),
                setups: file.setups.clone(),
                mvcc: false,
                global_skip: file.global_skip.clone(),
                global_requires: file.global_requires.clone(),
                backend_capabilities: HashSet::new(),
                backend_type,
                backend_is_sqlite: false,
                backend_reports_sqlstate: false,
                backend_speaks_wire: false,
                snapshot_update_mode: SnapshotUpdateMode::No,
                cross_check_binary: None,
                verify_materialized_views: false,
            };
            let backend = Arc::new(OneRowBackend { backend_type });
            let result = run_single(backend, file.tests[0].clone(), options).await;
            match backend_type {
                Backend::Postgres => assert!(
                    matches!(
                        &result.outcome,
                        TestOutcome::Skipped { reason } if reason == "EXPLAIN shows the Turso query plan"
                    ),
                    "{:?}",
                    result.outcome
                ),
                _ => assert!(
                    matches!(result.outcome, TestOutcome::Passed),
                    "{backend_type}: {:?}",
                    result.outcome
                ),
            }
        }
    }

    #[tokio::test]
    async fn setup_for_one_backend_runs_only_on_that_backend() {
        let file = crate::parser::parse(
            r#"
@database :memory:

@backend postgres
setup postgres_functions {
    CREATE FUNCTION one() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;
}

@setup postgres_functions
test select-1 {
    SELECT 1;
}
expect {
    1
}
"#,
        )
        .unwrap();

        for backend_type in Backend::ALL.iter().copied() {
            let options = RunOptions {
                file_path: PathBuf::from("setup.sqltest"),
                db_config: file.databases[0].clone(),
                setups: file.setups.clone(),
                mvcc: false,
                global_skip: file.global_skip.clone(),
                global_requires: file.global_requires.clone(),
                backend_capabilities: HashSet::new(),
                backend_type,
                backend_is_sqlite: false,
                backend_reports_sqlstate: false,
                backend_speaks_wire: false,
                snapshot_update_mode: SnapshotUpdateMode::No,
                cross_check_binary: None,
                verify_materialized_views: false,
            };
            let backend = Arc::new(SetupFailsBackend { backend_type });
            let result = run_single(backend, file.tests[0].clone(), options).await;
            match backend_type {
                Backend::Postgres => assert!(
                    matches!(
                        &result.outcome,
                        TestOutcome::Error { message } if message.starts_with("setup 'postgres_functions' failed")
                    ),
                    "{:?}",
                    result.outcome
                ),
                _ => assert!(
                    matches!(result.outcome, TestOutcome::Passed),
                    "{backend_type}: {:?}",
                    result.outcome
                ),
            }
        }
    }

    #[tokio::test]
    async fn sqlstate_is_rejected_on_backends_whose_errors_have_none() {
        let file = crate::parser::parse(
            r#"
@database :memory:

test missing-table {
    SELECT * FROM missing;
}
@sqlstate 42P01
expect error {
}
"#,
        )
        .unwrap();

        for reports_sqlstate in [false, true] {
            let backend = Arc::new(MissingTableBackend { reports_sqlstate });
            let options = RunOptions {
                file_path: PathBuf::from("sqlstate.sqltest"),
                db_config: file.databases[0].clone(),
                setups: file.setups.clone(),
                mvcc: false,
                global_skip: file.global_skip.clone(),
                global_requires: file.global_requires.clone(),
                backend_capabilities: HashSet::new(),
                backend_type: backend.backend_type(),
                backend_is_sqlite: false,
                backend_reports_sqlstate: backend.reports_sqlstate(),
                backend_speaks_wire: backend.supports_wire_protocol(),
                snapshot_update_mode: SnapshotUpdateMode::No,
                cross_check_binary: None,
                verify_materialized_views: false,
            };
            let result = run_single(backend, file.tests[0].clone(), options).await;
            if reports_sqlstate {
                assert!(
                    matches!(result.outcome, TestOutcome::Passed),
                    "{:?}",
                    result.outcome
                );
            } else {
                assert!(
                    matches!(
                        &result.outcome,
                        TestOutcome::Error { message } if message.starts_with("@sqlstate needs a backend")
                    ),
                    "{:?}",
                    result.outcome
                );
            }
        }
    }

    /// A backend whose every query fails because a table is missing.
    struct MissingTableBackend {
        reports_sqlstate: bool,
    }

    #[async_trait]
    impl SqlBackend for MissingTableBackend {
        fn name(&self) -> &str {
            "missing-table"
        }

        fn backend_type(&self) -> Backend {
            if self.reports_sqlstate {
                Backend::Tursopg
            } else {
                Backend::Rust
            }
        }

        fn capabilities(&self) -> HashSet<Capability> {
            HashSet::new()
        }

        fn reports_sqlstate(&self) -> bool {
            self.reports_sqlstate
        }

        async fn create_database(
            &self,
            _config: &DatabaseConfig,
        ) -> Result<Box<dyn crate::backends::DatabaseInstance>, BackendError> {
            Ok(Box::new(MissingTableDatabase {
                reports_sqlstate: self.reports_sqlstate,
            }))
        }
    }

    struct MissingTableDatabase {
        reports_sqlstate: bool,
    }

    #[async_trait]
    impl crate::backends::DatabaseInstance for MissingTableDatabase {
        async fn execute(&mut self, _sql: &str) -> Result<QueryResult, BackendError> {
            if self.reports_sqlstate {
                Ok(QueryResult::error_with_sqlstate(
                    "relation \"missing\" does not exist",
                    Some("42P01".to_string()),
                ))
            } else {
                Ok(QueryResult::error("no such table: missing"))
            }
        }

        async fn close(
            self: Box<Self>,
        ) -> Result<crate::backends::DatabaseFileHandle, BackendError> {
            Ok(crate::backends::DatabaseFileHandle::none())
        }
    }

    /// A backend whose every query returns the single row `1`.
    struct OneRowBackend {
        backend_type: Backend,
    }

    #[async_trait]
    impl SqlBackend for OneRowBackend {
        fn name(&self) -> &str {
            "one-row"
        }

        fn backend_type(&self) -> Backend {
            self.backend_type
        }

        fn capabilities(&self) -> HashSet<Capability> {
            HashSet::new()
        }

        async fn create_database(
            &self,
            _config: &DatabaseConfig,
        ) -> Result<Box<dyn crate::backends::DatabaseInstance>, BackendError> {
            Ok(Box::new(OneRowDatabase))
        }
    }

    struct OneRowDatabase;

    #[async_trait]
    impl crate::backends::DatabaseInstance for OneRowDatabase {
        async fn execute(&mut self, _sql: &str) -> Result<QueryResult, BackendError> {
            Ok(QueryResult::success(vec![vec!["1".to_string()]]))
        }

        async fn close(
            self: Box<Self>,
        ) -> Result<crate::backends::DatabaseFileHandle, BackendError> {
            Ok(crate::backends::DatabaseFileHandle::none())
        }
    }

    struct SetupFailsBackend {
        backend_type: Backend,
    }

    #[async_trait]
    impl SqlBackend for SetupFailsBackend {
        fn name(&self) -> &str {
            "setup-fails"
        }

        fn backend_type(&self) -> Backend {
            self.backend_type
        }

        fn capabilities(&self) -> HashSet<Capability> {
            HashSet::new()
        }

        async fn create_database(
            &self,
            _config: &DatabaseConfig,
        ) -> Result<Box<dyn crate::backends::DatabaseInstance>, BackendError> {
            Ok(Box::new(SetupFailsDatabase))
        }
    }

    struct SetupFailsDatabase;

    #[async_trait]
    impl crate::backends::DatabaseInstance for SetupFailsDatabase {
        async fn execute_setup(&mut self, sql: &str) -> Result<(), BackendError> {
            Err(BackendError::Execute(format!("the setup ran: {sql}")))
        }

        async fn execute(&mut self, _sql: &str) -> Result<QueryResult, BackendError> {
            Ok(QueryResult::success(vec![vec!["1".to_string()]]))
        }

        async fn close(
            self: Box<Self>,
        ) -> Result<crate::backends::DatabaseFileHandle, BackendError> {
            Ok(crate::backends::DatabaseFileHandle::none())
        }
    }
}

#[cfg(test)]
mod gap_tests {
    use super::*;

    const GAP_TEST: &str = r#"@database :memory:

@compat-gap "type:bool"
test g {
    SELECT true;
}
expect {
    t
}
expect @tursopg {
    1
}
"#;

    fn gap_test() -> TestCase {
        crate::gap::parse_with_gap_lints(GAP_TEST)
            .unwrap()
            .tests
            .remove(0)
    }

    pub(super) fn options(backend_type: Backend) -> RunOptions {
        RunOptions {
            file_path: PathBuf::from("g.sqltest"),
            db_config: DatabaseConfig {
                location: DatabaseLocation::Memory,
                readonly: false,
            },
            setups: HashMap::new(),
            mvcc: false,
            global_skip: Vec::new(),
            global_requires: Vec::new(),
            backend_capabilities: HashSet::new(),
            backend_type,
            backend_is_sqlite: false,
            backend_reports_sqlstate: true,
            backend_speaks_wire: false,
            snapshot_update_mode: SnapshotUpdateMode::No,
            cross_check_binary: None,
            verify_materialized_views: false,
        }
    }

    fn rows(value: &str) -> QueryResult {
        QueryResult {
            rows: vec![vec![value.to_string()]],
            error: None,
            sqlstate: None,
        }
    }

    async fn outcome(backend_type: Backend, result: QueryResult) -> TestOutcome {
        gap_test()
            .evaluate_results(vec![result], &options(backend_type))
            .await
    }

    #[tokio::test]
    async fn tursopg_with_the_recorded_gap_answer_passes() {
        assert!(matches!(
            outcome(Backend::Tursopg, rows("1")).await,
            TestOutcome::Passed
        ));
    }

    #[tokio::test]
    async fn tursopg_with_the_postgres_answer_fails_as_gap_fixed() {
        match outcome(Backend::Tursopg, rows("t")).await {
            TestOutcome::Failed { reason } => {
                assert!(reason.starts_with(GAP_FIXED), "{reason}");
                assert!(
                    reason.contains("type:bool: tursopg returns t, PostgreSQL returns t"),
                    "{reason}"
                );
            }
            other => panic!("expected a failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn tursopg_with_another_answer_fails() {
        match outcome(Backend::Tursopg, rows("2")).await {
            TestOutcome::Failed { reason } => {
                assert!(
                    reason.contains(
                        "known gap type:bool: tursopg returns 2, PostgreSQL returns t, \
                         recorded tursopg answer 1"
                    ),
                    "{reason}"
                )
            }
            other => panic!("expected a failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_checks_the_default_block() {
        assert!(matches!(
            outcome(Backend::Postgres, rows("t")).await,
            TestOutcome::Passed
        ));
        assert!(matches!(
            outcome(Backend::Postgres, rows("1")).await,
            TestOutcome::Failed { .. }
        ));
    }

    /// A gap test whose PostgreSQL answer is an error with a message.
    const ERROR_GAP_TEST: &str = r#"@database :memory:

@compat-gap "type:int4"
test e {
    SELECT 'x'::int4;
}
@sqlstate 22P02
expect error {
    invalid input syntax
}
expect @tursopg {
    0
}
"#;

    fn error(sqlstate: &str, message: &str) -> QueryResult {
        QueryResult {
            rows: Vec::new(),
            error: Some(message.to_string()),
            sqlstate: Some(sqlstate.to_string()),
        }
    }

    async fn error_gap_outcome(backend_type: Backend, result: QueryResult) -> TestOutcome {
        crate::gap::parse_with_gap_lints(ERROR_GAP_TEST)
            .unwrap()
            .tests
            .remove(0)
            .evaluate_results(vec![result], &options(backend_type))
            .await
    }

    #[tokio::test]
    async fn tursopg_fixes_an_error_gap_with_the_postgres_sqlstate_and_any_message() {
        match error_gap_outcome(Backend::Tursopg, error("22P02", "invalid input syntax")).await {
            TestOutcome::Failed { reason } => {
                assert!(reason.starts_with(GAP_FIXED), "{reason}");
                assert!(!reason.contains("another message"), "{reason}");
            }
            other => panic!("expected a failure, got {other:?}"),
        }
        match error_gap_outcome(Backend::Tursopg, error("22P02", "bad integer")).await {
            TestOutcome::Failed { reason } => {
                assert!(reason.starts_with(GAP_FIXED), "{reason}");
                assert!(reason.contains("another message"), "{reason}");
            }
            other => panic!("expected a failure, got {other:?}"),
        }
        assert!(matches!(
            error_gap_outcome(Backend::Tursopg, rows("0")).await,
            TestOutcome::Passed
        ));
    }

    #[tokio::test]
    async fn postgres_checks_the_message_of_an_error_gap() {
        assert!(matches!(
            error_gap_outcome(Backend::Postgres, error("22P02", "invalid input syntax")).await,
            TestOutcome::Passed
        ));
        assert!(matches!(
            error_gap_outcome(Backend::Postgres, error("22P02", "bad integer")).await,
            TestOutcome::Failed { .. }
        ));
    }

    #[tokio::test]
    async fn tursopg_checks_the_message_of_its_error_gap_block() {
        let test = crate::gap::parse_with_gap_lints(
            "@database :memory:\n\n@compat-gap \"function:f\"\ntest e {\n    SELECT f();\n}\nexpect {\n    1\n}\n@sqlstate 0A000\nexpect @tursopg error {\n    f is not supported\n}\n",
        )
        .unwrap()
        .tests
        .remove(0);
        let options = options(Backend::Tursopg);
        assert!(matches!(
            test.evaluate_results(vec![error("0A000", "f is not supported")], &options)
                .await,
            TestOutcome::Passed
        ));
        assert!(matches!(
            test.evaluate_results(vec![error("0A000", "something else")], &options)
                .await,
            TestOutcome::Failed { .. }
        ));
    }

    #[test]
    fn gap_test_is_an_error_on_sqlite_backends() {
        let test = gap_test();
        assert!(
            test.check_backend_support(&options(Backend::Tursopg))
                .is_none()
        );
        assert!(
            test.check_backend_support(&options(Backend::Postgres))
                .is_none()
        );
        for backend in [Backend::Rust, Backend::Cli, Backend::Js] {
            let error = test
                .check_backend_support(&options(backend))
                .expect("a @compat-gap test must not run on a SQLite backend");
            assert!(error.contains("@compat-gap"), "{error}");
        }
    }
}

#[cfg(test)]
mod issue_tests {
    use super::gap_tests::options;
    use super::*;

    /// An `@issue` test with an `expect @rust` block, and the same test
    /// without it.
    const ISSUE_TEST: &str = "@database :memory:\n\n@issue 42\ntest i {\n    SELECT 1;\n}\nexpect {\n    1\n}\nexpect @rust {\n    2\n}\n";

    fn issue_test(with_rust_block: bool) -> TestCase {
        let input = if with_rust_block {
            ISSUE_TEST.to_string()
        } else {
            ISSUE_TEST.replace("expect @rust {\n    2\n}\n", "")
        };
        crate::parser::parse(&input).unwrap().tests.remove(0)
    }

    fn rows(value: &str) -> QueryResult {
        QueryResult {
            rows: vec![vec![value.to_string()]],
            error: None,
            sqlstate: None,
        }
    }

    fn error(message: &str) -> QueryResult {
        QueryResult {
            rows: Vec::new(),
            error: Some(message.to_string()),
            sqlstate: None,
        }
    }

    async fn outcome(with_rust_block: bool, backend: Backend, result: QueryResult) -> TestOutcome {
        issue_test(with_rust_block)
            .evaluate_results(vec![result], &options(backend))
            .await
    }

    fn assert_failure(outcome: TestOutcome, expected: &str) {
        match outcome {
            TestOutcome::Failed { reason } => assert!(reason.contains(expected), "{reason}"),
            other => panic!("expected a failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rust_with_the_recorded_answer_reproduces() {
        assert!(matches!(
            outcome(true, Backend::Rust, rows("2")).await,
            TestOutcome::KnownIssue { issue: 42 }
        ));
    }

    #[tokio::test]
    async fn without_a_rust_block_any_other_answer_reproduces() {
        for result in [rows("2"), error("no such table: t")] {
            assert!(matches!(
                outcome(false, Backend::Rust, result).await,
                TestOutcome::KnownIssue { issue: 42 }
            ));
        }
    }

    #[tokio::test]
    async fn a_fixed_postgresql_issue_names_the_pg_suite() {
        assert_failure(
            outcome(false, Backend::Tursopg, rows("1")).await,
            "issue #42 fixed: remove @issue and move the test to postgres/conformance/pg-sqltests/issues/",
        );
    }

    #[tokio::test]
    async fn the_correct_answer_fails_as_fixed() {
        for with_rust_block in [true, false] {
            assert_failure(
                outcome(with_rust_block, Backend::Rust, rows("1")).await,
                "issue #42 fixed: remove @issue and move the test to sqlite/conformance/sqlite-sqltests/issues/",
            );
        }
    }

    #[tokio::test]
    async fn an_answer_that_matches_neither_block_fails() {
        assert_failure(
            outcome(true, Backend::Rust, rows("3")).await,
            "issue #42: rust returns 3, correct answer 1, recorded rust answer 2",
        );
    }

    #[test]
    fn a_panic_reproduces_without_a_rust_block() {
        let options = options(Backend::Rust);
        assert!(matches!(
            issue_test(false).abnormal_end_outcome(AbnormalEnd::Crash, "panic: boom", &options),
            TestOutcome::KnownIssue { issue: 42 }
        ));
        assert_failure(
            issue_test(true).abnormal_end_outcome(AbnormalEnd::Crash, "panic: boom", &options),
            "rust returns error \"panic: boom\"",
        );
    }

    /// A backend whose engine process crashes, or times out when the field is
    /// true.
    struct CrashingBackend(bool);

    #[async_trait]
    impl SqlBackend for CrashingBackend {
        fn name(&self) -> &str {
            "crashing"
        }

        fn backend_type(&self) -> Backend {
            Backend::Cli
        }

        fn capabilities(&self) -> HashSet<Capability> {
            HashSet::new()
        }

        async fn create_database(
            &self,
            _config: &DatabaseConfig,
        ) -> Result<Box<dyn crate::backends::DatabaseInstance>, BackendError> {
            Ok(Box::new(CrashingDatabase(self.0)))
        }
    }

    struct CrashingDatabase(bool);

    #[async_trait]
    impl crate::backends::DatabaseInstance for CrashingDatabase {
        async fn execute(&mut self, _sql: &str) -> Result<QueryResult, BackendError> {
            if self.0 {
                return Err(BackendError::Timeout(Duration::from_secs(1)));
            }
            Err(BackendError::Execute(
                "process crashed (signal: 6): boom".to_string(),
            ))
        }

        async fn close(
            self: Box<Self>,
        ) -> Result<crate::backends::DatabaseFileHandle, BackendError> {
            Ok(crate::backends::DatabaseFileHandle::none())
        }
    }

    #[tokio::test]
    async fn a_crash_of_the_engine_process_reproduces_an_issue() {
        let run = |test: TestCase| {
            run_single(
                Arc::new(CrashingBackend(false)),
                test,
                options(Backend::Cli),
            )
        };
        assert!(matches!(
            run(issue_test(false)).await.outcome,
            TestOutcome::KnownIssue { issue: 42 }
        ));
        let with_cli_block = ISSUE_TEST.replace("expect @rust", "expect @cli");
        let test = crate::parser::parse(&with_cli_block)
            .unwrap()
            .tests
            .remove(0);
        assert_failure(
            run(test).await.outcome,
            "cli returns error \"execution failed: failed to execute SQL: process crashed",
        );
        let mut normal = issue_test(false);
        normal.issue = None;
        assert!(matches!(
            run(normal).await.outcome,
            TestOutcome::Error { message } if message.starts_with("execution failed: ")
        ));
    }

    /// The issue test with an `expect @<backend> <end>` block instead of the
    /// `expect @rust` block.
    fn abnormal_end_test(backend: Backend, end: &str) -> TestCase {
        let input = ISSUE_TEST.replace(
            "expect @rust {\n    2\n}\n",
            &format!("expect @{backend} {end}\n"),
        );
        crate::parser::parse(&input).unwrap().tests.remove(0)
    }

    #[test]
    fn the_recorded_abnormal_end_reproduces() {
        let options = options(Backend::Rust);
        for (end, kind) in [("crash", AbnormalEnd::Crash), ("hang", AbnormalEnd::Hang)] {
            assert!(matches!(
                abnormal_end_test(Backend::Rust, end).abnormal_end_outcome(kind, "boom", &options),
                TestOutcome::KnownIssue { issue: 42 }
            ));
        }
    }

    #[test]
    fn the_other_abnormal_end_fails() {
        let options = options(Backend::Rust);
        assert_failure(
            abnormal_end_test(Backend::Rust, "crash").abnormal_end_outcome(
                AbnormalEnd::Hang,
                "execution failed: timeout after 1s",
                &options,
            ),
            "issue #42: expected a crash, got a hang: execution failed: timeout after 1s",
        );
        assert_failure(
            abnormal_end_test(Backend::Rust, "hang").abnormal_end_outcome(
                AbnormalEnd::Crash,
                "panic: boom",
                &options,
            ),
            "issue #42: expected a hang, got a crash: panic: boom",
        );
    }

    #[tokio::test]
    async fn an_abnormal_end_block_with_the_correct_answer_fails_as_fixed() {
        for end in ["crash", "hang"] {
            assert_failure(
                abnormal_end_test(Backend::Rust, end)
                    .evaluate_results(vec![rows("1")], &options(Backend::Rust))
                    .await,
                "issue #42 fixed: remove @issue and move the test to sqlite/conformance/sqlite-sqltests/issues/",
            );
        }
    }

    #[tokio::test]
    async fn an_abnormal_end_block_with_a_wrong_answer_fails() {
        let options = options(Backend::Rust);
        assert_failure(
            abnormal_end_test(Backend::Rust, "crash")
                .evaluate_results(vec![rows("3")], &options)
                .await,
            "issue #42: expected a crash, rust returns 3",
        );
        assert_failure(
            abnormal_end_test(Backend::Rust, "hang")
                .evaluate_results(vec![error("no such table: t")], &options)
                .await,
            "issue #42: expected a hang, rust returns error \"no such table: t\"",
        );
    }

    #[tokio::test]
    async fn an_abnormal_end_block_of_another_backend_does_not_apply() {
        let test = abnormal_end_test(Backend::Cli, "crash");
        let options = options(Backend::Rust);
        assert!(matches!(
            test.evaluate_results(vec![rows("3")], &options).await,
            TestOutcome::KnownIssue { issue: 42 }
        ));
        assert!(matches!(
            test.abnormal_end_outcome(AbnormalEnd::Hang, "boom", &options),
            TestOutcome::KnownIssue { issue: 42 }
        ));
    }

    #[tokio::test]
    async fn a_crash_or_timeout_of_the_engine_process_is_a_crash_or_hang() {
        let run = |test: TestCase, backend: Arc<CrashingBackend>| {
            run_single(backend, test, options(Backend::Cli))
        };
        let crash = || Arc::new(CrashingBackend(false));
        let hang = || Arc::new(CrashingBackend(true));
        for (end, backend) in [("crash", crash()), ("hang", hang())] {
            assert!(matches!(
                run(abnormal_end_test(Backend::Cli, end), backend)
                    .await
                    .outcome,
                TestOutcome::KnownIssue { issue: 42 }
            ));
        }
        assert_failure(
            run(abnormal_end_test(Backend::Cli, "crash"), hang())
                .await
                .outcome,
            "issue #42: expected a crash, got a hang: execution failed: timeout after",
        );
        assert_failure(
            run(abnormal_end_test(Backend::Cli, "hang"), crash())
                .await
                .outcome,
            "issue #42: expected a hang, got a crash: execution failed: failed to execute SQL: process crashed",
        );
    }

    #[test]
    fn planned_tests_carry_the_ends_that_reproduce_the_issue() {
        let rust = options(Backend::Rust);
        let reproduced_by =
            |test: &TestCase| planned_test(test, &rust).2.map(|ends| ends.reproduced_by);
        assert_eq!(
            reproduced_by(&issue_test(false)),
            Some(vec![AbnormalEnd::Crash, AbnormalEnd::Hang])
        );
        assert_eq!(reproduced_by(&issue_test(true)), Some(vec![]));
        assert_eq!(
            reproduced_by(&abnormal_end_test(Backend::Rust, "crash")),
            Some(vec![AbnormalEnd::Crash])
        );
        assert_eq!(
            reproduced_by(&abnormal_end_test(Backend::Rust, "hang")),
            Some(vec![AbnormalEnd::Hang])
        );
        let mut normal = issue_test(false);
        normal.issue = None;
        assert_eq!(reproduced_by(&normal), None);
        assert_eq!(
            planned_test(
                &abnormal_end_test(Backend::Rust, "crash"),
                &options(Backend::Sqlite)
            )
            .2
            .map(|ends| ends.issue),
            None
        );
    }

    #[test]
    fn the_parent_judges_an_unfinished_test_by_the_end_of_the_process() {
        let ends = |reproduced_by: Vec<AbnormalEnd>| IssueEnds {
            issue: 42,
            reproduced_by,
        };
        let reason = || "process killed by signal 6".to_string();
        assert!(matches!(
            ends(vec![AbnormalEnd::Crash]).outcome(AbnormalEnd::Crash, reason()),
            TestOutcome::KnownIssue { issue: 42 }
        ));
        assert_failure(
            ends(vec![AbnormalEnd::Hang]).outcome(AbnormalEnd::Crash, reason()),
            "issue #42: expected a hang, got a crash: process killed by signal 6",
        );
        assert!(matches!(
            ends(vec![AbnormalEnd::Crash, AbnormalEnd::Hang]).outcome(AbnormalEnd::Hang, reason()),
            TestOutcome::KnownIssue { issue: 42 }
        ));
        match ends(vec![]).outcome(AbnormalEnd::Crash, reason()) {
            TestOutcome::Failed { reason } => assert_eq!(reason, "process killed by signal 6"),
            other => panic!("expected a failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_reference_engine_checks_the_default_block() {
        let mut sqlite = options(Backend::Cli);
        sqlite.backend_is_sqlite = true;
        for options in [options(Backend::Postgres), options(Backend::Sqlite), sqlite] {
            assert!(runs_reference_engine(&options));
            // An override for the reference backend itself is a recorded
            // Turso answer too, so the reference engine ignores it.
            let input = format!(
                "{ISSUE_TEST}expect @{} {{\n    2\n}}\n",
                options.backend_type
            );
            let test = crate::parser::parse(&input).unwrap().tests.remove(0);
            assert!(matches!(
                test.evaluate_results(vec![rows("1")], &options).await,
                TestOutcome::Passed
            ));
            assert!(matches!(
                test.evaluate_results(vec![rows("2")], &options).await,
                TestOutcome::Failed { .. }
            ));
            assert!(matches!(
                test.abnormal_end_outcome(AbnormalEnd::Crash, "panic: boom", &options),
                TestOutcome::Error { .. }
            ));
        }
    }
}
