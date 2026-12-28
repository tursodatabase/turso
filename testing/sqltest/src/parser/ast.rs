use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::ops::Range;
use std::path::PathBuf;
use std::str::FromStr;

/// Backend types for running tests
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Backend {
    /// Rust bindings backend
    Rust,
    /// CLI backend
    Cli,
    /// JavaScript bindings backend
    Js,
    /// tursopg server, driven over the PostgreSQL wire protocol
    Tursopg,
    /// A real PostgreSQL server, driven over the PostgreSQL wire protocol
    Postgres,
    /// The bundled SQLite library, in the runner process
    Sqlite,
}

impl Backend {
    /// All known backend variants
    pub const ALL: &'static [Backend] = &[
        Backend::Rust,
        Backend::Cli,
        Backend::Js,
        Backend::Tursopg,
        Backend::Postgres,
        Backend::Sqlite,
    ];
}

impl Display for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Backend::Rust => write!(f, "rust"),
            Backend::Cli => write!(f, "cli"),
            Backend::Js => write!(f, "js"),
            Backend::Tursopg => write!(f, "tursopg"),
            Backend::Postgres => write!(f, "postgres"),
            Backend::Sqlite => write!(f, "sqlite"),
        }
    }
}

impl FromStr for Backend {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "rust" => Ok(Backend::Rust),
            "cli" => Ok(Backend::Cli),
            "js" => Ok(Backend::Js),
            "tursopg" => Ok(Backend::Tursopg),
            "postgres" => Ok(Backend::Postgres),
            "sqlite" => Ok(Backend::Sqlite),
            _ => Err(format!(
                "unknown backend '{s}', valid backends are: rust, cli, js, tursopg, postgres, sqlite"
            )),
        }
    }
}

/// Backend capabilities that tests can require
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Capability {
    /// Support for CREATE TRIGGER
    Trigger,
    /// Support for STRICT tables
    Strict,
    /// Support for MATERIALIZED VIEW (experimental)
    MaterializedViews,
    /// Support for custom types (CREATE TYPE / DROP TYPE)
    CustomTypes,
    /// Support for CREATE INDEX ... USING <index method> (experimental)
    IndexMethod,
}

impl Capability {
    /// All known capability variants
    const ALL: &'static [Capability] = &[
        Capability::Trigger,
        Capability::Strict,
        Capability::MaterializedViews,
        Capability::CustomTypes,
        Capability::IndexMethod,
    ];

    /// Get all capabilities as a HashSet (convenience for backends that support everything)
    pub(crate) fn all_set() -> HashSet<Capability> {
        Self::ALL.iter().copied().collect()
    }
}

impl Display for Capability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Capability::Trigger => write!(f, "trigger"),
            Capability::Strict => write!(f, "strict"),
            Capability::MaterializedViews => write!(f, "materialized_views"),
            Capability::CustomTypes => write!(f, "custom_types"),
            Capability::IndexMethod => write!(f, "index_method"),
        }
    }
}

impl FromStr for Capability {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "trigger" => Ok(Capability::Trigger),
            "strict" => Ok(Capability::Strict),
            "materialized_views" => Ok(Capability::MaterializedViews),
            "custom_types" => Ok(Capability::CustomTypes),
            _ => Err(format!(
                "unknown capability '{s}', valid capabilities are: trigger, strict, materialized_views, custom_types"
            )),
        }
    }
}

/// A capability requirement with a reason
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Requirement {
    /// The required capability
    pub(crate) capability: Capability,
    /// Reason why this capability is required
    pub(crate) reason: String,
}

/// A complete test file parsed from `.sqltest` format
#[derive(Debug, Clone, PartialEq)]
pub struct TestFile {
    /// Database configurations to run tests against
    pub databases: Vec<DatabaseConfig>,
    /// Verify every materialized view against its defining SELECT after each
    /// successful test statement on backends that preserve typed results.
    pub(crate) verify_materialized_views: bool,
    /// Named setup blocks that can be composed
    pub(crate) setups: HashMap<String, Setup>,
    /// Test cases
    pub(crate) tests: Vec<TestCase>,
    /// Snapshot test cases (for EXPLAIN output)
    pub(crate) snapshots: Vec<SnapshotCase>,
    /// Matrix test cases (cross-product expansions with blessed results)
    pub(crate) matrices: Vec<MatrixCase>,
    /// Global skip directives that apply to all tests in the file
    pub(crate) global_skip: Vec<Skip>,
    /// Global capability requirements that apply to all tests in the file
    pub(crate) global_requires: Vec<Requirement>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Setup {
    pub(crate) sql: String,
    pub(crate) backend: Option<Backend>,
}

impl Setup {
    pub(crate) fn runs_on(&self, backend: Backend) -> bool {
        self.backend.is_none_or(|only| only == backend)
    }
}

/// A setup reference with its span in the source
#[derive(Debug, Clone, PartialEq)]
pub struct SetupRef {
    /// Name of the setup
    pub(crate) name: String,
    /// Span of the @setup directive in the source (includes @setup and the name)
    pub(super) span: Range<usize>,
}

/// Common modifiers shared by test and snapshot cases
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct CaseModifiers {
    /// Setup references with their spans
    pub(crate) setups: Vec<SetupRef>,
    /// If set, skip this case (unconditionally or conditionally)
    pub(crate) skip: Vec<Skip>,
    /// If set, only run this case on the specified backend
    pub(crate) backend: Option<Backend>,
    /// Required capabilities for this case
    pub(crate) requires: Vec<Requirement>,
    /// If true, cross-check the resulting database file with another binary's
    /// `PRAGMA integrity_check` after the test passes.
    pub(crate) cross_check_integrity: bool,
}

/// A snapshot test case (for EXPLAIN output)
#[derive(Debug, Clone, PartialEq)]
pub struct SnapshotCase {
    /// Unique name for this snapshot test
    pub(crate) name: String,
    /// Span of the snapshot name in the source
    pub(super) name_span: Range<usize>,
    /// SQL to execute (EXPLAIN will be prepended)
    pub(crate) sql: String,
    /// If true, only run EXPLAIN QUERY PLAN (no bytecode).
    /// Set by the `snapshot-eqp` directive.
    pub(crate) eqp_only: bool,
    /// Include bundled SQLite's EXPLAIN output and an opcode diff.
    pub(crate) sqlite_reference: bool,
    /// Common modifiers (setups, skip, backend, requires)
    pub(crate) modifiers: CaseModifiers,
}

/// A matrix variable: a substitution name plus the values it expands over.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct MatrixVar {
    /// Name referenced in the SQL template as `$name`
    pub(super) name: String,
    /// Values the variable iterates over (may include the empty string)
    pub(super) values: Vec<String>,
}

/// A matrix test case: one SQL template expanded over the cross-product of
/// its `@var` decorators. Each expansion becomes an individual case named
/// `<matrix>[<slug>]...[<slug>]` and is verified differentially at run
/// time: Turso and the bundled SQLite oracle must produce the same rows,
/// or both must reject the statement.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MatrixCase {
    /// Base name for the expansions
    pub(super) name: String,
    /// Span of the matrix name in the source
    pub(super) name_span: Range<usize>,
    /// SQL template with `$name` substitution points
    pub(super) sql_template: String,
    /// Variables, in declaration order (also the order of name suffixes)
    pub(super) vars: Vec<MatrixVar>,
    /// Common modifiers (setups, skip, backend, requires)
    pub(crate) modifiers: CaseModifiers,
}

/// One expansion of a matrix case: a concrete name and SQL.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MatrixExpansion {
    /// Generated case name, e.g. `frame-sum[rows][1-preceding][current-row]`
    pub(crate) name: String,
    /// SQL with all variables substituted
    pub(crate) sql: String,
}

impl MatrixCase {
    /// Expand the cross-product of all variables into concrete cases.
    /// Substitution replaces longer variable names first so `$start` is
    /// never clobbered by a variable named `$s`.
    pub(crate) fn expand(&self) -> Vec<MatrixExpansion> {
        let mut order: Vec<usize> = (0..self.vars.len()).collect();
        order.sort_by_key(|&i| std::cmp::Reverse(self.vars[i].name.len()));

        let mut expansions = Vec::new();
        let mut indices = vec![0usize; self.vars.len()];
        loop {
            let mut sql = self.sql_template.clone();
            for &vi in &order {
                let var = &self.vars[vi];
                sql = sql.replace(&format!("${}", var.name), &var.values[indices[vi]]);
            }
            let mut name = self.name.clone();
            for (vi, var) in self.vars.iter().enumerate() {
                name.push('[');
                name.push_str(&slug(&var.values[indices[vi]]));
                name.push(']');
            }
            expansions.push(MatrixExpansion { name, sql });

            // Advance the odometer.
            let mut pos = self.vars.len();
            loop {
                if pos == 0 {
                    return expansions;
                }
                pos -= 1;
                indices[pos] += 1;
                if indices[pos] < self.vars[pos].values.len() {
                    break;
                }
                indices[pos] = 0;
            }
        }
    }

    /// Total number of expansions this matrix produces.
    pub(super) fn expansion_count(&self) -> usize {
        self.vars.iter().map(|v| v.values.len().max(1)).product()
    }
}

/// Turn a variable value into a stable, readable name fragment.
fn slug(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut last_dash = true;
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() {
        "none".to_string()
    } else {
        out
    }
}

/// A single test case
#[derive(Debug, Clone, PartialEq)]
pub struct TestCase {
    /// Unique name for this test
    pub(crate) name: String,
    /// Span of the test name in the source
    pub(super) name_span: Range<usize>,
    /// SQL to execute
    pub(crate) sql: String,
    /// Expected results (with optional backend-specific overrides)
    pub(crate) expectations: Expectations,
    /// The label of a gap test, from `@compat-gap "<kind>:<object>"`. A gap test
    /// records a known difference between tursopg and PostgreSQL.
    pub(crate) gap: Option<String>,
    /// The number of the open GitHub issue that this test reproduces, from
    /// `@issue <N>`. The number is positive.
    pub(crate) issue: Option<u64>,
    /// The frontend messages of a `@wire` test. A `@wire` test sends these
    /// messages instead of `sql`.
    pub(crate) wire: Option<WireTest>,
    /// Common modifiers (setups, skip, backend, requires)
    pub(crate) modifiers: CaseModifiers,
}

/// A `@wire` test: frontend messages of the PostgreSQL wire protocol.
#[derive(Debug, Clone, PartialEq)]
pub struct WireTest {
    /// The lines of the test body, in order
    pub(crate) steps: Vec<WireStep>,
    /// Show the message of an ErrorResponse or NoticeResponse after its
    /// SQLSTATE, from `@wire messages`
    pub(crate) show_messages: bool,
    /// The names of the ParameterStatus messages to show, from `@params`
    pub(crate) params: Vec<String>,
    /// The parameters of the StartupMessage of each connection, from
    /// `@startup`
    pub(crate) startup: Vec<(String, String)>,
}

/// One line of a `@wire` test body.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum WireStep {
    /// `@conn NAME`: send the next messages on the connection NAME
    Conn(String),
    /// One frontend message. The runner adds the length.
    Message { tag: u8, body: Vec<u8> },
}

/// Skip configuration for a test
#[derive(Debug, Clone, PartialEq)]
pub struct Skip {
    /// The reason for skipping
    pub(crate) reason: String,
    /// Optional condition for skipping (if None, always skip)
    pub(crate) condition: Option<SkipCondition>,
}

/// Conditions for skipping a test
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SkipCondition {
    /// Skip when MVCC mode is enabled
    Mvcc,
    /// Skip when running against the sqlite CLI backend
    Sqlite,
    /// Skip when running against a real PostgreSQL server
    Postgres,
    /// Skip when the test runner is a debug build. The Makefile builds tursodb
    /// with the same profile as the runner.
    Debug,
}

/// What we expect from executing the SQL
#[derive(Debug, Clone, PartialEq)]
pub enum Expectation {
    /// Exact row-by-row match (pipe-separated columns)
    Exact(Vec<String>),
    /// Match output against regex pattern
    Pattern(String),
    /// Compare as sets (order doesn't matter)
    Unordered(Vec<String>),
    /// Expect an error
    Error {
        /// SQLSTATE that the error must have, set by `@sqlstate`
        sqlstate: Option<String>,
        /// Regex that the error message must match
        pattern: Option<String>,
    },
    /// The engine ends abnormally, from `expect @<backend> crash` or
    /// `expect @<backend> hang`. Only an override of an `@issue` test for a
    /// backend that runs Turso has it.
    AbnormalEnd(AbnormalEnd),
}

/// How the run of a test ends when it ends abnormally.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbnormalEnd {
    /// A panic, a crash of a process that runs the engine, or another failure
    /// to run the SQL
    Crash,
    /// A timeout
    Hang,
}

impl Display for AbnormalEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AbnormalEnd::Crash => write!(f, "a crash"),
            AbnormalEnd::Hang => write!(f, "a hang"),
        }
    }
}

impl Expectation {
    /// SQLSTATE that this expectation requires, if any
    pub(crate) fn sqlstate(&self) -> Option<&str> {
        match self {
            Expectation::Error { sqlstate, .. } => sqlstate.as_deref(),
            _ => None,
        }
    }
}

/// Collection of expectations with optional backend-specific overrides
#[derive(Debug, Clone, PartialEq)]
pub struct Expectations {
    /// Default expectation used when no backend-specific override exists
    pub(crate) default: Expectation,
    /// Backend-specific expectation overrides
    pub(crate) overrides: HashMap<Backend, Expectation>,
}

impl Expectations {
    /// Create expectations with just a default (no overrides)
    pub fn new(default: Expectation) -> Self {
        Self {
            default,
            overrides: HashMap::new(),
        }
    }

    /// Get the expectation for a specific backend
    pub(crate) fn for_backend(&self, backend: Backend) -> &Expectation {
        self.overrides.get(&backend).unwrap_or(&self.default)
    }
}

/// Database configuration
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DatabaseConfig {
    /// Where the database is located
    pub location: DatabaseLocation,
    /// Whether the database is read-only
    pub readonly: bool,
}

/// Database location type
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum DatabaseLocation {
    /// In-memory database (`:memory:`)
    Memory,
    /// Temporary file database (`:temp:`)
    TempFile,
    /// Path to an existing database file
    Path(PathBuf),
    /// Generated default database with INTEGER PRIMARY KEY (`:default:`)
    Default,
    /// Generated default database with INT PRIMARY KEY - no rowid alias (`:default-no-rowidalias:`)
    DefaultNoRowidAlias,
}

impl DatabaseConfig {
    /// Check if this is a writable database (memory or temp)
    pub(crate) fn is_writable(&self) -> bool {
        !self.readonly
            && matches!(
                self.location,
                DatabaseLocation::Memory | DatabaseLocation::TempFile
            )
    }
}

impl Display for DatabaseLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DatabaseLocation::Memory => f.write_str(":memory:"),
            DatabaseLocation::TempFile => f.write_str(":temp:"),
            DatabaseLocation::Path(path_buf) => write!(f, "{}", path_buf.display()),
            DatabaseLocation::Default => f.write_str(":default:"),
            DatabaseLocation::DefaultNoRowidAlias => f.write_str(":default-no-rowidalias:"),
        }
    }
}

impl TestFile {
    /// Check if this file has only writable databases
    pub fn is_writable_file(&self) -> bool {
        self.databases.iter().all(|db| db.is_writable())
    }

    /// Check if this file has only readonly databases
    pub fn is_readonly_file(&self) -> bool {
        self.databases.iter().all(|db| db.readonly)
    }
}
