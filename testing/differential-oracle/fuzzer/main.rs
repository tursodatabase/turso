//! Diferential Fuzzer for Turso.
//!
//! This binary runs a differential testing fuzzer that compares Turso
//! results against SQLite for generated SQL statements, or, with
//! `--dialect postgres`, Turso's PostgreSQL frontend against PostgreSQL.

use std::io::{IsTerminal, stdin};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use differential_fuzzer::findings::{Findings, KnownFailures, Origin, Shrunk};
use differential_fuzzer::pg::{PgLab, PgSimConfig};
use differential_fuzzer::shrinker::{Lab, Repro};
use differential_fuzzer::sqlite_lab::SqliteLab;
use differential_fuzzer::{GeneratorKind, SimConfig, SimStats, TreeMode, WeightProfile};
use rand::RngCore;
use serde::Serialize;
use sql_gen::{AvoidedGaps, Dialect, KnownGap};

/// SQLancer-style differential testing fuzzer for Turso.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[command(subcommand)]
    command: Option<Commands>,

    /// Random seed for deterministic execution (only used without subcommand).
    #[arg(short, long, default_value_t = rand::rng().next_u64())]
    seed: u64,

    /// Number of tables to create.
    #[arg(short = 't', long, default_value_t = 2)]
    num_tables: usize,

    /// Number of columns per table.
    #[arg(short = 'c', long, default_value_t = 5)]
    columns_per_table: usize,

    /// Number of statements to generate and execute.
    #[arg(short = 'n', long, default_value_t = 100)]
    num_statements: usize,

    /// Enable verbose output.
    #[arg(short, long)]
    verbose: bool,

    /// Persist database files to disk after simulation.
    #[arg(short, long)]
    keep_files: bool,

    /// SQL generator backend to use.
    #[arg(short = 'g', long, default_value = "sql-gen", value_enum)]
    generator: GeneratorKind,

    /// Write a coverage report to simulator-output/coverage.txt.
    #[arg(long)]
    coverage: bool,

    /// Use full hierarchical tree in the coverage report instead of simplified flat view.
    #[arg(long)]
    full_tree: bool,

    /// Enable experimental MVCC mode.
    #[arg(long)]
    mvcc: bool,

    /// Probability (0.0..=1.0) that each expression-list SELECT column
    /// is generated as a window function. Set high (e.g. `0.6`) to
    /// stress-test the window function emit pipeline. Without the flag,
    /// the profile decides: 0.5 for `window-functions`, 0 for the others.
    #[arg(long)]
    window_function_probability: Option<f64>,

    /// Focus sql-gen-prop on bounded recursive CTE SELECT workloads.
    #[arg(long, requires = "generator")]
    recursive_cte_focus: bool,

    /// Named statement-weight mix to generate with. Each profile stresses a
    /// different part of the engine. A failing seed reproduces under the same
    /// profile.
    #[arg(long, default_value = "balanced", value_enum)]
    profile: WeightProfile,

    /// Enable IVM mode: create materialized views (Turso-only) and verify
    /// after every statement that each view equals a fresh evaluation of its
    /// defining query.
    #[arg(long, conflicts_with = "mvcc")]
    ivm: bool,

    /// Do not run each SELECT again on Turso after stepping part of it and
    /// resetting it.
    #[arg(long)]
    no_reexecution_check: bool,

    /// Do not run `PRAGMA integrity_check` after committed writes and at the
    /// end of the run.
    #[arg(long)]
    no_integrity_check: bool,

    /// Foreign key mode: run with `PRAGMA foreign_keys=ON`, generate foreign
    /// keys, upserts and values that hit parent keys, compare `PRAGMA
    /// foreign_key_check` of both engines after every statement, and compare
    /// the foreign keys of every table after DDL. `--profile foreign-keys`
    /// turns it on by itself.
    #[arg(long)]
    foreign_keys: bool,

    /// After a run that completes, fail when no statement wrote to a table
    /// of a foreign key shape that applies to the dialect. Needs foreign key
    /// mode and `--generator sql-gen`, which builds the shapes.
    #[arg(long)]
    require_fk_shapes: bool,

    /// The frontend to test. `sqlite` compares Turso with SQLite.
    /// `postgres` compares Turso's PostgreSQL frontend with a PostgreSQL
    /// server (see --pg-dsn).
    #[arg(long, default_value = "sqlite", value_enum)]
    dialect: DialectArg,

    /// The PostgreSQL server for `--dialect postgres`, as a postgres:// URL.
    /// The default is the PG_DSN environment variable. Each run creates and
    /// drops its own database on it.
    #[arg(long)]
    pg_dsn: Option<String>,

    /// Avoid no known gap: generate what each known gap needs, and let the
    /// comparison report its differences, to see which known gaps still
    /// reproduce. By default every known gap is avoided. `shrink` and
    /// `check-known` avoid every known gap, so with `--mvcc` a finding
    /// that shows only in the hidden rowids does not fail there.
    #[arg(long)]
    no_avoid_known_gaps: bool,

    /// Stop avoiding one known gap, by its name in `--list-known-gaps`. The
    /// gap must be able to show in the run, as `--list-known-gaps` with the
    /// same `--dialect` and `--mvcc` lists. Repeat the flag for more gaps.
    #[arg(long, value_name = "GAP")]
    no_avoid_known_gap: Vec<KnownGap>,

    /// Print the known gaps that can show in the run, one name per line,
    /// and exit: those of the dialect, and those that need MVCC only with
    /// `--mvcc`, because without it they change nothing.
    #[arg(long)]
    list_known_gaps: bool,

    /// The seconds that the shrinking of one failure may take. A shrink
    /// that runs out of time gives a larger script, which is marked as
    /// partial. 0 turns shrinking off for the run.
    #[arg(long, default_value_t = 60)]
    shrink_seconds: u64,

    /// The seconds that the shrinking of all failures of one run may take.
    /// When they are used up, the run records the next failures without
    /// shrinking. 0 turns shrinking off.
    #[arg(long, default_value_t = 300)]
    shrink_seconds_total: u64,

    /// The directory of the known failures: one `<id>.sql` file for each
    /// finding that has an issue or is accepted. A finding with a file
    /// there does not fail the run. The default is the directory in the
    /// source tree that the fuzzer was built from.
    #[arg(long, default_value = concat!(env!("CARGO_MANIFEST_DIR"), "/../known-failures"))]
    known_failures: PathBuf,
}

/// The frontend that the fuzzer tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum DialectArg {
    Sqlite,
    Postgres,
}

impl From<DialectArg> for Dialect {
    fn from(dialect: DialectArg) -> Self {
        match dialect {
            DialectArg::Sqlite => Dialect::Sqlite,
            DialectArg::Postgres => Dialect::Postgres,
        }
    }
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run the fuzzer in a loop with random seeds.
    Loop {
        /// Number of iterations to run (0 for infinite).
        #[arg(default_value_t = 0)]
        iterations: u64,

        /// Collect errors and write a JSON report to this path instead of stopping on first failure.
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Shrink a failing script and print the finding: its id, its
    /// signature and the shrunk script. The script has one statement per
    /// line, and its last statement is the one that fails, as in a
    /// `findings/<id>.sql` file. `--mvcc`, `--no-reexecution-check`,
    /// `--no-integrity-check` and `--shrink-seconds` apply.
    Shrink {
        /// The script, for example simulator-output/findings/<id>.sql.
        script: PathBuf,
    },
    /// Run every known failure and report those that no longer fail, or
    /// fail in another way. Exits with status 1 when there is one: its fix
    /// landed, so its file must go and its issue can close.
    CheckKnown,
}

/// A single failure recorded during a loop run.
#[derive(Debug, Serialize)]
struct FailureRecord {
    iteration: u64,
    seed: u64,
    error: String,
    /// The ids of the findings of the iteration that are not known
    /// failures.
    new_findings: Vec<String>,
    statements_executed: usize,
    oracle_failures: usize,
    warnings: usize,
    config: ConfigRecord,
}

/// Serializable snapshot of the run configuration.
#[derive(Debug, Serialize)]
struct ConfigRecord {
    num_tables: usize,
    columns_per_table: usize,
    num_statements: usize,
    generator: String,
    mvcc: bool,
    recursive_cte_focus: bool,
    profile: String,
    ivm: bool,
    dialect: String,
    foreign_keys: bool,
    avoided_gaps: Vec<KnownGap>,
}

/// Summary written to the JSON report file.
#[derive(Debug, Serialize)]
struct LoopReport {
    total_iterations: u64,
    total_failures: u64,
    failures: Vec<FailureRecord>,
}

impl ConfigRecord {
    fn from_args(args: &Args) -> Self {
        Self {
            num_tables: args.num_tables,
            columns_per_table: args.columns_per_table,
            num_statements: args.num_statements,
            generator: format!("{:?}", args.generator),
            mvcc: args.mvcc,
            recursive_cte_focus: args.recursive_cte_focus,
            profile: format!("{:?}", args.profile),
            ivm: args.ivm,
            dialect: format!("{:?}", args.dialect),
            foreign_keys: foreign_keys_enabled(args),
            avoided_gaps: avoided_gaps(args).iter().collect(),
        }
    }
}

fn main() -> Result<()> {
    // Preparing a deeply nested expression recurses once per nesting level,
    // and debug-build parser frames are large enough that a statement within
    // Turso's expression depth limit can still blow the default 8 MiB stack.
    // Run everything on a thread with plenty of stack; statements over the
    // depth limit still get the parser's clean "expression tree is too large"
    // error and are skipped. The memory is only committed as it is used.
    std::thread::Builder::new()
        .name("fuzzer".to_string())
        .stack_size(256 * 1024 * 1024)
        .spawn(fuzzer_main)?
        .join()
        .expect("fuzzer thread panicked")
}

fn fuzzer_main() -> Result<()> {
    // Initialize tracing
    let mut subscriber = tracing_subscriber::fmt().with_env_filter(
        tracing_subscriber::EnvFilter::from_default_env()
            .add_directive(tracing::Level::INFO.into()),
    );

    if !stdin().is_terminal() {
        subscriber = subscriber.with_ansi(false)
    }
    subscriber.init();

    let mut args = Args::parse();
    if args.list_known_gaps {
        let dialect = Dialect::from(args.dialect);
        for gap in AvoidedGaps::all()
            .iter()
            .filter(|gap| gap.can_show(dialect, args.mvcc))
        {
            println!("{gap:?}");
        }
        return Ok(());
    }

    if matches!(args.command, None | Some(Commands::Loop { .. })) {
        refuse_stale_known_failures(&args)?;
        // The scripts of the command before are not findings of this one.
        differential_fuzzer::findings::remove_scripts(Path::new("simulator-output"))?;
    }

    match args.command {
        Some(Commands::Loop {
            iterations,
            ref report,
        }) => {
            let mut iteration = 0u64;
            let mut failures: Vec<FailureRecord> = Vec::new();
            let collecting = report.is_some();

            loop {
                args.seed = rand::rng().next_u64();
                tracing::info!("Iteration {}: seed {}", iteration + 1, args.seed);

                match run_single_inner(&args) {
                    Ok(stats) if !stats.new_findings.is_empty() => {
                        let record = FailureRecord {
                            iteration: iteration + 1,
                            seed: args.seed,
                            error: format!(
                                "{} oracle failure(s) detected, {} distinct, {} new",
                                stats.oracle_failures,
                                stats.findings.len(),
                                stats.new_findings.len()
                            ),
                            new_findings: stats.new_findings.clone(),
                            statements_executed: stats.statements_executed,
                            oracle_failures: stats.oracle_failures,
                            warnings: stats.warnings,
                            config: ConfigRecord::from_args(&args),
                        };
                        tracing::error!(
                            "Iteration {} failed (seed {}): {}",
                            iteration + 1,
                            args.seed,
                            record.error
                        );
                        failures.push(record);
                        if !collecting {
                            break;
                        }
                    }
                    Err(e) => {
                        let record = FailureRecord {
                            iteration: iteration + 1,
                            seed: args.seed,
                            error: format!("{e:#}"),
                            new_findings: Vec::new(),
                            statements_executed: 0,
                            oracle_failures: 0,
                            warnings: 0,
                            config: ConfigRecord::from_args(&args),
                        };
                        tracing::error!(
                            "Iteration {} errored (seed {}): {e:#}",
                            iteration + 1,
                            args.seed
                        );
                        failures.push(record);
                        if !collecting {
                            break;
                        }
                    }
                    Ok(_) => {}
                }

                iteration += 1;
                if iterations > 0 && iteration >= iterations {
                    tracing::info!("Completed {} iterations", iterations);
                    break;
                }
            }

            if let Some(path) = report {
                let report = LoopReport {
                    total_iterations: iteration,
                    total_failures: failures.len() as u64,
                    failures,
                };
                let json = serde_json::to_string_pretty(&report)?;
                std::fs::write(path, &json)?;
                tracing::info!(
                    "Wrote report ({} failures / {} iterations) to {}",
                    report.total_failures,
                    report.total_iterations,
                    path.display()
                );
                if report.total_failures > 0 {
                    std::process::exit(1);
                }
            } else if !failures.is_empty() {
                std::process::exit(1);
            }

            Ok(())
        }
        Some(Commands::Shrink { ref script }) => shrink_script(&args, script),
        Some(Commands::CheckKnown) => check_known_failures(&args),
        None => run_single(&args),
    }
}

/// The statistics of one run, and which of its findings are new.
struct RunOutcome {
    stats: SimStats,
    /// The ids of the findings that are not known failures.
    new_findings: Vec<String>,
}

impl std::ops::Deref for RunOutcome {
    type Target = SimStats;

    fn deref(&self) -> &SimStats {
        &self.stats
    }
}

/// Write the findings of a run to `simulator-output`, print one line for
/// each, and return the ids of those that are not known failures.
fn report_findings(args: &Args, findings: &Findings) -> Result<Vec<String>> {
    let known = KnownFailures::load(&args.known_failures)?;
    let out_dir = Path::new("simulator-output");
    std::fs::create_dir_all(out_dir)?;
    findings.write(out_dir, &known)?;
    let mut new_findings = Vec::new();
    for finding in findings.iter() {
        let status = match known.status(finding) {
            Some(status) => format!("known ({status})"),
            None => {
                new_findings.push(finding.id.clone());
                match finding.shrunk {
                    Shrunk::Complete => "NEW".to_string(),
                    Shrunk::Partial => "NEW, shrinking ran out of time".to_string(),
                    Shrunk::No => "NEW, not shrunk".to_string(),
                }
            }
        };
        println!(
            "{} x{} [{status}] {}\n    {}",
            finding.id, finding.occurrences, finding.signature.divergence, finding.repro.statement
        );
        let contained = findings.contained_in(finding);
        if !contained.is_empty() {
            println!("    a result of {}", contained.join(", "));
        }
    }
    if !findings.is_empty() {
        println!(
            "{} distinct failure(s), {} new. Scripts: simulator-output/findings/<id>.sql",
            findings.len(),
            new_findings.len()
        );
    }
    Ok(new_findings)
}

/// The lab that replays a script of the mode `mode`. `reexecution` and
/// `integrity` turn those checks on for a script of SQLite. The mode
/// `postgres` needs a PostgreSQL server.
fn lab(args: &Args, mode: &str, reexecution: bool, integrity: bool) -> Result<Box<dyn Lab>> {
    if mode == differential_fuzzer::pg::runner::MODE {
        return Ok(Box::new(PgLab::new(&postgres_config(args)?)));
    }
    Ok(Box::new(SqliteLab::for_flags(
        mode == "mvcc",
        reexecution,
        integrity,
    )))
}

/// The mode of the scripts that a run with the flags of `args` shrinks.
fn mode(args: &Args) -> &'static str {
    match args.dialect {
        DialectArg::Postgres => differential_fuzzer::pg::runner::MODE,
        DialectArg::Sqlite if args.mvcc => "mvcc",
        DialectArg::Sqlite => "",
    }
}

/// The `shrink` subcommand.
fn shrink_script(args: &Args, script: &Path) -> Result<()> {
    let text = std::fs::read_to_string(script)?;
    let Some(repro) = Repro::from_script(&text) else {
        bail!("{} has no statement", script.display());
    };
    // A finding file says in which mode its script fails.
    let mode = differential_fuzzer::findings::mode(&text)
        .with_context(|| script.display().to_string())?
        .unwrap_or_else(|| mode(args).to_string());
    let mut lab = lab(
        args,
        &mode,
        !args.no_reexecution_check,
        !args.no_integrity_check,
    )?;
    let Some(failure) = lab.failure(&repro) else {
        bail!(
            "the last statement of {} does not fail: both engines agree on it, \
             or the statements before it do not run alike on both engines",
            script.display()
        );
    };
    let budget = Duration::from_secs(args.shrink_seconds);
    let mut findings = Findings::new(budget, budget);
    let finding = findings.record(
        lab.as_mut(),
        std::slice::from_ref(&repro),
        &failure,
        &mode,
        Origin {
            seed: 0,
            statement: repro.setup.len(),
            sql: repro.statement.clone(),
        },
    );
    print!("{}", finding.file_text());
    Ok(())
}

/// The `check-known` subcommand.
fn check_known_failures(args: &Args) -> Result<()> {
    let check = KnownCheck::run(args)?;
    for line in &check.lines {
        println!("{line}");
    }
    println!(
        "{} known failure(s), {} stale, {} not checked",
        check.lines.len(),
        check.stale.len(),
        check.not_checked
    );
    if !check.stale.is_empty() {
        std::process::exit(1);
    }
    Ok(())
}

/// Refuse a run while a known failure is stale. The run accepts a finding
/// that has the id of a file, so a file that stays after its fix would hide
/// the next bug that has the same script.
fn refuse_stale_known_failures(args: &Args) -> Result<()> {
    let check = KnownCheck::run(args)?;
    if !check.stale.is_empty() {
        bail!(
            "{} of the known failures in {} are stale. Correct them before a run:\n{}",
            check.stale.len(),
            args.known_failures.display(),
            check.stale.join("\n")
        );
    }
    Ok(())
}

/// What the engines say about each file of the known failures.
struct KnownCheck {
    /// One line for each file.
    lines: Vec<String>,
    /// The lines of the files whose script does not fail with its id.
    stale: Vec<String>,
    /// The number of files that the flags of the command cannot run, such
    /// as a PostgreSQL file without a server.
    not_checked: usize,
}

impl KnownCheck {
    fn run(args: &Args) -> Result<Self> {
        let known = KnownFailures::load(&args.known_failures)?;
        let mut check = Self {
            lines: Vec::new(),
            stale: Vec::new(),
            not_checked: 0,
        };
        for failure in known.iter() {
            // A file fails in its mode with every check on. The flags of
            // the command do not change which files are stale.
            let mut lab = match lab(args, &failure.mode, true, true) {
                Ok(lab) => lab,
                Err(why) => {
                    check.not_checked += 1;
                    check
                        .lines
                        .push(format!("{} is not checked: {why}", failure.id));
                    continue;
                }
            };
            match differential_fuzzer::findings::known_failure_state(failure, lab.as_mut()) {
                Ok(()) => check
                    .lines
                    .push(format!("{} still fails ({})", failure.id, failure.status)),
                Err(why) => {
                    let line = format!("{} is STALE: {why}", failure.id);
                    check.stale.push(line.clone());
                    check.lines.push(line);
                }
            }
        }
        Ok(check)
    }
}

/// Run a single fuzzer iteration, returning stats on success.
/// Does NOT call `process::exit` — the caller decides what to do with failures.
fn run_single_inner(args: &Args) -> Result<RunOutcome> {
    // Not avoiding a gap that cannot show in the run changes nothing, so the
    // run would look like a check of the gap without being one.
    let dialect = Dialect::from(args.dialect);
    if let Some(gap) = args
        .no_avoid_known_gap
        .iter()
        .find(|gap| !gap.can_show(dialect, args.mvcc))
    {
        bail!(
            "--no-avoid-known-gap {gap:?} cannot show in this run; \
             --list-known-gaps lists the gaps that can"
        );
    }
    if args.require_fk_shapes {
        if !foreign_keys_enabled(args) {
            bail!("--require-fk-shapes requires --foreign-keys or --profile foreign-keys");
        }
        if matches!(args.generator, GeneratorKind::SqlGenProp) {
            bail!("--require-fk-shapes requires --generator sql-gen, which builds the shapes");
        }
    }
    match args.dialect {
        DialectArg::Sqlite => {
            if args.pg_dsn.is_some() {
                bail!("--pg-dsn requires --dialect postgres");
            }
        }
        DialectArg::Postgres => {
            let stats = run_postgres(args)?;
            let new_findings = report_findings(args, &stats.findings)?;
            return Ok(RunOutcome {
                stats,
                new_findings,
            });
        }
    }
    if args.recursive_cte_focus && !matches!(args.generator, GeneratorKind::SqlGenProp) {
        anyhow::bail!("--recursive-cte-focus requires --generator sql-gen-prop");
    }
    let config = SimConfig {
        seed: args.seed,
        num_tables: args.num_tables,
        columns_per_table: args.columns_per_table,
        num_statements: args.num_statements,
        verbose: args.verbose,
        keep_files: args.keep_files,
        generator: args.generator,
        coverage: args.coverage,
        tree_mode: if args.full_tree {
            TreeMode::Full
        } else {
            TreeMode::Simplified
        },
        mvcc: args.mvcc,
        window_function_probability: args
            .window_function_probability
            .map(|probability| probability.clamp(0.0, 1.0)),
        recursive_cte_focus: args.recursive_cte_focus,
        weight_profile: args.profile,
        ivm: args.ivm,
        reexecution_check: !args.no_reexecution_check,
        integrity_check: !args.no_integrity_check,
        foreign_keys: foreign_keys_enabled(args),
        require_fk_shapes: args.require_fk_shapes,
        avoided_gaps: avoided_gaps(args),
        shrink_time_per_failure: Duration::from_secs(args.shrink_seconds),
        shrink_time_for_run: Duration::from_secs(args.shrink_seconds_total),
        known_failures: args.known_failures.clone(),
    };

    tracing::info!("Starting differential_fuzzer with config: {:?}", config);

    let stats = differential_fuzzer::runner::run(config)?;
    let new_findings = report_findings(args, &stats.findings)?;
    Ok(RunOutcome {
        stats,
        new_findings,
    })
}

/// Run one PostgreSQL mode iteration.
fn run_postgres(args: &Args) -> Result<differential_fuzzer::SimStats> {
    reject_flags_without_postgres_mode(args)?;
    differential_fuzzer::pg::runner::run(&postgres_config(args)?, Path::new("simulator-output"))
}

/// The configuration of a PostgreSQL mode run with the flags of `args`.
fn postgres_config(args: &Args) -> Result<PgSimConfig> {
    let dsn = match &args.pg_dsn {
        Some(dsn) => dsn.clone(),
        None => std::env::var("PG_DSN").map_err(|_| {
            anyhow::anyhow!(
                "PostgreSQL mode needs a PostgreSQL server: set PG_DSN or pass --pg-dsn. \
                 postgres/conformance/with-postgres.sh starts one in Docker and sets PG_DSN."
            )
        })?,
    };
    Ok(PgSimConfig {
        verbose: args.verbose,
        weight_profile: args.profile,
        foreign_keys: foreign_keys_enabled(args),
        require_fk_shapes: args.require_fk_shapes,
        avoided_gaps: avoided_gaps(args),
        shrink_time_per_failure: Duration::from_secs(args.shrink_seconds),
        shrink_time_for_run: Duration::from_secs(args.shrink_seconds_total),
        known_failures: args.known_failures.clone(),
        ..PgSimConfig::new(args.seed, args.num_statements, dsn)
    })
}

/// Refuse the flags that have no meaning in PostgreSQL mode, instead of
/// ignoring them.
fn reject_flags_without_postgres_mode(args: &Args) -> Result<()> {
    let flags = [
        (
            args.ivm,
            "--ivm (materialized views are tested through SQLite)",
        ),
        (args.mvcc, "--mvcc (tursopg always uses MVCC)"),
        (
            args.window_function_probability
                .is_some_and(|probability| probability != 0.0),
            "--window-function-probability (the PostgreSQL dialect generates no window functions)",
        ),
        (
            args.profile == WeightProfile::WindowFunctions,
            "--profile window-functions (the PostgreSQL dialect generates no window functions)",
        ),
        (
            matches!(args.generator, GeneratorKind::SqlGenProp),
            "--generator sql-gen-prop (only sql-gen has a PostgreSQL dialect)",
        ),
        (args.recursive_cte_focus, "--recursive-cte-focus"),
        (args.keep_files, "--keep-files (tursopg runs in memory)"),
        (args.coverage, "--coverage"),
        (args.full_tree, "--full-tree"),
        (args.no_reexecution_check, "--no-reexecution-check"),
        (args.no_integrity_check, "--no-integrity-check"),
    ];
    for (set, flag) in flags {
        if set {
            bail!("{flag} does not apply to --dialect postgres");
        }
    }
    Ok(())
}

fn run_single(args: &Args) -> Result<()> {
    let outcome = run_single_inner(args)?;
    // A known failure has its issue, or is accepted. Only a finding that
    // nobody looked at fails the run.
    if !outcome.new_findings.is_empty() {
        std::process::exit(1);
    }
    Ok(())
}

/// Whether the run is in foreign key mode: asked for with `--foreign-keys`,
/// or required by the profile. This is the one place that decides it.
fn foreign_keys_enabled(args: &Args) -> bool {
    args.foreign_keys || args.profile.requires_foreign_keys()
}

/// The known gaps that the run avoids: all of them, but none with
/// `--no-avoid-known-gaps` and not those named with `--no-avoid-known-gap`.
fn avoided_gaps(args: &Args) -> AvoidedGaps {
    if args.no_avoid_known_gaps {
        return AvoidedGaps::none();
    }
    let mut avoided = AvoidedGaps::all();
    for gap in &args.no_avoid_known_gap {
        avoided.remove(*gap);
    }
    avoided
}
