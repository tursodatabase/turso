//! Diferential Fuzzer for Turso.
//!
//! This binary runs a differential testing fuzzer that compares Turso
//! results against SQLite for generated SQL statements, or, with
//! `--dialect postgres`, Turso's PostgreSQL frontend against PostgreSQL.

use std::io::{IsTerminal, stdin};
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use differential_fuzzer::pg::PgSimConfig;
use differential_fuzzer::{Fuzzer, GeneratorKind, SimConfig, TreeMode, WeightProfile};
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
    /// stress-test the window function emit pipeline.
    #[arg(long, default_value_t = 0.0)]
    window_function_probability: f64,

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

    /// Column statistics mode: Turso collects column statistics and row
    /// samples (`PRAGMA analyze_options =
    /// 'column_stats_full_scan,row_sample_full_scan'`), and both engines run
    /// `ANALYZE` at intervals. Turso then plans the statements with these
    /// statistics, which get old between two runs of `ANALYZE`.
    #[arg(long)]
    column_stats: bool,

    /// Each hash search of a Turso statement builds its hash table after
    /// this number of searches, and not when the searches have cost as much
    /// as the build. With 0, the statement builds the hash table for the
    /// first search. The optimizer gives a hash search only to a table with
    /// statistics, so use this option with `--column-stats`.
    #[arg(long)]
    hash_search_build_after: Option<u64>,

    /// The memory of the hash table of each hash search of a Turso
    /// statement, in bytes. A hash table that gets larger stops its build,
    /// and the statement continues without it.
    #[arg(long)]
    hash_search_mem_budget: Option<usize>,

    /// The frontend to test. `sqlite` compares Turso with SQLite.
    /// `postgres` compares Turso's PostgreSQL frontend with a PostgreSQL
    /// server (see --pg-dsn); it has no shrinker.
    #[arg(long, default_value = "sqlite", value_enum)]
    dialect: DialectArg,

    /// The PostgreSQL server for `--dialect postgres`, as a postgres:// URL.
    /// The default is the PG_DSN environment variable. Each run creates and
    /// drops its own database on it.
    #[arg(long)]
    pg_dsn: Option<String>,

    /// Avoid no known gap: generate what each known gap needs, and let the
    /// comparison report its differences, to see which known gaps still
    /// reproduce. By default every known gap is avoided.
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
}

/// A single failure recorded during a loop run.
#[derive(Debug, Serialize)]
struct FailureRecord {
    iteration: u64,
    seed: u64,
    error: String,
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
    column_stats: bool,
    hash_search_build_after: Option<u64>,
    hash_search_mem_budget: Option<usize>,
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
            column_stats: args.column_stats,
            hash_search_build_after: args.hash_search_build_after,
            hash_search_mem_budget: args.hash_search_mem_budget,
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
                    Ok(stats) if stats.oracle_failures > 0 => {
                        let record = FailureRecord {
                            iteration: iteration + 1,
                            seed: args.seed,
                            error: format!("{} oracle failure(s) detected", stats.oracle_failures),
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
        None => run_single(&args),
    }
}

/// Run a single fuzzer iteration, returning stats on success.
/// Does NOT call `process::exit` — the caller decides what to do with failures.
fn run_single_inner(args: &Args) -> Result<differential_fuzzer::SimStats> {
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
        DialectArg::Postgres => return run_postgres(args),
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
        window_function_probability: args.window_function_probability.clamp(0.0, 1.0),
        recursive_cte_focus: args.recursive_cte_focus,
        weight_profile: args.profile,
        ivm: args.ivm,
        reexecution_check: !args.no_reexecution_check,
        integrity_check: !args.no_integrity_check,
        foreign_keys: foreign_keys_enabled(args),
        require_fk_shapes: args.require_fk_shapes,
        column_stats: args.column_stats,
        hash_search: differential_fuzzer::HashSearchSettings {
            build_after: args.hash_search_build_after,
            mem_budget: args.hash_search_mem_budget,
        },
        avoided_gaps: avoided_gaps(args),
    };

    tracing::info!("Starting differential_fuzzer with config: {:?}", config);

    let fuzzer = Fuzzer::new(config)?;
    let stats = fuzzer.run()?;

    if args.keep_files {
        tracing::info!("Persisting database files to disk...");
        fuzzer.persist_files()?;
    }

    // Write schema to JSON file
    match fuzzer.get_schema() {
        Ok(schema) => {
            let json = serde_json::to_string_pretty(&schema)?;
            let full_path = fuzzer.out_dir.join("schema.json");
            std::fs::write(full_path.clone(), &json)?;
            tracing::info!("Wrote schema to {}", full_path.display());
        }
        Err(e) => {
            tracing::warn!("Failed to get schema for JSON dump: {e}");
        }
    }

    Ok(stats)
}

/// Run one PostgreSQL mode iteration.
fn run_postgres(args: &Args) -> Result<differential_fuzzer::SimStats> {
    reject_flags_without_postgres_mode(args)?;
    let dsn = match &args.pg_dsn {
        Some(dsn) => dsn.clone(),
        None => std::env::var("PG_DSN").map_err(|_| {
            anyhow::anyhow!(
                "--dialect postgres needs a PostgreSQL server: set PG_DSN or pass --pg-dsn. \
                 postgres/conformance/with-postgres.sh starts one in Docker and sets PG_DSN."
            )
        })?,
    };
    let config = PgSimConfig {
        verbose: args.verbose,
        weight_profile: args.profile,
        foreign_keys: foreign_keys_enabled(args),
        require_fk_shapes: args.require_fk_shapes,
        avoided_gaps: avoided_gaps(args),
        ..PgSimConfig::new(args.seed, args.num_statements, dsn)
    };
    differential_fuzzer::pg::runner::run(&config, Path::new("simulator-output"))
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
            args.window_function_probability != 0.0,
            "--window-function-probability (the PostgreSQL dialect generates no window functions)",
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
        (
            args.column_stats,
            "--column-stats (the PostgreSQL frontend has no column statistics)",
        ),
        (
            args.hash_search_build_after.is_some(),
            "--hash-search-build-after (the run of the PostgreSQL frontend does not set it)",
        ),
        (
            args.hash_search_mem_budget.is_some(),
            "--hash-search-mem-budget (the run of the PostgreSQL frontend does not set it)",
        ),
    ];
    for (set, flag) in flags {
        if set {
            bail!("{flag} does not apply to --dialect postgres");
        }
    }
    Ok(())
}

fn run_single(args: &Args) -> Result<()> {
    let stats = run_single_inner(args)?;
    if stats.oracle_failures > 0 {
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
