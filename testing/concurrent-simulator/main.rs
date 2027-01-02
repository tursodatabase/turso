/// Whopper CLI - The Turso deterministic simulator
use std::path::PathBuf;
use std::sync::Arc;

use clap::{
    ArgMatches, CommandFactory, FromArgMatches, Parser, Subcommand, ValueEnum, parser::ValueSource,
};
use rand::{Rng, RngCore};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};
#[cfg(all(any(unix, target_os = "windows"), target_pointer_width = "64"))]
use turso_whopper::multiprocess::{MultiprocessOpts, MultiprocessWhopper};
use turso_whopper::{
    StepResult, Whopper, WhopperOpts,
    chaotic_btree::BtreeRebalanceProfile,
    chaotic_elle::{ChaoticElleProfile, ChaoticWorkloadProfile, ElleModelKind},
    fts::FtsProfile,
    properties::*,
    swarm::SwarmConfig,
    workloads::*,
};

/// Elle consistency model to use
#[derive(Debug, Clone, Copy, ValueEnum)]
enum ElleModel {
    /// List-append model: transactions append to and read from lists
    ListAppend,
    /// Rw-register model: transactions write and read single values
    RwRegister,
}

#[derive(Parser)]
#[command(name = "turso_whopper")]
#[command(about = "The Turso Whopper Simulator")]
struct Args {
    #[command(subcommand)]
    subcommand: Option<SubCmd>,

    /// Simulation mode (fast, chaos, schema-clone-faults,
    /// btree-rebalance/btree-rekey, foreign-keys, recovery-heavy, io-errors,
    /// fts-merge, fts-snapshots, fts-recovery, ragnarök/ragnarok)
    #[arg(long, default_value = "fast")]
    mode: String,
    /// Pick the workloads, the connection count and the fault probabilities from the seed
    /// (swarm testing). The flags that you give keep their values.
    #[arg(long)]
    swarm: bool,
    /// Max connections
    #[arg(long, default_value_t = 4)]
    max_connections: usize,
    /// Number of worker processes in multiprocess mode. Defaults to `max_connections`.
    #[arg(long)]
    processes: Option<usize>,
    /// Number of connections opened inside each worker process in multiprocess mode.
    #[arg(long, default_value_t = 1)]
    connections_per_process: usize,
    /// Reopen probability per step.
    #[arg(long)]
    reopen_probability: Option<f64>,
    /// Max steps
    #[arg(long)]
    max_steps: Option<usize>,
    /// Max iterations the reopen drain loop runs before declaring an
    /// engine-side infinite loop. Drain iterations do not count against
    /// `--max-steps` — legitimate IO-heavy operations like
    /// `PRAGMA integrity_check` can use thousands of yields per page.
    #[arg(long)]
    max_drain_steps: Option<usize>,
    /// Keep files on disk after run
    #[arg(long)]
    keep: bool,
    /// Enable MVCC (Multi-Version Concurrency Control)
    #[arg(long)]
    enable_mvcc: bool,
    /// Enable the experimental non-blocking (passive) MVCC checkpoint (requires --enable-mvcc)
    #[arg(long)]
    enable_experimental_mvcc_passive_checkpoint: bool,
    /// Override the MVCC auto-checkpoint threshold in bytes of logical log (requires --enable-mvcc).
    /// Elle runs write the logical log slowly, so a small value here makes checkpoints actually
    /// fire during the run.
    #[arg(long)]
    mvcc_checkpoint_threshold: Option<i64>,
    /// Enable database encryption
    #[arg(long)]
    enable_encryption: bool,
    /// Enable Elle consistency checking with specified model (uses only Elle workloads)
    #[arg(long, value_enum)]
    elle: Option<ElleModel>,
    /// Output path for Elle history EDN file
    #[arg(long, default_value = "elle-history.edn")]
    elle_output: String,
    /// Dump database files to simulator-output directory after run
    #[arg(long)]
    dump_db: bool,
    /// Run in multiprocess mode (spawns OS processes instead of in-process fibers)
    #[arg(long)]
    multiprocess: bool,
    /// Probability of killing a worker process per step (multiprocess mode only)
    #[arg(long, default_value_t = 0.0)]
    kill_probability: f64,
    /// Probability of restarting the full worker cohort per step (multiprocess mode only)
    #[arg(long, default_value_t = 0.0)]
    restart_probability: f64,
    /// Probability of failing a scoped Turso allocation while stepping a statement.
    #[arg(long, default_value_t = 0.05)]
    allocation_fault_probability: f64,
    /// Probability that a file read fails. The io-errors mode sets a default.
    #[arg(long)]
    read_error_probability: Option<f64>,
    /// Probability that a file write fails. The io-errors mode sets a default.
    #[arg(long)]
    write_error_probability: Option<f64>,
    /// Probability that a failed file call returns the error when it is issued. Otherwise the
    /// error comes in the completion.
    #[arg(long)]
    io_error_on_issue_probability: Option<f64>,
    /// Probability of probing a same-connection checkpoint while a statement
    /// is suspended (the checkpoint must be rejected).
    #[arg(long)]
    checkpoint_probe_probability: Option<f64>,
    /// Stream multiprocess operation/lifecycle history as JSONL for deterministic debugging
    #[arg(long)]
    history_output: Option<PathBuf>,
}

#[derive(Subcommand)]
enum SubCmd {
    /// Run as a worker process (internal, called by multiprocess coordinator)
    Worker {
        /// Path to the database file
        #[arg(long)]
        db_path: String,
        /// Enable MVCC mode
        #[arg(long)]
        enable_mvcc: bool,
        /// Number of connections to open inside this worker process
        #[arg(long, default_value_t = 1)]
        connections_per_process: usize,
    },
}

fn main() -> anyhow::Result<()> {
    let matches = Args::command().get_matches();
    let mut args = Args::from_arg_matches(&matches).unwrap_or_else(|error| error.exit());

    // Dispatch to worker BEFORE init_logger so the worker can install its own
    // stderr-only subscriber without the coordinator's logger polluting stdout.
    if let Some(SubCmd::Worker {
        db_path,
        enable_mvcc,
        connections_per_process,
    }) = &args.subcommand
    {
        #[cfg(all(any(unix, target_os = "windows"), target_pointer_width = "64"))]
        {
            return turso_whopper::worker::run_worker(
                db_path,
                *enable_mvcc,
                *connections_per_process,
            );
        }
        #[cfg(not(all(any(unix, target_os = "windows"), target_pointer_width = "64")))]
        {
            return Err(anyhow::anyhow!(
                "worker mode is only supported on 64-bit Unix and Windows hosts"
            ));
        }
    }

    init_logger();

    let seed = std::env::var("SEED")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u64>().expect("SEED must be a valid u64"))
        .unwrap_or_else(|| {
            let mut rng = rand::rng();
            rng.next_u64()
        });

    if args.enable_experimental_mvcc_passive_checkpoint && !args.enable_mvcc {
        return Err(anyhow::anyhow!(
            "--enable-experimental-mvcc-passive-checkpoint requires --enable-mvcc"
        ));
    }

    if args.mvcc_checkpoint_threshold.is_some() && !args.enable_mvcc {
        return Err(anyhow::anyhow!(
            "--mvcc-checkpoint-threshold requires --enable-mvcc"
        ));
    }

    println!("mode = {}", args.mode);
    println!("seed = {seed}");

    let swarm = if args.swarm {
        Some(apply_swarm(&mut args, &matches, seed)?)
    } else {
        None
    };

    if args.multiprocess {
        return run_multiprocess(&args, seed, swarm.as_ref());
    }

    run_inprocess(&args, seed, swarm.as_ref())
}

/// Gives each setting that the command line leaves unset the value that the swarm picks
/// from the seed.
fn apply_swarm(args: &mut Args, matches: &ArgMatches, seed: u64) -> anyhow::Result<SwarmConfig> {
    anyhow::ensure!(
        args.elle.is_none()
            && matches!(
                args.mode.as_str(),
                "fast" | "chaos" | "ragnarök" | "ragnarok"
            ),
        "--swarm works only with the default workloads: use --mode fast, chaos or ragnarok, \
         without --elle"
    );
    let given = |id: &str| matches.value_source(id) == Some(ValueSource::CommandLine);
    let swarm = SwarmConfig::new(seed);
    let mut flags = Vec::new();
    if args.multiprocess {
        let processes = *args.processes.get_or_insert(if given("max_connections") {
            args.max_connections
        } else {
            swarm.processes
        });
        if !given("connections_per_process") {
            args.connections_per_process = swarm.connections_per_process;
        }
        if !given("kill_probability") {
            args.kill_probability = swarm.kill_probability;
        }
        flags.push(format!("--processes {processes}"));
        flags.push(format!(
            "--connections-per-process {}",
            args.connections_per_process
        ));
        flags.push(format!("--kill-probability {}", args.kill_probability));
    } else {
        if !given("max_connections") {
            args.max_connections = swarm.max_connections;
        }
        if !given("allocation_fault_probability") {
            args.allocation_fault_probability = swarm.allocation_fault_probability;
        }
        let reopen_probability = *args
            .reopen_probability
            .get_or_insert(swarm.reopen_probability);
        let checkpoint_probe_probability = *args
            .checkpoint_probe_probability
            .get_or_insert(swarm.checkpoint_probe_probability);
        flags.push(format!("--max-connections {}", args.max_connections));
        flags.push(format!("--reopen-probability {reopen_probability}"));
        flags.push(format!(
            "--allocation-fault-probability {}",
            args.allocation_fault_probability
        ));
        flags.push(format!(
            "--checkpoint-probe-probability {checkpoint_probe_probability}"
        ));
        if args.enable_mvcc {
            args.mvcc_checkpoint_threshold = args
                .mvcc_checkpoint_threshold
                .or(swarm.mvcc_checkpoint_threshold);
            if let Some(threshold) = args.mvcc_checkpoint_threshold {
                flags.push(format!("--mvcc-checkpoint-threshold {threshold}"));
            }
        }
    }
    println!("swarm: {}", flags.join(" "));
    Ok(swarm)
}

#[cfg(all(any(unix, target_os = "windows"), target_pointer_width = "64"))]
fn run_multiprocess(args: &Args, seed: u64, swarm: Option<&SwarmConfig>) -> anyhow::Result<()> {
    anyhow::ensure!(
        FtsProfile::from_mode(&args.mode).is_none(),
        "FTS profiles require one process because multiprocess mode does not run their recovery and cache checks"
    );
    anyhow::ensure!(
        !io_error_flags_given(args),
        "multiprocess mode does not inject I/O errors"
    );
    if args.enable_mvcc {
        eprintln!("MVCC mode not yet supported with multiprocess mode");
        std::process::exit(1);
    }
    let base_max_steps = match args.mode.as_str() {
        "fast" => 100_000,
        "chaos" => 10_000_000,
        "schema-clone-faults" => 10_000,
        "btree-rebalance" | "btree-rekey" => 500_000,
        "foreign-keys" => 100_000,
        "ragnarök" | "ragnarok" => 1_000_000,
        mode => return Err(anyhow::anyhow!("Unknown mode: {}", mode)),
    };
    let max_steps = args.max_steps.unwrap_or(base_max_steps);

    let (workloads, properties, elle_tables, chaotic_profiles) =
        build_workloads_and_properties(args, swarm);
    let process_count = args.processes.unwrap_or(args.max_connections);

    let opts = MultiprocessOpts {
        seed: Some(seed),
        process_count,
        connections_per_process: args.connections_per_process,
        max_steps,
        enable_mvcc: args.enable_mvcc,
        elle_tables,
        workloads,
        properties,
        chaotic_profiles,
        kill_probability: args.kill_probability,
        restart_probability: args.restart_probability,
        history_output: args.history_output.clone(),
        keep_files: args.keep,
    };

    println!(
        "multiprocess = true ({} processes, {} connections/process, {} total connections)",
        process_count,
        args.connections_per_process,
        process_count.saturating_mul(args.connections_per_process)
    );
    if args.kill_probability > 0.0 {
        println!("kill_probability = {}", args.kill_probability);
    }
    if args.restart_probability > 0.0 {
        println!("restart_probability = {}", args.restart_probability);
    }
    if args.allocation_fault_probability > 0.0 {
        println!(
            "allocation fault injection disabled in multiprocess mode \
             (requested probability = {})",
            args.allocation_fault_probability
        );
    }
    if let Some(path) = &args.history_output {
        println!("history_output = {}", path.display());
    }

    let mut whopper = MultiprocessWhopper::new(opts)?;

    let progress_interval = max_steps / 10;
    let elle_mode = args.elle.is_some();
    let progress_stages = progress_art(elle_mode);
    let mut progress_index = 0;
    println!("{}", progress_stages[progress_index]);
    progress_index += 1;

    while !whopper.is_done() {
        whopper.step()?;

        if progress_interval > 0 && whopper.current_step % progress_interval == 0 {
            let stats = &whopper.stats;
            let counts = format_stats(stats, elle_mode);
            println!("{}{}", progress_stages[progress_index], counts);
            progress_index += 1;
        }
    }

    whopper.finalize()?;

    if whopper.stats.corruption_events > 0 {
        println!(
            "\nWARNING: {} corruption events detected during simulation",
            whopper.stats.corruption_events
        );
    }

    if args.elle.is_some() {
        println!("\nElle history exported to: {}", args.elle_output);
    }

    Ok(())
}

#[cfg(not(all(any(unix, target_os = "windows"), target_pointer_width = "64")))]
fn run_multiprocess(_args: &Args, _seed: u64, _swarm: Option<&SwarmConfig>) -> anyhow::Result<()> {
    Err(anyhow::anyhow!(
        "multiprocess mode is only supported on 64-bit Unix and Windows hosts"
    ))
}

fn run_inprocess(args: &Args, seed: u64, swarm: Option<&SwarmConfig>) -> anyhow::Result<()> {
    let opts = build_inprocess_opts(args, seed, swarm)?;

    if opts.cosmic_ray_probability > 0.0 {
        println!("cosmic ray probability = {}", opts.cosmic_ray_probability);
    }
    if opts.allocation_fault_probability > 0.0 {
        println!(
            "allocation fault probability = {}",
            opts.allocation_fault_probability
        );
    }
    let io_errors = &opts.io_errors;
    if io_errors.read_error_probability > 0.0 || io_errors.write_error_probability > 0.0 {
        println!(
            "I/O error probability: read = {}, write = {}, on issue = {}",
            io_errors.read_error_probability,
            io_errors.write_error_probability,
            io_errors.error_on_issue_probability
        );
    }

    let reopen_probability = args.reopen_probability.unwrap_or(opts.reopen_probability);

    let mut whopper = Whopper::new(opts)?;

    let max_steps = whopper.max_steps;
    let progress_interval = max_steps / 10;
    let elle_mode = args.elle.is_some();
    let progress_stages = progress_art(elle_mode);
    let mut progress_index = 0;
    println!("{}", progress_stages[progress_index]);
    progress_index += 1;

    let mut loop_err: Option<anyhow::Error> = None;
    while !whopper.is_done() {
        if whopper.rng.random_bool(reopen_probability) {
            if let Err(e) = whopper.reopen() {
                loop_err = Some(e);
                break;
            }
        }
        match whopper.step() {
            Ok(StepResult::Ok) => {}
            Ok(StepResult::WalSizeLimitExceeded) => break,
            Err(e) => {
                loop_err = Some(e);
                break;
            }
        }

        if progress_interval > 0 && whopper.current_step % progress_interval == 0 {
            let stats = &whopper.stats;
            let counts = format_stats(stats, elle_mode);
            println!("{}{}", progress_stages[progress_index], counts);
            progress_index += 1;
        }
    }

    if loop_err.is_none() && FtsProfile::from_mode(&args.mode).is_some() {
        if let Err(error) = whopper.reopen() {
            loop_err = Some(error);
        }
        println!(
            "FTS: {} result comparisons, {} recovery copies, {} canceled statements",
            whopper.stats.fts_checks,
            whopper.stats.fts_recovery_copies,
            whopper.stats.fts_canceled_statements
        );
        println!(
            "FTS: {} OPTIMIZE statements, {} commits, {} savepoint rollbacks, {} old-view reads, {} checkpoints",
            whopper.stats.fts_optimize_statements,
            whopper.stats.fts_commits,
            whopper.stats.fts_savepoint_rollbacks,
            whopper.stats.fts_old_view_reads,
            whopper.stats.fts_checkpoints
        );
    }
    let prop_result = if loop_err.is_none() {
        whopper.finalize_properties()
    } else {
        Ok(())
    };

    if args.dump_db {
        let _ = whopper.dump_db_files();
    }

    if let Some(e) = loop_err {
        return Err(e);
    }
    prop_result?;

    let io_errors = whopper.injected_io_error_count();
    if io_errors > 0 {
        println!("\n{io_errors} I/O errors injected");
    }

    let allocation_faults = whopper.allocation_fault_count();
    if allocation_faults > 0 {
        println!("\n{allocation_faults} allocation faults injected");
    }

    if whopper.stats.checkpoint_probes > 0 {
        println!(
            "\n{} checkpoint probes fired against suspended statements (all rejected)",
            whopper.stats.checkpoint_probes
        );
    }

    if whopper.stats.scan_checks > 0 {
        println!(
            "\n{} scan_sim access path comparisons",
            whopper.stats.scan_checks
        );
    }

    if whopper.stats.fk_checks > 0 {
        println!(
            "\n{} foreign key checks, {} read-write conflicts",
            whopper.stats.fk_checks, whopper.stats.read_write_conflicts
        );
    }

    if args.elle.is_some() {
        println!("\nElle history exported to: {}", args.elle_output);
    }

    Ok(())
}

fn build_workloads_and_properties(args: &Args, swarm: Option<&SwarmConfig>) -> BuildArtifacts {
    if let Some(elle_model) = args.elle {
        let elle_counter = Arc::new(std::sync::atomic::AtomicI64::new(1));

        let (table_name, create_sql) = match elle_model {
            ElleModel::ListAppend => (
                "elle_lists",
                "CREATE TABLE IF NOT EXISTS elle_lists (key TEXT PRIMARY KEY, vals TEXT DEFAULT '')",
            ),
            ElleModel::RwRegister => (
                "elle_rw",
                "CREATE TABLE IF NOT EXISTS elle_rw (key TEXT PRIMARY KEY, val INTEGER)",
            ),
        };

        let model_kind = match elle_model {
            ElleModel::ListAppend => ElleModelKind::ListAppend,
            ElleModel::RwRegister => ElleModelKind::RwRegister,
        };

        let chaotic: Vec<(f64, &'static str, Box<dyn ChaoticWorkloadProfile>)> = vec![(
            0.3,
            "chaotic-elle",
            Box::new(ChaoticElleProfile::new(
                table_name.to_string(),
                model_kind,
                elle_counter.clone(),
                args.enable_mvcc,
            )),
        )];

        let w: Vec<(u32, Box<dyn Workload>)> = match elle_model {
            ElleModel::ListAppend => vec![
                (40, Box::new(ElleAppendWorkload::with_counter(elle_counter))),
                (30, Box::new(ElleReadWorkload)),
                (30, Box::new(BeginWorkload)),
                (15, Box::new(CommitWorkload)),
                (5, Box::new(RollbackWorkload)),
            ],
            ElleModel::RwRegister => vec![
                (
                    40,
                    Box::new(ElleRwWriteWorkload::with_counter(elle_counter)),
                ),
                (30, Box::new(ElleRwReadWorkload)),
                (30, Box::new(BeginWorkload)),
                (15, Box::new(CommitWorkload)),
                (5, Box::new(RollbackWorkload)),
            ],
        };

        let output_path = PathBuf::from(&args.elle_output);
        let p: Vec<Box<dyn Property>> = vec![Box::new(ElleHistoryRecorder::new(output_path))];
        let et = vec![(table_name.to_string(), create_sql.to_string())];

        (w, p, et, chaotic)
    } else if is_btree_rebalance_mode(&args.mode) {
        let w: Vec<(u32, Box<dyn Workload>)> = vec![
            (20, Box::new(IntegrityCheckWorkload)),
            (
                5,
                Box::new(WalCheckpointWorkload {
                    allow_passive: false,
                }),
            ),
        ];
        let p: Vec<Box<dyn Property>> = vec![Box::new(IntegrityCheckProperty)];
        let chaotic: Vec<(f64, &'static str, Box<dyn ChaoticWorkloadProfile>)> = vec![(
            1.0,
            "btree-rebalance",
            Box::new(BtreeRebalanceProfile::default()),
        )];

        (w, p, vec![], chaotic)
    } else if args.mode == "io-errors" {
        // Many checkpoints and increments, so that a checkpoint fails part way, other
        // connections commit, and the same connection checkpoints again.
        let allow_passive_checkpoint =
            !args.enable_mvcc || args.enable_experimental_mvcc_passive_checkpoint;
        let w: Vec<(u32, Box<dyn Workload>)> = vec![
            (40, Box::new(CounterIncrementWorkload)),
            (15, Box::new(CounterReadWorkload)),
            // Few explicit transactions: an open transaction makes FULL, RESTART and
            // TRUNCATE checkpoints return Busy before they read a page.
            (3, Box::new(BeginWorkload)),
            (6, Box::new(CommitWorkload)),
            (1, Box::new(RollbackWorkload)),
            (
                20,
                Box::new(WalCheckpointWorkload {
                    allow_passive: allow_passive_checkpoint,
                }),
            ),
            (
                20,
                Box::new(WalCheckpointWorkload {
                    allow_passive: false,
                }),
            ),
            (3, Box::new(IntegrityCheckWorkload)),
        ];
        let p: Vec<Box<dyn Property>> = vec![
            Box::new(IntegrityCheckProperty),
            Box::new(CounterIncrementsNotLost::new()),
        ];

        (w, p, counter_sim_schema(), vec![])
    } else if is_schema_clone_fault_mode(&args.mode) {
        let w: Vec<(u32, Box<dyn Workload>)> = vec![
            (45, Box::new(SchemaChurnWorkload)),
            (20, Box::new(TruncateCheckpointWorkload)),
            (20, Box::new(BeginWorkload)),
            (10, Box::new(CommitWorkload)),
            (15, Box::new(RollbackWorkload)),
            (10, Box::new(IntegrityCheckWorkload)),
            (8, Box::new(SelectWorkload)),
        ];
        let p: Vec<Box<dyn Property>> = vec![Box::new(IntegrityCheckProperty)];

        (w, p, vec![], vec![])
    } else if args.mode == "foreign-keys" {
        let p: Vec<Box<dyn Property>> = vec![
            Box::new(IntegrityCheckProperty),
            Box::new(ChildRowsHaveParents::default()),
        ];

        (fk_sim_workloads(), p, fk_sim_schema(), vec![])
    } else {
        let allow_passive_checkpoint =
            !args.enable_mvcc || args.enable_experimental_mvcc_passive_checkpoint;
        let w: Vec<(u32, Box<dyn Workload>)> = vec![
            (
                5,
                Box::new(WalCheckpointWorkload {
                    allow_passive: allow_passive_checkpoint,
                }),
            ),
            (10, Box::new(CreateSimpleTableWorkload)),
            (20, Box::new(SimpleSelectWorkload)),
            (20, Box::new(SimpleInsertWorkload)),
            (20, Box::new(JsonWorkload)),
            (15, Box::new(UpdateWorkload)),
            (15, Box::new(DeleteWorkload)),
            (2, Box::new(CreateIndexWorkload)),
            (2, Box::new(DropIndexWorkload)),
            (5, Box::new(CreateSequenceWorkload)),
            (15, Box::new(NextValWorkload)),
            (5, Box::new(CurrValWorkload)),
            (5, Box::new(SetValWorkload)),
            (2, Box::new(DropSequenceWorkload)),
            (3, Box::new(CreateTableWithSeqDefaultWorkload)),
            (8, Box::new(InsertSeqDefaultWorkload)),
            (10, Box::new(AutoincInsertWorkload)),
            (5, Box::new(AutoincUpdateRowidWorkload)),
            (3, Box::new(AutoincDeleteWorkload)),
            (8, Box::new(UpsertRowidWorkload)),
            (12, Box::new(FtsInsertWorkload)),
            (8, Box::new(FtsUpdateWorkload)),
            (6, Box::new(FtsDeleteWorkload)),
            (10, Box::new(FtsMatchWorkload)),
            (2, Box::new(FtsOptimizeWorkload)),
            (30, Box::new(BeginWorkload)),
            (10, Box::new(CommitWorkload)),
            (10, Box::new(RollbackWorkload)),
            (10, Box::new(IntegrityCheckWorkload)),
            (15, Box::new(ScanSimWriteWorkload)),
            (8, Box::new(ScanSimCompareWorkload)),
            (15, Box::new(ForeignKeyWriteWorkload)),
            (8, Box::new(ForeignKeyCheckWorkload)),
        ];
        let w = match swarm {
            Some(swarm) => {
                let w = swarm.pick_workloads(w);
                let (on, off): (Vec<_>, Vec<_>) = w.iter().partition(|(weight, _)| *weight > 0);
                let on: Vec<String> = on
                    .iter()
                    .map(|(weight, workload)| format!("{}:{weight}", workload.name()))
                    .collect();
                let off: Vec<&str> = off.iter().map(|(_, workload)| workload.name()).collect();
                println!("swarm: workloads {}", on.join(" "));
                println!("swarm: workloads off {}", off.join(" "));
                w
            }
            None => w,
        };

        let p: Vec<Box<dyn Property>> = vec![
            Box::new(IntegrityCheckProperty),
            Box::new(SimpleKeysDoNotDisappear::new()),
            Box::new(SequenceCorrectnessProperty::new()),
            Box::new(AutoincWatermarkMonotonicity::new()),
            Box::new(FtsResultComparisonProperty),
            Box::new(SnapshotStabilityProperty::new()),
            Box::new(RolledBackInsertsNotVisible::new()),
            Box::new(ScanConsistencyProperty),
            Box::new(ChildRowsHaveParents::default()),
        ];

        let mut extra_schema = fts_sim_schema();
        extra_schema.extend(upsert_sim_schema());
        extra_schema.extend(scan_sim_schema());
        extra_schema.extend(fk_sim_schema());
        (w, p, extra_schema, vec![])
    }
}

type WorkerWorkloads = Vec<(u32, Box<dyn Workload>)>;
type PropertyList = Vec<Box<dyn Property>>;
type TableSchemas = Vec<(String, String)>;
type ChaosProfiles = Vec<(f64, &'static str, Box<dyn ChaoticWorkloadProfile>)>;
type BuildArtifacts = (WorkerWorkloads, PropertyList, TableSchemas, ChaosProfiles);

fn build_inprocess_opts(
    args: &Args,
    seed: u64,
    swarm: Option<&SwarmConfig>,
) -> anyhow::Result<WhopperOpts> {
    if let Some(profile) = FtsProfile::from_mode(&args.mode) {
        anyhow::ensure!(
            args.elle.is_none(),
            "FTS profiles cannot be combined with Elle workloads"
        );
        anyhow::ensure!(
            !args.enable_encryption,
            "FTS profiles do not support encryption"
        );
        anyhow::ensure!(
            !io_error_flags_given(args),
            "FTS profiles do not inject I/O errors"
        );
        let mut opts = profile
            .options(args.enable_mvcc)
            .with_seed(seed)
            .with_max_connections(args.max_connections)
            .with_keep_files(args.keep)
            .with_allocation_fault_probability(args.allocation_fault_probability);
        if let Some(steps) = args.max_steps {
            opts.max_steps = steps;
        }
        if let Some(steps) = args.max_drain_steps {
            opts.max_drain_steps = steps;
        }
        if let Some(probability) = args.checkpoint_probe_probability {
            opts.checkpoint_probe_probability = probability;
        }
        if let Some(threshold) = args.mvcc_checkpoint_threshold {
            opts.disable_mvcc_auto_checkpoint = false;
            opts.mvcc_checkpoint_threshold = Some(threshold);
        }
        return Ok(opts);
    }
    let mut base_opts = match args.mode.as_str() {
        "fast" => WhopperOpts::fast(),
        "chaos" => WhopperOpts::chaos(),
        "schema-clone-faults" => WhopperOpts::schema_clone_faults(),
        "btree-rebalance" | "btree-rekey" => WhopperOpts::btree_rebalance(),
        "foreign-keys" => WhopperOpts::foreign_keys(),
        "ragnarök" | "ragnarok" => WhopperOpts::ragnarok(),
        "recovery-heavy" => WhopperOpts::recovery_heavy(),
        "io-errors" => WhopperOpts::io_errors(),
        mode => return Err(anyhow::anyhow!("Unknown mode: {}", mode)),
    };

    if let Some(max_steps) = args.max_steps {
        base_opts = base_opts.with_max_steps(max_steps);
    }
    if let Some(max_drain_steps) = args.max_drain_steps {
        base_opts = base_opts.with_max_drain_steps(max_drain_steps);
    }

    let (workloads, properties, elle_tables, chaotic_profiles) =
        build_workloads_and_properties(args, swarm);

    let opts = base_opts
        .with_seed(seed)
        .with_max_connections(args.max_connections)
        .with_keep_files(args.keep)
        .with_enable_mvcc(args.enable_mvcc || is_schema_clone_fault_mode(&args.mode))
        .with_experimental_mvcc_passive_checkpoint(args.enable_experimental_mvcc_passive_checkpoint)
        .with_mvcc_checkpoint_threshold(args.mvcc_checkpoint_threshold)
        .with_enable_encryption(args.enable_encryption)
        .with_elle_tables(elle_tables)
        .with_workloads(workloads)
        .with_properties(properties)
        .with_chaotic_profiles(chaotic_profiles)
        .with_allocation_fault_probability(args.allocation_fault_probability);
    let opts = match args.checkpoint_probe_probability {
        Some(probability) => opts.with_checkpoint_probe_probability(probability),
        None => opts,
    };
    let mut io_errors = opts.io_errors.clone();
    if let Some(probability) = args.read_error_probability {
        io_errors.read_error_probability = probability;
    }
    if let Some(probability) = args.write_error_probability {
        io_errors.write_error_probability = probability;
    }
    if let Some(probability) = args.io_error_on_issue_probability {
        io_errors.error_on_issue_probability = probability;
    }

    Ok(opts.with_io_errors(io_errors))
}

/// True if a command-line flag sets an I/O error option.
fn io_error_flags_given(args: &Args) -> bool {
    args.read_error_probability.is_some()
        || args.write_error_probability.is_some()
        || args.io_error_on_issue_probability.is_some()
}

fn is_btree_rebalance_mode(mode: &str) -> bool {
    matches!(mode, "btree-rebalance" | "btree-rekey")
}

fn is_schema_clone_fault_mode(mode: &str) -> bool {
    mode == "schema-clone-faults"
}

fn format_stats(stats: &turso_whopper::Stats, elle_mode: bool) -> String {
    if elle_mode {
        format!("{}/{}", stats.elle_writes, stats.elle_reads)
    } else {
        format!(
            "{}/{}/{}/{}/{}/{}",
            stats.inserts,
            stats.updates,
            stats.deletes,
            stats.integrity_checks,
            stats.sequence_nextvals,
            stats.fts_checks
        )
    }
}

fn progress_art(elle_mode: bool) -> [&'static str; 11] {
    [
        if elle_mode {
            "       .             W/R"
        } else {
            "       .             I/U/D/C/S/F"
        },
        "       .             ",
        "       .             ",
        "       |             ",
        "       |             ",
        "      ╱|╲            ",
        "     ╱╲|╱╲           ",
        "    ╱╲╱|╲╱╲          ",
        "   ╱╲╱╲|╱╲╱╲         ",
        "  ╱╲╱╲╱|╲╱╲╱╲        ",
        " ╱╲╱╲╱╲|╱╲╱╲╱╲       ",
    ]
}

fn init_logger() {
    let _ = tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_line_number(true)
                .without_time()
                .with_thread_ids(false),
        )
        // Tantivy chatters at INFO on every FTS segment build/merge; keep
        // the progress display readable by default.
        .with(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,tantivy=warn")),
        )
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fts_modes_use_the_requested_journal_mode_and_cli_overrides() {
        for mode in ["fts-merge", "fts-snapshots", "fts-recovery"] {
            for enable_mvcc in [false, true] {
                let mut arguments = vec![
                    "whopper",
                    "--mode",
                    mode,
                    "--max-steps",
                    "37",
                    "--max-connections",
                    "3",
                ];
                if enable_mvcc {
                    arguments.push("--enable-mvcc");
                }
                let args = Args::parse_from(arguments);
                let opts = build_inprocess_opts(&args, 811, None).unwrap();
                assert_eq!(opts.fts_profile, FtsProfile::from_mode(mode));
                assert_eq!(opts.seed, Some(811));
                assert_eq!(opts.max_steps, 37);
                assert_eq!(opts.max_connections, 3);
                assert_eq!(opts.enable_mvcc, enable_mvcc);
                assert_eq!(opts.experimental_mvcc_passive_checkpoint, enable_mvcc);
                assert_eq!(
                    opts.disable_mvcc_auto_checkpoint,
                    enable_mvcc && mode == "fts-recovery"
                );
                assert_eq!(opts.chaotic_profiles.len(), 1);
            }
        }
    }

    #[test]
    fn fts_modes_reject_unrelated_workloads() {
        let args = Args::parse_from(["whopper", "--mode", "fts-merge", "--elle", "list-append"]);
        assert!(build_inprocess_opts(&args, 811, None).is_err());
    }

    fn parse_with_matches(arguments: &[&str]) -> (Args, ArgMatches) {
        let matches = Args::command().get_matches_from(arguments);
        let args = Args::from_arg_matches(&matches).unwrap();
        (args, matches)
    }

    #[test]
    fn swarm_keeps_the_flags_that_the_command_line_gives() {
        let picked = SwarmConfig::new(811);
        // A flag that repeats its default value is also kept.
        let max_connections = if picked.max_connections == 4 { 5 } else { 4 };
        let (mut args, matches) = parse_with_matches(&[
            "whopper",
            "--swarm",
            "--max-connections",
            &max_connections.to_string(),
            "--allocation-fault-probability",
            "0.5",
        ]);
        apply_swarm(&mut args, &matches, 811).unwrap();
        assert_eq!(args.max_connections, max_connections);
        assert_eq!(args.allocation_fault_probability, 0.5);
        assert_eq!(args.reopen_probability, Some(picked.reopen_probability));
        assert_eq!(
            args.checkpoint_probe_probability,
            Some(picked.checkpoint_probe_probability)
        );
    }

    #[test]
    fn swarm_sets_the_mvcc_checkpoint_threshold_only_with_mvcc() {
        let mut picked_threshold = false;
        for seed in 0..50 {
            let (mut args, matches) = parse_with_matches(&["whopper", "--swarm"]);
            let picked = apply_swarm(&mut args, &matches, seed).unwrap();
            assert_eq!(args.max_connections, picked.max_connections);
            assert_eq!(args.mvcc_checkpoint_threshold, None);

            let (mut args, matches) = parse_with_matches(&["whopper", "--swarm", "--enable-mvcc"]);
            let picked = apply_swarm(&mut args, &matches, seed).unwrap();
            assert_eq!(
                args.mvcc_checkpoint_threshold,
                picked.mvcc_checkpoint_threshold
            );
            assert!(!args.enable_experimental_mvcc_passive_checkpoint);
            picked_threshold |= picked.mvcc_checkpoint_threshold.is_some();
        }
        assert!(picked_threshold);
    }

    #[test]
    fn swarm_rejects_modes_that_use_their_own_workloads() {
        for arguments in [
            ["whopper", "--swarm", "--mode", "fts-merge"],
            ["whopper", "--swarm", "--mode", "btree-rebalance"],
            ["whopper", "--swarm", "--mode", "schema-clone-faults"],
            ["whopper", "--swarm", "--mode", "foreign-keys"],
            ["whopper", "--swarm", "--mode", "recovery-heavy"],
            ["whopper", "--swarm", "--elle", "list-append"],
        ] {
            let (mut args, matches) = parse_with_matches(&arguments);
            assert!(
                apply_swarm(&mut args, &matches, 811).is_err(),
                "{arguments:?}"
            );
        }
    }
}
