//! The local mode: one process has the server and a scheduler that starts the
//! test commands.
//!
//! The scheduler does what the Antithesis test composer does with the test
//! template. It runs a varying number of parallel commands at the same time,
//! and it runs a serial command only while no other command runs. The local
//! mode has no IPC: a command calls the server directly.

use std::process::ExitCode;

use rand::Rng;
use turso_stress::sync::Arc;

use crate::commands::{self, Command};
use crate::logging::Tracer;
use crate::opts::LocalOpts;
use crate::progress::Progress;
use crate::rng::CommandRng;
use crate::schema;
use crate::server::Server;
use crate::session::{Session, Stop};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// The commands that can run at the same time as other commands, and how
/// often the scheduler selects each one.
const PARALLEL_COMMANDS: &[(Command, u32)] = &[
    (Command::Query, 6),
    (Command::InteractiveTransaction, 8),
    (Command::ReadTransaction, 2),
    (Command::HotRows, 4),
    (Command::LargeValues, 2),
    (Command::Savepoints, 2),
    (Command::Checkpoint, 2),
    (Command::IntegrityCheck, 1),
];

/// The commands that run only while no other command runs, and how often the
/// scheduler selects each one.
const SERIAL_COMMANDS: &[(Command, u32)] =
    &[(Command::Reopen, 3), (Command::SqliteIntegrityCheck, 1)];

/// The largest number of commands that one task runs in one round.
const MAX_TASK_COMMANDS: usize = 8;

/// A serial command runs after one round in this number of rounds.
const SERIAL_COMMAND_ROUNDS: u32 = 4;

pub(crate) fn main(opts: LocalOpts) -> ExitCode {
    match run_to_end(opts) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(shuttle))]
fn run_to_end(opts: LocalOpts) -> Result<(), Error> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(Box::pin(run(opts)))
}

#[cfg(shuttle)]
fn run_to_end(mut opts: LocalOpts) -> Result<(), Error> {
    use shuttle::scheduler::{
        RandomScheduler, Scheduler, UncontrolledNondeterminismCheckScheduler,
    };

    let config = turso_stress::shuttle_config();

    let seed = opts.seed.unwrap_or_else(rand::random);
    opts.seed = Some(seed);
    eprintln!("Using seed: {seed}");

    let scheduler: Box<dyn Scheduler + Send> = if opts.check_uncontrolled_nondeterminism {
        opts.nr_threads = 5;
        opts.nr_iterations = 10;
        Box::new(UncontrolledNondeterminismCheckScheduler::new(
            RandomScheduler::new(1),
        ))
    } else {
        Box::new(RandomScheduler::new_from_seed(seed, 1))
    };

    let runner = shuttle::Runner::new(scheduler, config);
    runner.run(move || shuttle::future::block_on(Box::pin(run(opts.clone()))).unwrap());
    Ok(())
}

async fn run(opts: LocalOpts) -> Result<(), Error> {
    #[cfg(antithesis)]
    let global_seed: u64 = {
        if opts.seed.is_some() {
            eprintln!("Error: --seed is not supported under Antithesis");
            std::process::exit(1);
        }
        println!("Using randomness from Antithesis");
        0 // Antithesis doesn't use seed-based RNG
    };

    #[cfg(not(antithesis))]
    let global_seed: u64 = {
        // Under shuttle, opts.seed is already resolved in run_to_end()
        let seed = opts.seed.unwrap_or_else(rand::random);
        #[cfg(not(shuttle))]
        println!("Using seed: {seed}");
        seed
    };
    let mut rng = CommandRng::new(global_seed);

    let reference = match &opts.db_ref {
        Some(db_ref) => Some(schema::load_tables(db_ref)?),
        None => None,
    };
    let tempfile = tempfile::NamedTempFile::new()?;
    let (_, path) = tempfile.keep().unwrap();
    let db_file = if let Some(db_file) = opts.db_file.clone() {
        db_file
    } else {
        if let Some(ref db_ref) = opts.db_ref {
            std::fs::copy(db_ref, &path)?;
        }
        path.to_string_lossy().to_string()
    };

    println!("db_file={db_file}");
    println!("sql_log={db_file}.sql");
    let tracing_log_path = format!("{db_file}.jsonl");
    println!("tracing_log={tracing_log_path}");
    let _tracer = Tracer::to_file(&tracing_log_path, false)?;

    let server = Server::new(db_file.clone(), false)?;

    let mut session = Session::local(&server, "setup");
    let setup = commands::setup(&mut session, &mut rng, &opts.workload, reference).await;
    session.close().await;
    // A run without a database tests nothing, so it must not look like a
    // run that found no problem.
    setup.map_err(|stop| format!("the setup of the database stopped: {stop}"))?;

    let without_integrity_checks = |commands: &[(Command, u32)]| -> Arc<Vec<(Command, u32)>> {
        Arc::new(
            commands
                .iter()
                .filter(|(command, _)| {
                    !opts.skip_integrity_check
                        || !matches!(
                            command,
                            Command::IntegrityCheck | Command::SqliteIntegrityCheck
                        )
                })
                .cloned()
                .collect(),
        )
    };
    let parallel_commands = without_integrity_checks(PARALLEL_COMMANDS);
    let serial_commands = without_integrity_checks(SERIAL_COMMANDS);

    let progress = Progress::new(opts.nr_iterations);
    let mut remaining = opts.nr_iterations;
    let mut round: u64 = 0;
    while remaining > 0 {
        // The number of tasks changes from round to round, so that the run
        // has phases with much contention and phases with none.
        let tasks = rng.random_range(1..=opts.nr_threads.max(1));
        let mut handles = Vec::with_capacity(tasks);
        for task in 0..tasks {
            let task_commands = rng.random_range(1..=MAX_TASK_COMMANDS).min(remaining);
            if task_commands == 0 {
                break;
            }
            remaining -= task_commands;
            let server = server.clone();
            let parallel_commands = parallel_commands.clone();
            let progress = progress.clone();
            let seed = global_seed
                .wrapping_add(round.wrapping_mul(1000))
                .wrapping_add(task as u64 + 1);
            handles.push(turso_stress::future::spawn(async move {
                let mut rng = CommandRng::new(seed);
                for _ in 0..task_commands {
                    let command = rng.choose_weighted(&parallel_commands);
                    run_command(&server, command, &mut rng).await?;
                    progress.tick();
                    turso_stress::note_progress();
                }
                Ok::<_, Error>(())
            }));
        }
        for handle in handles {
            handle.await??;
        }
        if remaining > 0 && rng.random_ratio(1, SERIAL_COMMAND_ROUNDS) {
            remaining -= 1;
            let command = rng.choose_weighted(&serial_commands);
            run_command(&server, command, &mut rng).await?;
            progress.tick();
            turso_stress::note_progress();
        }
        round += 1;
    }
    progress.finish();

    println!("Database file: {db_file}");

    if !opts.skip_integrity_check {
        println!("Running the integrity checks of Turso and SQLite");
        if let Err(stop) = run_in_session(&server, &Command::EventuallyCheck, &mut rng).await {
            return Err(stop.to_string().into());
        }
    }

    Ok(())
}

/// Run a command of the workload. A command that stops before its end for a
/// reason that does not show a bug is not an error.
async fn run_command(
    server: &Arc<Server>,
    command: &Command,
    rng: &mut CommandRng,
) -> Result<(), Error> {
    match run_in_session(server, command, rng).await {
        Err(stop) if stop.is_failure() => Err(stop.to_string().into()),
        _ => Ok(()),
    }
}

/// Run a command in a new session with the server.
async fn run_in_session(
    server: &Arc<Server>,
    command: &Command,
    rng: &mut CommandRng,
) -> Result<(), Stop> {
    let label = command.label(rng);
    let mut session = Session::local(server, &label);
    let result = commands::run(command, &mut session, rng, &label).await;
    session.close().await;
    result
}

#[cfg(test)]
mod tests {
    use clap::Subcommand;

    use super::{Command, PARALLEL_COMMANDS, SERIAL_COMMANDS};

    /// The commands that the scheduler does not select. The local mode runs
    /// the setup first and the check after the faults last. Only a server
    /// process can stop itself, and a ping tests nothing.
    const NOT_SCHEDULED: &[&str] = &["setup", "eventually-check", "crash-server", "ping"];

    #[test]
    fn each_test_command_is_in_one_list_of_the_scheduler() {
        let scheduled: Vec<&str> = PARALLEL_COMMANDS
            .iter()
            .chain(SERIAL_COMMANDS)
            .map(|(command, _)| command.name())
            .collect();
        let commands = Command::augment_subcommands(clap::Command::new("client"));
        for command in commands.get_subcommands() {
            let name = command.get_name();
            let lists = scheduled.iter().filter(|listed| **listed == name).count()
                + usize::from(NOT_SCHEDULED.contains(&name));
            assert_eq!(
                lists, 1,
                "the `{name}` command must be in exactly one of PARALLEL_COMMANDS, \
                 SERIAL_COMMANDS and NOT_SCHEDULED"
            );
        }
    }

    /// Antithesis runs a command only if the `stress` template has a script
    /// for it. Without this test, a command that only the local mode runs
    /// passes all the tests.
    #[test]
    fn each_scheduled_command_has_a_script_in_the_stress_template() {
        let template = concat!(env!("CARGO_MANIFEST_DIR"), "/../antithesis/stress");
        for (prefix, commands) in [
            ("parallel_driver", PARALLEL_COMMANDS),
            ("serial_driver", SERIAL_COMMANDS),
        ] {
            for (command, _) in commands {
                let name = command.name();
                let path = format!("{template}/{prefix}_{}.sh", name.replace('-', "_"));
                let script = std::fs::read_to_string(&path).unwrap_or_else(|error| {
                    panic!("the `{name}` command needs the script {path}: {error}")
                });
                assert!(
                    script.contains(&format!("turso_stress client {name}")),
                    "{path} must run the `{name}` command"
                );
            }
        }
    }
}
