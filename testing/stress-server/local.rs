//! The local mode: one process has the server and a scheduler that starts the
//! test commands.
//!
//! The scheduler does what the Antithesis test composer does with the test
//! template. It runs a varying number of parallel commands at the same time,
//! and it runs a serial command only while no other command runs. The local
//! mode has no IPC: a command calls the server directly.

use std::process::ExitCode;

use rand::Rng;
use turso_stress_server::sync::atomic::{AtomicUsize, Ordering};
use turso_stress_server::sync::Arc;

use crate::commands::{self, Command};
use crate::faults::FaultLibrary;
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
    (Command::Checkpoint, 4),
    (Command::IntegrityCheck, 2),
    (Command::LivenessCheck { stop_faults: None }, 1),
    (Command::Fault, 2),
];

/// The commands that run only while no other command runs, and how often the
/// scheduler selects each one.
const SERIAL_COMMANDS: &[(Command, u32)] = &[
    (Command::Reopen, 3),
    (Command::SqliteIntegrityCheck, 1),
    (Command::SwitchJournalMode, 1),
];

/// The largest number of commands of one round, for each task of the round.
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

    let config = turso_stress_server::shuttle_config();

    let seed = opts.seed.unwrap_or_else(rand::random);
    opts.seed = Some(seed);
    eprintln!("Using seed: {seed}");

    let scheduler: Box<dyn Scheduler + Send> = if opts.check_uncontrolled_nondeterminism {
        opts.nr_threads = 5;
        opts.nr_commands = 10;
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

    if opts.faults && FaultLibrary::find().is_none() {
        let cause = "--faults needs the fault library. Start the tool with \
                     LD_PRELOAD and testing/stress-server/fault-library/stress-faults.so";
        return Err(cause.into());
    }
    let server = Server::new(db_file.clone(), false)?;

    let mut session = Session::local(&server, "setup");
    let setup = commands::setup(&mut session, &mut rng, &opts.workload, reference).await;
    session.close().await;
    // A run without a database tests nothing, so it must not look like a
    // run that found no problem.
    setup.map_err(|stop| format!("the setup of the database stopped: {stop}"))?;

    let parallel_commands = Arc::new(scheduled(PARALLEL_COMMANDS, &opts));
    let serial_commands = Arc::new(scheduled(SERIAL_COMMANDS, &opts));

    let progress = Progress::new(opts.nr_commands);
    let mut remaining = opts.nr_commands;
    let mut round: u64 = 0;
    while remaining > 0 {
        // The number of tasks changes from round to round, so that the run
        // has phases with much contention and phases with none. One half of
        // the rounds have all the tasks, so that most commands of a run with
        // few tasks also run at the same time as a different command.
        let max_tasks = opts.nr_threads.max(1);
        let tasks = if rng.random_ratio(1, 2) {
            max_tasks
        } else {
            rng.random_range(1..=max_tasks)
        };
        let round_commands = (tasks * rng.random_range(1..=MAX_TASK_COMMANDS)).min(remaining);
        remaining -= round_commands;
        // The tasks take the commands of the round from one count. Thus each
        // task has work until the round ends, and no task continues alone.
        let commands_left = Arc::new(AtomicUsize::new(round_commands));
        let mut handles = Vec::with_capacity(tasks);
        for task in 0..tasks {
            let server = server.clone();
            let parallel_commands = parallel_commands.clone();
            let progress = progress.clone();
            let commands_left = commands_left.clone();
            let seed = global_seed
                .wrapping_add(round.wrapping_mul(1000))
                .wrapping_add(task as u64 + 1);
            handles.push(turso_stress_server::future::spawn(async move {
                let mut rng = CommandRng::new(seed);
                let take_command = |left: usize| left.checked_sub(1);
                while commands_left
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, take_command)
                    .is_ok()
                {
                    let command = rng.choose_weighted(&parallel_commands);
                    run_command(&server, command, &mut rng).await?;
                    progress.tick();
                    turso_stress_server::note_progress();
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
            turso_stress_server::note_progress();
        }
        round += 1;
    }
    progress.finish();

    println!("Database file: {db_file}");

    if !opts.skip_integrity_check {
        println!("Running the integrity checks of Turso and SQLite");
        if let Err(stop) = run_in_session(&server, &Command::CHECK_AFTER_FAULTS, &mut rng).await {
            return Err(stop.to_string().into());
        }
    }

    Ok(())
}

/// The commands of a list that a run with these options selects.
fn scheduled(commands: &[(Command, u32)], opts: &LocalOpts) -> Vec<(Command, u32)> {
    commands
        .iter()
        .filter(|(command, _)| match command {
            Command::IntegrityCheck | Command::SqliteIntegrityCheck => !opts.skip_integrity_check,
            // The engine cannot use each table of a reference database in
            // MVCC mode, for example a `WITHOUT ROWID` table. Thus such a
            // run keeps the journal mode that `--tx-mode` gives.
            Command::SwitchJournalMode => opts.db_ref.is_none(),
            // A run has faults only if its process loaded the fault library.
            Command::Fault => opts.faults,
            _ => true,
        })
        .cloned()
        .collect()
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
    use std::path::{Path, PathBuf};

    use clap::{Parser, Subcommand};

    use super::{scheduled, Command, PARALLEL_COMMANDS, SERIAL_COMMANDS};
    use crate::opts::{Mode, Opts};

    /// The commands that the scheduler does not select, and the scripts that
    /// run them. The second part of a pair is the start of the path of the
    /// scripts, from the directory of this crate. The local mode runs the
    /// setup first and the check after the faults last. Only a server process
    /// can stop itself, and a ping tests nothing.
    const NOT_SCHEDULED: &[(&str, &str)] = &[
        // Each variant of the test has one script.
        ("setup", "../antithesis/stress-server/first_"),
        (
            "check-after-faults",
            "../antithesis/stress-server/eventually_check_after_faults.sh",
        ),
        (
            "crash-server",
            "../antithesis/stress-server/parallel_driver_crash_server.sh",
        ),
        // The workload container waits for the server with this command.
        // The entry script of the workload container is with the older
        // stress tool.
        ("ping", "../stress/docker-entrypoint.sh"),
    ];

    #[test]
    fn the_options_remove_commands_from_the_lists_of_the_scheduler() {
        let names = |args: &[&str]| -> Vec<&'static str> {
            let opts = Opts::try_parse_from(args).unwrap().local;
            scheduled(PARALLEL_COMMANDS, &opts)
                .iter()
                .chain(&scheduled(SERIAL_COMMANDS, &opts))
                .map(|(command, _)| command.name())
                .collect()
        };
        let all = names(&["turso_stress_server", "--faults"]);
        assert_eq!(all.len(), PARALLEL_COMMANDS.len() + SERIAL_COMMANDS.len());

        // A run has faults only if its process loaded the fault library.
        let no_faults = names(&["turso_stress_server"]);
        assert!(all.contains(&"fault"));
        assert!(!no_faults.contains(&"fault"), "{no_faults:?}");
        assert_eq!(no_faults.len(), all.len() - 1);

        // The engine cannot use each table of a reference database in MVCC
        // mode, so the run does not change the journal mode.
        let reference = names(&["turso_stress_server", "--faults", "--db-ref", "ref.db"]);
        assert!(!reference.contains(&"switch-journal-mode"), "{reference:?}");
        assert_eq!(reference.len(), all.len() - 1);

        let no_checks = names(&["turso_stress_server", "--faults", "--skip-integrity-check"]);
        for check in ["integrity-check", "sqlite-integrity-check"] {
            assert!(all.contains(&check));
            assert!(!no_checks.contains(&check), "{no_checks:?}");
        }
        assert_eq!(no_checks.len(), all.len() - 2);
    }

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
            let lists = scheduled
                .iter()
                .chain(NOT_SCHEDULED.iter().map(|(command, _)| command))
                .filter(|listed| **listed == name)
                .count();
            assert_eq!(
                lists, 1,
                "the `{name}` command must be in exactly one of PARALLEL_COMMANDS, \
                 SERIAL_COMMANDS and NOT_SCHEDULED"
            );
        }
    }

    /// Antithesis runs a command only if the `stress-server` template has a script
    /// for it. Without this test, a command that only the local mode runs
    /// passes all the tests.
    #[test]
    fn each_scheduled_command_has_a_script_in_the_stress_template() {
        let template = concat!(env!("CARGO_MANIFEST_DIR"), "/../antithesis/stress-server");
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
                    runs_command(&script, name),
                    "{path} must run the `{name}` command"
                );
            }
        }
    }

    /// A command that the local mode does not schedule runs only if a script
    /// runs it.
    #[test]
    fn each_command_that_is_not_scheduled_has_a_script() {
        for (name, path_start) in NOT_SCHEDULED {
            let path_start = Path::new(env!("CARGO_MANIFEST_DIR")).join(path_start);
            let name_start = path_start.file_name().unwrap().to_str().unwrap();
            let mut scripts = 0;
            for entry in std::fs::read_dir(path_start.parent().unwrap()).unwrap() {
                let path = entry.unwrap().path();
                if !path
                    .file_name()
                    .is_some_and(|file| file.to_str().unwrap().starts_with(name_start))
                {
                    continue;
                }
                let script = std::fs::read_to_string(&path).unwrap();
                assert!(
                    runs_command(&script, name),
                    "{} must run the `{name}` command",
                    path.display()
                );
                scripts += 1;
            }
            assert!(
                scripts > 0,
                "the `{name}` command needs a script whose path starts with {}",
                path_start.display()
            );
        }
    }

    /// No test runs the scripts of the containers. Without this test, a
    /// script with an option that the tool refuses fails only on Antithesis.
    #[test]
    fn the_tool_accepts_the_command_line_of_each_script() {
        let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let template = crate_dir.join("../antithesis/stress-server");
        let mut scripts: Vec<PathBuf> = std::fs::read_dir(template)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        scripts.extend(
            ["../stress/docker-entrypoint.sh", "docker-server.sh"].map(|name| crate_dir.join(name)),
        );
        for path in scripts {
            let script = std::fs::read_to_string(&path).unwrap();
            assert_eq!(
                command_lines(&script).len(),
                1,
                "{} must run the tool one time",
                path.display()
            );
        }
    }

    /// True if the script runs the test command `name`.
    fn runs_command(script: &str, name: &str) -> bool {
        command_lines(script).iter().any(
            |opts| matches!(&opts.mode, Some(Mode::Client(client)) if client.command.name() == name),
        )
    }

    /// Give the options of each line of the script that runs the tool.
    fn command_lines(script: &str) -> Vec<Opts> {
        script
            .lines()
            .filter(|line| !line.trim_start().starts_with('#'))
            .filter_map(|line| line.split_once("/bin/turso_stress_server "))
            .map(|(_, arguments)| {
                // A shell command can come after the command of the tool.
                let arguments = arguments.split(';').next().unwrap_or_default();
                let arguments = ["turso_stress_server"]
                    .into_iter()
                    .chain(arguments.split_whitespace());
                Opts::try_parse_from(arguments)
                    .unwrap_or_else(|error| panic!("the tool refuses a command line: {error}"))
            })
            .collect()
    }
}
