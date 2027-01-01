use std::path::PathBuf;

use clap::Parser;

use crate::commands::Command;
use crate::protocol::TxMode;

/// Without a subcommand, the tool runs the local mode: one process has the
/// server and a scheduler that starts the test commands.
#[derive(Parser, Clone)]
#[command(name = "turso_stress_server")]
#[command(author, version, about, long_about = None)]
#[command(args_override_self = true)]
#[command(args_conflicts_with_subcommands = true)]
pub(crate) struct Opts {
    #[command(subcommand)]
    pub(crate) mode: Option<Mode>,

    #[command(flatten)]
    pub(crate) local: LocalOpts,
}

#[derive(clap::Subcommand, Clone)]
pub(crate) enum Mode {
    /// Run the server: the process that has the database open
    Server(ServerOpts),
    /// Run one test command against a server
    Client(ClientOpts),
}

#[derive(clap::Args, Clone)]
pub(crate) struct ServerOpts {
    /// The address that the server listens on
    #[clap(long, default_value = "127.0.0.1:7878")]
    pub(crate) listen: String,

    /// Database file. The server keeps its logs and its state next to this file
    #[clap(short = 'd', long)]
    pub(crate) db_file: String,

    /// The exit status of the server process before this one, as a shell
    /// gives it. The loop that starts the server again sets this option. The
    /// server reports a process that a signal stopped
    #[clap(long, env = "TURSO_STRESS_EARLIER_STATUS")]
    pub(crate) earlier_status: Option<u8>,
}

#[derive(clap::Args, Clone)]
pub(crate) struct ClientOpts {
    /// The address of the server
    #[clap(long, env = "TURSO_STRESS_SERVER", default_value = "127.0.0.1:7878")]
    pub(crate) server: String,

    /// Random seed for reproducibility
    #[clap(long)]
    pub(crate) seed: Option<u64>,

    /// The time in seconds that the command tries to connect to the server
    #[clap(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(..=86_400))]
    pub(crate) connect_timeout: u64,

    #[command(subcommand)]
    pub(crate) command: Command,
}

/// What the setup of a database decides.
#[derive(clap::Args, Clone, Debug)]
pub(crate) struct WorkloadOpts {
    #[clap(long, help = "Run the FTS workload")]
    pub(crate) fts: bool,

    /// Create a read-only AFTER trigger on each generated table. On by default;
    /// pass `--triggers false` to turn it off.
    #[clap(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub(crate) triggers: bool,

    /// The transaction mode that the setup gives to the database. The
    /// `switch-journal-mode` command changes the mode later
    #[clap(long, default_value_t = TxMode::SQLite)]
    pub(crate) tx_mode: TxMode,

    /// Select VFS
    #[clap(
        long,
        help = "Select VFS. options are io_uring (if feature enabled), win_iocp (if feature enabled), memory, memory_yield (defers every IO completion to force yield points), and syscall"
    )]
    pub(crate) vfs: Option<String>,

    /// Number of tables to use
    #[clap(
        long,
        help = "Select number of tables to create",
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..)
    )]
    pub(crate) tables: Option<usize>,

    /// Busy timeout in milliseconds
    #[clap(
        long,
        help = "Set busy timeout in milliseconds",
        default_value_t = 5000
    )]
    pub(crate) busy_timeout: u64,
}

#[derive(clap::Args, Clone)]
pub(crate) struct LocalOpts {
    #[command(flatten)]
    pub(crate) workload: WorkloadOpts,

    /// The largest number of test commands that run at the same time
    #[clap(short = 't', long, default_value_t = 1)]
    pub(crate) nr_threads: usize,

    /// The number of test commands that the run starts. One command runs
    /// about 20 statements
    #[clap(
        short = 'c',
        long,
        default_value_t = normal_or_constrained(12_000, 120)
    )]
    pub(crate) nr_commands: usize,

    /// Database file
    #[clap(short = 'd', long, help = "database file")]
    pub(crate) db_file: Option<String>,

    #[clap(
        long,
        help = "Skip the integrity checks that run during and after the workload"
    )]
    pub(crate) skip_integrity_check: bool,

    /// Schedule the `fault` command, which fails calls of this process to
    /// the C library. Load the fault library first, with LD_PRELOAD and
    /// testing/stress-server/fault-library/stress-faults.so
    #[clap(long)]
    pub(crate) faults: bool,

    /// Random seed for reproducibility
    #[clap(long, help = "Random seed for reproducibility")]
    pub(crate) seed: Option<u64>,

    #[clap(
        long,
        conflicts_with = "fts",
        help = "Reference DB to take schema and initial state. It must have a table, and each table must have a primary key. The run keeps the journal mode of --tx-mode"
    )]
    pub(crate) db_ref: Option<PathBuf>,

    #[clap(
        long,
        help = "If true, this will run a modified minimal version of turso_stress_server that ensure the DB is deterministic (no sources of randomness that are not controlled by the seed)"
    )]
    pub(crate) check_uncontrolled_nondeterminism: bool,
}

/// Returns a constrained value when running under miri or shuttle,
/// since these tools have much higher overhead and explore execution states.
const fn normal_or_constrained<T: Copy>(normal_val: T, constrained_val: T) -> T {
    if cfg!(miri) || cfg!(shuttle) {
        constrained_val
    } else {
        normal_val
    }
}

#[cfg(all(test, not(shuttle), not(antithesis)))]
mod tests {
    use clap::Parser;

    use super::{Mode, Opts};
    use crate::commands::Command;
    use crate::protocol::TxMode;

    #[test]
    fn fts_is_opt_in_and_rejects_reference_databases() {
        let fts = |args: &[&str]| Opts::try_parse_from(args).map(|opts| opts.local.workload.fts);
        assert!(!fts(&["turso_stress_server"]).unwrap());
        assert!(fts(&["turso_stress_server", "--fts"]).unwrap());
        assert!(fts(&["turso_stress_server", "--fts", "--db-ref", "ref.db"]).is_err());
    }

    #[test]
    fn a_later_option_overrides_an_earlier_one() {
        for (threads, commands) in [("--nr-threads", "--nr-commands"), ("-t", "-c")] {
            let opts = Opts::try_parse_from([
                "turso_stress_server",
                "--fts",
                "--nr-threads",
                "2",
                "--nr-commands",
                "10000",
                "--tx-mode",
                "concurrent",
                threads,
                "3",
                commands,
                "7",
                "--tx-mode",
                "sqlite",
                "--tables",
                "2",
                "--busy-timeout",
                "123",
                "--seed",
                "42",
                "--db-file",
                "/tmp/fts test.db",
                "--vfs",
                "syscall",
                "--skip-integrity-check",
            ])
            .unwrap()
            .local;
            assert!(opts.workload.fts);
            assert_eq!(opts.nr_threads, 3);
            assert_eq!(opts.nr_commands, 7);
            assert_eq!(opts.workload.tx_mode, TxMode::SQLite);
            assert_eq!(opts.workload.tables, Some(2));
            assert_eq!(opts.workload.busy_timeout, 123);
            assert_eq!(opts.seed, Some(42));
            assert_eq!(opts.db_file.as_deref(), Some("/tmp/fts test.db"));
            assert_eq!(opts.workload.vfs.as_deref(), Some("syscall"));
            assert!(opts.skip_integrity_check);
        }
    }

    #[test]
    fn the_tool_refuses_option_values_that_it_cannot_use() {
        let parses = |args: &[&str]| Opts::try_parse_from(args).is_ok();
        // A workload needs a table.
        assert!(parses(&["turso_stress_server", "--tables", "1"]));
        assert!(!parses(&["turso_stress_server", "--tables", "0"]));
        assert!(!parses(&[
            "turso_stress_server",
            "client",
            "setup",
            "--tables",
            "0"
        ]));
        // The client adds the time to the time of its start.
        let timeout = |seconds| {
            parses(&[
                "turso_stress_server",
                "client",
                "--connect-timeout",
                seconds,
                "ping",
            ])
        };
        assert!(timeout("0"));
        assert!(timeout("86400"));
        assert!(!timeout("86401"));
        assert!(!timeout("18446744073709551615"));
    }

    #[test]
    fn a_client_takes_the_options_of_the_setup_command() {
        let opts = Opts::try_parse_from([
            "turso_stress_server",
            "client",
            "--server",
            "stress-server:7878",
            "setup",
            "--tx-mode",
            "concurrent",
            "--vfs",
            "io_uring",
        ])
        .unwrap();
        let Some(Mode::Client(client)) = opts.mode else {
            panic!("the arguments select the client mode");
        };
        assert_eq!(client.server, "stress-server:7878");
        let Command::Setup(workload) = client.command else {
            panic!("the arguments select the setup command");
        };
        assert_eq!(workload.tx_mode, TxMode::Concurrent);
        assert_eq!(workload.vfs.as_deref(), Some("io_uring"));
        assert!(!workload.fts);
    }

    #[test]
    fn the_crash_command_refuses_a_ratio_of_zero() {
        let one_in = |value: &str| {
            Opts::try_parse_from([
                "turso_stress_server",
                "client",
                "crash-server",
                "--one-in",
                value,
            ])
        };
        assert!(one_in("20").is_ok());
        assert!(one_in("0").is_err());
    }

    #[test]
    fn the_local_options_do_not_mix_with_a_subcommand() {
        assert!(Opts::try_parse_from([
            "turso_stress_server",
            "--nr-threads",
            "2",
            "client",
            "query"
        ])
        .is_err());
    }
}
