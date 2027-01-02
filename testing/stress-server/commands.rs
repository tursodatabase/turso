//! The test commands.
//!
//! A test command is one unit of work that a driver starts. The driver is the
//! Antithesis test composer, which runs the scripts of the test template, or
//! the scheduler of the local mode. A command talks to the server through a
//! [`Session`], so the same code runs with the two drivers.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rand::Rng;
use sql_generation::model::query::CreateTrigger;

use crate::checkpoint;
use crate::events;
use crate::fts;
use crate::opts::WorkloadOpts;
use crate::protocol::{
    Check, ErrorKind, FaultKind, Schema, Setup, SqlError, SqliteCheck, Table, TxMode, Workload,
};
use crate::rng::CommandRng;
use crate::schema;
use crate::session::{Session, Stop};
use crate::sql::{self, CheckQuery, Profile, Statement};

/// The largest number of statements that a `query` command runs.
const MAX_QUERIES: u32 = 16;

/// The largest number of calls that one `fault` command fails. A fault of
/// the real world fails more than one call: a full disk stays full for
/// some time.
const MAX_FAULTS: u32 = 8;

/// The largest number of transactions that a transaction command runs.
const MAX_TRANSACTIONS: u32 = 8;

/// The weight of a transaction step that runs a statement. The weights of the
/// savepoint steps in [`TransactionProfile`] compare with this number.
const STATEMENT_WEIGHT: u32 = 6;

/// A command of the workload continues with a connection that an earlier
/// command used in this share of its runs. In the other runs, it gets a new
/// connection, so that connections also open while the workload runs.
const KEPT_CONNECTION: (u32, u32) = (3, 4);

/// The number of times that the check after the faults tries each of its
/// steps.
const CHECK_TRIES: usize = 60;

/// The time between two tries of a step of the check after the faults.
const CHECK_PAUSE: Duration = Duration::from_millis(500);

/// The check after the faults gives the server this number of seconds to end
/// the sessions of the commands that the driver stopped. Such a session ends
/// after the statement that it runs, and that statement waits for a lock for
/// at most the busy timeout. If the server does not see that the command is
/// gone, the session ends when it sent no request for the idle limit. The
/// limit is some times the sum of these times, so that a slow statement does
/// not look like a statement that does not end.
pub(crate) const SESSIONS_END_LIMIT_SECS: u64 = 60;

/// A statement that runs for this time longer than the busy timeout runs
/// for a long time. Without a fault, a statement of the workload ends in much
/// less time.
const LONG_STATEMENT_MARGIN: Duration = Duration::from_secs(30);

/// After the faults stop, a statement that ran for a long time must end in
/// this time.
const STATEMENT_END_LIMIT: Duration = Duration::from_secs(30);

/// The liveness check stops the faults for this time. The time is longer
/// than `STATEMENT_END_LIMIT`, so that the faults do not start again while
/// the server waits for the statement. The request for that wait can also
/// need some time to get to the server after a network fault.
const QUIET_TIME: Duration = Duration::from_secs(60);

const INTEGRITY_CHECK: &str = "PRAGMA integrity_check";

#[derive(Debug, Clone, clap::Subcommand)]
pub(crate) enum Command {
    /// Create the database. If the server has a database, give it the
    /// transaction mode and the IO backend of the options. The schema and
    /// the busy timeout of the options must agree with that database
    Setup(WorkloadOpts),
    /// Run a random number of statements, each one as its own transaction
    Query,
    /// Run a random number of transactions that have a random number of
    /// statements
    InteractiveTransaction,
    /// Run transactions that only read
    ReadTransaction,
    /// Run transactions that write a small set of rows, so that the commands
    /// that run at the same time write the same rows
    HotRows,
    /// Run transactions that write large values
    LargeValues,
    /// Run transactions that have nested savepoints
    Savepoints,
    /// Run a checkpoint
    Checkpoint,
    /// Run the integrity check of Turso
    IntegrityCheck,
    /// Fail a small number of the next calls of the server to the C library:
    /// a short write, a full disk or an IO error. The server process must
    /// have the fault library
    Fault,
    /// Make sure that each statement of the server ends. If a statement runs
    /// for a long time, stop the faults and wait for its end
    LivenessCheck {
        /// The command of Antithesis that stops the faults for a number of
        /// seconds. Antithesis sets the variable in each container
        #[clap(long, env = "ANTITHESIS_STOP_FAULTS")]
        stop_faults: Option<PathBuf>,
    },
    /// Close the database and open it again, so that Turso recovers it. Do
    /// not run a different command at the same time
    Reopen,
    /// Run the integrity check of SQLite. Do not run a different command at
    /// the same time
    SqliteIntegrityCheck,
    /// Change the journal mode of the database from WAL to MVCC, or from
    /// MVCC to WAL. Do not run a different command at the same time
    SwitchJournalMode,
    /// Stop the server process without a close of the database, then run the
    /// integrity check of Turso
    CrashServer {
        /// The command stops the server in one run of this number of runs.
        /// In the other runs, it only does the integrity check
        #[clap(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        one_in: u32,
        /// The command stops only a server process that started at least
        /// this number of seconds ago
        #[clap(long, default_value_t = 0)]
        min_uptime: u64,
    },
    /// Make sure that the database works and has no damage. Run this command
    /// after the faults and the other commands stop
    CheckAfterFaults {
        /// The check fails if the server does not end the sessions of the
        /// other commands in this number of seconds
        #[clap(long, default_value_t = SESSIONS_END_LIMIT_SECS)]
        sessions_end_limit: u64,
    },
    /// Make sure that the server answers
    Ping,
}

/// How a test command biases its transactions.
struct TransactionProfile {
    statements: Profile,
    /// An open transaction runs one more step with a probability of
    /// `more_steps.0 / more_steps.1`.
    more_steps: (u32, u32),
    /// The weight of a step that opens a savepoint.
    open_savepoint: u32,
    /// The weight of a step that closes the newest savepoint.
    close_savepoint: u32,
    /// The largest number of savepoints that are open at the same time.
    savepoint_depth: usize,
    /// A transaction commits with a probability of `commit.0 / commit.1`.
    /// If not, it rolls back.
    commit: (u32, u32),
}

impl TransactionProfile {
    const MIXED: Self = Self {
        statements: Profile::MIXED,
        more_steps: (3, 4),
        open_savepoint: 1,
        close_savepoint: 2,
        savepoint_depth: 1,
        commit: (1, 2),
    };

    /// Long transactions that keep a snapshot while the other commands
    /// write.
    const READ: Self = Self {
        statements: Profile {
            insert: 0,
            update: 0,
            delete: 0,
            read: 1,
            ..Profile::MIXED
        },
        more_steps: (7, 8),
        open_savepoint: 0,
        close_savepoint: 0,
        savepoint_depth: 0,
        commit: (1, 2),
    };

    /// Transactions that conflict with each other. The driver controls the
    /// level of contention with the number of these commands that it runs at
    /// the same time.
    const HOT_ROWS: Self = Self {
        statements: Profile {
            insert: 2,
            update: 4,
            delete: 2,
            read: 1,
            key_space: Some(8),
            ..Profile::MIXED
        },
        commit: (3, 4),
        ..Self::MIXED
    };

    /// Values that do not fit on a page, so that the transactions allocate
    /// and release many pages.
    const LARGE_VALUES: Self = Self {
        statements: Profile {
            insert: 4,
            update: 4,
            delete: 1,
            read: 1,
            large_values: true,
            ..Profile::MIXED
        },
        more_steps: (2, 3),
        ..Self::MIXED
    };

    const SAVEPOINTS: Self = Self {
        more_steps: (7, 8),
        open_savepoint: 3,
        close_savepoint: 3,
        savepoint_depth: 4,
        ..Self::MIXED
    };
}

#[derive(Clone, Copy)]
enum Step {
    Statement,
    OpenSavepoint,
    CloseSavepoint,
}

impl Command {
    /// The check after the faults, with the default limit for the end of
    /// the other sessions.
    pub(crate) const CHECK_AFTER_FAULTS: Self = Self::CheckAfterFaults {
        sessions_end_limit: SESSIONS_END_LIMIT_SECS,
    };

    /// Give a name to one run of the command. The name is in the SQL log of
    /// the server and in the liveness messages of the run.
    pub(crate) fn label(&self, rng: &mut CommandRng) -> String {
        if matches!(self, Command::Ping) {
            // A ping can run before the fuzzer starts the test, and it needs
            // no random number.
            return self.name().to_string();
        }
        format!("{}-{:016x}", self.name(), rng.random::<u64>())
    }

    /// Give the name of the command, which is also the name of its
    /// subcommand on the command line.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Command::Setup(_) => "setup",
            Command::Query => "query",
            Command::InteractiveTransaction => "interactive-transaction",
            Command::ReadTransaction => "read-transaction",
            Command::HotRows => "hot-rows",
            Command::LargeValues => "large-values",
            Command::Savepoints => "savepoints",
            Command::Checkpoint => "checkpoint",
            Command::IntegrityCheck => "integrity-check",
            Command::Fault => "fault",
            Command::LivenessCheck { .. } => "liveness-check",
            Command::Reopen => "reopen",
            Command::SqliteIntegrityCheck => "sqlite-integrity-check",
            Command::SwitchJournalMode => "switch-journal-mode",
            Command::CrashServer { .. } => "crash-server",
            Command::CheckAfterFaults { .. } => "check-after-faults",
            Command::Ping => "ping",
        }
    }
}

/// Run a test command to its end. `label` is the name of this run.
pub(crate) async fn run(
    command: &Command,
    session: &mut Session,
    rng: &mut CommandRng,
    label: &str,
) -> Result<(), Stop> {
    match command {
        Command::Setup(opts) => setup(session, rng, opts, None).await,
        Command::Query => {
            let workload = start(session, rng).await?;
            for _ in 0..rng.random_range(1..=MAX_QUERIES) {
                run_statement(session, rng, &workload.schema, &Profile::MIXED).await?;
            }
            Ok(())
        }
        Command::InteractiveTransaction => {
            run_transactions(session, rng, &TransactionProfile::MIXED, label).await
        }
        Command::ReadTransaction => {
            run_transactions(session, rng, &TransactionProfile::READ, label).await
        }
        Command::HotRows => {
            run_transactions(session, rng, &TransactionProfile::HOT_ROWS, label).await
        }
        Command::LargeValues => {
            run_transactions(session, rng, &TransactionProfile::LARGE_VALUES, label).await
        }
        Command::Savepoints => {
            run_transactions(session, rng, &TransactionProfile::SAVEPOINTS, label).await
        }
        Command::Checkpoint => {
            let workload = start(session, rng).await?;
            checkpoint::run(session, rng, workload.tx_mode).await
        }
        Command::IntegrityCheck => {
            start(session, rng).await?;
            integrity_check(session).await
        }
        Command::Fault => {
            let kinds = [
                FaultKind::ShortWrite,
                FaultKind::NoSpace,
                FaultKind::IoError,
            ];
            let kind = *rng.choose(&kinds);
            let count = rng.random_range(1..=MAX_FAULTS);
            session.arm_faults(kind, count, rng.random()).await
        }
        Command::LivenessCheck { stop_faults } => {
            let limits = (LONG_STATEMENT_MARGIN, STATEMENT_END_LIMIT);
            liveness_check(session, stop_faults.as_deref(), limits).await
        }
        Command::Reopen => reopen(session).await,
        Command::SqliteIntegrityCheck => {
            // The faults of Antithesis are active while this command runs,
            // so an error that a fault can cause only skips the check.
            if let Err(error) = sqlite_integrity_check(session).await? {
                tracing::info!(message = error.message, "no SQLite integrity check");
            }
            Ok(())
        }
        Command::SwitchJournalMode => switch_journal_mode(session).await,
        Command::CrashServer { one_in, min_uptime } => {
            if rng.random_ratio(1, *one_in) {
                session.crash_server(*min_uptime).await?;
            }
            Ok(())
        }
        Command::CheckAfterFaults { sessions_end_limit } => {
            let sessions_end_limit = Duration::from_secs(*sessions_end_limit);
            check_after_faults(session, label, sessions_end_limit).await
        }
        Command::Ping => session.describe().await.map(|_| ()),
    }
}

/// Create the database of a timeline. With `reference`, the database file
/// has these tables before the setup.
pub(crate) async fn setup(
    session: &mut Session,
    rng: &mut CommandRng,
    opts: &WorkloadOpts,
    reference: Option<Vec<Table>>,
) -> Result<(), Stop> {
    // The pattern names each option, so that a new option does not compile
    // until this function uses it.
    let &WorkloadOpts {
        fts,
        triggers,
        tx_mode,
        ref vfs,
        tables,
        busy_timeout,
    } = opts;
    if let Some(current) = session.describe().await? {
        // A setup that runs again changes only the journal mode and the IO
        // backend. If it asks for a different schema or busy timeout, it
        // must not look like a setup that did what its options say.
        let (current_fts, current_tables) = match &*current.schema {
            Schema::Tables(tables) => (false, tables.len()),
            Schema::Fts { tables } => (true, *tables),
        };
        if fts != current_fts
            || tables.is_some_and(|wanted| wanted != current_tables)
            || busy_timeout != current.busy_timeout_ms
            || (triggers && !fts) != current.triggers
        {
            return Err(Stop::Refused(format!(
                "its database has a different workload: fts={current_fts}, {current_tables} tables, a busy timeout of {} ms, triggers={}",
                current.busy_timeout_ms, current.triggers
            )));
        }
        if current.tx_mode == tx_mode && current.vfs == *vfs {
            return Ok(());
        }
        let changed = session.switch_mode(tx_mode, vfs.clone()).await?;
        return setup_result(changed);
    }
    let from_reference = reference.is_some();
    // An FTS table and a table of a reference database get no trigger.
    let triggers = triggers && !fts && !from_reference;
    let schema = if fts {
        Schema::Fts {
            tables: tables.unwrap_or(1),
        }
    } else {
        Schema::Tables(reference.unwrap_or_else(|| schema::random_tables(rng, tables)))
    };
    let mut ddl =
        match &schema {
            Schema::Tables(tables) => {
                let mut ddl = schema::ddl(tables);
                if triggers {
                    ddl.extend(tables.iter().map(|table| {
                        CreateTrigger::for_table(&mut **rng, &table.name).to_string()
                    }));
                }
                ddl
            }
            Schema::Fts { tables } => fts::schema(*tables),
        };
    ddl.push(schema::CREATE_LIVENESS_TABLE.to_string());
    let setup = Setup {
        workload: Workload {
            tx_mode,
            vfs: vfs.clone(),
            schema: Arc::new(schema),
            busy_timeout_ms: busy_timeout,
            triggers,
        },
        // The page size can only change while the database is empty.
        page_size: (!from_reference).then(|| *rng.choose(&[512, 1024, 4096, 65536])),
        ddl,
    };
    let created = session.setup(setup).await?;
    setup_result(created)
}

fn setup_result(result: Result<(), SqlError>) -> Result<(), Stop> {
    match result {
        Ok(()) => Ok(()),
        Err(SqlError {
            kind: ErrorKind::Storage,
            message,
        }) => Err(Stop::Storage(message)),
        Err(error) => {
            turso_macros::turso_assert_unreachable!("the setup of the database failed", { "error": error })
        }
    }
}

/// Make sure that each statement of the server ends, in the middle of a
/// timeline. A fault can make a statement slow, so only a statement that
/// continues to run while the faults are stopped is a statement that does
/// not end. A time without faults tests less, so the command stops the
/// faults only if a statement runs for a long time. `limits` has that time,
/// and the time in which the statement must end after the faults stop.
///
/// The requests of this command do not wait for the lock of the database,
/// because a request that does not end can hold that lock.
async fn liveness_check(
    session: &mut Session,
    stop_faults: Option<&Path>,
    (margin, limit): (Duration, Duration),
) -> Result<(), Stop> {
    // Antithesis gives the command that stops the faults to each container.
    // This check is before the look, so that each run of the command shows
    // a container that does not have it.
    #[cfg(antithesis)]
    if stop_faults.is_none() {
        turso_macros::turso_assert_unreachable!(
            "a test command does not have the command that stops the faults"
        );
    }
    let long = session.long_statements(margin).await?;
    if long.is_empty() {
        return Ok(());
    }
    tracing::info!(statements = ?long, "statements run for a long time");
    session.stop_faults().await?;
    if !faults_stopped(stop_faults) {
        // The faults continue, and a fault can be the cause of the long
        // time.
        return Ok(());
    }
    session.long_statements_end(margin, limit).await
}

/// Stop the faults of Antithesis for `QUIET_TIME` with its command
/// `stop_faults`. Give false if the faults can continue.
fn faults_stopped(stop_faults: Option<&Path>) -> bool {
    let Some(stop_faults) = stop_faults else {
        // Only Antithesis injects faults, and a command has this value
        // there.
        return true;
    };
    let seconds = QUIET_TIME.as_secs().to_string();
    match std::process::Command::new(stop_faults)
        .arg(seconds)
        .status()
    {
        Ok(status) if status.success() => true,
        result => {
            let command = stop_faults.display();
            eprintln!("the command {command} did not stop the faults: {result:?}");
            false
        }
    }
}

async fn reopen(session: &mut Session) -> Result<(), Stop> {
    match session.reopen().await? {
        Ok(()) => {}
        Err(SqlError {
            kind: ErrorKind::Busy | ErrorKind::Storage,
            message,
        }) => tracing::info!(message, "the database did not open again"),
        Err(error) => {
            turso_macros::turso_assert_unreachable!("the database does not open again after a close", { "error": error });
        }
    }
    Ok(())
}

/// Change the journal mode of the database to the other mode, as an
/// application can do while it runs. The faults are active while this
/// command runs, so an error that a fault can cause is not a failure.
async fn switch_journal_mode(session: &mut Session) -> Result<(), Stop> {
    let workload = session.describe().await?.ok_or(Stop::NotSetUp)?;
    let tx_mode = match workload.tx_mode {
        TxMode::SQLite => TxMode::Concurrent,
        TxMode::Concurrent => TxMode::SQLite,
    };
    match session.switch_mode(tx_mode, workload.vfs).await? {
        Ok(()) => {}
        Err(SqlError {
            kind: ErrorKind::Busy | ErrorKind::Storage,
            message,
        }) => tracing::info!(message, "the database did not open in its new journal mode"),
        Err(error) => {
            turso_macros::turso_assert_unreachable!("the journal mode of the database does not change", { "error": error });
        }
    }
    Ok(())
}

/// Make sure that the database works and has no damage. The driver stops the
/// faults and the other commands before it runs this check.
async fn check_after_faults(
    session: &mut Session,
    label: &str,
    sessions_end_limit: Duration,
) -> Result<(), Stop> {
    // The server ends the sessions of the commands that the driver stopped.
    // A session that stays has a statement that does not end. This step is
    // first, because such a statement can hold a lock that each other step
    // of the check waits for.
    session.other_sessions_end(sessions_end_limit).await?;
    // The driver stopped its faults. The fault library of the server is a
    // part of this test, so the command stops its faults.
    session.stop_faults().await?;
    let Some(workload) = session.describe().await? else {
        // A timeline without a database tests nothing. Its check must not
        // look like a check that found no problem.
        turso_macros::turso_assert_unreachable!("the check after the faults found no database");
    };
    let id = format!("{label}-liveness");
    events::transaction_started(&id, schema::LIVENESS_WRITE);
    let written = run_until_ok(session, schema::LIVENESS_WRITE, None).await;
    // The command runs again if the server stops during the check, and it
    // then starts the message again. Thus each start has its end.
    let outcome = if written.is_ok() {
        "committed"
    } else {
        "interrupted"
    };
    events::transaction_finished(&id, outcome);
    written?;
    let check = Check::Integrity { after_faults: true };
    run_until_ok(session, INTEGRITY_CHECK, Some(check)).await?;
    let queries: Vec<CheckQuery> = match &*workload.schema {
        Schema::Tables(tables) => tables
            .iter()
            .flat_map(|table| {
                let unique = sql::unique_columns(table).into_iter();
                unique.map(move |column| sql::unique_check(table, column))
            })
            .collect(),
        Schema::Fts { tables } => (0..*tables)
            .flat_map(|table| {
                fts::TOKENS
                    .iter()
                    .map(move |token| fts::check(table, token))
            })
            .collect(),
    };
    for query in queries {
        run_until_ok(session, &query.sql, Some(query.check)).await?;
    }
    if workload.tx_mode == TxMode::Concurrent {
        // SQLite cannot read the MVCC mode. No command runs after this
        // check, so the check changes the database of the test, and not
        // only a copy. Thus `sqlite3` can read the file after the run.
        let mut tries = 0;
        while let Err(error) = session
            .switch_mode(TxMode::SQLite, workload.vfs.clone())
            .await?
        {
            if !pause_for_next_try(&mut tries).await {
                turso_macros::turso_assert_unreachable!("the database does not change to the WAL mode after the faults stopped", { "error": error });
            }
        }
    }
    let mut tries = 0;
    while let Err(error) = sqlite_integrity_check(session).await? {
        if !pause_for_next_try(&mut tries).await {
            turso_macros::turso_assert_unreachable!("SQLite cannot check the database after the faults stopped", { "error": error });
        }
    }
    Ok(())
}

/// Run a statement until it completes. With `check`, the server examines
/// its rows.
async fn run_until_ok(session: &mut Session, sql: &str, check: Option<Check>) -> Result<(), Stop> {
    let mut tries = 0;
    loop {
        let result = match &check {
            Some(check) => session.check(sql, check.clone()).await,
            None => session.execute(sql).await,
        };
        let error = match result {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => error.to_string(),
            Err(Stop::SessionReset) => Stop::SessionReset.to_string(),
            Err(stop) => return Err(stop),
        };
        if !pause_for_next_try(&mut tries).await {
            turso_macros::turso_assert_unreachable!("a statement does not complete after the faults stopped", { "sql": sql, "error": error });
        }
    }
}

/// Count a try of a step of the check after the faults that did not
/// complete. If the step has tries left, pause and give true. After the
/// faults stop, the server and the database can need a moment before a step
/// completes.
async fn pause_for_next_try(tries: &mut usize) -> bool {
    *tries += 1;
    if *tries == CHECK_TRIES {
        return false;
    }
    turso_stress_server::future::sleep(CHECK_PAUSE).await;
    true
}

/// Run the integrity check of SQLite. The server examines the result, and
/// the command stops if the database has damage. Lock contention and IO
/// errors stop the check before it has a result, and the caller gets such an
/// error.
async fn sqlite_integrity_check(session: &mut Session) -> Result<Result<(), SqlError>, Stop> {
    match session.sqlite_integrity_check().await? {
        Ok(SqliteCheck::Passed) => {}
        Ok(SqliteCheck::Skipped(cause)) => tracing::info!(cause, "no SQLite integrity check"),
        Err(
            error @ SqlError {
                kind: ErrorKind::Busy | ErrorKind::Storage,
                ..
            },
        ) => return Ok(Err(error)),
        Err(error) => {
            turso_macros::turso_assert_unreachable!("SQLite cannot check the database", { "error": error });
        }
    }
    Ok(Ok(()))
}

async fn run_transactions(
    session: &mut Session,
    rng: &mut CommandRng,
    profile: &TransactionProfile,
    label: &str,
) -> Result<(), Stop> {
    let workload = start(session, rng).await?;
    for number in 0..rng.random_range(1..=MAX_TRANSACTIONS) {
        let begin = match workload.tx_mode {
            TxMode::SQLite => *rng.choose_weighted(&[("BEGIN", 3), ("BEGIN IMMEDIATE", 1)]),
            TxMode::Concurrent => "BEGIN CONCURRENT",
        };
        let id = format!("{label}-{number}");
        events::transaction_started(&id, begin);
        let outcome = run_transaction(session, rng, &workload, profile, begin).await;
        events::transaction_finished(&id, outcome.as_ref().copied().unwrap_or("interrupted"));
        outcome?;
        if session.in_transaction() {
            // The rollback failed, so a new transaction cannot start.
            break;
        }
    }
    Ok(())
}

/// Get the workload of the database, select the connection of the session,
/// and give that connection a random cache size and checkpoint threshold.
/// Small values make cache spills and checkpoints happen far more often than
/// the defaults would.
async fn start(session: &mut Session, rng: &mut CommandRng) -> Result<Workload, Stop> {
    let workload = session.describe().await?.ok_or(Stop::NotSetUp)?;
    if rng.random_ratio(KEPT_CONNECTION.0, KEPT_CONNECTION.1) {
        session.kept_connection(rng.random()).await?;
    }
    let cache_size = rng.choose(&[10, 100, 1000, -2000]);
    let _ = session
        .execute(&format!("PRAGMA cache_size = {cache_size}"))
        .await?;
    let sql = match workload.tx_mode {
        TxMode::SQLite => {
            let frames = rng.choose(&[0, 10, 100, 1000]);
            format!("PRAGMA wal_autocheckpoint = {frames}")
        }
        TxMode::Concurrent => {
            let bytes = rng.choose(&[0, 4096, 65536, 4_120_000]);
            format!("PRAGMA mvcc_checkpoint_threshold = {bytes}")
        }
    };
    let _ = session.execute(&sql).await?;
    Ok(workload)
}

/// Run one transaction, and say how it ended.
async fn run_transaction(
    session: &mut Session,
    rng: &mut CommandRng,
    workload: &Workload,
    profile: &TransactionProfile,
    begin: &str,
) -> Result<&'static str, Stop> {
    if session.execute(begin).await?.is_err() {
        return Ok("not_started");
    }
    let mut savepoints: Vec<String> = Vec::new();
    while session.in_transaction() && rng.random_ratio(profile.more_steps.0, profile.more_steps.1) {
        let open_savepoint = if savepoints.len() < profile.savepoint_depth {
            profile.open_savepoint
        } else {
            0
        };
        let close_savepoint = if savepoints.is_empty() {
            0
        } else {
            profile.close_savepoint
        };
        let step = *rng.choose_weighted(&[
            (Step::Statement, STATEMENT_WEIGHT),
            (Step::OpenSavepoint, open_savepoint),
            (Step::CloseSavepoint, close_savepoint),
        ]);
        match step {
            Step::Statement => {
                run_statement(session, rng, &workload.schema, &profile.statements).await?;
            }
            Step::OpenSavepoint => {
                let name = format!("sp_{}", rng.random_range(0..100));
                let _ = session.execute(&format!("SAVEPOINT {name}")).await?;
                savepoints.push(name);
            }
            Step::CloseSavepoint => {
                let name = savepoints
                    .pop()
                    .expect("the step has no weight without an open savepoint");
                // 50% ROLLBACK TO (partial undo), 50% RELEASE (keep changes).
                if rng.random_ratio(1, 2) {
                    let _ = session.execute(&format!("ROLLBACK TO {name}")).await?;
                }
                let _ = session.execute(&format!("RELEASE {name}")).await?;
            }
        }
    }
    if !session.in_transaction() {
        // An error of a statement ended the transaction.
        return Ok("aborted");
    }
    if rng.random_ratio(profile.commit.0, profile.commit.1) {
        if session.execute("COMMIT").await?.is_ok() {
            return Ok("committed");
        }
        end_transaction(session).await?;
        Ok("commit_failed")
    } else {
        end_transaction(session).await?;
        Ok("rolled_back")
    }
}

/// Run one random statement. The error of a statement does not matter
/// here: the server fails the run on an error that shows an engine bug.
async fn run_statement(
    session: &mut Session,
    rng: &mut CommandRng,
    schema: &Schema,
    profile: &Profile,
) -> Result<(), Stop> {
    let _ = match sql::random_statement(rng, schema, profile) {
        Statement::Plain(sql) => session.execute(&sql).await?,
        Statement::Check(query) => session.check(&query.sql, query.check).await?,
    };
    Ok(())
}

/// Run the integrity check of Turso while the other commands run.
async fn integrity_check(session: &mut Session) -> Result<(), Stop> {
    let check = Check::Integrity {
        after_faults: false,
    };
    match session.check(INTEGRITY_CHECK, check).await? {
        Ok(()) => {}
        Err(SqlError {
            kind: ErrorKind::Busy | ErrorKind::Storage,
            message,
        }) => {
            tracing::info!(message, "no integrity check");
            end_transaction(session).await?;
        }
        Err(error) => {
            turso_macros::turso_assert_unreachable!("Error performing integrity check", { "error": error });
        }
    }
    Ok(())
}

async fn end_transaction(session: &mut Session) -> Result<(), Stop> {
    if session.in_transaction() {
        let _ = session.execute("ROLLBACK").await?;
    }
    Ok(())
}

#[cfg(all(test, not(shuttle), not(antithesis)))]
mod tests {
    use turso::Value;
    use turso_stress_server::sync::Arc;

    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use super::{liveness_check, run, setup, Command, QUIET_TIME};
    use crate::opts::WorkloadOpts;
    use crate::protocol::{Schema, TxMode};
    use crate::rng::CommandRng;
    use crate::server::Server;
    use crate::session::{Session, Stop};

    #[tokio::test]
    async fn the_commands_of_the_workload_use_kept_connections_and_new_connections() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let mut rng = CommandRng::new(7);
        let server = server_with_database(&db_file, TxMode::SQLite, &mut rng).await;

        let commands = 40;
        for _ in 0..commands {
            run_to_end(&server, &Command::Query, &mut rng).await;
        }

        let sql_log = std::fs::read_to_string(format!("{db_file}.sql")).unwrap();
        let kept = sql_log
            .matches("-- continue with a kept connection")
            .count();
        // A command that continues with a kept connection sees the state
        // that an earlier command left in it. A command that gets a new
        // connection makes the server open one while the workload runs.
        assert!(kept > commands / 2, "{kept} of {commands} commands");
        assert!(kept < commands - 1, "{kept} of {commands} commands");
    }

    #[tokio::test]
    async fn the_switch_command_changes_the_journal_mode_to_the_other_mode() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let mut rng = CommandRng::new(7);
        let server = server_with_database(&db_file, TxMode::SQLite, &mut rng).await;

        for (tx_mode, journal_mode) in [(TxMode::Concurrent, "mvcc"), (TxMode::SQLite, "wal")] {
            let lines_before = sql_log_lines(&db_file).len();

            run_to_end(&server, &Command::SwitchJournalMode, &mut rng).await;

            let mut session = Session::local(&server, "describe");
            let workload = session.describe().await.unwrap().unwrap();
            assert_eq!(workload.tx_mode, tx_mode);
            session.close().await;
            let reader = server.open_session("reader");
            assert_eq!(
                server.query(reader, "PRAGMA journal_mode").await,
                Ok(vec![vec![Value::Text(journal_mode.to_string())]])
            );
            server.close_session(reader).await;
            // The commands of the workload continue in the new mode.
            for _ in 0..8 {
                run_to_end(&server, &Command::ReadTransaction, &mut rng).await;
            }
            let lines = sql_log_lines(&db_file);
            let begins: Vec<&String> = lines[lines_before..]
                .iter()
                .filter(|line| line.starts_with("BEGIN"))
                .collect();
            assert!(!begins.is_empty());
            let concurrent = tx_mode == TxMode::Concurrent;
            assert!(
                begins
                    .iter()
                    .all(|line| line.starts_with("BEGIN CONCURRENT;") == concurrent),
                "{journal_mode}: {begins:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_check_after_the_faults_leaves_a_database_that_sqlite_can_read() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let mut rng = CommandRng::new(7);
        let server = server_with_database(&db_file, TxMode::Concurrent, &mut rng).await;

        run_to_end(&server, &Command::CHECK_AFTER_FAULTS, &mut rng).await;

        // The check closed the database for SQLite, and no statement opened
        // it again. Thus SQLite is the only reader of the files.
        let sqlite = rusqlite::Connection::open(&db_file).unwrap();
        let writes: i64 = sqlite
            .query_row("SELECT count(*) FROM stress_liveness", [], |row| row.get(0))
            .unwrap();
        // The row is the write of the check.
        assert_eq!(writes, 1);
        let journal_mode: String = sqlite
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        assert_eq!(journal_mode, "wal");
    }

    /// Make a server in this process, and the database of a workload that
    /// has one table.
    async fn server_with_database(
        db_file: &str,
        tx_mode: TxMode,
        rng: &mut CommandRng,
    ) -> Arc<Server> {
        let server = Server::new(db_file.to_string(), false).unwrap();
        let opts = WorkloadOpts {
            fts: false,
            triggers: false,
            tx_mode,
            vfs: None,
            tables: Some(1),
            busy_timeout: 5000,
        };
        let mut session = Session::local(&server, "setup");
        setup(&mut session, rng, &opts, None).await.unwrap();
        session.close().await;
        server
    }

    #[tokio::test]
    async fn a_second_setup_with_a_different_workload_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let mut rng = CommandRng::new(7);
        let server = server_with_database(&db_file, TxMode::SQLite, &mut rng).await;
        let same = WorkloadOpts {
            fts: false,
            triggers: false,
            tx_mode: TxMode::SQLite,
            vfs: None,
            tables: Some(1),
            busy_timeout: 5000,
        };
        let mut session = Session::local(&server, "setup");

        // Options that give no number of tables agree with each number.
        for agrees in [
            same.clone(),
            WorkloadOpts {
                tables: None,
                ..same.clone()
            },
        ] {
            setup(&mut session, &mut rng, &agrees, None).await.unwrap();
        }
        for different in [
            WorkloadOpts {
                fts: true,
                ..same.clone()
            },
            WorkloadOpts {
                tables: Some(3),
                ..same.clone()
            },
            WorkloadOpts {
                busy_timeout: 123,
                ..same.clone()
            },
            WorkloadOpts {
                triggers: true,
                ..same.clone()
            },
        ] {
            let stop = setup(&mut session, &mut rng, &different, None)
                .await
                .unwrap_err();
            assert!(matches!(stop, Stop::Refused(_)), "{stop}");
            assert!(stop.is_failure());
        }

        let workload = session.describe().await.unwrap().unwrap();
        session.close().await;
        assert!(matches!(&*workload.schema, Schema::Tables(tables) if tables.len() == 1));
        assert_eq!(workload.busy_timeout_ms, 5000);
    }

    #[tokio::test]
    async fn the_check_after_the_faults_compares_each_unique_column_with_its_table() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let mut rng = CommandRng::new(7);
        let server = server_with_database(&db_file, TxMode::SQLite, &mut rng).await;
        let mut session = Session::local(&server, "describe");
        let workload = session.describe().await.unwrap().unwrap();
        session.close().await;
        let Schema::Tables(tables) = &*workload.schema else {
            panic!("the schema is {:?}", workload.schema);
        };
        let expected: Vec<String> = tables
            .iter()
            .flat_map(|table| {
                let unique = crate::sql::unique_columns(table).into_iter();
                unique.map(move |column| crate::sql::unique_check(table, column).sql)
            })
            .collect();
        assert!(!expected.is_empty());
        let lines_before = sql_log_lines(&db_file).len();

        run_to_end(&server, &Command::CHECK_AFTER_FAULTS, &mut rng).await;

        let lines = sql_log_lines(&db_file);
        let checks: Vec<&String> = lines[lines_before..]
            .iter()
            .filter(|line| line.contains("count(DISTINCT "))
            .collect();
        assert_eq!(checks.len(), expected.len(), "{checks:?}");
        for (line, sql) in checks.iter().zip(&expected) {
            assert!(line.starts_with(&format!("{sql}; -- ")), "{line}");
            // The table is empty, and its index is empty.
            let row = "OK [[Integer(0), Integer(0), Integer(0), Integer(0)]]";
            assert!(line.ends_with(row), "{line}");
        }
    }

    #[tokio::test]
    async fn the_check_after_the_faults_fails_while_a_different_session_stays() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let mut rng = CommandRng::new(7);
        let server = server_with_database(&db_file, TxMode::SQLite, &mut rng).await;
        // The driver stopped the command of this session, and the session
        // does not end.
        let stays = Session::local(&server, "stays");
        let lines_before = sql_log_lines(&db_file).len();
        let no_wait = Command::CheckAfterFaults {
            sessions_end_limit: 0,
        };
        let mut session = Session::local(&server, "check");

        let stop = run(&no_wait, &mut session, &mut rng, "check")
            .await
            .unwrap_err();

        let Stop::CheckFailed(cause) = stop else {
            panic!("the check stopped with {stop:?}");
        };
        let sessions = "1 of the sessions of the stopped commands did not end in 0ns: 1:stays";
        assert_eq!(cause, sessions);
        // The check ran no statement. Its only line in the log is the
        // failure.
        let lines = sql_log_lines(&db_file);
        let [failure] = &lines[lines_before..] else {
            panic!("the log has {:?}", &lines[lines_before..]);
        };
        assert!(failure.starts_with("-- the server found a failure; "));
        session.close().await;

        stays.close().await;
        run_to_end(&server, &no_wait, &mut rng).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_liveness_check_stops_the_faults_only_for_a_statement_that_runs_for_a_long_time() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        // The liveness check needs no database.
        let server = Server::new(db_file, false).unwrap();
        let calls = dir.path().join("calls");
        let stop_faults = script(
            dir.path(),
            "stop",
            &format!("echo $1 >> {}", calls.display()),
        );
        let limits = (Duration::from_millis(300), Duration::from_millis(100));
        let mut session = Session::local(&server, "check");

        // A statement that started a short time ago is not a reason to
        // stop the faults.
        let old = server.start_statement("7:old", "SELECT 1");
        liveness_check(&mut session, Some(&stop_faults), limits)
            .await
            .unwrap();
        assert!(!calls.exists());

        tokio::time::sleep(Duration::from_millis(600)).await;
        let stop = liveness_check(&mut session, Some(&stop_faults), limits)
            .await
            .unwrap_err();
        let Stop::CheckFailed(cause) = stop else {
            panic!("the check stopped with {stop:?}");
        };
        let statement = "1 statements did not end in 100ms while the faults were stopped: \
                         SELECT 1; -- [session:7:old] started after #1";
        assert_eq!(cause, statement);
        // The command stopped the faults one time, before the wait.
        let quiet = format!("{}\n", QUIET_TIME.as_secs());
        assert_eq!(std::fs::read_to_string(&calls).unwrap(), quiet);

        // If the faults continue, a fault can be the cause of the long
        // time, so the command does not examine the statement.
        let failing = script(dir.path(), "failing", "exit 1");
        liveness_check(&mut session, Some(&failing), limits)
            .await
            .unwrap();

        // Without Antithesis, no fault is there to stop.
        let stop = liveness_check(&mut session, None, limits)
            .await
            .unwrap_err();
        assert!(matches!(stop, Stop::CheckFailed(_)), "{stop:?}");

        drop(old);
        liveness_check(&mut session, None, limits).await.unwrap();
        session.close().await;
    }

    /// Make a shell script in `dir`, and give its path.
    #[cfg(unix)]
    fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    /// Run a command to its end in a new session with the server.
    async fn run_to_end(server: &Arc<Server>, command: &Command, rng: &mut CommandRng) {
        let label = command.label(rng);
        let mut session = Session::local(server, &label);
        run(command, &mut session, rng, &label).await.unwrap();
        session.close().await;
    }

    fn sql_log_lines(db_file: &str) -> Vec<String> {
        let sql_log = std::fs::read_to_string(format!("{db_file}.sql")).unwrap();
        sql_log.lines().map(str::to_string).collect()
    }
}
