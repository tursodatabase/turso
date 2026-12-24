//! The test commands.
//!
//! A test command is one unit of work that a driver starts. The driver is the
//! Antithesis test composer, which runs the scripts of the test template, or
//! the scheduler of the local mode. A command talks to the server through a
//! [`Session`], so the same code runs with the two drivers.

use std::sync::Arc;
use std::time::Duration;

use rand::Rng;
use sql_generation::model::query::CreateTrigger;

use crate::checkpoint;
use crate::events;
use crate::fts;
use crate::opts::WorkloadOpts;
use crate::protocol::{
    Check, ErrorKind, Schema, Setup, SqlError, SqliteCheck, Table, TxMode, Workload,
};
use crate::rng::CommandRng;
use crate::schema;
use crate::session::{Session, Stop};
use crate::sql::{self, Profile, Statement};

/// The largest number of statements that a `query` command runs.
const MAX_QUERIES: u32 = 16;

/// The largest number of transactions that a transaction command runs.
const MAX_TRANSACTIONS: u32 = 8;

/// The weight of a transaction step that runs a statement. The weights of the
/// savepoint steps in [`TransactionProfile`] compare with this number.
const STATEMENT_WEIGHT: u32 = 6;

/// The number of times that the check after the faults tries each of its
/// steps.
const CHECK_TRIES: usize = 60;

/// The time between two tries of a step of the check after the faults.
const CHECK_PAUSE: Duration = Duration::from_millis(500);

const INTEGRITY_CHECK: &str = "PRAGMA integrity_check";

/// The check after the faults writes to this table, so that the write does
/// not depend on the tables of the workload.
const LIVENESS_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS stress_liveness (id INTEGER PRIMARY KEY, value INTEGER)";

const LIVENESS_WRITE: &str = "INSERT INTO stress_liveness (value) VALUES (1)";

#[derive(Debug, Clone, clap::Subcommand)]
pub(crate) enum Command {
    /// Create the database. If the server has a database, give it the
    /// transaction mode and the IO backend of the options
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
    /// Close the database and open it again, so that Turso recovers it. Do
    /// not run a different command at the same time
    Reopen,
    /// Run the integrity check of SQLite. Do not run a different command at
    /// the same time
    SqliteIntegrityCheck,
    /// Stop the server process without a close of the database, then run the
    /// integrity check of Turso
    CrashServer {
        /// The command stops the server in one run of this number of runs.
        /// In the other runs, it only does the integrity check
        #[clap(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        one_in: u32,
    },
    /// Make sure that the database works and has no damage. Run this command
    /// after the faults and the other commands stop
    EventuallyCheck,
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
            Command::Reopen => "reopen",
            Command::SqliteIntegrityCheck => "sqlite-integrity-check",
            Command::CrashServer { .. } => "crash-server",
            Command::EventuallyCheck => "eventually-check",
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
        Command::Reopen => reopen(session).await,
        Command::SqliteIntegrityCheck => {
            // The faults are active while this command runs, so an error
            // that a fault can cause only skips the check.
            if let Err(error) = sqlite_integrity_check(session).await? {
                tracing::info!(message = error.message, "no SQLite integrity check");
            }
            Ok(())
        }
        Command::CrashServer { one_in } => {
            if rng.random_ratio(1, *one_in) {
                session.crash_server().await?;
            }
            Ok(())
        }
        Command::EventuallyCheck => eventually_check(session, label).await,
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
    if let Some(current) = session.describe().await? {
        if current.tx_mode == opts.tx_mode && current.vfs == opts.vfs {
            return Ok(());
        }
        // A setup that runs again changes how the server opens the database.
        let changed = session.switch_mode(opts.tx_mode, opts.vfs.clone()).await?;
        return setup_result(changed);
    }
    let from_reference = reference.is_some();
    let schema = if opts.fts {
        Schema::Fts {
            tables: opts.tables.unwrap_or(1),
        }
    } else {
        Schema::Tables(reference.unwrap_or_else(|| schema::random_tables(rng, opts.tables)))
    };
    let mut ddl =
        match &schema {
            Schema::Tables(tables) => {
                let mut ddl = schema::ddl(tables);
                if opts.triggers && !from_reference {
                    ddl.extend(tables.iter().map(|table| {
                        CreateTrigger::for_table(&mut **rng, &table.name).to_string()
                    }));
                }
                ddl
            }
            Schema::Fts { tables } => fts::schema(*tables),
        };
    ddl.push(LIVENESS_TABLE.to_string());
    let setup = Setup {
        workload: Workload {
            tx_mode: opts.tx_mode,
            vfs: opts.vfs.clone(),
            schema: Arc::new(schema),
            busy_timeout_ms: opts.busy_timeout,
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

/// Make sure that the database works and has no damage. The driver stops the
/// faults and the other commands before it runs this check.
async fn eventually_check(session: &mut Session, label: &str) -> Result<(), Stop> {
    let Some(workload) = session.describe().await? else {
        // A timeline without a database tests nothing. Its check must not
        // look like a check that found no problem.
        turso_macros::turso_assert_unreachable!("the check after the faults found no database");
    };
    let id = format!("{label}-liveness");
    events::transaction_started(&id, LIVENESS_WRITE);
    run_until_ok(session, LIVENESS_WRITE, None).await?;
    events::transaction_finished(&id, "committed");
    let check = Check::Integrity { after_faults: true };
    run_until_ok(session, INTEGRITY_CHECK, Some(check)).await?;
    if let Schema::Fts { tables } = &*workload.schema {
        for table in 0..*tables {
            for token in fts::TOKENS {
                let check = fts_check(table, token);
                run_until_ok(session, &fts::check_sql(table, token), Some(check)).await?;
            }
        }
    }
    let mut tries = 1;
    while let Err(error) = sqlite_integrity_check(session).await? {
        if tries == CHECK_TRIES {
            turso_macros::turso_assert_unreachable!("SQLite cannot check the database after the faults stopped", { "error": error });
        }
        tries += 1;
        turso_stress::future::sleep(CHECK_PAUSE).await;
    }
    Ok(())
}

/// Run a statement until it completes. With `check`, the server examines
/// its rows. The server can need a moment to see that the commands that the
/// driver stopped are gone, and to release their locks.
async fn run_until_ok(session: &mut Session, sql: &str, check: Option<Check>) -> Result<(), Stop> {
    let mut last_error = String::new();
    for _ in 0..CHECK_TRIES {
        let result = match &check {
            Some(check) => session.check(sql, check.clone()).await,
            None => session.execute(sql).await,
        };
        match result {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => last_error = error.to_string(),
            Err(Stop::SessionReset) => last_error = Stop::SessionReset.to_string(),
            Err(stop) => return Err(stop),
        }
        turso_stress::future::sleep(CHECK_PAUSE).await;
    }
    turso_macros::turso_assert_unreachable!("a statement does not complete after the faults stopped", { "sql": sql, "error": last_error })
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

/// Get the workload of the database, and give the connection of the session
/// a random cache size and checkpoint threshold. Small values make cache
/// spills and checkpoints happen far more often than the defaults would.
async fn start(session: &mut Session, rng: &mut CommandRng) -> Result<Workload, Stop> {
    let workload = session.describe().await?.ok_or(Stop::NotSetUp)?;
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
        Statement::FtsCheck { table, token } => {
            let check = fts_check(table, token);
            session.check(&fts::check_sql(table, token), check).await?
        }
    };
    Ok(())
}

fn fts_check(table: usize, token: &str) -> Check {
    Check::Fts {
        table,
        token: token.to_string(),
    }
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
