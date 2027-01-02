//! Transactions that write the main database and an attached database, both in
//! the MVCC journal mode. A COMMIT that fails because of another transaction
//! changes neither database, and an attached database has the same locks and
//! checks as the main one.

use super::checkpoint::{FixedFailureInjector, FixedYieldInjector};
use super::test_db::MvccTestDbNoConn;
use crate::common::rng_from_time_or_env;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use turso_core::io::PlatformIO;
use turso_core::mvcc::database::checkpoint::CheckpointYieldPoint;
use turso_core::mvcc::database::{CommitYieldPoint, MultiDatabaseCommitPoint};
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::{Connection, DatabaseOpts, LimboError, Statement, StepResult};

fn open_database(passive_checkpoint: bool) -> MvccTestDbNoConn {
    MvccTestDbNoConn::new_with_random_db_with_opts(
        DatabaseOpts::new()
            .with_attach(true)
            .with_experimental_mvcc_passive_checkpoint(passive_checkpoint),
    )
}

/// A connection to `main` with `attached` as `x`, and foreign keys on.
fn connect(main: &MvccTestDbNoConn, attached: &MvccTestDbNoConn) -> Arc<Connection> {
    let conn = main.connect();
    conn.execute(format!("ATTACH '{}' AS x", attached.path()))
        .unwrap();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn
}

/// Table `m` in the main database, and parent `p` with row 2 and its child
/// table `c` in the attached database.
fn main_and_attached() -> (MvccTestDbNoConn, MvccTestDbNoConn) {
    let databases = (open_database(false), open_database(false));
    create_tables(&databases.0, &databases.1);
    databases
}

fn create_tables(main: &MvccTestDbNoConn, attached: &MvccTestDbNoConn) {
    let conn = connect(main, attached);

    for sql in [
        "CREATE TABLE m(a INTEGER)",
        "CREATE TABLE x.p(id INTEGER PRIMARY KEY)",
        "CREATE TABLE x.c(pid INTEGER REFERENCES p(id))",
        "INSERT INTO x.p VALUES (2)",
    ] {
        conn.execute(sql).unwrap();
    }
}

fn execute_all(conn: &Arc<Connection>, statements: &[&str]) {
    for sql in statements {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn ints(conn: &Arc<Connection>, sql: &str) -> Vec<i64> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut values = Vec::new();
    stmt.run_with_row_callback(|row| {
        values.push(row.get_values().next().unwrap().as_int().unwrap());
        Ok(())
    })
    .unwrap();

    values
}

const NO_ROWS: [i64; 0] = [];
const ORPHANS: &str = "SELECT pid FROM x.c WHERE NOT EXISTS (SELECT 1 FROM x.p WHERE p.id = c.pid)";

fn is_conflict(error: &LimboError) -> bool {
    matches!(
        error,
        LimboError::WriteWriteConflict
            | LimboError::ReadWriteConflict { .. }
            | LimboError::SchemaConflict
            | LimboError::CommitDependencyAborted
    )
}

#[test]
fn conflict_in_an_attached_database_names_the_table_of_that_database() {
    let (main, attached) = main_and_attached();
    let conn = connect(&main, &attached);
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("INSERT INTO m VALUES (1)").unwrap();
    conn.execute("INSERT INTO x.c VALUES (2)").unwrap();
    connect(&main, &attached)
        .execute("DELETE FROM x.p WHERE id = 2")
        .unwrap();

    let error = conn.execute("COMMIT").unwrap_err();

    assert!(
        matches!(&error, LimboError::ReadWriteConflict { table: Some(table) } if table == "p"),
        "{error:?}"
    );
}

/// What this test checks: A COMMIT that fails because another transaction
/// changed the attached database leaves no row in the main database, for each
/// kind of conflict. Why this matters: COMMIT reports that the transaction
/// rolled back, so the application runs it again. Rows that stayed in the main
/// database would then be there twice.
#[test]
fn commit_that_conflicts_in_the_attached_database_changes_no_database() {
    for (conflict, write, other) in [
        (
            "foreign key",
            "REPLACE INTO x.p VALUES (2)",
            "INSERT INTO x.c VALUES (2)",
        ),
        (
            "same row",
            "INSERT INTO x.p VALUES (5)",
            "INSERT INTO x.p VALUES (5)",
        ),
        (
            "schema",
            "INSERT INTO x.p VALUES (5)",
            "CREATE TABLE x.other(a)",
        ),
    ] {
        let (main, attached) = main_and_attached();
        let conn = connect(&main, &attached);
        let other_conn = connect(&main, &attached);

        execute_all(
            &conn,
            &["BEGIN CONCURRENT", "INSERT INTO m VALUES (100)", write],
        );
        other_conn.execute(other).unwrap();
        let error = conn.execute("COMMIT").unwrap_err();

        assert!(is_conflict(&error), "{conflict}: {error:?}");
        assert!(conn.get_auto_commit(), "{conflict}");

        for reader in [&conn, &other_conn] {
            assert_eq!(ints(reader, "SELECT a FROM m"), NO_ROWS, "{conflict}");
        }

        execute_all(
            &conn,
            &[
                "BEGIN CONCURRENT",
                "INSERT INTO m VALUES (101)",
                "INSERT INTO x.p VALUES (9)",
                "COMMIT",
            ],
        );
        assert_eq!(ints(&other_conn, "SELECT a FROM m"), vec![101]);
        assert_eq!(
            ints(&other_conn, "SELECT id FROM x.p WHERE id = 9"),
            vec![9]
        );
    }
}

/// What this test checks: A transaction that only read the main database, and
/// that conflicts in the attached database, is rolled back, and the connection
/// can run the next transaction. Why this matters: The read-only commit of the
/// main database is done in the first stage, before the conflict shows.
#[test]
fn commit_that_only_read_main_conflicts_in_the_attached_database() {
    let (main, attached) = main_and_attached();
    let conn = connect(&main, &attached);
    let other = connect(&main, &attached);
    execute_all(&conn, &["BEGIN CONCURRENT"]);
    assert_eq!(ints(&conn, "SELECT a FROM m"), NO_ROWS);
    conn.execute("INSERT INTO x.p VALUES (5)").unwrap();
    other.execute("INSERT INTO x.p VALUES (5)").unwrap();

    let error = conn.execute("COMMIT").unwrap_err();
    assert!(is_conflict(&error), "{error:?}");
    assert!(conn.get_auto_commit());

    execute_all(
        &conn,
        &[
            "BEGIN CONCURRENT",
            "INSERT INTO m VALUES (101)",
            "INSERT INTO x.p VALUES (6)",
            "COMMIT",
        ],
    );
    assert_eq!(ints(&other, "SELECT a FROM m"), vec![101]);
    assert_eq!(ints(&other, "SELECT id FROM x.p"), vec![2, 5, 6]);
}

/// What this test checks: The rows of a COMMIT that failed in the attached
/// database are not in the log of the main database after a restart. Why this
/// matters: A log record that stays would bring the rows back at recovery.
#[test]
fn commit_that_conflicts_in_the_attached_database_leaves_nothing_after_a_restart() {
    let (mut main, attached) = main_and_attached();
    let conn = connect(&main, &attached);
    let other = connect(&main, &attached);
    execute_all(
        &conn,
        &[
            "BEGIN CONCURRENT",
            "INSERT INTO m VALUES (100)",
            "INSERT INTO x.p VALUES (5)",
        ],
    );
    other.execute("INSERT INTO x.p VALUES (5)").unwrap();
    conn.execute("COMMIT").unwrap_err();
    drop(conn);
    drop(other);

    main.restart();

    assert_eq!(ints(&main.connect(), "SELECT a FROM m"), NO_ROWS);
}

/// Steps `commit` until it returns something else than a yield or a wait for
/// IO.
fn finish(commit: &mut Statement) -> Result<StepResult, LimboError> {
    loop {
        match commit.step()? {
            StepResult::Yield => {}
            StepResult::IO => commit._io().step()?,
            result => return Ok(result),
        }
    }
}

/// What an application uses to interrupt a COMMIT.
#[derive(Debug, Clone, Copy)]
enum InterruptSource {
    /// The progress handler of the connection returns true.
    ProgressHandler,
    /// `Connection::interrupt`.
    Connection,
    /// `Statement::interrupt` of the COMMIT statement.
    Statement,
}

/// What this test checks: An interrupt stops a COMMIT before it writes a
/// database, and not after that. The COMMIT then succeeds in each database,
/// also in the temp database, which is not in the MVCC journal mode. Why this
/// matters: An interrupt between the writes of two databases would commit the
/// transaction in the main database only. An interrupt in the automatic
/// checkpoint would report a failure of a transaction that is committed.
#[test]
fn interrupt_does_not_split_a_commit_between_two_databases() {
    for (point, is_committed) in [
        (CommitYieldPoint::CommitValidation.point(), false),
        (CommitYieldPoint::LogRecordMarkedWritten.point(), true),
        (CheckpointYieldPoint::BeforePagerCommit.point(), true),
    ] {
        for other_table in ["x.p", "temp.t"] {
            for source in [
                InterruptSource::ProgressHandler,
                InterruptSource::Connection,
                InterruptSource::Statement,
            ] {
                let case = format!("{point:?}, {other_table}, {source:?}");
                let (main, attached) = main_and_attached();
                let conn = connect(&main, &attached);
                execute_all(
                    &conn,
                    &[
                        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY)",
                        "PRAGMA mvcc_checkpoint_threshold = 0",
                        "BEGIN CONCURRENT",
                        "INSERT INTO m VALUES (100)",
                        &format!("INSERT INTO {other_table} VALUES (5)"),
                    ],
                );
                let interrupts = Arc::new(AtomicBool::new(false));
                let handler_interrupts = interrupts.clone();
                conn.set_progress_handler(
                    1,
                    Some(Box::new(move || handler_interrupts.load(Ordering::SeqCst))),
                );
                conn.set_yield_injector(Some(FixedYieldInjector::new([point])));
                let mut commit = conn.prepare("COMMIT").unwrap();
                assert!(
                    matches!(commit.step().unwrap(), StepResult::Yield),
                    "{case}"
                );

                match source {
                    InterruptSource::ProgressHandler => interrupts.store(true, Ordering::SeqCst),
                    InterruptSource::Connection => conn.interrupt(),
                    InterruptSource::Statement => commit.interrupt(),
                }

                let result = finish(&mut commit).unwrap();
                drop(commit);
                conn.set_progress_handler(0, None);
                conn.set_yield_injector(None);

                if is_committed {
                    assert!(matches!(result, StepResult::Done), "{case}: {result:?}");
                } else {
                    assert!(
                        matches!(result, StepResult::Interrupt),
                        "{case}: {result:?}"
                    );
                }

                let rows = i64::from(is_committed);
                assert_eq!(ints(&conn, "SELECT count(*) FROM m"), vec![rows], "{case}");
                assert_eq!(
                    ints(
                        &conn,
                        &format!("SELECT count(*) FROM {other_table} WHERE id = 5")
                    ),
                    vec![rows],
                    "{case}"
                );
            }
        }
    }
}

/// What this test checks: After the log write of a database fails, only the
/// databases that COMMIT wrote before it have the transaction, and no lock and
/// no open transaction is left in any database. Why this matters: The docs name
/// an I/O error as the case in which COMMIT is not all or none. The databases
/// must still work after it.
#[test]
fn failed_log_write_releases_both_databases() {
    let opts = DatabaseOpts::new().with_attach(true);
    let io = Arc::new(QueuedIo::new_with_io(Arc::new(PlatformIO::new().unwrap())));
    let open = || MvccTestDbNoConn::new_with_random_db_and_io(io.clone(), opts);

    for fails_in_main in [true, false] {
        let case = format!("fails in main: {fails_in_main}");
        let (main, attached) = (open(), open());
        create_tables(&main, &attached);
        let conn = connect(&main, &attached);
        let other = connect(&main, &attached);
        execute_all(
            &conn,
            &[
                "BEGIN CONCURRENT",
                "INSERT INTO m VALUES (100)",
                "INSERT INTO x.p VALUES (5)",
            ],
        );
        let failing = if fails_in_main { &main } else { &attached };
        // Only the file name: on Windows, ATTACH changes the separators of the
        // path.
        let name = Path::new(failing.path()).file_name().unwrap();
        let log = format!("{}.db-log", name.to_str().unwrap());
        io.fault_after(log, QueuedIoOpKind::Pwrite, 0);
        conn.execute("COMMIT").unwrap_err();
        io.clear_fault();

        assert!(conn.get_auto_commit(), "{case}");
        let rows_of_m = if fails_in_main { vec![] } else { vec![100] };
        assert_eq!(ints(&other, "SELECT a FROM m"), rows_of_m, "{case}");
        assert_eq!(ints(&other, "SELECT id FROM x.p"), vec![2], "{case}");

        for (writer, value) in [(&other, 201), (&conn, 202)] {
            execute_all(
                writer,
                &[
                    "BEGIN",
                    &format!("INSERT INTO m VALUES ({value})"),
                    &format!("INSERT INTO x.p VALUES ({value})"),
                    "COMMIT",
                ],
            );
        }

        assert_eq!(
            ints(&other, "SELECT count(*) FROM m WHERE a > 200"),
            vec![2],
            "{case}"
        );
        assert_eq!(
            ints(&other, "SELECT count(*) FROM x.p WHERE id > 200"),
            vec![2],
            "{case}"
        );
    }
}

/// Yields once: at `point`, after the commits of `skip` databases passed it.
#[derive(Debug)]
struct YieldAtDatabase {
    /// Where to yield.
    point: YieldPoint,
    /// How many more databases pass `point` before the yield.
    skip: AtomicUsize,
}

impl YieldInjector for YieldAtDatabase {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        // A counter that wraps below 0 does not get back to 0.
        point == self.point && self.skip.fetch_sub(1, Ordering::SeqCst) == 0
    }
}

/// What this test checks: A COMMIT that is dropped at any point, in the main or
/// in the attached database, has written the databases that it reached and no
/// other one. It leaves no lock and no open transaction in any database.
/// Why this matters: The databases that the COMMIT did not reach are prepared.
/// A transaction that stays prepared makes each later writer wait or fail.
#[test]
fn dropped_commit_releases_both_databases() {
    // The databases that have the transaction when the COMMIT is dropped at the
    // point in database 0 and in database 1.
    for (point, written) in [
        (CommitYieldPoint::CommitValidation.point(), [0, 0]),
        (CommitYieldPoint::WaitForDependencies.point(), [0, 0]),
        (CommitYieldPoint::LogRecordPrepared.point(), [0, 0]),
        (CommitYieldPoint::LogRecordMarkedWritten.point(), [1, 2]),
        (CommitYieldPoint::BeforeFinishCommittedTx.point(), [1, 2]),
        (CheckpointYieldPoint::BeforePagerCommit.point(), [2, 2]),
    ] {
        for (skip, written) in written.into_iter().enumerate() {
            let case = format!("{point:?} of database {skip}");
            let (main, attached) = main_and_attached();
            let conn = connect(&main, &attached);
            let other = connect(&main, &attached);

            for db in [&main, &attached] {
                db.connect()
                    .execute("PRAGMA mvcc_checkpoint_threshold = 0")
                    .unwrap();
            }

            execute_all(
                &conn,
                &[
                    "BEGIN CONCURRENT",
                    "INSERT INTO m VALUES (100)",
                    "INSERT INTO x.p VALUES (5)",
                ],
            );
            conn.set_yield_injector(Some(Arc::new(YieldAtDatabase {
                point,
                skip: AtomicUsize::new(skip),
            })));
            let mut commit = conn.prepare("COMMIT").unwrap();
            assert!(
                matches!(commit.step().unwrap(), StepResult::Yield),
                "{case}"
            );
            drop(commit);

            assert!(conn.get_auto_commit(), "{case}");
            assert_eq!(
                ints(&other, "SELECT count(*) FROM m WHERE a = 100"),
                vec![i64::from(written >= 1)],
                "{case}"
            );
            assert_eq!(
                ints(&other, "SELECT count(*) FROM x.p WHERE id = 5"),
                vec![i64::from(written >= 2)],
                "{case}"
            );

            for (writer, value) in [(&other, 201), (&conn, 202)] {
                execute_all(
                    writer,
                    &[
                        "BEGIN",
                        &format!("INSERT INTO m VALUES ({value})"),
                        &format!("INSERT INTO x.p VALUES ({value})"),
                        "COMMIT",
                    ],
                );
            }

            for later_rows in [
                "SELECT a FROM m WHERE a > 200 ORDER BY a",
                "SELECT id FROM x.p WHERE id > 200 ORDER BY id",
            ] {
                assert_eq!(ints(&other, later_rows), vec![201, 202], "{case}");
            }
        }
    }
}

/// What this test checks: A transaction that changes the schema of the main
/// database and rows of the attached database does not fail a transaction that
/// uses only the attached database. Why this matters: Each database has its own
/// schema, so this is a needless failure.
#[test]
fn schema_change_of_main_does_not_conflict_in_the_attached_database() {
    let (main, attached) = main_and_attached();
    let ddl = connect(&main, &attached);
    let writer = connect(&main, &attached);
    execute_all(&writer, &["BEGIN CONCURRENT", "INSERT INTO x.p VALUES (8)"]);

    execute_all(
        &ddl,
        &[
            "BEGIN",
            "CREATE TABLE n(a)",
            "INSERT INTO x.p VALUES (7)",
            "COMMIT",
        ],
    );
    writer.execute("COMMIT").unwrap();

    assert_eq!(ints(&ddl, "SELECT id FROM x.p ORDER BY id"), vec![2, 7, 8]);
}

/// What this test checks: The first write of a BEGIN transaction to an attached
/// database takes the exclusive lock of that database, whatever the transaction
/// did in the main database before. So no other connection can write the other
/// side of the foreign key. Why this matters: A BEGIN transaction relies on the
/// exclusive lock, and not on a check at COMMIT. Without the lock, two
/// transactions leave an orphan row.
#[test]
fn begin_transaction_locks_the_attached_database_when_it_writes() {
    let child_insert = "INSERT INTO x.c VALUES (2)";
    let parent_delete = "DELETE FROM x.p WHERE id = 2";
    let before_the_write: [&[&str]; 3] = [
        &[],
        &["SELECT a FROM m"],
        &["SELECT a FROM m", "INSERT INTO m VALUES (1)"],
    ];

    for in_main in before_the_write {
        for (first, second) in [(child_insert, parent_delete), (parent_delete, child_insert)] {
            for second_begins in [&[][..], &["BEGIN"], &["BEGIN", "SELECT a FROM m"]] {
                let case = format!("{in_main:?}, {first}, {second_begins:?}, {second}");
                let (main, attached) = main_and_attached();
                let conn = connect(&main, &attached);
                let other = connect(&main, &attached);

                conn.execute("BEGIN").unwrap();
                execute_all(&conn, in_main);
                execute_all(&other, second_begins);
                conn.execute(first).unwrap();
                let error = other.execute(second).unwrap_err();
                assert!(matches!(error, LimboError::Busy), "{case}: {error:?}");
                conn.execute("COMMIT").unwrap();

                if !other.get_auto_commit() {
                    other.execute("ROLLBACK").unwrap();
                }

                assert_eq!(ints(&conn, ORPHANS), NO_ROWS, "{case}");
            }
        }
    }
}

/// What this test checks: A BEGIN transaction that wrote the main database
/// reads an attached database without its exclusive lock. Why this matters: A
/// read must not make the writers of the attached database busy.
#[test]
fn begin_transaction_does_not_lock_the_attached_database_when_it_reads() {
    let (main, attached) = main_and_attached();
    let conn = connect(&main, &attached);
    let other = connect(&main, &attached);
    execute_all(&conn, &["BEGIN", "INSERT INTO m VALUES (1)"]);
    assert_eq!(ints(&conn, "SELECT id FROM x.p"), vec![2]);

    other.execute("INSERT INTO x.p VALUES (3)").unwrap();

    assert_eq!(ints(&conn, "SELECT id FROM x.p"), vec![2]);
    conn.execute("COMMIT").unwrap();
}

/// Yields at random points of each statement of a connection.
#[derive(Debug)]
struct RandomYields(Mutex<ChaCha8Rng>);

impl YieldInjector for RandomYields {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, _point: YieldPoint) -> bool {
        self.0.lock().unwrap().random_bool(0.3)
    }
}

/// A connection that runs one transaction after another on the databases A and
/// B.
struct Client {
    /// The connection, with both databases open.
    conn: Arc<Connection>,
    /// The names that the connection has for the databases A and B.
    names: [&'static str; 2],
    /// How far the current transaction is.
    state: ClientState,
}

/// How far a [`Client`] is with its transaction.
enum ClientState {
    /// No transaction is open.
    Idle,
    /// The open transaction writes this number in both databases.
    Open(i64),
    /// The COMMIT of the transaction with this number has started. The
    /// statement is the COMMIT.
    Committing(i64, Box<Statement>),
}

impl Client {
    /// Takes one step: begins a transaction, runs a statement of it, or steps
    /// its COMMIT once. Adds the number of the transaction to `committed` when
    /// its COMMIT is done.
    fn step(
        &mut self,
        rng: &mut ChaCha8Rng,
        next_number: &mut i64,
        committed: &mut BTreeSet<i64>,
        at: &str,
    ) {
        match &mut self.state {
            ClientState::Idle => {
                let number = *next_number;
                *next_number += 1;
                let begin = if rng.random_bool(0.8) {
                    "BEGIN CONCURRENT"
                } else {
                    "BEGIN"
                };
                self.conn.execute(begin).unwrap();
                self.state = ClientState::Open(number);
                let first = rng.random_range(0..2);

                for name in [self.names[first], self.names[1 - first]] {
                    if !self.run(&format!("INSERT INTO {name}.seen VALUES ({number})"), at) {
                        return;
                    }
                }
            }
            &mut ClientState::Open(number) => {
                let name = self.names[rng.random_range(0..2)];
                let key = rng.random_range(1..=3);

                match rng.random_range(0..5) {
                    0 | 1 => {
                        self.run(&format!("SELECT sum(v) FROM {name}.hot"), at);
                    }
                    2 => {
                        self.run(
                            &format!("UPDATE {name}.hot SET v = v + 1 WHERE k = {key}"),
                            at,
                        );
                    }
                    _ => {
                        let commit = Box::new(self.conn.prepare("COMMIT").unwrap());
                        self.state = ClientState::Committing(number, commit);
                    }
                }
            }
            ClientState::Committing(number, commit) => match commit.step() {
                Ok(StepResult::Done) => {
                    committed.insert(*number);
                    self.state = ClientState::Idle;
                }
                Ok(StepResult::Yield) => {}
                Ok(StepResult::IO) => commit._io().step().unwrap(),
                Ok(result) => panic!("{at}: COMMIT returned {result:?}"),
                Err(error) => {
                    assert!(is_conflict(&error), "{at}: COMMIT failed with {error:?}");
                    assert!(self.conn.get_auto_commit(), "{at}: {error:?}");
                    self.state = ClientState::Idle;
                }
            },
        }
    }

    /// Runs a statement of the open transaction. Returns false when it failed
    /// because of another transaction. The transaction is then rolled back.
    fn run(&mut self, sql: &str, at: &str) -> bool {
        let Err(error) = self
            .conn
            .prepare(sql)
            .and_then(|mut stmt| stmt.run_ignore_rows())
        else {
            return true;
        };

        assert!(
            is_conflict(&error) || matches!(error, LimboError::Busy | LimboError::BusySnapshot),
            "{at}: {sql}: {error:?}"
        );

        if !self.conn.get_auto_commit() {
            self.conn.execute("ROLLBACK").unwrap();
        }

        self.state = ClientState::Idle;
        false
    }
}

/// What this test checks: With random interleavings of COMMITs that stop at
/// random points, each transaction is in both databases when its COMMIT
/// succeeded, and in none of them when it failed. Each COMMIT ends. Half of the
/// connections have the databases in the opposite order, and each commit starts
/// an automatic checkpoint. Set `SEED` to replay a run. Why this matters: A
/// COMMIT waits in each database for the transactions whose rows it read. A
/// COMMIT that keeps one database prepared while it waits in another one must
/// not make a cycle of COMMITs that wait for each other.
#[test]
fn fuzz_commit_is_in_both_databases_or_in_none() {
    const CASES: usize = 12;
    const STEPS: usize = 1500;
    const STEPS_TO_FINISH: usize = 20_000;

    let (mut rng, seed) = rng_from_time_or_env();
    println!("seed: {seed}");

    for case in 0..CASES {
        let passive_checkpoint = case % 2 == 1;
        let a = open_database(passive_checkpoint);
        let b = open_database(passive_checkpoint);

        for db in [&a, &b] {
            execute_all(
                &db.connect(),
                &[
                    "CREATE TABLE seen(number INTEGER PRIMARY KEY)",
                    "CREATE TABLE hot(k INTEGER PRIMARY KEY, v INTEGER)",
                    "INSERT INTO hot VALUES (1, 0), (2, 0), (3, 0)",
                    "PRAGMA mvcc_checkpoint_threshold = 0",
                ],
            );
        }

        let mut clients: Vec<_> = (0..4)
            .map(|i| {
                let (conn, names) = if i % 2 == 0 {
                    (connect(&a, &b), ["main", "x"])
                } else {
                    (connect(&b, &a), ["x", "main"])
                };
                let yields = RandomYields(Mutex::new(ChaCha8Rng::from_rng(&mut rng)));
                conn.set_yield_injector(Some(Arc::new(yields)));

                Client {
                    conn,
                    names,
                    state: ClientState::Idle,
                }
            })
            .collect();

        let mut next_number = 1;
        let mut committed = BTreeSet::new();

        for step in 0..STEPS {
            let at = format!("seed {seed} case {case} step {step}");
            let client = rng.random_range(0..clients.len());
            clients[client].step(&mut rng, &mut next_number, &mut committed, &at);
        }

        let at = format!("seed {seed} case {case} at the end");

        for _ in 0..STEPS_TO_FINISH {
            for client in &mut clients {
                if matches!(client.state, ClientState::Committing(..)) {
                    client.step(&mut rng, &mut next_number, &mut committed, &at);
                }
            }
        }

        for client in &mut clients {
            match client.state {
                ClientState::Idle => {}
                ClientState::Open(_) => client.conn.execute("ROLLBACK").unwrap(),
                ClientState::Committing(number, _) => {
                    panic!("{at}: the COMMIT of transaction {number} does not end")
                }
            }
        }

        let committed: Vec<i64> = committed.into_iter().collect();
        assert!(!committed.is_empty(), "{at}: no transaction committed");

        for db in [&a, &b] {
            let seen = ints(&db.connect(), "SELECT number FROM seen ORDER BY number");
            assert_eq!(seen, committed, "{at}: {}", db.path());
        }
    }
}

/// The temp database is written before the checkpoint starts, so its schema is
/// committed when the checkpoint stops.
#[test]
fn commit_dropped_in_its_checkpoint_keeps_the_new_temp_table() {
    let (main, attached) = main_and_attached();
    let conn = connect(&main, &attached);
    execute_all(
        &conn,
        &[
            "PRAGMA mvcc_checkpoint_threshold = 0",
            "BEGIN",
            "CREATE TEMP TABLE t(v INTEGER)",
            "INSERT INTO t VALUES (7)",
            "INSERT INTO m VALUES (1)",
        ],
    );
    conn.set_yield_injector(Some(FixedYieldInjector::new([
        CheckpointYieldPoint::BeforePagerCommit.point(),
    ])));
    let mut commit = conn.prepare("COMMIT").unwrap();
    assert!(matches!(commit.step().unwrap(), StepResult::Yield));
    drop(commit);

    assert_eq!(ints(&conn, "SELECT v FROM temp.t"), vec![7]);
    execute_all(
        &conn,
        &["CREATE TEMP TABLE u(v INTEGER)", "INSERT INTO u VALUES (8)"],
    );
    assert_eq!(ints(&conn, "SELECT v FROM temp.u"), vec![8]);
}

/// A database whose log record was written commits when the COMMIT statement is
/// dropped before it finishes, so a table created in the main database or in an
/// attached database stays in the schema of all connections and conflicts with
/// an older concurrent writer.
#[test]
fn commit_dropped_after_log_write_keeps_new_tables() {
    for (db_index, table, other_write) in [
        (0, "main_created", "INSERT INTO m VALUES (99)"),
        (1, "x.attached_created", "INSERT INTO x.p VALUES (99)"),
    ] {
        let (main, attached) = main_and_attached();
        let conn = connect(&main, &attached);
        let concurrent = connect(&main, &attached);
        execute_all(&concurrent, &["BEGIN CONCURRENT", other_write]);

        let create = format!("CREATE TABLE {table}(v INTEGER)");
        let insert = format!("INSERT INTO {table} VALUES (7)");
        execute_all(
            &conn,
            &[
                "BEGIN",
                "INSERT INTO m VALUES (1)",
                "INSERT INTO x.p VALUES (5)",
                &create,
                &insert,
            ],
        );
        // If `table` is in main, drop right after main's log write (skip = 0);
        // if `table` is in `x`, drop right after `x`'s log write (skip = 1).
        conn.set_yield_injector(Some(Arc::new(YieldAtDatabase {
            point: CommitYieldPoint::LogRecordMarkedWritten.point(),
            skip: AtomicUsize::new(db_index),
        })));
        let mut commit = conn.prepare("COMMIT").unwrap();
        assert!(
            matches!(commit.step().unwrap(), StepResult::Yield),
            "{table}"
        );
        drop(commit);

        let select = format!("SELECT v FROM {table}");

        for reader in [&conn, &connect(&main, &attached)] {
            assert_eq!(ints(reader, &select), vec![7], "{table}");
        }

        let conflict = concurrent.execute("COMMIT").unwrap_err();
        assert!(
            matches!(conflict, LimboError::SchemaConflict),
            "{table}: {conflict:?}"
        );
    }
}

/// A COMMIT that has written one database and still writes the other one does
/// not hold the first one back: its log can be truncated.
#[test]
fn database_that_a_commit_has_written_can_checkpoint() {
    let (main, attached) = main_and_attached();
    let conn = connect(&main, &attached);
    let other = connect(&main, &attached);
    execute_all(
        &conn,
        &[
            "BEGIN CONCURRENT",
            "INSERT INTO m VALUES (100)",
            "INSERT INTO x.p VALUES (5)",
        ],
    );
    conn.set_yield_injector(Some(Arc::new(YieldAtDatabase {
        point: CommitYieldPoint::LogRecordMarkedWritten.point(),
        skip: AtomicUsize::new(1),
    })));
    let mut commit = conn.prepare("COMMIT").unwrap();
    assert!(matches!(commit.step().unwrap(), StepResult::Yield));

    assert_eq!(
        ints(&other, "PRAGMA main.wal_checkpoint(TRUNCATE)"),
        vec![0],
        "the checkpoint is busy"
    );

    commit.run_ignore_rows().unwrap();
    assert_eq!(ints(&other, "SELECT id FROM x.p WHERE id = 5"), vec![5]);
}

/// A COMMIT that fails must not block the connection, also while the
/// application still holds its statement. Here the main transaction only read,
/// so it is over when the write of the temp database fails.
#[test]
fn connection_runs_statements_after_the_commit_of_the_temp_database_failed() {
    let (main, attached) = main_and_attached();
    let conn = connect(&main, &attached);
    execute_all(
        &conn,
        &[
            "CREATE TEMP TABLE t(v INTEGER)",
            "BEGIN",
            "SELECT a FROM m",
            "INSERT INTO t VALUES (1)",
        ],
    );
    conn.set_failure_injector(Some(FixedFailureInjector::new([(
        MultiDatabaseCommitPoint::BeforeWalDatabases.point(),
        LimboError::DatabaseFull,
    )])));
    let mut commit = conn.prepare("COMMIT").unwrap();
    let error = commit.step().unwrap_err();
    assert!(matches!(error, LimboError::DatabaseFull), "{error:?}");

    assert!(conn.get_auto_commit());
    assert_eq!(ints(&conn, "SELECT v FROM temp.t"), NO_ROWS);
    execute_all(
        &conn,
        &["INSERT INTO m VALUES (1)", "INSERT INTO t VALUES (2)"],
    );
    assert_eq!(ints(&conn, "SELECT v FROM temp.t"), vec![2]);
    drop(commit);
}
