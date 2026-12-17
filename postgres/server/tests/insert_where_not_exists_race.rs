//! A test bench that races `INSERT ... WHERE NOT EXISTS (SELECT ...)` from
//! several clients. The property: after each round, the table has exactly one
//! row with the key of the round. By default the table has no unique
//! constraint, so only the isolation of the transactions can keep the
//! property.
//!
//! The bench runs against tursopg, and against PostgreSQL when PG_DSN is set:
//!
//! ```sh
//! PG_DSN=postgres://postgres@127.0.0.1:5432/postgres \
//!   cargo test -p turso_pg_server --test insert_where_not_exists_race -- --ignored --nocapture
//! ```
//!
//! CLIENTS (default 8) and ROUNDS (default 200) set the size of the race.
//! UNIQUE=1 puts a unique constraint on the key column.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Barrier, Mutex};

use tempfile::TempDir;
use turso_core::{ConnectOpts, SessionRole};
use turso_pg_client::{error_message, BackendEvent, ConnParams, PgConn};
use turso_pg_server::TursoPgServer;

/// How a client starts its transaction relative to the other clients.
#[derive(Clone, Copy, Debug)]
enum Mode {
    /// Each client starts its transaction and reads the table, which fixes
    /// its snapshot. Then it waits for all clients, and inserts. Thus all
    /// snapshots of a round overlap.
    SnapshotFirst,
    /// Each client waits for all clients, then runs BEGIN, the insert and
    /// COMMIT. Timing decides if the snapshots overlap.
    Free,
}

#[test]
#[ignore = "test bench: run it with --ignored --nocapture"]
fn insert_where_not_exists_race() {
    let clients = env_number("CLIENTS", 8);
    let rounds = env_number("ROUNDS", 200);
    let mut targets = vec![(
        "tursopg",
        Target::Tursopg(TursoPgTestServer::start()),
        vec!["REPEATABLE READ"],
    )];
    match std::env::var("PG_DSN") {
        Ok(dsn) => targets.push((
            "postgres",
            Target::Postgres(ConnParams::parse(&dsn).expect("PG_DSN")),
            vec!["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"],
        )),
        Err(_) => eprintln!("PG_DSN is not set: the bench does not run against PostgreSQL"),
    }

    println!("clients per round: {clients}, rounds: {rounds}");
    println!(
        "{:<9} {:<16} {:<14} {:>10} {:>8} {:>9}  errors (SQLSTATE: count, first message)",
        "target", "isolation", "mode", "violations", "max rows", "attempts"
    );
    let mut table_number = 0;
    for (name, target, levels) in &targets {
        for level in levels {
            for mode in [Mode::SnapshotFirst, Mode::Free] {
                table_number += 1;
                let table = format!("race_{table_number}");
                let report = run_race(target, &table, level, mode, clients, rounds);
                let errors: Vec<String> = report
                    .errors
                    .iter()
                    .map(|(code, (count, message))| format!("{code}: {count}, \"{message}\""))
                    .collect();
                println!(
                    "{:<9} {:<16} {:<14} {:>10} {:>8} {:>9}  {}",
                    name,
                    level,
                    format!("{mode:?}"),
                    report.violations,
                    report.max_rows,
                    report.attempts,
                    errors.join("; ")
                );
                assert_eq!(
                    report.empty_rounds, 0,
                    "{name} {level} {mode:?}: a round ended with no row"
                );
            }
        }
    }
}

/// What one configuration of the race gave.
#[derive(Default)]
struct Report {
    /// The number of rounds that ended with more than one row.
    violations: usize,
    /// The number of rounds that ended with no row.
    empty_rounds: usize,
    /// The largest number of rows that one round inserted.
    max_rows: usize,
    /// The number of transactions that the clients started.
    attempts: usize,
    /// For each SQLSTATE: how many statements failed with it, and the first
    /// message.
    errors: BTreeMap<String, (usize, String)>,
}

fn run_race(
    target: &Target,
    table: &str,
    level: &str,
    mode: Mode,
    clients: usize,
    rounds: usize,
) -> Report {
    let mut admin = target.connect();
    execute(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).unwrap();
    let constraint = if std::env::var("UNIQUE").is_ok_and(|value| value == "1") {
        " UNIQUE"
    } else {
        ""
    };
    execute(
        &mut admin,
        &format!("CREATE TABLE {table} (k int{constraint})"),
    )
    .unwrap();

    let barrier = Arc::new(Barrier::new(clients));
    let report = Arc::new(Mutex::new(Report::default()));
    std::thread::scope(|scope| {
        for _ in 0..clients {
            let mut conn = target.connect();
            let barrier = barrier.clone();
            let report = report.clone();
            scope.spawn(move || {
                for round in 0..rounds {
                    race_one_round(&mut conn, &barrier, &report, table, level, mode, round);
                }
            });
        }
    });

    let mut report = Arc::into_inner(report).unwrap().into_inner().unwrap();
    let counts = select_first_column(
        &mut admin,
        &format!("SELECT count(*) FROM {table} GROUP BY k"),
    );
    report.empty_rounds = rounds - counts.len();
    for count in counts {
        let count: usize = count.parse().unwrap();
        report.max_rows = report.max_rows.max(count);
        if count > 1 {
            report.violations += 1;
        }
    }
    report
}

/// Runs the transaction of one client for one round. If the transaction
/// fails, the client starts it again, as an application does after a
/// serialization failure.
fn race_one_round(
    conn: &mut PgConn,
    barrier: &Barrier,
    report: &Mutex<Report>,
    table: &str,
    level: &str,
    mode: Mode,
    round: usize,
) {
    const MAX_ATTEMPTS: usize = 100;
    let insert = format!(
        "INSERT INTO {table} (k) SELECT {round} \
         WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE k = {round})"
    );
    let snapshot = format!("SELECT count(*) FROM {table} WHERE k = {round}");
    barrier.wait();
    for attempt in 0..MAX_ATTEMPTS {
        report.lock().unwrap().attempts += 1;
        let mut result = execute(conn, &format!("BEGIN ISOLATION LEVEL {level}"));
        if let Mode::SnapshotFirst = mode {
            if result.is_ok() {
                result = execute(conn, &snapshot);
            }
            // Only the first attempt waits: a later attempt must see the
            // rows that the transactions before it committed.
            if attempt == 0 {
                barrier.wait();
            }
        }
        let result = result
            .and_then(|_| execute(conn, &insert))
            .and_then(|_| execute(conn, "COMMIT"));
        match result {
            Ok(_) => return,
            Err((code, message)) => {
                let mut report = report.lock().unwrap();
                let entry = report.errors.entry(code).or_insert((0, message));
                entry.0 += 1;
                drop(report);
                // After a failed COMMIT the connection is idle, and ROLLBACK
                // only gives a warning.
                execute(conn, "ROLLBACK").unwrap();
            }
        }
    }
    panic!("round {round}: the transaction failed {MAX_ATTEMPTS} times");
}

/// Runs `sql`. Gives the SQLSTATE and the message of the error if it fails.
fn execute(conn: &mut PgConn, sql: &str) -> Result<(), (String, String)> {
    for event in conn.simple_query(sql).unwrap() {
        if let BackendEvent::ErrorResponse(fields) = event {
            let code = fields.get(&b'C').cloned().unwrap_or_default();
            return Err((code, error_message(&fields).to_string()));
        }
    }
    Ok(())
}

/// Runs `sql` and gives the first column of each row.
fn select_first_column(conn: &mut PgConn, sql: &str) -> Vec<String> {
    let mut values = Vec::new();
    for event in conn.simple_query(sql).unwrap() {
        match event {
            BackendEvent::DataRow(columns) => values.push(columns[0].clone().unwrap_or_default()),
            BackendEvent::ErrorResponse(fields) => panic!("{sql}: {}", error_message(&fields)),
            _ => {}
        }
    }
    values
}

fn env_number(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a number")),
        Err(_) => default,
    }
}

enum Target {
    Tursopg(TursoPgTestServer),
    Postgres(ConnParams),
}

impl Target {
    fn connect(&self) -> PgConn {
        match self {
            Target::Tursopg(server) => server.connect(),
            Target::Postgres(params) => {
                PgConn::connect(params, &[]).expect("connect to PostgreSQL")
            }
        }
    }
}

/// A tursopg server on a database file in a temporary directory.
struct TursoPgTestServer {
    port: u16,
    _dir: TempDir,
}

impl TursoPgTestServer {
    fn start() -> Self {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dir = TempDir::new().unwrap();
        let db_file = dir.path().join("race.db").to_string_lossy().to_string();
        let (_io, db) = turso_pg::open_database(
            &db_file,
            None,
            turso_pg::OpenFlags::default(),
            turso_pg::DatabaseOpts::new(),
        )
        .unwrap();
        let server = TursoPgServer::new(
            "127.0.0.1:0".to_string(),
            db_file,
            db,
            ConnectOpts::new(SessionRole::Superuser),
            Arc::new(AtomicUsize::new(0)),
        );
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || runtime.block_on(server.serve(listener)));
        Self { port, _dir: dir }
    }

    fn connect(&self) -> PgConn {
        let params = ConnParams {
            host: "127.0.0.1".to_string(),
            port: self.port,
            user: "postgres".to_string(),
            password: None,
            database: "main".to_string(),
        };
        PgConn::connect(&params, &[]).expect("connect to tursopg")
    }
}
