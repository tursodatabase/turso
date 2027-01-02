//! Runs generated `SELECT <expression>` statements on a one-row table in tursopg and in
//! PostgreSQL, and compares the value text or the error SQLSTATE.

use super::generator::Generator;
use super::live_pg::{LivePg, ServerError};
use super::{pg_fixture, settings};
use crate::{Connection, DatabaseOpts, OpenFlags};
use turso_pg_parser::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED;
use turso_pg_parser::pg_query;

/// The result that PostgreSQL returns for a statement.
enum Expected {
    Value(String),
    Error(ServerError),
    Skip,
}

/// Skips statements where pg_query's grammar and the server's differ.
fn skip_where_the_parser_differs(statement: &str, expected: Expected) -> Expected {
    let cut = |message: &str| {
        message
            .strip_prefix("Invalid statement: ")
            .unwrap_or(message)
            .split(" at or near \"")
            .next()
            .unwrap_or_default()
            .to_string()
    };
    let near = |message: &str| {
        message
            .split_once(" at or near \"")
            .map(|(_, token)| token.split('"').next().unwrap_or_default().to_string())
    };
    match (
        pg_query::parse(statement, pg_query::ParserOptions::DEFAULT),
        &expected,
    ) {
        (Err(ours), Expected::Error(server))
            if cut(&ours.to_string()) == cut(&server.message)
                && near(&ours.to_string()) == near(&server.message) =>
        {
            expected
        }
        // pg_query fails where the server does not.
        (Err(_), _) => Expected::Skip,
        // The text is not one statement.
        (Ok(parsed), _) if parsed.protobuf.stmts.len() != 1 => Expected::Skip,
        // pg_query parses what the server rejects.
        (Ok(_), Expected::Error(server))
            if server.sqlstate == "42601"
                && (server.message.starts_with("syntax error")
                    || server.message.starts_with("trailing junk after parameter")) =>
        {
            Expected::Skip
        }
        (Ok(_), _) => expected,
    }
}

/// Runs when PG_DSN names a server and COMPARE_VALUES=1. Writes each difference as a JSON line
/// to DIFF_OUT. Does not fail: it reports counts per class.
#[test]
fn result_values_agree_with_postgres() {
    if std::env::var("COMPARE_VALUES").as_deref() != Ok("1") {
        eprintln!("COMPARE_VALUES is not 1; skipping");
        return;
    }
    let Some(pg) = LivePg::connect_from_env() else {
        eprintln!("PG_DSN is not set; skipping");
        return;
    };
    let out_path = std::env::var("DIFF_OUT").ok();
    let mut out = out_path
        .as_ref()
        .map(|path| std::fs::File::create(path).expect("DIFF_OUT can be created"));
    // A statement timeout cannot stop one long function call, so a watchdog writes the statement
    // and exits after HANG_SECS. Put the statement in SKIP_SQL to get past it on a rerun.
    let skip: std::collections::HashSet<String> = std::env::var("SKIP_SQL")
        .map(|path| {
            std::fs::read_to_string(path)
                .expect("SKIP_SQL can be read")
                .lines()
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let current: std::sync::Arc<std::sync::Mutex<Option<(std::time::Instant, String)>>> =
        Default::default();
    let hang_secs: u64 = std::env::var("HANG_SECS").map_or(20, |n| n.parse().expect("a number"));
    {
        let current = current.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            let guard = current.lock().unwrap();
            let Some((start, sql)) = guard.as_ref() else {
                continue;
            };
            if start.elapsed().as_secs() < hang_secs {
                continue;
            }
            let line = serde_json::json!({ "class": "E hang", "sql": sql });
            println!("hang: {sql}");
            if let Some(path) = &out_path {
                use std::io::Write;
                let mut file = std::fs::OpenOptions::new()
                    .append(true)
                    .open(path)
                    .expect("DIFF_OUT can be opened");
                writeln!(file, "{line}").expect("the hang is written");
            }
            std::process::exit(3);
        });
    }
    let (seed, cases) = settings();
    let wrong_args = std::env::var("WRONG_ARGS").unwrap_or_else(|_| "1".into()) != "0";
    println!("seed: {seed}");
    let mut generator = Generator::new(seed, wrong_args);
    let (mut tursopg, insert) = TursoSide::open(&mut generator);
    println!("row: {insert}");
    pg_fixture(&pg, &generator.create_table_sql(true));
    pg.query(&insert).expect("the row is inserted");
    pg.query("SET LOCAL statement_timeout = '2s'")
        .expect("the timeout is set");
    let mut counts: std::collections::BTreeMap<&'static str, usize> = Default::default();
    for _ in 0..cases {
        generator.wrong_args = wrong_args && generator.r.one_in(3);
        let case = generator.begin_case(true);
        let expression = generator.expression();
        let select = format!("SELECT {expression} AS c{} LIMIT 1", case.from);
        // An error ends the fixture's transaction, so each statement runs in a savepoint.
        pg.query("SAVEPOINT probe").expect("the savepoint is set");
        let answer = pg.query(&select);
        pg.query("ROLLBACK TO probe; RELEASE probe")
            .expect("the savepoint is released");
        let expected = match answer {
            Ok(rows) => Expected::Value(first_value(
                rows.into_iter()
                    .next()
                    .map(|row| row.into_iter().next().flatten()),
            )),
            Err(error) => Expected::Error(error),
        };
        let expected = skip_where_the_parser_differs(&select, expected);
        if skip.contains(&select) {
            *counts.entry("E hang (skipped)").or_insert(0) += 1;
            continue;
        }
        *current.lock().unwrap() = Some((std::time::Instant::now(), select.clone()));
        let actual = tursopg.run(&select);
        *current.lock().unwrap() = None;
        let class = match (&expected, &actual) {
            (Expected::Skip, _) => "skipped",
            (Expected::Error(e), _) if e.sqlstate == "57014" => "skipped",
            (_, ValueAnswer::Panic(_)) => "E panic",
            (Expected::Value(a), ValueAnswer::Value(b)) if a == b => "same value",
            (Expected::Value(_), ValueAnswer::Value(_)) => "A different value",
            (Expected::Error(_), ValueAnswer::Value(_)) => "B only PostgreSQL fails",
            (Expected::Error(a), ValueAnswer::Error(b, _)) if a.sqlstate == *b => {
                "both fail, same SQLSTATE"
            }
            (Expected::Error(_), ValueAnswer::Error(_, _)) => "C different SQLSTATE",
            (Expected::Value(_), ValueAnswer::Error(state, _))
                if *state == ERRCODE_FEATURE_NOT_SUPPORTED.as_str() =>
            {
                "D refused (0A000)"
            }
            (Expected::Value(_), ValueAnswer::Error(_, _)) => "C only tursopg fails",
        };
        *counts.entry(class).or_insert(0) += 1;
        if matches!(class, "skipped" | "same value" | "both fail, same SQLSTATE") {
            continue;
        }
        let postgres = match &expected {
            Expected::Value(value) => serde_json::json!({ "value": value }),
            Expected::Error(error) => {
                serde_json::json!({ "sqlstate": error.sqlstate, "message": error.message })
            }
            Expected::Skip => unreachable!("a skipped case is not written"),
        };
        let tursopg_answer = match &actual {
            ValueAnswer::Value(value) => serde_json::json!({ "value": value }),
            ValueAnswer::Error(state, message) => {
                serde_json::json!({ "sqlstate": state, "message": message })
            }
            ValueAnswer::Panic(message) => serde_json::json!({ "panic": message }),
        };
        if let Some(out) = out.as_mut() {
            use std::io::Write;
            let line = serde_json::json!({
                "class": class, "sql": select, "postgres": postgres, "tursopg": tursopg_answer,
            });
            writeln!(out, "{line}").expect("the difference is written");
            out.flush().expect("the difference is written");
        }
        if matches!(actual, ValueAnswer::Panic(_)) {
            tursopg = TursoSide::open(&mut generator).0;
        }
    }
    println!("value classes: {counts:#?}");
}

/// The value text that the test compares. NULL has its own text.
fn first_value(value: Option<Option<String>>) -> String {
    match value {
        None => "<no row>".to_string(),
        Some(None) => "<null>".to_string(),
        Some(Some(text)) => text,
    }
}

enum ValueAnswer {
    Value(String),
    Error(String, String),
    Panic(String),
}

/// A tursopg database with table `ty` and its one row.
struct TursoSide {
    _io: std::sync::Arc<dyn turso_core::IO>,
    _db: std::sync::Arc<turso_core::Database>,
    connection: std::sync::Arc<Connection>,
}

impl TursoSide {
    /// Opens the database. Also returns the INSERT of its row.
    fn open(generator: &mut Generator) -> (TursoSide, String) {
        let (io, db) =
            crate::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new())
                .expect("the database opens");
        let connection = Connection::connect(&db).expect("the connection opens");
        generator.retain_columns(|sql_type| {
            let created = connection.execute(format!("CREATE TABLE probe (x {sql_type})"));
            if created.is_ok() {
                connection
                    .execute("DROP TABLE probe")
                    .expect("the probe table is dropped");
            }
            created.is_ok()
        });
        connection
            .execute(generator.create_table_sql(false))
            .expect("tursopg creates the table");
        let insert = generator.insert_row_sql(|value| {
            connection
                .prepare(format!("SELECT {value}"))
                .and_then(|mut statement| statement.run_collect_rows())
                .is_ok()
        });
        connection
            .execute(&insert)
            .expect("tursopg inserts the row");
        let side = TursoSide {
            _io: io,
            _db: db,
            connection: std::sync::Arc::new(connection),
        };
        (side, insert)
    }

    fn run(&self, select: &str) -> ValueAnswer {
        let connection = self.connection.clone();
        let select = select.to_string();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let error = |e: crate::Error| ValueAnswer::Error(e.sqlstate.to_string(), e.to_string());
            let mut statement = match connection.prepare(&select) {
                Ok(statement) => statement,
                Err(e) => return error(e),
            };
            statement.set_query_timeout_override(Some(Some(std::time::Duration::from_secs(5))));
            let text_type = crate::TextType::of_column(&statement, 0);
            let rows = match statement.run_collect_rows() {
                Ok(rows) => rows,
                Err(e) => return error(e),
            };
            let Some(row) = rows.into_iter().next() else {
                return ValueAnswer::Value("<no row>".to_string());
            };
            match crate::value_text(&row[0], &text_type, statement.connection()) {
                Ok(text) => ValueAnswer::Value(first_value(Some(text))),
                Err(e) => ValueAnswer::Error(
                    crate::ErrorReport::from(&e).sqlstate.to_string(),
                    e.to_string(),
                ),
            }
        }));
        result.unwrap_or_else(|payload| {
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            ValueAnswer::Panic(message)
        })
    }
}
