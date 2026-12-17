//! Run with PG_DSN set and ORACLE_CATALOG=production or postgres.
//! cargo test -p turso_pg --lib type_differential::generated -- --ignored --nocapture
//! Set SEED, GEN_CASES, WRONG_ARGS and GUIDED to reproduce a run. SAVE_CASES
//! writes the table definition and queries. REPLAY_CASES reads the same file
//! with either catalog. Only the fixture DDL and catalog probes run.

mod cases;
mod coverage;
pub(super) mod expressions;
pub(super) mod generator;
mod guided;
pub(super) mod live_pg;
mod snapshot;
mod source;
mod structure;

use crate::{Connection, DatabaseOpts, OpenFlags};
use coverage::{Coverage, Edge};
use live_pg::LivePg;
use snapshot::Snapshot;
use std::sync::Mutex;
use turso_pg_typing::Analysis;

/// Record the completed tree for coverage and structural assertions only.
/// The comparator sees only the public result of prepare.
#[derive(Default)]
pub(crate) struct Observation {
    catalog: Option<Snapshot>,
    tree: Mutex<Option<Analysis>>,
    expressions: Option<Mutex<Vec<turso_core::ast::Expr>>>,
}

fn observation(conn: &turso_core::Connection) -> Option<&Observation> {
    conn.context::<crate::settings::PgSessionState>()?
        .oracle
        .get()
}

pub(crate) fn snapshot(conn: &turso_core::Connection) -> Option<&Snapshot> {
    observation(conn)?.catalog.as_ref()
}

pub(crate) fn observe(conn: &turso_core::Connection, tree: Analysis) {
    if let Some(state) = observation(conn) {
        *state.tree.lock().unwrap() = Some(tree);
    }
}

pub(crate) fn observe_expr(conn: &turso_core::Connection, expr: &turso_core::ast::Expr) {
    if let Some(expressions) = observation(conn).and_then(|o| o.expressions.as_ref()) {
        expressions.lock().unwrap().push(expr.clone());
    }
}

fn open() -> Connection {
    let (_, db) =
        crate::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new()).unwrap();
    Connection::connect(&db).unwrap()
}

fn fixture(pg: &LivePg, ddl: &str, postgres: bool) -> Connection {
    let conn = open();
    // A temporary table creates the pg_temp namespace, changing the
    // meaning of explicit pg_temp references on just one side. Give
    // each connection a private schema and roll it back on disconnect.
    let schema = pg.query("SELECT pg_backend_pid()").unwrap();
    let schema = format!(
        "oracle_{}",
        schema[0][0].as_ref().unwrap().parse::<u32>().unwrap()
    );
    pg.query(&format!("BEGIN ISOLATION LEVEL REPEATABLE READ; CREATE SCHEMA {schema}; SET LOCAL search_path = {schema}")).unwrap();
    let ddl = ddl.replace("CREATE TEMP TABLE", "CREATE TABLE");
    pg.query(&ddl).unwrap_or_else(|e| panic!("{ddl}: {e:?}"));
    conn.execute(&ddl)
        .unwrap_or_else(|e| panic!("{ddl}: {e:?}"));
    let state = crate::session::session_state(conn.inner()).unwrap();
    state
        .oracle
        .set(Observation {
            catalog: postgres.then(|| Snapshot::read(pg, conn.inner(), &schema)),
            ..Default::default()
        })
        .unwrap_or_else(|_| unreachable!());
    conn
}

type Signature = Result<(Vec<u32>, Vec<u32>), String>;

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Match,
    Rejected,
    Unsupported,
    Mismatch,
}

fn compare(expected: &Signature, actual: &Signature) -> Verdict {
    match actual {
        Err(code) if code == "0A000" => Verdict::Unsupported,
        _ if expected != actual => Verdict::Mismatch,
        Ok(_) => Verdict::Match,
        Err(_) => Verdict::Rejected,
    }
}

#[test]
fn only_turso_feature_refusals_are_exempt() {
    let yes = Ok((vec![23, 25], vec![20]));
    let no = Err("42883".into());
    let unsupported = Err("0A000".into());
    assert_eq!(compare(&yes, &yes), Verdict::Match);
    assert_eq!(compare(&no, &no), Verdict::Rejected);
    for expected in [&yes, &no, &unsupported] {
        assert_eq!(compare(expected, &unsupported), Verdict::Unsupported);
    }
    for (a, b) in [
        (&no, &yes),
        (&yes, &no),
        (&unsupported, &no),
        (&unsupported, &yes),
        (&no, &Err("42704".into())),
        (&yes, &Ok((vec![23, 20], vec![20]))),
        (&yes, &Ok((vec![23, 25], vec![23]))),
        (&yes, &Ok((vec![], vec![]))),
    ] {
        assert_eq!(compare(a, b), Verdict::Mismatch);
    }
}

fn describe(stmt: &crate::Statement, sql: &str) -> (Vec<u32>, Vec<u32>) {
    let columns = (0..stmt.num_columns())
        .map(|i| {
            let ty = stmt
                .result_type(i)
                .unwrap_or_else(|| panic!("untyped column {i}: {sql}"));
            ty.id.0
        })
        .collect();
    (columns, stmt.parameter_types().to_vec())
}

/// Return the number of unsupported statements so a fixture can require full coverage.
fn run<'a>(label: &str, ddl: &str, mut cases: impl Iterator<Item = &'a str>) -> usize {
    run_with(label, ddl, |_| cases.next().map(str::to_owned))
}

fn run_with(label: &str, ddl: &str, mut next: impl FnMut(&Coverage) -> Option<String>) -> usize {
    let pg = LivePg::connect_from_env().expect("PG_DSN must name PostgreSQL 18");
    pg.query("SET statement_timeout='2s'").unwrap();
    let postgres = use_postgres();
    let catalog = if postgres { "postgres" } else { "production" };
    let conn = fixture(&pg, ddl, postgres);
    let tree = &observation(conn.inner()).unwrap().tree;
    let mut coverage = Coverage::default();
    let (mut count, mut matched, mut rejected, mut skipped, mut failed) = (0, 0, 0, 0, 0);
    while let Some(sql) = next(&coverage) {
        count += 1;
        let expected = pg.describe(&sql).map_err(|e| e.sqlstate);
        let prepared = conn.prepare(&sql);
        let actual = prepared
            .as_ref()
            .map(|stmt| describe(stmt, &sql))
            .map_err(|e| e.sqlstate.to_owned());
        if let Some(result) = tree.lock().unwrap().take() {
            coverage::count(&result, &mut coverage);
        }
        let verdict = compare(&expected, &actual);
        match verdict {
            Verdict::Match => matched += 1,
            Verdict::Rejected => rejected += 1,
            Verdict::Unsupported => skipped += 1,
            Verdict::Mismatch => failed += 1,
        }
        if verdict == Verdict::Mismatch || std::env::var_os("TRACE_CASES").is_some() {
            let reason = prepared.err().map(|e| e.to_string()).unwrap_or_default();
            println!("{label} #{count} {verdict:?} {expected:?} {actual:?} {reason} | {sql}");
        }
    }
    assert!(count > 0);
    println!("summary {label} catalog={catalog} cases={count} matched={matched} rejected={rejected} skipped={skipped} failed={failed} edges={}",coverage.edges.len());
    assert_eq!(failed, 0, "{label}");
    skipped
}

pub(super) fn settings() -> (u64, usize) {
    let seed = std::env::var("SEED")
        .unwrap_or_else(|_| "42".into())
        .parse()
        .unwrap();
    let count = std::env::var("GEN_CASES")
        .unwrap_or_else(|_| "512".into())
        .parse()
        .unwrap();
    (seed, count)
}

#[test]
#[ignore = "requires PG_DSN"]
fn generated() {
    if let Ok(path) = std::env::var("REPLAY_CASES") {
        let stored = std::fs::read_to_string(&path).unwrap();
        let mut lines = stored.lines();
        let ddl = lines.next().expect("fixture DDL");
        // PREPARE must never be followed by a second statement from a replay.
        for sql in lines.clone().filter(|sql| sql.contains(';')) {
            assert_eq!(
                turso_pg_parser::split_statements(sql).unwrap().len(),
                1,
                "{sql}"
            );
        }
        run(&path, ddl, lines);
        return;
    }
    let (seed, count) = settings();
    let wrong = std::env::var("WRONG_ARGS").unwrap_or_else(|_| "1".into()) != "0";
    let mut guide = match std::env::var("GUIDED").as_deref() {
        Ok("1") => Some(guided::Guide::default()),
        Ok("0") | Err(_) => None,
        _ => panic!("GUIDED must be 0 or 1"),
    };
    run_generated(
        seed,
        count,
        wrong,
        guide.as_mut(),
        std::env::var_os("SAVE_CASES"),
    );
}

fn run_generated(
    seed: u64,
    count: usize,
    wrong: bool,
    mut guide: Option<&mut guided::Guide>,
    save: Option<std::ffi::OsString>,
) {
    let mut generator = generator(seed, wrong);
    let ddl = generator.create_table_sql(true);
    let label = format!(
        "seed={seed} wrong={} guided={}",
        u8::from(wrong),
        u8::from(guide.is_some())
    );
    let mut save = save.map(|path| std::fs::File::create(path).unwrap());
    use std::io::Write;
    if let Some(file) = &mut save {
        writeln!(file, "{ddl}").unwrap();
    }
    let mut seen = std::collections::HashSet::new();
    let mut remaining = count;
    run_with(&label, &ddl, |coverage| {
        if remaining == 0 {
            if let Some(g) = &mut guide {
                g.report(coverage);
            }
            return None;
        }
        remaining -= 1;
        generator.wrong_args = wrong && generator.r.one_in(3);
        let sql = if let Some(g) = &mut guide {
            g.generate(&mut generator, coverage)
        } else {
            let case = generator.begin_case(true);
            let expr = generator.expression();
            format!("SELECT {expr} AS c{} LIMIT 1", case.from)
        };
        if let Some(file) = &mut save {
            writeln!(file, "{sql}").unwrap();
        }
        seen.insert(sql.clone());
        Some(sql)
    });
    println!("distinct {label} count={}", seen.len());
}

fn use_postgres() -> bool {
    match std::env::var("ORACLE_CATALOG").as_deref() {
        Ok("production") | Err(std::env::VarError::NotPresent) => false,
        Ok("postgres") => true,
        _ => panic!("ORACLE_CATALOG must be production or postgres"),
    }
}

fn generator(seed: u64, wrong: bool) -> generator::Generator {
    // Use identical fixture columns for both catalogs. The generator can
    // still reference unsupported types in casts, calls and literals.
    let probe = open();
    let mut generator = generator::Generator::new(seed, wrong);
    let dropped = generator.retain_columns(|ty| {
        if probe
            .execute(format!("CREATE TABLE probe (x {ty})"))
            .is_err()
        {
            return false;
        }
        probe.execute("DROP TABLE probe").unwrap();
        true
    });
    println!("unsupported column types: {dropped:?}");
    generator
}
