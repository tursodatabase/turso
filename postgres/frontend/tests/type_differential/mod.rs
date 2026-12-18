//! ORACLE_CATALOG=production uses Turso's catalog (default). Set it to
//! postgres to supply the typer with the reference session's catalog.
//! Both modes use the same parser, binder, strict typing hook and fixtures.
//! ORACLE_MODE=relaxed (default) reports Turso 0A000 separately. In strict
//! mode every Turso 0A000 fails, even when PostgreSQL also returns 0A000.
//! PG_DSN=postgresql://localhost/postgres cargo test -p turso_pg --lib type_differential::generated -- --ignored --nocapture
//! SEED, GEN_CASES and WRONG_ARGS control generation. SAVE_CASES writes
//! the fixture DDL and queries. REPLAY_CASES reads a trusted file in that format.
//! Only fixture DDL runs. A mismatch fails the test after all cases are reported.

mod cases;
mod expressions;
mod generator;
mod live_pg;
mod snapshot;
mod source;

use crate::{Connection, DatabaseOpts, OpenFlags, TypingMode};
use live_pg::LivePg;
use snapshot::Snapshot;
use turso_core::dialect::{Dialect, DialectTyping};

fn open() -> Connection {
    let (_, db) = crate::open_database_with_typing(
        ":memory:",
        None,
        OpenFlags::default(),
        DatabaseOpts::new(),
        TypingMode::Strict,
    )
    .unwrap();
    Connection::connect(&db).unwrap()
}

fn fixture(pg: &LivePg, ddl: &str, catalog: &str) -> Connection {
    assert_eq!(
        pg.query("SHOW server_version_num").unwrap()[0][0]
            .as_ref()
            .unwrap()
            .parse::<u32>()
            .unwrap()
            / 10000,
        18
    );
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
    pg.query(&ddl)
        .unwrap_or_else(|e| panic!("{ddl}: {}", e.message));
    let conn = match catalog {
        "production" => open(),
        "postgres" => open_with_snapshot(Snapshot::read(pg)),
        _ => panic!("ORACLE_CATALOG must be production or postgres"),
    };
    conn.execute(&ddl)
        .unwrap_or_else(|e| panic!("{ddl}: {e:?}"));
    conn
}

struct SnapshotDialect {
    inner: crate::PostgresDialect,
    typing: crate::catalog::PostgresTyping<Snapshot>,
}

#[turso_macros::delegate(to = self.inner)]
impl Dialect for SnapshotDialect {
    fn typing(&self) -> &dyn DialectTyping {
        &self.typing
    }
}

fn open_with_snapshot(snapshot: Snapshot) -> Connection {
    let dialect = SnapshotDialect {
        inner: crate::PostgresDialect::with_typing(TypingMode::Strict),
        typing: crate::catalog::PostgresTyping {
            mode: TypingMode::Strict,
            catalog: snapshot,
        },
    };
    let db = crate::session::open_with_dialect(
        turso_core::Database::io_for_path(":memory:").unwrap(),
        ":memory:",
        OpenFlags::default(),
        DatabaseOpts::new(),
        dialect,
    )
    .unwrap();
    Connection::connect(&db).unwrap()
}

type Signature = Result<(Vec<u32>, Vec<u32>), String>;

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Match,
    Rejected,
    Unsupported,
    Mismatch,
}

#[derive(Debug, Clone, Copy)]
enum OracleMode {
    Relaxed,
    Strict,
}

impl OracleMode {
    fn from_env() -> Self {
        match std::env::var("ORACLE_MODE").as_deref() {
            Ok("relaxed") | Err(std::env::VarError::NotPresent) => Self::Relaxed,
            Ok("strict") => Self::Strict,
            _ => panic!("ORACLE_MODE must be relaxed or strict"),
        }
    }

    fn fails(self, verdict: &Verdict) -> bool {
        match verdict {
            Verdict::Mismatch => true,
            Verdict::Unsupported => matches!(self, Self::Strict),
            Verdict::Match | Verdict::Rejected => false,
        }
    }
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
fn only_turso_feature_refusals_depend_on_oracle_mode() {
    let yes = Ok((vec![23, 25], vec![20]));
    let no = Err("42883".into());
    let unsupported = Err("0A000".into());
    for (answer, verdict) in [(&yes, Verdict::Match), (&no, Verdict::Rejected)] {
        assert_eq!(compare(answer, answer), verdict);
        assert!(!OracleMode::Relaxed.fails(&verdict));
        assert!(!OracleMode::Strict.fails(&verdict));
    }
    for expected in [&yes, &no, &unsupported] {
        let verdict = compare(expected, &unsupported);
        assert_eq!(verdict, Verdict::Unsupported);
        assert!(!OracleMode::Relaxed.fails(&verdict));
        assert!(OracleMode::Strict.fails(&verdict));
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
        let verdict = compare(a, b);
        assert_eq!(verdict, Verdict::Mismatch);
        assert!(OracleMode::Relaxed.fails(&verdict));
        assert!(OracleMode::Strict.fails(&verdict));
    }
}

fn analyze(conn: &Connection, sql: &str) -> Signature {
    let (columns, slots) = conn.analyze(sql).map_err(|e| e.sqlstate.to_owned())?;
    // OID zero is InvalidOid. Keep unknown positions in the signature so
    // neither a missing type nor a missing parameter can compare equal.
    Ok((
        columns
            .into_iter()
            .map(|ty| ty.map_or(0, |t| t.id.0))
            .collect(),
        vec![0; slots],
    ))
}

#[test]
fn bound_signatures() {
    let conn = open();
    conn.execute("CREATE TABLE ty(i integer, b bigint)")
        .unwrap();
    for sql in [
        "SELECT i,b FROM ty",
        "INSERT INTO ty VALUES (1,2) RETURNING i,b",
        "UPDATE ty SET i=1 RETURNING i,b",
        "DELETE FROM ty RETURNING i,b",
    ] {
        assert_eq!(analyze(&conn, sql), Ok((vec![23, 20], vec![])), "{sql}");
    }
    assert_eq!(analyze(&conn, "SELECT 1+2"), Ok((vec![23], vec![])));
    assert_eq!(
        analyze(&conn, "SELECT i FROM nosuchtable"),
        Err("42P01".into())
    );
}

#[test]
#[ignore = "requires PG_DSN"]
fn smoke() {
    let unsupported = run(
        "smoke",
        "CREATE TEMP TABLE ty(i integer, b bigint)",
        [
            "SELECT 1 + 2, i, b FROM ty",
            "INSERT INTO ty VALUES (1, 2) RETURNING i, b",
            "UPDATE ty SET i=1 RETURNING i,b",
            "DELETE FROM ty RETURNING i,b",
            "SELECT i FROM nosuchtable",
        ]
        .into_iter(),
    );
    assert_eq!(unsupported, 0);
}

fn run(label: &str, ddl: &str, cases: impl Iterator<Item = impl AsRef<str>>) -> usize {
    let mode = OracleMode::from_env();
    let trace = std::env::var_os("TRACE_CASES").is_some();
    let pg = LivePg::connect_from_env().expect("PG_DSN must name PostgreSQL 18");
    let catalog = std::env::var("ORACLE_CATALOG").unwrap_or_else(|_| "production".into());
    let conn = fixture(&pg, ddl, &catalog);
    // Limit each probe after loading the catalog. Reading all of pg_proc
    // can take longer than an individual PREPARE on a busy server.
    pg.query("SET LOCAL statement_timeout='2s'").unwrap();
    let (mut count, mut matched, mut rejected, mut unsupported, mut mismatched) = (0, 0, 0, 0, 0);
    let mut failed = 0;
    for sql in cases {
        let sql = sql.as_ref();
        count += 1;
        let expected = pg.describe(sql).map_err(|e| e.sqlstate);
        let actual = analyze(&conn, sql);
        let verdict = compare(&expected, &actual);
        match verdict {
            Verdict::Match => matched += 1,
            Verdict::Rejected => rejected += 1,
            Verdict::Unsupported => unsupported += 1,
            Verdict::Mismatch => mismatched += 1,
        }
        let failure = mode.fails(&verdict);
        failed += usize::from(failure);
        if failure || trace {
            println!("{label} #{count} {verdict:?} {expected:?} {actual:?} | {sql}");
        }
    }
    assert!(count > 0);
    println!("summary {label} catalog={catalog} mode={mode:?} cases={count} matched={matched} rejected={rejected} unsupported={unsupported} mismatched={mismatched} failed={failed}");
    assert_eq!(failed, 0, "{label}");
    unsupported
}

fn settings() -> (u64, usize) {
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
    let mut generator = generator(seed, wrong);
    let ddl = generator.create_table_sql(true);
    let label = format!("seed={seed} wrong={wrong}");
    let mut save = std::env::var_os("SAVE_CASES").map(|path| std::fs::File::create(path).unwrap());
    use std::io::Write;
    if let Some(file) = &mut save {
        writeln!(file, "{ddl}").unwrap();
    }
    let cases = (0..count).map(|_| {
        generator.wrong_args = wrong && generator.r.one_in(3);
        let case = generator.begin_case(true);
        let expr = generator.expression();
        let sql = format!("SELECT {expr} AS c{} LIMIT 1", case.from);
        if let Some(file) = &mut save {
            writeln!(file, "{sql}").unwrap();
        }
        sql
    });
    run(&label, &ddl, cases);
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
