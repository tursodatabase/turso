//! Compares the bytes that tursopg stores for a value with the bytes in the table page of a
//! PostgreSQL server.
//!
//!     make -C postgres/conformance run-storage-fuzzer
//!
//! For each built-in type that a table of tursopg can have, except `pg_node_tree`, and for some user
//! types, the test inserts the same values into both programs ([samples]). It reads the page of
//! PostgreSQL with the extension `pageinspect` ([server]). From those bytes and the differences that
//! the documentation of `functions/datum.rs` lists, it makes the value that tursopg must store
//! ([layouts]), and compares it with
//!
//! - the value that `SELECT` gives, and
//! - the value that tursopg makes from the binary form that a client sends.
//!
//! So a difference that is not in the list fails the test. The test does not read the database
//! file, so it does not see how the engine writes a value into a record.
//!
//! SEED and GEN_CASES (random values for each type) control the values.

use std::collections::{BTreeMap, BTreeSet};

use turso_core::ast::{DialectType, TypeId, TypeMod};
use turso_core::Value;

use super::generator::Lcg;
use super::live_pg::LivePg;
use super::{open, pg_fixture};
use crate::Connection;
use layouts::{as_tursopg_receives, as_tursopg_stores, stored, Stored};
use samples::{quoted, samples_of, Sample};
use server::{column_types, postgres_rows, rows, ColumnType, Types};

mod expressions;
mod layouts;
mod samples;
mod server;

/// The types for which `CREATE TABLE` of tursopg fails with SQLSTATE 0A000. The test fails when
/// tursopg refuses another type, and when it accepts one of these.
#[rustfmt::skip]
const REFUSED_TYPES: &[&str] = &[
    "xml", "xml[]", "jsonpath", "jsonpath[]",
    "regoper", "regoper[]", "regoperator", "regoperator[]", "regcollation", "regcollation[]",
    "regconfig", "regconfig[]", "regdictionary", "regdictionary[]",
    "tsvector", "tsvector[]", "tsquery", "tsquery[]", "gtsvector", "gtsvector[]",
    "txid_snapshot", "txid_snapshot[]", "pg_snapshot", "pg_snapshot[]",
    "pg_ndistinct", "pg_dependencies", "pg_mcv_list",
    "pg_brin_bloom_summary", "pg_brin_minmax_multi_summary",
    "int4range", "int4range[]", "int4multirange", "int4multirange[]",
    "int8range", "int8range[]", "int8multirange", "int8multirange[]",
    "numrange", "numrange[]", "nummultirange", "nummultirange[]",
    "daterange", "daterange[]", "datemultirange", "datemultirange[]",
    "tsrange", "tsrange[]", "tsmultirange", "tsmultirange[]",
    "tstzrange", "tstzrange[]", "tstzmultirange", "tstzmultirange[]",
];

/// The values that PostgreSQL stores and tursopg refuses with SQLSTATE 0A000. The test fails when
/// tursopg accepts one of these, too.
const REFUSED_VALUES: &[&str] = &[
    // PostgreSQL stores the byte, which is not a character of UTF8. A `bpchar` of tursopg is a text.
    r#"''::"char"::bpchar"#,
    r#"'\377'::"char"::bpchar"#,
];

/// An enum, and a domain over a type of each form.
const USER_TYPES: &str = "
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
    CREATE DOMAIN moods AS mood;
    CREATE DOMAIN small AS int2;
    CREATE DOMAIN label AS text;
    CREATE DOMAIN amount AS numeric(12, 3);
    CREATE DOMAIN place AS point;
    CREATE DOMAIN ratio AS float4";

/// The two programs that the test compares.
struct Programs {
    pg: LivePg,
    tursopg: Connection,
    types: Types,
}

#[test]
#[ignore = "requires PG_DSN"]
fn stored_bytes_agree_with_postgres() {
    let seed = number_from_env("SEED", 42);
    let random_values = number_from_env("GEN_CASES", 60) as usize;
    println!("seed: {seed}");
    let mut r = Lcg(seed);

    let programs = connect();
    let mut report = Report::default();
    let columns = column_types(&programs.pg);
    for (oid, typname) in types_of_tursopg(&programs.tursopg) {
        if !columns.iter().any(|column| column.oid == oid) {
            report.problem(&typname, "the test does not have this type".into());
        }
    }
    for column in columns {
        let create = format!("CREATE TABLE stored (x {})", column.name);
        if let Err(error) = programs.tursopg.execute(&create) {
            if error.sqlstate == "0A000" {
                report.refused_types.insert(column.name);
            } else {
                report.problem(&column.name, format!("{create}: {error}"));
            }
            continue;
        }
        match samples_of(&column, &mut r, random_values) {
            Some(samples) => {
                create_in_postgres(&programs, &column, &create);
                compare_column(&programs, &column, &samples, &mut report);
                programs.pg.query("DROP TABLE stored").unwrap();
            }
            None => report.problem(&column.name, "samples.rs has no values of this type".into()),
        }
        programs.tursopg.execute("DROP TABLE stored").unwrap();
    }
    report.finish();
}

fn number_from_env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |text| {
        text.parse()
            .unwrap_or_else(|_| panic!("{name} is not a number: {text}"))
    })
}

fn connect() -> Programs {
    let pg = LivePg::connect_from_env().expect("PG_DSN must name PostgreSQL 18");
    pg_fixture(&pg, USER_TYPES);
    pg.query("CREATE EXTENSION IF NOT EXISTS pageinspect SCHEMA public")
        .expect("the server has the extension pageinspect");
    let tursopg = open();
    tursopg.execute(USER_TYPES).expect("tursopg has the types");

    // The settings that change how the two programs read the texts of the samples.
    let utc = "SET TimeZone = 'UTC'";
    pg.query(utc).unwrap();
    pg.query("SET lc_monetary = 'C'").unwrap();
    tursopg.execute(utc).unwrap();

    let types = Types::read(&pg, &tursopg);
    Programs { pg, tursopg, types }
}

/// The oid and the name of each type in pg_catalog of tursopg that a column can have. The test takes
/// its types from the server, so this shows a type that it left out.
fn types_of_tursopg(tursopg: &Connection) -> Vec<(u32, String)> {
    let sql = "
        SELECT t.oid, t.typname FROM pg_type t LEFT JOIN pg_type e ON e.typarray = t.oid
        WHERE t.typnamespace = 'pg_catalog'::regnamespace AND t.typtype NOT IN ('c', 'p')
          AND (e.oid IS NULL OR e.typtype NOT IN ('c', 'p')) AND t.typname <> 'pg_node_tree'";
    let types = tursopg.prepare(sql).unwrap().run_collect_rows().unwrap();
    let types: Vec<(u32, String)> = types
        .iter()
        .map(|row| match (stored(&row[0]), stored(&row[1])) {
            (Stored::Integer(oid), Stored::Text(typname)) => (oid as u32, typname),
            _ => panic!("{row:?} is not an oid and a name"),
        })
        .collect();
    assert!(!types.is_empty());
    types
}

fn create_in_postgres(programs: &Programs, column: &ColumnType, create: &str) {
    programs.pg.query(create).unwrap();
    // PostgreSQL does not compress a value then, and stores a large one in the TOAST table.
    if programs.types.of(column.oid).toastable {
        programs
            .pg
            .query("ALTER TABLE stored ALTER COLUMN x SET STORAGE EXTERNAL")
            .unwrap();
    }
}

/// Inserts each sample into the table `stored` of both programs and compares the bytes.
fn compare_column(
    programs: &Programs,
    column: &ColumnType,
    samples: &[Sample],
    report: &mut Report,
) {
    let inserted = insert(programs, column, samples, report);
    let ours = programs
        .tursopg
        .prepare("SELECT x FROM stored")
        .and_then(|mut statement| statement.run_collect_rows());
    let ours = match ours {
        Ok(ours) => ours,
        Err(error) => {
            report.problem(&column.name, format!("SELECT x FROM stored: {error}"));
            return;
        }
    };
    // A scan gives the rows in the order of the INSERT statements.
    assert_eq!(ours.len(), inserted.len());
    let theirs = postgres_rows(&programs.pg, programs.types.of(column.oid).typlen);
    let received = received_rows(programs, column);

    let (mut compared, mut compared_received) = (0, 0);
    for (Inserted { sql, ctid }, ours) in inserted.iter().zip(ours) {
        let Some(ctid) = ctid else {
            continue;
        };
        let mut compare = |how: &str, expected: Stored, ours: Stored| {
            if ours != expected {
                let theirs = theirs[ctid].as_deref().map_or("NULL".into(), hex::encode);
                report.problem(
                    &column.name,
                    format!(
                        "{sql}\n  PostgreSQL {theirs}\n  expected   {expected}\n  {how:<10} {ours}"
                    ),
                );
            }
        };
        let Some(bytes) = &theirs[ctid] else {
            compare("stored", Stored::Null, stored(&ours[0]));
            continue;
        };
        compared += 1;
        let expected = as_tursopg_stores(bytes, column.oid, &programs.types);
        compare("stored", expected.in_a_record(), stored(&ours[0]));
        match received.as_ref().and_then(|received| received.get(ctid)) {
            Some(Ok(value)) => {
                compared_received += 1;
                let expected = as_tursopg_receives(bytes, column.oid, &programs.types);
                compare(
                    "received",
                    expected.in_a_record(),
                    stored(value).in_a_record(),
                );
            }
            Some(Err(error)) => {
                report.problem(&column.name, format!("{sql}: the binary form: {error}"));
            }
            None => {}
        }
    }
    if compared == 0 {
        report.problem(&column.name, "no value was compared".into());
    }
    if received.is_some() && compared_received == 0 {
        report.problem(&column.name, "no binary form was compared".into());
    }
    report.compared.insert(column.name.clone(), compared);
    report.compared_received += compared_received;
}

/// A row that tursopg stored.
struct Inserted<'a> {
    /// The expression of the value.
    sql: &'a str,
    /// The place of the row in the table of PostgreSQL, such as `(0,1)`. None when PostgreSQL
    /// refused the value.
    ctid: Option<String>,
}

/// Inserts each sample into both programs. Returns the rows of tursopg, in their order.
fn insert<'a>(
    programs: &Programs,
    column: &ColumnType,
    samples: &'a [Sample],
    report: &mut Report,
) -> Vec<Inserted<'a>> {
    let mut inserted = Vec::new();
    // Whether both programs stored a value of the operator.
    let mut operators = BTreeMap::new();
    for Sample {
        sql,
        can_fail,
        operator,
    } in samples
    {
        let insert = format!("INSERT INTO stored SELECT {sql}");
        let theirs = insert_in_postgres(&programs.pg, &insert);
        let ours = programs.tursopg.execute(&insert);
        let ours = ours.map_err(|error| error.sqlstate.to_string());
        if let Some(operator) = operator {
            *operators.entry(operator).or_insert(false) |= theirs.is_ok() && ours.is_ok();
        }
        let problem = match (&theirs, &ours) {
            (Ok(_), Err(ours)) if ours == "0A000" && REFUSED_VALUES.contains(&sql.as_str()) => None,
            (Ok(_), Ok(())) if REFUSED_VALUES.contains(&sql.as_str()) => {
                Some("tursopg stores this value: remove it from REFUSED_VALUES".into())
            }
            (Ok(_), Ok(())) => None,
            (Err(theirs), Err(ours)) if theirs == ours || ours == "0A000" => {
                *report
                    .refused_by_both
                    .entry(column.name.clone())
                    .or_default() += 1;
                (!can_fail).then(|| format!("both programs refuse this value, with {theirs}"))
            }
            _ => Some(format!(
                "PostgreSQL gives {theirs:?}, tursopg gives {ours:?}"
            )),
        };
        if let Some(problem) = problem {
            report.problem(&column.name, format!("{sql}: {problem}"));
        }
        match (theirs, ours) {
            (theirs, Ok(())) => inserted.push(Inserted {
                sql,
                ctid: theirs.ok(),
            }),
            (Ok(ctid), Err(_)) => {
                let delete = format!("DELETE FROM stored WHERE ctid = '{ctid}'");
                programs.pg.query(&delete).unwrap();
            }
            (Err(_), Err(_)) => {}
        }
    }
    for (operator, was_stored) in operators {
        // The results of an operator can all be too large for a type modifier.
        if !was_stored && !column.has_modifier {
            report.problem(&column.name, format!("no value of `{operator}` was stored"));
        }
    }
    inserted
}

/// Runs `insert` and returns the ctid of its row, or the SQLSTATE of its error.
fn insert_in_postgres(pg: &LivePg, insert: &str) -> Result<String, String> {
    let sql = format!("SAVEPOINT one; {insert} RETURNING ctid; RELEASE one");
    match pg.query(&sql) {
        Ok(mut rows) => Ok(rows.remove(0).remove(0).expect("a row has a ctid")),
        Err(error) => {
            // There is no savepoint when PostgreSQL cannot parse `sql`.
            pg.query("ROLLBACK TO one; RELEASE one")
                .unwrap_or_else(|_| panic!("{sql}: {}", error.message));
            Err(error.sqlstate)
        }
    }
}

/// What tursopg makes from the binary form that a client sends for each value of the table
/// `stored` of the server, by the ctid of the row. The receive function of a type makes its
/// stored bytes in code of its own.
///
/// None for a type that the test cannot send:
/// - `aclitem` has no send function, and SQL cannot call the one of `refcursor`,
/// - the receive function gets no type modifier here,
/// - the binary form of an array of a user type has the oid of that type, which is not the same in
///   the two programs.
fn received_rows(
    programs: &Programs,
    column: &ColumnType,
) -> Option<BTreeMap<String, turso_core::Result<Value>>> {
    let base = column.base.as_str();
    let has_no_send_function = base == "aclitem" || base == "refcursor" && !column.is_array;
    if has_no_send_function || column.has_modifier || column.is_user_type {
        return None;
    }
    let send = format!(
        "SELECT typsend::oid::regproc FROM pg_type WHERE oid = {}",
        column.oid
    );
    let [send] = rows(&programs.pg, &send).remove(0);
    let ty = DialectType {
        id: TypeId(column.oid),
        modifier: TypeMod(-1),
    };
    // The receive functions of the vector types refuse an empty vector.
    let has_empty_vector = match (base, column.is_array) {
        ("int2vector" | "oidvector", false) => "x::text = ''",
        ("int2vector" | "oidvector", true) => "x::text LIKE '%\"\"%'",
        _ => "false",
    };
    let sent = format!(
        "SELECT ctid, encode({send}(x), 'hex') FROM stored
         WHERE x IS NOT NULL AND NOT {has_empty_vector}"
    );
    let received = rows(&programs.pg, &sent).into_iter().map(|[ctid, sent]| {
        let sent = hex::decode(sent).unwrap();
        let value = crate::values::binary_value(&sent, ty, programs.tursopg.inner());
        (ctid, value)
    });
    Some(received.collect())
}

/// What the test found. A problem does not stop the test. Each map has the name of the column type
/// as its key.
#[derive(Default)]
struct Report {
    /// The number of values whose bytes were compared, without each NULL.
    compared: BTreeMap<String, usize>,
    /// The number of values whose binary form was compared.
    compared_received: usize,
    refused_by_both: BTreeMap<String, usize>,
    refused_types: BTreeSet<String>,
    problems: BTreeMap<String, Vec<String>>,
}

impl Report {
    fn problem(&mut self, type_name: &str, problem: String) {
        let problems = self.problems.entry(type_name.to_string()).or_default();
        problems.push(problem);
    }

    /// Prints what was compared, and fails if there is a problem.
    fn finish(mut self) {
        self.check_refused_types();

        println!("types that tursopg refuses: {:?}", self.refused_types);
        println!(
            "values that both programs refuse: {:?}",
            self.refused_by_both
        );
        println!("{} binary forms compared", self.compared_received);
        println!(
            "{} values of {} types compared: {:?}",
            self.compared.values().sum::<usize>(),
            self.compared.len(),
            self.compared
        );
        const SHOWN: usize = 2;
        for (type_name, problems) in &self.problems {
            println!("\n{type_name}: {} problems", problems.len());
            for problem in problems.iter().take(SHOWN) {
                println!("  {problem}");
            }
            if problems.len() > SHOWN {
                println!("  ...");
            }
        }
        let types: Vec<&String> = self.problems.keys().collect();
        assert!(types.is_empty(), "problems with the types {types:?}");
    }

    fn check_refused_types(&mut self) {
        let listed: BTreeSet<String> = REFUSED_TYPES.iter().map(|name| name.to_string()).collect();
        let refused = self.refused_types.clone();
        for name in refused.difference(&listed) {
            self.problem(
                name,
                "tursopg refuses this type. Is it a regression?".into(),
            );
        }
        for name in listed.difference(&refused) {
            self.problem(
                name,
                "tursopg does not refuse this type: remove it from REFUSED_TYPES".into(),
            );
        }
    }
}

/// Values of each type that has PostgreSQL's bytes in a blob, with those bytes, which come from
/// `heap_page_items` of PostgreSQL 18.7. They have no varlena header. The unit tests of `arrayfuncs`
/// and `jsonb` have the bytes of our own layouts.
#[rustfmt::skip]
const SAME_BYTES: &[(&str, &str, &str)] = &[
    ("numeric", "0", "0080"),
    ("numeric", "-12345.678", "81a1010029097c1a"),
    ("numeric", "1e256", "000040000100"),
    ("numeric", "1e-64", "4000f0ff0100"),
    ("numeric", "NaN", "00c0"),
    ("numeric", "-Infinity", "00f0"),
    ("bit(11)", "10110111011", "0b000000b760"),
    ("bit varying", "101", "03000000a0"),
    ("aclitem", "=r/postgres", "000000000a0000000200000000000000"),
    ("aclitem", "postgres=r*w/postgres", "0a0000000a0000000600000002000000"),
    ("path", "[(1,2),(3,4)]", "020000000000000000000000000000000000f03f000000000000004000000000000008400000000000001040"),
    ("path", "((1,2),(3,4))", "020000000100000000000000000000000000f03f000000000000004000000000000008400000000000001040"),
    ("polygon", "((1,2),(3,5),(4,0))", "0300000000000000000010400000000000001440000000000000f03f0000000000000000000000000000f03f00000000000000400000000000000840000000000000144000000000000010400000000000000000"),
    ("point", "(1,2)", "000000000000f03f0000000000000040"),
    ("lseg", "[(1,2),(3,4)]", "000000000000f03f000000000000004000000000000008400000000000001040"),
    ("box", "(1,2),(3,4)", "00000000000008400000000000001040000000000000f03f0000000000000040"),
    ("line", "{1,2,3}", "000000000000f03f00000000000000400000000000000840"),
    ("circle", "<(1,2),3>", "000000000000f03f00000000000000400000000000000840"),
    ("interval", "1 mon 2 days 00:00:03", "c0c62d00000000000200000001000000"),
    ("timetz", "01:00:00+02", "00a493d600000000e0e3ffff"),
    ("tid", "(65537,2)", "010001000200"),
    ("uuid", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "a0eebc999c0b4ef8bb6d6bb9bd380a11"),
    ("inet", "10.0.0.1/8", "02080a000001"),
    ("inet", "fe80::1/10", "030afe800000000000000000000000000001"),
    ("cidr", "10.0.0.0/8", "02080a000000"),
    ("macaddr", "08:00:2b:01:02:03", "08002b010203"),
    ("macaddr8", "08:00:2b:01:02:03:04:05", "08002b0102030405"),
    ("bytea", "\\x0102ff", "0102ff"),
];

/// Compares some values without a server.
#[test]
fn the_same_bytes_as_postgres() {
    let conn = open();
    for (type_name, text, bytes) in SAME_BYTES {
        let value = conn
            .prepare(format!("SELECT {}::{type_name}", quoted(text)))
            .and_then(|mut statement| statement.run_collect_rows())
            .unwrap()
            .remove(0)
            .remove(0);
        assert_eq!(stored(&value).to_string(), *bytes, "{type_name} {text}");
    }
}
