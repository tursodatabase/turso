//! Differential fuzzer for the functions and operators of arrays. It builds arrays of one, two and
//! three dimensions, with other lower bounds, uneven, empty and NULL, and applies a function or an
//! operator to one or two of them and to an element. PostgreSQL and embedded tursopg must agree on
//! whether the statement succeeds, on the SQLSTATE when it fails, and on the value it gives.
//! PostgreSQL is the judge, so the test holds no expected value. A divergence is fixed with a
//! deterministic test in pg-sqltests.
//!
//! The test skips when PG_DSN is not set:
//!
//!   ./postgres/conformance/with-postgres.sh \
//!       cargo test -p turso_pg_server --test array_function_differential -- --nocapture
//!
//! SEED=<n> GEN_CASES=<n> reproduces a run. Divergences are grouped by the function, so one root
//! cause reads as one group.

mod common;

use common::{pick, pick_seed, Answer, Lcg, Postgres, Turso};
use std::collections::BTreeMap;
use turso_pg_client::ConnParams;

const INT_ARRAYS: &[&str] = &[
    "ARRAY[1,2,3]",
    "ARRAY[3]",
    "ARRAY[1,NULL,3]",
    "ARRAY[2,2]",
    "'{}'::int[]",
    "NULL::int[]",
    "ARRAY[ARRAY[1,2],ARRAY[3,4]]",
    "ARRAY[ARRAY[1,2]]",
    "ARRAY[ARRAY[1],ARRAY[2],ARRAY[3]]",
    "ARRAY[ARRAY[ARRAY[1,2],ARRAY[3,4]],ARRAY[ARRAY[5,6],ARRAY[7,8]]]",
    "ARRAY[ARRAY[1,2],ARRAY[3]]",
    "ARRAY[ARRAY[1,2],ARRAY[3,4,5]]",
    "'{{1,2},{3,4}}'::int[]",
    "'{{1,2,3},{4,5,6}}'::int[]",
    "'[0:2]={1,2,3}'::int[]",
    "'[2:3]={5,6}'::int[]",
    "'[1:2][0:1]={{1,2},{3,4}}'::int[]",
    "'{{}}'::int[]",
];

const TEXT_ARRAYS: &[&str] = &[
    "ARRAY['a','b']",
    "ARRAY['b']",
    "ARRAY['a',NULL]",
    "'{}'::text[]",
    "NULL::text[]",
    "ARRAY[ARRAY['a','b'],ARRAY['c','d']]",
    "'{{a,b},{c,d}}'::text[]",
];

const INT_ELEMENTS: &[&str] = &["1", "2", "3", "4", "NULL::int", "0"];
const TEXT_ELEMENTS: &[&str] = &["'a'", "'b'", "'c'", "NULL::text", "''"];

/// Templates over two arrays `{a}` and `{b}` and an element `{e}`.
const TEMPLATES: &[(&str, &str)] = &[
    ("concat", "{a} || {b}"),
    ("append operator", "{a} || {e}"),
    ("prepend operator", "{e} || {a}"),
    ("array_append", "array_append({a}, {e})"),
    ("array_prepend", "array_prepend({e}, {a})"),
    ("array_cat", "array_cat({a}, {b})"),
    ("array_remove", "array_remove({a}, {e})"),
    ("array_position", "array_position({a}, {e})"),
    ("any", "{e} = ANY({a})"),
    ("contains", "{a} @> {b}"),
    ("contained", "{a} <@ {b}"),
    ("overlap", "{a} && {b}"),
    ("equal", "{a} = {b}"),
    ("less", "{a} < {b}"),
    ("not equal", "{a} <> {b}"),
    ("array_length 1", "array_length({a}, 1)"),
    ("array_length 2", "array_length({a}, 2)"),
    ("array_length 3", "array_length({a}, 3)"),
    ("cardinality", "cardinality({a})"),
    ("array_lower 1", "array_lower({a}, 1)"),
    ("array_upper 1", "array_upper({a}, 1)"),
    ("array_lower 2", "array_lower({a}, 2)"),
    ("array_upper 2", "array_upper({a}, 2)"),
    ("subscript", "({a})[1]"),
    ("subscript 2", "({a})[1][2]"),
    ("subscript 3", "({a})[2][1][1]"),
    ("subscript out of range", "({a})[9]"),
    ("slice", "({a})[1:2]"),
    ("slice 2", "({a})[1:1][1:2]"),
    ("array_to_string", "array_to_string({a}, ',')"),
    ("unnest count", "(SELECT count(*) FROM unnest({a}))"),
    ("is null", "({a}) IS NULL"),
    ("distinct", "{a} IS DISTINCT FROM {b}"),
    ("coalesce", "coalesce({a}, {b})"),
    ("case", "CASE WHEN {a} IS NULL THEN {b} ELSE {a} END"),
];

fn expression(r: &mut Lcg) -> (&'static str, String) {
    let (name, template) = TEMPLATES[r.next() as usize % TEMPLATES.len()];
    let text = r.one_in(5);
    let arrays = if text { TEXT_ARRAYS } else { INT_ARRAYS };
    let elements = if text { TEXT_ELEMENTS } else { INT_ELEMENTS };
    let sql = template
        .replace("{a}", pick(r, arrays))
        .replace("{b}", pick(r, arrays))
        .replace("{e}", pick(r, elements));
    (name, sql)
}

fn describe(answer: &Answer) -> String {
    match answer {
        Answer::Rows(rows) => format!("{rows:?}"),
        Answer::Error { sqlstate, message } => format!("error {sqlstate} ({message})"),
    }
}

fn same(pg: &Answer, turso: &Answer) -> bool {
    match (pg, turso) {
        (Answer::Error { sqlstate: a, .. }, Answer::Error { sqlstate: b, .. }) => a == b,
        _ => pg == turso,
    }
}

#[test]
fn array_function_differential_sweep() {
    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN not set; skipping differential array function sweep");
        return;
    };
    let seed = pick_seed();
    let count: usize = match std::env::var("GEN_CASES") {
        Ok(count) => count.parse().expect("GEN_CASES must be a number"),
        Err(_) => 512,
    };
    println!("seed: {seed}");
    println!(
        "rerun: SEED={seed} GEN_CASES={count} ./postgres/conformance/with-postgres.sh \
         cargo test -p turso_pg_server --test array_function_differential -- --nocapture"
    );

    let params = ConnParams::parse(&dsn).unwrap();
    let mut pg = Postgres::connect(&params);
    let mut turso = Turso::open();

    let mut r = Lcg(seed);
    let mut agree = 0;
    let mut divergences: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for _ in 0..count {
        let (name, expression) = expression(&mut r);
        let statement = format!("SELECT ({expression})::text");
        let pg_answer = pg.run(&statement);
        let turso_answer = turso.run(&statement);
        if same(&pg_answer, &turso_answer) {
            agree += 1;
            continue;
        }
        let kind = match (&pg_answer, &turso_answer) {
            (Answer::Rows(_), Answer::Rows(_)) => format!("{name}: different value"),
            _ => format!("{name}: {} -> {}", pg_answer.code(), turso_answer.code()),
        };
        divergences.entry(kind).or_default().push(format!(
            "{statement}\n        postgres: {}\n        tursopg:  {}",
            describe(&pg_answer),
            describe(&turso_answer)
        ));
    }

    println!("\n{agree} cases agree");
    if divergences.is_empty() {
        return;
    }
    let mut groups: Vec<_> = divergences.iter().collect();
    groups.sort_by_key(|(_, examples)| std::cmp::Reverse(examples.len()));
    for (kind, examples) in &groups {
        println!("\n{} x {kind}", examples.len());
        for example in examples.iter().take(2) {
            println!("    {example}");
        }
    }
    panic!(
        "{} divergence(s) from PostgreSQL in {} group(s); rerun with SEED={seed} GEN_CASES={count}. \
         Fix the root cause and pin it with a test in pg-sqltests.",
        divergences.values().map(Vec::len).sum::<usize>(),
        groups.len()
    );
}
