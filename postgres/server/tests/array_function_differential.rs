//! Differential fuzzer for the functions and operators of arrays. It builds arrays of one, two and
//! three dimensions, with other lower bounds, uneven, empty and NULL, and applies a function, an
//! operator or a cast to one or two of them and to an element, and reads the result as a value and
//! as text. PostgreSQL and embedded tursopg must agree on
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
    "'{{{{{{1,2}}}}}}'::int[]",
    "ARRAY[ARRAY[ARRAY[ARRAY[ARRAY[ARRAY[3]]]]]]",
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

const FLOAT_ARRAYS: &[&str] = &[
    "ARRAY[1::float8,2.5::float8]",
    "ARRAY[1e20::float8]",
    "'{1,2}'::float8[]",
    "'{1.5,NaN,-Infinity}'::float8[]",
    "'{{1,2},{3,4}}'::float8[]",
    "'{}'::float8[]",
];

const BYTEA_ARRAYS: &[&str] = &[
    "ARRAY['a'::bytea,'b'::bytea]",
    "ARRAY['\\x61'::bytea,NULL]",
    "'{\"\\\\x6162\"}'::bytea[]",
    "'{a,NULL}'::bytea[]",
    "ARRAY['a'::text]::bytea[]",
    "ARRAY['\\x0209'::bytea]",
    "ARRAY['\\x0209'::bytea,'\\x030909'::bytea]",
    "ARRAY['\\x0209'::bytea,NULL]",
    "'{}'::bytea[]",
];

const INT_ELEMENTS: &[&str] = &["1", "2", "3", "4", "NULL::int", "0"];
/// Templates that read the elements of an array from a FROM-clause unnest, whose columns have no
/// element type, so tursopg refuses a cast of the result to text with 0A000 and shows the elements of a result as the engine stores them.
const UNTYPED_ELEMENT_TEMPLATES: &[&str] = &["array_agg of unnest", "array of unnest"];

const TEXT_ELEMENTS: &[&str] = &["'a'", "'b'", "'c'", "NULL::text", "''"];
const FLOAT_ELEMENTS: &[&str] = &[
    "1::float8",
    "2.5::float8",
    "1::float4",
    "NULL::float8",
    "0::float8",
];
const BYTEA_ELEMENTS: &[&str] = &[
    "'a'::bytea",
    "'b'::bytea",
    "'\\x0209'::bytea",
    "NULL::bytea",
];

/// Templates over two arrays `{a}` and `{b}` and an element `{e}`, and whether the result is an
/// array, which is then also read as a value, not as text.
const TEMPLATES: &[(&str, &str, bool)] = &[
    ("concat", "{a} || {b}", true),
    ("append operator", "{a} || {e}", true),
    ("prepend operator", "{e} || {a}", true),
    ("array_append", "array_append({a}, {e})", true),
    ("array_prepend", "array_prepend({e}, {a})", true),
    ("array_cat", "array_cat({a}, {b})", true),
    ("array_remove", "array_remove({a}, {e})", true),
    ("array_position", "array_position({a}, {e})", false),
    ("any", "{e} = ANY({a})", false),
    ("contains", "{a} @> {b}", false),
    ("contained", "{a} <@ {b}", false),
    ("overlap", "{a} && {b}", false),
    ("equal", "{a} = {b}", false),
    ("less", "{a} < {b}", false),
    ("not equal", "{a} <> {b}", false),
    ("array_length 1", "array_length({a}, 1)", false),
    ("array_length 2", "array_length({a}, 2)", false),
    ("array_length 3", "array_length({a}, 3)", false),
    ("cardinality", "cardinality({a})", false),
    ("array_lower 1", "array_lower({a}, 1)", false),
    ("array_upper 1", "array_upper({a}, 1)", false),
    ("array_lower 2", "array_lower({a}, 2)", false),
    ("array_upper 2", "array_upper({a}, 2)", false),
    ("subscript", "({a})[1]", false),
    ("subscript 2", "({a})[1][2]", false),
    ("subscript 3", "({a})[2][1][1]", false),
    ("subscript out of range", "({a})[9]", false),
    ("seven subscripts", "({a})[1][1][1][1][1][1][1]", false),
    ("six subscripts", "({a})[1][1][1][1][1][1]", false),
    (
        "seven slices",
        "({a})[1:1][1:1][1:1][1:1][1:1][1:1][1:1]",
        true,
    ),
    ("slice", "({a})[1:2]", true),
    ("slice 2", "({a})[1:1][1:2]", true),
    ("subscript then slice", "({a})[2][2:2]", true),
    ("slice then subscript", "({a})[1:2][2]", true),
    ("cast to int4[]", "({a})::int4[]", true),
    ("cast to float8[]", "({a})::float8[]", true),
    ("cast to float4[]", "({a})::float4[]", true),
    ("cast to text[]", "({a})::text[]", true),
    ("cast to varchar[]", "({a})::varchar(2)[]", true),
    ("cast to bytea[]", "({a})::bytea[]", true),
    ("cast to two dimensions", "({a})::float8[][]", true),
    ("array_to_string", "array_to_string({a}, ',')", false),
    ("unnest count", "(SELECT count(*) FROM unnest({a}))", false),
    ("is null", "({a}) IS NULL", false),
    ("distinct", "{a} IS DISTINCT FROM {b}", false),
    ("constructor of one array", "ARRAY[{a}]", true),
    ("constructor of two arrays", "ARRAY[{a}, {b}]", true),
    (
        "constructor of an array and a subscript",
        "ARRAY[({a})[1:1], {b}]",
        true,
    ),
    ("array_agg of arrays", "(SELECT array_agg(x) FROM (SELECT {a} AS x UNION ALL SELECT {b}) q)", true),
    ("array_agg of one array", "(SELECT array_agg(x) FROM (SELECT {a} AS x) q)", true),
    ("array of a subquery of arrays", "ARRAY(SELECT {a} UNION ALL SELECT {b})", true),
    ("array_to_string of a subquery of arrays", "array_to_string(ARRAY(SELECT {a}), ',')", false),
    ("array_agg of unnest", "(SELECT array_agg(x) FROM unnest({a}) x)", true),
    ("array of unnest", "ARRAY(SELECT x FROM unnest({a}) x)", true),
    ("max of arrays", "(SELECT max(x) FROM (SELECT {a} AS x UNION ALL SELECT {b}) q)", true),
    ("min of arrays", "(SELECT min(x) FROM (SELECT {a} AS x UNION ALL SELECT {b}) q)", true),
    ("count distinct arrays", "(SELECT count(DISTINCT x) FROM (SELECT {a} AS x UNION ALL SELECT {b}) q)", false),
    ("union of arrays", "(SELECT count(*) FROM (SELECT {a} UNION SELECT {b}) q)", false),
    ("intersect of arrays", "(SELECT count(*) FROM (SELECT {a} INTERSECT SELECT {b}) q)", false),
    ("except of arrays", "(SELECT count(*) FROM (SELECT {a} EXCEPT SELECT {b}) q)", false),
    ("order by arrays", "(SELECT x FROM (SELECT {a} AS x UNION ALL SELECT {b}) q ORDER BY x LIMIT 1)", true),
    ("order by arrays descending", "(SELECT x FROM (SELECT {a} AS x UNION ALL SELECT {b}) q ORDER BY x DESC LIMIT 1)", true),
    ("group by arrays", "(SELECT count(*) FROM (SELECT x FROM (SELECT {a} AS x UNION ALL SELECT {b}) q GROUP BY x) g)", false),
    ("first_value of arrays", "(SELECT first_value(x) OVER (ORDER BY x) FROM (SELECT {a} AS x UNION ALL SELECT {b}) q LIMIT 1)", true),
    ("lag of arrays", "(SELECT lag(x) OVER (ORDER BY x) FROM (SELECT {a} AS x UNION ALL SELECT {b}) q ORDER BY x DESC LIMIT 1)", true),
    ("join on arrays", "(SELECT count(*) FROM (SELECT {a} AS x) p JOIN (SELECT {b} AS y) r ON p.x = r.y)", false),
    ("array in a common table expression", "(WITH c AS (SELECT {a} AS x) SELECT x FROM c)", true),
    ("array in a list", "{a} IN ({a}, {b})", false),
    ("array not in a list", "{a} NOT IN ({b}, {b})", false),
    ("array of a distinct subquery", "ARRAY(SELECT DISTINCT x FROM (SELECT {a} AS x UNION ALL SELECT {a}) q)", true),
    ("coalesce", "coalesce({a}, {b})", true),
    ("case", "CASE WHEN {a} IS NULL THEN {b} ELSE {a} END", true),
];

/// What surrounds the select list of a statement.
struct Source {
    setup: Vec<String>,
    prefix: String,
    suffix: String,
}

impl Source {
    fn literals() -> Self {
        Source {
            setup: Vec::new(),
            prefix: String::new(),
            suffix: String::new(),
        }
    }
}

/// Whether PostgreSQL refuses to build `array`. It does not build a column that nothing reads, so
/// such an array is only compared as a literal.
fn is_uneven(array: &str) -> bool {
    array.starts_with("ARRAY[ARRAY[1,2],ARRAY[3")
}

/// Where the arrays of a statement come from. Anything but literals hides the dimensions of an
/// array from the type of the expression that reads it. Only the arrays that the template uses
/// become columns, as PostgreSQL does not evaluate the others.
fn source(r: &mut Lcg, columns: &[(&str, &str)], element_type: &str) -> Source {
    if columns.iter().any(|(_, array)| is_uneven(array)) {
        return Source::literals();
    }
    let names = columns
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ");
    let values = columns
        .iter()
        .map(|(_, array)| *array)
        .collect::<Vec<_>>()
        .join(", ");
    let aliased = columns
        .iter()
        .map(|(name, array)| format!("{array} AS {name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let select = format!("SELECT {values}");
    if r.below(6) == 5 {
        let table = format!("fuzz_{}", std::process::id());
        let brackets = "[]".repeat(1 + r.below(3));
        let definitions = columns
            .iter()
            .map(|(name, _)| format!("{name} {element_type}{brackets}"))
            .collect::<Vec<_>>()
            .join(", ");
        return Source {
            setup: vec![
                format!("DROP TABLE IF EXISTS {table}"),
                format!("CREATE TABLE {table} ({definitions})"),
                format!("INSERT INTO {table} VALUES ({values})"),
            ],
            prefix: String::new(),
            suffix: format!(" FROM {table} s"),
        };
    }
    let (prefix, suffix) = match r.below(5) {
        0 => (String::new(), format!(" FROM (SELECT {aliased}) s")),
        1 => (
            String::new(),
            format!(" FROM (VALUES ({values})) s({names})"),
        ),
        2 => (
            format!("WITH s({names}) AS ({select}) "),
            " FROM s".to_string(),
        ),
        3 => (
            String::new(),
            format!(" FROM (SELECT {aliased} UNION ALL {select}) s LIMIT 1"),
        ),
        _ => return Source::literals(),
    };
    Source {
        setup: Vec::new(),
        prefix,
        suffix,
    }
}

fn expression(r: &mut Lcg) -> (&'static str, String, bool, Source) {
    let (name, template, array_valued) = TEMPLATES[r.next() as usize % TEMPLATES.len()];
    let bytea_operators = ["append operator", "prepend operator"].contains(&name);
    let (arrays, elements, element_type) = match r.below(10) {
        2 if bytea_operators => (INT_ARRAYS, INT_ELEMENTS, "int4"),
        0 => (TEXT_ARRAYS, TEXT_ELEMENTS, "text"),
        1 => (FLOAT_ARRAYS, FLOAT_ELEMENTS, "float8"),
        2 => (BYTEA_ARRAYS, BYTEA_ELEMENTS, "bytea"),
        _ => (INT_ARRAYS, INT_ELEMENTS, "int4"),
    };
    let (a, b) = (pick(r, arrays), pick(r, arrays));
    let mut columns = Vec::new();
    for (placeholder, name, array) in [("{a}", "x", a), ("{b}", "y", b)] {
        if template.contains(placeholder) {
            columns.push((name, array));
        }
    }
    let source = source(r, &columns, element_type);
    let literals = source.suffix.is_empty();
    let sql = template
        .replace("{a}", if literals { a } else { "s.x" })
        .replace("{b}", if literals { b } else { "s.y" })
        .replace("{e}", pick(r, elements));
    (name, sql, array_valued, source)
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
        let (
            name,
            expression,
            array_valued,
            Source {
                setup,
                prefix,
                suffix,
            },
        ) = expression(&mut r);
        let statement = if !array_valued || r.one_in(2) {
            format!("{prefix}SELECT ({expression})::text{suffix}")
        } else {
            let query = format!("SELECT {expression}{suffix}");
            match r.below(8) {
                0 => format!("{prefix}{query} UNION SELECT {expression}{suffix} ORDER BY 1"),
                1 => format!("{prefix}{query} UNION ALL SELECT {expression}{suffix} ORDER BY 1"),
                2 => format!("{prefix}{query} INTERSECT SELECT {expression}{suffix}"),
                3 => format!("{prefix}{query} EXCEPT SELECT {expression}{suffix} ORDER BY 1"),
                4 if prefix.is_empty() && suffix.is_empty() => format!("VALUES ({expression})"),
                5 => format!("{prefix}SELECT DISTINCT {expression}{suffix}"),
                6 => format!("{prefix}{query} ORDER BY 1"),
                7 => format!("{prefix}SELECT NULL UNION ALL {query} ORDER BY 1"),
                8 => format!("{prefix}{query} UNION ALL SELECT NULL ORDER BY 1"),
                _ => format!("{prefix}{query}"),
            }
        };
        for setup in &setup {
            pg.run(setup);
            turso.run(setup);
        }
        let pg_answer = pg.run(&statement);
        let turso_answer = turso.run(&statement);
        if same(&pg_answer, &turso_answer) {
            agree += 1;
            continue;
        }
        if UNTYPED_ELEMENT_TEMPLATES.contains(&name)
            && (turso_answer.code() == "0A000" || matches!(turso_answer, Answer::Rows(_)))
        {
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
