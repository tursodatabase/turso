//! Inputs shared with the separate execution test for pg_typeof.
//! Keep a single row. Each expression can be evaluated as well as described.

use super::generator::Lcg;

pub const TABLE: &str = "TABLE ty(i int, b bigint, t text, flag bool, n numeric, a int[])";
pub const ROW: &str = "INSERT INTO ty VALUES(7, 31, 'xy', true, 2.50, ARRAY[1,2])";

pub struct Case {
    pub expression: String,
    pub from: &'static str,
}

impl Case {
    pub fn reference(&self, pg: &super::live_pg::LivePg) -> (u32, u32) {
        // Only the bounded, side-effect-free generator is evaluated on the reference.
        let sql = format!(
            "PREPARE result AS {};
             SELECT result_types[1]::oid FROM pg_prepared_statements WHERE name='result';
             DEALLOCATE result;
             SELECT pg_catalog.pg_typeof({})::oid FROM {}",
            self.sql(),
            self.expression,
            self.from
        );
        let rows = pg
            .query(&sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        assert_eq!(rows.len(), 2, "{sql}");
        let oid = |i: usize| rows[i][0].as_ref().unwrap().parse().unwrap();
        (oid(0), oid(1))
    }

    pub fn sql(&self) -> String {
        format!("SELECT {} AS v FROM {}", self.expression, self.from)
    }

    pub fn probe(&self) -> String {
        format!(
            "SELECT pg_catalog.pg_typeof({}) FROM {}",
            self.expression, self.from
        )
    }
}

pub fn generate(r: &mut Lcg, index: usize) -> Case {
    let from = *r.pick(&[
        "ty",
        "ty AS s",
        "(SELECT * FROM ty) AS s",
        "ty CROSS JOIN (SELECT 1 AS k) AS extra",
    ]);
    let depth = 1 + r.below(4);
    let x = integer(r, depth);
    let y = integer(r, depth - 1);
    let text = string(r, depth);
    let k = r.below(400);
    let expression = match index % 39 {
        0 => x,
        1 => text,
        2 => format!(
            "({x}) {} ({y})",
            r.pick(&["+", "-", "*", "=", "<>", "<", ">="])
        ),
        3 => format!("CASE WHEN flag THEN {x} ELSE {k}::bigint END"),
        4 => format!("coalesce(NULL, {x}, {k})"),
        5 => format!("NULLIF({x}, {y})"),
        6 => format!("ARRAY[{x}, {y}, NULL]"),
        7 => format!("(ARRAY[{x}, {y}])[{}]", r.below(3) + 1),
        8 => format!("(SELECT {x})"),
        9 => format!("({x}) BETWEEN -1 AND {k}"),
        10 => format!("({x}) IN ({k}, {y}, NULL)"),
        11 => format!("({x}) IS {}NULL", if r.one_in(2) { "" } else { "NOT " }),
        12 => format!("{}({x})", r.pick(&["min", "max", "sum", "count", "avg"])),
        13 => format!("{}({x}) OVER ()", r.pick(&["min", "max", "sum", "count"])),
        14 => format!(
            "({x})::{}",
            r.pick(&["int", "bigint", "numeric", "text", "float8", "float4"])
        ),
        15 => format!("({x}) + {}.{}", k, r.below(1000)),
        16 => format!("({x}) {} NULL", r.pick(&["+", "-", "=", "<"])),
        17 => format!("length({text})"),
        18 => format!(
            "'{}'::{}",
            k,
            r.pick(&["int2", "numeric", "bigint", "text", "varchar(8)"])
        ),
        19 => format!("CASE WHEN ({x}) > {k} THEN {text} ELSE NULL END"),
        20 => format!("({x}) + b"),
        21 => format!("date '2001-01-01' + {k}"),
        22 => format!("pg_typeof({x})"),
        23 => format!("EXISTS (SELECT 1 WHERE {x} > {k})"),
        24 => format!("(SELECT coalesce({x}, {k}::bigint))"),
        25 => format!("CASE WHEN flag THEN {k}.25 ELSE {x} END"),
        26 => format!("coalesce({k}::smallint, b, n)"),
        27 => format!("NULLIF({x}, {k}::bigint)"),
        28 => format!("ARRAY[{x}, {k}::bigint]"),
        29 => format!("({text}) = 'a{k}'"),
        30 => format!("CAST(({x}) AS numeric(12,2))"),
        31 => format!("({x}) + {k}::float8"),
        32 => format!("({x}) = ANY(ARRAY[{k}, 1, NULL])"),
        33 => format!("lower(upper({text})) || t"),
        34 => format!("coalesce((SELECT {text}), 's{k}')"),
        35 => format!("({x}) <> ALL(ARRAY[{k}, 1, NULL])"),
        36 => format!("ROW({x}, {text}) IS NOT NULL"),
        37 => format!("({text}) NOT ILIKE 'a%'"),
        _ => r
            .pick(&[
                "'001'",
                "NULL",
                "NULL::int",
                "true",
                "2147483648",
                "-2147483648",
                "9223372036854775808",
                "a",
                "n",
                "b",
                "t",
                "flag",
                "CURRENT_DATE",
                "now()",
                "count(*)",
            ])
            .to_string(),
    };
    Case { expression, from }
}

fn integer(r: &mut Lcg, depth: usize) -> String {
    let k = r.below(100);
    if depth == 0 {
        return match r.below(5) {
            0 => "i".into(),
            1 => "NULL::integer".into(),
            2 => format!("'-{k}'::int"),
            _ => k.to_string(),
        };
    }
    let arg = integer(r, depth - 1);
    match r.below(6) {
        0 => format!("abs({arg})"),
        1 => format!("coalesce({arg}, i)"),
        2 => format!("CASE WHEN flag THEN {arg} ELSE {k} END"),
        3 => format!("NULLIF({arg}, {k})"),
        _ => format!("(({arg}) {} {k})", r.pick(&["+", "-"])),
    }
}

fn string(r: &mut Lcg, depth: usize) -> String {
    let k = r.below(100);
    if depth == 0 {
        return r.pick(&["t", "'a'::text", "NULL::text"]).to_string();
    }
    let arg = string(r, depth - 1);
    match r.below(4) {
        0 => format!("lower({arg})"),
        1 => format!("upper({arg})"),
        2 => format!("coalesce({arg}, '{k}')"),
        _ => format!("({arg} || '{k}')"),
    }
}

/// Exercise both directions of inference, including parameters whose first
/// appearance gives no type, and expressions that cannot converge on one.
pub fn parameterized() -> (u64, Vec<String>) {
    let seed = std::env::var("SEED")
        .unwrap_or_else(|_| "42".into())
        .parse()
        .unwrap();
    let count = std::env::var("GEN_CASES")
        .unwrap_or_else(|_| "512".into())
        .parse()
        .unwrap();
    let mut rng = Lcg(seed);
    let queries = (0..count)
        .map(|index| {
            let x = integer(&mut rng, 2);
            let t = string(&mut rng, 2);
            let col = rng.pick(&["i", "b", "t", "n", "flag", "a"]);
            let ty = rng.pick(&["int", "bigint", "numeric", "float8", "text", "date", "bool"]);
            let target = match index % 37 {
                0 => format!("$1 + ({x}), $1"),
                1 => format!("({x}) * $2, $1::bigint, $2"),
                2 => format!("CASE WHEN $1 THEN {x} ELSE $2 END, $2"),
                3 => format!("coalesce($1, {col}), $1"),
                4 => format!("$1 = {col}, $1"),
                5 => format!("$1::{ty}, $1, pg_typeof($1)"),
                6 => format!("ARRAY[$1, {x}], $1"),
                7 => format!("$1 || {t}, $1"),
                8 => format!("lower($1), $1 = {t}"),
                9 => format!("(SELECT $1 + {x}), $1"),
                10 => format!("$1 BETWEEN {x} AND $2, $2"),
                11 => format!("$1 IN ({x}, $2), $2"),
                12 => format!("$1 IS NULL, $1::{ty}"),
                13 => format!("$1::{ty}, $1::int"),
                14 => format!("$1, $1 = {col}"),
                15 => format!("$2::{ty}"),
                16 => format!("$1 + $2, {x}"),
                17 => format!("pg_typeof($1), {x}"),
                18 => format!("$1::{ty}, $2::text, $1, $2"),
                19 => format!("CASE WHEN flag THEN $1 ELSE {t} END"),
                // A later target can determine the type of a window key.
                20 => format!("row_number() OVER (ORDER BY $1), $1::{ty}"),
                21 => format!("row_number() OVER (PARTITION BY $1), $1 = {col}"),
                22 => format!("row_number() OVER (ROWS $1 PRECEDING), $1::{ty}"),
                23 => format!("'x' = (SELECT ROW({col}, $2::{ty}))"),
                // A variable is compared separately from the constants.
                24 => format!("$1 IN ({x}, {col}, 1::bigint)"),
                25 => format!("$1 NOT IN ({x}, (SELECT {col}))"),
                26 => format!("1 IN ('bad', {col}::text)"),
                27 => format!("$1::int + (SELECT $1::bigint + {x})"),
                28 => format!("$1::{ty} IS NOT NULL AND EXISTS (SELECT $1::text)"),
                29 => format!("row_number() OVER (ORDER BY (SELECT $1::bigint)), $1::{ty}"),
                30 => format!("row_number() OVER (ORDER BY $1::{ty}, (SELECT $1::text))"),
                31 => format!("'x'::name ~* {col}, $1::text"),
                // The catalog rewrite moves the subquery into a new SELECT.
                32 => format!("$1::int = {x} AND obj_description((SELECT $1::oid), 'pg_namespace') IS NOT NULL"),
                33 => return format!("SELECT ROW({x}, $1::int) IS NULL AS z, ({x} IS NULL AND $1::int IS NULL) AS z FROM ty ORDER BY z"),
                34 => return format!("SELECT $1 <> ALL(ARRAY[{x}]) AS z, NOT ($1 = ANY(ARRAY[{x}])) AS z FROM ty ORDER BY z"),
                35 => return format!("SELECT $1 NOT ILIKE ({t}) AS z, NOT ($1 ILIKE ({t})) AS z FROM ty ORDER BY z"),
                // An execution refusal must not hide an invalid window key.
                _ => format!("f2(ROW((SELECT $1::{ty}), sum(i) OVER (ORDER BY {x} + true)))"),
            };
            format!("SELECT {target} FROM ty")
        })
        .collect();
    (seed, queries)
}
