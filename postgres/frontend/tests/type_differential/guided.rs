//! Steer statement generation toward rarely observed pairs of typed nodes.
//! No reference outcome is used to choose the expected types or skip a case.
use super::generator::{Generator, Lcg, ScalarType, SCALAR_TYPES};
use super::{Coverage, Edge};

const MISPLACED_CALLS: &[&str] = &[
    "sum(c_int4)",
    "generate_series(1,2)",
    "row_number() OVER ()",
];

const GOALS: &[Edge] = &[
    ("target", "values"),
    ("target", "set operation"),
    ("set operation", "values"),
    ("set operation", "parameter"),
    ("target", "join"),
    ("clause", "default"),
    ("clause", "subquery"),
    ("clause", "parameter"),
    ("group", "column"),
    ("window", "column"),
    ("clause", "aggregate"),
    ("aggregate", "column"),
    ("aggregate", "operator"),
    ("subquery", "parameter"),
    ("subquery", "operator"),
    ("subscript", "array"),
    ("operator", "query output"),
    ("between", "subquery comparison"),
    ("window", "field"),
    ("case", "parameter"),
    ("function", "array"),
    ("function", "subquery"),
    ("target", "field"),
    ("subquery", "set operation"),
    ("target", "coalesce"),
    ("clause", "operator"),
    ("clause", "boolean test"),
    ("clause", "row"),
    ("clause", "least"),
    ("clause", "window"),
    ("clause", "any subquery"),
    ("aggregate", "parameter"),
    ("aggregate", "collation"),
    ("target", "collation"),
    ("array", "column"),
    ("operator", "array"),
    ("target", "function"),
    ("values", "function"),
    ("set operation", "function"),
    ("group", "function"),
    ("clause", "function"),
    ("subquery", "function"),
    ("coalesce", "function"),
    ("aggregate", "function"),
    ("window", "function"),
    ("field", "row"),
];

pub(super) struct Guide {
    attempts: [usize; GOALS.len()],
    reached: [usize; GOALS.len()],
    previous: Option<(usize, usize)>,
}

impl Default for Guide {
    fn default() -> Self {
        Self {
            attempts: [0; GOALS.len()],
            reached: [0; GOALS.len()],
            previous: None,
        }
    }
}

impl Guide {
    pub fn generate(&mut self, generator: &mut Generator, coverage: &Coverage) -> String {
        let goal = self.choose(&mut generator.r, coverage);
        self.statement(generator, goal)
    }

    fn statement(&self, generator: &mut Generator, goal: Edge) -> String {
        // Reuse the full expression generator in contexts that provide their
        // own scope. Keep the generated FROM clause with its column references.
        let (parent, child) = goal;
        if child == "function" && parent != "target" {
            let from = generator.begin_case(parent != "values").from;
            let expr = generator.expression();
            return match parent {
                "values" => format!("VALUES ({expr}), (NULL)"),
                "set operation" => format!("SELECT {expr}{from} UNION ALL SELECT NULL"),
                "group" => format!("SELECT {expr}{from} GROUP BY 1"),
                "clause" => format!("SELECT 1{from} ORDER BY {expr}"),
                "subquery" => format!("SELECT ARRAY(SELECT {expr}{from})"),
                "coalesce" => format!("SELECT COALESCE({expr}, NULL){from}"),
                "aggregate" => format!("SELECT array_agg({expr}){from}"),
                "window" => format!("SELECT first_value({expr}) OVER (){from}"),
                _ => unreachable!(),
            };
        }
        let wrong = generator.wrong_args;
        let a = generator.column_type();
        let r = &mut generator.r;
        let b = if wrong {
            r.pick(SCALAR_TYPES)
        } else if r.one_in(2) {
            let category = |t: &ScalarType| super::source::pg_type_named(t.typname).typcategory;
            let alternatives = SCALAR_TYPES
                .iter()
                .filter(|t| category(t) == category(a))
                .collect::<Vec<_>>();
            *r.pick(&alternatives)
        } else {
            a
        };
        let column = format!("c_{}", a.typname);
        let first = value(r, a);
        let second = if wrong && r.one_in(2) {
            r.pick(&["$1", "NULL", "'?'", "false", "$2"]).to_string()
        } else {
            value(r, b)
        };
        let ty = a.sql_name;
        let op = r.pick(&["=", "<>", "<", ">="]);
        match goal {
            ("target", "values") => {
                format!("VALUES ({first},$1),({second},{first})")
            }
            ("target", "set operation") => {
                let set = r.pick(&["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]);
                format!("SELECT {first} AS k {set} SELECT {second} ORDER BY k")
            }
            ("set operation", "values") => {
                let set = r.pick(&["UNION ALL", "UNION", "INTERSECT", "EXCEPT"]);
                let value = if wrong { "$1" } else { &first };
                format!("SELECT {second} {set} VALUES ({value}),(NULL)")
            }
            ("set operation", "parameter") => {
                let set = r.pick(&["UNION", "UNION ALL"]);
                let initial = if wrong { &second } else { &first };
                format!("WITH RECURSIVE r(k) AS (SELECT {initial} {set} SELECT $1 FROM r WHERE false) SELECT k FROM r")
            }
            ("function", "subquery") => {
                let arg = if wrong {
                    "generate_series(1,2)"
                } else {
                    "(SELECT 2)"
                };
                format!("SELECT * FROM generate_series(1, {arg})")
            }
            ("table sample", "subquery") => {
                let arg = if wrong { &second } else { "$1::real" };
                format!("SELECT {column} FROM ty TABLESAMPLE SYSTEM ((SELECT {arg}))")
            }
            ("target", "join") => {
                let join = r.pick(&["JOIN", "LEFT JOIN", "FULL JOIN", "RIGHT JOIN"]);
                format!(
                    "SELECT k, l.k, r.k FROM (SELECT {first} AS k) l \
                    {join} (SELECT {second} AS k) r USING(k)"
                )
            }
            ("clause", "default") => {
                format!(
                    "UPDATE ty SET {column}=DEFAULT \
                     WHERE {column} {op} {second} RETURNING {column}, {first}"
                )
            }
            ("clause", "subquery") if r.one_in(3) => {
                let filter = if wrong && r.one_in(2) {
                    "WHERE c_int4=1"
                } else {
                    ""
                };
                format!(
                    "SELECT (SELECT c_int4 FROM ty LIMIT 1) AS z, \
                    (SELECT c_int4 FROM ty {filter} LIMIT 1) AS z ORDER BY z"
                )
            }
            ("clause", "subquery") => {
                let (source, result) = match r.below(4) {
                    0 => (format!("SELECT {second}"), first.as_str()),
                    1 => (format!("SELECT $1 UNION ALL SELECT {first}"), "$1"),
                    2 => (format!("VALUES ($1),({second})"), "$1"),
                    _ => ("SELECT $1".to_owned(), "$1"),
                };
                format!("INSERT INTO ty ({column}) {source} RETURNING {column}, {result}")
            }
            ("clause", "parameter") => {
                let second = *r.pick(&["$2", "$2::bigint", "(SELECT $2)", &second]);
                format!(
                    "UPDATE ty SET {column}=$1 WHERE c_int4=$2 \
                     RETURNING {column}, {second}"
                )
            }
            ("group", "column") if r.one_in(2) => {
                let a = r.pick(&["c_int4+1", "c_int4", "c_int4::int"]);
                let b = if wrong { "1+c_int4" } else { a };
                let clause = r.pick(&["GROUP BY z", "ORDER BY z", "ORDER BY z USING >"]);
                format!("SELECT {a} AS z,{b} AS z FROM ty {clause}")
            }
            ("group", "column") => {
                format!(
                    "SELECT {column}, count({second}) FROM ty GROUP BY {column} \
                     HAVING count(*) {op} $1"
                )
            }
            ("clause", "aggregate") => {
                let predicate = if wrong {
                    *r.pick(&[
                        "bool_and(c_bool)",
                        "count(*) > 0",
                        "generate_series(1,2) > 1",
                    ])
                } else {
                    "c_bool"
                };
                let clause = r.pick(&["HAVING", "WHERE"]);
                format!("SELECT 1 FROM ty {clause} bool_and({predicate})")
            }
            ("window", "column") if wrong && r.one_in(2) => {
                let offset = r.pick(MISPLACED_CALLS);
                format!(
                    "SELECT lead({column}) OVER (ORDER BY c_int4 ROWS {offset} PRECEDING) FROM ty"
                )
            }
            ("window", "column") => {
                let frame = r.pick(&["ROWS", "RANGE", "GROUPS"]);
                format!(
                    "SELECT lead({column},1,{second}) OVER \
                    (ORDER BY {column} {frame} $1 PRECEDING) FROM ty"
                )
            }
            ("aggregate", "column") if wrong && r.one_in(2) => {
                let expr = r.pick(MISPLACED_CALLS);
                let over = r.pick(&["", " OVER ()"]);
                format!("SELECT count({column}) FILTER (WHERE {expr} > 0){over} FROM ty")
            }
            ("aggregate", "column") => {
                format!(
                    "SELECT array_agg({column} ORDER BY {column}) \
                     FILTER (WHERE {column} {op} {second}) FROM ty"
                )
            }
            ("aggregate", "operator") if r.one_in(2) => {
                let a = r.pick(&["", " ASC", " USING >", " DESC NULLS LAST"]);
                let b = if wrong { " USING <" } else { a };
                format!("SELECT DISTINCT sum(c_int4 ORDER BY c_int4+1{a}) FROM ty ORDER BY sum(c_int4 ORDER BY c_int4+1{b})")
            }
            ("aggregate", "operator") => {
                // A different leaf can leave the operator and result type unchanged.
                let n = r.below(100);
                let key = if wrong { n + 1 } else { n };
                let op = r.pick(&["+", "-", "*", "="]);
                format!("SELECT count(DISTINCT c_int4 {op} {n} ORDER BY c_int4 {op} {key}) FROM ty")
            }
            ("subquery", "parameter") => {
                format!("SELECT $1::{ty}, (SELECT $1), COALESCE($1,{second})")
            }
            ("subquery", "operator") => {
                format!("WITH x(k) AS (SELECT {first}) SELECT (SELECT k {op} {second}) FROM x")
            }
            ("subscript", "array") => {
                format!("SELECT (ARRAY[ARRAY[{first}],ARRAY[{second}]])[$1][1]")
            }
            ("between", "subquery comparison") => {
                let kind = r.pick(&["BETWEEN", "NOT BETWEEN", "BETWEEN SYMMETRIC"]);
                let lower = if wrong {
                    format!("SELECT ROW({first},{first})")
                } else {
                    format!("SELECT {first},{first}")
                };
                format!("SELECT ROW({first},{first}) {kind} ({lower}) AND (SELECT {first},{first})")
            }
            ("window", "field") => {
                let arg = if wrong { "NULL" } else { "c_int4" };
                let order = if wrong { " ORDER BY 1" } else { "" };
                format!("SELECT min((ROW({arg},{first})).f1{order}) OVER () FROM ty")
            }
            ("operator", "query output") => {
                format!("SELECT ({first},$1) {op} (SELECT {second},{first})")
            }
            ("case", "parameter") => {
                format!(
                    "SELECT CASE WHEN c_bool THEN $1 WHEN $2 THEN {first} \
                     ELSE {second} END FROM ty"
                )
            }
            ("function", "array") => {
                format!("SELECT array_append(ARRAY[{first}],{second})")
            }
            ("target", "field") => {
                format!("SELECT (ROW({first},{second})).f1,(ROW({first},{second})).f2")
            }
            ("subquery", "set operation") if r.one_in(3) => {
                let n = 1 + r.below(30);
                let name = r.pick(&["varchar", "numeric"]);
                let arg = r.pick(&["k", "coalesce(k,k)", "nullif(k,k)"]);
                let cast = if wrong {
                    name.to_string()
                } else {
                    format!("{name}({n})")
                };
                format!("WITH RECURSIVE x(k) AS (SELECT '1'::{name}({n}) UNION ALL SELECT {arg}::{cast} FROM x WHERE false) SELECT k FROM x")
            }
            ("subquery", "set operation") => {
                format!(
                    "WITH RECURSIVE x(n,k) AS (SELECT 1,{first} UNION ALL \
                     SELECT n+1,{second} FROM x WHERE n<3) SELECT n,k FROM x"
                )
            }
            ("target", "coalesce") if r.one_in(4) => {
                let fallback = if wrong { "c_text" } else { "c_jsonb" };
                format!("SELECT coalesce({fallback}, c_jsonb || c_jsonb) FROM ty")
            }
            ("target", "coalesce") if r.one_in(3) => {
                let coll = r.pick(&["C", "POSIX"]);
                let value = format!(r#"COALESCE(c_text COLLATE "C", c_text COLLATE "{coll}")"#);
                let function = if wrong { "uuid_send" } else { "lower" };
                format!("SELECT {function}({value}) FROM ty")
            }
            ("target", "coalesce") => {
                format!(
                    "SELECT COALESCE(l.k,{second}) FROM ty t \
                     CROSS JOIN LATERAL (SELECT t.{column} AS k) l"
                )
            }
            ("clause", "boolean test") => {
                let a = r.pick(&["TRUE", "FALSE", "NOT TRUE", "UNKNOWN", "NOT UNKNOWN"]);
                let b = if wrong { "FALSE" } else { a };
                format!("SELECT DISTINCT c_bool IS {a} FROM ty ORDER BY c_bool IS {b}")
            }
            ("clause", "SQL value") => {
                let name = r.pick(&[
                    "CURRENT_USER",
                    "CURRENT_ROLE",
                    "USER",
                    "SESSION_USER",
                    "CURRENT_SCHEMA",
                    "CURRENT_CATALOG",
                ]);
                let other = if wrong { "CURRENT_USER" } else { name };
                format!("SELECT DISTINCT {name} ORDER BY {other}")
            }
            ("clause", "least") => {
                let name = if wrong { "greatest" } else { "least" };
                format!("SELECT DISTINCT {name}({column},{first}) FROM ty ORDER BY least({column},{first})")
            }
            ("clause", "row") => {
                let op = if wrong {
                    r.pick(&["=", "<>", "~<~"])
                } else {
                    r.pick(&["<", ">"])
                };
                format!("SELECT 1 FROM ty ORDER BY ROW({column},{first}) USING {op}")
            }
            ("clause", "window") => {
                let a = r.pick(&["c_int4", "c_int4+1", "c_int4 DESC", "abs(c_int4)"]);
                let b = if wrong { "c_int4 ASC" } else { a };
                format!("SELECT DISTINCT row_number() OVER (ORDER BY {a}) FROM ty ORDER BY row_number() OVER (ORDER BY {b})")
            }
            ("clause", quantifier @ ("any subquery" | "all subquery")) => {
                let q = if quantifier == "any subquery" {
                    "ANY"
                } else {
                    "ALL"
                };
                let other = if wrong { "ANY" } else { q };
                format!("SELECT DISTINCT {column} {op} {other}(SELECT {first}) FROM ty ORDER BY {column} {op} {q}(SELECT {first})")
            }
            ("clause", "operator") if r.one_in(2) => {
                let key = r.pick(&["c_int4+1", "c_int4+2", "c_int4::int", "c_int4"]);
                let sort = if wrong {
                    "c_int8"
                } else {
                    *r.pick(&[*key, "z", "1"])
                };
                let tail = r.pick(&["", ",c_int8", ",c_int8,c_text"]);
                format!("SELECT DISTINCT ON ({key}) {key} AS z FROM ty ORDER BY {sort}{tail}")
            }
            ("clause", "operator") => {
                format!(
                    "DELETE FROM ty WHERE {column} {op} {second} \
                     RETURNING {column}, {first}"
                )
            }
            ("aggregate", "parameter") if r.one_in(3) => {
                let name = r.pick(&["rank", "dense_rank", "percent_rank", "cume_dist"]);
                let args = if wrong {
                    r.pick(&["$1", "'bad',true", "$1,$1", "$2,$1,$1"])
                } else {
                    r.pick(&["$1,$2", "$1,1", "NULL,$1"])
                };
                format!("SELECT {name}({args}) WITHIN GROUP (ORDER BY c_int4,{column}) FROM ty")
            }
            ("aggregate", "collation") => {
                let a = r.pick(&["C", "POSIX"]);
                let b = r.pick(&["C", "POSIX"]);
                let key = if wrong {
                    r#"c_text COLLATE "C""#
                } else {
                    "c_text"
                };
                format!(
                    r#"SELECT rank('x' COLLATE "{a}",'y' COLLATE "{b}") WITHIN GROUP (ORDER BY {key},c_text_posix) FROM ty"#
                )
            }
            ("aggregate", "parameter") if r.one_in(2) => {
                // The key and the predicate compete to constrain the same parameter.
                let key = r.pick(&["$1 + 1", "$1::int", "$1::bigint", "$1::numeric"]);
                let filter = if wrong { "$1" } else { "$1 = 2::bigint" };
                format!(
                    "SELECT mode() WITHIN GROUP (ORDER BY {key}) FILTER (WHERE {filter}) FROM ty"
                )
            }
            ("aggregate", "parameter") => {
                let direction = r.pick(&["ASC", "DESC"]);
                format!(
                    "SELECT percentile_disc($1) WITHIN GROUP (ORDER BY {column} {direction}) \
                     FILTER (WHERE {column} {op} {second}) FROM ty"
                )
            }
            ("target", "collation") => {
                let coll = r.pick(&["C", "POSIX", "default"]);
                format!(r#"SELECT COALESCE({first}::text, {second}::text) COLLATE "{coll}""#)
            }
            ("array", "column") => {
                format!("SELECT array_length(ARRAY[{column},{second}],$1) FROM ty")
            }
            ("operator", "array") if r.one_in(3) => {
                let list = r.pick(&["1,2", "3,4", "1,2,3"]);
                let key = if wrong { "= ALL" } else { "= ANY" };
                format!("SELECT DISTINCT c_int4 IN ({list}) FROM ty ORDER BY c_int4 {key}(ARRAY[{list}])")
            }
            ("operator", "array") => {
                let quantifier = r.pick(&["ANY", "ALL"]);
                format!("SELECT {first} {op} {quantifier}(ARRAY[{second}])")
            }
            ("field", "row") => {
                format!("SELECT (ROW({column},{first},{second})).f2 FROM ty")
            }
            ("target", "grouping") => {
                let keys = r.pick(&["GROUPING SETS ((k),())", "CUBE(k)", "ROLLUP(k)"]);
                format!("SELECT GROUPING(k), count({second}) FROM (SELECT {first} AS k) t GROUP BY {keys}")
            }
            ("target", "json_object") => {
                let output = r.pick(&[
                    "",
                    " RETURNING jsonb",
                    " RETURNING text",
                    " RETURNING bytea",
                ]);
                let format = if wrong { " FORMAT JSON" } else { "" };
                format!("SELECT JSON_OBJECT('a' VALUE {first}, 'b' VALUE {second}{format}{output})")
            }
            ("clause", "table sample") => {
                let method = r.pick(&["SYSTEM", "BERNOULLI"]);
                let percentage = if wrong { &second } else { "$1" };
                format!("SELECT {column}, {first} FROM ty TABLESAMPLE {method}({percentage}) REPEATABLE (1)")
            }
            ("target", "function") => {
                let function = r.pick(&["concat", "json_build_array", "jsonb_build_array"]);
                if r.one_in(2) {
                    format!("SELECT {function}(VARIADIC ARRAY[{first},{second}])")
                } else {
                    format!("SELECT pg_typeof({first})")
                }
            }
            _ => unreachable!(),
        }
    }

    fn choose(&mut self, r: &mut Lcg, coverage: &Coverage) -> Edge {
        self.record(coverage);
        // Prefer contexts with fewer successful visits. Count attempts too
        // so repeated rejections cannot monopolize the run.
        let start = r.below(GOALS.len());
        let i = (0..GOALS.len())
            .map(|i| (i + start) % GOALS.len())
            .min_by_key(|&i| {
                let attempts = self.attempts[i];
                attempts + self.reached[i]
            })
            .unwrap();
        self.attempts[i] += 1;
        self.previous = Some((
            i,
            coverage.edges.get(&GOALS[i]).copied().unwrap_or_default(),
        ));
        GOALS[i]
    }

    pub fn report(&mut self, coverage: &Coverage) {
        self.record(coverage);
        for (i, (parent, child)) in GOALS.iter().enumerate() {
            println!(
                "goal {parent} -> {child} attempts={} hits={}",
                self.attempts[i], self.reached[i]
            );
        }
    }

    fn record(&mut self, coverage: &Coverage) {
        // Count a hit only if the last statement reached its own target.
        // A CTE can also contain a clause subquery, for example, but says
        // nothing about coverage of INSERT ... SELECT.
        if let Some((i, before)) = self.previous.take() {
            if coverage
                .edges
                .get(&GOALS[i])
                .is_some_and(|&after| after > before)
            {
                self.reached[i] += 1;
            }
        }
    }
}

fn value(r: &mut Lcg, t: &ScalarType) -> String {
    let literal = r.pick(t.literals);
    let ty = t.sql_name;
    let cast = format!("({literal})::{ty}");
    match r.below(6) {
        0 => format!("NULL::{ty}"),
        1 => format!("COALESCE(NULL,{cast})"),
        2 => format!("(SELECT {cast})"),
        3 => format!("CASE WHEN true THEN {cast} END"),
        _ => cast,
    }
}

#[test]
#[ignore = "requires PG_DSN"]
fn reaches_all_goals() {
    let mut guide = Guide::default();
    super::run_generated(19, 2048, false, Some(&mut guide), None);
    for (goal, hits) in GOALS.iter().zip(guide.reached) {
        assert!(hits > 0, "no validated tree reached {goal:?}");
    }
}

#[test]
fn feedback_changes_priority_without_starving_uncovered_goals() {
    let mut guide = Guide::default();
    let mut coverage = Coverage::default();
    let mut rng = Lcg(42);
    for _ in GOALS {
        let edge = guide.choose(&mut rng, &coverage);
        if edge != GOALS[0] {
            *coverage.edges.entry(edge).or_default() += 1;
        }
    }
    assert_eq!(guide.attempts, [1; GOALS.len()]);
    assert_eq!(guide.choose(&mut rng, &coverage), GOALS[0]);
    coverage.edges.insert(GOALS[0], 10);
    assert_ne!(guide.choose(&mut rng, &coverage), GOALS[0]);
    assert_eq!(guide.reached, [1; GOALS.len()]);
    for _ in 0..(GOALS.len() * 16) {
        let edge = guide.choose(&mut rng, &coverage);
        if edge == GOALS[0] {
            *coverage.edges.entry(edge).or_default() += 1;
        }
    }
    assert!(guide.attempts.iter().all(|&a| a > 2));
    assert!(guide.attempts[0] < guide.attempts[1]);
}

// These source forms are refused or rewritten before the typer sees
// them. Exercise them without claiming coverage of a typed node.
#[test]
#[ignore = "requires PG_DSN"]
fn rewritten_and_unsupported_forms() {
    let guide = Guide::default();
    let mut g = super::generator(19, false);
    let ddl = g.create_table_sql(true);
    let mut cases = Vec::new();
    for goal in [
        ("clause", "SQL value"),
        ("clause", "all subquery"),
        ("target", "grouping"),
        ("target", "json_object"),
        ("table sample", "subquery"),
        ("clause", "table sample"),
    ] {
        for _ in 0..32 {
            cases.push(guide.statement(&mut g, goal));
        }
    }
    super::run("source forms", &ddl, cases.iter().map(String::as_str));
}
