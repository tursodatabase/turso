//! Compares the typed tree of each case with PostgreSQL's tree for the same SQL
//! (`expected/pg18.tsv`, written by `expected/generate.py`). A case's first argument is the
//! SQL that PostgreSQL gets, and the AST after it is that SQL as Turso's PostgreSQL parser
//! writes it from pull request #13887 on. In this pull request the parser writes no
//! `Unresolved` node yet.

use super::common;
use crate::error::PgError;

use common::*;
use turso_ast::typed::{BooleanTest, SqlValueFunction, UnifyKind};
use turso_core::dialect::UsingJoinKind;
use turso_pg_parser::errcodes;

#[test]
fn arithmetic_operators() {
    let t = T::new("arithmetic_operators");
    t.expr("i4 + 1", op("+", col("i4"), num("1")));
    t.expr("i4 + i8", op("+", col("i4"), col("i8")));
    t.expr("i2 + i4", op("+", col("i2"), col("i4")));
    t.expr("i2 + i2", op("+", col("i2"), col("i2")));
    t.expr("i2 + 1", op("+", col("i2"), num("1")));
    t.expr("i8 + 1", op("+", col("i8"), num("1")));
    t.expr("i4 + 3000000000", op("+", col("i4"), num("3000000000")));
    t.expr("i4 + 1.5", op("+", col("i4"), num("1.5")));
    t.expr(
        "i4 + 99999999999999999999",
        op("+", col("i4"), num("99999999999999999999")),
    );
    t.expr("n + f8", op("+", col("n"), col("f8")));
    t.expr("n + f4", op("+", col("n"), col("f4")));
    t.expr("f4 + f8", op("+", col("f4"), col("f8")));
    t.expr("f4 + 1", op("+", col("f4"), num("1")));
    t.expr("f4 + 1.5", op("+", col("f4"), num("1.5")));
    t.expr("n2 * 2", op("*", col("n2"), num("2")));
    t.expr("i4 / 2", op("/", col("i4"), num("2")));
    t.expr("i4 % i2", op("%", col("i4"), col("i2")));
    t.expr("i4 + '1'", op("+", col("i4"), s("1")));
    t.expr("'1' + i4", op("+", s("1"), col("i4")));
    t.expr("i8 + '1'", op("+", col("i8"), s("1")));
    t.expr("n + '1'", op("+", col("n"), s("1")));
    t.expr("'1' + '2'", op("+", s("1"), s("2")));
    t.expr("i4 + 'x'", op("+", col("i4"), s("x")));
    t.expr("i4 + NULL", op("+", col("i4"), null()));
    t.expr("NULL + NULL", op("+", null(), null()));
    t.expr("i4 + t", op("+", col("i4"), col("t")));
    t.expr("i4 + b", op("+", col("i4"), col("b")));
    t.expr("i4 ^ 2", op("^", col("i4"), num("2")));
    t.expr("i4 & 3", op("&", col("i4"), num("3")));
    t.expr("i4 << 2", op("<<", col("i4"), num("2")));
    t.expr("- i4", prefix("-", col("i4")));
    t.expr("- n", prefix("-", col("n")));
    t.expr("- t", prefix("-", col("t")));
    t.expr("- '1'", prefix("-", s("1")));
    t.expr("@ i4", prefix("@", col("i4")));
    t.expr("~ i4", prefix("~", col("i4")));
    t.expr("i4 +* 1", op("+*", col("i4"), num("1")));
    t.done();
}

#[test]
fn comparison_operators() {
    let t = T::new("comparison_operators");
    t.expr("i4 = i8", op("=", col("i4"), col("i8")));
    t.expr("i2 = i8", op("=", col("i2"), col("i8")));
    t.expr("i4 = 5", op("=", col("i4"), num("5")));
    t.expr("i4 = '5'", op("=", col("i4"), s("5")));
    t.expr("i2 = 5", op("=", col("i2"), num("5")));
    t.expr("i4 = 1.5", op("=", col("i4"), num("1.5")));
    t.expr("n = i4", op("=", col("n"), col("i4")));
    t.expr("n = f8", op("=", col("n"), col("f8")));
    t.expr("f4 = f8", op("=", col("f4"), col("f8")));
    t.expr("i4 < f4", op("<", col("i4"), col("f4")));
    t.expr("t = 'x'", op("=", col("t"), s("x")));
    t.expr("vc = 'x'", op("=", col("vc"), s("x")));
    t.expr("bc = 'x'", op("=", col("bc"), s("x")));
    t.expr("vc = t", op("=", col("vc"), col("t")));
    t.expr("bc = t", op("=", col("bc"), col("t")));
    t.expr("bc = vc", op("=", col("bc"), col("vc")));
    t.expr("bc = bc", op("=", col("bc"), col("bc")));
    t.expr("nm = t", op("=", col("nm"), col("t")));
    t.expr("nm = 'x'", op("=", col("nm"), s("x")));
    t.expr("nm = vc", op("=", col("nm"), col("vc")));
    t.expr("t = i4", op("=", col("t"), col("i4")));
    t.expr("b = 't'", op("=", col("b"), s("t")));
    t.expr("b = 1", op("=", col("b"), num("1")));
    t.expr("'a' = 'b'", op("=", s("a"), s("b")));
    t.expr("NULL = NULL", op("=", null(), null()));
    t.expr("t <> 'x'", op("<>", col("t"), s("x")));
    t.expr("o = 1", op("=", col("o"), num("1")));
    t.expr("o = i8", op("=", col("o"), col("i8")));
    t.expr(
        "u = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
        op("=", col("u"), s("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")),
    );
    t.expr("by = 'x'", op("=", col("by"), s("x")));
    t.expr("j = '{}'", op("=", col("j"), s("{}")));
    t.expr("j -> 'a'", op("->", col("j"), s("a")));
    t.expr("j -> 1", op("->", col("j"), num("1")));
    t.expr("j ->> 'a'", op("->>", col("j"), s("a")));
    t.expr("j @> '{}'", op("@>", col("j"), s("{}")));
    t.expr("j ? 'a'", op("?", col("j"), s("a")));
    t.done();
}

#[test]
fn string_operators() {
    let t = T::new("string_operators");
    t.expr("t || 'a'", op("||", col("t"), s("a")));
    t.expr("'a' || t", op("||", s("a"), col("t")));
    t.expr("'a' || 'b'", op("||", s("a"), s("b")));
    t.expr("t || i4", op("||", col("t"), col("i4")));
    t.expr("i4 || t", op("||", col("i4"), col("t")));
    t.expr("i4 || 'a'", op("||", col("i4"), s("a")));
    t.expr("i4 || i4", op("||", col("i4"), col("i4")));
    t.expr("vc || bc", op("||", col("vc"), col("bc")));
    t.expr("vc || 'a'", op("||", col("vc"), s("a")));
    t.expr("bc || 'a'", op("||", col("bc"), s("a")));
    t.expr("t || d", op("||", col("t"), col("d")));
    t.expr("t || NULL", op("||", col("t"), null()));
    t.expr("nm || t", op("||", col("nm"), col("t")));
    t.expr("by || by", op("||", col("by"), col("by")));
    t.expr("t ~~ 'a%'", op("~~", col("t"), s("a%")));
    t.expr("vc ~~ 'a%'", op("~~", col("vc"), s("a%")));
    t.expr("bc ~~ 'a%'", op("~~", col("bc"), s("a%")));
    t.expr("nm ~~ 'a%'", op("~~", col("nm"), s("a%")));
    t.expr("t ~~* 'a%'", op("~~*", col("t"), s("a%")));
    t.expr("t !~~ 'a%'", op("!~~", col("t"), s("a%")));
    t.expr("t ~ 'x'", op("~", col("t"), s("x")));
    t.expr("i4 ~~ 'a%'", op("~~", col("i4"), s("a%")));
    t.done();
}

#[test]
fn array_operators() {
    let t = T::new("array_operators");
    t.expr("ia || 1", op("||", col("ia"), num("1")));
    t.expr("1 || ia", op("||", num("1"), col("ia")));
    t.expr("ia || ia", op("||", col("ia"), col("ia")));
    t.expr("ia || i8", op("||", col("ia"), col("i8")));
    t.expr("ta || '{x}'", op("||", col("ta"), s("{x}")));
    t.expr("ta || t", op("||", col("ta"), col("t")));
    t.expr("ia || '{1}'", op("||", col("ia"), s("{1}")));
    t.expr("ia = ia", op("=", col("ia"), col("ia")));
    t.expr("ia = '{1,2}'", op("=", col("ia"), s("{1,2}")));
    t.expr("ia @> ia", op("@>", col("ia"), col("ia")));
    t.expr("ia && ARRAY[1]", op("&&", col("ia"), array(vec![num("1")])));
    t.expr("ia = ta", op("=", col("ia"), col("ta")));
    t.expr("i4 = ANY (ia)", any("=", col("i4"), col("ia")));
    t.expr("i8 = ANY (ia)", any("=", col("i8"), col("ia")));
    t.expr("i4 = ANY ('{1,2}')", any("=", col("i4"), s("{1,2}")));
    t.expr("t = ANY (ta)", any("=", col("t"), col("ta")));
    t.expr("vc = ANY (ta)", any("=", col("vc"), col("ta")));
    t.expr("'a' = ANY (ta)", any("=", s("a"), col("ta")));
    t.expr("i4 < ALL (ia)", all("<", col("i4"), col("ia")));
    t.expr(
        "i4 = ANY (ARRAY[1, 2])",
        any("=", col("i4"), array(vec![num("1"), num("2")])),
    );
    t.expr("i4 = ANY (i4)", any("=", col("i4"), col("i4")));
    t.expr("i4 = ANY (ta)", any("=", col("i4"), col("ta")));
    t.expr("i4 + ANY (ia)", any("+", col("i4"), col("ia")));
    t.expr("i4 = ANY (NULL)", any("=", col("i4"), null()));
    t.done();
}

#[test]
fn date_and_time_operators() {
    let t = T::new("date_and_time_operators");
    t.expr("d + 1", op("+", col("d"), num("1")));
    t.expr("d - d", op("-", col("d"), col("d")));
    t.expr("d + iv", op("+", col("d"), col("iv")));
    t.expr("d - 1", op("-", col("d"), num("1")));
    t.expr("d + '1 day'", op("+", col("d"), s("1 day")));
    t.expr("d + '1'", op("+", col("d"), s("1")));
    t.expr("ts - ts", op("-", col("ts"), col("ts")));
    t.expr("ts + iv", op("+", col("ts"), col("iv")));
    t.expr("ts + '1 day'", op("+", col("ts"), s("1 day")));
    t.expr("ts - '2020-01-01'", op("-", col("ts"), s("2020-01-01")));
    t.expr("tz - iv", op("-", col("tz"), col("iv")));
    t.expr("tz - ts", op("-", col("tz"), col("ts")));
    t.expr("d - ts", op("-", col("d"), col("ts")));
    t.expr("d = ts", op("=", col("d"), col("ts")));
    t.expr("d < tz", op("<", col("d"), col("tz")));
    t.expr("ts = tz", op("=", col("ts"), col("tz")));
    t.expr("d = '2020-01-01'", op("=", col("d"), s("2020-01-01")));
    t.expr("ts > '2020-01-01'", op(">", col("ts"), s("2020-01-01")));
    t.expr("iv * 2", op("*", col("iv"), num("2")));
    t.expr("2 * iv", op("*", num("2"), col("iv")));
    t.expr("iv + iv", op("+", col("iv"), col("iv")));
    t.expr("iv / 2", op("/", col("iv"), num("2")));
    t.expr("iv = '1 day'", op("=", col("iv"), s("1 day")));
    t.expr("d + tm", op("+", col("d"), col("tm")));
    t.expr("tm + iv", op("+", col("tm"), col("iv")));
    t.expr("ts + 1", op("+", col("ts"), num("1")));
    t.expr("d + d", op("+", col("d"), col("d")));
    t.done();
}

#[test]
fn distinct_and_nullif() {
    let t = T::new("distinct_and_nullif");
    t.expr("i4 IS DISTINCT FROM i8", distinct(col("i4"), col("i8")));
    t.expr("t IS NOT DISTINCT FROM 'x'", not_distinct(col("t"), s("x")));
    t.expr("i4 IS DISTINCT FROM NULL", distinct(col("i4"), null()));
    t.expr(
        "NULL IS NOT DISTINCT FROM t",
        not_distinct(null(), col("t")),
    );
    t.expr("i4 IS DISTINCT FROM t", distinct(col("i4"), col("t")));
    t.expr("tc IS DISTINCT FROM 'x'", distinct(col("tc"), s("x")));
    t.expr("nullif(i4, 0)", nullif(col("i4"), num("0")));
    t.expr("nullif(t, 'x')", nullif(col("t"), s("x")));
    t.expr("nullif(n2, 1)", nullif(col("n2"), num("1")));
    t.expr("nullif(i4, i8)", nullif(col("i4"), col("i8")));
    t.expr("nullif(vc, 'x')", nullif(col("vc"), s("x")));
    t.expr("nullif('a', 'b')", nullif(s("a"), s("b")));
    t.expr("nullif(i4, t)", nullif(col("i4"), col("t")));
    t.done();
}

#[test]
fn boolean_expressions() {
    let t = T::new("boolean_expressions");
    t.expr("b AND i4 > 0", and(col("b"), op(">", col("i4"), num("0"))));
    t.expr("b OR b OR b", or(or(col("b"), col("b")), col("b")));
    t.expr("NOT b", not(col("b")));
    t.expr("NOT i4", not(col("i4")));
    t.expr("i4 AND b", and(col("i4"), col("b")));
    t.expr("b OR t", or(col("b"), col("t")));
    t.expr("b AND 't'", and(col("b"), s("t")));
    t.expr("b AND NULL", and(col("b"), null()));
    // The typer keeps both arms, as PostgreSQL's parse analysis does. Its planner step drops
    // the right arm (simplify_bool_arms).
    t.expr("true OR b", or(tru(), col("b")));
    t.expr("false AND b", and(fals(), col("b")));
    t.expr("b OR true", or(col("b"), tru()));
    t.expr("b AND 'x'", and(col("b"), s("x")));
    t.expr("b IS TRUE", bool_test(col("b"), BooleanTest::IsTrue));
    t.expr(
        "b IS NOT UNKNOWN",
        bool_test(col("b"), BooleanTest::IsNotUnknown),
    );
    t.expr("'t' IS TRUE", bool_test(s("t"), BooleanTest::IsTrue));
    t.expr("i4 IS TRUE", bool_test(col("i4"), BooleanTest::IsTrue));
    t.expr(
        "i4 IS NOT FALSE",
        bool_test(col("i4"), BooleanTest::IsNotFalse),
    );
    t.expr("i4 IS NULL", is_null(col("i4")));
    t.expr("t IS NOT NULL", not_null(col("t")));
    t.expr("NULL IS NULL", is_null(null()));
    t.expr(
        "ROW(i4, t) IS NULL",
        is_null(row(vec![col("i4"), col("t")])),
    );
    t.expr(
        "ROW(i4, t) IS NOT NULL",
        not_null(row(vec![col("i4"), col("t")])),
    );
    t.cond("b", col("b"));
    t.cond("i4", col("i4"));
    t.cond("t", col("t"));
    t.cond("'t'", s("t"));
    t.cond("'x'", s("x"));
    t.cond("NULL", null());
    t.cond(
        "t = 'x' AND i4 > 5",
        and(op("=", col("t"), s("x")), op(">", col("i4"), num("5"))),
    );
    t.cond("i4 + 1", op("+", col("i4"), num("1")));
    t.done();
}

#[test]
fn in_lists() {
    let t = T::new("in_lists");
    t.expr(
        "i4 IN (1, 2, 3)",
        in_list(col("i4"), vec![num("1"), num("2"), num("3")]),
    );
    t.expr("i4 IN (1)", in_list(col("i4"), vec![num("1")]));
    t.expr(
        "i4 IN (1, 2.5)",
        in_list(col("i4"), vec![num("1"), num("2.5")]),
    );
    t.expr(
        "i4 IN (1, i8)",
        in_list(col("i4"), vec![num("1"), col("i8")]),
    );
    t.expr(
        "i4 IN (1, 2, i8)",
        in_list(col("i4"), vec![num("1"), num("2"), col("i8")]),
    );
    t.expr("i4 IN (i8)", in_list(col("i4"), vec![col("i8")]));
    t.expr(
        "i4 IN (i2, i8)",
        in_list(col("i4"), vec![col("i2"), col("i8")]),
    );
    t.expr("t IN ('a', 'b')", in_list(col("t"), vec![s("a"), s("b")]));
    t.expr("vc IN ('a', 'b')", in_list(col("vc"), vec![s("a"), s("b")]));
    t.expr("bc IN ('a', 'b')", in_list(col("bc"), vec![s("a"), s("b")]));
    t.expr(
        "i4 NOT IN (1, 2)",
        not_in_list(col("i4"), vec![num("1"), num("2")]),
    );
    t.expr("i4 IN ('1', '2')", in_list(col("i4"), vec![s("1"), s("2")]));
    t.expr("i4 IN (1, '2')", in_list(col("i4"), vec![num("1"), s("2")]));
    t.expr("i4 IN (1, 'x')", in_list(col("i4"), vec![num("1"), s("x")]));
    t.expr("t IN (1, 2)", in_list(col("t"), vec![num("1"), num("2")]));
    t.expr("t IN (1)", in_list(col("t"), vec![num("1")]));
    t.expr("i8 IN (1, 2)", in_list(col("i8"), vec![num("1"), num("2")]));
    t.expr(
        "n IN (1, 2.5)",
        in_list(col("n"), vec![num("1"), num("2.5")]),
    );
    t.expr(
        "d IN ('2020-01-01', '2020-01-02')",
        in_list(col("d"), vec![s("2020-01-01"), s("2020-01-02")]),
    );
    t.expr("'a' IN ('a', 'b')", in_list(s("a"), vec![s("a"), s("b")]));
    t.expr("1 IN (1, 2)", in_list(num("1"), vec![num("1"), num("2")]));
    t.expr("NULL IN (1, 2)", in_list(null(), vec![num("1"), num("2")]));
    t.expr(
        "i4 IN (NULL, 1)",
        in_list(col("i4"), vec![null(), num("1")]),
    );
    t.expr("tc IN ('a', 'b')", in_list(col("tc"), vec![s("a"), s("b")]));
    t.expr(
        "(i4, t) IN ((1, 'a'), (2, 'b'))",
        in_list(
            row(vec![col("i4"), col("t")]),
            vec![row(vec![num("1"), s("a")]), row(vec![num("2"), s("b")])],
        ),
    );
    t.done();
}

#[test]
fn between_comparisons() {
    let t = T::new("between_comparisons");
    t.expr(
        "i4 BETWEEN 1 AND 10",
        between(col("i4"), num("1"), num("10")),
    );
    t.expr(
        "i4 NOT BETWEEN 1 AND i8",
        not_between(col("i4"), num("1"), col("i8")),
    );
    t.expr(
        "i4 BETWEEN SYMMETRIC 1 AND 10",
        between_symmetric(col("i4"), num("1"), num("10")),
    );
    t.expr("t BETWEEN 'a' AND 'z'", between(col("t"), s("a"), s("z")));
    t.expr(
        "d BETWEEN '2020-01-01' AND ts",
        between(col("d"), s("2020-01-01"), col("ts")),
    );
    t.expr(
        "i4 BETWEEN 1.5 AND 10",
        between(col("i4"), num("1.5"), num("10")),
    );
    t.expr(
        "i4 BETWEEN 't' AND 10",
        between(col("i4"), s("t"), num("10")),
    );
    t.expr(
        "i4 BETWEEN t AND 10",
        between(col("i4"), col("t"), num("10")),
    );
    t.done();
}

#[test]
fn case_expressions() {
    let t = T::new("case_expressions");
    t.expr(
        "CASE WHEN b THEN 1 ELSE 2.5 END",
        case(None, vec![(col("b"), num("1"))], Some(num("2.5"))),
    );
    t.expr(
        "CASE WHEN b THEN 'a' END",
        case(None, vec![(col("b"), s("a"))], None),
    );
    t.expr(
        "CASE WHEN b THEN 'a' ELSE 'b' END",
        case(None, vec![(col("b"), s("a"))], Some(s("b"))),
    );
    t.expr(
        "CASE WHEN b THEN NULL END",
        case(None, vec![(col("b"), null())], None),
    );
    t.expr(
        "CASE i4 WHEN 1 THEN 'one' WHEN 2 THEN 'two' END",
        case(
            Some(col("i4")),
            vec![(num("1"), s("one")), (num("2"), s("two"))],
            None,
        ),
    );
    t.expr(
        "CASE t WHEN 'a' THEN 1 ELSE i8 END",
        case(Some(col("t")), vec![(s("a"), num("1"))], Some(col("i8"))),
    );
    t.expr(
        "CASE i4 WHEN i8 THEN 1 END",
        case(Some(col("i4")), vec![(col("i8"), num("1"))], None),
    );
    t.expr(
        "CASE 'x' WHEN t THEN 1 END",
        case(Some(s("x")), vec![(col("t"), num("1"))], None),
    );
    t.expr(
        "CASE 'x' WHEN 'y' THEN 1 END",
        case(Some(s("x")), vec![(s("y"), num("1"))], None),
    );
    t.expr(
        "CASE tc WHEN 'a' THEN 1 END",
        case(Some(col("tc")), vec![(s("a"), num("1"))], None),
    );
    t.expr(
        "CASE WHEN b THEN i4 ELSE t END",
        case(None, vec![(col("b"), col("i4"))], Some(col("t"))),
    );
    t.expr(
        "CASE WHEN i4 THEN 1 END",
        case(None, vec![(col("i4"), num("1"))], None),
    );
    t.expr(
        "CASE i4 WHEN t THEN 1 END",
        case(Some(col("i4")), vec![(col("t"), num("1"))], None),
    );
    t.expr(
        "CASE WHEN b THEN n2 ELSE n2 END",
        case(None, vec![(col("b"), col("n2"))], Some(col("n2"))),
    );
    t.expr(
        "CASE WHEN b THEN n2 ELSE n END",
        case(None, vec![(col("b"), col("n2"))], Some(col("n"))),
    );
    t.expr(
        "CASE WHEN b THEN vc ELSE bc END",
        case(None, vec![(col("b"), col("vc"))], Some(col("bc"))),
    );
    t.expr(
        "CASE WHEN b THEN vc ELSE 'x' END",
        case(None, vec![(col("b"), col("vc"))], Some(s("x"))),
    );
    t.expr(
        "CASE WHEN b THEN i2 WHEN b THEN i4 ELSE i8 END",
        case(
            None,
            vec![(col("b"), col("i2")), (col("b"), col("i4"))],
            Some(col("i8")),
        ),
    );
    t.expr(
        "CASE WHEN b THEN 1 ELSE f4 END",
        case(None, vec![(col("b"), num("1"))], Some(col("f4"))),
    );
    t.expr(
        "CASE WHEN b THEN d ELSE ts END",
        case(None, vec![(col("b"), col("d"))], Some(col("ts"))),
    );
    t.expr(
        "CASE WHEN b THEN d ELSE '2020-01-01' END",
        case(None, vec![(col("b"), col("d"))], Some(s("2020-01-01"))),
    );
    t.expr(
        "CASE WHEN b THEN tc ELSE t END",
        case(None, vec![(col("b"), col("tc"))], Some(col("t"))),
    );
    t.expr(
        "(CASE WHEN b THEN tc ELSE tp END) IS NULL",
        is_null(case(None, vec![(col("b"), col("tc"))], Some(col("tp")))),
    );
    t.done();
}

#[test]
fn coalesce_and_min_max() {
    let t = T::new("coalesce_and_min_max");
    t.expr("coalesce(i4, 0)", coalesce(vec![col("i4"), num("0")]));
    t.expr("coalesce(i4, 1.5)", coalesce(vec![col("i4"), num("1.5")]));
    t.expr(
        "coalesce(i4, i8, i2)",
        coalesce(vec![col("i4"), col("i8"), col("i2")]),
    );
    t.expr("coalesce(t, 'x')", coalesce(vec![col("t"), s("x")]));
    t.expr("coalesce(NULL, NULL)", coalesce(vec![null(), null()]));
    t.expr("coalesce('a', 'b')", coalesce(vec![s("a"), s("b")]));
    t.expr("coalesce(NULL, i4)", coalesce(vec![null(), col("i4")]));
    t.expr("coalesce(i4, t)", coalesce(vec![col("i4"), col("t")]));
    t.expr("coalesce(i4, 'x')", coalesce(vec![col("i4"), s("x")]));
    t.expr("coalesce(n2, n2)", coalesce(vec![col("n2"), col("n2")]));
    t.expr("coalesce(n2, 1)", coalesce(vec![col("n2"), num("1")]));
    t.expr("coalesce(vc, 'x')", coalesce(vec![col("vc"), s("x")]));
    t.expr("coalesce(vc, t)", coalesce(vec![col("vc"), col("t")]));
    t.expr("coalesce(vc, vc)", coalesce(vec![col("vc"), col("vc")]));
    t.expr("coalesce(bc, vc)", coalesce(vec![col("bc"), col("vc")]));
    t.expr("coalesce(f4, i4)", coalesce(vec![col("f4"), col("i4")]));
    t.expr("coalesce(d, tz)", coalesce(vec![col("d"), col("tz")]));
    t.expr("coalesce(tc, t)", coalesce(vec![col("tc"), col("t")]));
    t.expr(
        "coalesce(tc, tp) IS NULL",
        is_null(coalesce(vec![col("tc"), col("tp")])),
    );
    t.expr(
        "greatest(i4, i8, 1)",
        greatest(vec![col("i4"), col("i8"), num("1")]),
    );
    t.expr("least(t, 'a')", least(vec![col("t"), s("a")]));
    t.expr("greatest(d, ts)", greatest(vec![col("d"), col("ts")]));
    t.expr("greatest(i4, t)", greatest(vec![col("i4"), col("t")]));
    t.expr("greatest('a', 'b')", greatest(vec![s("a"), s("b")]));
    t.expr("least(n2, n2)", least(vec![col("n2"), col("n2")]));
    t.expr("greatest(tc, t)", greatest(vec![col("tc"), col("t")]));
    t.done();
}

#[test]
fn arrays_and_rows() {
    let t = T::new("arrays_and_rows");
    t.expr("ARRAY[1, 2]", array(vec![num("1"), num("2")]));
    t.expr("ARRAY[1, 2.5]", array(vec![num("1"), num("2.5")]));
    t.expr("ARRAY[i4, i8]", array(vec![col("i4"), col("i8")]));
    t.expr("ARRAY['a', 'b']", array(vec![s("a"), s("b")]));
    t.expr("ARRAY[t, 'b']", array(vec![col("t"), s("b")]));
    t.expr("ARRAY[NULL]", array(vec![null()]));
    t.expr("ARRAY[1, NULL]", array(vec![num("1"), null()]));
    t.expr("ARRAY[]", array(vec![]));
    t.expr("ARRAY[1, 'x']", array(vec![num("1"), s("x")]));
    t.expr("ARRAY[i4, t]", array(vec![col("i4"), col("t")]));
    t.expr(
        "ARRAY[[1, 2], [3, 4]]",
        array(vec![
            array(vec![num("1"), num("2")]),
            array(vec![num("3"), num("4")]),
        ]),
    );
    t.expr("ARRAY[ia, ia]", array(vec![col("ia"), col("ia")]));
    t.expr("ARRAY[vc, vc]", array(vec![col("vc"), col("vc")]));
    t.expr("ARRAY[n2, n2]", array(vec![col("n2"), col("n2")]));
    t.expr("ARRAY[tc, t]", array(vec![col("tc"), col("t")]));
    t.expr("ARRAY[]::int4[]", cast(array(vec![]), array_of(ty("int4"))));
    t.expr(
        "ARRAY['1', '2']::int4[]",
        cast(array(vec![s("1"), s("2")]), array_of(ty("int4"))),
    );
    t.expr(
        "ARRAY[1, 2]::text[]",
        cast(array(vec![num("1"), num("2")]), array_of(ty("text"))),
    );
    t.expr(
        "ARRAY[1, 2]::numeric(10,2)[]",
        cast(
            array(vec![num("1"), num("2")]),
            array_of(ty2("numeric", 10, 2)),
        ),
    );
    t.expr(
        "ARRAY[ARRAY['1'], ARRAY['2']]::int4[]",
        cast(
            array(vec![array(vec![s("1")]), array(vec![s("2")])]),
            array_of(ty("int4")),
        ),
    );
    t.expr(
        "ARRAY[i4, i8]::int4[]",
        cast(array(vec![col("i4"), col("i8")]), array_of(ty("int4"))),
    );
    t.expr(
        "ARRAY['a']::varchar(5)[]",
        cast(array(vec![s("a")]), array_of(ty1("varchar", 5))),
    );
    t.expr(
        "ARRAY[1, 2]::int4",
        cast(array(vec![num("1"), num("2")]), ty("int4")),
    );
    t.expr(
        "ARRAY[d]::int4[]",
        cast(array(vec![col("d")]), array_of(ty("int4"))),
    );
    t.expr(
        "ROW(1, 'a') = ROW(i4, t)",
        op(
            "=",
            row(vec![num("1"), s("a")]),
            row(vec![col("i4"), col("t")]),
        ),
    );
    t.expr(
        "ROW(i4, t) <> ROW(1, 'x')",
        op(
            "<>",
            row(vec![col("i4"), col("t")]),
            row(vec![num("1"), s("x")]),
        ),
    );
    t.expr(
        "ROW(i4) = ROW(i8)",
        op("=", row(vec![col("i4")]), row(vec![col("i8")])),
    );
    t.expr(
        "ROW(i4) < ROW(i8)",
        op("<", row(vec![col("i4")]), row(vec![col("i8")])),
    );
    t.expr(
        "ROW(i4, t) = ROW(1)",
        op("=", row(vec![col("i4"), col("t")]), row(vec![num("1")])),
    );
    t.expr(
        "ROW(i4, t) = ROW(t, i4)",
        op(
            "=",
            row(vec![col("i4"), col("t")]),
            row(vec![col("t"), col("i4")]),
        ),
    );
    t.expr(
        "ROW(i4, t) < ROW(1, 'x')",
        op(
            "<",
            row(vec![col("i4"), col("t")]),
            row(vec![num("1"), s("x")]),
        ),
    );
    t.expr(
        "ROW(i4, i8) >= ROW(i8, 2)",
        op(
            ">=",
            row(vec![col("i4"), col("i8")]),
            row(vec![col("i8"), num("2")]),
        ),
    );
    t.expr(
        "ROW(i4, tc) <= ROW(1, t)",
        op(
            "<=",
            row(vec![col("i4"), col("tc")]),
            row(vec![num("1"), col("t")]),
        ),
    );
    t.expr(
        "ROW(t, tc) > ROW(tc, tp)",
        op(
            ">",
            row(vec![col("t"), col("tc")]),
            row(vec![col("tc"), col("tp")]),
        ),
    );
    t.expr(
        "ROW(ia, i4) < ROW(ia, 1)",
        op(
            "<",
            row(vec![col("ia"), col("i4")]),
            row(vec![col("ia"), num("1")]),
        ),
    );
    t.expr(
        "ROW(i4, t) < ROW(1, 2)",
        op(
            "<",
            row(vec![col("i4"), col("t")]),
            row(vec![num("1"), num("2")]),
        ),
    );
    t.expr(
        "ROW(ia, ia) @> ROW(ia, ia)",
        op(
            "@>",
            row(vec![col("ia"), col("ia")]),
            row(vec![col("ia"), col("ia")]),
        ),
    );
    t.cond(
        "ROW(i4, t) BETWEEN ROW(1, 'a') AND ROW(2, 'b')",
        between(
            row(vec![col("i4"), col("t")]),
            row(vec![num("1"), s("a")]),
            row(vec![num("2"), s("b")]),
        ),
    );
    t.expr(
        "ROW(i4, t) IS DISTINCT FROM ROW(1, 'a')",
        distinct(row(vec![col("i4"), col("t")]), row(vec![num("1"), s("a")])),
    );
    t.expr(
        "ROW(i4, t) IS NOT DISTINCT FROM ROW(i8, 'a')",
        not_distinct(row(vec![col("i4"), col("t")]), row(vec![col("i8"), s("a")])),
    );
    t.done();
}

#[test]
fn type_casts() {
    let t = T::new("type_casts");
    t.expr("i4::int8", cast(col("i4"), ty("int8")));
    t.expr("i4::int4", cast(col("i4"), ty("int4")));
    t.expr("i8::int2", cast(col("i8"), ty("int2")));
    t.expr("i4::text", cast(col("i4"), ty("text")));
    t.expr("t::int4", cast(col("t"), ty("int4")));
    t.expr("'5'::int4", cast(s("5"), ty("int4")));
    t.expr("'abc'::int4", cast(s("abc"), ty("int4")));
    t.expr("'abc'::text", cast(s("abc"), ty("text")));
    t.expr("NULL::int4", cast(null(), ty("int4")));
    t.expr("NULL::text", cast(null(), ty("text")));
    t.expr("1::int4", cast(num("1"), ty("int4")));
    t.expr("1::int8", cast(num("1"), ty("int8")));
    t.expr("1.5::int4", cast(num("1.5"), ty("int4")));
    t.expr("1::text", cast(num("1"), ty("text")));
    t.expr("1::bool", cast(num("1"), ty("bool")));
    t.expr("i4::numeric(10,2)", cast(col("i4"), ty2("numeric", 10, 2)));
    t.expr("n::numeric(10,2)", cast(col("n"), ty2("numeric", 10, 2)));
    t.expr("n2::numeric(10,2)", cast(col("n2"), ty2("numeric", 10, 2)));
    t.expr("n2::numeric(12,3)", cast(col("n2"), ty2("numeric", 12, 3)));
    t.expr("n2::numeric", cast(col("n2"), ty("numeric")));
    t.expr("n2::numeric(10)", cast(col("n2"), ty1("numeric", 10)));
    t.expr(
        "'1.5'::numeric(10,2)",
        cast(s("1.5"), ty2("numeric", 10, 2)),
    );
    t.expr(
        "1.5::numeric(10,2)",
        cast(num("1.5"), ty2("numeric", 10, 2)),
    );
    t.expr("f8::numeric(10,2)", cast(col("f8"), ty2("numeric", 10, 2)));
    t.expr("t::varchar(5)", cast(col("t"), ty1("varchar", 5)));
    t.expr("t::varchar", cast(col("t"), ty("varchar")));
    t.expr("vc::varchar(10)", cast(col("vc"), ty1("varchar", 10)));
    t.expr("vc::varchar(5)", cast(col("vc"), ty1("varchar", 5)));
    t.expr("vc::varchar", cast(col("vc"), ty("varchar")));
    t.expr("vc::text", cast(col("vc"), ty("text")));
    t.expr("vcu::varchar(5)", cast(col("vcu"), ty1("varchar", 5)));
    t.expr("t::bpchar(5)", cast(col("t"), ty1("bpchar", 5)));
    t.expr("bc::text", cast(col("bc"), ty("text")));
    t.expr("bc::varchar", cast(col("bc"), ty("varchar")));
    t.expr("bc::bpchar(10)", cast(col("bc"), ty1("bpchar", 10)));
    t.expr("vc::bpchar(5)", cast(col("vc"), ty1("bpchar", 5)));
    t.expr("i4::varchar(5)", cast(col("i4"), ty1("varchar", 5)));
    t.expr("i4::bpchar(5)", cast(col("i4"), ty1("bpchar", 5)));
    t.expr("'abc'::varchar(2)", cast(s("abc"), ty1("varchar", 2)));
    t.expr("'abc'::bpchar(5)", cast(s("abc"), ty1("bpchar", 5)));
    t.expr("ts::timestamp(3)", cast(col("ts"), ty1("timestamp", 3)));
    t.expr(
        "'2020-01-01'::timestamp(3)",
        cast(s("2020-01-01"), ty1("timestamp", 3)),
    );
    t.expr("tz::timestamp", cast(col("tz"), ty("timestamp")));
    t.expr("tz::timestamptz(3)", cast(col("tz"), ty1("timestamptz", 3)));
    t.expr("d::timestamp", cast(col("d"), ty("timestamp")));
    t.expr("d::timestamp(3)", cast(col("d"), ty1("timestamp", 3)));
    t.expr("ts::date", cast(col("ts"), ty("date")));
    t.expr("tm::time(2)", cast(col("tm"), ty1("time", 2)));
    t.expr("i4::bool", cast(col("i4"), ty("bool")));
    t.expr("b::int4", cast(col("b"), ty("int4")));
    t.expr("b::text", cast(col("b"), ty("text")));
    t.expr("i4::float8", cast(col("i4"), ty("float8")));
    t.expr("f8::int4", cast(col("f8"), ty("int4")));
    t.expr("t::date", cast(col("t"), ty("date")));
    t.expr("d::text", cast(col("d"), ty("text")));
    t.expr("t::name", cast(col("t"), ty("name")));
    t.expr("nm::text", cast(col("nm"), ty("text")));
    t.expr("t::jsonb", cast(col("t"), ty("jsonb")));
    t.expr("j::text", cast(col("j"), ty("text")));
    t.expr("i4::oid", cast(col("i4"), ty("oid")));
    t.expr("i8::oid", cast(col("i8"), ty("oid")));
    t.expr("t::bytea", cast(col("t"), ty("bytea")));
    t.expr("t::uuid", cast(col("t"), ty("uuid")));
    t.expr("ia::int8[]", cast(col("ia"), array_of(ty("int8"))));
    t.expr("ia::text[]", cast(col("ia"), array_of(ty("text"))));
    t.expr("ta::int4[]", cast(col("ta"), array_of(ty("int4"))));
    t.expr(
        "ta::varchar(5)[]",
        cast(col("ta"), array_of(ty1("varchar", 5))),
    );
    t.expr(
        "ia::numeric(10,2)[]",
        cast(col("ia"), array_of(ty2("numeric", 10, 2))),
    );
    t.expr("ia::int4[]", cast(col("ia"), array_of(ty("int4"))));
    t.expr("'{1,2}'::int4[]", cast(s("{1,2}"), array_of(ty("int4"))));
    t.expr("ia::text", cast(col("ia"), ty("text")));
    t.expr("t::int4[]", cast(col("t"), array_of(ty("int4"))));
    t.expr("i4::date", cast(col("i4"), ty("date")));
    t.expr("i4::int4[]", cast(col("i4"), array_of(ty("int4"))));
    t.expr("ia::int4", cast(col("ia"), ty("int4")));
    t.expr("b::numeric", cast(col("b"), ty("numeric")));
    t.expr("i4::jsonb", cast(col("i4"), ty("jsonb")));
    t.expr("ts::int4", cast(col("ts"), ty("int4")));
    t.expr("t::nonexistent", cast(col("t"), ty("nonexistent")));
    t.expr("i4::numeric(0)", cast(col("i4"), ty1("numeric", 0)));
    t.expr("i4::int4(3)", cast(col("i4"), ty1("int4", 3)));
    t.expr(
        "i4::text::int8",
        cast(cast(col("i4"), ty("text")), ty("int8")),
    );
    t.expr(
        "'5'::text::int4",
        cast(cast(s("5"), ty("text")), ty("int4")),
    );
    t.done();
}

#[test]
fn function_calls() {
    let t = T::new("function_calls");
    t.expr("abs(i4)", call("abs", vec![col("i4")]));
    t.expr("abs(i2)", call("abs", vec![col("i2")]));
    t.expr("abs(n)", call("abs", vec![col("n")]));
    t.expr("abs(1.5)", call("abs", vec![num("1.5")]));
    t.expr("abs('1')", call("abs", vec![s("1")]));
    t.expr("abs(t)", call("abs", vec![col("t")]));
    t.expr("length(t)", call("length", vec![col("t")]));
    t.expr("length(vc)", call("length", vec![col("vc")]));
    t.expr("length(bc)", call("length", vec![col("bc")]));
    t.expr("length('abc')", call("length", vec![s("abc")]));
    t.expr("length(nm)", call("length", vec![col("nm")]));
    t.expr("length(i4)", call("length", vec![col("i4")]));
    t.expr("length(NULL)", call("length", vec![null()]));
    t.expr("upper(t)", call("upper", vec![col("t")]));
    t.expr("upper('a')", call("upper", vec![s("a")]));
    t.expr("upper(vc)", call("upper", vec![col("vc")]));
    t.expr("upper(tc)", call("upper", vec![col("tc")]));
    t.expr("lower(nm)", call("lower", vec![col("nm")]));
    t.expr(
        "substr(t, 1, 2)",
        call("substr", vec![col("t"), num("1"), num("2")]),
    );
    t.expr("substr(t, i8)", call("substr", vec![col("t"), col("i8")]));
    t.expr("substr(t, '1')", call("substr", vec![col("t"), s("1")]));
    t.expr("round(n, 2)", call("round", vec![col("n"), num("2")]));
    t.expr("round(f8)", call("round", vec![col("f8")]));
    t.expr("round(i4)", call("round", vec![col("i4")]));
    t.expr("round(f8, 2)", call("round", vec![col("f8"), num("2")]));
    t.expr("round(i4, 2)", call("round", vec![col("i4"), num("2")]));
    t.expr("power(i4, 2)", call("power", vec![col("i4"), num("2")]));
    t.expr("power(n, 2)", call("power", vec![col("n"), num("2")]));
    t.expr("sqrt(i4)", call("sqrt", vec![col("i4")]));
    t.expr("sqrt(n)", call("sqrt", vec![col("n")]));
    t.expr("mod(i4, i8)", call("mod", vec![col("i4"), col("i8")]));
    t.expr("mod(i4, 2)", call("mod", vec![col("i4"), num("2")]));
    t.expr("mod(i2, i4)", call("mod", vec![col("i2"), col("i4")]));
    t.expr("div(n, 2)", call("div", vec![col("n"), num("2")]));
    t.expr("trunc(f4)", call("trunc", vec![col("f4")]));
    t.expr("ceil(i4)", call("ceil", vec![col("i4")]));
    t.expr("lpad(t, 5)", call("lpad", vec![col("t"), num("5")]));
    t.expr(
        "lpad(t, 5, 'x')",
        call("lpad", vec![col("t"), num("5"), s("x")]),
    );
    t.expr("repeat('a', 3)", call("repeat", vec![s("a"), num("3")]));
    t.expr(
        "to_char(ts, 'YYYY')",
        call("to_char", vec![col("ts"), s("YYYY")]),
    );
    t.expr(
        "to_char(i4, '999')",
        call("to_char", vec![col("i4"), s("999")]),
    );
    t.expr(
        "to_char(d, 'YYYY')",
        call("to_char", vec![col("d"), s("YYYY")]),
    );
    t.expr(
        "date_trunc('day', ts)",
        call("date_trunc", vec![s("day"), col("ts")]),
    );
    t.expr(
        "date_trunc('day', d)",
        call("date_trunc", vec![s("day"), col("d")]),
    );
    t.expr(
        "date_part('year', d)",
        call("date_part", vec![s("year"), col("d")]),
    );
    t.expr("now()", call("now", vec![]));
    t.expr(
        "pg_catalog.upper(t)",
        call("pg_catalog.upper", vec![col("t")]),
    );
    t.expr("nosuch.upper(t)", call("nosuch.upper", vec![col("t")]));
    t.expr("nosuchfn(1)", call("nosuchfn", vec![num("1")]));
    t.expr("nosuchfn()", call("nosuchfn", vec![]));
    t.expr("upper(t, t)", call("upper", vec![col("t"), col("t")]));
    t.expr("int4('7')", call("int4", vec![s("7")]));
    t.expr("text(i4)", call("text", vec![col("i4")]));
    t.expr("int8(i4)", call("int8", vec![col("i4")]));
    t.expr("int4(t)", call("int4", vec![col("t")]));
    t.expr("float8('1.5')", call("float8", vec![s("1.5")]));
    t.expr("date(ts)", call("date", vec![col("ts")]));
    t.expr("text(nm)", call("text", vec![col("nm")]));
    t.expr("int4(d)", call("int4", vec![col("d")]));
    t.expr(
        "pg_catalog.int4(t)",
        call("pg_catalog.int4", vec![col("t")]),
    );
    // PostgreSQL's planner adds the defaults to the call, so its view has none. The typer adds
    // them to the call node. Compare them with the defaults that pg_proc stores.
    t.funcdefaults(
        "make_interval(int4,int4,int4,int4,int4,int4,float8)",
        "0",
        call("make_interval", vec![]),
    );
    t.funcdefaults(
        "make_interval(int4,int4,int4,int4,int4,int4,float8)",
        "2",
        call("make_interval", vec![num("1"), num("2")]),
    );
    t.expr("row_number()", call("row_number", vec![]));
    t.expr("abs(*)", call_star("abs", None));
    t.expr(
        "abs(DISTINCT i4)",
        call_with(
            "abs",
            vec![col("i4")],
            CallParts {
                distinct: true,
                ..Default::default()
            },
        ),
    );
    t.expr(
        "upper(t ORDER BY t)",
        call_with(
            "upper",
            vec![col("t")],
            CallParts {
                order_by: vec![(col("t"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "upper(t) FILTER (WHERE b)",
        call_with(
            "upper",
            vec![col("t")],
            CallParts {
                filter: Some(col("b")),
                ..Default::default()
            },
        ),
    );
    t.done();
}

#[test]
fn variadic_and_polymorphic_calls() {
    let t = T::new("variadic_and_polymorphic_calls");
    t.expr(
        "concat(t, i4, d)",
        call("concat", vec![col("t"), col("i4"), col("d")]),
    );
    t.expr("concat('a', 'b')", call("concat", vec![s("a"), s("b")]));
    t.expr("concat(i4)", call("concat", vec![col("i4")]));
    t.expr("concat()", call("concat", vec![]));
    t.expr(
        "concat_ws(',', t, i4)",
        call("concat_ws", vec![s(","), col("t"), col("i4")]),
    );
    t.expr(
        "format('%s %s', t, i4)",
        call("format", vec![s("%s %s"), col("t"), col("i4")]),
    );
    t.expr("format('x')", call("format", vec![s("x")]));
    t.expr("format(t)", call("format", vec![col("t")]));
    t.expr(
        "num_nulls(i4, t)",
        call("num_nulls", vec![col("i4"), col("t")]),
    );
    t.expr(
        "jsonb_build_object('a', i4)",
        call("jsonb_build_object", vec![s("a"), col("i4")]),
    );
    t.expr(
        "jsonb_build_array(1, t)",
        call("jsonb_build_array", vec![num("1"), col("t")]),
    );
    t.expr(
        "array_length(ia, 1)",
        call("array_length", vec![col("ia"), num("1")]),
    );
    t.expr(
        "array_length(ta, 1)",
        call("array_length", vec![col("ta"), num("1")]),
    );
    t.expr(
        "array_length(i4, 1)",
        call("array_length", vec![col("i4"), num("1")]),
    );
    t.expr(
        "array_length('{1}', 1)",
        call("array_length", vec![s("{1}"), num("1")]),
    );
    t.expr(
        "array_append(ia, 1)",
        call("array_append", vec![col("ia"), num("1")]),
    );
    t.expr(
        "array_append(ia, i8)",
        call("array_append", vec![col("ia"), col("i8")]),
    );
    t.expr(
        "array_append(ia, '1')",
        call("array_append", vec![col("ia"), s("1")]),
    );
    t.expr(
        "array_append(ta, 'x')",
        call("array_append", vec![col("ta"), s("x")]),
    );
    t.expr(
        "array_append(ia, t)",
        call("array_append", vec![col("ia"), col("t")]),
    );
    t.expr(
        "array_append(NULL, 1)",
        call("array_append", vec![null(), num("1")]),
    );
    t.expr(
        "array_cat(ia, ia)",
        call("array_cat", vec![col("ia"), col("ia")]),
    );
    t.expr(
        "array_cat(ia, ta)",
        call("array_cat", vec![col("ia"), col("ta")]),
    );
    t.expr(
        "array_position(ta, 'x')",
        call("array_position", vec![col("ta"), s("x")]),
    );
    t.expr(
        "array_position(ia, 1)",
        call("array_position", vec![col("ia"), num("1")]),
    );
    t.expr(
        "array_remove(ia, 1)",
        call("array_remove", vec![col("ia"), num("1")]),
    );
    t.expr(
        "array_to_string(ia, ',')",
        call("array_to_string", vec![col("ia"), s(",")]),
    );
    t.expr("cardinality(ia)", call("cardinality", vec![col("ia")]));
    t.expr("array_ndims('x')", call("array_ndims", vec![s("x")]));
    t.expr(
        "coalesce(array_length(ia, 1), 0)",
        coalesce(vec![
            call("array_length", vec![col("ia"), num("1")]),
            num("0"),
        ]),
    );
    t.expr(
        "nullif(length(t), 0)",
        nullif(call("length", vec![col("t")]), num("0")),
    );
    t.expr(
        "lower(upper(t) || 'x')",
        call(
            "lower",
            vec![op("||", call("upper", vec![col("t")]), s("x"))],
        ),
    );
    t.done();
}

#[test]
fn aggregate_calls() {
    let t = T::new("aggregate_calls");
    t.expr("sum(i4)", call("sum", vec![col("i4")]));
    t.expr("sum(i2)", call("sum", vec![col("i2")]));
    t.expr("sum(i8)", call("sum", vec![col("i8")]));
    t.expr("sum(n2)", call("sum", vec![col("n2")]));
    t.expr("sum(f4)", call("sum", vec![col("f4")]));
    t.expr("sum(iv)", call("sum", vec![col("iv")]));
    t.expr("sum('1')", call("sum", vec![s("1")]));
    t.expr("avg(i4)", call("avg", vec![col("i4")]));
    t.expr("avg(f8)", call("avg", vec![col("f8")]));
    t.expr("count(*)", call_star("count", None));
    t.expr("count(t)", call("count", vec![col("t")]));
    t.expr("count(1)", call("count", vec![num("1")]));
    t.expr("count('x')", call("count", vec![s("x")]));
    t.expr(
        "count(DISTINCT 'x')",
        call_with(
            "count",
            vec![s("x")],
            CallParts {
                distinct: true,
                ..Default::default()
            },
        ),
    );
    t.expr("max(t)", call("max", vec![col("t")]));
    t.expr("max(vc)", call("max", vec![col("vc")]));
    t.expr("max(bc)", call("max", vec![col("bc")]));
    t.expr("max(tc)", call("max", vec![col("tc")]));
    t.expr("max('a')", call("max", vec![s("a")]));
    t.expr("min(d)", call("min", vec![col("d")]));
    t.expr("min(ia)", call("min", vec![col("ia")]));
    t.expr("max(b)", call("max", vec![col("b")]));
    t.expr("max(j)", call("max", vec![col("j")]));
    t.expr("bool_and(b)", call("bool_and", vec![col("b")]));
    t.expr("bool_or(i4)", call("bool_or", vec![col("i4")]));
    t.expr("array_agg(i4)", call("array_agg", vec![col("i4")]));
    t.expr("array_agg(ia)", call("array_agg", vec![col("ia")]));
    t.expr("array_agg(t)", call("array_agg", vec![col("t")]));
    t.expr(
        "array_agg(t ORDER BY i4)",
        call_with(
            "array_agg",
            vec![col("t")],
            CallParts {
                order_by: vec![(col("i4"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "array_agg(i4 ORDER BY 'x')",
        call_with(
            "array_agg",
            vec![col("i4")],
            CallParts {
                order_by: vec![(s("x"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "string_agg(t, ',')",
        call("string_agg", vec![col("t"), s(",")]),
    );
    t.expr(
        "string_agg(vc, ',')",
        call("string_agg", vec![col("vc"), s(",")]),
    );
    t.expr(
        "string_agg(i4, ',')",
        call("string_agg", vec![col("i4"), s(",")]),
    );
    t.expr(
        "string_agg(t, ',' ORDER BY t)",
        call_with(
            "string_agg",
            vec![col("t"), s(",")],
            CallParts {
                order_by: vec![(col("t"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "string_agg(tc, tp) IS NULL",
        is_null(call("string_agg", vec![col("tc"), col("tp")])),
    );
    t.expr(
        "sum(i4) FILTER (WHERE b)",
        call_with(
            "sum",
            vec![col("i4")],
            CallParts {
                filter: Some(col("b")),
                ..Default::default()
            },
        ),
    );
    t.expr(
        "sum(i4) FILTER (WHERE i4)",
        call_with(
            "sum",
            vec![col("i4")],
            CallParts {
                filter: Some(col("i4")),
                ..Default::default()
            },
        ),
    );
    t.expr(
        "count(*) FILTER (WHERE i4 > 0)",
        call_star("count", Some(op(">", col("i4"), num("0")))),
    );
    t.expr(
        "sum(i4) + 1",
        op("+", call("sum", vec![col("i4")]), num("1")),
    );
    t.expr(
        "sum(i4) / count(*)",
        op("/", call("sum", vec![col("i4")]), call_star("count", None)),
    );
    t.expr(
        "coalesce(sum(i4), 0)",
        coalesce(vec![call("sum", vec![col("i4")]), num("0")]),
    );
    t.expr("sum(t)", call("sum", vec![col("t")]));
    t.expr("sum(*)", call_star("sum", None));
    t.expr("count()", call("count", vec![]));
    t.expr("sum(i4, i4)", call("sum", vec![col("i4"), col("i4")]));
    t.expr(
        "percentile_cont(0.5) WITHIN GROUP (ORDER BY f8)",
        call_with(
            "percentile_cont",
            vec![num("0.5")],
            CallParts {
                within_group: vec![(col("f8"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "percentile_cont(0.5) WITHIN GROUP (ORDER BY i4)",
        call_with(
            "percentile_cont",
            vec![num("0.5")],
            CallParts {
                within_group: vec![(col("i4"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "percentile_disc(0.5) WITHIN GROUP (ORDER BY t)",
        call_with(
            "percentile_disc",
            vec![num("0.5")],
            CallParts {
                within_group: vec![(col("t"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "percentile_disc(0.5) WITHIN GROUP (ORDER BY 'x')",
        call_with(
            "percentile_disc",
            vec![num("0.5")],
            CallParts {
                within_group: vec![(s("x"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "mode() WITHIN GROUP (ORDER BY i4)",
        call_with(
            "mode",
            vec![],
            CallParts {
                within_group: vec![(col("i4"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "mode() WITHIN GROUP (ORDER BY tc)",
        call_with(
            "mode",
            vec![],
            CallParts {
                within_group: vec![(col("tc"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "rank(1) WITHIN GROUP (ORDER BY i4)",
        call_with(
            "rank",
            vec![num("1")],
            CallParts {
                within_group: vec![(col("i4"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "rank(1) WITHIN GROUP (ORDER BY i8)",
        call_with(
            "rank",
            vec![num("1")],
            CallParts {
                within_group: vec![(col("i8"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "rank('a') WITHIN GROUP (ORDER BY t)",
        call_with(
            "rank",
            vec![s("a")],
            CallParts {
                within_group: vec![(col("t"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "rank('a') WITHIN GROUP (ORDER BY tc)",
        call_with(
            "rank",
            vec![s("a")],
            CallParts {
                within_group: vec![(col("tc"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "rank(1, 2) WITHIN GROUP (ORDER BY i4)",
        call_with(
            "rank",
            vec![num("1"), num("2")],
            CallParts {
                within_group: vec![(col("i4"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "sum(i4) WITHIN GROUP (ORDER BY i4)",
        call_with(
            "sum",
            vec![col("i4")],
            CallParts {
                within_group: vec![(col("i4"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr("mode()", call("mode", vec![]));
    t.expr(
        "percentile_cont(0.5)",
        call("percentile_cont", vec![num("0.5")]),
    );
    t.expr(
        "percentile_cont(0.5, 1) WITHIN GROUP (ORDER BY f8)",
        call_with(
            "percentile_cont",
            vec![num("0.5"), num("1")],
            CallParts {
                within_group: vec![(col("f8"), false)],
                ..Default::default()
            },
        ),
    );
    t.done();
}

#[test]
fn collation_assignment() {
    let t = T::new("collation_assignment");
    t.expr("t COLLATE \"C\"", collate(col("t"), "C"));
    t.expr("'a' COLLATE \"C\"", collate(s("a"), "C"));
    t.expr(
        "t COLLATE \"C\" = 'a'",
        op("=", collate(col("t"), "C"), s("a")),
    );
    t.expr(
        "t = 'a' COLLATE \"C\"",
        op("=", col("t"), collate(s("a"), "C")),
    );
    t.expr("tc = tp", op("=", col("tc"), col("tp")));
    t.expr("tc = t", op("=", col("tc"), col("t")));
    t.expr("t = tc", op("=", col("t"), col("tc")));
    t.expr("tc = 'x'", op("=", col("tc"), s("x")));
    t.expr(
        "(tc || tp) IS NULL",
        is_null(op("||", col("tc"), col("tp"))),
    );
    t.expr("tc || t", op("||", col("tc"), col("t")));
    t.expr(
        "(tc || tp) = t",
        op("=", op("||", col("tc"), col("tp")), col("t")),
    );
    t.expr(
        "t COLLATE \"C\" = t COLLATE \"POSIX\"",
        op("=", collate(col("t"), "C"), collate(col("t"), "POSIX")),
    );
    t.expr(
        "t COLLATE \"C\" = t COLLATE \"C\"",
        op("=", collate(col("t"), "C"), collate(col("t"), "C")),
    );
    t.expr(
        "tc = tp COLLATE \"C\"",
        op("=", col("tc"), collate(col("tp"), "C")),
    );
    t.expr("upper(tc)", call("upper", vec![col("tc")]));
    t.expr(
        "upper(t COLLATE \"C\")",
        call("upper", vec![collate(col("t"), "C")]),
    );
    t.expr(
        "lower(t COLLATE \"C\") = tp",
        op("=", call("lower", vec![collate(col("t"), "C")]), col("tp")),
    );
    t.expr("i4 COLLATE \"C\"", collate(col("i4"), "C"));
    t.expr("t COLLATE \"nope\"", collate(col("t"), "nope"));
    t.expr("t COLLATE \"default\"", collate(col("t"), "default"));
    t.expr("length(tc)", call("length", vec![col("tc")]));
    t.expr(
        "length(tc || tp)",
        call("length", vec![op("||", col("tc"), col("tp"))]),
    );
    t.expr("nm = tp", op("=", col("nm"), col("tp")));
    t.expr(
        "t::varchar(5) COLLATE \"C\"",
        collate(cast(col("t"), ty1("varchar", 5)), "C"),
    );
    t.expr(
        "(t COLLATE \"C\")::varchar(5)",
        cast(collate(col("t"), "C"), ty1("varchar", 5)),
    );
    t.expr("tc::varchar", cast(col("tc"), ty("varchar")));
    t.expr("tc::int4", cast(col("tc"), ty("int4")));
    t.expr(
        "i4::text || tc",
        op("||", cast(col("i4"), ty("text")), col("tc")),
    );
    t.expr(
        "ARRAY[tc, tp] IS NULL",
        is_null(array(vec![col("tc"), col("tp")])),
    );
    t.expr(
        "ARRAY[t COLLATE \"C\"]",
        array(vec![collate(col("t"), "C")]),
    );
    t.expr(
        "tc IN (tp, 'x')",
        in_list(col("tc"), vec![col("tp"), s("x")]),
    );
    t.expr(
        "tc BETWEEN t AND tp",
        between(col("tc"), col("t"), col("tp")),
    );
    t.expr(
        "ROW(tc, i4) = ROW(tp, 1)",
        op(
            "=",
            row(vec![col("tc"), col("i4")]),
            row(vec![col("tp"), num("1")]),
        ),
    );
    t.expr("nullif(tc, t)", nullif(col("tc"), col("t")));
    t.expr(
        "t = ANY (ARRAY[tc])",
        any("=", col("t"), array(vec![col("tc")])),
    );
    t.expr("ta || tc", op("||", col("ta"), col("tc")));
    t.expr(
        "max(t COLLATE \"C\")",
        call("max", vec![collate(col("t"), "C")]),
    );
    t.expr(
        "string_agg(t, ',' ORDER BY tc)",
        call_with(
            "string_agg",
            vec![col("t"), s(",")],
            CallParts {
                order_by: vec![(col("tc"), false)],
                ..Default::default()
            },
        ),
    );
    t.expr(
        "count(DISTINCT tc || tp)",
        call_with(
            "count",
            vec![op("||", col("tc"), col("tp"))],
            CallParts {
                distinct: true,
                ..Default::default()
            },
        ),
    );
    t.expr(
        "array_agg(i4 ORDER BY tc || tp)",
        call_with(
            "array_agg",
            vec![col("i4")],
            CallParts {
                order_by: vec![(op("||", col("tc"), col("tp")), false)],
                ..Default::default()
            },
        ),
    );
    t.done();
}

#[test]
fn sql_value_functions() {
    let t = T::new("sql_value_functions");
    t.expr(
        "current_date",
        sql_value(SqlValueFunction::CurrentDate, None),
    );
    t.expr(
        "current_time",
        sql_value(SqlValueFunction::CurrentTime, None),
    );
    t.expr(
        "current_time(2)",
        sql_value(SqlValueFunction::CurrentTime, Some(2)),
    );
    t.expr(
        "current_timestamp",
        sql_value(SqlValueFunction::CurrentTimestamp, None),
    );
    t.expr(
        "current_timestamp(3)",
        sql_value(SqlValueFunction::CurrentTimestamp, Some(3)),
    );
    t.expr("localtime", sql_value(SqlValueFunction::LocalTime, None));
    t.expr(
        "localtimestamp(2)",
        sql_value(SqlValueFunction::LocalTimestamp, Some(2)),
    );
    t.expr(
        "current_user",
        sql_value(SqlValueFunction::CurrentUser, None),
    );
    t.expr(
        "session_user",
        sql_value(SqlValueFunction::SessionUser, None),
    );
    t.expr(
        "current_catalog",
        sql_value(SqlValueFunction::CurrentCatalog, None),
    );
    t.expr(
        "current_schema",
        sql_value(SqlValueFunction::CurrentSchema, None),
    );
    t.expr(
        "current_user = t",
        op(
            "=",
            sql_value(SqlValueFunction::CurrentUser, None),
            col("t"),
        ),
    );
    t.expr(
        "current_date + 1",
        op(
            "+",
            sql_value(SqlValueFunction::CurrentDate, None),
            num("1"),
        ),
    );
    t.done();
}

#[test]
fn row_counts() {
    let t = T::new("row_counts");
    t.limit("1", num("1"));
    t.limit("'5'", s("5"));
    t.limit("1.5", num("1.5"));
    t.limit("3000000000", num("3000000000"));
    t.limit("'a'", s("a"));
    t.limit("true", tru());
    t.limit("NULL", null());
    t.limit("1 + 1", op("+", num("1"), num("1")));
    t.limit("'x' || 'y'", op("||", s("x"), s("y")));
    t.done();
}

#[test]
fn parameter_types() {
    let t = T::new("parameter_types");
    t.prepare("$1 + 1", op("+", param(1), num("1")));
    t.prepare("i4 + $1", op("+", col("i4"), param(1)));
    t.prepare("i8 + $1", op("+", col("i8"), param(1)));
    t.prepare("$1 = t", op("=", param(1), col("t")));
    t.prepare("$1 = vc", op("=", param(1), col("vc")));
    t.prepare("$1 = bc", op("=", param(1), col("bc")));
    t.prepare("$1 = d", op("=", param(1), col("d")));
    t.prepare("$1", param(1));
    t.prepare("$1 || 'x'", op("||", param(1), s("x")));
    t.prepare("$1 || t", op("||", param(1), col("t")));
    t.prepare("$1 || ia", op("||", param(1), col("ia")));
    t.prepare("$1 + $2", op("+", param(1), param(2)));
    t.prepare("$1 = $2", op("=", param(1), param(2)));
    t.prepare("$1 + $1", op("+", param(1), param(1)));
    t.prepare("$1::int4", cast(param(1), ty("int4")));
    t.prepare("$1::numeric(10,2)", cast(param(1), ty2("numeric", 10, 2)));
    t.prepare(
        "$1::int4 + $1",
        op("+", cast(param(1), ty("int4")), param(1)),
    );
    t.prepare(
        "$1::int4 = $1::text",
        op("=", cast(param(1), ty("int4")), cast(param(1), ty("text"))),
    );
    t.prepare(
        "$1 + i4 = $1 || t",
        op(
            "=",
            op("+", param(1), col("i4")),
            op("||", param(1), col("t")),
        ),
    );
    t.prepare("coalesce($1, i8)", coalesce(vec![param(1), col("i8")]));
    t.prepare("coalesce($1, $2)", coalesce(vec![param(1), param(2)]));
    t.prepare("coalesce($1, 'x')", coalesce(vec![param(1), s("x")]));
    t.prepare("$1 IN (1, 2)", in_list(param(1), vec![num("1"), num("2")]));
    t.prepare(
        "$1 IN (i8, 2)",
        in_list(param(1), vec![col("i8"), num("2")]),
    );
    t.prepare(
        "i4 IN ($1, $2)",
        in_list(col("i4"), vec![param(1), param(2)]),
    );
    t.prepare(
        "i4 IN ($1, i8)",
        in_list(col("i4"), vec![param(1), col("i8")]),
    );
    t.prepare(
        "$1 BETWEEN i4 AND i8",
        between(param(1), col("i4"), col("i8")),
    );
    t.prepare("$1 BETWEEN 1 AND 2", between(param(1), num("1"), num("2")));
    t.prepare(
        "i4 BETWEEN $1 AND $2",
        between(col("i4"), param(1), param(2)),
    );
    t.prepare(
        "$1 BETWEEN SYMMETRIC i8 AND i4",
        between_symmetric(param(1), col("i8"), col("i4")),
    );
    t.prepare("$1 IS NULL", is_null(param(1)));
    t.prepare("$2 = i4", op("=", param(2), col("i4")));
    t.prepare(
        "CASE WHEN $1 THEN $2 ELSE i4 END",
        case(None, vec![(param(1), param(2))], Some(col("i4"))),
    );
    t.prepare(
        "CASE $1 WHEN i8 THEN 1 END",
        case(Some(param(1)), vec![(col("i8"), num("1"))], None),
    );
    t.prepare(
        "CASE WHEN b THEN $1 END",
        case(None, vec![(col("b"), param(1))], None),
    );
    t.prepare("upper($1)", call("upper", vec![param(1)]));
    t.prepare("abs($1)", call("abs", vec![param(1)]));
    t.prepare("length($1)", call("length", vec![param(1)]));
    t.prepare("substr($1, $2)", call("substr", vec![param(1), param(2)]));
    t.prepare(
        "length($1) + $2",
        op("+", call("length", vec![param(1)]), param(2)),
    );
    t.prepare("concat($1, $2)", call("concat", vec![param(1), param(2)]));
    t.prepare("$1 ~~ 'a'", op("~~", param(1), s("a")));
    t.prepare("t ~~ $1", op("~~", col("t"), param(1)));
    t.prepare("ARRAY[$1, 1]", array(vec![param(1), num("1")]));
    t.prepare("ARRAY[$1]", array(vec![param(1)]));
    t.prepare(
        "ARRAY[$1]::int8[]",
        cast(array(vec![param(1)]), array_of(ty("int8"))),
    );
    t.prepare("$1 = ANY (ia)", any("=", param(1), col("ia")));
    t.prepare("i4 = ANY ($1)", any("=", col("i4"), param(1)));
    t.prepare("t = ANY ($1)", any("=", col("t"), param(1)));
    t.prepare("nullif($1, i8)", nullif(param(1), col("i8")));
    t.prepare("greatest($1, n)", greatest(vec![param(1), col("n")]));
    t.prepare("$1 IS DISTINCT FROM i2", distinct(param(1), col("i2")));
    t.prepare("NOT $1", not(param(1)));
    t.prepare("$1 AND b", and(param(1), col("b")));
    t.prepare("$1 IS TRUE", bool_test(param(1), BooleanTest::IsTrue));
    t.prepare("$1 COLLATE \"C\"", collate(param(1), "C"));
    t.prepare("sum($1)", call("sum", vec![param(1)]));
    t.prepare("max($1)", call("max", vec![param(1)]));
    t.prepare("count($1)", call("count", vec![param(1)]));
    t.prepare("- $1", prefix("-", param(1)));
    t.prepare("d + $1", op("+", col("d"), param(1)));
    t.prepare("ts + $1", op("+", col("ts"), param(1)));
    t.prepared(
        "int8",
        "$1 + i4",
        op("+", declared(1, ty("int8")), col("i4")),
    );
    t.prepared(
        "int8",
        "$1 || t",
        op("||", declared(1, ty("int8")), col("t")),
    );
    t.prepared(
        "text",
        "$1 + i4",
        op("+", declared(1, ty("text")), col("i4")),
    );
    t.prepared(
        "int4, text",
        "$1 = $2",
        op("=", declared(1, ty("int4")), declared(2, ty("text"))),
    );
    t.prepared("numeric(10,2)", "$1", declared(1, ty2("numeric", 10, 2)));
    // A declared unknown is no declaration: the first use decides the type.
    t.prepared(
        "unknown",
        "($1 + 1) + $1",
        op(
            "+",
            op("+", declared(1, ty("unknown")), num("1")),
            declared(1, ty("unknown")),
        ),
    );
    t.prepared("unknown", "$1", declared(1, ty("unknown")));
    t.prepared(
        "unknown",
        "$1 + i4",
        op("+", declared(1, ty("unknown")), col("i4")),
    );
    t.prepared("nosuchtype", "$1", declared(1, ty("nosuchtype")));
    t.done();
}

#[test]
fn set_operations_and_values() {
    let t = T::new("set_operations_and_values");
    t.query(
        "SELECT 1 UNION SELECT 2.5",
        &[UnifyKind::Union],
        vec![num("1"), num("2.5")],
    );
    t.query(
        "SELECT 1 UNION SELECT NULL",
        &[UnifyKind::Union],
        vec![num("1"), null()],
    );
    t.query(
        "SELECT NULL UNION SELECT NULL",
        &[UnifyKind::Union],
        vec![null(), null()],
    );
    t.query(
        "SELECT NULL UNION SELECT 1",
        &[UnifyKind::Union],
        vec![null(), num("1")],
    );
    t.query(
        "SELECT 'a' UNION SELECT 'b'",
        &[UnifyKind::Union],
        vec![s("a"), s("b")],
    );
    t.query(
        "SELECT 'a' UNION SELECT 1",
        &[UnifyKind::Union],
        vec![s("a"), num("1")],
    );
    t.query(
        "SELECT '1' UNION SELECT 1",
        &[UnifyKind::Union],
        vec![s("1"), num("1")],
    );
    t.query(
        "SELECT i4 FROM t UNION SELECT t FROM t",
        &[UnifyKind::Union],
        vec![col("i4"), col("t")],
    );
    t.query(
        "SELECT n2 FROM t UNION SELECT n2 FROM t",
        &[UnifyKind::Union],
        vec![col("n2"), col("n2")],
    );
    t.query(
        "SELECT n2 FROM t UNION SELECT n FROM t",
        &[UnifyKind::Union],
        vec![col("n2"), col("n")],
    );
    t.query(
        "SELECT vc FROM t UNION SELECT bc FROM t",
        &[UnifyKind::Union],
        vec![col("vc"), col("bc")],
    );
    t.query(
        "SELECT vc FROM t UNION SELECT vc FROM t",
        &[UnifyKind::Union],
        vec![col("vc"), col("vc")],
    );
    t.query(
        "SELECT vc FROM t UNION SELECT 'x'",
        &[UnifyKind::Union],
        vec![col("vc"), s("x")],
    );
    t.query(
        "SELECT 1 UNION SELECT 2 UNION SELECT 3.5",
        &[UnifyKind::Union, UnifyKind::Union],
        vec![num("1"), num("2"), num("3.5")],
    );
    t.query(
        "SELECT i2 FROM t UNION SELECT i4 FROM t UNION SELECT i8 FROM t",
        &[UnifyKind::Union, UnifyKind::Union],
        vec![col("i2"), col("i4"), col("i8")],
    );
    t.query(
        "SELECT i4 FROM t INTERSECT SELECT i8 FROM t",
        &[UnifyKind::Intersect],
        vec![col("i4"), col("i8")],
    );
    t.query(
        "SELECT i4 FROM t INTERSECT SELECT b FROM t",
        &[UnifyKind::Intersect],
        vec![col("i4"), col("b")],
    );
    t.query(
        "SELECT tc FROM t EXCEPT SELECT tp FROM t",
        &[UnifyKind::Except],
        vec![col("tc"), col("tp")],
    );
    // Only UNION ALL accepts two implicit collations, and then its column has none.
    // A later operation takes the collation of its other input.
    t.query(
        "SELECT tc FROM t UNION SELECT tp FROM t",
        &[UnifyKind::Union],
        vec![col("tc"), col("tp")],
    );
    t.query(
        "SELECT tc FROM t UNION SELECT tp FROM t UNION SELECT t FROM t",
        &[UnifyKind::Union, UnifyKind::Union],
        vec![col("tc"), col("tp"), col("t")],
    );
    t.query(
        "SELECT tc FROM t UNION ALL SELECT tp FROM t UNION SELECT t FROM t",
        &[UnifyKind::UnionAll, UnifyKind::Union],
        vec![col("tc"), col("tp"), col("t")],
    );
    t.query(
        "SELECT tc FROM t UNION ALL SELECT tp FROM t UNION ALL SELECT tc FROM t",
        &[UnifyKind::UnionAll, UnifyKind::UnionAll],
        vec![col("tc"), col("tp"), col("tc")],
    );
    t.query(
        "SELECT d FROM t EXCEPT SELECT ts FROM t",
        &[UnifyKind::Except],
        vec![col("d"), col("ts")],
    );
    t.query(
        "SELECT t FROM t UNION SELECT tc FROM t",
        &[UnifyKind::Union],
        vec![col("t"), col("tc")],
    );
    t.query(
        "SELECT tc FROM t UNION SELECT t COLLATE \"POSIX\" FROM t",
        &[UnifyKind::Union],
        vec![col("tc"), collate(col("t"), "POSIX")],
    );
    t.query(
        "SELECT f4 FROM t UNION SELECT n FROM t",
        &[UnifyKind::Union],
        vec![col("f4"), col("n")],
    );
    t.query(
        "VALUES (1), (2.5)",
        &[UnifyKind::Values],
        vec![num("1"), num("2.5")],
    );
    t.query(
        "VALUES ('a'), ('b')",
        &[UnifyKind::Values],
        vec![s("a"), s("b")],
    );
    t.query(
        "VALUES (1), ('2')",
        &[UnifyKind::Values],
        vec![num("1"), s("2")],
    );
    t.query(
        "VALUES (NULL), (NULL)",
        &[UnifyKind::Values],
        vec![null(), null()],
    );
    t.query(
        "VALUES (1), ('x')",
        &[UnifyKind::Values],
        vec![num("1"), s("x")],
    );
    t.query(
        "VALUES (1), (true)",
        &[UnifyKind::Values],
        vec![num("1"), tru()],
    );
    t.query(
        "VALUES (1::int8), (2), (NULL)",
        &[UnifyKind::Values],
        vec![cast(num("1"), ty("int8")), num("2"), null()],
    );
    t.query(
        "VALUES ('a'::varchar(5)), ('b'::varchar(5))",
        &[UnifyKind::Values],
        vec![
            cast(s("a"), ty1("varchar", 5)),
            cast(s("b"), ty1("varchar", 5)),
        ],
    );
    t.query(
        "VALUES ('a'::varchar(5)), ('b'::varchar(6))",
        &[UnifyKind::Values],
        vec![
            cast(s("a"), ty1("varchar", 5)),
            cast(s("b"), ty1("varchar", 6)),
        ],
    );
    t.query(
        "VALUES ('a' COLLATE \"C\"), ('b' COLLATE \"POSIX\")",
        &[UnifyKind::Values],
        vec![collate(s("a"), "C"), collate(s("b"), "POSIX")],
    );
    t.query("VALUES (1)", &[UnifyKind::Values], vec![num("1")]);
    t.query("VALUES ('a')", &[UnifyKind::Values], vec![s("a")]);
    t.done();
}

#[test]
fn join_using_columns() {
    let t = T::new("join_using_columns");
    t.join_using(
        "SELECT x FROM (SELECT i4 AS x FROM t) a JOIN (SELECT i8 AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("i4"),
        col("i8"),
    );
    t.join_using(
        "SELECT x FROM (SELECT i4 AS x FROM t) a JOIN (SELECT i4 AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("i4"),
        col("i4"),
    );
    t.join_using(
        "SELECT x FROM (SELECT vc AS x FROM t) a JOIN (SELECT t AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("vc"),
        col("t"),
    );
    t.join_using(
        "SELECT x FROM (SELECT vc AS x FROM t) a JOIN (SELECT vcu AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("vc"),
        col("vcu"),
    );
    t.join_using(
        "SELECT x FROM (SELECT vc AS x FROM t) a JOIN (SELECT vc AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("vc"),
        col("vc"),
    );
    t.join_using(
        "SELECT x FROM (SELECT n2 AS x FROM t) a JOIN (SELECT n AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("n2"),
        col("n"),
    );
    t.join_using(
        "SELECT x FROM (SELECT d AS x FROM t) a JOIN (SELECT tz AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("d"),
        col("tz"),
    );
    t.join_using(
        "SELECT x FROM (SELECT i4 AS x FROM t) a JOIN (SELECT t AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("i4"),
        col("t"),
    );
    t.join_using(
        "SELECT x FROM (SELECT i4 AS x FROM t) a JOIN (SELECT b AS x FROM t) b USING (x)",
        UsingJoinKind::Inner,
        col("i4"),
        col("b"),
    );
    t.done();
}

#[test]
fn recursive_queries() {
    let t = T::new("recursive_queries");
    t.recursive("1", "x + 1", num("1"), "i4", op("+", col("i4"), num("1")));
    t.recursive(
        "1",
        "x + 1.5",
        num("1"),
        "i4",
        op("+", col("i4"), num("1.5")),
    );
    t.recursive("'a'", "x || 'b'", s("a"), "t", op("||", col("t"), s("b")));
    t.recursive("NULL", "x || 'b'", null(), "t", op("||", col("t"), s("b")));
    t.recursive("NULL", "x", null(), "t", col("t"));
    t.recursive(
        "'a'",
        "x || 'b' COLLATE \"C\"",
        s("a"),
        "t",
        op("||", col("t"), collate(s("b"), "C")),
    );
    t.recursive(
        "'a' COLLATE \"C\"",
        "x || 'b'",
        collate(s("a"), "C"),
        "tc",
        op("||", col("tc"), s("b")),
    );
    t.recursive(
        "1::numeric(10, 2)",
        "x + 1",
        cast(num("1"), ty2("numeric", 10, 2)),
        "n2",
        op("+", col("n2"), num("1")),
    );
    t.recursive(
        "1::numeric(10, 2)",
        "x",
        cast(num("1"), ty2("numeric", 10, 2)),
        "n2",
        col("n2"),
    );
    t.recursive(
        "'a'::varchar(5)",
        "x || 'b'",
        cast(s("a"), ty1("varchar", 5)),
        "vc",
        op("||", col("vc"), s("b")),
    );
    t.recursive(
        "'a'::varchar(5)",
        "x",
        cast(s("a"), ty1("varchar", 5)),
        "vc",
        col("vc"),
    );
    t.recursive("true", "x + 1", tru(), "b", op("+", col("b"), num("1")));
    t.done();
}

#[test]
fn bit_string_constants() {
    let t = T::new("bit_string_constants");
    t.expr("B'101'", bits("b101"));
    t.expr("X'1F'", bits("x1F"));
    t.expr("B'101' || B'11'", op("||", bits("b101"), bits("b11")));
    t.expr("B'101' = B'101'", op("=", bits("b101"), bits("b101")));
    t.expr("B'101' & B'110'", op("&", bits("b101"), bits("b110")));
    t.expr("B'101' = '101'", op("=", bits("b101"), s("101")));
    t.expr("B'101'::int4", cast(bits("b101"), ty("int4")));
    t.expr("B'101'::text", cast(bits("b101"), ty("text")));
    t.expr("B'101' || 'x'", op("||", bits("b101"), s("x")));
    t.done();
}

#[test]
fn assignment_conversions() {
    let t = T::new("assignment_conversions");
    t.default("varchar(5)", "'abc'", ty1("varchar", 5), s("abc"));
    t.default("varchar(5)", "1", ty1("varchar", 5), num("1"));
    t.default("bpchar(5)", "'ab'", ty1("bpchar", 5), s("ab"));
    t.default("int4", "'5'", ty("int4"), s("5"));
    t.default("int4", "1.5", ty("int4"), num("1.5"));
    t.default("int4", "'x'", ty("int4"), s("x"));
    t.default("int8", "1", ty("int8"), num("1"));
    t.default("int2", "1", ty("int2"), num("1"));
    t.default("float8", "1", ty("float8"), num("1"));
    t.default("numeric(10,2)", "1", ty2("numeric", 10, 2), num("1"));
    t.default("numeric(10,2)", "1.5", ty2("numeric", 10, 2), num("1.5"));
    t.default("text", "1", ty("text"), num("1"));
    t.default("text", "'a' || 'b'", ty("text"), op("||", s("a"), s("b")));
    t.default("bool", "1", ty("bool"), num("1"));
    t.default("bool", "'t'", ty("bool"), s("t"));
    t.default("date", "now()", ty("date"), call("now", vec![]));
    t.default(
        "timestamp(3)",
        "now()",
        ty1("timestamp", 3),
        call("now", vec![]),
    );
    t.default("int4", "now()", ty("int4"), call("now", vec![]));
    t.default("int4[]", "'{1}'", array_of(ty("int4")), s("{1}"));
    t.default(
        "int4[]",
        "ARRAY[1, 2]",
        array_of(ty("int4")),
        array(vec![num("1"), num("2")]),
    );
    t.default(
        "int8[]",
        "ARRAY[1, 2]",
        array_of(ty("int8")),
        array(vec![num("1"), num("2")]),
    );
    t.insert("vc", "'abcdefgh'", s("abcdefgh"));
    t.insert("vc", "1", num("1"));
    t.insert("i4", "'1'", s("1"));
    t.insert("i4", "1.5", num("1.5"));
    t.insert("i4", "true", tru());
    t.insert("b", "1", num("1"));
    t.insert("d", "'2020-01-01'", s("2020-01-01"));
    t.insert("d", "1", num("1"));
    t.insert("ia", "ARRAY['1']", array(vec![s("1")]));
    t.insert("ia", "'{1}'", s("{1}"));
    t.insertparam("i4", "$1", param(1));
    t.insert("n2", "1::int8", cast(num("1"), ty("int8")));
    t.insert("i2", "1::int8", cast(num("1"), ty("int8")));
    t.insert("t", "1::int4", cast(num("1"), ty("int4")));
    t.insert("i4", "'x'::text", cast(s("x"), ty("text")));
    t.insert("j", "'x'::text", cast(s("x"), ty("text")));
    t.insert("i4", "now()", call("now", vec![]));
    t.insert("ts", "now()", call("now", vec![]));
    t.insert("o", "1::int8", cast(num("1"), ty("int8")));
    t.insert("f4", "1.5", num("1.5"));
    t.insert("i8", "1.5::float8", cast(num("1.5"), ty("float8")));
    t.insert("j", "'{}'", s("{}"));
    t.done();
}

/// Statements that PostgreSQL accepts and the typer refuses with 0A000.
#[test]
fn refusals() {
    let t = T::new("refusals");
    let refused = |expr| {
        let error = t
            .typer_only(expr)
            .expect_err("the typer refuses the expression");
        let error = PgError::expect(&error);
        assert_eq!(
            error.code,
            errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
            "{}",
            error.message
        );
        error.message.clone()
    };
    assert_eq!(
        refused(call("md5", vec![col("t")])),
        "function md5(text) is not supported"
    );
    t.done();
}

#[test]
fn subquery_comparisons() {
    let t = T::new("subquery_comparisons");
    t.sublink("i4 IN (SELECT i4 FROM t)", col("i4"), &["i4"]);
    t.sublink(
        "(i4, t) IN (SELECT i8, vc FROM t)",
        row(vec![col("i4"), col("t")]),
        &["i8", "vc"],
    );
    t.sublink(
        "(i2, tc) IN (SELECT n, t FROM t)",
        row(vec![col("i2"), col("tc")]),
        &["n", "t"],
    );
    t.sublink(
        "(i4, t) IN (SELECT i4, i4 FROM t)",
        row(vec![col("i4"), col("t")]),
        &["i4", "i4"],
    );
    t.sublink("i4 IN (SELECT i8 FROM t)", col("i4"), &["i8"]);
    t.sublink("i4 IN (SELECT n FROM t)", col("i4"), &["n"]);
    t.sublink("'1' IN (SELECT i4 FROM t)", s("1"), &["i4"]);
    t.sublink("t IN (SELECT vc FROM t)", col("t"), &["vc"]);
    t.sublink("bc IN (SELECT t FROM t)", col("bc"), &["t"]);
    t.sublink("tc IN (SELECT tp FROM t)", col("tc"), &["tp"]);
    t.sublink("t IN (SELECT tc FROM t)", col("t"), &["tc"]);
    t.sublink("i4 IN (SELECT t FROM t)", col("i4"), &["t"]);
    t.sublink(
        "(i4, t) IN (SELECT i8 FROM t)",
        row(vec![col("i4"), col("t")]),
        &["i8"],
    );
    t.sublink("i4 IN (SELECT i8, t FROM t)", col("i4"), &["i8", "t"]);
    t.quantified_sublink(
        "i4 < ANY (SELECT i8 FROM t)",
        "<",
        false,
        col("i4"),
        &["i8"],
    );
    t.quantified_sublink(
        "i4 <> ALL (SELECT i8 FROM t)",
        "<>",
        true,
        col("i4"),
        &["i8"],
    );
    t.quantified_sublink("i4 >= ALL (SELECT n FROM t)", ">=", true, col("i4"), &["n"]);
    t.quantified_sublink("t < ANY (SELECT tc FROM t)", "<", false, col("t"), &["tc"]);
    t.quantified_sublink(
        "i4 < ANY (SELECT i8, t FROM t)",
        "<",
        false,
        col("i4"),
        &["i8", "t"],
    );
    t.quantified_sublink(
        "(i4, t) <> ALL (SELECT i8, vc FROM t)",
        "<>",
        true,
        row(vec![col("i4"), col("t")]),
        &["i8", "vc"],
    );
    t.quantified_sublink(
        "(i4, t) = ALL (SELECT i8, vc FROM t)",
        "=",
        true,
        row(vec![col("i4"), col("t")]),
        &["i8", "vc"],
    );
    t.quantified_sublink(
        "(i4, t) <> ANY (SELECT i8, vc FROM t)",
        "<>",
        false,
        row(vec![col("i4"), col("t")]),
        &["i8", "vc"],
    );
    t.quantified_sublink(
        "(i4, t) < ANY (SELECT i8, vc FROM t)",
        "<",
        false,
        row(vec![col("i4"), col("t")]),
        &["i8", "vc"],
    );
    t.quantified_sublink(
        "(i4, t) >= ALL (SELECT n, tc FROM t)",
        ">=",
        true,
        row(vec![col("i4"), col("t")]),
        &["n", "tc"],
    );
    t.done();
}

#[test]
fn sort_and_group_keys() {
    let t = T::new("sort_and_group_keys");
    t.orderby("i2", col("i2"));
    t.orderby("i4", col("i4"));
    t.orderby("i8", col("i8"));
    t.orderby("n2", col("n2"));
    t.orderby("f4", col("f4"));
    t.orderby("f8", col("f8"));
    t.orderby("t", col("t"));
    t.orderby("vc", col("vc"));
    t.orderby("bc", col("bc"));
    t.orderby("b", col("b"));
    t.orderby("d", col("d"));
    t.orderby("ts", col("ts"));
    t.orderby("tz", col("tz"));
    t.orderby("iv", col("iv"));
    t.orderby("ia", col("ia"));
    t.orderby("ta", col("ta"));
    t.orderby("tc", col("tc"));
    t.orderby("nm", col("nm"));
    t.orderby("o", col("o"));
    t.orderby("j", col("j"));
    t.orderby("by", col("by"));
    t.orderby("tm", col("tm"));
    t.orderby("u", col("u"));
    t.orderby("'x'::unknown", cast(s("x"), ty("unknown")));
    t.orderby("NULL::unknown", cast(null(), ty("unknown")));
    t.orderby("i4 + 1", op("+", col("i4"), num("1")));
    t.orderby("tc || tp", op("||", col("tc"), col("tp")));
    t.orderby("t COLLATE \"C\"", collate(col("t"), "C"));
    t.orderby("t::json", cast(col("t"), ty("json")));
    t.orderby("t::xid", cast(col("t"), ty("xid")));
    t.orderby("t::point", cast(col("t"), ty("point")));
    t.orderby("ARRAY[t::json]", array(vec![cast(col("t"), ty("json"))]));
    t.orderby("ARRAY[t::xid]", array(vec![cast(col("t"), ty("xid"))]));
    t.orderby("t::int4range", cast(col("t"), ty("int4range")));
    t.groupby("i4", col("i4"));
    t.groupby("t", col("t"));
    t.groupby("n2", col("n2"));
    t.groupby("ia", col("ia"));
    t.groupby("j", col("j"));
    t.groupby("iv", col("iv"));
    t.groupby("'x'::unknown", cast(s("x"), ty("unknown")));
    t.groupby("tc || tp", op("||", col("tc"), col("tp")));
    t.groupby("t::json", cast(col("t"), ty("json")));
    t.groupby("t::xid", cast(col("t"), ty("xid")));
    t.groupby("t::point", cast(col("t"), ty("point")));
    t.groupby("ARRAY[t::xid]", array(vec![cast(col("t"), ty("xid"))]));
    t.groupby("t::int4range", cast(col("t"), ty("int4range")));
    t.groupby("t::money", cast(col("t"), ty("money")));
    t.done();
}

#[test]
fn column_types() {
    let t = T::new("column_types");
    t.coltype("int4", ty("int4"), None);
    t.coltype("numeric(10,2)", ty2("numeric", 10, 2), None);
    t.coltype("numeric(10)", ty1("numeric", 10), None);
    t.coltype("numeric", ty("numeric"), None);
    t.coltype("varchar(5)", ty1("varchar", 5), None);
    t.coltype("varchar", ty("varchar"), None);
    t.coltype("bpchar(5)", ty1("bpchar", 5), None);
    t.coltype("bpchar", ty("bpchar"), None);
    t.coltype("timestamp(3)", ty1("timestamp", 3), None);
    t.coltype("timestamptz(3)", ty1("timestamptz", 3), None);
    t.coltype("time(2)", ty1("time", 2), None);
    t.coltype("text", ty("text"), None);
    t.coltype("text COLLATE \"C\"", ty("text"), Some("C"));
    t.coltype(
        "varchar(5) COLLATE \"POSIX\"",
        ty1("varchar", 5),
        Some("POSIX"),
    );
    t.coltype("int4 COLLATE \"C\"", ty("int4"), Some("C"));
    t.coltype("text COLLATE \"nope\"", ty("text"), Some("nope"));
    t.coltype("text[]", array_of(ty("text")), None);
    t.coltype("text[] COLLATE \"C\"", array_of(ty("text")), Some("C"));
    t.coltype("numeric(10,2)[]", array_of(ty2("numeric", 10, 2)), None);
    t.coltype("name", ty("name"), None);
    t.coltype("nosuch", ty("nosuch"), None);
    t.coltype("int4(5)", ty1("int4", 5), None);
    t.coltype("numeric(0)", ty1("numeric", 0), None);
    t.coltype("jsonb", ty("jsonb"), None);
    t.coltype("uuid[]", array_of(ty("uuid")), None);
    t.done();
}

#[test]
fn catalog_hooks() {
    use turso_ast::typed::{FunctionVolatility, Strategy};
    use turso_ast::{FunctionId, OperatorId, TypeId};
    let t = T::new("catalog_hooks");
    let typer = t.typer();
    t.catalog(
        "select 'bool'::regtype::oid",
        typer.boolean_type().0.to_string(),
    );
    let function = |oid: u32| {
        let info = typer.function_info(FunctionId(oid)).unwrap();
        let volatility = match info.volatility {
            FunctionVolatility::Immutable => "i",
            FunctionVolatility::Stable => "s",
            FunctionVolatility::Volatile => "v",
        };
        format!(
            "{}|{volatility}|{}",
            if info.strict { "t" } else { "f" },
            if typer.proc_row(oid).unwrap().proleakproof {
                "t"
            } else {
                "f"
            }
        )
    };
    t.catalog(
        "select proisstrict, provolatile, proleakproof from pg_proc where oid = 177",
        function(177),
    );
    t.catalog(
        "select proisstrict, provolatile, proleakproof from pg_proc where oid = 1299",
        function(1299),
    );
    t.catalog(
        "select proisstrict, provolatile, proleakproof from pg_proc where oid = 1598",
        function(1598),
    );
    t.catalog(
        "select proisstrict, provolatile, proleakproof from pg_proc where oid = 3058",
        function(3058),
    );
    t.catalog(
        "select proisstrict, provolatile, proleakproof from pg_proc where oid = 65",
        function(65),
    );
    // The member that an index search runs for an operator. Cases: int4 < int8 with the key
    // on each side, int4 = int4, int4 = int4 on a text key, text > text, int4 + int4 (no
    // member), int4 - int4 (no commutator) and xid = xid (no btree operator class).
    let key_search = |operator: u32, key: u32, key_is_right: bool| {
        typer
            .key_search(OperatorId(operator), TypeId(key), key_is_right)
            .expect("the types are in the catalog")
            .map_or(String::new(), |member| {
                let strategy = match member.strategy {
                    Strategy::Less => 1,
                    Strategy::LessEqual => 2,
                    Strategy::Equal => 3,
                    Strategy::GreaterEqual => 4,
                    Strategy::Greater => 5,
                };
                format!("{strategy} {} {}", member.key.0, member.probe.0)
            })
    };
    t.keymember("37 23 left", key_search(37, 23, false));
    t.keymember("37 20 right", key_search(37, 20, true));
    t.keymember("37 23 right", key_search(37, 23, true));
    t.keymember("96 23 right", key_search(96, 23, true));
    t.keymember("96 25 left", key_search(96, 25, false));
    t.keymember("666 25 right", key_search(666, 25, true));
    t.keymember("551 23 right", key_search(551, 23, true));
    t.keymember("555 23 right", key_search(555, 23, true));
    t.keymember("352 28 left", key_search(352, 28, false));
    // The hash functions for a hash join. Cases: `=` of int4, int4 with int8, text, numeric,
    // bpchar and float8. Not hashable: `=` of bit and of date with timestamp, and int4 < int8.
    let hash_keys = |operator: u32, left: u32| {
        typer
            .hash_keys(OperatorId(operator), TypeId(left))
            .expect("the types are in the catalog")
            .map_or(String::new(), |hash| {
                format!("{} {}", hash.left.0, hash.right.0)
            })
    };
    t.hashfuncs("96", hash_keys(96, 23));
    t.hashfuncs("15", hash_keys(15, 23));
    t.hashfuncs("98", hash_keys(98, 25));
    t.hashfuncs("1752", hash_keys(1752, 1700));
    t.hashfuncs("1054", hash_keys(1054, 1042));
    t.hashfuncs("670", hash_keys(670, 701));
    t.hashfuncs("1784", hash_keys(1784, 1560));
    t.hashfuncs("37", hash_keys(37, 23));
    t.hashfuncs("2347", hash_keys(2347, 1082));
    // Array `=` hashes only when the element type does. The catalog rule of `hashfuncs` cannot
    // show it, but PostgreSQL picks a Hash Join for `int4[] = int4[]` and not for
    // `bit(3)[] = bit(3)[]`.
    assert_eq!(hash_keys(1070, 1007), "626 626");
    assert_eq!(hash_keys(1070, 1561), "");
    t.done();
}

/// The column list `AS name(aliases)` of a function in FROM.
fn aliases(names: &[&str], ordinality: bool) -> FromColumns {
    FromColumns {
        ordinality,
        aliases: names
            .iter()
            .map(|name| turso_ast::Name::exact(name.to_string()))
            .collect(),
        definitions: vec![],
    }
}

/// The column definition list `AS name(column type [COLLATE collation], ..)`.
fn definitions(columns: &[(&str, &str, Option<&str>)]) -> FromColumns {
    let definitions = columns
        .iter()
        .map(|(name, type_name, collation)| turso_ast::ColumnDefinition {
            col_name: turso_ast::Name::exact(name.to_string()),
            col_type: Some(ty(type_name)),
            constraints: collation
                .iter()
                .map(|collation| turso_ast::NamedColumnConstraint {
                    name: None,
                    constraint: turso_ast::ColumnConstraint::Collate {
                        collation_name: turso_ast::Name::exact(collation.to_string()),
                    },
                })
                .collect(),
        })
        .collect();
    FromColumns {
        ordinality: false,
        aliases: vec![],
        definitions,
    }
}

#[test]
fn functions_in_from() {
    let t = T::new("functions_in_from");
    let series = || call("generate_series", vec![num("1"), num("3")]);
    let to_record = || call("json_to_record", vec![s("{}")]);
    t.fromfunc("generate_series(1, 3)", series(), None, None);
    t.fromfunc("generate_series(1, 3) AS g", series(), Some("g"), None);
    t.fromfunc(
        "generate_series(1, 3) AS g(x)",
        series(),
        Some("g"),
        Some(aliases(&["x"], false)),
    );
    t.fromfunc(
        "generate_series(1, 3) WITH ORDINALITY AS g(x, n)",
        series(),
        Some("g"),
        Some(aliases(&["x", "n"], true)),
    );
    t.fromfunc(
        "generate_series(1, 3) AS g(x, y)",
        series(),
        Some("g"),
        Some(aliases(&["x", "y"], false)),
    );
    t.fromfunc("abs(1)", call("abs", vec![num("1")]), None, None);
    t.fromfunc(
        "pg_get_keywords()",
        call("pg_get_keywords", vec![]),
        None,
        None,
    );
    t.fromfunc(
        "pg_get_keywords() AS k(a, b)",
        call("pg_get_keywords", vec![]),
        Some("k"),
        Some(aliases(&["a", "b"], false)),
    );
    t.fromfunc(
        "json_to_record('{}') AS r(a int4, b text COLLATE \"C\")",
        to_record(),
        Some("r"),
        Some(definitions(&[
            ("a", "int4", None),
            ("b", "text", Some("C")),
        ])),
    );
    t.fromfunc("json_to_record('{}')", to_record(), None, None);
    t.fromfunc(
        "generate_series(1, 3) AS g(x int4)",
        series(),
        Some("g"),
        Some(definitions(&[("x", "int4", None)])),
    );
    t.fromfunc(
        "pg_get_keywords() AS k(a int4)",
        call("pg_get_keywords", vec![]),
        Some("k"),
        Some(definitions(&[("a", "int4", None)])),
    );
    t.fromfunc(
        "json_to_record('{}') AS r(a int4, a text)",
        to_record(),
        Some("r"),
        Some(definitions(&[("a", "int4", None), ("a", "text", None)])),
    );
    t.fromfunc(
        "json_to_record('{}') AS r(a cstring)",
        to_record(),
        Some("r"),
        Some(definitions(&[("a", "cstring", None)])),
    );
    t.done();
}

#[test]
fn create_table_as() {
    let t = T::new("create_table_as");
    t.ctas("i4", col("i4"));
    t.ctas("n2", col("n2"));
    t.ctas("vc", col("vc"));
    t.ctas("bc", col("bc"));
    t.ctas("tc", col("tc"));
    t.ctas("nm", col("nm"));
    t.ctas("ia", col("ia"));
    t.ctas("ta", col("ta"));
    t.ctas("'a'", s("a"));
    t.ctas("1.5::numeric(5,2)", cast(num("1.5"), ty2("numeric", 5, 2)));
    t.ctas("t COLLATE \"POSIX\"", collate(col("t"), "POSIX"));
    t.ctas("'a'::cstring", cast(s("a"), ty("cstring")));
    t.ctas("tc || tp", op("||", col("tc"), col("tp")));
    t.ctas("ARRAY[tc, tp]", array(vec![col("tc"), col("tp")]));
    t.done();
}

#[test]
fn sql_functions() {
    let t = T::new("sql_functions");
    t.funcsig("int4", "int4");
    t.funcsig("", "anyelement");
    t.funcsig("anyelement", "anyelement");
    t.funcsig("int4", "anyrange");
    t.funcsig("int4", "anycompatible");
    t.funcsig("int4", "internal");
    t.funcsig("int4", "cstring");
    t.funcsig("cstring", "int4");
    t.funcsig("int4", "void");
    // PostgreSQL then skips the analysis of the body. No catalog row shows it.
    let typer = t.typer();
    assert!(typer.check_sql_function_types(2283, &[2283]).unwrap());
    assert!(!typer.check_sql_function_types(23, &[23]).unwrap());
    t.funcparam("int4", ty("int4"));
    t.funcparam("int4[]", array_of(ty("int4")));
    t.funcparam("varchar(5)", ty1("varchar", 5));
    t.funcparam("pg_catalog.text", qualified("pg_catalog", "text"));
    t.funcparam("nosuch", ty("nosuch"));
    t.funcparam("nosuch.int4", qualified("nosuch", "int4"));
    t.sqlbody("int4", "1", num("1"));
    t.sqlbody("numeric", "1", num("1"));
    t.sqlbody("int4", "1.5", num("1.5"));
    t.sqlbody("text", "'a'", s("a"));
    t.sqlbody("int4", "'a'", s("a"));
    t.sqlbody(
        "int4",
        "current_date",
        sql_value(SqlValueFunction::CurrentDate, None),
    );
    // PostgreSQL converts the body when it inlines a call. It stores and prints no tree of it.
    assert_eq!(
        t.sql_body("numeric", num("1")).unwrap(),
        "(func 1740 1700 0 0 2 (const 23 -1 0 \"1\"))"
    );
    t.atomic("int4", "$1 + 1", op("+", declared(1, ty("int4")), num("1")));
    t.atomic(
        "text",
        "$1 || t",
        op("||", declared(1, ty("text")), col("t")),
    );
    // PostgreSQL inlines a strict SQL function only when its body is strict. It stores and
    // prints no tree of it.
    assert_eq!(
        t.strict_body(&["int4"], op("+", declared(1, ty("int4")), num("1")))
            .unwrap(),
        "(op 551 177 23 0 0 (param 1 23 -1 0) (const 23 -1 0 \"1\"))"
    );
    assert_eq!(
        t.strict_body(
            &["int4"],
            coalesce(vec![declared(1, ty("int4")), num("0")])
        )
        .unwrap(),
        "(case 23 0 - (when (notnull (param 1 23 -1 0)) (coalesce 23 0 (param 1 23 -1 0) (const 23 -1 0 \"0\"))) -)"
    );
    t.done();
}

/// The oids separated by spaces, as PostgreSQL prints an oidvector.
fn oids(oids: &[u32]) -> String {
    oids.iter()
        .map(|oid| oid.to_string())
        .collect::<Vec<_>>()
        .join(" ")
}

/// A type name with a schema.
fn qualified(schema: &str, name: &str) -> turso_ast::Type {
    turso_ast::Type {
        namespace: Some(schema.to_string()),
        ..ty(name)
    }
}

#[test]
fn type_names() {
    let t = T::new("type_names");
    t.regtype("int4", "soft", ty("int4"));
    t.regtype("int4", "hard", ty("int4"));
    t.regtype("numeric(10,2)", "hard", ty2("numeric", 10, 2));
    t.regtype("int4[]", "soft", array_of(ty("int4")));
    t.regtype("pg_catalog.int4", "hard", qualified("pg_catalog", "int4"));
    t.regtype("nosuch", "soft", ty("nosuch"));
    t.regtype("nosuch", "hard", ty("nosuch"));
    t.regtype("nosuch.int4", "soft", qualified("nosuch", "int4"));
    t.regtype("nosuch.int4", "hard", qualified("nosuch", "int4"));
    t.regtype("numeric(0)", "soft", ty1("numeric", 0));
    let typer = t.typer();
    let schema = |name: &str| typer.schema_of_type_name(name).unwrap().unwrap_or_default();
    t.catalog(
        "select coalesce((select typnamespace::regnamespace::text from pg_type where oid = to_regtype('int4')), '') || '|' || coalesce((select typnamespace::regnamespace::text from pg_type where oid = to_regtype('nosuch')), '')",
        format!("{}|{}", schema("int4"), schema("nosuch")),
    );
    t.done();
}

#[test]
fn catalog_lookups() {
    use crate::typing::SearchPath;
    use turso_ast::typed::OperatorFamily;
    use turso_ast::TypeId;
    let t = T::new("catalog_lookups");
    let typer = t.typer();
    t.catalog(
        "select string_agg(typcollation::text, ' ' order by oid) from pg_type where oid in (19, 23, 25)",
        oids(&[19, 23, 25].map(|oid| typer.type_collation(oid))),
    );
    t.catalog(
        "select string_agg((case when typsubscript = 'array_subscript_handler'::regproc then typelem else 0 end)::text, ' ' order by oid) from pg_type where oid in (19, 22, 23, 1007)",
        oids(&[19, 22, 23, 1007].map(|oid| typer.base_element_type(oid).unwrap())),
    );
    let compare = |left: u32, right: u32| {
        typer
            .family_compare(OperatorFamily(1976), TypeId(left), TypeId(right))
            .map_or(String::new(), |function| function.0.to_string())
    };
    t.catalog(
        "select coalesce((select amproc::oid::text from pg_amproc where amprocfamily = 1976 and amproclefttype = 23 and amprocrighttype = 20 and amprocnum = 1), '') || '|' || coalesce((select amproc::oid::text from pg_amproc where amprocfamily = 1976 and amproclefttype = 23 and amprocrighttype = 25 and amprocnum = 1), '')",
        format!("{}|{}", compare(23, 20), compare(23, 25)),
    );
    t.eqop("int4 int4");
    t.eqop("int4 int8");
    t.eqop("date timestamp");
    t.eqop("varchar text");
    t.eqop("bpchar text");
    t.eqop("int4 text");
    t.eqop("point point");
    t.opclass("int4");
    t.opclass("varchar");
    t.opclass("_int4");
    t.opclass("point");
    let cast_type = |oid: u32| {
        let ty = typer.foreign_key_cast_type(oid).unwrap();
        format!("{}.{}", ty.namespace.unwrap(), ty.name)
    };
    t.catalog(
        "select string_agg(nspname || '.' || typname, ' ' order by pg_type.oid) from pg_type join pg_namespace on pg_namespace.oid = typnamespace where pg_type.oid in (23, 1043)",
        format!("{} {}", cast_type(23), cast_type(1043)),
    );
    // PostgreSQL casts to the polymorphic type anyarray here, which the typer cannot do.
    assert_eq!(
        PgError::expect(&typer.foreign_key_cast_type(2277).unwrap_err()).code,
        errcodes::ERRCODE_FEATURE_NOT_SUPPORTED
    );
    // The server's default search_path, "$user", public, gives pg_catalog and public.
    let path = typer.searching(SearchPath::new(&[2200]));
    t.catalog(
        "select string_agg(n::regnamespace::oid::text, ' ' order by i) from unnest(current_schemas(true)) with ordinality as s(n, i)",
        oids(path.search_path().schemas()),
    );
    let mut candidates: Vec<String> = typer
        .call_candidates("pg_catalog", "abs", 1)
        .unwrap()
        .into_iter()
        .map(|(args, variadic)| format!("{} {variadic}", oids(&args)))
        .collect();
    candidates.sort();
    t.catalog(
        "select string_agg(proargtypes::text || ' false', ';' order by proargtypes::text collate \"C\") from pg_proc where proname = 'abs' and pronamespace = 11",
        candidates.join(";"),
    );
    // PostgreSQL has no SQL function that lists the candidates after a VARIADIC expansion.
    assert_eq!(
        typer.call_candidates("pg_catalog", "concat", 2).unwrap(),
        vec![(vec![2276, 2276], true)]
    );
    let mut found = typer
        .funcname_get_candidates(Some("pg_catalog"), "abs", Some(1), false)
        .unwrap();
    found.sort();
    t.catalog(
        "select string_agg(oid || ' ' || proargtypes::text, ';' order by oid) from pg_proc where proname = 'abs' and pronamespace = 11 and pronargs = 1",
        found
            .iter()
            .map(|(oid, args)| format!("{oid} {}", oids(args)))
            .collect::<Vec<_>>()
            .join(";"),
    );
    // to_regprocedure returns NULL for a missing schema, as the lookup with missing_ok does.
    let missing = typer
        .funcname_get_candidates(Some("nosuch"), "abs", None, true)
        .unwrap();
    t.catalog(
        "select to_regprocedure('nosuch.abs(int4)') is null",
        if missing.is_empty() { "t" } else { "f" }.to_string(),
    );
    t.done();
}
