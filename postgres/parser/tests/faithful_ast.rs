//! Tests that the translator writes what the statement says and decides nothing about types.
//! Names of operators, functions and types are as PostgreSQL's grammar writes them.
//! Example: `a::int` becomes a cast to `pg_catalog.int4`, and `a + b` an unresolved `+`.

use turso_ast as ast;
use turso_ast::{Expr, Literal, OperatorName, SqlValueFunction, Unresolved};
use turso_pg_parser::prepared::{try_extract_execute, try_extract_prepare};
use turso_pg_parser::translator::{
    frontend_stmt, FrontendStmt, FunctionBody, PostgreSQLTranslator,
};
use turso_pg_parser::{parse, ParseError};

fn translate(sql: &str) -> Result<ast::Stmt, ParseError> {
    PostgreSQLTranslator::new().translate(&parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}")))
}

/// The SQLSTATE and message of the error that the translation of `sql` returns.
fn error(sql: &str) -> (String, String) {
    let parsed = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    match PostgreSQLTranslator::new().translate_with_prereqs(&parsed) {
        Err(ParseError::Sqlstate {
            sqlstate, message, ..
        }) => (sqlstate.to_string(), message),
        other => panic!("{sql}: expected an error with a SQLSTATE, got {other:?}"),
    }
}

fn assert_not_supported(sql: &str, part_of_message: &str) {
    let (sqlstate, message) = error(sql);
    assert_eq!(sqlstate, "0A000", "{sql}: {message}");
    assert!(message.contains(part_of_message), "{sql}: {message}");
}

fn select_of(sql: &str) -> ast::Select {
    match translate(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        ast::Stmt::Select(select) => select,
        other => panic!("{sql}: not a SELECT: {other:?}"),
    }
}

/// The translation of the expression `sql`.
fn expr(sql: &str) -> Expr {
    let select = select_of(&format!("SELECT {sql}"));
    let ast::OneSelect::Select { mut columns, .. } = select.body.select else {
        panic!("{sql}: not a plain SELECT");
    };
    assert_eq!(columns.len(), 1, "{sql}");
    match columns.remove(0) {
        ast::ResultColumn::Expr(expr, _) => *expr,
        other => panic!("{sql}: not an expression: {other:?}"),
    }
}

fn name(text: &str) -> ast::Name {
    ast::Name::exact(text.to_string())
}

fn id(text: &str) -> Expr {
    Expr::Id(name(text))
}

fn num(text: &str) -> Expr {
    Expr::Literal(Literal::Numeric(text.to_string()))
}

/// A string constant. The AST holds it in quotes.
fn string(text: &str) -> Expr {
    Expr::Literal(Literal::String(format!("'{text}'")))
}

fn unresolved(node: Unresolved) -> Expr {
    Expr::Unresolved(Box::new(node))
}

fn op(operator: &str, left: Expr, right: Expr) -> Expr {
    unresolved(Unresolved::Operator {
        name: OperatorName::unqualified(operator),
        left: Some(left),
        right,
    })
}

fn prefix_op(operator: &str, right: Expr) -> Expr {
    unresolved(Unresolved::Operator {
        name: OperatorName::unqualified(operator),
        left: None,
        right,
    })
}

fn paren(expr: Expr) -> Expr {
    Expr::Parenthesized(vec![Box::new(expr)])
}

fn ty(type_name: &str) -> ast::Type {
    ast::Type {
        namespace: None,
        name: type_name.to_string(),
        size: None,
        array_dimensions: 0,
    }
}

fn ty_with(type_name: &str, modifiers: &[Expr]) -> ast::Type {
    let size = match modifiers {
        [one] => ast::TypeSize::MaxSize(Box::new(one.clone())),
        [one, two] => ast::TypeSize::TypeSize(Box::new(one.clone()), Box::new(two.clone())),
        _ => ast::TypeSize::Modifiers(modifiers.iter().cloned().map(Box::new).collect()),
    };
    ast::Type {
        size: Some(size),
        ..ty(type_name)
    }
}

/// A pg_catalog type. The grammar qualifies keyword type names such as `int`, so a user
/// type with the same name does not hide them.
fn sys(type_name: &str) -> ast::Type {
    in_pg_catalog(ty(type_name))
}

fn sys_with(type_name: &str, modifiers: &[Expr]) -> ast::Type {
    in_pg_catalog(ty_with(type_name, modifiers))
}

fn in_pg_catalog(type_name: ast::Type) -> ast::Type {
    ast::Type {
        namespace: Some("pg_catalog".to_string()),
        ..type_name
    }
}

fn array_of(element: ast::Type) -> ast::Type {
    ast::Type {
        array_dimensions: 1,
        ..element
    }
}

fn cast(expr: Expr, type_name: ast::Type) -> Expr {
    Expr::Cast {
        expr: Box::new(expr),
        type_name: Some(type_name),
    }
}

fn call(function: &str, args: Vec<Expr>) -> Expr {
    Expr::FunctionCall {
        name: name(function),
        distinctness: None,
        args: args.into_iter().map(Box::new).collect(),
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    }
}

fn subquery(sql: &str) -> Expr {
    Expr::Subquery(Box::new(select_of(sql)))
}

#[test]
fn a_number_keeps_the_text_that_the_scanner_gives() {
    for (sql, text) in [
        ("42", "42"),
        // An integer that fits in 32 bits comes as a number, whatever its base.
        ("0x1F", "31"),
        ("0o17", "15"),
        ("0b11", "3"),
        ("1_000", "1000"),
        ("2147483648", "2147483648"),
        ("99999999999999999999", "99999999999999999999"),
        ("0xFFFFFFFFFFFFFFFFFF", "0xFFFFFFFFFFFFFFFFFF"),
        ("1.5", "1.5"),
        ("1.50", "1.50"),
        (".5", ".5"),
        ("1e3", "1e3"),
        ("1_000.5", "1_000.5"),
        // The grammar puts the minus sign into a constant.
        ("-5", "-5"),
        ("-5.5", "-5.5"),
    ] {
        assert_eq!(expr(sql), num(text), "{sql}");
    }
}

#[test]
fn a_string_a_bit_string_a_boolean_and_null_are_constants_without_a_type() {
    assert_eq!(expr("'abc'"), string("abc"));
    assert_eq!(expr("'it''s'"), string("it''s"));
    assert_eq!(expr("E'a\\tb'"), string("a\tb"));
    assert_eq!(expr("$$a'b$$"), string("a''b"));
    assert_eq!(
        expr("B'0101'"),
        unresolved(Unresolved::BitString("b0101".to_string()))
    );
    assert_eq!(
        expr("X'1F'"),
        unresolved(Unresolved::BitString("x1F".to_string()))
    );
    assert_eq!(expr("NULL"), Expr::Literal(Literal::Null));
    assert_eq!(expr("TRUE"), Expr::Literal(Literal::True));
    assert_eq!(expr("false"), Expr::Literal(Literal::False));
}

#[test]
fn every_operator_keeps_its_name() {
    for operator in [
        "+", "-", "*", "/", "%", "^", "=", "<>", "<", "<=", ">", ">=", "||", "@@", "-|-", "<<",
        ">>", "&&", "@>", "<@", "->", "->>", "#>", "~", "~*", "!~", "&", "|", "#", "<->", "?",
        "?|", "<<=", "&<", "|>>", "~~", "!~~*",
    ] {
        assert_eq!(
            expr(&format!("a {operator} b")),
            op(operator, id("a"), id("b")),
            "{operator}"
        );
    }
    // The grammar writes `!=` as `<>`.
    assert_eq!(expr("a != b"), op("<>", id("a"), id("b")));
    for operator in ["-", "+", "@", "~", "|/", "||/", "!!", "@-@"] {
        assert_eq!(
            expr(&format!("{operator} a")),
            prefix_op(operator, id("a")),
            "{operator}"
        );
    }
}

#[test]
fn an_operator_keeps_the_schema_that_is_written() {
    let qualified = |schema: &str, left: Expr, right: Expr| {
        unresolved(Unresolved::Operator {
            name: OperatorName {
                schema: Some(schema.to_string()),
                name: "+".to_string(),
            },
            left: Some(left),
            right,
        })
    };
    assert_eq!(
        expr("1 OPERATOR(pg_catalog.+) 2"),
        qualified("pg_catalog", num("1"), num("2"))
    );
    assert_eq!(
        expr("a OPERATOR(myschema.+) b"),
        qualified("myschema", id("a"), id("b"))
    );
    assert_eq!(
        expr("OPERATOR(pg_catalog.-) a"),
        unresolved(Unresolved::Operator {
            name: OperatorName {
                schema: Some("pg_catalog".to_string()),
                name: "-".to_string(),
            },
            left: None,
            right: id("a"),
        })
    );
}

#[test]
fn an_operand_that_is_an_operator_keeps_its_grouping() {
    assert_eq!(
        expr("(1 + 2) * 3"),
        op("*", paren(op("+", num("1"), num("2"))), num("3"))
    );
    assert_eq!(
        expr("1 + 2 * 3"),
        op("+", num("1"), paren(op("*", num("2"), num("3"))))
    );
    assert_eq!(
        expr("(a OR b) AND NOT c"),
        Expr::Binary(
            Box::new(paren(Expr::Binary(
                Box::new(id("a")),
                ast::Operator::Or,
                Box::new(id("b"))
            ))),
            ast::Operator::And,
            Box::new(paren(Expr::Unary(
                ast::UnaryOperator::Not,
                Box::new(id("c"))
            ))),
        )
    );
}

#[test]
fn like_ilike_and_similar_to_are_the_operators_of_the_grammar() {
    assert_eq!(expr("a LIKE 'x%'"), op("~~", id("a"), string("x%")));
    assert_eq!(expr("a NOT LIKE b"), op("!~~", id("a"), id("b")));
    assert_eq!(expr("a ILIKE b"), op("~~*", id("a"), id("b")));
    assert_eq!(expr("a NOT ILIKE b"), op("!~~*", id("a"), id("b")));
    // ESCAPE is the call that the grammar writes.
    assert_eq!(
        expr("a LIKE b ESCAPE '#'"),
        op(
            "~~",
            id("a"),
            call("pg_catalog.like_escape", vec![id("b"), string("#")])
        )
    );
    assert_eq!(
        expr("a SIMILAR TO 'x'"),
        op(
            "~",
            id("a"),
            call("pg_catalog.similar_to_escape", vec![string("x")])
        )
    );
    assert_eq!(
        expr("a NOT SIMILAR TO 'x' ESCAPE '#'"),
        op(
            "!~",
            id("a"),
            call(
                "pg_catalog.similar_to_escape",
                vec![string("x"), string("#")]
            )
        )
    );
}

#[test]
fn any_and_all_keep_the_operator_and_the_right_side() {
    let quantified = |operator: &str, all: bool, left: Expr, right: Expr| {
        unresolved(Unresolved::Quantified {
            name: OperatorName::unqualified(operator),
            all,
            left,
            right,
        })
    };
    assert_eq!(
        expr("a = ANY (b)"),
        quantified("=", false, id("a"), id("b"))
    );
    assert_eq!(
        expr("a = SOME (b)"),
        quantified("=", false, id("a"), id("b"))
    );
    assert_eq!(
        expr("a <> ALL (ARRAY[1, 2])"),
        quantified(
            "<>",
            true,
            id("a"),
            unresolved(Unresolved::Array(vec![num("1"), num("2")]))
        )
    );
    assert_eq!(
        expr("a ~~ ANY ($1)"),
        quantified(
            "~~",
            false,
            id("a"),
            Expr::Parameter(ast::Parameter::numbered(1.try_into().unwrap()))
        )
    );
    assert_eq!(
        expr("a > ANY (SELECT b FROM t)"),
        quantified(">", false, id("a"), subquery("SELECT b FROM t"))
    );
    assert_eq!(
        expr("a <= ALL (SELECT b FROM t)"),
        quantified("<=", true, id("a"), subquery("SELECT b FROM t"))
    );
    // After parse analysis, `x = ANY (subquery)` and `x IN (subquery)` are the same sublink.
    assert_eq!(
        expr("a = ANY (SELECT b FROM t)"),
        Expr::InSelect {
            lhs: Box::new(id("a")),
            not: false,
            rhs: Box::new(select_of("SELECT b FROM t")),
        }
    );
    assert_eq!(
        expr("a = SOME (SELECT b FROM t)"),
        Expr::InSelect {
            lhs: Box::new(id("a")),
            not: false,
            rhs: Box::new(select_of("SELECT b FROM t")),
        }
    );
    // A schema on the operator name is kept.
    assert_eq!(
        expr("a OPERATOR(pg_catalog.=) ANY (SELECT b FROM t)"),
        unresolved(Unresolved::Quantified {
            name: OperatorName {
                schema: Some("pg_catalog".to_string()),
                name: "=".to_string(),
            },
            all: false,
            left: id("a"),
            right: subquery("SELECT b FROM t"),
        })
    );
}

#[test]
fn in_between_distinct_and_nullif_are_their_nodes() {
    assert_eq!(
        expr("a IN (1, 2)"),
        Expr::InList {
            lhs: Box::new(id("a")),
            not: false,
            rhs: vec![Box::new(num("1")), Box::new(num("2"))],
        }
    );
    assert_eq!(
        expr("a NOT IN ('x')"),
        Expr::InList {
            lhs: Box::new(id("a")),
            not: true,
            rhs: vec![Box::new(string("x"))],
        }
    );
    assert_eq!(
        expr("a IN (SELECT b FROM t)"),
        Expr::InSelect {
            lhs: Box::new(id("a")),
            not: false,
            rhs: Box::new(select_of("SELECT b FROM t")),
        }
    );
    // The grammar writes NOT IN (subquery) as NOT over IN.
    assert_eq!(
        expr("a NOT IN (SELECT b FROM t)"),
        Expr::Unary(
            ast::UnaryOperator::Not,
            Box::new(paren(Expr::InSelect {
                lhs: Box::new(id("a")),
                not: false,
                rhs: Box::new(select_of("SELECT b FROM t")),
            }))
        )
    );
    let between = |not: bool| Expr::Between {
        lhs: Box::new(id("a")),
        not,
        start: Box::new(num("1")),
        end: Box::new(num("9")),
    };
    assert_eq!(expr("a BETWEEN 1 AND 9"), between(false));
    assert_eq!(expr("a NOT BETWEEN 1 AND 9"), between(true));
    assert_eq!(expr("a BETWEEN ASYMMETRIC 1 AND 9"), between(false));
    let symmetric = |not: bool| {
        unresolved(Unresolved::BetweenSymmetric {
            lhs: id("a"),
            not,
            start: num("9"),
            end: num("1"),
        })
    };
    assert_eq!(expr("a BETWEEN SYMMETRIC 9 AND 1"), symmetric(false));
    assert_eq!(expr("a NOT BETWEEN SYMMETRIC 9 AND 1"), symmetric(true));
    assert_eq!(
        expr("a IS DISTINCT FROM b"),
        Expr::Binary(Box::new(id("a")), ast::Operator::IsNot, Box::new(id("b")))
    );
    assert_eq!(
        expr("a IS NOT DISTINCT FROM b"),
        Expr::Binary(Box::new(id("a")), ast::Operator::Is, Box::new(id("b")))
    );
    assert_eq!(
        expr("NULLIF(a, 0)"),
        unresolved(Unresolved::NullIf {
            left: id("a"),
            right: num("0"),
        })
    );
}

#[test]
fn null_tests_and_boolean_tests_are_their_nodes() {
    assert_eq!(expr("a IS NULL"), Expr::IsNull(Box::new(id("a"))));
    assert_eq!(expr("a IS NOT NULL"), Expr::NotNull(Box::new(id("a"))));
    assert_eq!(expr("a ISNULL"), Expr::IsNull(Box::new(id("a"))));
    // `ROW(a, b) IS NULL` is the same node. The typer decides that it tests each field.
    assert_eq!(
        expr("ROW(a, b) IS NULL"),
        Expr::IsNull(Box::new(unresolved(Unresolved::Row(vec![
            id("a"),
            id("b")
        ]))))
    );
    for (sql, test) in [
        ("a IS TRUE", ast::BooleanTest::IsTrue),
        ("a IS NOT TRUE", ast::BooleanTest::IsNotTrue),
        ("a IS FALSE", ast::BooleanTest::IsFalse),
        ("a IS NOT FALSE", ast::BooleanTest::IsNotFalse),
        ("a IS UNKNOWN", ast::BooleanTest::IsUnknown),
        ("a IS NOT UNKNOWN", ast::BooleanTest::IsNotUnknown),
    ] {
        assert_eq!(
            expr(sql),
            unresolved(Unresolved::BooleanTest { arg: id("a"), test }),
            "{sql}"
        );
    }
}

#[test]
fn a_cast_keeps_the_name_of_the_type_in_pg_type() {
    for (sql, type_name) in [
        ("a::int", sys("int4")),
        ("a::integer", sys("int4")),
        ("a::bigint", sys("int8")),
        ("a::smallint", sys("int2")),
        ("a::real", sys("float4")),
        ("a::double precision", sys("float8")),
        ("a::float", sys("float8")),
        ("a::float(10)", sys("float4")),
        ("a::boolean", sys("bool")),
        ("a::text", ty("text")),
        ("a::varchar", sys("varchar")),
        ("a::decimal", sys("numeric")),
        ("a::timestamp", sys("timestamp")),
        ("a::timestamp with time zone", sys("timestamptz")),
        ("a::time with time zone", sys("timetz")),
        ("a::int4", ty("int4")),
        ("a::pg_catalog.int4", sys("int4")),
        ("a::regclass", ty("regclass")),
        ("a::jsonb", ty("jsonb")),
        ("a::mytype", ty("mytype")),
        ("a::\"MyType\"", ty("MyType")),
        // `"char"` is the type char of one byte. `char` is bpchar(1).
        ("a::\"char\"", ty("char")),
        ("a::char", sys_with("bpchar", &[num("1")])),
        ("a::bit", sys_with("bit", &[num("1")])),
    ] {
        assert_eq!(expr(sql), cast(id("a"), type_name), "{sql}");
    }
    assert_eq!(expr("CAST(a AS int)"), cast(id("a"), sys("int4")));
    assert_eq!(expr("int '5'"), cast(string("5"), sys("int4")));
    assert_eq!(
        expr("date '2020-01-01'"),
        cast(string("2020-01-01"), ty("date"))
    );
    assert_eq!(
        expr("'1'::text::int"),
        cast(cast(string("1"), ty("text")), sys("int4"))
    );
}

#[test]
fn a_type_keeps_every_modifier() {
    for (sql, type_name) in [
        ("a::varchar(5)", sys_with("varchar", &[num("5")])),
        ("a::char(3)", sys_with("bpchar", &[num("3")])),
        (
            "a::numeric(10, 2)",
            sys_with("numeric", &[num("10"), num("2")]),
        ),
        ("a::numeric(10)", sys_with("numeric", &[num("10")])),
        ("a::timestamp(3)", sys_with("timestamp", &[num("3")])),
        (
            "a::timestamp(0) with time zone",
            sys_with("timestamptz", &[num("0")]),
        ),
        ("a::time(2)", sys_with("time", &[num("2")])),
        ("a::bit(4)", sys_with("bit", &[num("4")])),
        ("a::bit varying(8)", sys_with("varbit", &[num("8")])),
        // The grammar writes interval fields as a bit mask: DAY TO SECOND is 7176, none is 32767.
        (
            "a::interval day to second(3)",
            sys_with("interval", &[num("7176"), num("3")]),
        ),
        (
            "a::interval(2)",
            sys_with("interval", &[num("32767"), num("2")]),
        ),
        ("a::interval year", sys_with("interval", &[num("4")])),
        // The translator does not know which types take a modifier. The typer refuses it.
        ("a::int4(3)", ty_with("int4", &[num("3")])),
        ("a::mytype('x')", ty_with("mytype", &[string("x")])),
        ("a::mytype(b)", ty_with("mytype", &[id("b")])),
        (
            "a::mytype(1, 2, 3)",
            ty_with("mytype", &[num("1"), num("2"), num("3")]),
        ),
    ] {
        assert_eq!(expr(sql), cast(id("a"), type_name), "{sql}");
    }
}

#[test]
fn an_array_type_has_one_dimension() {
    // PostgreSQL has one array type per element type, whatever the brackets say.
    for sql in [
        "a::int[]",
        "a::int[][]",
        "a::int[3]",
        "a::int ARRAY",
        "a::int ARRAY[3]",
    ] {
        assert_eq!(expr(sql), cast(id("a"), array_of(sys("int4"))), "{sql}");
    }
    assert_eq!(
        expr("a::varchar(3)[]"),
        cast(id("a"), array_of(sys_with("varchar", &[num("3")])))
    );
    assert_eq!(
        expr("'{1,2}'::pg_catalog.int8[]"),
        cast(string("{1,2}"), array_of(sys("int8")))
    );
}

#[test]
fn a_type_keeps_the_schema_that_is_written() {
    // The typer looks the type up in that schema only.
    let in_schema = |schema: &str, type_name: &str| ast::Type {
        namespace: Some(schema.to_string()),
        ..ty(type_name)
    };
    assert_eq!(
        expr("a::myschema.mytype"),
        cast(id("a"), in_schema("myschema", "mytype"))
    );
    assert_eq!(
        expr("a::public.int4"),
        cast(id("a"), in_schema("public", "int4"))
    );
    let columns = columns_of("CREATE TABLE t (a myschema.mytype)");
    assert_eq!(columns[0].col_type, Some(in_schema("myschema", "mytype")));
}

#[test]
fn a_type_of_another_database_setof_and_percent_type_are_not_supported() {
    assert_not_supported("SELECT a::db.s.t", "cross-database");
    assert_eq!(error("SELECT a::x.db.s.t").0, "42601");
    assert_not_supported("SELECT CAST(a AS SETOF int)", "SETOF");
    let sql = "CREATE FUNCTION f(a t.c%TYPE) RETURNS int LANGUAGE sql AS 'SELECT 1'";
    assert!(matches!(
        frontend_stmt(sql, &mut parse(sql).unwrap()),
        Err(ParseError::Sqlstate { sqlstate: "0A000", message, .. }) if message.contains("%TYPE")
    ));
}

#[test]
fn a_function_call_keeps_its_name_and_its_arguments() {
    assert_eq!(expr("lower(a)"), call("lower", vec![id("a")]));
    // The scanner folds a name without quotes to lowercase.
    assert_eq!(expr("LOWER(a)"), call("lower", vec![id("a")]));
    assert_eq!(expr("\"Lower\"(a)"), call("Lower", vec![id("a")]));
    assert_eq!(
        expr("no_such_function(1, 'x')"),
        call("no_such_function", vec![num("1"), string("x")])
    );
    assert_eq!(expr("now()"), call("now", vec![]));
    // A function with the name of a type is a function call.
    assert_eq!(expr("int4(a)"), call("int4", vec![id("a")]));
    assert_eq!(expr("text(a)"), call("text", vec![id("a")]));
    // The schema is in the name, before a dot.
    assert_eq!(
        expr("pg_catalog.lower(a)"),
        call("pg_catalog.lower", vec![id("a")])
    );
    assert_eq!(expr("myschema.f(1)"), call("myschema.f", vec![num("1")]));
    assert_eq!(
        expr("count(*)"),
        Expr::FunctionCallStar {
            name: name("count"),
            filter_over: ast::FunctionTail {
                filter_clause: None,
                over_clause: None,
            },
            schema_expr: Default::default(),
        }
    );
    let Expr::FunctionCall {
        distinctness,
        order_by,
        filter_over,
        ..
    } = expr("string_agg(DISTINCT a, ',' ORDER BY a DESC) FILTER (WHERE a > 'm')")
    else {
        panic!("not a function call");
    };
    assert_eq!(distinctness, Some(ast::Distinctness::Distinct));
    assert_eq!(order_by.len(), 1);
    assert_eq!(*order_by[0].expr, id("a"));
    assert_eq!(order_by[0].order, Some(ast::SortOrder::Desc));
    assert_eq!(
        filter_over.filter_clause,
        Some(Box::new(op(">", id("a"), string("m"))))
    );
}

#[test]
fn the_grammar_names_the_function_of_special_syntax_and_keeps_the_syntax() {
    for (sql, expected) in [
        ("trim(a)", sql_syntax("pg_catalog.btrim", vec![id("a")])),
        (
            "trim(leading 'x' from a)",
            sql_syntax("pg_catalog.ltrim", vec![id("a"), string("x")]),
        ),
        (
            "substring(a from 2 for 3)",
            sql_syntax("pg_catalog.substring", vec![id("a"), num("2"), num("3")]),
        ),
        (
            "substring(a from 'o+')",
            sql_syntax("pg_catalog.substring", vec![id("a"), string("o+")]),
        ),
        (
            "position('x' in a)",
            sql_syntax("pg_catalog.position", vec![id("a"), string("x")]),
        ),
        (
            "extract(year from a)",
            sql_syntax("pg_catalog.extract", vec![string("year"), id("a")]),
        ),
        (
            "a AT TIME ZONE 'UTC'",
            sql_syntax("pg_catalog.timezone", vec![string("UTC"), id("a")]),
        ),
        (
            "overlay(a placing 'x' from 2)",
            sql_syntax("pg_catalog.overlay", vec![id("a"), string("x"), num("2")]),
        ),
        (
            "substring(a, 2)",
            call("substring", vec![id("a"), num("2")]),
        ),
    ] {
        assert_eq!(expr(sql), expected, "{sql}");
    }
}

/// A call that the grammar writes for special SQL syntax, which is printed in that syntax.
fn sql_syntax(function: &str, args: Vec<Expr>) -> Expr {
    unresolved(Unresolved::SqlSyntaxCall(call(function, args)))
}

#[test]
fn variadic_and_named_arguments_are_not_supported() {
    assert_not_supported("SELECT concat(VARIADIC ARRAY['a', 'b'])", "VARIADIC");
    assert_not_supported("SELECT f(a => 1)", "named");
    assert_not_supported("SELECT \"a.b\"(1)", "a.b");
}

#[test]
fn coalesce_greatest_least_and_the_sql_value_functions_are_unresolved() {
    assert_eq!(
        expr("COALESCE(a, b, 0)"),
        unresolved(Unresolved::Coalesce(vec![id("a"), id("b"), num("0")]))
    );
    assert_eq!(
        expr("GREATEST(a, 1)"),
        unresolved(Unresolved::MinMax {
            greatest: true,
            args: vec![id("a"), num("1")],
        })
    );
    assert_eq!(
        expr("LEAST(a, 1)"),
        unresolved(Unresolved::MinMax {
            greatest: false,
            args: vec![id("a"), num("1")],
        })
    );
    for (sql, function, precision) in [
        ("CURRENT_DATE", SqlValueFunction::CurrentDate, None),
        ("CURRENT_TIME", SqlValueFunction::CurrentTime, None),
        ("CURRENT_TIME(2)", SqlValueFunction::CurrentTime, Some(2)),
        (
            "CURRENT_TIMESTAMP",
            SqlValueFunction::CurrentTimestamp,
            None,
        ),
        (
            "CURRENT_TIMESTAMP(3)",
            SqlValueFunction::CurrentTimestamp,
            Some(3),
        ),
        (
            "CURRENT_TIMESTAMP(0)",
            SqlValueFunction::CurrentTimestamp,
            Some(0),
        ),
        ("LOCALTIME", SqlValueFunction::LocalTime, None),
        ("LOCALTIME(6)", SqlValueFunction::LocalTime, Some(6)),
        ("LOCALTIMESTAMP", SqlValueFunction::LocalTimestamp, None),
        (
            "LOCALTIMESTAMP(1)",
            SqlValueFunction::LocalTimestamp,
            Some(1),
        ),
        ("CURRENT_ROLE", SqlValueFunction::CurrentRole, None),
        ("CURRENT_USER", SqlValueFunction::CurrentUser, None),
        ("USER", SqlValueFunction::User, None),
        ("SESSION_USER", SqlValueFunction::SessionUser, None),
        ("CURRENT_CATALOG", SqlValueFunction::CurrentCatalog, None),
        ("CURRENT_SCHEMA", SqlValueFunction::CurrentSchema, None),
    ] {
        assert_eq!(
            expr(sql),
            unresolved(Unresolved::SqlValueFunction {
                function,
                precision,
            }),
            "{sql}"
        );
    }
    // With parentheses these are function calls.
    assert_eq!(expr("current_schema()"), call("current_schema", vec![]));
    assert_eq!(expr("now()"), call("now", vec![]));
}

#[test]
fn a_row_constructor_is_a_row_of_any_length() {
    let row = |values: Vec<Expr>| unresolved(Unresolved::Row(values));
    assert_eq!(expr("ROW(1, 'a')"), row(vec![num("1"), string("a")]));
    assert_eq!(expr("(1, 'a')"), row(vec![num("1"), string("a")]));
    assert_eq!(expr("ROW(1)"), row(vec![num("1")]));
    assert_eq!(expr("ROW()"), row(vec![]));
    assert_eq!(
        expr("(1, 2) = (a, b)"),
        op(
            "=",
            row(vec![num("1"), num("2")]),
            row(vec![id("a"), id("b")])
        )
    );
    assert_not_supported("SELECT ROW(t.*) FROM t", ".* in a row constructor");
}

#[test]
fn arrays_subscripts_and_slices_are_their_nodes() {
    assert_eq!(
        expr("ARRAY[1, a]"),
        unresolved(Unresolved::Array(vec![num("1"), id("a")]))
    );
    assert_eq!(expr("ARRAY[]"), unresolved(Unresolved::Array(vec![])));
    // The typer reads the inner brackets as arrays too.
    assert_eq!(
        expr("ARRAY[[1], [2]]"),
        unresolved(Unresolved::Array(vec![
            unresolved(Unresolved::Array(vec![num("1")])),
            unresolved(Unresolved::Array(vec![num("2")])),
        ]))
    );
    let item = |upper: Expr| ast::SubscriptIndex {
        lower: None,
        upper: Some(upper),
        slice: false,
    };
    let range = |lower: Option<Expr>, upper: Option<Expr>| ast::SubscriptIndex {
        lower,
        upper,
        slice: true,
    };
    let subscript = |base: Expr, indices: Vec<ast::SubscriptIndex>| {
        unresolved(Unresolved::Subscript { base, indices })
    };
    assert_eq!(expr("a[1]"), subscript(id("a"), vec![item(num("1"))]));
    // One list of subscripts is one node.
    assert_eq!(
        expr("a[1][b]"),
        subscript(id("a"), vec![item(num("1")), item(id("b"))])
    );
    // Seven subscripts, more than an array can have: the typer refuses it, not the translator.
    assert!(translate("SELECT a[1][1][1][1][1][1][1]").is_ok());
    assert_eq!(
        expr("a[1:2]"),
        subscript(id("a"), vec![range(Some(num("1")), Some(num("2")))])
    );
    assert_eq!(
        expr("a[:2]"),
        subscript(id("a"), vec![range(None, Some(num("2")))])
    );
    assert_eq!(
        expr("a[1:]"),
        subscript(id("a"), vec![range(Some(num("1")), None)])
    );
    assert_eq!(expr("a[:]"), subscript(id("a"), vec![range(None, None)]));
    // One list of subscripts with a slice in it.
    assert_eq!(
        expr("a[1:2][3]"),
        subscript(
            id("a"),
            vec![range(Some(num("1")), Some(num("2"))), item(num("3"))]
        )
    );
    // Element 3 of a slice: the parentheses start a second list.
    assert_eq!(
        expr("(a[1:2])[3]"),
        subscript(
            subscript(id("a"), vec![range(Some(num("1")), Some(num("2")))]),
            vec![item(num("3"))]
        )
    );
    assert_eq!(
        expr("(ARRAY[1, 2])[1]"),
        subscript(
            unresolved(Unresolved::Array(vec![num("1"), num("2")])),
            vec![item(num("1"))]
        )
    );
    assert!(matches!(
        expr("ARRAY(SELECT a FROM t)"),
        Expr::Unresolved(node) if matches!(*node, Unresolved::ArraySubLink(_))
    ));
    assert_eq!(
        expr("(a).b"),
        unresolved(Unresolved::FieldSelect {
            base: id("a"),
            field: "b".to_string(),
        })
    );
    assert_not_supported("SELECT (a).ctid FROM t", "field ctid of a row");
    assert_not_supported("SELECT (a).* FROM t", ".*");
}

#[test]
fn a_parameter_has_its_number_and_no_type() {
    let parameter =
        |number: u32| Expr::Parameter(ast::Parameter::numbered(number.try_into().unwrap()));
    assert_eq!(expr("$1"), parameter(1));
    assert_eq!(expr("$3"), parameter(3));
    // `$2::int` stays a cast of an untyped parameter. The typer assigns the type to `$2`.
    assert_eq!(expr("$2::int"), cast(parameter(2), sys("int4")));
}

#[test]
fn collate_keeps_the_name_of_the_collation() {
    assert_eq!(
        expr("a COLLATE \"C\""),
        Expr::Collate(Box::new(id("a")), name("C"))
    );
    assert_eq!(
        expr("a COLLATE \"en_US\""),
        Expr::Collate(Box::new(id("a")), name("en_US"))
    );
    assert_eq!(
        expr("a COLLATE pg_catalog.\"default\""),
        Expr::Collate(Box::new(id("a")), name("default"))
    );
    assert_eq!(
        expr("(a || b) COLLATE \"C\""),
        Expr::Collate(Box::new(paren(op("||", id("a"), id("b")))), name("C"))
    );
    assert_not_supported("SELECT a COLLATE myschema.c", "myschema.c");
    let ast::Stmt::CreateTable {
        body: ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
        ..
    } = translate("CREATE TABLE t (a text COLLATE \"en_US\")").unwrap()
    else {
        panic!("not a CREATE TABLE");
    };
    assert_eq!(
        columns[0].constraints[0].constraint,
        ast::ColumnConstraint::Collate {
            collation_name: name("en_US"),
        }
    );
    let ast::Stmt::CreateIndex { columns, .. } =
        translate("CREATE INDEX i ON t (a COLLATE \"de-x-icu\")").unwrap()
    else {
        panic!("not a CREATE INDEX");
    };
    assert_eq!(
        *columns[0].expr,
        Expr::Collate(Box::new(id("a")), name("de-x-icu"))
    );
}

#[test]
fn column_references_case_and_subqueries_are_their_nodes() {
    assert_eq!(expr("a"), id("a"));
    assert_eq!(expr("t.a"), Expr::Qualified(name("t"), name("a")));
    assert_eq!(
        expr("s.t.a"),
        Expr::DoublyQualified(name("s"), name("t"), name("a"))
    );
    // `t.*` as a value is the row of `t`.
    assert_eq!(
        expr("to_json(t.*)"),
        call("to_json", vec![Expr::Qualified(name("t"), name("*"))])
    );
    assert_eq!(
        expr("CASE a WHEN 1 THEN 'x' ELSE 'y' END"),
        Expr::Case {
            base: Some(Box::new(id("a"))),
            when_then_pairs: vec![(Box::new(num("1")), Box::new(string("x")))],
            else_expr: Some(Box::new(string("y"))),
        }
    );
    assert_eq!(
        expr("EXISTS (SELECT 1 FROM t)"),
        Expr::Exists(Box::new(select_of("SELECT 1 FROM t")))
    );
    assert_eq!(expr("(SELECT a FROM t)"), subquery("SELECT a FROM t"));
}

#[test]
fn limit_and_offset_are_as_written() {
    let limit = |sql: &str| {
        select_of(sql)
            .limit
            .map(|limit| (*limit.expr, limit.offset.map(|o| *o)))
    };
    assert_eq!(limit("SELECT a FROM t"), None);
    assert_eq!(limit("SELECT a FROM t LIMIT 5"), Some((num("5"), None)));
    assert_eq!(
        limit("SELECT a FROM t LIMIT 5 OFFSET 2"),
        Some((num("5"), Some(num("2"))))
    );
    assert_eq!(
        limit("SELECT a FROM t LIMIT $1 OFFSET $2"),
        Some((
            Expr::Parameter(ast::Parameter::numbered(1.try_into().unwrap())),
            Some(Expr::Parameter(ast::Parameter::numbered(
                2.try_into().unwrap()
            )))
        ))
    );
    assert_eq!(
        limit("SELECT a FROM t LIMIT 1 + 1"),
        Some((op("+", num("1"), num("1")), None))
    );
    assert_eq!(
        limit("SELECT a FROM t LIMIT '3'"),
        Some((string("3"), None))
    );
    assert_eq!(
        limit("SELECT a FROM t FETCH FIRST 3 ROWS ONLY"),
        Some((num("3"), None))
    );
    // LIMIT ALL, LIMIT NULL and OFFSET without LIMIT all have a NULL count: no limit.
    assert_eq!(
        limit("SELECT a FROM t LIMIT ALL"),
        Some((Expr::Literal(Literal::Null), None))
    );
    assert_eq!(
        limit("SELECT a FROM t LIMIT NULL OFFSET 1"),
        Some((Expr::Literal(Literal::Null), Some(num("1"))))
    );
    assert_eq!(
        limit("SELECT a FROM t OFFSET 3"),
        Some((Expr::Literal(Literal::Null), Some(num("3"))))
    );
}

fn columns_of(sql: &str) -> Vec<ast::ColumnDefinition> {
    match translate(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        ast::Stmt::CreateTable {
            body: ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
            ..
        } => columns,
        other => panic!("{sql}: not a CREATE TABLE: {other:?}"),
    }
}

#[test]
fn a_column_has_the_type_that_is_written() {
    let columns = columns_of(
        "CREATE TABLE t (a int, b varchar(10), c numeric(10, 2), d timestamp(3), e int[], \
         f interval day to second(3), g time(2) with time zone, h bit(4), i text[][], \
         j mytype, k \"char\", l char, m double precision)",
    );
    let types: Vec<ast::Type> = columns
        .into_iter()
        .map(|column| column.col_type.expect("a column has a type"))
        .collect();
    assert_eq!(
        types,
        vec![
            sys("int4"),
            sys_with("varchar", &[num("10")]),
            sys_with("numeric", &[num("10"), num("2")]),
            sys_with("timestamp", &[num("3")]),
            array_of(sys("int4")),
            sys_with("interval", &[num("7176"), num("3")]),
            sys_with("timetz", &[num("2")]),
            sys_with("bit", &[num("4")]),
            // A column keeps the number of array bounds as attndims.
            ast::Type {
                array_dimensions: 2,
                ..ty("text")
            },
            ty("mytype"),
            ty("char"),
            sys_with("bpchar", &[num("1")]),
            sys("float8"),
        ]
    );
    let ast::Stmt::AlterTable(alter) =
        translate("ALTER TABLE t ADD COLUMN a timestamptz(0)").unwrap()
    else {
        panic!("not an ALTER TABLE");
    };
    let ast::AlterTableBody::AddColumn(column) = alter.body else {
        panic!("not ADD COLUMN");
    };
    assert_eq!(column.col_type, Some(ty_with("timestamptz", &[num("0")])));
    assert_eq!(
        error("CREATE TABLE t (a SETOF int)"),
        (
            "42P16".to_string(),
            "column \"a\" cannot be declared SETOF".to_string()
        )
    );
}

#[test]
fn a_serial_column_is_an_integer_column_with_a_sequence() {
    for (serial, type_name, sequence_type) in [
        ("serial", "int4", "int4"),
        ("serial4", "int4", "int4"),
        ("bigserial", "int8", "int8"),
        ("serial8", "int8", "int8"),
        ("smallserial", "int2", "int2"),
        ("serial2", "int2", "int2"),
    ] {
        let sql = format!("CREATE TABLE t (id {serial})");
        let translated = PostgreSQLTranslator::new()
            .translate_with_prereqs(&parse(&sql).unwrap())
            .unwrap();
        let [ast::Stmt::CreateSequence {
            seq_name,
            data_type,
            ..
        }] = translated.prereqs.as_slice()
        else {
            panic!(
                "{sql}: expected one CREATE SEQUENCE, got {:?}",
                translated.prereqs
            );
        };
        assert_eq!(seq_name.name.as_str(), "t_id_seq", "{sql}");
        assert_eq!(data_type, &Some(ty(sequence_type)), "{sql}");
        let ast::Cmd::Stmt(ast::Stmt::CreateTable {
            body: ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
            ..
        }) = translated.cmd
        else {
            panic!("{sql}: not a CREATE TABLE");
        };
        let column = &columns[0];
        assert_eq!(column.col_type, Some(ty(type_name)), "{sql}");
        let constraints: Vec<&ast::ColumnConstraint> = column
            .constraints
            .iter()
            .map(|constraint| &constraint.constraint)
            .collect();
        // The default is nextval('schema.t_id_seq'::regclass), and the column is NOT NULL.
        let default = ast::ColumnConstraint::Default(Box::new(call(
            "pg_catalog.nextval",
            vec![cast(string("public.t_id_seq"), ty("regclass"))],
        )));
        assert!(constraints.contains(&&default), "{sql}: {constraints:?}");
        assert!(
            constraints.iter().any(|constraint| matches!(
                constraint,
                ast::ColumnConstraint::NotNull {
                    nullable: false,
                    ..
                }
            )),
            "{sql}: {constraints:?}"
        );
    }
    // A name with a schema or in quotes with another case is not serial.
    assert_eq!(
        columns_of("CREATE TABLE t (id \"Serial\")")[0].col_type,
        Some(ty("Serial"))
    );
    assert_eq!(
        error("CREATE TABLE t (id serial[])"),
        (
            "0A000".to_string(),
            "array of serial is not implemented".to_string()
        )
    );
    assert_eq!(
        error("CREATE TABLE t (id serial DEFAULT 5)"),
        (
            "42601".to_string(),
            "multiple default values specified for column \"id\" of table \"t\"".to_string()
        )
    );
    assert_eq!(
        error("CREATE TABLE t (id serial NULL)"),
        (
            "42601".to_string(),
            "conflicting NULL/NOT NULL declarations for column \"id\" of table \"t\"".to_string()
        )
    );
}

#[test]
fn the_frontend_runs_the_statements_of_a_domain() {
    for sql in [
        "CREATE DOMAIN d AS int CHECK (VALUE > 0)",
        "CREATE DOMAIN public.d AS text",
        "DROP DOMAIN d",
    ] {
        assert!(
            matches!(
                frontend_stmt(sql, &mut parse(sql).unwrap()),
                Ok(Some(FrontendStmt::TypeCatalog(_)))
            ),
            "{sql}"
        );
    }
}

#[test]
fn a_function_in_from_is_a_table_call_with_its_name() {
    let table_call = |sql: &str| {
        let ast::OneSelect::Select { from, .. } = select_of(sql).body.select else {
            panic!("{sql}: not a plain SELECT");
        };
        match *from.expect("a FROM clause").select {
            ast::SelectTable::TableCall(function, args, alias, _) => (
                function.name.as_str().to_string(),
                args.into_iter().map(|arg| *arg).collect::<Vec<_>>(),
                alias,
            ),
            other => panic!("{sql}: not a function in FROM: {other:?}"),
        }
    };
    assert_eq!(
        table_call("SELECT * FROM generate_series(1, 3)"),
        (
            "generate_series".to_string(),
            vec![num("1"), num("3")],
            None
        )
    );
    assert_eq!(
        table_call("SELECT * FROM no_such_function('x') AS f"),
        (
            "no_such_function".to_string(),
            vec![string("x")],
            // The parse tree does not say whether AS is written.
            Some(ast::As::Elided(name("f")))
        )
    );
    assert_eq!(
        table_call("SELECT * FROM pg_catalog.unnest(a)").0,
        "pg_catalog.unnest"
    );
    assert_eq!(table_call("SELECT * FROM myschema.f()").0, "myschema.f");
    assert_eq!(
        table_call("SELECT * FROM ROWS FROM (generate_series(1, 3))").0,
        "generate_series"
    );
    let columns = |sql: &str| {
        let ast::OneSelect::Select { from, .. } = select_of(sql).body.select else {
            panic!("{sql}: not a plain SELECT");
        };
        match *from.expect("a FROM clause").select {
            ast::SelectTable::TableCall(_, _, _, columns) => columns.map(|columns| *columns),
            other => panic!("{sql}: not a function in FROM: {other:?}"),
        }
    };
    assert_eq!(columns("SELECT * FROM generate_series(1, 3) AS g"), None);
    let with_ordinality = columns("SELECT * FROM generate_series(1, 3) WITH ORDINALITY AS g(n, o)")
        .expect("WITH ORDINALITY and the aliases are kept");
    assert!(with_ordinality.ordinality);
    assert_eq!(with_ordinality.aliases, vec![name("n"), name("o")]);
    assert!(with_ordinality.definitions.is_empty());
    let definitions = columns("SELECT * FROM json_to_record('{}') AS r(a int, b text)")
        .expect("the column definition list is kept");
    assert!(!definitions.ordinality);
    assert!(definitions.aliases.is_empty());
    assert_eq!(
        definitions
            .definitions
            .iter()
            .map(|definition| definition.col_name.as_str().to_string())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    for (sql, part_of_message) in [
        (
            "SELECT * FROM ROWS FROM (generate_series(1, 3), generate_series(1, 5))",
            "several functions",
        ),
        ("SELECT * FROM f(VARIADIC ARRAY[1])", "VARIADIC"),
        ("SELECT * FROM f(a => 1)", "named"),
        ("SELECT * FROM CURRENT_DATE", "not a function call"),
    ] {
        assert_not_supported(sql, part_of_message);
    }
}

#[test]
fn order_by_using_is_not_supported() {
    assert_not_supported("SELECT a FROM t ORDER BY a USING >", "USING");
    assert_not_supported(
        "SELECT string_agg(a, ',' ORDER BY a USING <) FROM t",
        "USING",
    );
}

#[test]
fn values_without_a_known_type_translate() {
    for sql in [
        "SELECT * FROM (VALUES ('a'), ('b')) v",
        "SELECT * FROM (VALUES (NULL), (NULL)) v",
        "VALUES ('a', NULL), ($1, 2)",
        "INSERT INTO t VALUES ('a', NULL, DEFAULT)",
    ] {
        translate(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[test]
fn create_function_gives_the_types_next_to_the_statement() {
    let sql = "CREATE FUNCTION f(a int, numeric(10, 2), c text[]) RETURNS varchar(5) \
               LANGUAGE sql AS 'SELECT a + $2'";
    let Some(FrontendStmt::CreateFunction(function)) =
        frontend_stmt(sql, &mut parse(sql).unwrap()).unwrap()
    else {
        panic!("not a CREATE FUNCTION");
    };
    let definition = function.definition;
    let parameters: Vec<(Option<&str>, &ast::Type)> = definition
        .parameters
        .iter()
        .map(|parameter| (parameter.name.as_deref(), &parameter.ty))
        .collect();
    assert_eq!(
        parameters,
        vec![
            (Some("a"), &sys("int4")),
            (None, &sys_with("numeric", &[num("10"), num("2")])),
            (Some("c"), &array_of(ty("text"))),
        ]
    );
    assert_eq!(definition.return_type, sys_with("varchar", &[num("5")]));
    // The body is as written: no cast to the return type, and `a` is a name.
    let FunctionBody::Sql(body) = definition.body else {
        panic!("a function in SQL has a body in SQL");
    };
    assert_eq!(
        body,
        op(
            "+",
            id("a"),
            Expr::Parameter(ast::Parameter::numbered(2.try_into().unwrap()))
        )
    );
    // A type that the translator does not know is the typer's to refuse.
    let sql = "CREATE FUNCTION g(a mytype) RETURNS anyelement LANGUAGE sql AS 'SELECT a'";
    let Some(FrontendStmt::CreateFunction(function)) =
        frontend_stmt(sql, &mut parse(sql).unwrap()).unwrap()
    else {
        panic!("not a CREATE FUNCTION");
    };
    assert_eq!(function.definition.parameters[0].ty, ty("mytype"));
    assert_eq!(function.definition.return_type, ty("anyelement"));
}

#[test]
fn prepare_gives_the_types_next_to_the_query() {
    let prepare = |sql: &str| try_extract_prepare(&mut parse(sql).unwrap());
    let statement = prepare("PREPARE p (int, varchar(3), text[]) AS SELECT $1, $2, $3, $4")
        .unwrap()
        .unwrap();
    assert_eq!(statement.name, "p");
    assert_eq!(
        statement.parameter_types,
        vec![
            sys("int4"),
            sys_with("varchar", &[num("3")]),
            array_of(ty("text")),
        ]
    );
    // No casts are added: `$4` has no type here, and the typer finds it.
    assert_eq!(statement.query, "SELECT $1, $2, $3, $4");
    let statement = prepare("PREPARE q AS SELECT 1").unwrap().unwrap();
    assert!(statement.parameter_types.is_empty());
    // A type keeps its schema, in which the typer looks it up.
    let statement = prepare("PREPARE p (myschema.t) AS SELECT $1")
        .unwrap()
        .unwrap();
    assert_eq!(
        statement.parameter_types,
        vec![ast::Type {
            namespace: Some("myschema".to_string()),
            ..ty("t")
        }]
    );
    assert!(prepare("SELECT 1").unwrap().is_none());

    let execute = try_extract_execute(&parse("EXECUTE p (1, 'a', NULL, 1 + 2)").unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(execute.name, "p");
    assert_eq!(
        turso_pg_parser::prepared::arguments_query(&execute.args, None).unwrap(),
        "SELECT (1), ('a'), (NULL), (1 + 2)"
    );
    let unknown = execute
        .args
        .iter()
        .map(turso_pg_parser::prepared::argument_is_unknown)
        .collect::<Vec<_>>();
    assert_eq!(unknown, [false, true, true, false]);
}

#[test]
fn flat_boolean_lists_keep_the_order_of_their_terms_in_a_shallow_tree() {
    let names = (0..101).map(|i| format!("a{i}")).collect::<Vec<_>>();
    for (separator, op) in [(" AND ", ast::Operator::And), (" OR ", ast::Operator::Or)] {
        let tree = expr(&names.join(separator));
        let mut args = names.iter();
        assert_eq!(height(&tree, op, &mut args), 8);
        assert!(args.next().is_none());
    }

    fn height(expr: &Expr, op: ast::Operator, args: &mut std::slice::Iter<String>) -> usize {
        if let Expr::Binary(left, actual, right) = expr {
            assert_eq!(*actual, op);
            1 + height(left, op, args).max(height(right, op, args))
        } else {
            assert_eq!(*expr, id(args.next().unwrap()));
            1
        }
    }
}

#[test]
fn expression_height_counts_inserted_parentheses() {
    let sum = format!("{}1{}", "1+(".repeat(50), ")".repeat(50));
    translate(&format!("SELECT {sum}, {sum}")).unwrap();
    assert_eq!(error(&format!("SELECT 1+({sum})")).0, "54001");
}

#[test]
fn expression_height_counts_the_subquery_of_a_quantified_comparison() {
    let args = format!("false{}", "::boolean".repeat(97));
    translate(&format!("SELECT false <> ALL (SELECT {args})")).unwrap();
    assert_eq!(
        error(&format!("SELECT false <> ALL (SELECT {args}::boolean)")).0,
        "54001"
    );
}

#[test]
fn expression_height_counts_the_wrapper_of_a_sql_syntax_call() {
    let args = format!("now(){}", "::timestamp".repeat(97));
    translate(&format!("SELECT EXTRACT(YEAR FROM {args})")).unwrap();
    let sql = format!("SELECT EXTRACT(YEAR FROM {args}::timestamp)");
    assert_eq!(error(&sql).0, "54001");
}

#[test]
fn expression_height_counts_a_function_query_as_a_subquery() {
    let translator = PostgreSQLTranslator::new();
    let args = format!("false{}", "::boolean".repeat(98));
    translator
        .translate_function_query(&format!("SELECT {args} FROM t"))
        .unwrap();
    let sql = format!("SELECT {args}::boolean FROM t");
    assert!(matches!(
        translator.translate_function_query(&sql),
        Err(ParseError::Sqlstate {
            sqlstate: "54001",
            ..
        })
    ));
}
