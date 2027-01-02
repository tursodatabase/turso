//! Functions in PL/pgSQL.
//!
//! PostgreSQL compiles the body of a PL/pgSQL function when CREATE FUNCTION
//! runs. tursopg gives the statement to the PL/pgSQL compiler of PostgreSQL
//! that libpg_query contains, which gives the parse tree of the function.
//! The frontend decides from the tree which bodies tursopg can run.

use pg_query::protobuf::{a_const, node, Node, PLpgSqlExpr, PLpgSqlFunction};
use turso_ast as ast;

use crate::pg_query;
use crate::translator::{one_selected_value, one_value, PostgreSQLTranslator};
use crate::ParseError;

/// The parse tree that the PL/pgSQL compiler of PostgreSQL gives for the
/// function of the CREATE FUNCTION statement `sql`.
// FIXME(pg-plpgsql-tree): the tree of the PL/pgSQL compiler in libpg_query
// keeps no type modifier, no alias and no collation of a declaration, and
// gives the names of %TYPE joined with dots. So the copy of libpg_query
// refuses them with 0A000 (see pg_query/VENDORED.md). A tree that keeps them
// replaces these errors.
pub(crate) fn compile(sql: &str) -> Result<PLpgSqlFunction, ParseError> {
    let result = pg_query::parse_plpgsql_protobuf(sql).map_err(crate::parse_error)?;
    let mut functions = result.functions.into_iter();
    let (Some(function), None) = (functions.next(), functions.next()) else {
        return Err(ParseError::internal_error(
            "the statement does not define one PL/pgSQL function",
        ));
    };
    function
        .function
        .ok_or_else(|| ParseError::internal_error("the statement defines no PL/pgSQL function"))
}

/// The parse tree of the stored trigger function `name` whose
/// `pg_proc.prosrc` is `source`. The compiler reads a CREATE FUNCTION
/// statement, and pg_proc does not keep the statement. A trigger function has
/// no parameters, so its tree depends only on the body and the name: the
/// outermost block has the name of the function, as in `RETURN name.new`.
pub fn compile_stored_trigger_function(
    name: &str,
    source: &str,
) -> Result<PLpgSqlFunction, ParseError> {
    let name = crate::quote_identifier(name);
    let source = source.replace('\'', "''");
    compile(&format!(
        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS '{source}'"
    ))
}

/// A NULL of the type that the type name `type_name` of a declaration names,
/// as a cast writes it. The typer finds a type name without a schema on the
/// search path, as for a cast, and a key word such as int names a type of
/// pg_catalog, as the grammar writes it.
pub fn null_of_declared_type(
    type_name: &pg_query::protobuf::TypeName,
) -> Result<ast::Expr, ParseError> {
    let ty = PostgreSQLTranslator::new().translate_type_name(type_name)?;
    Ok(ast::Expr::Cast {
        expr: Box::new(ast::Expr::Literal(ast::Literal::Null)),
        type_name: Some(ty),
    })
}

/// Refuses a RAISE in `body`, the text of a PL/pgSQL function, whose format
/// is an empty string and that has options of USING, such as
/// `RAISE EXCEPTION '' USING MESSAGE = 'm'`.
// FIXME(pg-plpgsql-tree): the tree of the PL/pgSQL compiler in libpg_query
// gives an empty format as no format, so the frontend reads this RAISE as
// `RAISE EXCEPTION USING MESSAGE = 'm'`, where PostgreSQL fails with 42601
// because MESSAGE comes two times. The SQL tokens of the body show the
// format. A tree that keeps an empty format apart from no format replaces
// this scan.
pub(crate) fn refuse_empty_format_before_using(body: &str) -> Result<(), ParseError> {
    use pg_query::protobuf::Token;
    let tokens = pg_query::scan_tokens(body).map_err(crate::parse_error)?;
    let tokens: Vec<_> = tokens
        .iter()
        .filter(|token| !matches!(token.token(), Token::SqlComment | Token::CComment))
        .collect();
    let text = |index: usize| {
        tokens.get(index).map(|token| {
            (
                token.token(),
                &body[token.start as usize..token.end as usize],
            )
        })
    };
    for index in 0..tokens.len() {
        if !text(index).is_some_and(|(_, word)| word.eq_ignore_ascii_case("raise")) {
            continue;
        }
        // The level of the RAISE comes before the format.
        let mut format = index + 1;
        if text(format).is_some_and(|(_, word)| {
            ["exception", "warning", "notice", "info", "log", "debug"]
                .iter()
                .any(|level| word.eq_ignore_ascii_case(level))
        }) {
            format += 1;
        }
        let empty_format = text(format)
            .is_some_and(|(token, word)| token == Token::Sconst && is_empty_string(word));
        if empty_format && text(format + 1).is_some_and(|(token, _)| token == Token::Using) {
            return Err(ParseError::not_supported(
                "a RAISE with an empty format and USING",
            ));
        }
    }
    Ok(())
}

/// Whether `literal`, the text of a string constant, is an empty string. The
/// parser reads the constant, also one whose quoted parts on separate lines
/// join into one string.
fn is_empty_string(literal: &str) -> bool {
    let Ok(parsed) = crate::parse(&format!("SELECT {literal}")) else {
        return false;
    };
    matches!(
        one_selected_value(&parsed).and_then(|value| value.node.as_ref()),
        Some(node::Node::AConst(constant))
            if matches!(&constant.val, Some(a_const::Val::Sval(text)) if text.sval.is_empty())
    )
}

/// [selected_value], as the parser reads it and as the translator translates
/// it.
pub fn value(expr: &PLpgSqlExpr) -> Result<Option<(Node, ast::Expr)>, ParseError> {
    let Some(node) = selected_value(expr)? else {
        return Ok(None);
    };
    let value = PostgreSQLTranslator::new().translate_expr(&node)?;
    Ok(Some((node, value)))
}

/// The one value that the expression `expr` of a PL/pgSQL statement selects.
/// The expression is the target list of a SELECT, and can have the other
/// clauses of a SELECT: `RETURN NULL FROM t` runs a query. Gives None for
/// such an expression.
pub fn selected_value(expr: &PLpgSqlExpr) -> Result<Option<Node>, ParseError> {
    Ok(one_selected_value(&parse(expr)?).cloned())
}

/// An assignment statement of PL/pgSQL, such as `NEW.b := NEW.a * 10`, as
/// the parser reads its expression. The PL/pgSQL compiler gives the variable
/// or the field that the assignment sets.
pub struct Assignment {
    /// The part of the target after the variable or the field that the
    /// compiler gives: the subscript `[1]` in `NEW.a[1] := 2`, or the name
    /// `b` in `NEW.a.b := 2`. Empty when the assignment sets the whole
    /// variable or field.
    pub indirection: Vec<Node>,
    /// The value, as the parser reads it and as the translator translates
    /// it. None when the value is a query with other clauses than its one
    /// value, as in `NEW.b := v FROM t`, or with more than one value.
    pub value: Option<(Node, ast::Expr)>,
}

/// Reads the expression `expr` of an assignment statement of PL/pgSQL.
pub fn assignment(expr: &PLpgSqlExpr) -> Result<Assignment, ParseError> {
    let parsed = parse(expr)?;
    let statement = match parsed.protobuf.stmts.as_slice() {
        [statement] => statement.stmt.as_ref().and_then(|stmt| stmt.node.as_ref()),
        _ => None,
    };
    let Some(node::Node::PlassignStmt(assignment)) = statement else {
        return Err(ParseError::internal_error(format!(
            "the PL/pgSQL assignment {:?} does not parse as an assignment",
            expr.query
        )));
    };
    // The target is the name of a variable, the names of the fields after
    // it, and subscripts. The compiler found the variable or the field of
    // the first `nnames` names.
    let names = usize::try_from(assignment.nnames - 1).ok();
    let Some(indirection) = names.and_then(|names| assignment.indirection.get(names..)) else {
        return Err(ParseError::internal_error(format!(
            "the PL/pgSQL assignment {:?} has fewer names than the compiler found",
            expr.query
        )));
    };
    let value = match assignment.val.as_deref().and_then(one_value) {
        Some(value) => Some((
            value.clone(),
            PostgreSQLTranslator::new().translate_expr(value)?,
        )),
        None => None,
    };
    Ok(Assignment {
        indirection: indirection.to_vec(),
        value,
    })
}

/// The parse tree of the expression `expr` of a PL/pgSQL statement. The
/// compiler checked the syntax of the expression, and gives the mode that
/// parses it.
fn parse(expr: &PLpgSqlExpr) -> Result<pg_query::ParseResult, ParseError> {
    pg_query::parse(&expr.query, expr.parse_mode).map_err(|error| match error {
        // The parse tree of a deep expression nests more deeply than its
        // decoder accepts.
        pg_query::Error::Decode(_) => crate::parse_error(error),
        error => ParseError::internal_error(format!(
            "the PL/pgSQL expression {:?} does not parse: {error}",
            expr.query
        )),
    })
}

#[cfg(test)]
mod tests {
    use super::{compile, refuse_empty_format_before_using};
    use crate::ParseError;

    /// The texts of the errors with which the copy of libpg_query refuses a
    /// declaration that its tree does not keep whole (see
    /// `pg_query/VENDORED.md`): a type with a modifier, such as varchar(3),
    /// ALIAS FOR, COLLATE, and a %TYPE of a name with a dot, which the tree
    /// joins with the other names.
    const REFUSED_DECLARATIONS: [&str; 4] = [
        "a type modifier in a PL/pgSQL declaration is not supported",
        "ALIAS FOR in a PL/pgSQL function is not supported",
        "COLLATE in a PL/pgSQL declaration is not supported",
        "a name in quotes with a dot before %TYPE in a PL/pgSQL function is not supported",
    ];

    #[test]
    fn a_declaration_that_the_tree_does_not_show_whole_is_refused() {
        let compile_body = |body: &str| {
            compile(&format!(
                "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $body${body}$body$"
            ))
        };
        for body in [
            "DECLARE x varchar(3); BEGIN END",
            "DECLARE x char; BEGIN END",
            "DECLARE x CONSTANT numeric(5, 2) := 1; BEGIN END",
            "DECLARE x interval day; BEGIN END",
            "DECLARE n ALIAS FOR new; BEGIN END",
            "DECLARE x text COLLATE \"C\"; BEGIN END",
            "DECLARE x int; BEGIN DECLARE y bit; BEGIN END; END",
            "DECLARE y int; DECLARE x varchar(3) := 'abcd'; BEGIN END",
            "DECLARE cursor varchar(3) := NEW.cursor; BEGIN END",
            "BEGIN NEW.s := NEW.declare collate \"C\"; BEGIN DECLARE collate varchar(3) := 'abcd'; BEGIN NULL; END; END; END",
            "DECLARE x numeric(7 % 4); BEGIN END",
            "DECLARE x \"a.b\".c%TYPE; BEGIN END",
            "DECLARE x \"a.b\"%TYPE; BEGIN END",
        ] {
            let Err(ParseError::Sqlstate {
                sqlstate, message, ..
            }) = compile_body(body)
            else {
                panic!("{body} compiles");
            };
            assert_eq!(sqlstate, "0A000", "{body}");
            assert!(REFUSED_DECLARATIONS.contains(&message.as_str()), "{body}: {message}");
        }
        for body in [
            "DECLARE x int := length('abc'); y int[] := ARRAY[1]; BEGIN END",
            "DECLARE x double precision DEFAULT 1; y text NOT NULL := 'a'; BEGIN END",
            "DECLARE x timestamp with time zone; y bpchar; z varchar = 'b'; BEGIN END",
            "BEGIN NEW.s := (SELECT a FROM q ORDER BY declare, a COLLATE \"C\"); END",
            "BEGIN NEW.s := substring(NEW.alias FOR 2); END",
            "DECLARE x \"T\".\"A\"%TYPE; y \"x\"%TYPE; BEGIN END",
        ] {
            assert!(compile_body(body).is_ok(), "{body}");
        }
    }

    #[test]
    fn a_raise_with_an_empty_format_before_using_is_refused() {
        for body in [
            "BEGIN RAISE EXCEPTION '' USING MESSAGE = 'm'; END",
            "BEGIN RAISE E'' USING HINT = 'h'; END",
            "BEGIN raise notice $x$$x$ /* a comment */ USING DETAIL = 'd'; END",
            "BEGIN RAISE EXCEPTION ''\n'' USING MESSAGE = 'm'; END",
            "BEGIN RAISE EXCEPTION E'' -- a comment\n  '' USING MESSAGE = 'm'; END",
        ] {
            assert!(refuse_empty_format_before_using(body).is_err(), "{body}");
        }
        for body in [
            "BEGIN RAISE EXCEPTION USING MESSAGE = 'm'; END",
            "BEGIN RAISE EXCEPTION 'x' USING HINT = 'h'; END",
            "BEGIN RAISE EXCEPTION '$$$$' USING HINT = 'h'; END",
            "BEGIN RAISE EXCEPTION ''\n'x' USING HINT = 'h'; END",
            "BEGIN RAISE EXCEPTION '' -- a comment\r'x' USING HINT = 'h'; END",
            "BEGIN RAISE EXCEPTION '''' USING HINT = 'h'; END",
            "BEGIN RAISE EXCEPTION ''; END",
            "BEGIN NEW.raise := ''; RETURN NEW; END",
        ] {
            assert!(refuse_empty_format_before_using(body).is_ok(), "{body}");
        }
    }
}
