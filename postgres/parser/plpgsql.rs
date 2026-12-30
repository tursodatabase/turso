//! Functions in PL/pgSQL.
//!
//! PostgreSQL compiles the body of a PL/pgSQL function when CREATE FUNCTION
//! runs. tursopg gives the statement to the PL/pgSQL compiler of PostgreSQL
//! that libpg_query contains, which gives the parse tree of the function.
//! The frontend decides from the tree which bodies tursopg can run.

use pg_query::protobuf::{node, Node, PLpgSqlExpr, PLpgSqlFunction};
use turso_ast as ast;

use crate::pg_query;
use crate::translator::{one_selected_value, one_value, PostgreSQLTranslator};
use crate::ParseError;

/// The parse tree that the PL/pgSQL compiler of PostgreSQL gives for the
/// function of the CREATE FUNCTION statement `sql`.
// FIXME(pg-sqlstate): libpg_query gives the message of a compile error, but
// not its SQLSTATE and its hint, so a function that does not compile gets
// feature_not_supported. An error of libpg_query that holds its SQLSTATE and
// its hint would give the error of PostgreSQL.
pub(crate) fn compile(sql: &str) -> Result<PLpgSqlFunction, ParseError> {
    let result = pg_query::parse_plpgsql_protobuf(sql).map_err(|error| {
        let message = match error {
            pg_query::Error::Parse(message) => message,
            other => other.to_string(),
        };
        ParseError::not_supported(format!(
            "a PL/pgSQL function that does not compile ({message})"
        ))
    })?;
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
