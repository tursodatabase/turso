//! Functions in PL/pgSQL.
//!
//! PostgreSQL compiles the body of a PL/pgSQL function when CREATE FUNCTION
//! runs. tursopg gives the statement to the PL/pgSQL compiler of PostgreSQL
//! that libpg_query contains, which gives the parse tree of the function.
//! The frontend decides from the tree which bodies tursopg can run.

use pg_query::protobuf::{Node, PLpgSqlExpr, PLpgSqlFunction};

use crate::pg_query;
use crate::translator::one_selected_value;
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
    // The compiler checked the syntax of the expression, and gives the mode
    // that parses it.
    let parsed = pg_query::parse(&expr.query, expr.parse_mode).map_err(|error| match error {
        // The parse tree of a deep expression nests more deeply than its
        // decoder accepts.
        pg_query::Error::Decode(_) => crate::parse_error(error),
        error => ParseError::internal_error(format!(
            "the PL/pgSQL expression {:?} does not parse: {error}",
            expr.query
        )),
    })?;
    Ok(one_selected_value(&parsed).cloned())
}
