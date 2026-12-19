//! Functions in PL/pgSQL.
//!
//! PostgreSQL compiles the body of a PL/pgSQL function when CREATE FUNCTION
//! runs. tursopg gives the statement to the PL/pgSQL compiler of PostgreSQL
//! that libpg_query contains, which gives the parse tree of the function.
//! The frontend decides from the tree which bodies tursopg can run.

use pg_query::protobuf::PLpgSqlFunction;

use crate::pg_query;
use crate::ParseError;

/// The parse tree that the PL/pgSQL compiler of PostgreSQL gives for the
/// function of the CREATE FUNCTION statement `sql`.
// FIXME(pg-sqlstate): libpg_query gives the message of a compile error, but
// not its SQLSTATE and its hint, so a function that does not compile gets
// feature_not_supported. An error of libpg_query that holds its SQLSTATE and
// its hint would give the error of PostgreSQL.
pub fn compile(sql: &str) -> Result<PLpgSqlFunction, ParseError> {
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
