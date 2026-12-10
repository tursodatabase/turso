//! Functions in PL/pgSQL.
//!
//! PostgreSQL compiles the body of a PL/pgSQL function when CREATE FUNCTION
//! runs, and refuses a body that does not compile. tursopg gives the
//! statement to the PL/pgSQL compiler of PostgreSQL that libpg_query
//! contains. The compiler gives the error of PostgreSQL, or the parse tree of
//! the function.
//!
//! tursopg does not define PL/pgSQL functions yet. CREATE FUNCTION refuses a
//! function that compiles with feature_not_supported.

use pg_query::protobuf::PLpgSqlFunction;

use crate::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_ERROR_IN_ASSIGNMENT, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_FUNCTION_DEFINITION, SQLSTATE_NULL_VALUE_NOT_ALLOWED,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_OBJECT,
    SQLSTATE_WRONG_OBJECT_TYPE,
};
use crate::ParseError;

/// The parse tree of the PL/pgSQL function that the CREATE FUNCTION
/// statement `sql` defines, from the PL/pgSQL compiler of PostgreSQL. The
/// error of the compiler for a function that does not compile.
pub(crate) fn compile(sql: &str) -> Result<PLpgSqlFunction, ParseError> {
    let result = pg_query::parse_plpgsql_protobuf(sql).map_err(compile_error)?;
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

/// The error of PostgreSQL for a function that the PL/pgSQL compiler
/// refuses.
// FIXME(pg-sqlstate): libpg_query gives the message of an error, but not
// its SQLSTATE. So the SQLSTATE comes from the message: the table below has
// each error of the PL/pgSQL compiler of PostgreSQL 18 (pl_comp.c,
// pl_gram.y) that does not have the SQLSTATE syntax_error, and every other
// error gets syntax_error. "loop variable of loop over rows must be a record
// variable or list of scalar variables" has two SQLSTATEs in pl_gram.y, so
// it gets syntax_error. An error of libpg_query that holds its SQLSTATE would
// replace the table.
fn compile_error(error: pg_query::Error) -> ParseError {
    let message = match error {
        pg_query::Error::Parse(message) => message,
        other => return ParseError::internal_error(other.to_string()),
    };
    // libpg_query cannot look up most objects of a database, and gives this
    // error where PostgreSQL would look one up.
    if message.starts_with("Not implemented") {
        return ParseError::not_supported(
            "a PL/pgSQL function that needs a catalog lookup to compile",
        );
    }
    let sqlstate = COMPILE_ERROR_SQLSTATES
        .iter()
        .find(|(format, _)| matches_format(&message, format))
        .map_or(SQLSTATE_SYNTAX_ERROR, |(_, sqlstate)| *sqlstate);
    if message == "trigger functions cannot have declared arguments" {
        return ParseError::sqlstate(sqlstate, message).with_hint(
            "The arguments of the trigger can be accessed through TG_NARGS and TG_ARGV instead.",
        );
    }
    ParseError::sqlstate(sqlstate, message)
}

/// Whether `message` is a message that the format `format` of PostgreSQL's
/// errmsg gives, where each `%s` stands for any text.
fn matches_format(message: &str, format: &str) -> bool {
    let mut parts = format.split("%s");
    let first = parts.next().unwrap_or_default();
    let Some(mut rest) = message.strip_prefix(first) else {
        return false;
    };
    let parts: Vec<&str> = parts.collect();
    let Some((last, middle)) = parts.split_last() else {
        return rest.is_empty();
    };
    for part in middle {
        let Some(position) = rest.find(part) else {
            return false;
        };
        rest = &rest[position + part.len()..];
    }
    rest.ends_with(last)
}

/// The errors of the PL/pgSQL compiler of PostgreSQL 18 that do not have the
/// SQLSTATE syntax_error, by the format of their message.
const COMPILE_ERROR_SQLSTATES: &[(&str, &str)] = &[
    (
        "PL/pgSQL functions cannot accept type %s",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
    ),
    (
        "PL/pgSQL functions cannot return type %s",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
    ),
    (
        "could not determine actual return type for polymorphic function \"%s\"",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
    ),
    (
        "trigger functions can only be called as triggers",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
    ),
    (
        "variable \"%s\" has pseudo-type %s",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
    ),
    (
        "FETCH statement cannot return multiple rows",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
    ),
    (
        "trigger functions cannot have declared arguments",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "event trigger functions cannot have declared arguments",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "parameter name \"%s\" used more than once",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "SQL function cannot return shell type %s",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "function result type must be %s because of OUT parameters",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "function result type must be specified",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "no function body specified",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "duplicate function body specified",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "inline SQL function body only valid for language SQL",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    ("type \"%s\" is only a shell", SQLSTATE_UNDEFINED_OBJECT),
    (
        "could not find array type for data type %s",
        SQLSTATE_UNDEFINED_OBJECT,
    ),
    (
        "unrecognized exception condition \"%s\"",
        SQLSTATE_UNDEFINED_OBJECT,
    ),
    ("variable \"%s\" does not exist", SQLSTATE_UNDEFINED_OBJECT),
    ("type \"%s\" does not exist", SQLSTATE_UNDEFINED_OBJECT),
    ("type %s is not composite", SQLSTATE_WRONG_OBJECT_TYPE),
    (
        "collations are not supported by type %s",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "cursor variable must be a simple variable",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "variable \"%s\" must be of type cursor or refcursor",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "RETURN cannot have a parameter in function returning set",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "RETURN cannot have a parameter in function returning void",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "RETURN cannot have a parameter in function with OUT parameters",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "cannot use RETURN NEXT in a non-SETOF function",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "RETURN NEXT cannot have a parameter in function with OUT parameters",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "cannot use RETURN QUERY in a non-SETOF function",
        SQLSTATE_DATATYPE_MISMATCH,
    ),
    (
        "variable \"%s\" must have a default value, since it's declared NOT NULL",
        SQLSTATE_NULL_VALUE_NOT_ALLOWED,
    ),
    (
        "variable \"%s\" is declared CONSTANT",
        SQLSTATE_ERROR_IN_ASSIGNMENT,
    ),
    (
        "too many INTO variables specified",
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    ),
];

#[cfg(test)]
mod tests {
    use super::matches_format;

    #[test]
    fn format_with_values_matches() {
        assert!(matches_format(
            "variable \"x\" is declared CONSTANT",
            "variable \"%s\" is declared CONSTANT"
        ));
        assert!(matches_format(
            "variable \"a\" has pseudo-type trigger",
            "variable \"%s\" has pseudo-type %s"
        ));
        assert!(matches_format(
            "no function body specified",
            "no function body specified"
        ));
    }

    #[test]
    fn other_text_does_not_match() {
        assert!(!matches_format(
            "variable \"x\" is declared CONSTANT, really",
            "variable \"%s\" is declared CONSTANT"
        ));
        assert!(!matches_format(
            "no function body specified here",
            "no function body specified"
        ));
        assert!(!matches_format(
            "syntax error at or near \"x\"",
            "type \"%s\" does not exist"
        ));
    }
}
