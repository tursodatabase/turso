//! Functions in PL/pgSQL.
//!
//! PostgreSQL compiles the body of a PL/pgSQL function when CREATE FUNCTION
//! runs, and refuses a body that does not compile. tursopg gives the
//! statement to the PL/pgSQL compiler of PostgreSQL that libpg_query
//! contains. The compiler gives the error of PostgreSQL, or the parse tree of
//! the function.
//!
//! tursopg supports only trigger functions whose body returns NEW, OLD or
//! NULL. CREATE FUNCTION refuses the other statements of PL/pgSQL with
//! feature_not_supported.

use pg_query::protobuf::node::Node;
use pg_query::protobuf::p_lpg_sql_stmt::Node as Statement;
use pg_query::protobuf::{PLpgSqlExpr, PLpgSqlFunction, PLpgSqlStmtReturn};

use crate::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_ERROR_IN_ASSIGNMENT, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_COLUMN_REFERENCE, SQLSTATE_INVALID_FUNCTION_DEFINITION,
    SQLSTATE_NULL_VALUE_NOT_ALLOWED, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SYNTAX_ERROR,
    SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_WRONG_OBJECT_TYPE,
};
use crate::ParseError;

/// The parse tree of the PL/pgSQL function that the CREATE FUNCTION
/// statement `sql` defines, from the PL/pgSQL compiler of PostgreSQL. The
/// error of the compiler for a function that does not compile, as
/// `check_function_bodies` says (see [`compile_error`]).
pub(crate) fn compile(
    sql: &str,
    check_function_bodies: bool,
) -> Result<PLpgSqlFunction, ParseError> {
    let result = pg_query::parse_plpgsql_protobuf(sql)
        .map_err(|error| compile_error(error, check_function_bodies))?;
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

/// Refuses a trigger function whose body tursopg cannot run. tursopg runs
/// a body that is one block of `RETURN NEW`, `RETURN OLD` and `RETURN NULL`
/// statements, without variables and without an EXCEPTION section.
pub(crate) fn check_trigger_function_features(
    function: &PLpgSqlFunction,
) -> Result<(), ParseError> {
    let not_supported =
        |what: &str| ParseError::not_supported(format!("{what} in a PL/pgSQL function"));
    let block = function
        .action
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("a PL/pgSQL function without a body"))?;
    if !block.initvarnos.is_empty() {
        return Err(not_supported("a DECLARE section"));
    }
    if block.exceptions.is_some() {
        return Err(not_supported("an EXCEPTION section"));
    }
    for statement in &block.body {
        let statement = statement
            .node
            .as_ref()
            .ok_or_else(|| ParseError::internal_error("a PL/pgSQL statement without a kind"))?;
        match statement {
            Statement::StmtReturn(stmt) if returns_new_old_or_null(function, stmt)? => {}
            Statement::StmtReturn(_) => {
                return Err(not_supported(
                    "a RETURN of a value other than NEW, OLD or NULL",
                ))
            }
            other => return Err(not_supported(statement_name(other))),
        }
    }
    Ok(())
}

/// Whether `stmt` returns NEW, OLD or NULL. The compiler gives the number
/// of the variable for a RETURN of a row variable, and the text of the
/// expression for a RETURN of any other value.
fn returns_new_old_or_null(
    function: &PLpgSqlFunction,
    stmt: &PLpgSqlStmtReturn,
) -> Result<bool, ParseError> {
    match &stmt.expr {
        None => Ok(stmt.retvarno == function.new_varno || stmt.retvarno == function.old_varno),
        Some(expr) => is_null(expr),
    }
}

/// Whether the expression `expr` of a PL/pgSQL statement is the constant
/// NULL.
fn is_null(expr: &PLpgSqlExpr) -> Result<bool, ParseError> {
    // The compiler checked the syntax of the expression, and gives the mode
    // that parses it as the target of a SELECT.
    let parsed = pg_query::parse(&expr.query, expr.parse_mode).map_err(|error| {
        ParseError::internal_error(format!(
            "the PL/pgSQL expression {:?} does not parse: {error}",
            expr.query
        ))
    })?;
    let [statement] = parsed.protobuf.stmts.as_slice() else {
        return Ok(false);
    };
    let Some(Node::SelectStmt(select)) =
        statement.stmt.as_ref().and_then(|stmt| stmt.node.as_ref())
    else {
        return Ok(false);
    };
    let [target] = select.target_list.as_slice() else {
        return Ok(false);
    };
    let Some(Node::ResTarget(target)) = &target.node else {
        return Ok(false);
    };
    Ok(matches!(
        target.val.as_deref().and_then(|value| value.node.as_ref()),
        Some(Node::AConst(constant)) if constant.isnull
    ))
}

/// The statement as an error message names it. The names are the names of
/// PostgreSQL's plpgsql_stmt_typename.
fn statement_name(statement: &Statement) -> &'static str {
    match statement {
        Statement::StmtBlock(_) => "a nested block",
        Statement::StmtAssign(_) => "an assignment",
        Statement::StmtIf(_) => "IF",
        Statement::StmtCase(_) => "CASE",
        Statement::StmtLoop(_) => "LOOP",
        Statement::StmtWhile(_) => "WHILE",
        Statement::StmtFori(_) => "FOR with an integer loop variable",
        Statement::StmtFors(_) => "FOR over SELECT rows",
        Statement::StmtForc(_) => "FOR over a cursor",
        Statement::StmtForeachA(_) => "FOREACH over an array",
        Statement::StmtExit(exit) if exit.is_exit => "EXIT",
        Statement::StmtExit(_) => "CONTINUE",
        Statement::StmtReturn(_) => "RETURN",
        Statement::StmtReturnNext(_) => "RETURN NEXT",
        Statement::StmtReturnQuery(_) => "RETURN QUERY",
        Statement::StmtRaise(_) => "RAISE",
        Statement::StmtAssert(_) => "ASSERT",
        Statement::StmtExecsql(_) => "an SQL statement",
        Statement::StmtDynexecute(_) => "EXECUTE",
        Statement::StmtDynfors(_) => "FOR over an EXECUTE statement",
        Statement::StmtGetdiag(diagnostics) if diagnostics.is_stacked => "GET STACKED DIAGNOSTICS",
        Statement::StmtGetdiag(_) => "GET DIAGNOSTICS",
        Statement::StmtOpen(_) => "OPEN",
        Statement::StmtFetch(fetch) if fetch.is_move => "MOVE",
        Statement::StmtFetch(_) => "FETCH",
        Statement::StmtClose(_) => "CLOSE",
        Statement::StmtPerform(_) => "PERFORM",
        Statement::StmtCall(call) if call.is_call => "CALL",
        Statement::StmtCall(_) => "DO",
        Statement::StmtCommit(_) => "COMMIT",
        Statement::StmtRollback(_) => "ROLLBACK",
    }
}

/// The error of PostgreSQL for a function that the checks of CREATE
/// FUNCTION or the PL/pgSQL compiler refuse. PostgreSQL does not compile the
/// body when check_function_bodies is off, and then accepts a body that does
/// not compile. tursopg needs the parse tree to define the function, so it
/// refuses such a body with feature_not_supported.
// FIXME(pg-sqlstate): libpg_query gives the message of an error, but not
// its SQLSTATE. So the SQLSTATE comes from the message. The two tables
// below have each error of PostgreSQL 18 that libpg_query can give for a
// PL/pgSQL function and that does not have the SQLSTATE syntax_error: the
// errors of CREATE FUNCTION itself (functioncmds.c and its copy in
// pg_query_parse_plpgsql.c), and the errors of the PL/pgSQL compiler
// (pl_comp.c, pl_gram.y). Every other error is an error of the compiler
// with syntax_error. "loop variable of loop over rows must be a record
// variable or list of scalar variables" has two SQLSTATEs in pl_gram.y, so
// it gets syntax_error. An error of libpg_query that holds its SQLSTATE and
// the step that raised it would replace the tables.
fn compile_error(error: pg_query::Error, check_function_bodies: bool) -> ParseError {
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
    let find = |table: &[(&str, &'static str)]| {
        table
            .iter()
            .find(|(format, _)| matches_format(&message, format))
            .map(|(_, sqlstate)| *sqlstate)
    };
    if let Some(sqlstate) = find(DEFINITION_ERROR_SQLSTATES) {
        return ParseError::sqlstate(sqlstate, message);
    }
    if !check_function_bodies {
        return ParseError::sqlstate(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!(
                "a PL/pgSQL function that does not compile is not supported when \
                 check_function_bodies is off: {message}"
            ),
        );
    }
    if message == "trigger functions cannot have declared arguments" {
        return trigger_arguments_error();
    }
    ParseError::sqlstate(
        find(COMPILE_ERROR_SQLSTATES).unwrap_or(SQLSTATE_SYNTAX_ERROR),
        message,
    )
}

/// The error of PostgreSQL for a trigger function with arguments, which the
/// PL/pgSQL compiler refuses.
pub(crate) fn trigger_arguments_error() -> ParseError {
    ParseError::sqlstate(
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
        "trigger functions cannot have declared arguments",
    )
    .with_hint("The arguments of the trigger can be accessed through TG_NARGS and TG_ARGV instead.")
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

/// The errors of CREATE FUNCTION of PostgreSQL 18 that libpg_query gives,
/// with their SQLSTATE, by the format of their message. PostgreSQL gives
/// them also when check_function_bodies is off.
const DEFINITION_ERROR_SQLSTATES: &[(&str, &str)] = &[
    ("type %s does not exist", SQLSTATE_UNDEFINED_OBJECT),
    ("type \"%s\" does not exist", SQLSTATE_UNDEFINED_OBJECT),
    (
        "SQL function cannot accept shell type %s",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "SQL function cannot return shell type %s",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "type modifier cannot be specified for shell type \"%s\"",
        SQLSTATE_SYNTAX_ERROR,
    ),
    (
        "functions cannot accept set arguments",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "VARIADIC parameter must be the last input parameter",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "VARIADIC parameter must be an array",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "parameter name \"%s\" used more than once",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "only input parameters can have default values",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
    ),
    (
        "cannot use table references in parameter default value",
        SQLSTATE_INVALID_COLUMN_REFERENCE,
    ),
    (
        "input parameters after one with a default value must also have defaults",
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
];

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
