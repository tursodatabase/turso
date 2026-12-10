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
use pg_query::protobuf::{PLpgSqlExpr, PLpgSqlFunction, PLpgSqlStmtReturn, ResTarget, SelectStmt};

use crate::grammar_error::{grammar_error, known_error, matches_format, KnownError};
use crate::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_ERROR_IN_ASSIGNMENT, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_COLUMN_REFERENCE, SQLSTATE_INVALID_FUNCTION_DEFINITION,
    SQLSTATE_NULL_VALUE_NOT_ALLOWED, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SYNTAX_ERROR,
    SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_WRONG_OBJECT_TYPE,
};
use crate::ParseError;

/// The result of the PL/pgSQL compiler of PostgreSQL for the CREATE FUNCTION
/// statement `sql`: the parse tree of the function, or the error of the
/// compiler for its body. libpg_query runs a copy of PostgreSQL's CREATE
/// FUNCTION before the compiler. The outer error is an error of this copy,
/// such as a result type that the output parameters do not give. PostgreSQL
/// gives these errors before it looks for an existing function, also when
/// check_function_bodies is off.
pub(crate) fn compile(sql: &str) -> Result<Result<PLpgSqlFunction, CompileError>, ParseError> {
    let result = match pg_query::parse_plpgsql_protobuf(sql) {
        Ok(result) => result,
        Err(pg_query::Error::Parse(message)) if NESTING_ERRORS.contains(&message.as_str()) => {
            return Ok(Err(CompileError::NestedTooDeeply));
        }
        Err(pg_query::Error::Parse(message)) => {
            return match definition_error(&message) {
                Some(error) => Err(error),
                None => Ok(Err(CompileError::Compiler(message))),
            };
        }
        // prost refuses a message that is nested more deeply than its
        // recursion limit, which a body with about 50 nested blocks reaches.
        Err(pg_query::Error::Decode(error))
            if error.to_string().contains("recursion limit reached") =>
        {
            return Ok(Err(CompileError::NestedTooDeeply));
        }
        Err(other) => return Err(ParseError::internal_error(other.to_string())),
    };
    let mut functions = result.functions.into_iter();
    let (Some(function), None) = (functions.next(), functions.next()) else {
        return Err(ParseError::internal_error(
            "the statement does not define one PL/pgSQL function",
        ));
    };
    function
        .function
        .map(Ok)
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
    // The expression is the target list of a SELECT, and can have the other
    // clauses of a SELECT: `RETURN NULL FROM t` runs a query.
    let Some(target) = single_target(select) else {
        return Ok(false);
    };
    Ok(matches!(
        target.val.as_deref().and_then(|value| value.node.as_ref()),
        Some(Node::AConst(constant)) if constant.isnull
    ))
}

/// The target of `select` when the SELECT has one target and no other
/// clause, such as FROM or WHERE: then it computes one value.
pub(crate) fn single_target(select: &SelectStmt) -> Option<&ResTarget> {
    // The pattern names each field, so that a new field of the parse tree
    // does not compile until this check decides it.
    let SelectStmt {
        target_list,
        distinct_clause,
        into_clause: None,
        from_clause,
        where_clause: None,
        group_clause,
        group_distinct: _,
        having_clause: None,
        window_clause,
        values_lists,
        sort_clause,
        limit_offset: None,
        limit_count: None,
        limit_option: _,
        locking_clause,
        with_clause: None,
        op: _,
        all: _,
        larg: None,
        rarg: None,
    } = select
    else {
        return None;
    };
    let clauses = [
        distinct_clause,
        from_clause,
        group_clause,
        window_clause,
        values_lists,
        sort_clause,
        locking_clause,
    ];
    if clauses.iter().any(|clause| !clause.is_empty()) {
        return None;
    }
    let [target] = target_list.as_slice() else {
        return None;
    };
    match &target.node {
        Some(Node::ResTarget(target)) => Some(target),
        _ => None,
    }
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

/// An error of the PL/pgSQL compiler for the body of a function.
pub(crate) enum CompileError {
    /// An error of the compiler, with the message that libpg_query gives.
    Compiler(String),
    /// The statements of the body are nested more deeply than libpg_query or
    /// pg_query can give the parse tree. PostgreSQL compiles such a body.
    NestedTooDeeply,
}

impl CompileError {
    /// The error of PostgreSQL for a function with the body `body` that the
    /// PL/pgSQL compiler refuses. PostgreSQL does not compile the body when
    /// `check_function_bodies` is off, and then accepts a body that does not
    /// compile. tursopg needs the parse tree to define the function, so it
    /// refuses such a body with feature_not_supported.
    // FIXME(pg-sqlstate): libpg_query gives the message of an error, but not
    // its SQLSTATE and its hint. So they come from the message. The tables
    // below have each error of PostgreSQL 18 that libpg_query can give for a
    // PL/pgSQL function and that does not have the SQLSTATE syntax_error: the
    // errors of CREATE FUNCTION itself (functioncmds.c and its copy in
    // pg_query_parse_plpgsql.c), the errors of the PL/pgSQL compiler
    // (pl_comp.c, pl_gram.y), and the errors of the core grammar and scanner
    // (gram.y, scan.l), which the compiler uses for the SQL of the body. Every
    // other error is an error of the compiler with syntax_error. A message of
    // the compiler that has two SQLSTATEs does not tell which one PostgreSQL
    // gives, so it gets feature_not_supported. The tables also have the hints
    // of these errors. grammar_error gives the errors of the core grammar and
    // scanner, as for the parser of a statement. An error of libpg_query that
    // holds its SQLSTATE, its hint and the step that raised it would replace
    // the tables.
    pub(crate) fn into_parse_error(self, body: &str, check_function_bodies: bool) -> ParseError {
        let message = match self {
            CompileError::Compiler(message) => message,
            CompileError::NestedTooDeeply => {
                return ParseError::not_supported(
                    "a PL/pgSQL function whose statements are nested this deeply",
                );
            }
        };
        // libpg_query cannot look up most objects of a database, and gives this
        // error where PostgreSQL would look one up. It also gives a variable
        // declared with %TYPE or %ROWTYPE a scalar type, so it finds no field
        // of such a variable, where PostgreSQL finds the fields of the row
        // type. For COLLATE on a variable, PostgreSQL looks up the collation
        // before it checks that the type of the variable has collations.
        // libpg_query accepts any collation, and gives a type that it does not
        // know, such as a domain, the type record, which has no collation.
        if message.starts_with("Not implemented")
            || matches_format(&message, QUALIFIED_NAME_ERROR)
            || matches_format(&message, COLLATION_ERROR)
        {
            return ParseError::not_supported(
                "a PL/pgSQL function that needs a catalog lookup to compile",
            );
        }
        // libpg_query names an array type by its name in pg_type, such as
        // _record, where PostgreSQL's format_type_be writes record[]. The array
        // of record is the only array of a pseudo-type.
        let message = match message.strip_suffix(" has pseudo-type _record") {
            Some(variable) => format!("{variable} has pseudo-type record[]"),
            None => message,
        };
        if !check_function_bodies {
            return ParseError::sqlstate(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!(
                    "a PL/pgSQL function that does not compile is not supported when \
                     check_function_bodies is off: {message}"
                ),
            );
        }
        if COMPILE_ERRORS_WITH_TWO_SQLSTATES.contains(&message.as_str()) {
            return ParseError::not_supported(format!(
                "a PL/pgSQL function that gets this compile error is not supported: {message}"
            ));
        }
        known_error(COMPILE_ERRORS, &message)
            .or_else(|| grammar_error(body, &message))
            .unwrap_or_else(|| ParseError::sqlstate(SQLSTATE_SYNTAX_ERROR, message))
    }
}

/// The error of CREATE FUNCTION itself with the message `message`, and not
/// of the PL/pgSQL compiler.
fn definition_error(message: &str) -> Option<ParseError> {
    // The format of CREATE FUNCTION for a missing type has no quotes, so it
    // also matches the message of the compiler for a missing type in the
    // body, which has them. PostgreSQL gives that message only when it
    // compiles the body.
    if matches_format(message, BODY_TYPE_ERROR) {
        return None;
    }
    known_error(DEFINITION_ERRORS, message)
}

/// The messages of libpg_query for a body whose statements are nested too
/// deeply: the check of the stack depth in the walkers of the parse tree,
/// and the limit of the Protobuf output (pg_query_outfuncs_protobuf.c).
const NESTING_ERRORS: &[&str] = &[
    "stack depth limit exceeded",
    "parse tree is nested too deeply to serialize to protobuf",
];

/// The message of the PL/pgSQL compiler for a qualified name that is not a
/// variable, such as a field `r.a` of a variable `r` (pl_gram.y).
const QUALIFIED_NAME_ERROR: &str = "\"%s.%s\" is not a known variable";

/// The message of the PL/pgSQL compiler for COLLATE on a variable whose type
/// has no collation (pl_gram.y).
const COLLATION_ERROR: &str = "collations are not supported by type %s";

/// The message of the PL/pgSQL compiler for a missing type in the body
/// (parse_type.c). CREATE FUNCTION names a missing type of a parameter or of
/// the result without quotes (functioncmds.c).
const BODY_TYPE_ERROR: &str = "type \"%s\" does not exist";

/// The errors of CREATE FUNCTION of PostgreSQL 18 that libpg_query gives, by
/// the format of their message. PostgreSQL gives them also when
/// check_function_bodies is off. function_body gives the errors for a missing
/// body, two bodies and an inline body before libpg_query runs, so they are not
/// in the table. The copy of CREATE FUNCTION in libpg_query cannot look up a
/// type, so it refuses each VARIADIC parameter. Its errors for VARIADIC are not
/// in the table: tursopg refuses a VARIADIC parameter before it compiles the
/// function.
#[rustfmt::skip]
const DEFINITION_ERRORS: &[KnownError] = &[
    ("type %s does not exist", SQLSTATE_UNDEFINED_OBJECT, None),
    ("SQL function cannot accept shell type %s", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("SQL function cannot return shell type %s", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("type modifier cannot be specified for shell type \"%s\"", SQLSTATE_SYNTAX_ERROR, None),
    ("functions cannot accept set arguments", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("only input parameters can have default values", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("cannot use table references in parameter default value", SQLSTATE_INVALID_COLUMN_REFERENCE, None),
    ("input parameters after one with a default value must also have defaults", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("function result type must be %s because of OUT parameters", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("function result type must be specified", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
];

/// The messages of the PL/pgSQL compiler of PostgreSQL 18 that have two
/// SQLSTATEs. pl_gram.y gives datatype_mismatch for a loop over the rows of
/// EXECUTE, and syntax_error for a loop over the rows of a query.
const COMPILE_ERRORS_WITH_TWO_SQLSTATES: &[&str] =
    &["loop variable of loop over rows must be a record variable or list of scalar variables"];

/// The errors of the PL/pgSQL compiler of PostgreSQL 18 that do not have the
/// SQLSTATE syntax_error or that have a hint, by the format of their message.
/// [grammar_error] gives the errors of the core grammar and scanner, which
/// the compiler uses for the SQL statements and expressions of the body.
#[rustfmt::skip]
const COMPILE_ERRORS: &[KnownError] = &[
    ("PL/pgSQL functions cannot accept type %s", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("PL/pgSQL functions cannot return type %s", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    (
        "could not determine actual return type for polymorphic function \"%s\"",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        None,
    ),
    ("trigger functions can only be called as triggers", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("variable \"%s\" has pseudo-type %s", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("FETCH statement cannot return multiple rows", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    (
        "trigger functions cannot have declared arguments",
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
        Some("The arguments of the trigger can be accessed through TG_NARGS and TG_ARGV instead."),
    ),
    // CREATE FUNCTION gives this message for two input parameters with one
    // name, and tursopg checks that before libpg_query runs. The compiler
    // gives it for an input and an output parameter with one name, which
    // CREATE FUNCTION accepts (add_parameter_name in pl_comp.c).
    ("parameter name \"%s\" used more than once", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("event trigger functions cannot have declared arguments", SQLSTATE_INVALID_FUNCTION_DEFINITION, None),
    ("type \"%s\" is only a shell", SQLSTATE_UNDEFINED_OBJECT, None),
    ("could not find array type for data type %s", SQLSTATE_UNDEFINED_OBJECT, None),
    ("unrecognized exception condition \"%s\"", SQLSTATE_UNDEFINED_OBJECT, None),
    ("variable \"%s\" does not exist", SQLSTATE_UNDEFINED_OBJECT, None),
    (BODY_TYPE_ERROR, SQLSTATE_UNDEFINED_OBJECT, None),
    ("type %s is not composite", SQLSTATE_WRONG_OBJECT_TYPE, None),
    ("cursor variable must be a simple variable", SQLSTATE_DATATYPE_MISMATCH, None),
    ("variable \"%s\" must be of type cursor or refcursor", SQLSTATE_DATATYPE_MISMATCH, None),
    (
        "RETURN cannot have a parameter in function returning set",
        SQLSTATE_DATATYPE_MISMATCH,
        Some("Use RETURN NEXT or RETURN QUERY."),
    ),
    ("RETURN cannot have a parameter in function returning void", SQLSTATE_DATATYPE_MISMATCH, None),
    ("RETURN cannot have a parameter in function with OUT parameters", SQLSTATE_DATATYPE_MISMATCH, None),
    ("cannot use RETURN NEXT in a non-SETOF function", SQLSTATE_DATATYPE_MISMATCH, None),
    ("RETURN NEXT cannot have a parameter in function with OUT parameters", SQLSTATE_DATATYPE_MISMATCH, None),
    ("cannot use RETURN QUERY in a non-SETOF function", SQLSTATE_DATATYPE_MISMATCH, None),
    (
        "variable \"%s\" must have a default value, since it's declared NOT NULL",
        SQLSTATE_NULL_VALUE_NOT_ALLOWED,
        None,
    ),
    ("variable \"%s\" is declared CONSTANT", SQLSTATE_ERROR_IN_ASSIGNMENT, None),
    ("too many INTO variables specified", SQLSTATE_PROGRAM_LIMIT_EXCEEDED, None),
];

#[cfg(test)]
mod tests {
    use super::compile;
    use crate::sqlstate::{
        SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INVALID_ESCAPE_SEQUENCE,
        SQLSTATE_INVALID_FUNCTION_DEFINITION, SQLSTATE_SYNTAX_ERROR,
    };
    use crate::ParseError;

    /// The body of the CREATE FUNCTION statement `sql`, between its `$$`.
    fn body_of(sql: &str) -> &str {
        let start = sql.find("$$").expect("the body starts with $$") + 2;
        let end = sql.rfind("$$").expect("the body ends with $$");
        &sql[start..end]
    }

    /// The SQLSTATE and the hint of the error of the PL/pgSQL compiler for
    /// the CREATE FUNCTION statement `sql`.
    fn sqlstate_and_hint(sql: &str) -> (&'static str, Option<String>) {
        let error = match compile(sql) {
            Ok(Ok(_)) => panic!("the function compiles"),
            Ok(Err(error)) => error.into_parse_error(body_of(sql), true),
            Err(error) => error,
        };
        match error {
            ParseError::Sqlstate { sqlstate, hint, .. } => (sqlstate, hint),
            other => panic!("expected an error with a SQLSTATE, got {other:?}"),
        }
    }

    #[test]
    fn compile_error_has_the_hint_of_postgresql() {
        assert_eq!(
            sqlstate_and_hint(
                "CREATE FUNCTION f(int) RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN RETURN NEW; END $$"
            ),
            (
                SQLSTATE_INVALID_FUNCTION_DEFINITION,
                Some(
                    "The arguments of the trigger can be accessed through TG_NARGS and TG_ARGV \
                     instead."
                        .to_string()
                ),
            )
        );
        assert_eq!(
            sqlstate_and_hint(
                "CREATE FUNCTION f() RETURNS SETOF int LANGUAGE plpgsql \
                 AS $$ BEGIN RETURN 1; END $$"
            ),
            (
                SQLSTATE_DATATYPE_MISMATCH,
                Some("Use RETURN NEXT or RETURN QUERY.".to_string()),
            )
        );
        // An error of the core grammar for the SQL of the body.
        assert_eq!(
            sqlstate_and_hint(
                "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN PERFORM 1 LIMIT 1, 2; RETURN NULL; END $$"
            ),
            (
                SQLSTATE_SYNTAX_ERROR,
                Some("Use separate LIMIT and OFFSET clauses.".to_string()),
            )
        );
    }

    #[test]
    fn compile_error_tells_the_two_unicode_escape_errors_apart() {
        assert_eq!(
            sqlstate_and_hint(
                "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN PERFORM E'\\u00zz'; RETURN NULL; END $$"
            ),
            (
                SQLSTATE_INVALID_ESCAPE_SEQUENCE,
                Some(r"Unicode escapes must be \uXXXX or \UXXXXXXXX.".to_string()),
            )
        );
        assert_eq!(
            sqlstate_and_hint(
                "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN PERFORM U&'\\00zz'; RETURN NULL; END $$"
            ),
            (
                SQLSTATE_SYNTAX_ERROR,
                Some(r"Unicode escapes must be \XXXX or \+XXXXXX.".to_string()),
            )
        );
    }

    #[test]
    fn compile_error_without_a_hint_has_none() {
        assert_eq!(
            sqlstate_and_hint(
                "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN RETURN NEW END $$"
            ),
            (SQLSTATE_SYNTAX_ERROR, None)
        );
    }
}
