//! Functions in PL/pgSQL.
//!
//! PostgreSQL compiles the body of a PL/pgSQL function when CREATE FUNCTION
//! runs. tursopg gives the statement to the PL/pgSQL compiler of PostgreSQL
//! that libpg_query contains, which gives the parse tree of the function.
//!
//! tursopg supports only trigger functions whose body returns NEW, OLD or
//! NULL. CREATE FUNCTION refuses the other statements of PL/pgSQL with
//! feature_not_supported.

use pg_query::protobuf::node::Node;
use pg_query::protobuf::p_lpg_sql_stmt::Node as Statement;
use pg_query::protobuf::{PLpgSqlExpr, PLpgSqlFunction, PLpgSqlStmtReturn, ResTarget, SelectStmt};

use crate::pg_query;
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

/// Refuses a trigger function whose body tursopg cannot run. tursopg runs
/// a body that is one block of `RETURN NEW`, `RETURN OLD` and `RETURN NULL`
/// statements, without variables and without an EXCEPTION section.
/// [`crate::create_function`] checks the parts of the CREATE FUNCTION
/// statement around the body.
pub(crate) fn check_trigger_function_body(function: &PLpgSqlFunction) -> Result<(), ParseError> {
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
                ));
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
