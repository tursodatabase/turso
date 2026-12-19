//! Trigger functions in PL/pgSQL.
//!
//! The PL/pgSQL compiler of PostgreSQL in libpg_query gives the parse tree of
//! a function (see `turso_pg_parser::plpgsql::compile`). This module decides
//! from the tree which bodies tursopg can run.
//!
//! tursopg runs a body that is one block of one or more `RETURN NEW`,
//! `RETURN OLD` and `RETURN NULL` statements, without variables and without
//! an EXCEPTION section. CREATE FUNCTION refuses the other bodies with
//! feature_not_supported.

use turso_core::{LimboError, Result};
use turso_pg_parser::pg_query;
use turso_pg_parser::pg_query::protobuf::node::Node;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_stmt::Node as Statement;
use turso_pg_parser::pg_query::protobuf::{PLpgSqlExpr, PLpgSqlFunction, PLpgSqlStmtReturn};

use crate::error::{not_supported, sql_parse_error};

/// Refuses the trigger function of the CREATE FUNCTION statement `sql` when
/// tursopg cannot run its body.
pub(crate) fn check_trigger_function(sql: &str) -> Result<()> {
    let function = turso_pg_parser::plpgsql::compile(sql).map_err(sql_parse_error)?;
    check_trigger_function_body(&function)
}

/// Refuses a trigger function whose body tursopg cannot run. The parser
/// checks the parts of the CREATE FUNCTION statement around the body.
fn check_trigger_function_body(function: &PLpgSqlFunction) -> Result<()> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    let block = function
        .action
        .as_ref()
        .ok_or_else(|| LimboError::InternalError("a PL/pgSQL function without a body".into()))?;
    if !block.initvarnos.is_empty() {
        return Err(not_supported("a DECLARE section"));
    }
    if block.exceptions.is_some() {
        return Err(not_supported("an EXCEPTION section"));
    }
    // PostgreSQL accepts a body without RETURN, and fails with 2F005 when
    // the function ends without RETURN. Each statement of a body that tursopg
    // runs is a RETURN, so only an empty body ends without one.
    if block.body.is_empty() {
        return Err(not_supported("a body without RETURN"));
    }
    for statement in &block.body {
        let statement = statement.node.as_ref().ok_or_else(|| {
            LimboError::InternalError("a PL/pgSQL statement without a kind".into())
        })?;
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
fn returns_new_old_or_null(function: &PLpgSqlFunction, stmt: &PLpgSqlStmtReturn) -> Result<bool> {
    match &stmt.expr {
        None => Ok(stmt.retvarno == function.new_varno || stmt.retvarno == function.old_varno),
        Some(expr) => is_null(expr),
    }
}

/// Whether the expression `expr` of a PL/pgSQL statement is the constant
/// NULL.
fn is_null(expr: &PLpgSqlExpr) -> Result<bool> {
    // The compiler checked the syntax of the expression, and gives the mode
    // that parses it as the target of a SELECT.
    let parsed = pg_query::parse(&expr.query, expr.parse_mode).map_err(|error| {
        LimboError::InternalError(format!(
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
    let Some(target) = turso_pg_parser::translator::single_target(select) else {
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
