//! Trigger functions in PL/pgSQL.
//!
//! The PL/pgSQL compiler of PostgreSQL in libpg_query gives the parse tree of
//! a function (see `turso_pg_parser::plpgsql::compile`). This module decides
//! from the tree which bodies tursopg can run. It also writes the body of a
//! trigger that executes a trigger function into the [`TriggerBodyBuilder`]
//! of core, with the public methods of the builder.
//!
//! tursopg runs a body that is one block of one or more `RETURN NEW`,
//! `RETURN OLD` and `RETURN NULL` statements, without variables and without
//! an EXCEPTION section. CREATE FUNCTION refuses the other bodies with
//! feature_not_supported.

use turso_core::ast::{self, TriggerEvent, TriggerTime};
use turso_core::schema::{BTreeTable, Trigger};
use turso_core::trigger_body::TriggerBodyBuilder;
use turso_core::{LimboError, Result};
use turso_pg_parser::pg_query;
use turso_pg_parser::pg_query::protobuf::node::Node;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_stmt::Node as Statement;
use turso_pg_parser::pg_query::protobuf::{PLpgSqlExpr, PLpgSqlFunction, PLpgSqlStmtReturn};

use crate::error::{not_supported, sql_parse_error};

/// The row that a trigger function returns to the statement that fires its
/// trigger: the value of the first RETURN of the body, which ends the
/// function. This is the compiled form of a trigger function, which the
/// definition of the function keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReturnedRow {
    New,
    Old,
    Null,
}

/// Writes into `builder` the body of `trigger`, a trigger on `table` whose
/// function returns `returned`. The row that the function returns decides
/// what the statement does with the row, as in PostgreSQL. In PostgreSQL,
/// OLD is NULL in an INSERT trigger, and NEW is NULL in a DELETE trigger.
pub(crate) fn write_trigger_body(
    returned: ReturnedRow,
    trigger: &Trigger,
    table: &BTreeTable,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    // The value that an AFTER trigger returns does not change the row.
    assert!(
        trigger.time == TriggerTime::Before,
        "tursopg stores only BEFORE triggers in pg_trigger"
    );
    match (&trigger.event, returned) {
        (TriggerEvent::UpdateOf(_), _) => unreachable!("tursopg refuses UPDATE OF in a trigger"),
        // The statement writes or deletes the row.
        (TriggerEvent::Insert | TriggerEvent::Update, ReturnedRow::New)
        | (TriggerEvent::Delete, ReturnedRow::Old) => Ok(()),
        (TriggerEvent::Update, ReturnedRow::Old) => keep_old_row(trigger, table, builder),
        (TriggerEvent::Insert, ReturnedRow::Old)
        | (TriggerEvent::Delete, ReturnedRow::New)
        | (_, ReturnedRow::Null) => skip_row(builder),
    }
}

/// Makes the UPDATE write the OLD row, and count it, as when a BEFORE UPDATE
/// trigger of PostgreSQL returns OLD: the body sets each column of NEW to its
/// value in OLD. A later trigger reads these values in NEW. The body leaves
/// out a generated column, which the statement computes after the BEFORE
/// triggers.
fn keep_old_row(
    trigger: &Trigger,
    table: &BTreeTable,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    // FIXME(pg-rowid): A trigger cannot set the rowid alias column, which an
    // integer primary key is in tursopg. So when the UPDATE changes the key,
    // the row cannot keep its old key, and gets the new key with the old
    // values of the other columns. A way for the body to keep the row at its
    // old key, or knowledge of whether the statement sets the key, replaces
    // this refusal.
    if table.get_rowid_alias_column().is_some() {
        return Err(not_supported(format!(
            "RETURN OLD in BEFORE UPDATE trigger \"{}\" on a table with an integer primary key",
            trigger.name
        )));
    }
    for column in table
        .columns()
        .iter()
        .filter(|column| !column.is_generated())
    {
        let name = ast::Name::exact(column.name.clone());
        let old = ast::Expr::Qualified(ast::Name::exact_str("old"), name.clone());
        builder.append_new_row_assignment(&name, old)?;
    }
    Ok(())
}

/// Skips the row with `SELECT RAISE(IGNORE)`: the statement does not write
/// or delete the row, and the later triggers of the row do not run, as when
/// a BEFORE trigger of PostgreSQL returns NULL.
fn skip_row(builder: &mut TriggerBodyBuilder<'_>) -> Result<()> {
    let ignore = ast::Expr::raise(ast::ResolveType::Ignore, None);
    let select = ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![ast::ResultColumn::Expr(Box::new(ignore), None)],
                from: None,
                where_clause: None,
                group_by: None,
                window_clause: vec![],
            },
            compounds: vec![],
        },
        order_by: vec![],
        limit: None,
    };
    builder.append_statement(Box::new(ast::Stmt::Select(select)))
}

/// Compiles the trigger function of the CREATE FUNCTION statement `sql`:
/// gives the row that its body returns. Refuses a function whose body
/// tursopg cannot run. The parser checks the parts of the statement around
/// the body.
pub(crate) fn compile_trigger_function(sql: &str) -> Result<ReturnedRow> {
    let function = turso_pg_parser::plpgsql::compile(sql).map_err(sql_parse_error)?;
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
    let mut returned = None;
    for statement in &block.body {
        let statement = statement.node.as_ref().ok_or_else(|| {
            LimboError::InternalError("a PL/pgSQL statement without a kind".into())
        })?;
        let row = match statement {
            Statement::StmtReturn(stmt) => row_of_return(&function, stmt)?
                .ok_or_else(|| not_supported("a RETURN of a value other than NEW, OLD or NULL"))?,
            other => return Err(not_supported(statement_name(other))),
        };
        // The first RETURN ends the function.
        returned.get_or_insert(row);
    }
    // PostgreSQL accepts a body without RETURN, and fails with 2F005 when
    // the function ends without RETURN. Each statement of a body that tursopg
    // runs is a RETURN, so only an empty body ends without one.
    returned.ok_or_else(|| not_supported("a body without RETURN"))
}

/// The row that `stmt` returns, None for a RETURN of another value. The
/// compiler gives the number of the variable for a RETURN of a row variable,
/// and the text of the expression for a RETURN of any other value.
fn row_of_return(
    function: &PLpgSqlFunction,
    stmt: &PLpgSqlStmtReturn,
) -> Result<Option<ReturnedRow>> {
    Ok(match &stmt.expr {
        None if stmt.retvarno == function.new_varno => Some(ReturnedRow::New),
        None if stmt.retvarno == function.old_varno => Some(ReturnedRow::Old),
        None => None,
        Some(expr) => is_null(expr)?.then_some(ReturnedRow::Null),
    })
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
