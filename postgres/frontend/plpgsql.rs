//! Trigger functions in PL/pgSQL.
//!
//! The PL/pgSQL compiler of PostgreSQL in libpg_query gives the parse tree of
//! a function, which the parser keeps in `FunctionBody::Plpgsql`. This module
//! decides from the tree which bodies tursopg can run. It also writes the body
//! of a trigger that executes a trigger function into the [`TriggerBodyBuilder`]
//! of core, with the public methods of the builder.
//!
//! tursopg runs a body that is one block of assignments to columns of NEW,
//! such as `NEW.b := NEW.a * 10`, of IF, CASE and RAISE EXCEPTION statements,
//! and of `RETURN NEW`, `RETURN OLD` and `RETURN NULL` statements, without
//! variables and without an EXCEPTION section. CREATE FUNCTION refuses the
//! other bodies with feature_not_supported.

use serde_json::Value;
use turso_core::ast::{self, TriggerEvent, TriggerTime};
use turso_core::schema::{BTreeTable, Column, Trigger};
use turso_core::trigger_body::{is_row_qualifier, TriggerBodyBuilder};
use turso_core::{DialectError, DialectErrorTemplate, LimboError, Register, Result};
use turso_pg_parser::errcodes::{
    ERRCODE_CASE_NOT_FOUND, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_NULL_VALUE_NOT_ALLOWED,
    ERRCODE_RAISE_EXCEPTION, ERRCODE_S_R_E_FUNCTION_EXECUTED_NO_RETURN_STATEMENT,
    ERRCODE_UNDEFINED_COLUMN,
};
use turso_pg_parser::pg_query::protobuf::node::Node;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_datum::Node as Datum;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_stmt::Node as StatementNode;
use turso_pg_parser::pg_query::protobuf::{
    Node as Tree, PLpgSqlCaseWhen, PLpgSqlExpr, PLpgSqlFunction, PLpgSqlPromiseType,
    PLpgSqlRaiseOptionType, PLpgSqlStmt, PLpgSqlStmtAssign, PLpgSqlStmtCase, PLpgSqlStmtIf,
    PLpgSqlStmtRaise, PLpgSqlStmtReturn,
};
use turso_pg_parser::translator::{is_system_column, FunctionVolatility};
use turso_pg_parser::SqlState;

use crate::error::{not_supported, sql_parse_error, sqlstate_error, PgError};
use crate::functions::datum;
use expression::Expression;

/// A trigger function in the form that tursopg runs: the statements of its
/// body. This is the compiled form of a trigger function, which the
/// definition of the function keeps.
#[derive(Debug, Clone)]
pub(crate) struct TriggerFunction {
    body: Vec<Statement>,
}

/// A statement of a trigger function that tursopg runs.
#[derive(Debug, Clone)]
enum Statement {
    Assign(Assignment),
    /// A RETURN, which ends the function with a row.
    Return(ReturnedRow),
    If(If),
    Case(Case),
    /// A RAISE EXCEPTION, which ends the function with an error.
    Raise(Raise),
    /// The end of a CASE without ELSE when no WHEN part matches, which ends
    /// the function with the error 20000.
    CaseNotFound,
}

impl Statement {
    /// Whether the function ends at this statement on each path through it,
    /// so that no statement after it runs.
    fn ends(&self) -> bool {
        match self {
            Self::Assign(_) => false,
            Self::Return(_) | Self::Raise(_) | Self::CaseNotFound => true,
            Self::If(stmt) => {
                stmt.branches.iter().all(|(_, body)| ends(body)) && ends(&stmt.otherwise)
            }
            Self::Case(stmt) => {
                stmt.branches.iter().all(|(_, body)| ends(body)) && ends(&stmt.otherwise)
            }
        }
    }
}

/// Whether the function ends at the end of `statements`, the statements of
/// a list that run. A list that ends keeps no statement after the one that
/// ends it.
fn ends(statements: &[Statement]) -> bool {
    statements.last().is_some_and(Statement::ends)
}

/// The row that a RETURN of a trigger function returns to the statement that
/// fires its trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReturnedRow {
    New,
    Old,
    Null,
}

/// An assignment `NEW.column := value` in the body of a trigger function.
#[derive(Debug, Clone)]
struct Assignment {
    /// The field of NEW that the assignment sets. It names a column of the
    /// table of the trigger.
    column: String,
    value: Expression,
}

/// An IF statement, with its ELSIF and ELSE parts.
#[derive(Debug, Clone)]
struct If {
    /// The condition and the statements of IF, then those of each ELSIF.
    branches: Vec<(Expression, Vec<Statement>)>,
    /// The statements of ELSE. An IF without ELSE has none.
    otherwise: Vec<Statement>,
}

/// A simple CASE statement, as `CASE x WHEN 1, 2 THEN ... END CASE`: the
/// statements of the first WHEN part with a value equal to the selector x
/// run. A searched CASE, as `CASE WHEN x > 1 THEN ...`, is an [If].
#[derive(Debug, Clone)]
struct Case {
    /// The name of the variable that holds the selector, which the PL/pgSQL
    /// compiler gives.
    variable: String,
    selector: Expression,
    /// The values and the statements of each WHEN part.
    branches: Vec<(WhenValues<Expression>, Vec<Statement>)>,
    /// The statements of ELSE. Without ELSE, a [Statement::CaseNotFound].
    otherwise: Vec<Statement>,
}

/// The values of a WHEN part of a simple CASE, as expressions of type `E`.
#[derive(Debug, Clone)]
enum WhenValues<E> {
    /// A list of values, as in `WHEN 1, 2`.
    List(Vec<E>),
    /// One query in parentheses, as in `WHEN (SELECT a FROM t)`, whose rows
    /// are the values. The expression is the query as a subquery. Boxed,
    /// because an expression is large.
    Query(Box<E>),
}

/// A RAISE EXCEPTION statement.
#[derive(Debug, Clone)]
struct Raise {
    error: RaisedError,
    /// The values that the error reports, in the order in which PL/pgSQL
    /// computes them: the parameters of the format, then the options of
    /// USING.
    values: Vec<Expression>,
}

/// The error of a RAISE EXCEPTION, with the texts that the RAISE gives.
#[derive(Debug, Clone, Default)]
struct RaisedError {
    message: Option<Vec<TextPart>>,
    detail: Option<Vec<TextPart>>,
    hint: Option<Vec<TextPart>>,
    code: Option<Vec<TextPart>>,
    /// The number of parameters of the format. The values of the options of
    /// USING come after them in [Raise::values].
    parameter_count: usize,
}

/// A part of a text of a [RaisedError].
#[derive(Debug, Clone)]
enum TextPart {
    /// A text of the format, or the SQLSTATE of the condition.
    Fixed(String),
    /// The value at this index of [Raise::values].
    Value(usize),
}

/// The value of each TG_ variable of a trigger: what the trigger, its table
/// and its arguments are when tursopg prepares the statement that fires the
/// trigger.
pub(crate) struct TriggerValues<'a> {
    pub(crate) trigger: &'a Trigger,
    /// The arguments that the trigger gives the function, `tgargs`.
    pub(crate) arguments: &'a [String],
    pub(crate) table_oid: i64,
    /// The name of the table in its schema.
    pub(crate) table_name: &'a str,
    pub(crate) schema_name: &'a str,
}

/// A field of the NEW or the OLD row of a trigger function, such as `NEW.a`.
#[derive(Debug, Clone)]
struct RowField {
    row: Row,
    field: String,
    /// Whether the PL/pgSQL compiler made a datum for the field. It makes
    /// none for a field whose name is a reserved word of PL/pgSQL, such as
    /// `NEW.to`, unless the function also writes the name in quotes.
    /// PostgreSQL then does not find the field.
    has_datum: bool,
}

/// The NEW or the OLD row of a trigger function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    New,
    Old,
}

impl Row {
    /// The name of the variable of the row, as PostgreSQL writes it in an
    /// error message.
    fn name(self) -> &'static str {
        match self {
            Self::New => "new",
            Self::Old => "old",
        }
    }
}

/// Writes into `builder` the body of the trigger of `values`, whose function
/// is `function`, with the volatility `volatility`. In PostgreSQL, OLD is
/// NULL in an INSERT trigger, and NEW is NULL in a DELETE trigger.
pub(crate) fn write_trigger_body(
    function: &TriggerFunction,
    volatility: FunctionVolatility,
    values: &TriggerValues<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    // The value that an AFTER trigger returns does not change the row.
    assert!(
        values.trigger.time == TriggerTime::Before,
        "tursopg stores only BEFORE triggers in pg_trigger"
    );
    // The value of TG_LEVEL is ROW (see Expression::checked).
    assert!(
        values.trigger.for_each_row(),
        "tursopg stores only triggers for each row in pg_trigger"
    );
    write_statements(&function.body, volatility, values, builder)?;
    // PostgreSQL accepts a body that can get to its end without RETURN, and
    // fails when a row gets there.
    if !ends(&function.body) {
        let error = PgError {
            code: ERRCODE_S_R_E_FUNCTION_EXECUTED_NO_RETURN_STATEMENT,
            message: "control reached end of trigger procedure without RETURN".to_string(),
            detail: None,
            hint: None,
        };
        builder.append_error(error, Vec::new())?;
    }
    Ok(())
}

/// Writes `statements`, a list of statements of the body of the trigger of
/// `values`, whose function has the volatility `volatility`, into `builder`.
fn write_statements(
    statements: &[Statement],
    volatility: FunctionVolatility,
    values: &TriggerValues<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    for statement in statements {
        match statement {
            Statement::Assign(assignment) => {
                write_assignment(assignment, volatility, values, builder)?
            }
            Statement::Return(row) => write_return(*row, values.trigger, builder)?,
            Statement::If(stmt) => {
                // The conditions of all branches are checked first, because
                // the builder computes them only after this check.
                let conditions = stmt
                    .branches
                    .iter()
                    .map(|(condition, _)| condition.checked(volatility, values, builder.table()))
                    .collect::<Result<Vec<_>>>()?;
                builder.append_if(
                    conditions
                        .into_iter()
                        .zip(&stmt.branches)
                        .map(|(condition, (_, body))| {
                            let write = |builder: &mut TriggerBodyBuilder<'_>| {
                                write_statements(body, volatility, values, builder)
                            };
                            (condition, write)
                        }),
                    |builder| write_statements(&stmt.otherwise, volatility, values, builder),
                )?;
            }
            Statement::Case(case) => write_case(case, volatility, values, builder)?,
            Statement::Raise(raise) => write_raise(raise, volatility, values, builder)?,
            Statement::CaseNotFound => {
                let error = PgError {
                    code: ERRCODE_CASE_NOT_FOUND,
                    message: "case not found".to_string(),
                    detail: None,
                    hint: Some("CASE statement is missing ELSE part.".to_string()),
                };
                builder.append_error(error, Vec::new())?
            }
        }
    }
    Ok(())
}

/// Writes `case` into `builder`, the body of the trigger of `values`, whose
/// function has the volatility `volatility`. As PostgreSQL does, the body
/// computes the selector one time, into a variable of the type of its value,
/// and tests each WHEN part as `variable IN (values)`.
fn write_case(
    case: &Case,
    volatility: FunctionVolatility,
    values: &TriggerValues<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let table = builder.table();
    let checked = |expression: &Expression| expression.checked(volatility, values, table);
    // The builder computes the conditions only after these checks, so the
    // expressions of all WHEN parts are checked first.
    let selector = checked(&case.selector)?;
    let branches = case
        .branches
        .iter()
        .map(|(when_values, body)| {
            let when_values = match when_values {
                WhenValues::List(list) => {
                    WhenValues::List(list.iter().map(checked).collect::<Result<Vec<_>>>()?)
                }
                WhenValues::Query(query) => WhenValues::Query(Box::new(checked(query)?)),
            };
            Ok((when_values, body))
        })
        .collect::<Result<Vec<_>>>()?;
    let ty = builder
        .value_type(selector.clone())?
        .expect("the PostgreSQL frontend types each value");
    let variable = builder.declare_variable(&case.variable, ty);
    builder.append_variable_assignment(variable, selector)?;
    let branches = branches
        .into_iter()
        .map(|(when_values, body)| {
            let lhs = Box::new(builder.variable(variable));
            let condition = match when_values {
                WhenValues::List(list) => ast::Expr::InList {
                    lhs,
                    not: false,
                    rhs: list.into_iter().map(Box::new).collect(),
                },
                WhenValues::Query(query) => {
                    let ast::Expr::Subquery(query) = *query else {
                        unreachable!("the values of a WHEN part are a subquery, not {query}")
                    };
                    ast::Expr::InSelect {
                        lhs,
                        not: false,
                        rhs: query,
                    }
                }
            };
            (condition, body)
        })
        .collect::<Vec<_>>();
    builder.append_if(
        branches.into_iter().map(|(condition, body)| {
            let write = |builder: &mut TriggerBodyBuilder<'_>| {
                write_statements(body, volatility, values, builder)
            };
            (condition, write)
        }),
        |builder| write_statements(&case.otherwise, volatility, values, builder),
    )
}

/// Writes a RETURN of `row` into `builder`, the body of `trigger`. The row
/// decides what the statement does with the row of the trigger, as in
/// PostgreSQL.
fn write_return(
    row: ReturnedRow,
    trigger: &Trigger,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    match (&trigger.event, row) {
        (TriggerEvent::UpdateOf(_), _) => {
            unreachable!("a trigger of pg_trigger has the columns of UPDATE OF in tgattr")
        }
        // The statement writes or deletes the row.
        (TriggerEvent::Insert | TriggerEvent::Update, ReturnedRow::New)
        | (TriggerEvent::Delete, ReturnedRow::Old) => builder.append_return(),
        (TriggerEvent::Update, ReturnedRow::Old) => {
            keep_old_row(builder)?;
            builder.append_return();
        }
        // The statement does not write or delete the row, and the later
        // triggers of the row do not run, as when a BEFORE trigger of
        // PostgreSQL returns NULL.
        // FIXME(pg-ri-triggers): When the statement is the action of a
        // foreign key, PostgreSQL does not check the key after the action,
        // and keeps the child row without its parent. Core checks the key
        // then, and the statement fails with 23503. Actions that run as
        // triggers, as RI_FKey_cascade_del does, replace this.
        (TriggerEvent::Insert, ReturnedRow::Old)
        | (TriggerEvent::Delete, ReturnedRow::New)
        | (_, ReturnedRow::Null) => builder.append_skip_row(),
    }
    Ok(())
}

/// Writes `assignment` into `builder`, the body of the trigger of `values`,
/// whose function has the volatility `volatility`.
fn write_assignment(
    assignment: &Assignment,
    volatility: FunctionVolatility,
    values: &TriggerValues<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let trigger = values.trigger;
    let table = builder.table();
    // PostgreSQL reads the target before the value.
    let column = field_of(table, Row::New, &assignment.column)?;
    let value = assignment.value.checked(volatility, values, table)?;
    // In PostgreSQL, NEW is a NULL row in a DELETE trigger, and an
    // assignment to a field makes it a row that is not NULL. The body of a
    // DELETE trigger in core has no NEW row.
    if trigger.event == TriggerEvent::Delete {
        return Err(not_supported(format!(
            "an assignment to NEW in BEFORE DELETE trigger \"{}\"",
            trigger.name
        )));
    }
    builder.append_new_row_assignment(&ast::Name::exact(column.name.clone()), value)
}

/// Writes `raise` into `builder`, the body of the trigger of `values`, whose
/// function has the volatility `volatility`.
fn write_raise(
    raise: &Raise,
    volatility: FunctionVolatility,
    values: &TriggerValues<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let expressions = raise
        .values
        .iter()
        .map(|value| value.checked(volatility, values, builder.table()))
        .collect::<Result<_>>()?;
    builder.append_error(raise.error.clone(), expressions)
}

impl DialectErrorTemplate for RaisedError {
    /// The error as PostgreSQL makes it. The code is P0001 when the RAISE
    /// gives none or gives 00000. Without a message, the message is the code
    /// as the RAISE gives it, or P0001. A parameter that is NULL writes
    /// `<NULL>`.
    ///
    /// PostgreSQL checks each option before it computes the next one. This
    /// function checks them after the body computed them all. So a RAISE with
    /// two mistakes, such as a NULL option before an option that divides by
    /// zero, can fail with the other error.
    fn fill(&self, values: &[Register]) -> DialectError {
        let refused = |code, message: &str| -> DialectError {
            PgError {
                code,
                message: message.to_string(),
                detail: None,
                hint: None,
            }
            .into()
        };
        let (_, options) = values.split_at(self.parameter_count);
        if options
            .iter()
            .any(|option| matches!(option.get_value(), turso_core::Value::Null))
        {
            return refused(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "RAISE statement option cannot be null",
            );
        }
        let text = |parts: &Option<Vec<TextPart>>| {
            let parts = parts.as_ref()?.iter().map(|part| match part {
                TextPart::Fixed(text) => text.as_str(),
                TextPart::Value(index) => match values[*index].get_value() {
                    turso_core::Value::Null => "<NULL>",
                    value => datum::get_text(value),
                },
            });
            Some(parts.collect::<String>())
        };
        let code_text = text(&self.code);
        let code = match code_text.as_deref().map(SqlState::parse) {
            // PostgreSQL's exec_stmt_raise reads the code 00000,
            // successful completion, as no code.
            None => ERRCODE_RAISE_EXCEPTION,
            Some(Ok(code)) if code == "00000" => ERRCODE_RAISE_EXCEPTION,
            Some(Ok(code)) => code,
            // PostgreSQL also takes the name of a condition, such as
            // `unique_violation`, and fails with 42704 for a name that it
            // does not know. tursopg does not have the names of the
            // conditions.
            Some(Err(_)) => {
                return refused(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    "the option ERRCODE of RAISE with the name of a condition in a PL/pgSQL \
                     function is not supported",
                )
            }
        };
        let message = text(&self.message)
            .or(code_text)
            .unwrap_or_else(|| code.to_string());
        PgError {
            code,
            message,
            detail: text(&self.detail),
            hint: text(&self.hint),
        }
        .into()
    }
}

/// The column of `table` that the field `field` of `row` is. Fails with the
/// error of PostgreSQL for a field that the row does not have.
fn field_of<'a>(table: &'a BTreeTable, row: Row, field: &str) -> Result<&'a Column> {
    let (_, column) = table
        .get_column(field)
        .ok_or_else(|| no_field(row, field))?;
    Ok(column)
}

/// The error of PostgreSQL for a field `field` that `row` does not have.
fn no_field(row: Row, field: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_UNDEFINED_COLUMN,
        format!("record \"{}\" has no field \"{field}\"", row.name()),
        None,
    )
}

/// Makes the UPDATE write the OLD row, and count it, as when a BEFORE UPDATE
/// trigger of PostgreSQL returns OLD: the body sets each column of NEW to its
/// value in OLD, also the key, so the row keeps its old key. A later trigger
/// reads these values in NEW. The body leaves out a generated column, which
/// the statement computes after the BEFORE triggers.
fn keep_old_row(builder: &mut TriggerBodyBuilder<'_>) -> Result<()> {
    let table = builder.table();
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

/// Compiles the trigger function whose tree of the PL/pgSQL compiler is
/// `function`. Refuses a function whose body tursopg cannot run. The parser
/// checks the parts of the CREATE FUNCTION statement around the body.
pub(crate) fn compile_trigger_function(function: &PLpgSqlFunction) -> Result<TriggerFunction> {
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
    let body = compile_statements(function, &block.body)?;
    Ok(TriggerFunction { body })
}

/// Compiles `statements`, a list of statements of `function`. Leaves out
/// the statements after a statement that ends the function, which do not
/// run, but refuses them as the statements that run.
fn compile_statements(
    function: &PLpgSqlFunction,
    statements: &[PLpgSqlStmt],
) -> Result<Vec<Statement>> {
    let mut compiled: Vec<Statement> = Vec::with_capacity(statements.len());
    for statement in statements {
        let statement = compile_statement(function, statement)?;
        if !ends(&compiled) {
            compiled.push(statement);
        }
    }
    Ok(compiled)
}

/// Compiles `statement`, a statement of `function`.
fn compile_statement(function: &PLpgSqlFunction, statement: &PLpgSqlStmt) -> Result<Statement> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    let statement = statement
        .node
        .as_ref()
        .ok_or_else(|| LimboError::InternalError("a PL/pgSQL statement without a kind".into()))?;
    Ok(match statement {
        StatementNode::StmtReturn(stmt) => {
            let row = row_of_return(function, stmt)?
                .ok_or_else(|| not_supported("a RETURN of a value other than NEW, OLD or NULL"))?;
            Statement::Return(row)
        }
        StatementNode::StmtAssign(stmt) => Statement::Assign(compile_assignment(function, stmt)?),
        StatementNode::StmtIf(stmt) => Statement::If(compile_if(function, stmt)?),
        StatementNode::StmtCase(stmt) => compile_case(function, stmt)?,
        StatementNode::StmtRaise(stmt) => Statement::Raise(compile_raise(function, stmt)?),
        other => return Err(not_supported(statement_name(other))),
    })
}

/// Compiles the assignment `stmt` of `function`. Refuses an assignment that
/// sets something other than a column of NEW, and an assignment whose value
/// tursopg cannot read (see [compile_expression]).
fn compile_assignment(function: &PLpgSqlFunction, stmt: &PLpgSqlStmtAssign) -> Result<Assignment> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    let expr = stmt
        .expr
        .as_ref()
        .ok_or_else(|| LimboError::InternalError("a PL/pgSQL assignment without a value".into()))?;
    let assignment = turso_pg_parser::plpgsql::assignment(expr).map_err(sql_parse_error)?;
    // The compiler gives the variable or the field that the assignment sets.
    // For a field whose name is a keyword, such as `NEW.by`, it gives the row,
    // and the name of the field comes first after it.
    let target = usize::try_from(stmt.varno)
        .ok()
        .and_then(|varno| function.datums.get(varno))
        .and_then(|datum| datum.node.as_ref());
    let (row, column, rest) = match target {
        Some(Datum::Recfield(field)) => (
            field.recparentno,
            &field.fieldname,
            assignment.indirection.as_slice(),
        ),
        Some(Datum::Rec(row)) => match assignment.indirection.split_first() {
            Some((
                Tree {
                    node: Some(Node::String(name)),
                },
                rest,
            )) => (row.dno, &name.sval, rest),
            _ => {
                return Err(not_supported(&format!(
                    "an assignment to the whole row {}",
                    row.refname.to_uppercase()
                )))
            }
        },
        Some(Datum::Var(_) | Datum::Row(_)) => {
            return Err(not_supported("an assignment to a variable"))
        }
        None => {
            return Err(LimboError::InternalError(
                "an assignment to a variable that the function does not have".into(),
            ))
        }
    };
    if row != function.new_varno {
        assert_eq!(
            row, function.old_varno,
            "a trigger function without DECLARE has only the rows NEW and OLD"
        );
        return Err(not_supported("an assignment to a field of OLD"));
    }
    match rest.first().and_then(|node| node.node.as_ref()) {
        None => {}
        Some(Node::AIndices(_)) => {
            return Err(not_supported("an assignment to an element of an array"))
        }
        Some(_) => return Err(not_supported("an assignment to a field of a field")),
    }
    // PostgreSQL refuses it with 0A000 when the assignment runs.
    if is_system_column(column) {
        return Err(not_supported(&format!(
            "an assignment to the system column {column}"
        )));
    }
    let Some((tree, value)) = assignment.value else {
        return Err(not_supported(
            "an assignment whose value is a query with FROM or another clause",
        ));
    };
    Ok(Assignment {
        column: column.clone(),
        value: compile_expression(function, &tree, value)?,
    })
}

/// Compiles the IF statement `stmt` of `function`, with its ELSIF and ELSE
/// parts.
fn compile_if(function: &PLpgSqlFunction, stmt: &PLpgSqlStmtIf) -> Result<If> {
    let condition = |expr: Option<&PLpgSqlExpr>| {
        let expr =
            expr.ok_or_else(|| LimboError::InternalError("an IF without a condition".into()))?;
        compile_value(function, expr, "a condition")
    };
    let mut branches = Vec::with_capacity(1 + stmt.elsif_list.len());
    branches.push((
        condition(stmt.cond.as_ref())?,
        compile_statements(function, &stmt.then_body)?,
    ));
    for elsif in &stmt.elsif_list {
        branches.push((
            condition(elsif.cond.as_ref())?,
            compile_statements(function, &elsif.stmts)?,
        ));
    }
    Ok(If {
        branches,
        otherwise: compile_statements(function, &stmt.else_body)?,
    })
}

/// Compiles the CASE statement `stmt` of `function`, with its WHEN parts and
/// its ELSE part. A searched CASE is an IF whose ELSE part fails with 20000
/// when the CASE has no ELSE.
fn compile_case(function: &PLpgSqlFunction, stmt: &PLpgSqlStmtCase) -> Result<Statement> {
    fn expr_of(when: &PLpgSqlCaseWhen) -> Result<&PLpgSqlExpr> {
        when.expr
            .as_ref()
            .ok_or_else(|| LimboError::InternalError("a WHEN without an expression".into()))
    }
    let selector = stmt
        .t_expr
        .as_ref()
        .map(|selector| compile_value(function, selector, "the selector of CASE"))
        .transpose()?;
    let mut conditions = Vec::new();
    let mut lists = Vec::new();
    for when in &stmt.case_when_list {
        let expr = expr_of(when)?;
        match selector {
            None => {
                let condition = compile_value(function, expr, "a condition")?;
                conditions.push((condition, compile_statements(function, &when.stmts)?));
            }
            Some(_) => {
                let when_values = compile_when_values(function, expr)?;
                lists.push((when_values, compile_statements(function, &when.stmts)?));
            }
        }
    }
    let otherwise = if stmt.have_else {
        compile_statements(function, &stmt.else_stmts)?
    } else {
        vec![Statement::CaseNotFound]
    };
    let Some(selector) = selector else {
        return Ok(Statement::If(If {
            branches: conditions,
            otherwise,
        }));
    };
    let variable = usize::try_from(stmt.t_varno)
        .ok()
        .and_then(|varno| function.datums.get(varno))
        .and_then(|datum| datum.node.as_ref());
    let Some(Datum::Var(variable)) = variable else {
        unreachable!("the PL/pgSQL compiler gives a simple CASE a variable for its selector")
    };
    Ok(Statement::Case(Case {
        variable: variable.refname.clone(),
        selector,
        branches: lists,
        otherwise,
    }))
}

/// Compiles the values of `expr`, the expression of a WHEN part of a simple
/// CASE of `function`. The PL/pgSQL compiler writes the values `1, 2` as
/// `"__Case__Variable_N__" IN (1, 2)`, where the variable holds the selector,
/// and one query in parentheses as `"__Case__Variable_N__" IN (SELECT ...)`.
fn compile_when_values(
    function: &PLpgSqlFunction,
    expr: &PLpgSqlExpr,
) -> Result<WhenValues<Expression>> {
    let value = turso_pg_parser::plpgsql::value(expr).map_err(sql_parse_error)?;
    match value {
        Some((
            Tree {
                node: Some(Node::AExpr(test)),
            },
            ast::Expr::InList { rhs: values, .. },
        )) => {
            let Some(Node::List(trees)) = test.rexpr.and_then(|list| list.node) else {
                unreachable!("an IN list has a list of values")
            };
            let values = trees
                .items
                .iter()
                .zip(values)
                .map(|(tree, value)| compile_expression(function, tree, *value))
                .collect::<Result<_>>()?;
            Ok(WhenValues::List(values))
        }
        Some((
            Tree {
                node: Some(Node::SubLink(mut link)),
            },
            ast::Expr::InSelect { rhs: query, .. },
        )) => {
            // The variable of the selector is not a part of the values.
            link.testexpr = None;
            let tree = Tree {
                node: Some(Node::SubLink(link)),
            };
            let query = compile_expression(function, &tree, ast::Expr::Subquery(query))?;
            Ok(WhenValues::Query(Box::new(query)))
        }
        _ => unreachable!("the PL/pgSQL compiler writes the values of WHEN in an IN test"),
    }
}

/// The level of RAISE EXCEPTION: ERROR in elog.h of PostgreSQL.
const RAISE_EXCEPTION_LEVEL: i32 = 21;

/// Compiles the RAISE statement `stmt` of `function`. Refuses the levels
/// other than EXCEPTION, the RAISE of the name of a condition, the options
/// of USING other than MESSAGE, DETAIL, HINT and ERRCODE, and an option
/// that is given two times. PostgreSQL refuses an option that is given two
/// times when the RAISE runs.
fn compile_raise(function: &PLpgSqlFunction, stmt: &PLpgSqlStmtRaise) -> Result<Raise> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    // The server of tursopg cannot send the notice of a lower level.
    if stmt.elog_level != RAISE_EXCEPTION_LEVEL {
        return Err(not_supported(&format!(
            "RAISE {}",
            level_name(stmt.elog_level)
        )));
    }
    // libpg_query gives the same tree for the format '' without USING,
    // which gives an empty message, and for a bare RAISE, which raises
    // again the error that an EXCEPTION section caught.
    if stmt.condname.is_empty() && stmt.message.is_empty() && stmt.options.is_empty() {
        return Err(not_supported(
            "a RAISE without a message or with an empty message",
        ));
    }
    let mut error = RaisedError::default();
    let mut values = Vec::with_capacity(stmt.params.len() + stmt.options.len());
    // A condition, as in `RAISE SQLSTATE '22012'` or `RAISE
    // unique_violation`, gives the code of the error. The compiler refuses
    // a name that is not a condition, and a name of a condition is in
    // lowercase, so a condition that is a SQLSTATE comes from `RAISE
    // SQLSTATE`. tursopg does not have the names of the conditions.
    if !stmt.condname.is_empty() {
        if SqlState::parse(&stmt.condname).is_err() {
            return Err(not_supported("RAISE of the name of a condition"));
        }
        error.code = Some(vec![TextPart::Fixed(stmt.condname.clone())]);
    }
    // libpg_query gives the same empty message for a RAISE without a format,
    // such as `RAISE EXCEPTION USING MESSAGE = 'm'`, and for the format ''.
    // The parser refuses the format '' before USING (see the FIXME of
    // refuse_empty_format_before_using), so an empty message here with
    // options is no format.
    if !stmt.message.is_empty() {
        error.message = Some(message_parts(function, stmt, &mut values)?);
        error.parameter_count = values.len();
    }
    for option in &stmt.options {
        let option_type = option.opt_type();
        let name = option_type
            .as_str_name()
            .trim_start_matches("PLPGSQL_RAISEOPTION_");
        let text = match option_type {
            PLpgSqlRaiseOptionType::PlpgsqlRaiseoptionMessage => &mut error.message,
            PLpgSqlRaiseOptionType::PlpgsqlRaiseoptionDetail => &mut error.detail,
            PLpgSqlRaiseOptionType::PlpgsqlRaiseoptionHint => &mut error.hint,
            PLpgSqlRaiseOptionType::PlpgsqlRaiseoptionErrcode => &mut error.code,
            // PgError has no fields for the names that the other options give.
            _ => return Err(not_supported(&format!("RAISE with the option {name}"))),
        };
        if text.is_some() {
            return Err(not_supported(&format!(
                "a RAISE that gives {name} two times"
            )));
        }
        let expr = option
            .expr
            .as_ref()
            .expect("the PL/pgSQL compiler checks that an option of RAISE has a value");
        *text = Some(vec![TextPart::Value(values.len())]);
        values.push(compile_value(function, expr, "an option of RAISE")?);
    }
    Ok(Raise { error, values })
}

/// The name of `level`, a level of RAISE other than EXCEPTION.
fn level_name(level: i32) -> &'static str {
    // The levels of elog.h that the PL/pgSQL compiler gives a RAISE.
    match level {
        14 => "DEBUG",
        15 => "LOG",
        17 => "INFO",
        18 => "NOTICE",
        19 => "WARNING",
        _ => unreachable!("the PL/pgSQL compiler gives a RAISE no level {level}"),
    }
}

/// The parts of the message of the RAISE `stmt` of `function`: the texts of
/// its format, with the next parameter in the place of each `%`, and one `%`
/// for each `%%`. The text of a parameter is not read as a format. Adds the
/// parameters to `values`.
fn message_parts(
    function: &PLpgSqlFunction,
    stmt: &PLpgSqlStmtRaise,
    values: &mut Vec<Expression>,
) -> Result<Vec<TextPart>> {
    let mut parameters = stmt.params.iter();
    let mut parts = Vec::with_capacity(2 * stmt.params.len() + 1);
    let mut text = String::new();
    let mut chars = stmt.message.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' || chars.next_if_eq(&'%').is_some() {
            text.push(c);
            continue;
        }
        let parameter = parameters
            .next()
            .expect("the PL/pgSQL compiler checks that a RAISE has a parameter for each %");
        if !text.is_empty() {
            parts.push(TextPart::Fixed(std::mem::take(&mut text)));
        }
        parts.push(TextPart::Value(values.len()));
        values.push(compile_value(function, parameter, "a parameter of RAISE")?);
    }
    assert!(
        parameters.next().is_none(),
        "the PL/pgSQL compiler checks that a RAISE has a % for each parameter"
    );
    if !text.is_empty() {
        parts.push(TextPart::Fixed(text));
    }
    Ok(parts)
}

/// Compiles `expr`, an expression of `function` that `what` names in an
/// error. Refuses an expression that is a query with FROM or another clause,
/// and an expression that tursopg cannot read (see [compile_expression]).
fn compile_value(function: &PLpgSqlFunction, expr: &PLpgSqlExpr, what: &str) -> Result<Expression> {
    let Some((tree, value)) = turso_pg_parser::plpgsql::value(expr).map_err(sql_parse_error)?
    else {
        return Err(not_supported(format!(
            "{what} that is a query with FROM or another clause in a PL/pgSQL function"
        )));
    };
    compile_expression(function, &tree, value)
}

/// Compiles `expr`, an expression of `function` whose parse tree is `tree`,
/// with the TG_ variables that it reads. Each expression of the body goes
/// through this function. Refuses an expression that reads another variable
/// of the function, a TG_ variable in a query, the whole row NEW or OLD, a
/// system column of NEW or OLD, or a parameter.
///
/// Also refuses a query in the expression that names a table or an alias
/// `new` or `old`, in any case. PostgreSQL fails with 42702 when such a query
/// reads `new.x`, because `new.x` can be a column of the table or a field of
/// NEW, and reads `"Old".x` as a column of the table "Old". The builder of
/// the body reads both as fields (see the FIXME(pg-triggers) of its
/// row_references).
fn compile_expression(
    function: &PLpgSqlFunction,
    tree: &Tree,
    expr: ast::Expr,
) -> Result<Expression> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    // The variables of a trigger function without DECLARE: NEW, OLD, FOUND,
    // the TG_ variables, and the variable of the selector of each simple
    // CASE. Only a TG_ variable has a promise, which names the value that
    // PL/pgSQL gives it.
    let variables: Vec<(&str, PLpgSqlPromiseType)> = function
        .datums
        .iter()
        .filter_map(|datum| match datum.node.as_ref()? {
            Datum::Var(variable) => Some((variable.refname.as_str(), variable.promise())),
            Datum::Rec(row) => Some((row.refname.as_str(), PLpgSqlPromiseType::PlpgsqlPromiseNone)),
            Datum::Row(row) => Some((row.refname.as_str(), PLpgSqlPromiseType::PlpgsqlPromiseNone)),
            Datum::Recfield(_) => None,
        })
        .collect();
    let trigger_variable_named = |names: &[String]| match names {
        [name] => variables
            .iter()
            .find(|(variable, _)| variable == name)
            .filter(|(_, promise)| *promise != PLpgSqlPromiseType::PlpgsqlPromiseNone),
        _ => None,
    };
    // The parse tree has nodes of many kinds, and a column reference can be
    // in any of them, so the walk reads the tree as JSON.
    let tree = serde_json::to_value(tree).map_err(|error| {
        LimboError::InternalError(format!("a PL/pgSQL value does not serialize: {error}"))
    })?;
    let mut references = Vec::new();
    let mut names_a_row = false;
    let mut has_parameter = false;
    let mut sorts_by_output_name = false;
    let mut has_subquery = false;
    let mut variable_in_query = false;
    for_each_field(&tree, &mut |name, field| match name {
        "ColumnRef" => references.push((field["location"].as_i64(), column_names(field))),
        "ParamRef" => has_parameter = true,
        "SubLink" => has_subquery = true,
        // A table, a query or a function in FROM has the alias, else a table
        // has its name.
        "aliasname" => names_a_row |= is_row_name(field),
        "RangeVar" if field["alias"].is_null() => names_a_row |= is_row_name(&field["relname"]),
        "SelectStmt" => {
            sorts_by_output_name |= sorts_by_name_of_row_field(field);
            for_each_field(field, &mut |name, field| {
                variable_in_query |=
                    name == "ColumnRef" && trigger_variable_named(&column_names(field)).is_some();
            });
        }
        _ => {}
    });
    if names_a_row {
        return Err(not_supported(
            "a query that names a table or an alias new or old",
        ));
    }
    if has_parameter {
        return Err(not_supported("a parameter"));
    }
    // FIXME(pg-triggers): PostgreSQL reads a name in ORDER BY and DISTINCT
    // ON as the name of a result column first, and a name in GROUP BY when
    // no column of the FROM tables has that name. The result column `NEW.a`
    // has the name a. Core reads NEW.a as a parameter, which gives the name
    // to no result column that these clauses read. Names of result columns
    // that these clauses read replace this refusal.
    if sorts_by_output_name {
        return Err(not_supported(
            "ORDER BY, GROUP BY or DISTINCT ON in a query whose result has a field of NEW or \
             OLD without an alias",
        ));
    }
    // In a query, a name can also be a column of a table of the query.
    // PostgreSQL fails with 42702 when the name is both. tursopg would need
    // the names of the columns of the tables of the query to find this.
    if variable_in_query {
        return Err(not_supported("a TG_ variable in a query"));
    }
    let is_variable = |name: &str| variables.iter().any(|(variable, _)| *variable == name);
    references.sort_by_key(|(location, _)| *location);
    let mut fields = Vec::new();
    let mut trigger_variables = Vec::new();
    for (_, names) in references {
        if let Some((name, promise)) = trigger_variable_named(&names) {
            trigger_variables.push((name.to_string(), *promise));
            continue;
        }
        let row = match names.first().map(String::as_str) {
            Some("new") => Some(Row::New),
            Some("old") => Some(Row::Old),
            _ => None,
        };
        match (row, names.as_slice()) {
            (Some(row), [_, field]) if field != "*" => {
                if is_system_column(field) {
                    return Err(not_supported(&format!(
                        "a read of the system column {field} of {}",
                        row.name().to_uppercase()
                    )));
                }
                fields.push(RowField {
                    row,
                    field: field.clone(),
                    has_datum: has_field_datum(function, row, field),
                });
            }
            (Some(row), _) => {
                return Err(not_supported(&format!(
                    "a read of the whole row {}",
                    row.name().to_uppercase()
                )))
            }
            // FIXME(pg-triggers): core reads the qualifier new or old of a
            // column in any case as the row NEW or OLD (see the FIXME of
            // TriggerBodyBuilder::row_references). PostgreSQL reads only new
            // and old as these rows, so `"Old".a` reads a table "Old". A rule
            // of the dialect for these names replaces this refusal.
            (None, [qualifier, _] | [_, qualifier, _]) if is_row_qualifier(qualifier) => {
                return Err(not_supported(&format!(
                    "the qualifier \"{qualifier}\", which differs from new or old only in case,"
                )))
            }
            // PL/pgSQL reads the first name as a variable, or the first two
            // names as a block label and a variable. tursopg cannot read
            // these variables.
            (None, [first, ..]) if is_variable(first) => {
                return Err(not_supported(&format!("a read of the variable {first}")))
            }
            (None, [_, second, ..]) if is_variable(second) => {
                return Err(not_supported(&format!(
                    "a read of the variable {second} with a block label"
                )))
            }
            (None, _) => {}
        }
    }
    Ok(Expression::new(
        expr,
        fields,
        has_subquery,
        trigger_variables,
    ))
}

/// Whether the PL/pgSQL compiler made a datum for the field `field` of `row`
/// in `function` (see [RowField::has_datum]).
fn has_field_datum(function: &PLpgSqlFunction, row: Row, field: &str) -> bool {
    let row = match row {
        Row::New => function.new_varno,
        Row::Old => function.old_varno,
    };
    function.datums.iter().any(|datum| {
        matches!(
            datum.node.as_ref(),
            Some(Datum::Recfield(recfield)) if recfield.recparentno == row && recfield.fieldname == field
        )
    })
}

/// Whether `select`, a `SelectStmt` node as JSON, has a result column that is
/// a field of NEW or OLD without an alias, and ORDER BY, GROUP BY or DISTINCT
/// ON, which can read the name of that column.
fn sorts_by_name_of_row_field(select: &Value) -> bool {
    // A plain DISTINCT has one term without a node.
    let has_terms = |clause: &str| {
        select[clause]
            .as_array()
            .is_some_and(|terms| terms.iter().any(|term| !term["node"].is_null()))
    };
    let unaliased_row_field = select["target_list"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|target| &target["node"]["ResTarget"])
        .any(|target| {
            target["name"].as_str().is_none_or(str::is_empty)
                && is_row_name(
                    &target["val"]["node"]["ColumnRef"]["fields"][0]["node"]["String"]["sval"],
                )
        });
    unaliased_row_field
        && (has_terms("sort_clause") || has_terms("group_clause") || has_terms("distinct_clause"))
}

/// Calls `visit` with the name and the value of each field of each object in
/// `tree`, a parse tree as JSON.
fn for_each_field(tree: &Value, visit: &mut impl FnMut(&str, &Value)) {
    match tree {
        Value::Array(items) => items.iter().for_each(|item| for_each_field(item, visit)),
        Value::Object(fields) => {
            for (name, field) in fields {
                visit(name, field);
                for_each_field(field, visit);
            }
        }
        _ => {}
    }
}

/// The names of the column reference `column_ref`, a `ColumnRef` node as
/// JSON. A `*` is the name "*".
fn column_names(column_ref: &Value) -> Vec<String> {
    column_ref["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|field| match field["node"]["String"]["sval"].as_str() {
            Some(name) => name.to_string(),
            None => "*".to_string(),
        })
        .collect()
}

/// Whether core reads `name`, a name as JSON, as the name of the row NEW or
/// OLD (see [is_row_qualifier]).
fn is_row_name(name: &Value) -> bool {
    name.as_str().is_some_and(is_row_qualifier)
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
    let value = turso_pg_parser::plpgsql::selected_value(expr).map_err(sql_parse_error)?;
    Ok(matches!(
        value.and_then(|value| value.node),
        Some(Node::AConst(constant)) if constant.isnull
    ))
}

/// The statement as an error message names it. The names are the names of
/// PostgreSQL's plpgsql_stmt_typename.
fn statement_name(statement: &StatementNode) -> &'static str {
    match statement {
        StatementNode::StmtBlock(_) => "a nested block",
        StatementNode::StmtAssign(_) => "an assignment",
        StatementNode::StmtIf(_) => "IF",
        StatementNode::StmtCase(_) => "CASE",
        StatementNode::StmtLoop(_) => "LOOP",
        StatementNode::StmtWhile(_) => "WHILE",
        StatementNode::StmtFori(_) => "FOR with an integer loop variable",
        StatementNode::StmtFors(_) => "FOR over SELECT rows",
        StatementNode::StmtForc(_) => "FOR over a cursor",
        StatementNode::StmtForeachA(_) => "FOREACH over an array",
        StatementNode::StmtExit(exit) if exit.is_exit => "EXIT",
        StatementNode::StmtExit(_) => "CONTINUE",
        StatementNode::StmtReturn(_) => "RETURN",
        StatementNode::StmtReturnNext(_) => "RETURN NEXT",
        StatementNode::StmtReturnQuery(_) => "RETURN QUERY",
        StatementNode::StmtRaise(_) => "RAISE",
        StatementNode::StmtAssert(_) => "ASSERT",
        StatementNode::StmtExecsql(_) => "an SQL statement",
        StatementNode::StmtDynexecute(_) => "EXECUTE",
        StatementNode::StmtDynfors(_) => "FOR over an EXECUTE statement",
        StatementNode::StmtGetdiag(diagnostics) if diagnostics.is_stacked => {
            "GET STACKED DIAGNOSTICS"
        }
        StatementNode::StmtGetdiag(_) => "GET DIAGNOSTICS",
        StatementNode::StmtOpen(_) => "OPEN",
        StatementNode::StmtFetch(fetch) if fetch.is_move => "MOVE",
        StatementNode::StmtFetch(_) => "FETCH",
        StatementNode::StmtClose(_) => "CLOSE",
        StatementNode::StmtPerform(_) => "PERFORM",
        StatementNode::StmtCall(call) if call.is_call => "CALL",
        StatementNode::StmtCall(_) => "DO",
        StatementNode::StmtCommit(_) => "COMMIT",
        StatementNode::StmtRollback(_) => "ROLLBACK",
    }
}

/// The expressions of the body of a trigger function. The fields of an
/// [Expression] are private, so that the frontend gives the builder of the
/// body only an expression that [Expression::checked] checked.
mod expression {
    use turso_core::ast::{self, TriggerEvent, TriggerTime};
    use turso_core::schema::BTreeTable;
    use turso_core::{Result, WalkControl};
    use turso_pg_parser::pg_query::protobuf::PLpgSqlPromiseType;
    use turso_pg_parser::translator::FunctionVolatility;

    use super::{field_of, no_field, Row, RowField, TriggerValues};
    use crate::error::{not_supported, sql_parse_error};
    use crate::functions::quote::quote_literal_cstr;

    /// An expression of the body of a trigger function, such as the value of
    /// an assignment.
    #[derive(Debug, Clone)]
    pub(super) struct Expression {
        /// The expression, in which `NEW.x` and `OLD.x` are qualified names.
        /// The builder of the body reads them as the columns of the rows of
        /// the trigger.
        expr: ast::Expr,
        /// The fields of NEW and OLD that the expression reads, in the order
        /// of the text.
        reads: Vec<RowField>,
        /// Whether the expression has a subquery.
        has_subquery: bool,
        /// The TG_ variables that the expression reads, with their names
        /// and their promises. [Expression::checked] writes the value of
        /// each as a constant in place of its name.
        // FIXME(pg-plpgsql-variables): PostgreSQL keeps each TG_ variable in a
        // variable of the function, which an assignment can change, and tursopg
        // refuses such an assignment. Variables of the body of a trigger
        // replace these constants.
        variables: Vec<(String, PLpgSqlPromiseType)>,
    }

    impl Expression {
        pub(super) fn new(
            expr: ast::Expr,
            reads: Vec<RowField>,
            has_subquery: bool,
            variables: Vec<(String, PLpgSqlPromiseType)>,
        ) -> Self {
            Self {
                expr,
                reads,
                has_subquery,
                variables,
            }
        }

        /// The expression, for the body of the trigger of `values` on
        /// `table`, whose function has the volatility `volatility`, with the
        /// value of each TG_ variable in the place of its name. Core compiles
        /// the body when it prepares a statement that fires the trigger, and
        /// the expression is checked then. PostgreSQL finds a field that NEW
        /// or OLD does not have when the expression runs. tursopg finds it
        /// when it prepares the statement, so that statement fails also when
        /// no row fires the trigger.
        pub(super) fn checked(
            &self,
            volatility: FunctionVolatility,
            values: &TriggerValues<'_>,
            table: &BTreeTable,
        ) -> Result<ast::Expr> {
            let trigger = values.trigger;
            let reads = self
                .reads
                .iter()
                .map(|read| {
                    if !read.has_datum {
                        return Err(no_field(read.row, &read.field));
                    }
                    Ok((read.row, field_of(table, read.row, &read.field)?))
                })
                .collect::<Result<Vec<_>>>()?;
            // In PostgreSQL, OLD is a NULL row in an INSERT trigger, and each
            // of its fields is NULL. The body of an INSERT trigger in core has
            // no OLD row.
            if trigger.event == TriggerEvent::Insert
                && reads.iter().any(|(row, _)| *row == Row::Old)
            {
                return Err(not_supported(format!(
                    "a read of OLD in BEFORE INSERT trigger \"{}\"",
                    trigger.name
                )));
            }
            // The same for NEW in a DELETE trigger.
            if trigger.event == TriggerEvent::Delete
                && reads.iter().any(|(row, _)| *row == Row::New)
            {
                return Err(not_supported(format!(
                    "a read of NEW in BEFORE DELETE trigger \"{}\"",
                    trigger.name
                )));
            }
            // FIXME(pg-triggers): In PostgreSQL, NEW holds NULL for a stored
            // generated column in a BEFORE trigger, because the statement
            // computes the column after its BEFORE triggers. Core does the
            // same in this dialect (see
            // WriteFacts::computes_generated_columns_before_triggers), so this
            // refusal is stricter than PostgreSQL. Without it, the trigger
            // reads NULL.
            if let Some((_, generated)) = reads
                .iter()
                .find(|(row, column)| *row == Row::New && column.is_generated())
            {
                return Err(not_supported(format!(
                    "a read of the generated column NEW.{} in trigger \"{}\"",
                    generated.name, trigger.name
                )));
            }
            // FIXME(pg-snapshot): A function that is not VOLATILE reads the
            // tables as the statement that fires the trigger found them, and
            // does not see the rows that the statement wrote before. A subquery
            // in core reads these rows. A subquery that reads the snapshot of
            // the statement replaces this refusal.
            let volatility = match volatility {
                FunctionVolatility::Volatile => None,
                FunctionVolatility::Stable => Some("STABLE"),
                FunctionVolatility::Immutable => Some("IMMUTABLE"),
            };
            if let Some(volatility) = volatility.filter(|_| self.has_subquery) {
                return Err(not_supported(format!(
                    "a subquery in trigger \"{}\", whose function is {volatility},",
                    trigger.name
                )));
            }
            if self.variables.is_empty() {
                return Ok(self.expr.clone());
            }
            // The compiler refuses a TG_ variable in a query, so the walk does
            // not need to enter queries.
            let mut value = self.expr.clone();
            turso_core::walk_expr_mut(&mut value, &mut |expr: &mut ast::Expr| {
                if let ast::Expr::Id(name) = expr {
                    if let Some((_, promise)) = self
                        .variables
                        .iter()
                        .find(|(variable, _)| variable == name.as_str())
                    {
                        *expr = variable_value(*promise, values)?;
                        return Ok(WalkControl::SkipChildren);
                    }
                }
                Ok(WalkControl::Continue)
            })?;
            Ok(value)
        }
    }

    /// The value of the TG_ variable with the promise `promise` for the
    /// trigger of `values`, as a constant of the type of the variable in
    /// PostgreSQL.
    fn variable_value(
        promise: PLpgSqlPromiseType,
        values: &TriggerValues<'_>,
    ) -> Result<ast::Expr> {
        let text = |text: &str, ty: &str| format!("{}::pg_catalog.{ty}", quote_literal_cstr(text));
        let trigger = values.trigger;
        let constant = match promise {
            PLpgSqlPromiseType::PlpgsqlPromiseTgName => text(&trigger.name, "name"),
            PLpgSqlPromiseType::PlpgsqlPromiseTgWhen => {
                let when = match trigger.time {
                    TriggerTime::Before => "BEFORE",
                    TriggerTime::After => "AFTER",
                    TriggerTime::InsteadOf => "INSTEAD OF",
                };
                text(when, "text")
            }
            // write_trigger_body asserts that the trigger runs for each row.
            PLpgSqlPromiseType::PlpgsqlPromiseTgLevel => text("ROW", "text"),
            PLpgSqlPromiseType::PlpgsqlPromiseTgOp => {
                let op = match trigger.event {
                    TriggerEvent::Insert => "INSERT",
                    TriggerEvent::Update | TriggerEvent::UpdateOf(_) => "UPDATE",
                    TriggerEvent::Delete => "DELETE",
                };
                text(op, "text")
            }
            PLpgSqlPromiseType::PlpgsqlPromiseTgRelid => {
                format!("{}::pg_catalog.oid", values.table_oid)
            }
            PLpgSqlPromiseType::PlpgsqlPromiseTgTableName => text(values.table_name, "name"),
            PLpgSqlPromiseType::PlpgsqlPromiseTgTableSchema => text(values.schema_name, "name"),
            PLpgSqlPromiseType::PlpgsqlPromiseTgNargs => {
                format!("{}::pg_catalog.int4", values.arguments.len())
            }
            // TG_ARGV is NULL without arguments, and its first index is 0.
            PLpgSqlPromiseType::PlpgsqlPromiseTgArgv if values.arguments.is_empty() => {
                "NULL::pg_catalog.text[]".to_string()
            }
            PLpgSqlPromiseType::PlpgsqlPromiseTgArgv => {
                let mut array = format!("[0:{}]=", values.arguments.len() - 1);
                turso_pg_catalog::push_array(values.arguments, &mut array);
                text(&array, "text[]")
            }
            // TG_EVENT and TG_TAG are variables of an event trigger.
            PLpgSqlPromiseType::PlpgsqlPromiseTgEvent
            | PLpgSqlPromiseType::PlpgsqlPromiseTgTag
            | PLpgSqlPromiseType::PlpgsqlPromiseNone
            | PLpgSqlPromiseType::PlpgsqlPromiseTypeUndefined => {
                unreachable!("{promise:?} is not a TG_ variable of the trigger of a table")
            }
        };
        turso_pg_parser::translator::PostgreSQLTranslator::new()
            .translate_function_body(&format!("SELECT {constant}"))
            .map_err(sql_parse_error)
    }
}
