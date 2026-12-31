//! Trigger functions in PL/pgSQL.
//!
//! The PL/pgSQL compiler of PostgreSQL in libpg_query gives the parse tree of
//! a function, which the parser keeps in `FunctionBody::Plpgsql`. This module
//! decides from the tree which bodies tursopg can run. It also writes the body
//! of a trigger that executes a trigger function into the [`TriggerBodyBuilder`]
//! of core, with the public methods of the builder.
//!
//! tursopg runs a body of blocks, which can declare variables, of
//! assignments to variables and to columns of NEW, such as
//! `NEW.b := NEW.a * 10`, of IF, CASE and RAISE EXCEPTION statements, and of
//! `RETURN NEW`, `RETURN OLD` and `RETURN NULL` statements, without an
//! EXCEPTION section. CREATE FUNCTION refuses the other bodies with
//! feature_not_supported.

use serde_json::Value;
use turso_core::ast::{self, TriggerEvent, TriggerTime};
use turso_core::schema::{BTreeTable, Column, Trigger};
use turso_core::trigger_body::{is_row_qualifier, BodyVariable, TriggerBodyBuilder};
use turso_core::{DialectError, DialectErrorTemplate, LimboError, Register, Result};
use turso_pg_parser::errcodes::{
    ERRCODE_CASE_NOT_FOUND, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_SCHEMA_NAME,
    ERRCODE_NULL_VALUE_NOT_ALLOWED, ERRCODE_RAISE_EXCEPTION,
    ERRCODE_S_R_E_FUNCTION_EXECUTED_NO_RETURN_STATEMENT, ERRCODE_UNDEFINED_COLUMN,
    ERRCODE_UNDEFINED_OBJECT, ERRCODE_UNDEFINED_TABLE,
};
use turso_pg_parser::pg_query::protobuf::node::Node;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_datum::Node as Datum;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_stmt::Node as StatementNode;
use turso_pg_parser::pg_query::protobuf::{
    Node as Tree, PLpgSqlCaseWhen, PLpgSqlExpr, PLpgSqlFunction, PLpgSqlPromiseType,
    PLpgSqlRaiseOptionType, PLpgSqlStmt, PLpgSqlStmtAssign, PLpgSqlStmtBlock, PLpgSqlStmtCase,
    PLpgSqlStmtIf, PLpgSqlStmtRaise, PLpgSqlStmtReturn, PLpgSqlVar,
};
use turso_pg_parser::translator::{is_system_column, FunctionVolatility};
use turso_pg_parser::SqlState;

use crate::error::{not_supported, sql_parse_error, sqlstate_error, PgError};
use crate::functions::datum;
use expression::{Expression, VariableRead};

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
    /// An assignment `x := value` to a variable that a block declares, or
    /// the default of the variable, which its block assigns when it starts.
    AssignVariable {
        variable: Variable,
        value: Expression,
    },
    /// A RETURN, which ends the function with a row.
    Return(ReturnedRow),
    If(If),
    Case(Case),
    /// A RAISE EXCEPTION, which ends the function with an error.
    Raise(Raise),
    /// The end of a CASE without ELSE when no WHEN part matches, which ends
    /// the function with the error 20000.
    CaseNotFound,
    Block(Block),
}

impl Statement {
    /// Whether the function ends at this statement on each path through it,
    /// so that no statement after it runs.
    fn ends(&self) -> bool {
        match self {
            Self::Assign(_) | Self::AssignVariable { .. } => false,
            Self::Return(_) | Self::Raise(_) | Self::CaseNotFound => true,
            Self::Block(block) => ends(&block.body),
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

/// A block of a trigger function: the variables that its DECLARE section
/// declares, and its statements. When the block starts, PostgreSQL gives
/// each variable its default, or NULL when it has none, in the order of the
/// declarations, so the statements start with these assignments. The body
/// of the function is a block.
#[derive(Debug, Clone)]
struct Block {
    variables: Vec<Variable>,
    body: Vec<Statement>,
}

/// A variable that the DECLARE section of a block declares.
#[derive(Debug, Clone)]
struct Variable {
    /// The number of the datum of the variable in the tree of the PL/pgSQL
    /// compiler. An expression or an assignment names the variable with it.
    dno: i32,
    name: String,
    ty: VariableType,
    /// Whether the variable is declared NOT NULL. PL/pgSQL accepts such a
    /// variable only with a default.
    not_null: bool,
}

/// The type of a variable that a block declares.
#[derive(Debug, Clone)]
enum VariableType {
    /// A NULL of the type, as a cast writes it, such as `NULL::date` or
    /// `NULL::pg_catalog.int4[]`. The typer finds a type name without a
    /// schema on the search path, as PostgreSQL does.
    Named(ast::Expr),
    /// `x%TYPE`: the type of the variable with this datum.
    OfVariable(i32),
    /// `t.c%TYPE`: the type of the column `column` of the table `table`,
    /// whose name can have a schema.
    OfColumn { table: Vec<String>, column: String },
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

/// What the statements of a trigger body read when tursopg writes them: the
/// volatility of the function, the values of the TG_ variables, and the
/// variables that the blocks around the statements declare.
#[derive(Clone)]
struct BodyScope<'a> {
    volatility: FunctionVolatility,
    values: &'a TriggerValues<'a>,
    /// The number of the datum of each variable (see [Variable::dno]), the
    /// variable of the body that holds its value, and the expression that
    /// reads it.
    variables: Vec<(i32, BodyVariable, ast::Expr)>,
}

impl BodyScope<'_> {
    /// The variable of the body and the expression that read the variable
    /// with the datum `dno`.
    fn variable(&self, dno: i32) -> (BodyVariable, &ast::Expr) {
        let (_, variable, read) = self
            .variables
            .iter()
            .find(|(variable, ..)| *variable == dno)
            .expect("the compiler finds a variable in the blocks around its use");
        (*variable, read)
    }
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
    let scope = BodyScope {
        volatility,
        values,
        variables: Vec::new(),
    };
    write_statements(&function.body, &scope, builder)?;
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

/// Writes `statements`, a list of statements of a trigger body that read
/// `scope`, into `builder`.
fn write_statements(
    statements: &[Statement],
    scope: &BodyScope<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    for statement in statements {
        match statement {
            Statement::Assign(assignment) => write_assignment(assignment, scope, builder)?,
            Statement::AssignVariable { variable, value } => {
                write_variable_assignment(variable, value, scope, builder)?
            }
            Statement::Return(row) => write_return(*row, scope.values.trigger, builder)?,
            Statement::If(stmt) => {
                // The conditions of all branches are checked first, because
                // the builder computes them only after this check.
                let conditions = stmt
                    .branches
                    .iter()
                    .map(|(condition, _)| condition.checked(scope, builder.table()))
                    .collect::<Result<Vec<_>>>()?;
                builder.append_if(
                    conditions
                        .into_iter()
                        .zip(&stmt.branches)
                        .map(|(condition, (_, body))| {
                            let write = |builder: &mut TriggerBodyBuilder<'_>| {
                                write_statements(body, scope, builder)
                            };
                            (condition, write)
                        }),
                    |builder| write_statements(&stmt.otherwise, scope, builder),
                )?;
            }
            Statement::Case(case) => write_case(case, scope, builder)?,
            Statement::Raise(raise) => write_raise(raise, scope, builder)?,
            Statement::Block(block) => write_block(block, scope, builder)?,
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

/// Writes the assignment of `value` to `variable`, a variable in `scope`,
/// into `builder`. As in PostgreSQL, a NULL value fails with 22004 when the
/// variable is declared NOT NULL.
fn write_variable_assignment(
    variable: &Variable,
    value: &Expression,
    scope: &BodyScope<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let value = value.checked(scope, builder.table())?;
    let (body_variable, read) = scope.variable(variable.dno);
    builder.append_variable_assignment(body_variable, value)?;
    if !variable.not_null {
        return Ok(());
    }
    let error = PgError {
        code: ERRCODE_NULL_VALUE_NOT_ALLOWED,
        message: format!(
            "null value cannot be assigned to variable \"{}\" declared NOT NULL",
            variable.name
        ),
        detail: None,
        hint: None,
    };
    let fail = |builder: &mut TriggerBodyBuilder<'_>| builder.append_error(error, Vec::new());
    let is_null = ast::Expr::IsNull(Box::new(read.clone()));
    builder.append_if([(is_null, fail)], |_| Ok(()))
}

/// Writes `block`, a block of a trigger body in `scope`, into `builder`. The
/// statements of the block start with the assignment of each default.
fn write_block(
    block: &Block,
    scope: &BodyScope<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let mut scope = scope.clone();
    for variable in &block.variables {
        let ty = match &variable.ty {
            VariableType::Named(null) => builder.value_type(null.clone())?,
            VariableType::OfVariable(dno) => builder.value_type(scope.variable(*dno).1.clone())?,
            VariableType::OfColumn { table, column } => Some(column_type(table, column, builder)?),
        }
        .expect("the PostgreSQL frontend types each value");
        let body_variable = builder.declare_variable(&variable.name, ty);
        let read = builder.variable(body_variable);
        scope.variables.push((variable.dno, body_variable, read));
    }
    write_statements(&block.body, &scope, builder)
}

/// The type of the column `column` of the table `table`, whose name can have
/// a schema. As in PostgreSQL, the body finds the table as a statement does,
/// on the search path, and needs no privilege on it.
fn column_type(
    table: &[String],
    column: &str,
    builder: &TriggerBodyBuilder<'_>,
) -> Result<ast::ValueType> {
    // FIXME(pg-catalog): PostgreSQL finds the column in pg_attribute, which
    // also has the system columns, such as ctid, and the columns of the
    // catalog relations, such as pg_class. tursopg finds the column in a
    // table of the schema whose columns have types of the frontend, and
    // refuses the other columns. A lookup in pg_attribute replaces these
    // refusals.
    if is_system_column(column) {
        return Err(not_supported(format!(
            "the type of the system column {column} with %TYPE in a PL/pgSQL function"
        )));
    }
    let Some(relation) = table.last() else {
        unreachable!("type_of gives a table for a column")
    };
    let refused = || {
        not_supported(format!(
            "the type of a column of {relation} with %TYPE in a PL/pgSQL function"
        ))
    };
    if let [schema, _] = table {
        if schema == "pg_catalog" || schema == "information_schema" {
            return Err(refused());
        }
    }
    let written = table.join(".");
    let name = match table {
        [name] => ast::QualifiedName::single(ast::Name::exact(name.clone())),
        [schema, name] => ast::QualifiedName::fullname(
            ast::Name::exact(schema.clone()),
            ast::Name::exact(name.clone()),
        ),
        _ => unreachable!("type_of gives a table of one or two names"),
    };
    let found = builder.find_table(&name).map_err(|error| match error {
        LimboError::UndefinedTable(_) => sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{written}\" does not exist"),
            None,
        ),
        LimboError::UndefinedDatabase { name } => sqlstate_error(
            ERRCODE_INVALID_SCHEMA_NAME,
            format!("schema \"{name}\" does not exist"),
            None,
        ),
        error => error,
    })?;
    // A catalog relation, such as pg_class, is a virtual table, or a table
    // whose columns have no type of the frontend. A relation that is not a
    // table, such as an index or a sequence, has no table.
    let typed = found.filter(|found| {
        found
            .columns()
            .iter()
            .all(|column| column.value_type().is_some())
    });
    let Some(found) = typed else {
        return Err(refused());
    };
    found
        .columns()
        .iter()
        .find(|found| found.name == column)
        .and_then(|found| found.value_type())
        .ok_or_else(|| {
            sqlstate_error(
                ERRCODE_UNDEFINED_COLUMN,
                format!("column \"{column}\" of relation \"{relation}\" does not exist"),
                None,
            )
        })
}

/// Writes `case`, a CASE statement of a trigger body in `scope`, into
/// `builder`. As PostgreSQL does, the body computes the selector one time,
/// into a variable of the type of its value, and tests each WHEN part as
/// `variable IN (values)`.
fn write_case(
    case: &Case,
    scope: &BodyScope<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let table = builder.table();
    let checked = |expression: &Expression| expression.checked(scope, table);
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
            let write =
                |builder: &mut TriggerBodyBuilder<'_>| write_statements(body, scope, builder);
            (condition, write)
        }),
        |builder| write_statements(&case.otherwise, scope, builder),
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

/// Writes `assignment`, an assignment to NEW of a trigger body in `scope`,
/// into `builder`.
fn write_assignment(
    assignment: &Assignment,
    scope: &BodyScope<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let trigger = scope.values.trigger;
    let table = builder.table();
    // PostgreSQL reads the target before the value.
    let column = field_of(table, Row::New, &assignment.column)?;
    let value = assignment.value.checked(scope, table)?;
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

/// Writes `raise`, a RAISE statement of a trigger body in `scope`, into
/// `builder`.
fn write_raise(
    raise: &Raise,
    scope: &BodyScope<'_>,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let expressions = raise
        .values
        .iter()
        .map(|value| value.checked(scope, builder.table()))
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

/// Compiles the trigger function `name` whose tree of the PL/pgSQL compiler
/// is `function`. Refuses a function whose body tursopg cannot run. The
/// parser checks the parts of the CREATE FUNCTION statement around the body.
pub(crate) fn compile_trigger_function(
    function: &PLpgSqlFunction,
    name: &str,
) -> Result<TriggerFunction> {
    let block = function
        .action
        .as_ref()
        .ok_or_else(|| LimboError::InternalError("a PL/pgSQL function without a body".into()))?;
    let mut scope = Scope {
        function,
        name,
        variables: Vec::new(),
    };
    // PL/pgSQL keeps each TG_ variable in a variable of the outermost block,
    // which an assignment can change. A block around the body declares each
    // TG_ variable that the body assigns, with the value of the TG_ variable
    // as its default. The other TG_ variables stay constants.
    let mut variables = Vec::new();
    let mut body = Vec::new();
    for variable in assigned_trigger_variables(function, block)? {
        // PL/pgSQL gives a TG_ variable a built-in type, by its oid.
        let null = variable
            .datatype
            .as_ref()
            .map(|datatype| null_of_builtin_type(&datatype.typname))
            .ok_or_else(|| LimboError::InternalError("a TG_ variable without a type".into()))?;
        let declared = Variable {
            dno: variable.dno,
            name: variable.refname.clone(),
            ty: VariableType::Named(null),
            not_null: false,
        };
        // The default reads the constant value of the TG_ variable.
        let id = ast::Expr::Id(ast::Name::exact(variable.refname.clone()));
        let read = (
            vec![variable.refname.clone()],
            VariableRead::Trigger(variable.promise()),
        );
        body.push(Statement::AssignVariable {
            variable: declared.clone(),
            value: Expression::new(id, Vec::new(), false, vec![read]),
        });
        variables.push(declared.clone());
        scope.variables.push((name, declared));
    }
    body.push(Statement::Block(compile_block(&scope, block)?));
    Ok(TriggerFunction {
        body: vec![Statement::Block(Block { variables, body })],
    })
}

/// The TG_ variables that the statements of `block`, the body of `function`,
/// assign, in the order of their datums.
fn assigned_trigger_variables<'a>(
    function: &'a PLpgSqlFunction,
    block: &PLpgSqlStmtBlock,
) -> Result<Vec<&'a PLpgSqlVar>> {
    // An assignment can be in a statement of any kind, so the walk reads the
    // tree as JSON.
    let tree = serde_json::to_value(block).map_err(|error| {
        LimboError::InternalError(format!("a PL/pgSQL block does not serialize: {error}"))
    })?;
    let mut targets = Vec::new();
    for_each_field(&tree, &mut |name, field| {
        if name == "StmtAssign" {
            targets.extend(field["varno"].as_i64());
        }
    });
    Ok(function
        .datums
        .iter()
        .filter_map(|datum| match datum.node.as_ref()? {
            Datum::Var(variable)
                if variable.promise() != PLpgSqlPromiseType::PlpgsqlPromiseNone
                    && targets.contains(&i64::from(variable.dno)) =>
            {
                Some(variable)
            }
            _ => None,
        })
        .collect())
}

/// The variables that an expression of a trigger function can read at a
/// place of the body, as PL/pgSQL finds them by name: the variables that the
/// blocks around the place declare before it, from the innermost block, and
/// then the variables of the function, such as NEW and TG_OP.
#[derive(Clone)]
struct Scope<'a> {
    function: &'a PLpgSqlFunction,
    /// The name of the function. PL/pgSQL gives it as the label of the
    /// outermost block, which has the TG_ variables.
    name: &'a str,
    /// The variables that the blocks around the place declare before it, from
    /// the outermost block, each with the label of its block.
    variables: Vec<(&'a str, Variable)>,
}

impl Scope<'_> {
    /// What the name `names` of an expression reads, when it reads a
    /// variable: `x` reads the variable x of the innermost block that
    /// declares one, else the TG_ variable x, and `b.x` reads the variable x
    /// of the innermost block with the label b that declares one. The label
    /// of the TG_ variables is the name of the function.
    fn read(&self, names: &[String]) -> Option<VariableRead> {
        let (label, name) = match names {
            [name] => (None, name),
            [label, name] => (Some(label), name),
            _ => return None,
        };
        let declared = self.variables.iter().rev().find(|(block, variable)| {
            variable.name == *name && label.is_none_or(|label| block == label)
        });
        if let Some((_, variable)) = declared {
            return Some(VariableRead::Declared(variable.dno));
        }
        if label.is_some_and(|label| label != self.name) {
            return None;
        }
        self.function
            .datums
            .iter()
            .find_map(|datum| match datum.node.as_ref()? {
                Datum::Var(variable)
                    if variable.refname == *name
                        && variable.promise() != PLpgSqlPromiseType::PlpgsqlPromiseNone =>
                {
                    Some(VariableRead::Trigger(variable.promise()))
                }
                _ => None,
            })
    }
}

/// Compiles `block`, a block of a trigger function in `scope`: the
/// declarations of its variables, and its statements.
fn compile_block(scope: &Scope<'_>, block: &PLpgSqlStmtBlock) -> Result<Block> {
    if block.exceptions.is_some() {
        return Err(not_supported("an EXCEPTION section in a PL/pgSQL function"));
    }
    let mut scope = scope.clone();
    let mut variables = Vec::with_capacity(block.initvarnos.len());
    let mut body = Vec::with_capacity(block.initvarnos.len() + block.body.len());
    for dno in &block.initvarnos {
        // The default of a variable reads the variables before it.
        let (variable, value) = compile_variable(&scope, *dno)?;
        body.push(Statement::AssignVariable {
            variable: variable.clone(),
            value,
        });
        variables.push(variable.clone());
        scope.variables.push((&block.label, variable));
    }
    body.extend(compile_statements(&scope, &block.body)?);
    Ok(Block { variables, body })
}

/// Compiles the declaration of the variable with the datum `dno` in
/// `scope`: the variable, and its default, which is NULL when the
/// declaration has none. Refuses a variable of a type that the PL/pgSQL
/// compiler of libpg_query does not know, such as a type of a table or a
/// domain, which it gives as a record, a cursor, and a variable named new or
/// old.
fn compile_variable(scope: &Scope<'_>, dno: i32) -> Result<(Variable, Expression)> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    let datum = usize::try_from(dno)
        .ok()
        .and_then(|dno| scope.function.datums.get(dno))
        .and_then(|datum| datum.node.as_ref());
    let Some(Datum::Var(variable)) = datum else {
        return Err(not_supported(
            "a variable of a row type or of a type that is not built in",
        ));
    };
    // `new.a` and RETURN NEW still read the row NEW when a variable is named
    // new, and only `new` alone reads the variable.
    if is_row_qualifier(&variable.refname) {
        return Err(not_supported(&format!(
            "a variable named {}",
            variable.refname
        )));
    }
    let datatype = variable
        .datatype
        .as_ref()
        .ok_or_else(|| LimboError::InternalError("a PL/pgSQL variable without a type".into()))?;
    if variable.cursor_explicit_expr.is_some() || datatype.typname == "refcursor" {
        return Err(not_supported("a cursor"));
    }
    let ty = if datatype.typoid == 0 {
        // The compiler gives a %TYPE type, such as `t.a%TYPE`, only as the
        // text of its names.
        type_of(scope, &datatype.typname)?
    } else {
        // The compiler of libpg_query gives the built-in type of the name of
        // the type, so the frontend reads the name, which the typer finds on
        // the search path.
        let type_name = datatype
            .origtypname
            .as_ref()
            .ok_or_else(|| not_supported("a variable whose type tursopg cannot read"))?;
        let null =
            turso_pg_parser::plpgsql::null_of_declared_type(type_name).map_err(sql_parse_error)?;
        VariableType::Named(null)
    };
    let default = match &variable.default_val {
        // PL/pgSQL computes a default as `SELECT default`, which gives an
        // untyped literal as text, and then converts the text to the type of
        // the variable. An assignment converts such a literal to the type of
        // the variable directly.
        Some(default) => compile_value(scope, default, "the default of a variable")?
            .with_untyped_literal_as_text(),
        None => Expression::new(
            ast::Expr::Literal(ast::Literal::Null),
            Vec::new(),
            false,
            Vec::new(),
        ),
    };
    let variable = Variable {
        dno,
        name: variable.refname.clone(),
        ty,
        not_null: variable.notnull,
    };
    Ok((variable, default))
}

/// The type that `text`, a type written with %TYPE such as `x%TYPE` or
/// `t.c%TYPE`, names in `scope`. As in PL/pgSQL, one name, or two names
/// that start with the label of a block or the name of the function, name a
/// variable. Else two or three names name a column of a table, whose name
/// can have a schema.
fn type_of(scope: &Scope<'_>, text: &str) -> Result<VariableType> {
    let refused = || not_supported(format!("the type {text} in a PL/pgSQL function"));
    // The compiler joins the names with dots. CREATE FUNCTION refuses a name
    // in quotes with a dot, so each dot here is between two names.
    let names: Vec<String> = text
        .strip_suffix("%TYPE")
        .ok_or_else(refused)?
        .split('.')
        .map(str::to_string)
        .collect();
    match scope.read(&names) {
        Some(VariableRead::Declared(dno)) => return Ok(VariableType::OfVariable(dno)),
        Some(VariableRead::Trigger(promise)) => {
            let null =
                scope
                    .function
                    .datums
                    .iter()
                    .find_map(|datum| match datum.node.as_ref()? {
                        Datum::Var(variable) if variable.promise() == promise => {
                            Some(null_of_builtin_type(&variable.datatype.as_ref()?.typname))
                        }
                        _ => None,
                    });
            return null
                .map(VariableType::Named)
                .ok_or_else(|| LimboError::InternalError("a TG_ variable without a type".into()));
        }
        None => {}
    }
    // FOUND is a variable of the outermost block, as the TG_ variables are,
    // after the variables of the blocks.
    let is_found = match names.as_slice() {
        [name] => name == "found",
        [label, name] => label == scope.name && name == "found",
        _ => false,
    };
    if is_found {
        return Ok(VariableType::Named(null_of_builtin_type("bool")));
    }
    match names.as_slice() {
        [name] => Err(sqlstate_error(
            ERRCODE_UNDEFINED_OBJECT,
            format!("variable \"{name}\" does not exist"),
            None,
        )),
        [table @ .., column] if table.len() <= 2 => Ok(VariableType::OfColumn {
            table: table.to_vec(),
            column: column.clone(),
        }),
        _ => Err(refused()),
    }
}

/// A NULL of the type `name` of pg_catalog, as a cast writes it, such as
/// `NULL::pg_catalog.text`. PL/pgSQL gives a TG_ variable its built-in type by
/// its oid, whatever the search path.
fn null_of_builtin_type(name: &str) -> ast::Expr {
    let ty = ast::Type {
        namespace: Some("pg_catalog".to_string()),
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    };
    ast::Expr::Cast {
        expr: Box::new(ast::Expr::Literal(ast::Literal::Null)),
        type_name: Some(ty),
    }
}

/// Compiles `statements`, a list of statements in `scope`. Leaves out the
/// statements after a statement that ends the function, which do not run,
/// but refuses them as the statements that run.
fn compile_statements(scope: &Scope<'_>, statements: &[PLpgSqlStmt]) -> Result<Vec<Statement>> {
    let mut compiled: Vec<Statement> = Vec::with_capacity(statements.len());
    for statement in statements {
        let statement = compile_statement(scope, statement)?;
        if !ends(&compiled) {
            compiled.push(statement);
        }
    }
    Ok(compiled)
}

/// Compiles `statement`, a statement in `scope`.
fn compile_statement(scope: &Scope<'_>, statement: &PLpgSqlStmt) -> Result<Statement> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    let statement = statement
        .node
        .as_ref()
        .ok_or_else(|| LimboError::InternalError("a PL/pgSQL statement without a kind".into()))?;
    Ok(match statement {
        StatementNode::StmtReturn(stmt) => {
            let row = row_of_return(scope.function, stmt)?
                .ok_or_else(|| not_supported("a RETURN of a value other than NEW, OLD or NULL"))?;
            Statement::Return(row)
        }
        StatementNode::StmtAssign(stmt) => compile_assignment(scope, stmt)?,
        StatementNode::StmtBlock(stmt) => Statement::Block(compile_block(scope, stmt)?),
        StatementNode::StmtIf(stmt) => Statement::If(compile_if(scope, stmt)?),
        StatementNode::StmtCase(stmt) => compile_case(scope, stmt)?,
        StatementNode::StmtRaise(stmt) => Statement::Raise(compile_raise(scope, stmt)?),
        other => return Err(not_supported(statement_name(other))),
    })
}

/// Compiles the assignment `stmt` in `scope`. Refuses an assignment that sets
/// something other than a variable of a block or a column of NEW, and an
/// assignment whose value tursopg cannot read (see [compile_expression]).
fn compile_assignment(scope: &Scope<'_>, stmt: &PLpgSqlStmtAssign) -> Result<Statement> {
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
        .and_then(|varno| scope.function.datums.get(varno))
        .and_then(|datum| datum.node.as_ref());
    let value = |assignment: turso_pg_parser::plpgsql::Assignment| {
        let Some((tree, value)) = assignment.value else {
            return Err(not_supported(
                "an assignment whose value is a query with FROM or another clause",
            ));
        };
        compile_expression(scope, &tree, value)
    };
    // The compiler finds the variable of the assignment as PL/pgSQL does, so
    // a variable of a block is in the scope.
    let declared = scope
        .variables
        .iter()
        .find(|(_, variable)| variable.dno == stmt.varno);
    if let Some((_, variable)) = declared {
        if !assignment.indirection.is_empty() {
            return Err(not_supported("an assignment to an element of an array"));
        }
        return Ok(Statement::AssignVariable {
            variable: variable.clone(),
            value: value(assignment)?,
        });
    }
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
    if row != scope.function.new_varno {
        assert_eq!(
            row, scope.function.old_varno,
            "a trigger function has only the rows NEW and OLD, because tursopg refuses a \
             variable of a row type"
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
    let column = column.clone();
    Ok(Statement::Assign(Assignment {
        column,
        value: value(assignment)?,
    }))
}

/// Compiles the IF statement `stmt` in `scope`, with its ELSIF and ELSE
/// parts.
fn compile_if(scope: &Scope<'_>, stmt: &PLpgSqlStmtIf) -> Result<If> {
    let condition = |expr: Option<&PLpgSqlExpr>| {
        let expr =
            expr.ok_or_else(|| LimboError::InternalError("an IF without a condition".into()))?;
        compile_value(scope, expr, "a condition")
    };
    let mut branches = Vec::with_capacity(1 + stmt.elsif_list.len());
    branches.push((
        condition(stmt.cond.as_ref())?,
        compile_statements(scope, &stmt.then_body)?,
    ));
    for elsif in &stmt.elsif_list {
        branches.push((
            condition(elsif.cond.as_ref())?,
            compile_statements(scope, &elsif.stmts)?,
        ));
    }
    Ok(If {
        branches,
        otherwise: compile_statements(scope, &stmt.else_body)?,
    })
}

/// Compiles the CASE statement `stmt` in `scope`, with its WHEN parts and
/// its ELSE part. A searched CASE is an IF whose ELSE part fails with 20000
/// when the CASE has no ELSE.
fn compile_case(scope: &Scope<'_>, stmt: &PLpgSqlStmtCase) -> Result<Statement> {
    fn expr_of(when: &PLpgSqlCaseWhen) -> Result<&PLpgSqlExpr> {
        when.expr
            .as_ref()
            .ok_or_else(|| LimboError::InternalError("a WHEN without an expression".into()))
    }
    let selector = stmt
        .t_expr
        .as_ref()
        .map(|selector| compile_value(scope, selector, "the selector of CASE"))
        .transpose()?;
    let mut conditions = Vec::new();
    let mut lists = Vec::new();
    for when in &stmt.case_when_list {
        let expr = expr_of(when)?;
        match selector {
            None => {
                let condition = compile_value(scope, expr, "a condition")?;
                conditions.push((condition, compile_statements(scope, &when.stmts)?));
            }
            Some(_) => {
                let when_values = compile_when_values(scope, expr)?;
                lists.push((when_values, compile_statements(scope, &when.stmts)?));
            }
        }
    }
    let otherwise = if stmt.have_else {
        compile_statements(scope, &stmt.else_stmts)?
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
        .and_then(|varno| scope.function.datums.get(varno))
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
/// CASE in `scope`. The PL/pgSQL compiler writes the values `1, 2` as
/// `"__Case__Variable_N__" IN (1, 2)`, where the variable holds the selector,
/// and one query in parentheses as `"__Case__Variable_N__" IN (SELECT ...)`.
fn compile_when_values(scope: &Scope<'_>, expr: &PLpgSqlExpr) -> Result<WhenValues<Expression>> {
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
                .map(|(tree, value)| compile_expression(scope, tree, *value))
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
            let query = compile_expression(scope, &tree, ast::Expr::Subquery(query))?;
            Ok(WhenValues::Query(Box::new(query)))
        }
        _ => unreachable!("the PL/pgSQL compiler writes the values of WHEN in an IN test"),
    }
}

/// The level of RAISE EXCEPTION: ERROR in elog.h of PostgreSQL.
const RAISE_EXCEPTION_LEVEL: i32 = 21;

/// Compiles the RAISE statement `stmt` in `scope`. Refuses the levels
/// other than EXCEPTION, the RAISE of the name of a condition, the options
/// of USING other than MESSAGE, DETAIL, HINT and ERRCODE, and an option
/// that is given two times. PostgreSQL refuses an option that is given two
/// times when the RAISE runs.
fn compile_raise(scope: &Scope<'_>, stmt: &PLpgSqlStmtRaise) -> Result<Raise> {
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
        error.message = Some(message_parts(scope, stmt, &mut values)?);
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
        values.push(compile_value(scope, expr, "an option of RAISE")?);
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

/// The parts of the message of the RAISE `stmt` in `scope`: the texts of
/// its format, with the next parameter in the place of each `%`, and one `%`
/// for each `%%`. The text of a parameter is not read as a format. Adds the
/// parameters to `values`.
fn message_parts(
    scope: &Scope<'_>,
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
        values.push(compile_value(scope, parameter, "a parameter of RAISE")?);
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

/// Compiles `expr`, an expression in `scope` that `what` names in an
/// error. Refuses an expression that is a query with FROM or another clause,
/// and an expression that tursopg cannot read (see [compile_expression]).
fn compile_value(scope: &Scope<'_>, expr: &PLpgSqlExpr, what: &str) -> Result<Expression> {
    let Some((tree, value)) = turso_pg_parser::plpgsql::value(expr).map_err(sql_parse_error)?
    else {
        return Err(not_supported(format!(
            "{what} that is a query with FROM or another clause in a PL/pgSQL function"
        )));
    };
    compile_expression(scope, &tree, value)
}

/// Compiles `expr`, an expression in `scope` whose parse tree is `tree`, with
/// the variables that it reads. Each expression of the body goes through
/// this function. Refuses an expression that reads a variable that `scope`
/// does not find, such as FOUND, a variable in a query, the whole row NEW or
/// OLD, a system column of NEW or OLD, or a parameter.
///
/// Also refuses a query in the expression that names a table or an alias
/// `new` or `old`, in any case. PostgreSQL fails with 42702 when such a query
/// reads `new.x`, because `new.x` can be a column of the table or a field of
/// NEW, and reads `"Old".x` as a column of the table "Old". The builder of
/// the body reads both as fields (see the FIXME(pg-triggers) of its
/// row_references).
fn compile_expression(scope: &Scope<'_>, tree: &Tree, expr: ast::Expr) -> Result<Expression> {
    let not_supported = |what: &str| not_supported(format!("{what} in a PL/pgSQL function"));
    // The names of the variables of the function: NEW, OLD, FOUND, the TG_
    // variables, the variables of the blocks, and the variable of the
    // selector of each simple CASE.
    let is_variable = |name: &str| {
        scope
            .function
            .datums
            .iter()
            .any(|datum| match datum.node.as_ref() {
                Some(Datum::Var(variable)) => variable.refname == name,
                Some(Datum::Rec(row)) => row.refname == name,
                Some(Datum::Row(row)) => row.refname == name,
                Some(Datum::Recfield(_)) | None => false,
            })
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
                    name == "ColumnRef" && scope.read(&column_names(field)).is_some();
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
        return Err(not_supported("a variable in a query"));
    }
    references.sort_by_key(|(location, _)| *location);
    let mut fields = Vec::new();
    let mut variables = Vec::new();
    for (_, names) in references {
        if let Some(read) = scope.read(&names) {
            variables.push((names, read));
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
                    has_datum: has_field_datum(scope.function, row, field),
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
            // these variables, such as FOUND or a variable of a block that
            // ends before the expression.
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
    Ok(Expression::new(expr, fields, has_subquery, variables))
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

    use super::{field_of, no_field, BodyScope, Row, RowField, TriggerValues};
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
        /// The variables that the expression reads, with the names that it
        /// writes them with, such as `x` or `b.x`. [Expression::checked]
        /// writes a read of each in place of its name.
        variables: Vec<(Vec<String>, VariableRead)>,
    }

    /// A variable that an expression reads.
    #[derive(Debug, Clone, Copy)]
    pub(super) enum VariableRead {
        /// A variable that a block declares, with the number of its datum.
        Declared(i32),
        /// The TG_ variable with this promise, whose value is a constant. A
        /// TG_ variable that the body assigns is a variable that a block
        /// around the body declares.
        Trigger(PLpgSqlPromiseType),
    }

    impl Expression {
        /// The expression, as text when it is an untyped literal, such as
        /// `'12'` or `'12'::unknown`.
        pub(super) fn with_untyped_literal_as_text(mut self) -> Self {
            let untyped = match &self.expr {
                ast::Expr::Literal(ast::Literal::String(_)) => true,
                // Only a literal can be cast to unknown.
                ast::Expr::Cast {
                    type_name: Some(ty),
                    ..
                } => {
                    ty.name == "unknown"
                        && ty.size.is_none()
                        && ty.array_dimensions == 0
                        && ty
                            .namespace
                            .as_deref()
                            .is_none_or(|schema| schema == "pg_catalog")
                }
                _ => false,
            };
            if untyped {
                let literal =
                    std::mem::replace(&mut self.expr, ast::Expr::Literal(ast::Literal::Null));
                let text = ast::Type {
                    namespace: Some("pg_catalog".to_string()),
                    name: "text".to_string(),
                    size: None,
                    array_dimensions: 0,
                };
                self.expr = ast::Expr::Cast {
                    expr: Box::new(literal),
                    type_name: Some(text),
                };
            }
            self
        }

        pub(super) fn new(
            expr: ast::Expr,
            reads: Vec<RowField>,
            has_subquery: bool,
            variables: Vec<(Vec<String>, VariableRead)>,
        ) -> Self {
            Self {
                expr,
                reads,
                has_subquery,
                variables,
            }
        }

        /// The expression, for a trigger body in `scope` on `table`, with a
        /// read of each variable in the place of its name. Core compiles the
        /// body when it prepares a statement that fires the trigger, and the
        /// expression is checked then. PostgreSQL finds a field that NEW or
        /// OLD does not have when the expression runs. tursopg finds it when
        /// it prepares the statement, so that statement fails also when no
        /// row fires the trigger.
        pub(super) fn checked(
            &self,
            scope: &BodyScope<'_>,
            table: &BTreeTable,
        ) -> Result<ast::Expr> {
            let trigger = scope.values.trigger;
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
            let volatility = match scope.volatility {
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
            // The compiler refuses a variable in a query, so the walk does not
            // need to enter queries.
            let mut value = self.expr.clone();
            turso_core::walk_expr_mut(&mut value, &mut |expr: &mut ast::Expr| {
                let read = match &*expr {
                    ast::Expr::Id(name) => self.read(&[name.as_str()]),
                    ast::Expr::Qualified(label, name) => {
                        self.read(&[label.as_str(), name.as_str()])
                    }
                    _ => None,
                };
                let Some(read) = read else {
                    return Ok(WalkControl::Continue);
                };
                *expr = match read {
                    VariableRead::Declared(dno) => scope.variable(dno).1.clone(),
                    VariableRead::Trigger(promise) => variable_value(promise, scope.values)?,
                };
                Ok(WalkControl::SkipChildren)
            })?;
            Ok(value)
        }

        /// What the expression reads with the names `names`, when they name
        /// a variable.
        fn read(&self, names: &[&str]) -> Option<VariableRead> {
            self.variables
                .iter()
                .find(|(variable, _)| {
                    variable
                        .iter()
                        .map(String::as_str)
                        .eq(names.iter().copied())
                })
                .map(|(_, read)| *read)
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
