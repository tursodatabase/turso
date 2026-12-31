//! Trigger functions in PL/pgSQL.
//!
//! The PL/pgSQL compiler of PostgreSQL in libpg_query gives the parse tree of
//! a function, which the parser keeps in `FunctionBody::Plpgsql`. This module
//! decides from the tree which bodies tursopg can run. It also writes the body
//! of a trigger that executes a trigger function into the [`TriggerBodyBuilder`]
//! of core, with the public methods of the builder.
//!
//! tursopg runs a body that is one block of assignments to columns of NEW,
//! such as `NEW.b := NEW.a * 10`, and of `RETURN NEW`, `RETURN OLD` and
//! `RETURN NULL` statements, without variables and without an EXCEPTION
//! section. CREATE FUNCTION refuses the other bodies with
//! feature_not_supported.

use serde_json::Value;
use turso_core::ast::{self, TriggerEvent, TriggerTime};
use turso_core::schema::{BTreeTable, Column, Trigger};
use turso_core::trigger_body::TriggerBodyBuilder;
use turso_core::{LimboError, Result};
use turso_pg_parser::errcodes::ERRCODE_UNDEFINED_COLUMN;
use turso_pg_parser::pg_query::protobuf::node::Node;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_datum::Node as Datum;
use turso_pg_parser::pg_query::protobuf::p_lpg_sql_stmt::Node as Statement;
use turso_pg_parser::pg_query::protobuf::{
    Node as Tree, PLpgSqlExpr, PLpgSqlFunction, PLpgSqlStmtAssign, PLpgSqlStmtReturn,
};
use turso_pg_parser::translator::{is_system_column, FunctionVolatility};

use crate::error::{not_supported, sql_parse_error, sqlstate_error};

/// A trigger function in the form that tursopg runs: the assignments to the
/// columns of NEW that its body makes, in their order, and the row that it
/// returns. This is the compiled form of a trigger function, which the
/// definition of the function keeps.
#[derive(Debug, Clone)]
pub(crate) struct TriggerFunction {
    assignments: Vec<Assignment>,
    returned: ReturnedRow,
}

/// The row that a trigger function returns to the statement that fires its
/// trigger: the value of the first RETURN of the body, which ends the
/// function.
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

/// An expression of the body of a trigger function, such as the value of an
/// assignment.
#[derive(Debug, Clone)]
struct Expression {
    /// The expression, in which `NEW.x` and `OLD.x` are qualified names. The
    /// builder of the body reads them as the columns of the rows of the
    /// trigger.
    expr: ast::Expr,
    /// The fields of NEW and OLD that the expression reads, in the order of
    /// the text.
    reads: Vec<RowField>,
    /// Whether the expression has a subquery.
    has_subquery: bool,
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

/// Writes into `builder` the body of `trigger`, whose function is
/// `function`, with the volatility `volatility`: the assignments of the
/// function, and then the RETURN. The row that the function returns decides
/// what the statement does with the row, as in PostgreSQL. In PostgreSQL,
/// OLD is NULL in an INSERT trigger, and NEW is NULL in a DELETE trigger.
pub(crate) fn write_trigger_body(
    function: &TriggerFunction,
    volatility: FunctionVolatility,
    trigger: &Trigger,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    // The value that an AFTER trigger returns does not change the row.
    assert!(
        trigger.time == TriggerTime::Before,
        "tursopg stores only BEFORE triggers in pg_trigger"
    );
    for assignment in &function.assignments {
        write_assignment(assignment, volatility, trigger, builder)?;
    }
    let returned = function.returned;
    match (&trigger.event, returned) {
        (TriggerEvent::UpdateOf(_), _) => {
            unreachable!("a trigger of pg_trigger has the columns of UPDATE OF in tgattr")
        }
        // The statement writes or deletes the row.
        (TriggerEvent::Insert | TriggerEvent::Update, ReturnedRow::New)
        | (TriggerEvent::Delete, ReturnedRow::Old) => Ok(()),
        (TriggerEvent::Update, ReturnedRow::Old) => keep_old_row(trigger, builder),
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
        | (_, ReturnedRow::Null) => {
            builder.append_skip_row();
            Ok(())
        }
    }
}

/// Writes `assignment` into `builder`, the body of `trigger`, whose function
/// has the volatility `volatility`.
fn write_assignment(
    assignment: &Assignment,
    volatility: FunctionVolatility,
    trigger: &Trigger,
    builder: &mut TriggerBodyBuilder<'_>,
) -> Result<()> {
    let table = builder.table();
    // PostgreSQL reads the target before the value.
    let column = field_of(table, Row::New, &assignment.column)?;
    check_expression(&assignment.value, volatility, trigger, table)?;
    // In PostgreSQL, NEW is a NULL row in a DELETE trigger, and an
    // assignment to a field makes it a row that is not NULL. The body of a
    // DELETE trigger in core has no NEW row.
    if trigger.event == TriggerEvent::Delete {
        return Err(not_supported(format!(
            "an assignment to NEW in BEFORE DELETE trigger \"{}\"",
            trigger.name
        )));
    }
    // FIXME(pg-rowid): A trigger cannot set the rowid alias column, which an
    // integer primary key is in tursopg. A way for the body to set the rowid
    // of the row replaces this refusal.
    if column.is_rowid_alias() {
        return Err(not_supported(format!(
            "an assignment to the integer primary key NEW.{} in trigger \"{}\"",
            column.name, trigger.name
        )));
    }
    builder.append_new_row_assignment(
        &ast::Name::exact(column.name.clone()),
        assignment.value.expr.clone(),
    )
}

/// Checks `expression`, an expression of the body of `trigger`, whose
/// function has the volatility `volatility`, when core compiles the body for
/// a statement that fires the trigger. Each expression of the body goes
/// through this check. PostgreSQL finds a field that NEW or OLD does not have
/// when the expression runs. tursopg finds it when it prepares the
/// statement, so that statement fails also when no row fires the trigger.
fn check_expression(
    expression: &Expression,
    volatility: FunctionVolatility,
    trigger: &Trigger,
    table: &BTreeTable,
) -> Result<()> {
    let reads = expression
        .reads
        .iter()
        .map(|read| {
            if !read.has_datum {
                return Err(no_field(read.row, &read.field));
            }
            Ok((read.row, field_of(table, read.row, &read.field)?))
        })
        .collect::<Result<Vec<_>>>()?;
    // In PostgreSQL, OLD is a NULL row in an INSERT trigger, and each of its
    // fields is NULL. The body of an INSERT trigger in core has no OLD row.
    if trigger.event == TriggerEvent::Insert && reads.iter().any(|(row, _)| *row == Row::Old) {
        return Err(not_supported(format!(
            "a read of OLD in BEFORE INSERT trigger \"{}\"",
            trigger.name
        )));
    }
    // FIXME(pg-triggers): In PostgreSQL, NEW holds NULL for a stored
    // generated column in a BEFORE trigger, because the statement computes
    // the column after its BEFORE triggers. Core does the same in this
    // dialect (see WriteFacts::computes_generated_columns_before_triggers),
    // so this refusal is stricter than PostgreSQL. Without it, the trigger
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
    // FIXME(pg-snapshot): A function that is not VOLATILE reads the tables
    // as the statement that fires the trigger found them, and does not see
    // the rows that the statement wrote before. A subquery in core reads
    // these rows. A subquery that reads the snapshot of the statement
    // replaces this refusal.
    let volatility = match volatility {
        FunctionVolatility::Volatile => None,
        FunctionVolatility::Stable => Some("STABLE"),
        FunctionVolatility::Immutable => Some("IMMUTABLE"),
    };
    if let Some(volatility) = volatility.filter(|_| expression.has_subquery) {
        return Err(not_supported(format!(
            "a subquery in trigger \"{}\", whose function is {volatility},",
            trigger.name
        )));
    }
    Ok(())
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
/// value in OLD. A later trigger reads these values in NEW. The body leaves
/// out a generated column, which the statement computes after the BEFORE
/// triggers.
fn keep_old_row(trigger: &Trigger, builder: &mut TriggerBodyBuilder<'_>) -> Result<()> {
    let table = builder.table();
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
    let mut assignments = Vec::new();
    let mut returned = None;
    for statement in &block.body {
        let statement = statement.node.as_ref().ok_or_else(|| {
            LimboError::InternalError("a PL/pgSQL statement without a kind".into())
        })?;
        match statement {
            Statement::StmtReturn(stmt) => {
                let row = row_of_return(function, stmt)?.ok_or_else(|| {
                    not_supported("a RETURN of a value other than NEW, OLD or NULL")
                })?;
                // The first RETURN ends the function.
                returned.get_or_insert(row);
            }
            Statement::StmtAssign(stmt) => {
                let assignment = compile_assignment(function, stmt)?;
                // The statements after the first RETURN do not run.
                if returned.is_none() {
                    assignments.push(assignment);
                }
            }
            other => return Err(not_supported(statement_name(other))),
        }
    }
    // PostgreSQL accepts a body without RETURN, and fails with 2F005 when
    // the function ends without RETURN. Only a RETURN ends a body that
    // tursopg runs, so a body without RETURN always ends without one.
    let returned = returned.ok_or_else(|| not_supported("a body without RETURN"))?;
    Ok(TriggerFunction {
        assignments,
        returned,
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

/// Compiles `expr`, an expression of `function` whose parse tree is `tree`.
/// Each expression of the body goes through this function. Refuses an
/// expression that reads another variable of the function, the whole row
/// NEW or OLD, a system column of NEW or OLD, or a parameter.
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
    for_each_field(&tree, &mut |name, field| match name {
        "ColumnRef" => references.push((field["location"].as_i64(), column_names(field))),
        "ParamRef" => has_parameter = true,
        "SubLink" => has_subquery = true,
        // A table, a query or a function in FROM has the alias, else a table
        // has its name.
        "aliasname" => names_a_row |= is_row_name(field),
        "RangeVar" if field["alias"].is_null() => names_a_row |= is_row_name(&field["relname"]),
        "SelectStmt" => sorts_by_output_name |= sorts_by_name_of_row_field(field),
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
    // The variables of a trigger function without DECLARE: NEW, OLD, FOUND
    // and the TG_ variables.
    let variables: Vec<&str> = function
        .datums
        .iter()
        .filter_map(|datum| match datum.node.as_ref()? {
            Datum::Var(variable) => Some(variable.refname.as_str()),
            Datum::Rec(row) => Some(row.refname.as_str()),
            Datum::Row(row) => Some(row.refname.as_str()),
            Datum::Recfield(_) => None,
        })
        .collect();
    references.sort_by_key(|(location, _)| *location);
    let mut fields = Vec::new();
    for (_, names) in references {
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
            // names as a block label and a variable. Both are variables that
            // tursopg cannot read.
            (None, [first, ..]) if variables.contains(&first.as_str()) => {
                return Err(not_supported(&format!("a read of the variable {first}")))
            }
            (None, [_, second, ..]) if variables.contains(&second.as_str()) => {
                return Err(not_supported(&format!(
                    "a read of the variable {second} with a block label"
                )))
            }
            (None, _) => {}
        }
    }
    Ok(Expression {
        expr,
        reads: fields,
        has_subquery,
    })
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

/// Whether core reads the qualifier `name` as the row NEW or OLD: new or old
/// in any case of its ASCII letters.
fn is_row_qualifier(name: &str) -> bool {
    name.eq_ignore_ascii_case("new") || name.eq_ignore_ascii_case("old")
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
