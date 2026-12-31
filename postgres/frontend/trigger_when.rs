//! The WHEN condition of a trigger of `pg_trigger`.
//!
//! `CREATE TRIGGER` checks the condition as `CreateTriggerFiringOn` of
//! PostgreSQL does. Core binds and types it with the rows `old` and `new` of
//! the table in scope ([`AnalyzedExpression::TriggerWhen`]), as PostgreSQL adds
//! them to the range table. `pg_trigger.tgqual` stores the typed tree
//! ([`NodeTree`]), which has the number of each column, so it does not change
//! when a column gets a new name or when a column before it is dropped.

use std::sync::Arc;

use turso_core::ast::{self, Expr, TableInternalId};
use turso_core::dialect::Refusal;
use turso_core::schema::{BTreeTable, Table};
use turso_core::{
    AnalyzedExpression, CmdContext, Connection, LimboError, Result, WalkControl, MAIN_DB_ID,
};
use turso_pg_parser::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_OBJECT_DEFINITION, ERRCODE_UNDEFINED_PARAMETER,
    ERRCODE_UNDEFINED_TABLE,
};

use crate::classes::RelationClass;
use crate::depends::ExpressionUses;
use crate::error::{not_supported, sqlstate_error, sqlstate_error_with_hint};
use crate::node_tree::NodeTree;
use crate::refusal::refusal_error;

/// Checks the WHEN condition `when` of a trigger on `event` of the table of
/// `class`, as CreateTriggerFiringOn of PostgreSQL does, and types it.
/// Returns the typed tree that `pg_trigger.tgqual` stores, and what the
/// condition uses.
pub(crate) fn check_when(
    ctx: &CmdContext<'_>,
    class: &RelationClass,
    event: &ast::TriggerEvent,
    when: &Expr,
) -> Result<(NodeTree, ExpressionUses)> {
    let table = class
        .engine_name
        .as_deref()
        .and_then(|name| ctx.schema.get_btree_table(class.relnamespace, name))
        .expect("the schema has the table of a class row");
    refuse_unbindable(ctx, class, event, when)?;
    let analyzed = ctx.analyze_new_expression(
        class.relnamespace,
        AnalyzedExpression::TriggerWhen(&Table::BTree(Arc::clone(&table))),
        when,
    )?;
    check_reads(event, &table, &analyzed)?;
    let stored = NodeTree::of_analyzed(analyzed, table.columns(), &class.columns)?;
    // pg_get_triggerdef, and thus pg_dump, must give the statement of each
    // trigger. A condition that the port of ruleutils cannot print fails here
    // with 0A000, and not later.
    when_text(ctx.connection, class.oid, &stored, false)?;
    let uses = ExpressionUses::of(&stored);
    Ok((stored, uses))
}

/// Refuses what core cannot bind in `when`, or refuses with another error than
/// PostgreSQL.
// FIXME(pg-parse-relation): the binder of core has one error for each unknown qualifier, and
// errorMissingRTE of PostgreSQL has three. This check of the qualifiers comes before the bind, so
// for a condition with two errors it can report the second one. An errorMissingRTE in the binder,
// which knows the tables in scope, would replace it.
fn refuse_unbindable(
    ctx: &CmdContext<'_>,
    class: &RelationClass,
    event: &ast::TriggerEvent,
    when: &Expr,
) -> Result<()> {
    turso_core::walk_expr(when, &mut |node: &Expr| {
        match node {
            Expr::Subquery(_) | Expr::Exists(_) | Expr::InSelect { .. } => {
                return Err(subquery_error());
            }
            Expr::Unresolved(node) => {
                if let ast::Unresolved::ArraySubLink(_) = &**node {
                    return Err(subquery_error());
                }
            }
            Expr::Parameter(parameter) => {
                return Err(sqlstate_error(
                    ERRCODE_UNDEFINED_PARAMETER,
                    format!("there is no parameter ${}", parameter.index),
                    None,
                ));
            }
            Expr::Qualified(qualifier, column) => {
                let Some(row) = row_named(qualifier.as_str()) else {
                    return Err(undefined_qualifier(
                        class,
                        qualifier.as_str(),
                        column.as_str(),
                    ));
                };
                if turso_pg_parser::translator::is_system_column(column.as_str()) {
                    return Err(system_column_error(event, row));
                }
            }
            Expr::DoublyQualified(schema, qualifier, column) => {
                return Err(doubly_qualified_error(
                    ctx,
                    class,
                    schema.as_str(),
                    qualifier.as_str(),
                    column.as_str(),
                ))
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// The row that the name `name` in a condition names. The parser puts an
/// unquoted `NEW` in lowercase, and `"NEW"` names no row.
fn row_named(name: &str) -> Option<TableInternalId> {
    match name {
        "old" => Some(TableInternalId::OLD_ROW),
        "new" => Some(TableInternalId::NEW_ROW),
        _ => None,
    }
}

fn subquery_error() -> LimboError {
    sqlstate_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "cannot use subquery in trigger WHEN condition",
        None,
    )
}

/// The error for a system column of `row`, such as `NEW.ctid`.
fn system_column_error(event: &ast::TriggerEvent, row: TableInternalId) -> LimboError {
    if let Err(error) = check_row(event, row) {
        return error;
    }
    if row == TableInternalId::NEW_ROW {
        return sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "BEFORE trigger's WHEN condition cannot reference NEW system columns",
            None,
        );
    }
    // FIXME(pg-system-columns): a table of tursopg has no system columns. PostgreSQL
    // reads them in OLD.
    not_supported("a system column in a trigger WHEN condition")
}

/// PostgreSQL's error for `schema.qualifier.column`. The rows have the names
/// `old` and `new` without a schema, so no such name reads a column.
fn doubly_qualified_error(
    ctx: &CmdContext<'_>,
    class: &RelationClass,
    schema: &str,
    qualifier: &str,
    column: &str,
) -> LimboError {
    if row_named(qualifier).is_some() {
        return sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("invalid reference to FROM-clause entry for table \"{qualifier}\""),
            Some(format!(
                "There is an entry for table \"{qualifier}\", but it cannot be referenced from this part of the query."
            )),
        );
    }
    let names_table = crate::session::relation_lookup_namespaces(ctx.connection, Some(schema))
        .iter()
        .any(|namespace| {
            namespace.database_id() == MAIN_DB_ID && namespace.target.id == class.relnamespace
        });
    if names_table {
        return undefined_qualifier(class, qualifier, column);
    }
    refusal_error(Refusal::UnknownQualifier {
        table: qualifier,
        column,
    })
}

/// PostgreSQL's error for `qualifier.column`, where `qualifier` is neither
/// `old` nor `new`.
fn undefined_qualifier(class: &RelationClass, qualifier: &str, column: &str) -> LimboError {
    if qualifier == class.relname {
        return sqlstate_error_with_hint(
            ERRCODE_UNDEFINED_TABLE,
            format!("invalid reference to FROM-clause entry for table \"{qualifier}\""),
            "Perhaps you meant to reference the table alias \"old\".",
        );
    }
    refusal_error(Refusal::UnknownQualifier {
        table: qualifier,
        column,
    })
}

/// Checks the columns that the typed condition `when` reads in the rows of a
/// BEFORE trigger FOR EACH ROW on `event` of `table`, as CreateTriggerFiringOn
/// of PostgreSQL does after it typed the condition.
fn check_reads(event: &ast::TriggerEvent, table: &BTreeTable, when: &Expr) -> Result<()> {
    turso_core::walk_expr(when, &mut |node: &Expr| {
        if let Expr::Typed(typed) = node {
            if let ast::Typed::WholeRow { table: row, .. } = &**typed {
                check_whole_row(event, table, *row)?;
                return Ok(WalkControl::SkipChildren);
            }
        }
        if let Expr::Column {
            table: row, column, ..
        } = node
        {
            check_row(event, *row)?;
            let column = &table.columns()[*column];
            if *row == TableInternalId::NEW_ROW && column.is_generated() {
                return Err(generated_column_error(format!(
                    "Column \"{}\" is a generated column.",
                    column.name
                )));
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Checks a reference to the whole row `row` as [`check_reads`] checks a column.
fn check_whole_row(
    event: &ast::TriggerEvent,
    table: &BTreeTable,
    row: TableInternalId,
) -> Result<()> {
    check_row(event, row)?;
    let mut columns = table.columns().iter();
    if row == TableInternalId::NEW_ROW && columns.any(|column| column.is_generated()) {
        return Err(generated_column_error(
            "A whole-row reference is used and the table contains generated columns.".to_string(),
        ));
    }
    Ok(())
}

fn generated_column_error(detail: String) -> LimboError {
    sqlstate_error(
        ERRCODE_INVALID_OBJECT_DEFINITION,
        "BEFORE trigger's WHEN condition cannot reference NEW generated columns",
        Some(detail),
    )
}

/// Checks that a trigger on `event` has the row `row`.
fn check_row(event: &ast::TriggerEvent, row: TableInternalId) -> Result<()> {
    let message = match (event, row) {
        (ast::TriggerEvent::Insert, TableInternalId::OLD_ROW) => {
            "INSERT trigger's WHEN condition cannot reference OLD values"
        }
        (ast::TriggerEvent::Delete, TableInternalId::NEW_ROW) => {
            "DELETE trigger's WHEN condition cannot reference NEW values"
        }
        _ => return Ok(()),
    };
    Err(sqlstate_error(
        ERRCODE_INVALID_OBJECT_DEFINITION,
        message,
        None,
    ))
}

/// The text of the saved WHEN condition `when` of a trigger on the table
/// with the oid `relid`, as pg_get_triggerdef prints it: each column has the
/// name that it has now, after `new.` or `old.`.
pub(crate) fn when_text(
    conn: &Connection,
    relid: i64,
    when: &NodeTree,
    pretty: bool,
) -> Result<String> {
    let schema = conn.current_schema();
    let class = crate::classes::class_catalog(&schema)
        .and_then(|classes| classes.get_by_oid(relid))
        .expect("the table of a trigger has a class row");
    let table = class
        .engine_name
        .as_deref()
        .and_then(|name| schema.get_btree_table(class.relnamespace, name))
        .expect("the schema has the table of a trigger");
    crate::ruleutils::print_trigger_when(conn, when, &Table::BTree(table), &class.columns, pretty)
}
