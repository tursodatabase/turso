//! Triggers aimed at foreign keys: a CREATE TRIGGER on the parent or the
//! child of a foreign key whose body writes to the other table of it. A
//! trigger's writes run inside the statement that fires it, so they change
//! what that statement's foreign key checks and actions find.
//!
//! Everything here follows `ForeignKeyConfig::key_table_trigger_probability`.
//! With the default config nothing here runs and no RNG draw happens.

use crate::SqlGen;
use crate::ast::{
    BinOp, ConflictClause, CreateTriggerStmt, DeleteStmt, Expr, InsertStmt, Literal, RaiseAction,
    SelectColumn, SelectStmt, TriggerEvent, TriggerStmt, TriggerTiming, UpdateStmt,
};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::fk_shape::FkShape;
use crate::generate::foreign_key::{
    copy_passes_type_check, generate_column_value, with_checked_type,
};
use crate::generate::stmt::{
    Write, trigger_write_hides_set_null_check, with_rowid_value, without_conflict_gap,
    without_replace_in_trigger_body,
};
use crate::known_gap::KnownGap;
use crate::policy::Dialect;
use crate::schema::{ColumnDef, Schema, Table};

/// How a trigger on a key table writes to the other table of the foreign
/// key.
#[derive(Debug, Clone, Copy)]
enum KeyTrigger {
    /// BEFORE DELETE on the parent: delete the children of the old row, so
    /// that a RESTRICT or NO ACTION key no longer blocks the delete.
    DeleteChildrenOfDeletedParent,
    /// AFTER INSERT on the child: insert the parent row that the new row
    /// references, before the statement checks the foreign key.
    InsertParentOfNewChild,
    /// AFTER INSERT or UPDATE on the child: change the key of the parent row
    /// that the child references, which runs the ON UPDATE actions of every
    /// foreign key to it.
    UpdateParentKeyOfChild,
    /// BEFORE UPDATE on the parent, WHEN the new key has a given value:
    /// `SELECT RAISE(...)`, so that some parent key changes fail or are
    /// skipped.
    RaiseOnParentKeyUpdate,
}

impl KeyTrigger {
    const ALL: [KeyTrigger; 4] = [
        KeyTrigger::DeleteChildrenOfDeletedParent,
        KeyTrigger::InsertParentOfNewChild,
        KeyTrigger::UpdateParentKeyOfChild,
        KeyTrigger::RaiseOnParentKeyUpdate,
    ];

    /// The table of `link` that the body of the trigger writes.
    fn written_table<'a>(self, link: &KeyLink<'a>) -> Option<&'a Table> {
        match self {
            KeyTrigger::DeleteChildrenOfDeletedParent => Some(link.child),
            KeyTrigger::InsertParentOfNewChild | KeyTrigger::UpdateParentKeyOfChild => {
                Some(link.parent)
            }
            KeyTrigger::RaiseOnParentKeyUpdate => None,
        }
    }
}

/// A foreign key whose child and parent tables and columns all exist.
struct KeyLink<'a> {
    child: &'a Table,
    child_columns: &'a [String],
    parent: &'a Table,
    /// The parent columns, in the order of `child_columns`.
    parent_columns: Vec<&'a ColumnDef>,
    /// Whether the key is `DEFERRABLE INITIALLY DEFERRED`.
    deferred: bool,
}

impl KeyLink<'_> {
    /// Whether a copy of a child value to its parent column can fail the
    /// type check of that column (see `copy_passes_type_check`).
    fn copy_can_fail(&self) -> bool {
        self.child_columns
            .iter()
            .zip(&self.parent_columns)
            .any(|(child, parent)| !copy_passes_type_check(self.parent, parent, self.child, child))
    }
}

/// A trigger on the parent or the child of a foreign key (`KeyTrigger`), in
/// SQLite only. It is made with
/// `ForeignKeyConfig::key_table_trigger_probability`, and always while the
/// run must reach `FkShape::TriggerOnKeyTable` and the schema lacks it.
/// `None` when no trigger is wanted or no foreign key can have one.
pub(super) fn generate_key_table_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Option<CreateTriggerStmt> {
    let policy = generator.policy();
    let probability = policy.foreign_key_config.key_table_trigger_probability;
    if policy.dialect != Dialect::Sqlite || probability <= 0.0 {
        return None;
    }
    let schema = generator.schema();
    let links = trigger_links(schema);
    if links.is_empty() {
        return None;
    }
    let shape = FkShape::TriggerOnKeyTable;
    let missing = policy.foreign_key_config.build_missing_shapes
        && shape.applies_to(policy.dialect)
        && !shape.is_present(schema, policy.dialect);
    if !missing && !ctx.gen_bool_with_prob(probability) {
        return None;
    }
    let link = ctx.choose(&links)?;
    // While the policy avoids [`KnownGap::ReplaceOrUpsertSkipsCheckInSqlite`],
    // a body does not write a table for which
    // `trigger_write_hides_set_null_check` holds. RAISE writes nothing, so
    // a kind stays.
    let gap = KnownGap::ReplaceOrUpsertSkipsCheckInSqlite;
    let mut kinds = KeyTrigger::ALL.to_vec();
    if policy.avoids(gap) {
        kinds.retain(|kind| {
            !kind
                .written_table(link)
                .is_some_and(|table| trigger_write_hides_set_null_check(schema, table))
        });
        if kinds.len() < KeyTrigger::ALL.len() {
            ctx.record_avoided_gap(gap);
        }
    }
    // While the policy avoids
    // [`KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite`], a body does
    // not copy a child value to a parent column with a checked type when the
    // value can fail the check: the body runs after the statement wrote the
    // child row. The check of an immediate key counts as one that ends the
    // statement with ABORT, so only a deferred key needs this.
    let types_gap = KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite;
    if policy.avoids(types_gap) && link.deferred && link.copy_can_fail() {
        let candidates = kinds.len();
        kinds.retain(|kind| !matches!(kind, KeyTrigger::InsertParentOfNewChild));
        if kinds.len() < candidates {
            ctx.record_avoided_gap(types_gap);
        }
    }
    let kind = *ctx.choose(&kinds)?;
    Some(ctx.in_trigger_body(|ctx| build_trigger(generator, ctx, link, kind)))
}

/// The foreign keys that a trigger can serve: their tables are in the main
/// or the temp database. A trigger body names tables without their
/// database, and a non-TEMP trigger cannot target a table of an attached
/// database by an unqualified name, so foreign keys in `aux` are left out.
fn trigger_links(schema: &Schema) -> Vec<KeyLink<'_>> {
    let mut links = Vec::new();
    for child in &schema.tables {
        if !matches!(child.database.as_deref(), None | Some("temp")) {
            continue;
        }
        for fk in &child.foreign_keys {
            let (Some(parent), Some(names)) = (schema.parent_of(fk), schema.referenced_columns(fk))
            else {
                continue;
            };
            let parent_columns: Option<Vec<&ColumnDef>> = names
                .iter()
                .map(|name| parent.columns.iter().find(|c| &c.name == name))
                .collect();
            if let Some(parent_columns) = parent_columns
                .filter(|columns| !columns.is_empty() && columns.len() == fk.columns.len())
            {
                links.push(KeyLink {
                    child,
                    child_columns: &fk.columns,
                    parent,
                    parent_columns,
                    deferred: fk.deferred,
                });
            }
        }
    }
    links
}

fn build_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    link: &KeyLink,
    kind: KeyTrigger,
) -> CreateTriggerStmt {
    let parent_names: Vec<String> = link.parent_columns.iter().map(|c| c.name.clone()).collect();
    let (target, timing, event, when_clause, body) = match kind {
        KeyTrigger::DeleteChildrenOfDeletedParent => {
            let delete = DeleteStmt {
                with_clause: None,
                table: link.child.name.clone(),
                where_clause: key_match(ctx, link.child_columns, "OLD", &parent_names),
            };
            (
                link.parent,
                TriggerTiming::Before,
                TriggerEvent::Delete,
                None,
                TriggerStmt::Delete(delete),
            )
        }
        KeyTrigger::InsertParentOfNewChild => (
            link.child,
            TriggerTiming::After,
            TriggerEvent::Insert,
            references_a_parent(ctx, link.child_columns),
            TriggerStmt::Insert(insert_parent(generator, ctx, link, parent_names)),
        ),
        KeyTrigger::UpdateParentKeyOfChild => {
            let update = update_parent_key(generator, ctx, link, &parent_names);
            let event = if ctx.gen_bool() {
                TriggerEvent::Insert
            } else {
                TriggerEvent::Update(Vec::new())
            };
            (
                link.child,
                TriggerTiming::After,
                event,
                references_a_parent(ctx, link.child_columns),
                TriggerStmt::Update(update),
            )
        }
        KeyTrigger::RaiseOnParentKeyUpdate => {
            let column = link.parent_columns[ctx.gen_range(link.parent_columns.len())];
            let config = &generator.policy().trigger_config;
            let columns = if ctx.gen_bool_with_prob(config.update_of_columns_probability) {
                vec![column.name.clone()]
            } else {
                Vec::new()
            };
            let when = new_value_equals(generator, ctx, link.parent, column);
            (
                link.parent,
                TriggerTiming::Before,
                TriggerEvent::Update(columns),
                Some(when),
                TriggerStmt::Select(Box::new(select_raise(ctx))),
            )
        }
    };
    let policy = generator.policy();
    CreateTriggerStmt {
        name: format!(
            "trg_{}_{}",
            target.name,
            ctx.gen_range(policy.identifier_config.name_suffix_range)
        ),
        table: target.name.clone(),
        timing,
        event,
        for_each_row: true,
        when_clause,
        body: vec![body],
        if_not_exists: ctx.gen_bool_with_prob(policy.trigger_config.if_not_exists_probability),
        temporary: target.database.as_deref() == Some("temp"),
    }
}

/// `INSERT INTO parent (key columns, other required columns) VALUES
/// (NEW.child columns, values)`, sometimes with OR IGNORE or OR REPLACE.
/// REPLACE deletes a conflicting parent row, which runs its ON DELETE
/// actions. Columns without a default that must hold a value get one, so
/// that the insert can succeed.
fn insert_parent<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    link: &KeyLink,
    mut columns: Vec<String>,
) -> InsertStmt {
    let mut row: Vec<Expr> = link
        .child_columns
        .iter()
        .map(|child_column| row_value(ctx, "NEW", child_column))
        .collect();
    for column in &link.parent.columns {
        let required = (!column.nullable || column.primary_key) && column.default.is_none();
        if required && !columns.contains(&column.name) {
            let lit = generate_column_value(generator, ctx, link.parent, column);
            let lit = with_rowid_value(ctx, generator.policy(), link.parent, column, lit);
            let lit = with_checked_type(ctx, generator.policy(), link.parent, column, lit);
            columns.push(column.name.clone());
            row.push(Expr::literal(ctx, lit));
        }
    }
    let conflicts = [
        None,
        Some(ConflictClause::Ignore),
        Some(ConflictClause::Replace),
    ];
    let conflict = ctx.choose(&conflicts).copied().flatten();
    let policy = generator.policy();
    let schema = generator.schema();
    let conflict = without_conflict_gap(ctx, policy, schema, link.parent, conflict, Write::Insert);
    ctx.remember_trigger_insert_target(link.parent.qualified_name());
    InsertStmt {
        with_clause: None,
        table: link.parent.name.clone(),
        columns,
        values: vec![row],
        conflict: without_replace_in_trigger_body(ctx, policy, conflict),
        upsert: None,
    }
}

/// `UPDATE parent SET key column = value WHERE parent key = NEW.child key`.
fn update_parent_key<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    link: &KeyLink,
    parent_names: &[String],
) -> UpdateStmt {
    let column = link.parent_columns[ctx.gen_range(link.parent_columns.len())];
    let lit = generate_column_value(generator, ctx, link.parent, column);
    let lit = with_checked_type(ctx, generator.policy(), link.parent, column, lit);
    let value = Expr::literal(ctx, lit);
    UpdateStmt {
        with_clause: None,
        table: link.parent.name.clone(),
        alias: None,
        sets: vec![(column.name.clone(), value)],
        from: None,
        joins: Vec::new(),
        where_clause: key_match(ctx, parent_names, "NEW", link.child_columns),
        conflict: None,
        returning: None,
        not_indexed: false,
    }
}

/// `NEW.column = value`, with a value that `column` takes in generated
/// writes.
fn new_value_equals<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    column: &ColumnDef,
) -> Expr {
    let new_value = row_value(ctx, "NEW", &column.name);
    let lit = generate_column_value(generator, ctx, table, column);
    let value = Expr::literal(ctx, lit);
    Expr::binary_op(ctx, new_value, BinOp::Eq, value)
}

/// `SELECT RAISE(...)`: IGNORE skips the row's update, ABORT fails the
/// statement, ROLLBACK fails it and ends the transaction. FAIL is left out:
/// it keeps the rows that a multi-row statement changed before, and the
/// engines may visit the rows in another order.
fn select_raise(ctx: &mut Context) -> SelectStmt {
    const MESSAGE: &str = "parent key change refused";
    let actions = [
        RaiseAction::Ignore,
        RaiseAction::Abort(MESSAGE.to_string()),
        RaiseAction::Rollback(MESSAGE.to_string()),
    ];
    let action = ctx.choose(&actions).cloned().unwrap_or(RaiseAction::Ignore);
    SelectStmt {
        with_clause: None,
        distinct: false,
        columns: vec![SelectColumn {
            expr: Expr::raise(ctx, action),
            alias: None,
        }],
        from: None,
        joins: Vec::new(),
        where_clause: None,
        group_by: None,
        compounds: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    }
}

/// `columns[0] = row.row_columns[0] AND ...`, where `row` is NEW or OLD.
fn key_match(
    ctx: &mut Context,
    columns: &[String],
    row: &str,
    row_columns: &[String],
) -> Option<Expr> {
    let equalities: Vec<Expr> = columns
        .iter()
        .zip(row_columns)
        .map(|(column, row_column)| {
            let left = Expr::column_ref(ctx, None, column.clone());
            let right = row_value(ctx, row, row_column);
            Expr::binary_op(ctx, left, BinOp::Eq, right)
        })
        .collect();
    all_of(ctx, equalities)
}

/// `NEW.columns[0] IS NOT NULL AND ...`: the new row references a parent.
fn references_a_parent(ctx: &mut Context, columns: &[String]) -> Option<Expr> {
    let checks: Vec<Expr> = columns
        .iter()
        .map(|column| {
            let value = row_value(ctx, "NEW", column);
            let null = Expr::literal(ctx, Literal::Null);
            Expr::binary_op(ctx, value, BinOp::IsNot, null)
        })
        .collect();
    all_of(ctx, checks)
}

fn all_of(ctx: &mut Context, conditions: Vec<Expr>) -> Option<Expr> {
    conditions
        .into_iter()
        .reduce(|all, condition| Expr::binary_op(ctx, all, BinOp::And, condition))
}

fn row_value(ctx: &mut Context, row: &str, column: &str) -> Expr {
    Expr::column_ref(ctx, Some(row.to_string()), column.to_string())
}
