//! INSTEAD OF triggers on views: CREATE TRIGGER ... INSTEAD OF {INSERT |
//! UPDATE [OF columns] | DELETE} ON a view. The body writes the tables that
//! the view reads with the NEW and OLD values of the row of the view, and
//! sometimes another view or a table that the view does not read.
//!
//! An UPDATE or DELETE of a view fires the trigger once for each row of the
//! view, in the order of the rows of the view's query, which the engines
//! may choose differently. So the statements of such a body find the rows
//! they write by a column of the view, and an INSERT, whose new rowids
//! would follow that order, is only in the body of an INSERT trigger, whose
//! rows come in the order of the statement.

use crate::SqlGen;
use crate::ast::{
    BinOp, ConflictClause, CreateTriggerStmt, DeleteStmt, Expr, InsertStmt, Literal, RaiseAction,
    SelectColumn, SelectStmt, TriggerEvent, TriggerEventKind, TriggerStmt, TriggerTiming,
    UpdateStmt,
};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::generate::fk_trigger::row_value;
use crate::generate::foreign_key::generate_column_value;
use crate::generate::literal::{generate_integer, generate_literal};
use crate::generate::stmt::avoids_second_temp_trigger;
use crate::generate::typed::{stored_literal_table_key, table_literal_key};
use crate::known_gap::KnownGap;
use crate::policy::Policy;
use crate::schema::{ColumnDef, DataType, Schema, Table, View};

/// The message of a `RAISE(ABORT, ...)` or `RAISE(ROLLBACK, ...)` in the body
/// of a trigger on a view.
pub const VIEW_RAISE_MESSAGE: &str = "view row refused";

/// The view that a new INSTEAD OF trigger is on: usually one that lacks a
/// trigger for some event. `None` when the schema has no readable view.
pub(super) fn choose_trigger_view(schema: &Schema, ctx: &mut Context) -> Option<View> {
    let views: Vec<&View> = schema.readable_views().collect();
    let lacking: Vec<&View> = views
        .iter()
        .copied()
        .filter(|view| !missing_events(schema, view).is_empty())
        .collect();
    let pool = if !lacking.is_empty() && ctx.gen_bool_with_prob(0.8) {
        &lacking
    } else {
        &views
    };
    ctx.choose(pool).map(|view| (*view).clone())
}

/// Generate `CREATE TRIGGER ... INSTEAD OF ... ON view`. A trigger of a TEMP
/// view is a TEMP trigger.
pub(super) fn generate_view_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
) -> CreateTriggerStmt {
    let policy = generator.policy();
    let config = &policy.trigger_config;
    ctx.require_prepare_agreement();
    // Usually the trigger is for an event that no trigger of the view is
    // for yet, so that more writes of views find a trigger.
    let missing = missing_events(generator.schema(), view);
    let weights = &config.event_weights;
    let events = [
        (TriggerEventKind::Insert, weights.insert),
        (TriggerEventKind::Update, weights.update),
        (TriggerEventKind::Delete, weights.delete),
    ];
    let event = if !missing.is_empty() && ctx.gen_bool_with_prob(0.8) {
        missing[ctx.gen_range(missing.len())]
    } else {
        let event_weights: Vec<u32> = events.iter().map(|(_, w)| *w).collect();
        ctx.weighted_index(&event_weights)
            .map_or(TriggerEventKind::Insert, |i| events[i].0)
    };
    let names: Vec<String> = view.columns.iter().map(|c| c.name.clone()).collect();
    let mut trigger_event = match event {
        TriggerEventKind::Insert => TriggerEvent::Insert,
        TriggerEventKind::Delete => TriggerEvent::Delete,
        TriggerEventKind::Update => {
            if ctx.gen_bool_with_prob(config.update_of_columns_probability) {
                TriggerEvent::Update(ctx.subsequence(&names, 1..=config.max_update_of_columns))
            } else {
                TriggerEvent::Update(Vec::new())
            }
        }
    };
    // A TEMP trigger can be on a view of the main database. A trigger of a
    // TEMP view is a TEMP trigger, and one of a view of `aux` is in `aux`.
    let temporary = match view.database.as_deref() {
        Some("temp") => true,
        None => {
            ctx.gen_bool_with_prob(0.2)
                && !avoids_second_temp_trigger(
                    generator,
                    ctx,
                    &view.name,
                    TriggerTiming::InsteadOf,
                    event,
                )
        }
        Some(_) => false,
    };
    let database = if temporary {
        Some("temp")
    } else {
        view.database.as_deref()
    };
    let body_scope = BodyScope {
        view,
        event,
        database,
    };
    let mut when_clause = ctx
        .gen_bool_with_prob(config.when_probability)
        .then(|| row_condition(generator, ctx, &body_scope));
    let count = ctx.gen_range_inclusive(config.min_body_statements, config.max_body_statements);
    let mut body: Vec<TriggerStmt> = (0..count)
        .map(|_| body_statement(generator, ctx, &body_scope))
        .collect();
    // Sometimes the body also writes the view itself, which fires the
    // trigger again when PRAGMA recursive_triggers is ON.
    if config.recursive_probability > 0.0
        && ctx.gen_bool_with_prob(config.recursive_probability / 2.0)
        && let Some((bound, write)) = write_self(generator, ctx, &body_scope)
    {
        // An UPDATE OF trigger fires again only for an UPDATE of one of its
        // columns.
        if let (TriggerEvent::Update(columns), TriggerStmt::Update(update)) =
            (&mut trigger_event, &write)
        {
            let counter = &update.sets[0].0;
            if !columns.is_empty() && !columns.contains(counter) {
                columns.push(counter.clone());
            }
        }
        when_clause = Some(match when_clause {
            Some(when) if event != TriggerEventKind::Delete => {
                Expr::binary_op(ctx, bound, BinOp::And, when)
            }
            Some(when) => when,
            None => bound,
        });
        body.push(write);
    }
    // A trigger that is not TEMP is in the database of its view, which the
    // name of a trigger of `aux` must say.
    let name = format!(
        "trg_{}_{}",
        view.name,
        ctx.gen_range(policy.identifier_config.name_suffix_range)
    );
    CreateTriggerStmt {
        name: match database {
            Some(database) if database != "temp" => format!("{database}.{name}"),
            _ => name,
        },
        table: view.name.clone(),
        timing: TriggerTiming::InsteadOf,
        event: trigger_event,
        for_each_row: ctx.gen_bool_with_prob(config.for_each_row_probability),
        when_clause,
        body,
        if_not_exists: ctx.gen_bool_with_prob(config.if_not_exists_probability),
        temporary,
    }
}

/// A write of the view of the trigger by its own body, with the bound that
/// ends the chain of firings that it starts: `row.c BETWEEN lo AND hi`,
/// where the write gives `c`, a numeric column of the view, the value
/// `row.c + 1`. A DELETE deletes the row whose `c` is one more, so the
/// rows of the view bound it. `None` when the view has no numeric column.
fn write_self<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
) -> Option<(Expr, TriggerStmt)> {
    let view = scope.view;
    let numeric: Vec<usize> = (0..view.columns.len())
        .filter(|&i| {
            matches!(
                view.columns[i].data_type,
                DataType::Integer | DataType::Real | DataType::Numeric
            )
        })
        .collect();
    let counter = view.columns[*ctx.choose(&numeric)?].name.clone();
    let row = match scope.event {
        TriggerEventKind::Insert | TriggerEventKind::Update => "NEW",
        TriggerEventKind::Delete => "OLD",
    };
    let max_key = generator.policy().foreign_key_config.max_key_value.max(8);
    let low = ctx.gen_i64_range(0, max_key);
    let high = low + ctx.gen_i64_range(1, 4);
    let value = row_value(ctx, row, &counter);
    let low = Expr::literal(ctx, Literal::Integer(low));
    let high = Expr::literal(ctx, Literal::Integer(high));
    let bound = Expr::between(ctx, value, low, high, false);
    let next = {
        let value = row_value(ctx, row, &counter);
        let one = Expr::literal(ctx, Literal::Integer(1));
        Expr::binary_op(ctx, value, BinOp::Add, one)
    };
    let write = match scope.event {
        TriggerEventKind::Insert => {
            let mut columns = vec![counter.clone()];
            let mut values = vec![next];
            for column in &view.columns {
                if column.name != counter && ctx.gen_bool() {
                    columns.push(column.name.clone());
                    values.push(row_value(ctx, "NEW", &column.name));
                }
            }
            TriggerStmt::Insert(InsertStmt {
                with_clause: None,
                table: view.name.clone(),
                columns,
                values: vec![values],
                select: None,
                conflict: None,
                upsert: None,
                returning: None,
            })
        }
        TriggerEventKind::Update => {
            let key = ctx
                .choose(&view.columns)
                .expect("a view has columns")
                .name
                .clone();
            let left = Expr::column_ref(ctx, None, key.clone());
            let right = row_value(ctx, "OLD", &key);
            let filter = Expr::binary_op(ctx, left, BinOp::Is, right);
            TriggerStmt::Update(UpdateStmt {
                with_clause: None,
                table: view.name.clone(),
                alias: None,
                sets: vec![(counter, next)],
                from: None,
                joins: Vec::new(),
                where_clause: Some(filter),
                conflict: None,
                returning: None,
                not_indexed: false,
            })
        }
        TriggerEventKind::Delete => {
            let left = Expr::column_ref(ctx, None, counter);
            let filter = Expr::binary_op(ctx, left, BinOp::Eq, next);
            TriggerStmt::Delete(DeleteStmt {
                with_clause: None,
                table: view.name.clone(),
                where_clause: Some(filter),
                returning: None,
            })
        }
    };
    Some((bound, write))
}

/// What the body of a trigger on a view can use.
struct BodyScope<'a> {
    view: &'a View,
    event: TriggerEventKind,
    /// The database of the trigger: `None` for the main database.
    database: Option<&'a str>,
}

impl BodyScope<'_> {
    /// The rows that the body can read: NEW for INSERT and UPDATE, OLD for
    /// UPDATE and DELETE.
    fn rows(&self) -> &'static [&'static str] {
        match self.event {
            TriggerEventKind::Insert => &["NEW"],
            TriggerEventKind::Update => &["NEW", "OLD"],
            TriggerEventKind::Delete => &["OLD"],
        }
    }

    /// Whether the body can write an object of `database` by an unqualified
    /// name: the body of a trigger writes the database of the trigger, and
    /// the body of a TEMP trigger also the main database.
    fn writes_database(&self, database: Option<&str>) -> bool {
        database == self.database || (self.database == Some("temp") && database.is_none())
    }
}

/// One statement of the body of a trigger on a view.
fn body_statement<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
) -> TriggerStmt {
    let policy = generator.policy();
    if ctx.gen_bool_with_prob(policy.trigger_config.raise_ignore_probability) {
        return raise_statement(generator, ctx, scope);
    }
    let schema = generator.schema();
    let sources: Vec<&Table> = schema
        .tables
        .iter()
        .filter(|t| {
            scope.view.sources.contains(&t.name) && scope.writes_database(t.database.as_deref())
        })
        .collect();
    let other_views: Vec<&View> = schema
        .readable_views()
        .filter(|v| v.name != scope.view.name && scope.writes_database(v.database.as_deref()))
        .collect();
    let tables: Vec<&Table> = schema
        .tables
        .iter()
        .filter(|t| !t.columns.is_empty() && scope.writes_database(t.database.as_deref()))
        .collect();
    // An INSERT of a row with a new rowid is only safe where the rows come
    // in a fixed order (see the module documentation).
    let inserts = scope.event == TriggerEventKind::Insert;
    let kinds = [
        (
            BodyKind::WriteSource,
            if sources.is_empty() { 0 } else { 6 },
        ),
        (
            BodyKind::WriteView,
            if other_views.is_empty() { 0 } else { 1 },
        ),
        (
            BodyKind::Log,
            if inserts && !tables.is_empty() { 2 } else { 0 },
        ),
    ];
    let weights: Vec<u32> = kinds.iter().map(|(_, w)| *w).collect();
    let Some(kind) = ctx.weighted_index(&weights).map(|i| kinds[i].0) else {
        return raise_statement(generator, ctx, scope);
    };
    match kind {
        BodyKind::WriteSource => {
            let table = *ctx.choose(&sources).expect("not empty");
            write_source(generator, ctx, scope, table)
        }
        BodyKind::WriteView => {
            let view = *ctx.choose(&other_views).expect("not empty");
            write_other_view(generator, ctx, scope, view)
        }
        BodyKind::Log => {
            let table = *ctx.choose(&tables).expect("not empty");
            TriggerStmt::Insert(log_insert(generator, ctx, scope, table))
        }
    }
}

/// The kinds of statements in the body of a trigger on a view.
#[derive(Clone, Copy)]
enum BodyKind {
    /// Write a table that the view reads, at the row that the row of the
    /// view shows.
    WriteSource,
    /// Write another view, which fires its own triggers.
    WriteView,
    /// Insert the values of the new row into a table.
    Log,
}

/// `SELECT RAISE(IGNORE) WHERE <condition>`: skip the rest of the body for
/// the rows that meet the condition. Sometimes RAISE(ABORT) or
/// RAISE(ROLLBACK), which fail the statement. RAISE(FAIL) is left out: it
/// keeps the changes of the rows before, whose order is not fixed.
fn raise_statement<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
) -> TriggerStmt {
    let action = match ctx.gen_range(10) {
        0 => RaiseAction::Abort(VIEW_RAISE_MESSAGE.to_string()),
        1 => RaiseAction::Rollback(VIEW_RAISE_MESSAGE.to_string()),
        _ => RaiseAction::Ignore,
    };
    let raise = Expr::raise(ctx, action);
    let condition = row_condition(generator, ctx, scope);
    TriggerStmt::Select(Box::new(SelectStmt {
        with_clause: None,
        distinct: false,
        columns: vec![SelectColumn {
            expr: raise,
            alias: None,
        }],
        from: None,
        joins: Vec::new(),
        where_clause: Some(condition),
        group_by: None,
        compounds: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    }))
}

/// A test of the NEW or OLD row: IS [NOT] NULL, a comparison with a value
/// that the source column holds, BETWEEN, or for UPDATE whether the column
/// changes. Sometimes two such tests with AND or OR.
fn row_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
) -> Expr {
    let first = row_test(generator, ctx, scope);
    if !ctx.gen_bool_with_prob(0.25) {
        return first;
    }
    let second = row_test(generator, ctx, scope);
    let op = if ctx.gen_bool() {
        BinOp::And
    } else {
        BinOp::Or
    };
    Expr::binary_op(ctx, first, op, second)
}

/// One test of a row: see [`row_condition`].
fn row_test<C: Capabilities>(generator: &SqlGen<C>, ctx: &mut Context, scope: &BodyScope) -> Expr {
    let view = scope.view;
    let index = ctx.gen_range(view.columns.len());
    let column = &view.columns[index];
    let rows = scope.rows();
    let row = rows[ctx.gen_range(rows.len())];
    let value = row_value(ctx, row, &column.name);
    match ctx.gen_range(6) {
        0 => {
            let negated = ctx.gen_bool();
            Expr::is_null(ctx, value, negated)
        }
        1 if scope.event == TriggerEventKind::Update => {
            let old = row_value(ctx, "OLD", &column.name);
            let new = row_value(ctx, "NEW", &column.name);
            let op = if ctx.gen_bool() {
                BinOp::IsNot
            } else {
                BinOp::Is
            };
            Expr::binary_op(ctx, new, op, old)
        }
        2 => {
            let low = column_literal(generator, ctx, view, index);
            let high = column_literal(generator, ctx, view, index);
            Expr::between(ctx, value, low, high, false)
        }
        _ => {
            const OPERATORS: [BinOp; 5] = [BinOp::Eq, BinOp::Ne, BinOp::Lt, BinOp::Gt, BinOp::Ge];
            let op = OPERATORS[ctx.gen_range(OPERATORS.len())];
            let rhs = column_literal(generator, ctx, view, index);
            Expr::binary_op(ctx, value, op, rhs)
        }
    }
}

/// A literal for a test of column `index` of `view`: often a value that
/// its source column holds.
fn column_literal<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
    index: usize,
) -> Expr {
    let policy = generator.policy();
    let stored = view.column_source(index).and_then(|(source, column)| {
        let key = table_literal_key(policy, view.database.as_deref(), source);
        ctx.choose_stored_literal(&key, column)
    });
    let lit = match stored {
        Some(lit) if ctx.gen_bool() => lit,
        _ => generate_literal(ctx, view.columns[index].data_type, policy),
    };
    Expr::literal(ctx, lit)
}

/// A statement that writes `table`, a table that the view reads, with the
/// values of the row of the view:
/// - INSERT: insert the new row into the table, or update the row that has
///   its key;
/// - UPDATE: update the row that the old row shows, or delete it;
/// - DELETE: delete the row that the old row shows.
fn write_source<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    table: &Table,
) -> TriggerStmt {
    let mapped = mapped_columns(scope.view, table);
    match scope.event {
        TriggerEventKind::Insert => {
            if !mapped.is_empty() && ctx.gen_bool_with_prob(0.2) {
                TriggerStmt::Update(update_source(
                    generator, ctx, scope, table, &mapped, &mapped,
                ))
            } else {
                TriggerStmt::Insert(insert_source(generator, ctx, scope, table, &mapped))
            }
        }
        TriggerEventKind::Update => {
            // The rows of an UPDATE of the view come in an order that the
            // engines choose. An update of the row of the table that each
            // row of the view shows does not depend on that order: the view
            // reads one table, and shows its key, which finds the row.
            // Other changes of the table, a new key or a value that a
            // unique key holds, can conflict with a row that a later row of
            // the view changes back.
            let keys = generator.schema().candidate_keys(table);
            let shows_key = table.primary_key_columns().len() == 1
                && mapped.iter().any(|(_, column)| column.primary_key);
            let settable: Vec<(usize, &ColumnDef)> = mapped
                .iter()
                .copied()
                .filter(|(_, column)| !keys.iter().any(|key| key.contains(&column.name)))
                .collect();
            if scope.view.sources.len() == 1
                && shows_key
                && !settable.is_empty()
                && ctx.gen_bool_with_prob(0.8)
            {
                TriggerStmt::Update(update_source(
                    generator, ctx, scope, table, &mapped, &settable,
                ))
            } else {
                TriggerStmt::Delete(delete_source(generator, ctx, scope, table, &mapped))
            }
        }
        TriggerEventKind::Delete => {
            TriggerStmt::Delete(delete_source(generator, ctx, scope, table, &mapped))
        }
    }
}

/// The columns of `table` that the view shows unchanged, with the index of
/// the column of the view that shows each.
fn mapped_columns<'a>(view: &View, table: &'a Table) -> Vec<(usize, &'a ColumnDef)> {
    (0..view.columns.len())
        .filter_map(|index| {
            let (source, column) = view.column_source(index)?;
            if source != table.name {
                return None;
            }
            let column = table.columns.iter().find(|c| c.name == column)?;
            Some((index, column))
        })
        .collect()
}

/// `INSERT [OR ...] INTO table (columns) VALUES (NEW.column, ..., values)`:
/// the mapped columns take the new values, and the columns that need a
/// value take a generated one.
fn insert_source<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    table: &Table,
    mapped: &[(usize, &ColumnDef)],
) -> InsertStmt {
    let mut columns = Vec::new();
    let mut row = Vec::new();
    for (index, column) in mapped {
        if columns.contains(&column.name) {
            continue;
        }
        columns.push(column.name.clone());
        let value = row_value(ctx, "NEW", &scope.view.columns[*index].name);
        row.push(value);
    }
    add_required_values(generator, ctx, table, &mut columns, &mut row);
    if columns.is_empty() {
        let column = ctx
            .choose(&table.columns)
            .expect("a source table has columns")
            .clone();
        let lit = generate_column_value(generator, ctx, table, &column);
        columns.push(column.name);
        row.push(Expr::literal(ctx, lit));
    }
    InsertStmt {
        with_clause: None,
        table: table.name.clone(),
        columns,
        values: vec![row],
        select: None,
        conflict: body_conflict(ctx, generator.policy(), table),
        upsert: None,
        returning: None,
    }
}

/// `UPDATE [OR ...] table SET column = NEW.column, ... WHERE <the row>`:
/// some of the `settable` columns take their new values. The row is that of
/// NEW for an INSERT trigger and that of OLD for an UPDATE trigger.
fn update_source<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    table: &Table,
    mapped: &[(usize, &ColumnDef)],
    settable: &[(usize, &ColumnDef)],
) -> UpdateStmt {
    // An INSERT trigger finds the row by the new row, an UPDATE trigger by
    // the old one.
    let row = match scope.event {
        TriggerEventKind::Insert => "NEW",
        TriggerEventKind::Update | TriggerEventKind::Delete => "OLD",
    };
    let mut sets: Vec<(String, Expr)> = Vec::new();
    let count = ctx.gen_range_inclusive(1, settable.len());
    for (index, column) in ctx.subsequence(settable, count..=count) {
        if sets.iter().any(|(name, _)| *name == column.name) {
            continue;
        }
        let new = row_value(ctx, "NEW", &scope.view.columns[index].name);
        let value = if ctx.gen_bool_with_prob(0.2)
            && matches!(column.data_type, DataType::Integer | DataType::Real)
        {
            let one = Expr::literal(ctx, Literal::Integer(1));
            Expr::binary_op(ctx, new, BinOp::Add, one)
        } else {
            new
        };
        sets.push((column.name.clone(), value));
    }
    UpdateStmt {
        with_clause: None,
        table: table.name.clone(),
        alias: None,
        sets,
        from: None,
        joins: Vec::new(),
        where_clause: Some(row_match(generator, ctx, scope, table, mapped, row)),
        conflict: body_conflict(ctx, generator.policy(), table),
        returning: None,
        not_indexed: false,
    }
}

/// `DELETE FROM table WHERE <the row of OLD>`.
fn delete_source<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    table: &Table,
    mapped: &[(usize, &ColumnDef)],
) -> DeleteStmt {
    DeleteStmt {
        with_clause: None,
        table: table.name.clone(),
        where_clause: Some(row_match(generator, ctx, scope, table, mapped, "OLD")),
        returning: None,
    }
}

/// The condition that finds the row of `table` that `row` (NEW or OLD)
/// shows: its primary key equals the column of the view that shows it, or
/// another mapped column does. Without a mapped column, a test of a column
/// of the table with a value it holds.
fn row_match<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    table: &Table,
    mapped: &[(usize, &ColumnDef)],
    row: &str,
) -> Expr {
    // The update of an UPDATE trigger always finds the row by its key (see
    // `write_source`).
    let key = mapped.iter().find(|(_, column)| column.primary_key);
    let always_key = scope.event == TriggerEventKind::Update && row == "OLD";
    let pick = match key {
        Some(key) if always_key || ctx.gen_bool_with_prob(0.85) => Some(*key),
        _ => ctx.choose(mapped).copied(),
    };
    if let Some((index, column)) = pick {
        let left = Expr::column_ref(ctx, None, column.name.clone());
        let right = row_value(ctx, row, &scope.view.columns[index].name);
        let op = if ctx.gen_bool_with_prob(0.3) {
            BinOp::Is
        } else {
            BinOp::Eq
        };
        return Expr::binary_op(ctx, left, op, right);
    }
    let policy = generator.policy();
    let column = ctx
        .choose(&table.columns)
        .expect("a source table has columns")
        .clone();
    let lit = ctx
        .choose_stored_literal(&stored_literal_table_key(policy, table), &column.name)
        .unwrap_or_else(|| generate_literal(ctx, column.data_type, policy));
    let left = Expr::column_ref(ctx, None, column.name);
    let right = Expr::literal(ctx, lit);
    Expr::binary_op(ctx, left, BinOp::Eq, right)
}

/// A statement that writes `view`, another view, with the values of the row
/// of the view of the trigger. It fires the triggers of `view`, or fails
/// when `view` has none for it.
fn write_other_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    view: &View,
) -> TriggerStmt {
    let names: Vec<String> = view.columns.iter().map(|c| c.name.clone()).collect();
    match scope.event {
        TriggerEventKind::Insert => {
            let columns = ctx.subsequence(&names, 1..=names.len());
            let row = columns
                .iter()
                .map(|_| {
                    let source = ctx
                        .choose(&scope.view.columns)
                        .expect("a view has columns")
                        .name
                        .clone();
                    row_value(ctx, "NEW", &source)
                })
                .collect();
            TriggerStmt::Insert(InsertStmt {
                with_clause: None,
                table: view.name.clone(),
                columns,
                values: vec![row],
                select: None,
                conflict: None,
                upsert: None,
                returning: None,
            })
        }
        TriggerEventKind::Update => {
            // The rows of the UPDATE come in an order that the engines
            // choose, so each row sets the same value, not one of its own.
            let index = ctx.gen_range(view.columns.len());
            let column = names[index].clone();
            let lit = generate_literal(ctx, view.columns[index].data_type, generator.policy());
            let new = Expr::literal(ctx, lit);
            let filter = other_view_filter(generator, ctx, scope, view);
            TriggerStmt::Update(UpdateStmt {
                with_clause: None,
                table: view.name.clone(),
                alias: None,
                sets: vec![(column, new)],
                from: None,
                joins: Vec::new(),
                where_clause: Some(filter),
                conflict: None,
                returning: None,
                not_indexed: false,
            })
        }
        TriggerEventKind::Delete => {
            let filter = other_view_filter(generator, ctx, scope, view);
            TriggerStmt::Delete(DeleteStmt {
                with_clause: None,
                table: view.name.clone(),
                where_clause: Some(filter),
                returning: None,
            })
        }
    }
}

/// `column = OLD.column`: a column of `view` equal to a column of the old row
/// of the view of the trigger.
fn other_view_filter<C: Capabilities>(
    _generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    view: &View,
) -> Expr {
    let column = ctx
        .choose(&view.columns)
        .expect("a view has columns")
        .name
        .clone();
    let source = ctx
        .choose(&scope.view.columns)
        .expect("a view has columns")
        .name
        .clone();
    let left = Expr::column_ref(ctx, None, column);
    let right = row_value(ctx, "OLD", &source);
    Expr::binary_op(ctx, left, BinOp::Eq, right)
}

/// `INSERT INTO table (columns) VALUES (NEW.column, ...)`: a log of the new
/// rows of the view in any table. Each column takes a new value or a
/// generated one.
fn log_insert<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    scope: &BodyScope,
    table: &Table,
) -> InsertStmt {
    let names: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();
    let mut columns = ctx.subsequence(&names, 1..=names.len());
    let mut row: Vec<Expr> = columns
        .iter()
        .map(|_| {
            let source = ctx
                .choose(&scope.view.columns)
                .expect("a view has columns")
                .name
                .clone();
            row_value(ctx, "NEW", &source)
        })
        .collect();
    add_required_values(generator, ctx, table, &mut columns, &mut row);
    InsertStmt {
        with_clause: None,
        table: table.name.clone(),
        columns,
        values: vec![row],
        select: None,
        conflict: body_conflict(ctx, generator.policy(), table),
        upsert: None,
        returning: None,
    }
}

/// Give a value to each column of `table` that needs one and is not in
/// `columns`: a NOT NULL column without a default, and a primary key that is
/// not the rowid. While the policy avoids
/// [`KnownGap::MvccAssignsOtherRowids`], the rowid gets one too (see
/// [`give_the_rowid_a_value`]).
pub(super) fn add_required_values<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    columns: &mut Vec<String>,
    row: &mut Vec<Expr>,
) {
    let rowid = table.columns.iter().filter(|c| c.primary_key).count() == 1
        && table
            .columns
            .iter()
            .any(|c| c.primary_key && c.data_type == DataType::Integer);
    for column in &table.columns {
        let required = (!column.nullable || column.primary_key)
            && column.default.is_none()
            && !(column.primary_key && rowid);
        if required && !columns.contains(&column.name) {
            let lit = generate_column_value(generator, ctx, table, column);
            columns.push(column.name.clone());
            row.push(Expr::literal(ctx, lit));
        }
    }
    give_the_rowid_a_value(generator, ctx, table, columns, row);
}

/// While the policy avoids [`KnownGap::MvccAssignsOtherRowids`], gives the
/// rowid of `table` a value that is never NULL, so that the engine never
/// chooses the rowid: in MVCC mode, Turso chooses other rowids than SQLite.
/// A rowid that `columns` does not name gets a generated integer. A value of
/// the row for it, such as `NEW.id`, can be NULL, so it becomes
/// `coalesce(value, integer)`.
fn give_the_rowid_a_value<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    columns: &mut Vec<String>,
    row: &mut Vec<Expr>,
) {
    let gap = KnownGap::MvccAssignsOtherRowids;
    let policy = generator.policy();
    let Some(rowid) = table.rowid_alias() else {
        return;
    };
    if !policy.avoids(gap) {
        return;
    }
    ctx.record_avoided_gap(gap);
    let integer = generate_integer(ctx, &policy.literal_config);
    let integer = Expr::literal(ctx, integer);
    match columns.iter().position(|name| *name == rowid.name) {
        Some(index) => {
            let value = row[index].clone();
            row[index] = Expr::function_call(ctx, "coalesce".to_string(), vec![value, integer]);
        }
        None => {
            columns.push(rowid.name.clone());
            row.push(integer);
        }
    }
}

/// Sometimes OR IGNORE or OR REPLACE for a statement of the body that writes
/// `table`. A conflict clause of the statement that fires the trigger
/// replaces it. Neither is for a STRICT table while the policy avoids
/// [`KnownGap::StrictTypeCheckBeforeRowidConflict`].
fn body_conflict(ctx: &mut Context, policy: &Policy, table: &Table) -> Option<ConflictClause> {
    let clause = match ctx.gen_range(10) {
        0 => ConflictClause::Ignore,
        1 => ConflictClause::Replace,
        _ => return None,
    };
    let gap = KnownGap::StrictTypeCheckBeforeRowidConflict;
    if table.strict && policy.avoids(gap) {
        ctx.record_avoided_gap(gap);
        return None;
    }
    Some(clause)
}

/// The events that no INSTEAD OF trigger of `view` is for.
fn missing_events(schema: &Schema, view: &View) -> Vec<TriggerEventKind> {
    let triggers = schema.triggers_on(&view.name, view.database.as_deref());
    [
        TriggerEventKind::Insert,
        TriggerEventKind::Update,
        TriggerEventKind::Delete,
    ]
    .into_iter()
    .filter(|event| !triggers.iter().any(|t| t.is_instead_of(*event)))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Full;
    use crate::policy::Policy;
    use crate::schema::{SchemaBuilder, Trigger, TriggerDefinition};

    /// A table `t`, a table `log`, and the view `v (id, a, b) AS SELECT id,
    /// a, b FROM t`.
    fn schema_with_view(view_database: Option<&str>) -> Schema {
        let view = View::new(
            "v",
            vec![
                ColumnDef::new("id", DataType::Integer),
                ColumnDef::new("a", DataType::Integer),
                ColumnDef::new("b", DataType::Text),
            ],
        )
        .with_sources(
            vec!["t".to_string()],
            ["id", "a", "b"]
                .iter()
                .map(|c| Some(("t".to_string(), c.to_string())))
                .collect(),
        );
        let table = |name: &str| {
            let table = Table::new(
                name,
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("a", DataType::Integer),
                    ColumnDef::new("b", DataType::Text).not_null(),
                ],
            );
            match view_database {
                Some(db) => table.in_database(db),
                None => table,
            }
        };
        let mut builder = SchemaBuilder::new().table(table("t")).table(table("log"));
        if let Some(db) = view_database {
            builder = builder.database(db);
        }
        builder
            .view(match view_database {
                Some(db) => view.in_database(db),
                None => view,
            })
            .build()
    }

    fn triggers(schema: Schema, policy: Policy) -> Vec<CreateTriggerStmt> {
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let view = generator.schema().views[0].clone();
        (0..300)
            .map(|seed| {
                let mut ctx = Context::new_with_seed(seed);
                let trigger = generate_view_trigger(&generator, &mut ctx, &view);
                assert!(ctx.take_prepare_agreement());
                trigger
            })
            .collect()
    }

    #[test]
    fn view_triggers_read_the_rows_that_their_event_has() {
        for trigger in triggers(schema_with_view(None), Policy::default()) {
            let sql = trigger.to_string();
            assert_eq!(trigger.timing, TriggerTiming::InsteadOf, "{sql}");
            assert_eq!(trigger.table, "v");
            match trigger.event {
                TriggerEvent::Insert => assert!(!sql.contains("OLD."), "{sql}"),
                TriggerEvent::Delete => assert!(!sql.contains("NEW."), "{sql}"),
                TriggerEvent::Update(_) => {}
            }
            // A trigger body names tables without their database.
            assert!(!sql.contains("main.") && !sql.contains("temp."), "{sql}");
        }
    }

    #[test]
    fn inserts_of_mvcc_trigger_bodies_give_the_rowid_a_value() {
        // In MVCC mode Turso chooses other rowids than SQLite, so a body
        // never lets the engine choose one: the rowid `id` of `t` and `log`
        // gets an integer, or `coalesce(value, integer)` for a value of the
        // row that can be NULL.
        let policy = Policy {
            mvcc: true,
            ..Policy::default()
        };
        assert!(policy.avoids(KnownGap::MvccAssignsOtherRowids));
        let mut inserts = 0;
        for trigger in triggers(schema_with_view(None), policy) {
            for stmt in &trigger.body {
                let TriggerStmt::Insert(insert) = stmt else {
                    continue;
                };
                if insert.table == "v" {
                    continue;
                }
                inserts += 1;
                let index = insert
                    .columns
                    .iter()
                    .position(|column| column == "id")
                    .unwrap_or_else(|| panic!("no rowid in {insert}"));
                let value = insert.values[0][index].to_string();
                assert!(
                    value.starts_with("coalesce(") || value.parse::<i64>().is_ok(),
                    "{insert}"
                );
            }
        }
        assert!(inserts > 50, "{inserts}");
    }

    #[test]
    fn only_insert_triggers_insert_rows() {
        // The rows of an UPDATE or DELETE of a view come in an order that
        // the engines choose, which the rowids of new rows would show.
        for trigger in triggers(schema_with_view(None), Policy::default()) {
            if !matches!(trigger.event, TriggerEvent::Insert) {
                for stmt in &trigger.body {
                    assert!(!matches!(stmt, TriggerStmt::Insert(_)), "{trigger}");
                }
            }
        }
    }

    #[test]
    fn view_triggers_write_the_table_of_the_view_with_its_rows() {
        let mut writes_source = 0;
        for trigger in triggers(schema_with_view(None), Policy::default()) {
            for stmt in &trigger.body {
                let target = match stmt {
                    TriggerStmt::Insert(s) => &s.table,
                    TriggerStmt::Update(s) => &s.table,
                    TriggerStmt::Delete(s) => &s.table,
                    TriggerStmt::Select(_) => continue,
                };
                assert!(["t", "log", "v"].contains(&target.as_str()), "{trigger}");
                let sql = stmt.to_string();
                if target == "t" && (sql.contains("NEW.") || sql.contains("OLD.")) {
                    writes_source += 1;
                }
            }
        }
        assert!(writes_source > 200, "{writes_source}");
    }

    #[test]
    fn the_trigger_of_a_view_of_aux_is_in_aux() {
        for trigger in triggers(schema_with_view(Some("aux")), Policy::default()) {
            assert!(!trigger.temporary);
            assert!(trigger.name.starts_with("aux.trg_v_"), "{}", trigger.name);
        }
        for trigger in triggers(schema_with_view(Some("temp")), Policy::default()) {
            assert!(trigger.temporary);
            assert!(trigger.name.starts_with("trg_v_"), "{}", trigger.name);
        }
    }

    #[test]
    fn a_new_trigger_is_usually_for_an_event_without_one() {
        let schema = schema_with_view(None);
        let insert = Trigger::new("trg_v_1", "v").with_definition(TriggerDefinition {
            timing: TriggerTiming::InsteadOf,
            event: TriggerEventKind::Insert,
            update_of: Vec::new(),
            writes: vec!["t".to_string()],
        });
        let schema = Schema {
            triggers: vec![insert],
            ..schema
        };
        let inserts = triggers(schema, Policy::default())
            .iter()
            .filter(|t| matches!(t.event, TriggerEvent::Insert))
            .count();
        assert!(inserts < 60, "{inserts} of 300 triggers are for INSERT");
    }

    #[test]
    fn a_self_writing_trigger_is_bounded() {
        let mut policy = Policy::default();
        policy.trigger_config.recursive_probability = 1.0;
        let mut self_writes = 0;
        for trigger in triggers(schema_with_view(None), policy) {
            let writes_self = trigger.body.iter().any(|stmt| match stmt {
                TriggerStmt::Insert(s) => s.table == "v",
                TriggerStmt::Update(s) => s.table == "v",
                TriggerStmt::Delete(s) => s.table == "v",
                TriggerStmt::Select(_) => false,
            });
            if writes_self && !matches!(trigger.event, TriggerEvent::Delete) {
                let when = trigger.when_clause.as_ref().expect("a bound").to_string();
                assert!(when.contains(" BETWEEN "), "{trigger}");
                self_writes += 1;
            }
        }
        assert!(self_writes > 50, "{self_writes}");
    }
}
