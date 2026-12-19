//! Views: CREATE VIEW, DROP VIEW, and the INSERT, UPDATE and DELETE
//! statements that write a view.
//!
//! A view has no rows of its own. A write of a view fires the INSTEAD OF
//! triggers of the view (see `view_trigger`), which write its tables, and
//! fails when no trigger serves it.
//!
//! A view that the generator creates is deterministic: its query reads one
//! table or view, or a join of two, with column references and simple
//! expressions, and sometimes a WHERE clause. Every column of the view has a
//! name that is a plain identifier, so that later statements can name it.
//! The query of a view has no ORDER BY, so the engines may give its rows in
//! another order. The triggers of a view write in a way that does not depend
//! on that order (see `view_trigger`).

use std::collections::{HashMap, HashSet};

use crate::SqlGen;
use crate::ast::{
    BinOp, ColumnRef, ConflictClause, CreateViewStmt, DeleteStmt, DropViewStmt, Expr, FromClause,
    FromSource, InsertStmt, JoinClause, JoinConstraint, JoinType, Literal, OrderByItem,
    OrderDirection, SelectColumn, SelectStmt, Stmt, TriggerEventKind, UpdateStmt,
};
use crate::capabilities::Capabilities;
use crate::context::Context;
use crate::error::GenError;
use crate::generate::expr::generate_condition;
use crate::generate::foreign_key::generate_column_value;
use crate::generate::literal::generate_literal;
use crate::generate::typed::stored_literal_table_key;
use crate::known_gap::KnownGap;
use crate::policy::Policy;
use crate::schema::{ColumnDef, DataType, Schema, Table, Trigger, View};

/// Generate a CREATE VIEW statement.
pub(super) fn generate_create_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let policy = generator.policy();
    let config = &policy.view_config;
    let schema = generator.schema();
    ctx.require_prepare_agreement();

    // A view of the main database reads the main database. A TEMP view also
    // reads the temp database, and a view of `aux` reads `aux`.
    let mut database = ctx
        .gen_bool_with_prob(config.temporary_probability)
        .then_some("temp");
    let mut relations = view_sources(schema, database);
    for fallback in [Some("temp"), Some("aux")] {
        if relations.is_empty() {
            database = fallback;
            relations = view_sources(schema, database);
        }
    }
    let temporary = database == Some("temp");
    let name = ctx.gen_unique_name("view", &schema.object_names());
    let name = match database {
        Some("aux") => format!("aux.{name}"),
        _ => name,
    };
    if relations.is_empty() {
        return Ok(constant_view(generator, ctx, name, temporary));
    }
    let (tables, views): (Vec<&Table>, Vec<&Table>) =
        relations.iter().partition(|t| !schema.is_view(t));
    let pick = |ctx: &mut Context| -> Table {
        let from_view = !views.is_empty()
            && (tables.is_empty() || ctx.gen_bool_with_prob(config.view_source_probability));
        let pool = if from_view { &views } else { &tables };
        (*ctx.choose(pool).expect("the pool is not empty")).clone()
    };
    let first = pick(ctx);
    let second = ctx
        .gen_bool_with_prob(config.join_probability)
        .then(|| pick(ctx));

    // With a join, every column is qualified with the alias of its source,
    // which also makes a join of a table with itself valid.
    let mut sources = vec![(
        first.clone(),
        second.as_ref().map(|_| SOURCE_ALIASES[0].to_string()),
    )];
    let mut joins = Vec::new();
    if let Some(second) = &second {
        sources.push((second.clone(), Some(SOURCE_ALIASES[1].to_string())));
        let join_type = if ctx.gen_bool_with_prob(0.3) {
            JoinType::Left
        } else {
            JoinType::Inner
        };
        let on = join_condition(ctx, &first, second);
        joins.push(JoinClause {
            join_type,
            natural: false,
            table: second.name.clone(),
            alias: Some(SOURCE_ALIASES[1].to_string()),
            constraint: Some(JoinConstraint::On(on)),
            closed_groups: Vec::new(),
        });
    }

    let items = view_items(ctx, policy, &sources);
    let column_list = ctx.gen_bool_with_prob(config.column_list_probability);
    let mut used_names = HashSet::new();
    let mut columns = Vec::with_capacity(items.len());
    let mut select_columns = Vec::with_capacity(items.len());
    for item in items {
        let bare_name = match &item {
            Expr::ColumnRef(column) => Some(column.column.clone()),
            _ => None,
        };
        // A bare column keeps its name unless another column has it. An
        // expression always gets a name: SQLite names it by its text, which
        // is not a plain identifier.
        let keep_name = bare_name
            .as_ref()
            .filter(|name| !used_names.contains(*name) && !ctx.gen_bool_with_prob(0.2));
        let name = match keep_name {
            Some(name) => name.clone(),
            None => ctx.gen_unique_name("vcol", &used_names),
        };
        used_names.insert(name.clone());
        let alias = (!column_list && keep_name.is_none()).then(|| name.clone());
        columns.push(name);
        select_columns.push(SelectColumn { expr: item, alias });
    }

    let where_clause = ctx
        .gen_bool_with_prob(config.where_probability)
        .then(|| view_filter(ctx, policy, &sources));

    let select = SelectStmt {
        with_clause: None,
        distinct: false,
        columns: select_columns,
        from: Some(FromClause {
            source: FromSource::Table(first.name.clone()),
            alias: sources[0].1.clone(),
        }),
        joins,
        where_clause,
        group_by: None,
        compounds: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    };
    Ok(Stmt::CreateView(CreateViewStmt {
        name,
        temporary,
        if_not_exists: ctx.gen_bool_with_prob(config.if_not_exists_probability),
        columns: if column_list { columns } else { Vec::new() },
        select,
    }))
}

/// The tables and views that a new view of `database` can read: those of
/// the main database for a view of the main database (`None`), also those
/// of the temp database for a TEMP view, and those of `aux` for a view of
/// `aux`. A name that two databases share is left out, so that an
/// unqualified name finds one relation. Each view is a table without keys
/// (`View::as_table`).
fn view_sources(schema: &Schema, database: Option<&str>) -> Vec<Table> {
    let mut name_counts: HashMap<&str, usize> = HashMap::new();
    for name in schema
        .tables
        .iter()
        .map(|t| t.name.as_str())
        .chain(schema.views.iter().map(|v| v.name.as_str()))
    {
        *name_counts.entry(name).or_default() += 1;
    }
    let readable = |name: &str, relation_database: Option<&str>| {
        name_counts.get(name) == Some(&1)
            && match database {
                None => relation_database.is_none(),
                Some("temp") => matches!(relation_database, None | Some("temp")),
                Some(_) => relation_database == database,
            }
    };
    schema
        .tables
        .iter()
        .filter(|t| !t.columns.is_empty() && readable(&t.name, t.database.as_deref()))
        .cloned()
        .chain(
            schema
                .readable_views()
                .filter(|v| readable(&v.name, v.database.as_deref()))
                .map(View::as_table),
        )
        .collect()
}

/// `CREATE VIEW name (c) AS SELECT <literal>`: a view that reads no table,
/// for a schema whose tables no view can read by an unqualified name.
fn constant_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    name: String,
    temporary: bool,
) -> Stmt {
    let types = [DataType::Integer, DataType::Text, DataType::Real];
    let data_type = *ctx.choose(&types).expect("not empty");
    let lit = generate_literal(ctx, data_type, generator.policy());
    let value = Expr::literal(ctx, lit);
    let column = ctx.gen_unique_name("vcol", &HashSet::new());
    Stmt::CreateView(CreateViewStmt {
        name,
        temporary,
        if_not_exists: false,
        columns: vec![column],
        select: SelectStmt {
            with_clause: None,
            distinct: false,
            columns: vec![SelectColumn {
                expr: value,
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
        },
    })
}

/// The aliases of the two sources of a view that reads a join.
const SOURCE_ALIASES: [&str; 2] = ["s0", "s1"];

/// `s0.a = s1.b`: a column of `first` equal to a column of `second`, of the
/// same type when they have one. Half of the time `b` is the primary key of
/// `second`, so that each row of `first` finds at most one row.
fn join_condition(ctx: &mut Context, first: &Table, second: &Table) -> Expr {
    let right = match second.columns.iter().find(|c| c.primary_key) {
        Some(key) if ctx.gen_bool() => key.clone(),
        _ => ctx
            .choose(&second.columns)
            .expect("a view source has columns")
            .clone(),
    };
    let same_type: Vec<&ColumnDef> = first
        .columns
        .iter()
        .filter(|c| c.data_type == right.data_type)
        .collect();
    let left = match ctx.choose(&same_type) {
        Some(column) => (*column).clone(),
        None => ctx
            .choose(&first.columns)
            .expect("a view source has columns")
            .clone(),
    };
    let left = Expr::column_ref(ctx, Some(SOURCE_ALIASES[0].to_string()), left.name);
    let right = Expr::column_ref(ctx, Some(SOURCE_ALIASES[1].to_string()), right.name);
    Expr::binary_op(ctx, left, BinOp::Eq, right)
}

/// The result columns of a new view over `sources`: usually first the key
/// of the first source, so that a trigger of the view can find the row of
/// the source that a row of the view shows, then other columns, some of
/// them in an expression.
fn view_items(
    ctx: &mut Context,
    policy: &Policy,
    sources: &[(Table, Option<String>)],
) -> Vec<Expr> {
    let config = &policy.view_config;
    let mut items = Vec::new();
    let mut chosen: HashSet<(usize, String)> = HashSet::new();
    let (first, first_alias) = &sources[0];
    if ctx.gen_bool_with_prob(config.key_column_probability) {
        let key = first
            .columns
            .iter()
            .find(|c| c.primary_key)
            .unwrap_or(&first.columns[0]);
        chosen.insert((0, key.name.clone()));
        items.push(Expr::column_ref(ctx, first_alias.clone(), key.name.clone()));
    }
    let count = ctx.gen_range_inclusive(1, config.max_columns.max(1));
    for _ in 0..count {
        let source = ctx.gen_range(sources.len());
        let (table, alias) = &sources[source];
        let column = ctx
            .choose(&table.columns)
            .expect("a view source has columns")
            .clone();
        let column_ref = Expr::column_ref(ctx, alias.clone(), column.name.clone());
        if ctx.gen_bool_with_prob(config.expression_column_probability) {
            items.push(column_expression(ctx, column_ref, column.data_type));
        } else if chosen.insert((source, column.name.clone())) {
            items.push(column_ref);
        }
    }
    items
}

/// A deterministic expression of the column `column_ref` of type
/// `data_type`.
fn column_expression(ctx: &mut Context, column_ref: Expr, data_type: DataType) -> Expr {
    match data_type {
        DataType::Integer | DataType::Real | DataType::Numeric => match ctx.gen_range(4) {
            0 => {
                let one = Expr::literal(ctx, Literal::Integer(1));
                Expr::binary_op(ctx, column_ref, BinOp::Add, one)
            }
            1 => {
                let two = Expr::literal(ctx, Literal::Integer(2));
                Expr::binary_op(ctx, column_ref, BinOp::Mul, two)
            }
            2 => Expr::function_call(ctx, "ABS".to_string(), vec![column_ref]),
            _ => {
                let zero = Expr::literal(ctx, Literal::Integer(0));
                Expr::function_call(ctx, "COALESCE".to_string(), vec![column_ref, zero])
            }
        },
        DataType::Text => match ctx.gen_range(3) {
            0 => {
                let suffix = Expr::literal(ctx, Literal::Text("x".to_string()));
                Expr::binary_op(ctx, column_ref, BinOp::Concat, suffix)
            }
            1 => Expr::function_call(ctx, "UPPER".to_string(), vec![column_ref]),
            _ => Expr::function_call(ctx, "LENGTH".to_string(), vec![column_ref]),
        },
        DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::Boolean
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => match ctx.gen_range(2) {
            0 => Expr::function_call(ctx, "TYPEOF".to_string(), vec![column_ref]),
            _ => Expr::function_call(ctx, "QUOTE".to_string(), vec![column_ref]),
        },
    }
}

/// The WHERE clause of a new view: a test of one column of a source.
fn view_filter(ctx: &mut Context, policy: &Policy, sources: &[(Table, Option<String>)]) -> Expr {
    let (table, alias) = &sources[ctx.gen_range(sources.len())];
    let columns: Vec<ColumnDef> = table.filterable_columns().cloned().collect();
    let Some(column) = ctx.choose(&columns).cloned() else {
        let column = table.columns[0].name.clone();
        let column_ref = Expr::column_ref(ctx, alias.clone(), column);
        return Expr::is_null(ctx, column_ref, true);
    };
    let column_ref = Expr::column_ref(ctx, alias.clone(), column.name.clone());
    let table_key = stored_literal_table_key(policy, table);
    value_test(ctx, policy, column_ref, &table_key, &column)
}

/// Generate a DROP VIEW statement: of an existing view, or, when the schema
/// has none, IF EXISTS of a new name.
pub(super) fn generate_drop_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let config = &generator.policy().view_config;
    let schema = generator.schema();
    ctx.require_prepare_agreement();
    let stmt = match ctx.choose(&schema.views) {
        Some(view) => DropViewStmt {
            name: view.qualified_name(),
            if_exists: ctx.gen_bool_with_prob(config.if_exists_probability),
        },
        None => DropViewStmt {
            name: ctx.gen_unique_name("view", &schema.object_names()),
            if_exists: true,
        },
    };
    Ok(Stmt::DropView(stmt))
}

/// With `ViewConfig::write_probability`, when the schema has a view whose
/// columns the engine can read, a statement that writes a view and fires
/// the triggers of `write`. `None` when the caller is to write a table.
/// Draws nothing from the RNG when the schema has no such view, so that
/// runs without views do not change.
pub(super) fn maybe_write_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    write: TriggerEventKind,
) -> Option<Result<Stmt, GenError>> {
    let schema = generator.schema();
    schema.readable_views().next()?;
    if !ctx.gen_bool_with_prob(generator.policy().view_config.write_probability) {
        return None;
    }
    // Conditions on the columns of a view stay small, so that no part of
    // them fails in one engine only.
    let mut policy = generator.policy().clone();
    policy.max_expr_depth = policy.max_expr_depth.min(3);
    policy.max_subquery_depth = policy.max_subquery_depth.min(1);
    let generator = SqlGen::<C>::new(schema.clone(), policy);
    let (view, trigger) = choose_written_view(&generator, ctx, write);
    // An UPDATE or DELETE of a view fires the triggers of the view for its
    // rows in the order of the query of the view, which the engines can
    // choose differently. When the effects can depend on that order, the
    // statement changes one row of the view, or a table instead.
    let one_row = match write {
        TriggerEventKind::Update | TriggerEventKind::Delete if order_sensitive(schema, &view) => {
            Some(key_filter(&generator, ctx, &view)?)
        }
        TriggerEventKind::Insert | TriggerEventKind::Update | TriggerEventKind::Delete => None,
    };
    if !ctx.in_trigger_body() {
        ctx.require_prepare_agreement();
    }
    Some(match write {
        TriggerEventKind::Insert => Ok(Stmt::Insert(insert_into_view(&generator, ctx, &view))),
        TriggerEventKind::Update => {
            update_view(&generator, ctx, &view, trigger.as_ref(), one_row).map(Stmt::Update)
        }
        TriggerEventKind::Delete => {
            delete_from_view(&generator, ctx, &view, one_row).map(Stmt::Delete)
        }
    })
}

/// The view that a statement writes, which fires the triggers of `write`.
/// With `ViewConfig::triggered_write_probability`, a view with an INSTEAD OF
/// trigger for `write`, which comes with it; otherwise any view.
fn choose_written_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    write: TriggerEventKind,
) -> (View, Option<Trigger>) {
    let schema = generator.schema();
    let config = &generator.policy().view_config;
    let mut served: Vec<(&View, &Trigger)> = Vec::new();
    for view in schema.readable_views() {
        for trigger in schema.triggers_on(&view.name, view.database.as_deref()) {
            if trigger.is_instead_of(write) {
                served.push((view, trigger));
            }
        }
    }
    if !served.is_empty() && ctx.gen_bool_with_prob(config.triggered_write_probability) {
        let (view, trigger) = served[ctx.gen_range(served.len())];
        return (view.clone(), Some(trigger.clone()));
    }
    let views: Vec<&View> = schema.readable_views().collect();
    (
        (*ctx.choose(&views).expect("the schema has a readable view")).clone(),
        None,
    )
}

/// Whether the effects of an UPDATE or DELETE of `view` can depend on the
/// order of the rows of the view. For example, SQLite can scan a covering
/// index where Turso scans the table. The INSTEAD OF triggers of the view
/// write tables and views once for each row. A trigger on a table that they
/// write, for example one that inserts a row with a new rowid, makes the
/// effects depend on the order. So does such a trigger behind a view that
/// they write. A trigger whose definition is unknown counts as such a
/// trigger.
fn order_sensitive(schema: &Schema, view: &View) -> bool {
    let mut pending = vec![view];
    let mut seen: HashSet<(&str, Option<&str>)> = HashSet::new();
    while let Some(view) = pending.pop() {
        if !seen.insert((view.name.as_str(), view.database.as_deref())) {
            continue;
        }
        for trigger in schema.triggers_on(&view.name, view.database.as_deref()) {
            let Some(definition) = &trigger.definition else {
                return true;
            };
            for written in &definition.writes {
                match schema.views.iter().find(|v| v.name == *written) {
                    Some(written_view) => pending.push(written_view),
                    None if schema.triggers.iter().any(|t| t.table_name == *written) => {
                        return true;
                    }
                    None => {}
                }
            }
        }
    }
    false
}

/// `column = value`, where `column` is the column of `view` that shows the
/// primary key of the one table that the view reads: a condition that keeps
/// at most one row of the view. `None` when the view reads more than one
/// table, or does not show a primary key of one column.
fn key_filter<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
) -> Option<Expr> {
    if view.sources.len() != 1 {
        return None;
    }
    let index = (0..view.columns.len()).find(|&index| {
        source_column(generator.schema(), view, index).is_some_and(|(table, column)| {
            table
                .single_primary_key()
                .is_some_and(|key| key.name == column.name)
        })
    })?;
    let column = Expr::column_ref(ctx, None, view.columns[index].name.clone());
    let value = view_column_value(generator, ctx, view, index);
    let value = Expr::literal(ctx, value);
    Some(Expr::binary_op(ctx, column, BinOp::Eq, value))
}

/// `INSERT INTO view [(columns)] VALUES ... | SELECT ...`, sometimes with a
/// conflict clause and RETURNING. Without a column list it gives every
/// column a value. The rows of a SELECT are ordered by every column, so
/// that the triggers see them in the same order in both engines.
fn insert_into_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
) -> InsertStmt {
    let policy = generator.policy();
    let config = &policy.view_config;
    let all: Vec<usize> = (0..view.columns.len()).collect();
    let (indexes, named) = match ctx.gen_range(3) {
        0 => (all, false),
        1 => (all, true),
        _ => (ctx.subsequence(&all, 1..=view.columns.len()), true),
    };
    let columns: Vec<String> = indexes
        .iter()
        .map(|&i| view.columns[i].name.clone())
        .collect();
    // In a trigger body, the SELECT can read the table that the triggers of
    // the view write. Then each firing copies that table into itself again,
    // and with recursive triggers one statement writes millions of rows
    // (seed 132 of the views-triggers profile). Thus the body uses VALUES.
    // The draw stays, so that a run with no insert into a view in a trigger
    // body gives the same statements as before.
    let select_source =
        ctx.gen_bool_with_prob(config.insert_select_probability) && !ctx.in_trigger_body();
    let (values, select) = if select_source {
        (
            Vec::new(),
            Some(Box::new(insert_source(generator, ctx, view, &indexes))),
        )
    } else {
        let rows = ctx.gen_range_inclusive(1, policy.insert_config.max_rows.clamp(1, 3));
        let values = (0..rows)
            .map(|_| {
                indexes
                    .iter()
                    .map(|&i| {
                        let lit = view_column_value(generator, ctx, view, i);
                        Expr::literal(ctx, lit)
                    })
                    .collect()
            })
            .collect();
        (values, None)
    };
    let conflict = view_conflict(ctx, generator, view, true);
    let returning = view_returning(ctx, policy, view);
    InsertStmt {
        with_clause: None,
        table: view.qualified_name(),
        columns: if named { columns } else { Vec::new() },
        values,
        select,
        conflict,
        upsert: None,
        returning,
    }
}

/// The SELECT of `INSERT INTO view ... SELECT`: one result column for each
/// inserted column, from a table or a view, ordered by every result column.
/// It sometimes reads the view itself, or a table that the view reads,
/// which the triggers of the insert then write.
fn insert_source<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
    indexes: &[usize],
) -> SelectStmt {
    let schema = generator.schema();
    let mut relations: Vec<Table> = schema
        .tables
        .iter()
        .filter(|t| !t.columns.is_empty() && t.database == view.database)
        .cloned()
        .collect();
    relations.extend(
        schema
            .readable_views()
            .filter(|v| v.database == view.database)
            .map(View::as_table),
    );
    let source = ctx
        .choose(&relations)
        .cloned()
        .unwrap_or_else(|| view.as_table());
    let columns = indexes
        .iter()
        .map(|_| {
            let column = ctx
                .choose(&source.columns)
                .expect("a relation that a view can read has columns")
                .clone();
            SelectColumn {
                expr: Expr::column_ref(ctx, None, column.name),
                alias: None,
            }
        })
        .collect();
    let where_clause = if ctx.gen_bool() {
        ctx.with_table_scope([(source.clone(), None)], |ctx| {
            generate_condition(generator, ctx).ok()
        })
    } else {
        None
    };
    let order_by = (1..=indexes.len())
        .map(|position| OrderByItem {
            expr: Expr::Literal(Literal::Integer(position as i64)),
            direction: OrderDirection::Asc,
            nulls: None,
        })
        .collect();
    SelectStmt {
        with_clause: None,
        distinct: false,
        columns,
        from: Some(FromClause {
            source: FromSource::Table(source.qualified_name()),
            alias: None,
        }),
        joins: Vec::new(),
        where_clause,
        group_by: None,
        compounds: Vec::new(),
        order_by,
        limit: None,
        offset: None,
    }
}

/// `UPDATE view SET ... [WHERE ...]`, sometimes with a conflict clause and
/// RETURNING. When `trigger` has `UPDATE OF` columns, the statement usually
/// sets one of them, so that the trigger fires. With `one_row`, that
/// condition is the WHERE clause.
fn update_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
    trigger: Option<&Trigger>,
    one_row: Option<Expr>,
) -> Result<UpdateStmt, GenError> {
    let policy = generator.policy();
    let names: Vec<String> = view.columns.iter().map(|c| c.name.clone()).collect();
    let mut set_columns = ctx.subsequence(&names, 1..=policy.update_config.max_set_clauses);
    let update_of = trigger
        .and_then(|t| t.definition.as_ref())
        .map(|definition| definition.update_of.clone())
        .unwrap_or_default();
    if !update_of.is_empty() && ctx.gen_bool_with_prob(0.8) {
        let column = ctx.choose(&update_of).expect("not empty").clone();
        if !set_columns.contains(&column) && names.contains(&column) {
            set_columns.push(column);
        }
    }
    let mut sets = Vec::with_capacity(set_columns.len());
    for name in set_columns {
        let index = names
            .iter()
            .position(|n| *n == name)
            .expect("a view column");
        let value = match ctx.gen_range(4) {
            0 => {
                let other = ctx.choose(&names).expect("a view has columns").clone();
                Expr::column_ref(ctx, None, other)
            }
            1 if matches!(
                view.columns[index].data_type,
                DataType::Integer | DataType::Real | DataType::Numeric
            ) =>
            {
                let column = Expr::column_ref(ctx, None, name.clone());
                let one = Expr::literal(ctx, Literal::Integer(1));
                Expr::binary_op(ctx, column, BinOp::Add, one)
            }
            _ => {
                let lit = view_column_value(generator, ctx, view, index);
                Expr::literal(ctx, lit)
            }
        };
        sets.push((name, value));
    }
    let where_clause = match one_row {
        Some(filter) => Some(filter),
        None if ctx.gen_bool_with_prob(policy.update_config.where_probability) => {
            Some(view_condition(generator, ctx, view)?)
        }
        None => None,
    };
    Ok(UpdateStmt {
        with_clause: None,
        table: view.qualified_name(),
        alias: None,
        sets,
        from: None,
        joins: Vec::new(),
        where_clause,
        conflict: view_conflict(ctx, generator, view, false),
        returning: view_returning(ctx, policy, view),
        not_indexed: false,
    })
}

/// `DELETE FROM view [WHERE ...]`, sometimes with RETURNING. With
/// `one_row`, that condition is the WHERE clause.
fn delete_from_view<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
    one_row: Option<Expr>,
) -> Result<DeleteStmt, GenError> {
    let policy = generator.policy();
    let where_clause = match one_row {
        Some(filter) => Some(filter),
        None if ctx.gen_bool_with_prob(policy.delete_config.where_probability) => {
            Some(view_condition(generator, ctx, view)?)
        }
        None => None,
    };
    Ok(DeleteStmt {
        with_clause: None,
        table: view.qualified_name(),
        where_clause,
        returning: view_returning(ctx, policy, view),
    })
}

/// A value for column `index` of `view`: a value that the column of its
/// source table takes in generated writes, so that keys collide, or a
/// random value of the column's type. A value for a source column is kept
/// as a stored literal of that column, so that later conditions find the
/// rows that a trigger writes.
fn view_column_value<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
    index: usize,
) -> Literal {
    let policy = generator.policy();
    match source_column(generator.schema(), view, index) {
        Some((table, column)) => {
            let lit = generate_column_value(generator, ctx, table, column);
            ctx.remember_stored_literal(
                &stored_literal_table_key(policy, table),
                &column.name,
                &lit,
            );
            lit
        }
        None => generate_literal(ctx, view.columns[index].data_type, policy),
    }
}

/// A WHERE condition on the columns of `view`: half of the time a test of
/// one column against a value that its source column holds, otherwise a
/// generated condition.
fn view_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    view: &View,
) -> Result<Expr, GenError> {
    let policy = generator.policy();
    let testable: Vec<usize> = (0..view.columns.len())
        .filter(|&i| !matches!(view.columns[i].data_type, DataType::Blob))
        .collect();
    if let Some(&index) = ctx.choose(&testable).filter(|_| ctx.gen_bool()) {
        let column = &view.columns[index];
        let value = Expr::column_ref(ctx, None, column.name.clone());
        let (table_key, source_column) = match source_column(generator.schema(), view, index) {
            Some((table, source)) => (stored_literal_table_key(policy, table), source.clone()),
            None => (String::new(), column.clone()),
        };
        return Ok(value_test(ctx, policy, value, &table_key, &source_column));
    }
    let condition = ctx.with_table_scope([(view.as_table(), None)], |ctx| {
        generate_condition(generator, ctx)
    });
    Ok(match condition {
        Ok(condition) => condition,
        Err(_) => {
            let column = view.columns[0].name.clone();
            let value = Expr::column_ref(ctx, None, column);
            Expr::is_null(ctx, value, true)
        }
    })
}

/// The table that column `index` of `view` shows unchanged, with that
/// column, when it is a column of a table of the schema.
fn source_column<'a>(
    schema: &'a Schema,
    view: &View,
    index: usize,
) -> Option<(&'a Table, &'a ColumnDef)> {
    let (source, column) = view.column_source(index)?;
    let table = schema.tables.iter().find(|t| {
        t.name == source
            && (t.database == view.database || (t.database.is_none() && view.database.is_some()))
    })?;
    let column = table.columns.iter().find(|c| c.name == column)?;
    Some((table, column))
}

/// With `ViewConfig::conflict_probability`, an OR clause for a write of a
/// view. It replaces the conflict clauses of the statements of the triggers
/// that the write fires. OR FAIL keeps the changes of the rows before the
/// failing one, so it is only for an INSERT (`allow_fail`), whose rows have
/// a fixed order.
///
/// A STRICT table that the triggers write can show
/// [`KnownGap::StrictTypeCheckBeforeRowidConflict`] with any clause but
/// ABORT: the engines then resolve different errors. While the policy
/// avoids it, such a write gets no clause.
fn view_conflict<C: Capabilities>(
    ctx: &mut Context,
    generator: &SqlGen<C>,
    view: &View,
    allow_fail: bool,
) -> Option<ConflictClause> {
    let policy = generator.policy();
    if !ctx.gen_bool_with_prob(policy.view_config.conflict_probability) {
        return None;
    }
    let mut clauses = vec![
        ConflictClause::Ignore,
        ConflictClause::Replace,
        ConflictClause::Abort,
        ConflictClause::Rollback,
    ];
    if allow_fail {
        clauses.push(ConflictClause::Fail);
    }
    let clause = ctx.choose(&clauses).copied()?;
    let gap = KnownGap::StrictTypeCheckBeforeRowidConflict;
    let schema = generator.schema();
    if !matches!(clause, ConflictClause::Abort)
        && policy.avoids(gap)
        && triggers_may_write_strict_table(schema, view)
    {
        ctx.record_avoided_gap(gap);
        return None;
    }
    Some(clause)
}

/// Whether a trigger that a write of `view` fires may write a STRICT
/// table: a table that the view reads, that a trigger of the view writes,
/// or any table when the triggers write another view.
fn triggers_may_write_strict_table(schema: &Schema, view: &View) -> bool {
    let mut written: Vec<&str> = view.sources.iter().map(String::as_str).collect();
    for trigger in schema.triggers_on(&view.name, view.database.as_deref()) {
        if let Some(definition) = &trigger.definition {
            written.extend(definition.writes.iter().map(String::as_str));
        }
    }
    let writes_view = written
        .iter()
        .any(|name| schema.views.iter().any(|v| v.name == *name));
    schema
        .tables
        .iter()
        .any(|t| t.strict && (writes_view || written.contains(&t.name.as_str())))
}

/// With `ViewConfig::returning_probability`, a RETURNING clause of a write
/// of `view`: `*`, or one to three of its columns.
fn view_returning(ctx: &mut Context, policy: &Policy, view: &View) -> Option<Vec<Expr>> {
    if !ctx.gen_bool_with_prob(policy.view_config.returning_probability) {
        return None;
    }
    if ctx.gen_bool_with_prob(0.3) {
        return Some(vec![Expr::ColumnRef(ColumnRef {
            table: None,
            column: "*".to_string(),
        })]);
    }
    let count = ctx.gen_range_inclusive(1, view.columns.len().min(3));
    Some(
        (0..count)
            .map(|_| {
                let column = ctx
                    .choose(&view.columns)
                    .expect("a view has columns")
                    .clone();
                Expr::column_ref(ctx, None, column.name)
            })
            .collect(),
    )
}

/// A test of `value`, the value of `column` of the table whose stored
/// literals have the key `table_key`: see [`literal_test`]. A literal is a
/// value that the column holds or a random one.
fn value_test(
    ctx: &mut Context,
    policy: &Policy,
    value: Expr,
    table_key: &str,
    column: &ColumnDef,
) -> Expr {
    literal_test(ctx, value, |ctx| {
        let lit = ctx
            .choose_stored_literal(table_key, &column.name)
            .filter(|_| ctx.gen_bool())
            .unwrap_or_else(|| generate_literal(ctx, column.data_type, policy));
        Expr::literal(ctx, lit)
    })
}

/// A test of `value`: IS [NOT] NULL, BETWEEN two literals, or a comparison
/// with a literal. `literal` gives each literal.
pub(super) fn literal_test(
    ctx: &mut Context,
    value: Expr,
    mut literal: impl FnMut(&mut Context) -> Expr,
) -> Expr {
    match ctx.gen_range(6) {
        0 => {
            let negated = ctx.gen_bool();
            Expr::is_null(ctx, value, negated)
        }
        1 => {
            let low = literal(ctx);
            let high = literal(ctx);
            Expr::between(ctx, value, low, high, false)
        }
        _ => {
            const OPERATORS: [BinOp; 6] = [
                BinOp::Eq,
                BinOp::Ne,
                BinOp::Lt,
                BinOp::Le,
                BinOp::Gt,
                BinOp::Ge,
            ];
            let op = OPERATORS[ctx.gen_range(OPERATORS.len())];
            let rhs = literal(ctx);
            Expr::binary_op(ctx, value, op, rhs)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Full;
    use crate::ast::{TriggerEventKind, TriggerStmt, TriggerTiming};
    use crate::schema::{SchemaBuilder, TriggerDefinition, is_plain_identifier};

    fn tables() -> SchemaBuilder {
        SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("a", DataType::Integer),
                    ColumnDef::new("b", DataType::Text),
                    ColumnDef::new("c", DataType::Blob),
                ],
            ))
            .table(Table::new(
                "u",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("t_id", DataType::Integer),
                    ColumnDef::new("d", DataType::Real),
                ],
            ))
    }

    /// `v (id, a, b) AS SELECT id, a, b FROM t`.
    fn view_v() -> View {
        View::new(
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
        )
    }

    fn instead_of(name: &str, view: &str, event: TriggerEventKind, update_of: &[&str]) -> Trigger {
        Trigger::new(name, view).with_definition(TriggerDefinition {
            timing: TriggerTiming::InsteadOf,
            event,
            update_of: update_of.iter().map(|c| c.to_string()).collect(),
            writes: vec!["t".to_string()],
        })
    }

    #[test]
    fn created_views_read_the_tables_and_name_every_column() {
        let generator: SqlGen<Full> = SqlGen::new(tables().build(), Policy::default());
        let (mut joins, mut filters, mut column_lists) = (0, 0, 0);
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            let Stmt::CreateView(view) = generate_create_view(&generator, &mut ctx).unwrap() else {
                panic!("not a CREATE VIEW");
            };
            assert!(ctx.take_prepare_agreement(), "seed {seed}");
            let select = &view.select;
            let Some(FromClause {
                source: FromSource::Table(first),
                ..
            }) = &select.from
            else {
                panic!("seed {seed}: {view} reads no table");
            };
            assert!(["t", "u"].contains(&first.as_str()), "seed {seed}: {view}");
            assert!(select.joins.len() <= 1, "seed {seed}: {view}");
            for column in &select.columns {
                let named = match (&column.alias, &column.expr) {
                    (Some(alias), _) => is_plain_identifier(alias),
                    (None, Expr::ColumnRef(column)) => is_plain_identifier(&column.column),
                    (None, _) => !view.columns.is_empty(),
                };
                assert!(named, "seed {seed}: {view} has a column without a name");
                if let (false, Expr::ColumnRef(column)) = (select.joins.is_empty(), &column.expr) {
                    assert!(column.table.is_some(), "seed {seed}: {view}");
                }
            }
            if !view.columns.is_empty() {
                assert_eq!(view.columns.len(), select.columns.len(), "seed {seed}");
                assert!(
                    view.columns.iter().all(|c| is_plain_identifier(c)),
                    "{view}"
                );
                column_lists += 1;
            }
            joins += usize::from(!select.joins.is_empty());
            filters += usize::from(select.where_clause.is_some());
        }
        assert!(joins > 30 && filters > 30 && column_lists > 30);
    }

    #[test]
    fn a_main_view_reads_the_main_database_only() {
        let schema = tables()
            .database("temp")
            .table(
                Table::new(
                    "tt",
                    vec![ColumnDef::new("id", DataType::Integer).primary_key()],
                )
                .in_database("temp"),
            )
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, Policy::default());
        let mut temp_reads = 0;
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            let Stmt::CreateView(view) = generate_create_view(&generator, &mut ctx).unwrap() else {
                panic!("not a CREATE VIEW");
            };
            let sql = view.to_string();
            if sql.contains("FROM tt") || sql.contains("JOIN tt") {
                assert!(view.temporary, "seed {seed}: {sql}");
                temp_reads += 1;
            }
        }
        assert!(temp_reads > 0);
    }

    #[test]
    fn drop_view_names_a_view_of_the_schema() {
        let schema = tables().view(view_v().in_database("temp")).build();
        let generator: SqlGen<Full> = SqlGen::new(schema, Policy::default());
        let mut ctx = Context::new_with_seed(1);
        let Stmt::DropView(drop) = generate_drop_view(&generator, &mut ctx).unwrap() else {
            panic!("not a DROP VIEW");
        };
        assert_eq!(drop.name, "temp.v");
        let generator: SqlGen<Full> = SqlGen::new(tables().build(), Policy::default());
        let Stmt::DropView(drop) = generate_drop_view(&generator, &mut ctx).unwrap() else {
            panic!("not a DROP VIEW");
        };
        assert!(drop.if_exists && drop.name.starts_with("view_"), "{drop}");
    }

    #[test]
    fn writes_draw_nothing_more_without_a_view() {
        use crate::generate::stmt::{generate_delete, generate_insert, generate_update};
        let mut writes_views = Policy::default();
        writes_views.view_config.write_probability = 1.0;
        let with = SqlGen::<Full>::new(tables().build(), writes_views);
        let without = SqlGen::<Full>::new(tables().build(), Policy::default());
        for seed in 0..100 {
            for generate in [generate_insert, generate_update, generate_delete] {
                let first = generate(&with, &mut Context::new_with_seed(seed)).unwrap();
                let second = generate(&without, &mut Context::new_with_seed(seed)).unwrap();
                assert_eq!(first.to_string(), second.to_string());
            }
        }
    }

    #[test]
    fn writes_go_to_the_view_whose_trigger_serves_them() {
        use crate::generate::stmt::{generate_delete, generate_insert, generate_update};
        let w = View {
            name: "w".to_string(),
            ..view_v()
        };
        let schema = tables()
            .view(view_v())
            .view(w)
            .trigger(instead_of("trg_w", "w", TriggerEventKind::Insert, &[]))
            .trigger(instead_of("trg_v", "v", TriggerEventKind::Update, &["a"]))
            .build();
        let mut policy = Policy::default();
        policy.view_config.write_probability = 1.0;
        policy.view_config.triggered_write_probability = 1.0;
        let generator = SqlGen::<Full>::new(schema, policy);
        let mut sets_a = 0;
        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            let Stmt::Insert(insert) = generate_insert(&generator, &mut ctx).unwrap() else {
                panic!("not an INSERT");
            };
            assert_eq!(insert.table, "w");
            assert!(ctx.take_prepare_agreement());
            let Stmt::Update(update) = generate_update(&generator, &mut ctx).unwrap() else {
                panic!("not an UPDATE");
            };
            assert_eq!(update.table, "v");
            sets_a += usize::from(update.sets.iter().any(|(column, _)| column == "a"));
            let Stmt::Delete(delete) = generate_delete(&generator, &mut ctx).unwrap() else {
                panic!("not a DELETE");
            };
            // No trigger serves a DELETE: it goes to any view and fails.
            assert!(["v", "w"].contains(&delete.table.as_str()));
        }
        assert!(
            sets_a > 70,
            "{sets_a} of 100 updates fire the UPDATE OF trigger"
        );
    }

    #[test]
    fn a_view_whose_triggers_fire_table_triggers_is_written_one_row_at_a_time() {
        use crate::generate::stmt::{generate_delete, generate_update};
        let table_trigger = Trigger::new("trg_t", "t").with_definition(TriggerDefinition {
            timing: TriggerTiming::After,
            event: TriggerEventKind::Delete,
            update_of: Vec::new(),
            writes: vec!["u".to_string()],
        });
        let view_triggers = || {
            tables()
                .view(view_v())
                .trigger(instead_of("trg_u", "v", TriggerEventKind::Update, &[]))
                .trigger(instead_of("trg_d", "v", TriggerEventKind::Delete, &[]))
        };
        let mut policy = Policy::default();
        policy.view_config.write_probability = 1.0;
        policy.view_config.triggered_write_probability = 1.0;
        policy.update_config.where_probability = 0.0;
        policy.delete_config.where_probability = 0.0;
        // (writes of the view, writes of one row of the view)
        let count = |schema: Schema| {
            let generator = SqlGen::<Full>::new(schema, policy.clone());
            let (mut writes, mut one_row) = (0, 0);
            for seed in 0..50 {
                let mut ctx = Context::new_with_seed(seed);
                for stmt in [
                    generate_update(&generator, &mut ctx).unwrap(),
                    generate_delete(&generator, &mut ctx).unwrap(),
                ] {
                    let (table, filter) = match &stmt {
                        Stmt::Update(update) => (&update.table, &update.where_clause),
                        Stmt::Delete(delete) => (&delete.table, &delete.where_clause),
                        other => panic!("not a write: {other}"),
                    };
                    if table == "v" {
                        writes += 1;
                        one_row += usize::from(
                            filter
                                .as_ref()
                                .is_some_and(|filter| filter.to_string().starts_with("id = ")),
                        );
                    }
                }
            }
            (writes, one_row)
        };
        assert_eq!(count(view_triggers().build()), (100, 0));
        assert_eq!(
            count(view_triggers().trigger(table_trigger).build()),
            (100, 100)
        );
        // Without a key to find one row, the statements write tables.
        let keyless = View {
            column_sources: vec![None; 3],
            ..view_v()
        };
        let schema = tables()
            .view(keyless)
            .trigger(instead_of("trg_d", "v", TriggerEventKind::Delete, &[]))
            .trigger(
                Trigger::new("trg_t", "t").with_definition(TriggerDefinition {
                    timing: TriggerTiming::After,
                    event: TriggerEventKind::Delete,
                    update_of: Vec::new(),
                    writes: vec!["u".to_string()],
                }),
            )
            .build();
        assert_eq!(count(schema), (0, 0));
    }

    #[test]
    fn insert_into_a_view_in_a_trigger_body_uses_values() {
        use crate::generate::stmt::generate_create_trigger;
        use crate::policy::TriggerBodyStmtWeights;
        let mut policy = Policy::default();
        policy.view_config.write_probability = 1.0;
        policy.view_config.insert_select_probability = 1.0;
        policy.trigger_config.timing_weights.instead_of = 0;
        policy.trigger_config.body_stmt_weights = TriggerBodyStmtWeights {
            insert: 1,
            update: 0,
            delete: 0,
            select: 0,
        };
        let generator = SqlGen::<Full>::new(tables().view(view_v()).build(), policy);
        let mut view_inserts = 0;
        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            let Stmt::CreateTrigger(trigger) =
                generate_create_trigger(&generator, &mut ctx).unwrap()
            else {
                panic!("not a CREATE TRIGGER");
            };
            for stmt in &trigger.body {
                if let TriggerStmt::Insert(insert) = stmt
                    && insert.table == "v"
                {
                    assert!(insert.select.is_none(), "{trigger}");
                    view_inserts += 1;
                }
            }
        }
        assert!(view_inserts > 50, "{view_inserts}");
    }

    #[test]
    fn insert_select_into_a_view_orders_by_every_column() {
        use crate::generate::stmt::generate_insert;
        let mut policy = Policy::default();
        policy.view_config.write_probability = 1.0;
        policy.view_config.insert_select_probability = 1.0;
        let generator = SqlGen::<Full>::new(tables().view(view_v()).build(), policy);
        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            let Stmt::Insert(insert) = generate_insert(&generator, &mut ctx).unwrap() else {
                panic!("not an INSERT");
            };
            let select = insert.select.as_ref().expect("INSERT ... SELECT");
            assert!(insert.values.is_empty());
            let width = if insert.columns.is_empty() {
                3
            } else {
                insert.columns.len()
            };
            assert_eq!(select.columns.len(), width, "{insert}");
            assert_eq!(select.order_by.len(), width, "{insert}");
        }
    }
}
