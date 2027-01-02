//! SELECT statement generation.

use std::collections::BTreeSet;

use crate::SqlGen;
use crate::ast::{
    BinOp, CompoundOperator, CompoundSelectArm, CteDefinition, CteMaterialization, Expr,
    FromClause, FromSource, GroupByClause, JoinClause, JoinConstraint, JoinType, Literal,
    NullsOrder, OrderByItem, OrderDirection, SelectColumn, SelectStmt, WindowFrame,
    WindowFrameBoundary, WindowFrameExclude, WindowFrameMode, WithClause,
};
use crate::capabilities::Capabilities;
use crate::context::{Context, ScopedTable};
use crate::error::GenError;
use crate::functions::{PG_AGGREGATE_FUNCTIONS, aggregate_result_depends_on_input_order};
use crate::generate::expr::generate_condition;
use crate::generate::expr::generate_expr;
use crate::generate::literal::{PgValueLimit, generate_literal, generate_pg_literal};
use crate::generate::typed::{
    generate_typed_expr, is_pg_type, tables_with_column_of, typed_column_ref, typed_literal_expr,
};
use crate::policy::{Dialect, SelectConfig, WindowFramePolicy};
use crate::schema::{ColumnDef, DataType, Table};
use crate::trace::Origin;
use sql_gen_macros::trace_gen;

/// Generate a SELECT statement.
pub(crate) fn generate_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<crate::ast::Stmt, GenError> {
    if generator.schema().tables.is_empty()
        || ctx.gen_bool_with_prob(generator.policy().select_config.tableless_probability)
    {
        let select = generate_tableless_select(generator, ctx)?;
        return Ok(crate::ast::Stmt::Select(select));
    }

    let select = generate_select_impl(generator, ctx, SelectMode::Full, None)?;
    Ok(crate::ast::Stmt::Select(select))
}

/// Generate a table-less SELECT statement (e.g. `SELECT 1+2, abs(-5)`).
///
/// The columns are expressions without column references. Subqueries inside
/// them can still read tables. A WHERE clause is added with
/// `SelectConfig::tableless_where_probability`.
#[trace_gen(Origin::Select)]
fn generate_tableless_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<SelectStmt, GenError> {
    assert!(ctx.tables_in_scope().is_empty());
    let num_cols = ctx.gen_range_inclusive(1, 3);
    let mut columns = Vec::with_capacity(num_cols);

    for i in 0..num_cols {
        let expr = generate_tableless_expr(generator, ctx)?;
        columns.push(SelectColumn {
            expr,
            alias: Some(format!("expr{i}")),
        });
    }
    let where_clause =
        if ctx.gen_bool_with_prob(generator.policy().select_config.tableless_where_probability) {
            Some(match generator.policy().dialect {
                Dialect::Sqlite => generate_tableless_expr(generator, ctx)?,
                Dialect::Postgres => generate_typed_expr(generator, ctx, 0, DataType::Boolean)?,
            })
        } else {
            None
        };

    Ok(SelectStmt {
        with_clause: None,
        distinct: false,
        columns,
        from: None,
        joins: vec![],
        where_clause,
        group_by: None,
        compounds: vec![],
        order_by: vec![],
        limit: None,
        offset: None,
    })
}

/// Generate an expression for a SELECT without FROM. Falls back to a literal
/// when the expression generator finds nothing it can build without a table,
/// for example a subquery when the schema has no tables.
fn generate_tableless_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    match generate_expr(generator, ctx, 0) {
        Ok(expr) => Ok(expr),
        Err(_) => {
            let types = [DataType::Integer, DataType::Real, DataType::Text];
            let data_type = *ctx.choose(&types).unwrap();
            let lit = generate_literal(ctx, data_type, generator.policy());
            Ok(Expr::literal(ctx, lit))
        }
    }
}

/// Controls the SELECT shape required by its caller.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SelectMode {
    /// Normal SELECT — arbitrary columns, clauses governed by `SelectConfig`.
    Full,
    /// Scalar subquery — exactly 1 output column, LIMIT 1, no alias/offset.
    /// Probabilities come from the `subquery_*` fields in `SelectConfig`.
    Scalar,
    /// EXISTS subquery — one table, no clauses that prevent a semi-join.
    Exists,
    /// IN subquery — one column and no clauses that prevent a semi-join.
    In,
}

/// Generate correlation keys accepted by the subquery unnesting optimizer.
///
/// Unnesting currently accepts only `=` between an inner column and an outer
/// column. Generate one or two such keys, with either operand order. Other
/// correlation operators cannot exercise rewritten-versus-correlated plans
/// until the optimizer knows how to rewrite them.
fn generate_supported_correlation_predicate(ctx: &mut Context) -> Option<Expr> {
    let outer_tables = ctx.outer_tables()?.to_vec();
    let inner_tables = ctx.tables_in_scope().to_vec();
    let mut pairs = Vec::new();
    for inner in &inner_tables {
        for inner_column in inner.table.filterable_columns() {
            for outer in &outer_tables {
                for outer_column in outer.table.filterable_columns() {
                    if inner_column.data_type == outer_column.data_type {
                        pairs.push((
                            inner.qualifier.clone(),
                            inner_column.name.clone(),
                            outer.qualifier.clone(),
                            outer_column.name.clone(),
                        ));
                    }
                }
            }
        }
    }
    let pairs = ctx.subsequence(&pairs, 1..=2);
    let mut predicates = Vec::with_capacity(pairs.len());
    for (inner_table, inner_column, outer_table, outer_column) in pairs {
        let inner = Expr::column_ref(ctx, Some(inner_table), inner_column);
        let outer = Expr::column_ref(ctx, Some(outer_table), outer_column);
        let (left, right) = if ctx.gen_bool() {
            (inner, outer)
        } else {
            (outer, inner)
        };
        predicates.push(Expr::binary_op(ctx, left, BinOp::Eq, right));
    }
    let mut predicates = predicates.into_iter();
    let first = predicates.next()?;
    ctx.record_correlated_subquery();
    Some(predicates.fold(first, |left, right| {
        Expr::binary_op(ctx, left, BinOp::And, right)
    }))
}

/// Generate a simple single-column SELECT (for scalar subqueries).
///
/// Always returns exactly one column. Non-aggregate forms use `LIMIT 1`;
/// ungrouped aggregate forms already return one row.
#[trace_gen(Origin::Subquery)]
pub(super) fn generate_simple_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<SelectStmt, GenError> {
    generate_select_impl(generator, ctx, SelectMode::Scalar, None)
}

/// Generate the SELECT inside an EXISTS expression.
#[trace_gen(Origin::Subquery)]
pub(super) fn generate_exists_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<SelectStmt, GenError> {
    generate_select_impl(generator, ctx, SelectMode::Exists, None)
}

/// Generate the single-column SELECT inside an IN expression.
#[trace_gen(Origin::Subquery)]
pub(super) fn generate_in_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<SelectStmt, GenError> {
    generate_select_impl(generator, ctx, SelectMode::In, None)
}

/// Generate a scalar subquery whose one column has type `want`.
#[trace_gen(Origin::Subquery)]
pub(super) fn generate_typed_scalar_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    want: DataType,
) -> Result<SelectStmt, GenError> {
    generate_select_impl(generator, ctx, SelectMode::Scalar, Some(want))
}

/// Generate the SELECT inside an IN expression, with one column of type
/// `want`.
#[trace_gen(Origin::Subquery)]
pub(super) fn generate_typed_in_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    want: DataType,
) -> Result<SelectStmt, GenError> {
    generate_select_impl(generator, ctx, SelectMode::In, Some(want))
}

/// The alias of a subquery in FROM, and the name of the table that describes
/// its result columns.
const DERIVED_TABLE_ALIAS: &str = "derived";

/// Shared implementation for both full and scalar SELECT generation.
///
/// Chooses a table, optionally generates a CTE and alias, then enters
/// a table scope with the primary table before delegating to the inner
/// implementation. With `result_type`, a scalar or IN subquery reads a table
/// that has a column of that type and returns a value of that type.
fn generate_select_impl<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    mode: SelectMode,
    result_type: Option<DataType>,
) -> Result<SelectStmt, GenError> {
    let table = match result_type {
        None => ctx.choose(&generator.schema().tables),
        Some(want) => {
            let tables: Vec<&Table> = tables_with_column_of(generator.schema(), want).collect();
            ctx.choose(&tables).copied()
        }
    }
    .ok_or_else(|| GenError::schema_empty("tables"))?
    .clone();
    let select_config = &generator.policy().select_config;
    let ident_config = &generator.policy().identifier_config;

    // --- CTE ---
    let (with_clause, cte_tables) =
        if mode == SelectMode::Full && ctx.gen_bool_with_prob(select_config.cte_probability) {
            let (wc, tables) = generate_with_clause(generator, ctx)?;
            (Some(wc), tables)
        } else {
            (None, vec![])
        };

    // --- Derived table ---
    // Only a SELECT with no enclosing tables gets one: a subquery in FROM cannot
    // refer to the columns of an enclosing query.
    let derived = if mode == SelectMode::Full
        && ctx.tables_in_scope().is_empty()
        && ctx.gen_bool_with_prob(select_config.derived_table_probability)
    {
        generate_derived_table(generator, ctx)?
    } else {
        None
    };

    // --- Choose FROM source: a derived table, the primary table or a CTE table ---
    let (derived_select, derived_table) = derived.unzip();
    let from_table = if let Some(derived_table) = derived_table {
        derived_table
    } else if !cte_tables.is_empty() && ctx.gen_bool() {
        // Use a CTE table as the FROM source
        let idx = ctx.gen_range(cte_tables.len());
        cte_tables[idx].clone()
    } else {
        table
    };

    // --- Alias for primary table ---
    let from_alias = if derived_select.is_some() {
        None
    } else if mode != SelectMode::Full
        && !ctx.tables_in_scope().is_empty()
        && select_config.subquery_correlation_probability > 0.0
    {
        let enclosing_qualifiers: Vec<String> = ctx
            .tables_in_scope()
            .iter()
            .map(|table| table.qualifier.clone())
            .collect();
        let alias = loop {
            let candidate = ctx.next_table_alias();
            if !enclosing_qualifiers.contains(&candidate) {
                break candidate;
            }
        };
        Some(alias)
    } else if mode == SelectMode::Full
        && ident_config.generate_table_aliases
        && ctx.gen_bool_with_prob(select_config.table_alias_probability)
    {
        Some(format!(
            "{}{}",
            ident_config.table_alias_prefix,
            ctx.gen_range(ident_config.alias_suffix_range)
        ))
    } else {
        None
    };

    // Only the FROM source table goes into scope. Extra CTE tables are defined
    // in the WITH clause but not referenced in FROM/JOIN, so column refs to them
    // would produce invalid SQL (e.g. `SELECT cte_0.x FROM users`).
    let scope_entries: Vec<(Table, Option<String>)> = vec![(from_table, from_alias)];

    let mut select = ctx.with_table_scope(scope_entries, |ctx| {
        generate_select_impl_inner(generator, ctx, mode, result_type)
    })?;

    if let Some(derived_select) = derived_select {
        select.from = Some(FromClause {
            source: FromSource::Derived(Box::new(derived_select)),
            alias: Some(DERIVED_TABLE_ALIAS.to_string()),
        });
    }
    select.with_clause = with_clause;
    Ok(select)
}

/// Inner implementation, runs inside a table scope frame.
///
/// The primary table is already in scope when this is called. `result_type`
/// is the type of the one column of a scalar or IN subquery.
fn generate_select_impl_inner<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    mode: SelectMode,
    result_type: Option<DataType>,
) -> Result<SelectStmt, GenError> {
    let select_config = &generator.policy().select_config;

    // --- JOINs ---
    let join_config = &select_config.join_config;
    let mut joins = if mode == SelectMode::Full
        && ctx.gen_bool_with_prob(join_config.join_probability)
        && !generator.schema().tables.is_empty()
    {
        generate_join_clauses(generator, ctx)?
    } else {
        vec![]
    };
    if !joins.is_empty() && ctx.gen_bool_with_prob(join_config.parenthesized_group_probability) {
        // An alias on a parenthesized join hides the tables inside it in
        // PostgreSQL, so their qualified columns no longer resolve.
        let aliases = generator.policy().dialect == Dialect::Sqlite;
        add_parenthesized_groups(ctx, &mut joins, aliases);
    }

    let gb_prob = match mode {
        SelectMode::Full => select_config.group_by_probability,
        SelectMode::Scalar => select_config.subquery_group_by_probability,
        SelectMode::Exists | SelectMode::In => 0.0,
    };
    let where_prob = match mode {
        SelectMode::Full => select_config.where_probability,
        SelectMode::Scalar | SelectMode::Exists | SelectMode::In => {
            select_config.subquery_where_probability
        }
    };
    let order_by_prob = match mode {
        SelectMode::Full => select_config.order_by_probability,
        SelectMode::Scalar => select_config.subquery_order_by_probability,
        SelectMode::Exists | SelectMode::In => 0.0,
    };

    // --- GROUP BY ---
    let group_by = if ctx.gen_bool_with_prob(gb_prob) {
        match mode {
            SelectMode::Full => Some(generate_group_by_clause(generator, ctx)?),
            // Scalar: single GROUP BY column, no HAVING
            SelectMode::Scalar if ctx.tables_in_scope()[0].table.columns.len() >= 2 => {
                let expr = pick_scoped_column_ref(ctx)?;
                Some(GroupByClause {
                    exprs: vec![expr],
                    having: None,
                })
            }
            SelectMode::Scalar | SelectMode::Exists | SelectMode::In => None,
        }
    } else {
        None
    };
    let scalar_aggregate_without_group = mode == SelectMode::Scalar
        && group_by.is_none()
        && ctx.gen_bool_with_prob(select_config.subquery_aggregate_probability);

    // --- Columns ---
    let mut columns = match mode {
        SelectMode::Full => {
            if let Some(gb) = &group_by {
                generate_grouped_select_columns(generator, ctx, &gb.exprs)?
            } else {
                generate_select_columns(generator, ctx)?
            }
        }
        SelectMode::Scalar => {
            let expr = if group_by.is_some() || scalar_aggregate_without_group {
                // Aggregate output column
                match result_type {
                    None => generate_aggregate_call(generator, ctx)?,
                    Some(want) => generate_typed_aggregate_call(generator, ctx, Some(want))?,
                }
            } else {
                match result_type {
                    None => pick_scoped_column_ref(ctx)?,
                    Some(want) => typed_column_ref(ctx, want).ok_or_else(|| {
                        GenError::exhausted("scalar_subquery", "no column of the type")
                    })?,
                }
            };
            vec![SelectColumn { expr, alias: None }]
        }
        SelectMode::Exists | SelectMode::In => {
            let expr = match result_type {
                None => pick_scoped_column_ref(ctx)?,
                Some(want) => typed_column_ref(ctx, want)
                    .ok_or_else(|| GenError::exhausted("in_subquery", "no column of the type"))?,
            };
            vec![SelectColumn { expr, alias: None }]
        }
    };

    // When there is no GROUP BY and `restrict_mixed_aggregates` is enabled,
    // the result column list must not mix aggregate and non-aggregate
    // expressions (e.g. `SELECT COUNT(a), b FROM t` is invalid).
    // If a mix is detected, replace all aggregate columns with column refs.
    if group_by.is_none() && select_config.restrict_mixed_aggregates && !columns.is_empty() {
        let has_agg = columns.iter().any(|c| c.expr.contains_aggregate());
        let has_non_agg = columns.iter().any(|c| !c.expr.contains_aggregate());
        if has_agg && has_non_agg {
            for col in &mut columns {
                if col.expr.contains_aggregate() {
                    col.expr = pick_scoped_column_ref(ctx)?;
                }
            }
        }
    }

    // --- WHERE ---
    let generated_where = if ctx.gen_bool_with_prob(where_prob) {
        Some(generate_condition(generator, ctx)?)
    } else {
        None
    };
    let correlated = (mode != SelectMode::Full
        && ctx.gen_bool_with_prob(select_config.subquery_correlation_probability))
    .then(|| generate_supported_correlation_predicate(ctx))
    .flatten();
    let where_clause = match (generated_where, correlated) {
        (Some(generated), Some(correlated)) => {
            Some(Expr::binary_op(ctx, generated, BinOp::And, correlated))
        }
        (Some(generated), None) => Some(generated),
        (None, Some(correlated)) => Some(correlated),
        (None, None) => None,
    };

    // --- DISTINCT ---
    let mut distinct = match mode {
        SelectMode::Full => ctx.gen_bool_with_prob(select_config.distinct_probability),
        // Scalar subqueries carry LIMIT 1, and DISTINCT makes that pick
        // undecidable: when duplicates collapse, which duplicate's ORDER BY
        // key survives is the engine's choice, so SQLite and Turso can return
        // different rows and both are allowed. No tiebreaker can help because
        // a unique column cannot be added through the deduplication.
        SelectMode::Scalar | SelectMode::Exists | SelectMode::In => false,
    };

    let from = {
        let primary_qualified = ctx.tables_in_scope()[0].table.qualified_name();
        let primary_qualifier = ctx.tables_in_scope()[0].qualifier.clone();
        let from_alias = if primary_qualifier != ctx.tables_in_scope()[0].table.name {
            Some(primary_qualifier)
        } else {
            None
        };
        ctx.scope(Origin::From, |_ctx| {
            Some(FromClause {
                source: FromSource::Table(primary_qualified),
                alias: from_alias,
            })
        })
    };

    // --- Compound SELECT decision ---
    // Only at top level (not inside subqueries) since Turso doesn't support
    // compound SELECTs in subquery positions yet.
    let compound_column_types = compound_column_types(&columns, ctx);
    let is_compound = mode == SelectMode::Full
        && ctx.subquery_depth() == 0
        && joins.is_empty()
        && group_by.is_none()
        && compound_column_types.as_ref().is_some_and(|column_types| {
            generator.schema().tables.iter().any(|table| {
                column_types
                    .iter()
                    .all(|data_type| table.columns_of_type(*data_type).next().is_some())
            })
        })
        && ctx.gen_bool_with_prob(select_config.compound_probability);

    if is_compound {
        let column_types = compound_column_types.as_ref().unwrap();
        let num_result_cols = column_types.len();
        let compounds = generate_compound_arms(generator, ctx, column_types)?;

        // ORDER BY for compounds uses positional indices (1..N)
        let mut order_by = if ctx.gen_bool_with_prob(select_config.compound_order_by_probability) {
            generate_compound_order_by(ctx, num_result_cols, select_config)?
        } else {
            vec![]
        };

        let (limit, offset) = if ctx.gen_bool_with_prob(select_config.compound_limit_probability) {
            generate_limit_offset(generator, ctx)
        } else {
            (None, None)
        };

        // Enforce deterministic LIMIT semantics when configured.
        if limit.is_some() && order_by.is_empty() && select_config.require_order_by_with_limit {
            order_by = generate_compound_order_by(ctx, num_result_cols, select_config)?;
        }

        Ok(SelectStmt {
            with_clause: None,
            distinct,
            columns,
            from,
            joins,
            where_clause,
            group_by,
            compounds,
            order_by,
            limit,
            offset,
        })
    } else {
        // --- ORDER BY ---
        let mut order_by = if scalar_aggregate_without_group {
            vec![]
        } else if ctx.gen_bool_with_prob(order_by_prob) {
            if let Some(gb) = &group_by {
                generate_grouped_order_by(generator, ctx, &gb.exprs)?
            } else {
                generate_order_by(generator, ctx)?
            }
        } else {
            vec![]
        };

        // --- LIMIT / OFFSET ---
        let (limit, offset) = match mode {
            SelectMode::Full => generate_limit_offset(generator, ctx),
            SelectMode::Scalar if scalar_aggregate_without_group => (None, None),
            SelectMode::Scalar => (Some(1), None),
            SelectMode::Exists | SelectMode::In => (None, None),
        };

        // Enforce deterministic LIMIT semantics when configured.
        if limit.is_some() && order_by.is_empty() && select_config.require_order_by_with_limit {
            order_by = if let Some(gb) = &group_by {
                generate_grouped_order_by(generator, ctx, &gb.exprs)?
            } else {
                generate_order_by(generator, ctx)?
            };
        }

        // A scalar subquery's LIMIT 1 must pick the same row in both engines,
        // and an ORDER BY key with duplicate values leaves the pick to scan
        // order. Grouped: order by every GROUP BY expression — groups are
        // distinct combinations of them, so that is a total order. Ungrouped:
        // append the table's primary key as a final tiebreaker.
        if mode == SelectMode::Scalar && !scalar_aggregate_without_group {
            if let Some(gb) = &group_by {
                let covered: Vec<String> = order_by.iter().map(|i| i.expr.to_string()).collect();
                for expr in &gb.exprs {
                    if !covered.contains(&expr.to_string()) {
                        let direction =
                            select_order_direction(ctx, &select_config.order_direction_weights);
                        order_by.push(OrderByItem {
                            expr: expr.clone(),
                            direction,
                            nulls: None,
                        });
                    }
                }
            } else {
                let scoped = &ctx.tables_in_scope()[0];
                let qualifier = scoped.qualifier.clone();
                let pk = scoped
                    .table
                    .columns
                    .iter()
                    .find(|c| c.primary_key)
                    .map(|c| c.name.clone());
                // PostgreSQL has no rowid. Without a primary key, ordering by
                // every column leaves ties only between equal rows.
                let tiebreak = match (pk, generator.policy().dialect) {
                    (Some(pk), _) => vec![pk],
                    (None, Dialect::Sqlite) => vec!["rowid".to_string()],
                    (None, Dialect::Postgres) => scoped
                        .table
                        .columns
                        .iter()
                        .map(|c| c.name.clone())
                        .collect(),
                };
                for column in tiebreak {
                    let direction =
                        select_order_direction(ctx, &select_config.order_direction_weights);
                    order_by.push(OrderByItem {
                        expr: Expr::ColumnRef(crate::ast::ColumnRef {
                            table: Some(qualifier.clone()),
                            column,
                        }),
                        direction,
                        nulls: None,
                    });
                }
            }
        }

        // PostgreSQL requires every ORDER BY term of a SELECT DISTINCT to be
        // one of its result columns.
        if distinct && !order_by.is_empty() && generator.policy().dialect == Dialect::Postgres {
            match distinct_order_by_terms(&columns, ctx.has_multiple_tables()) {
                Some(terms) => {
                    for item in &mut order_by {
                        item.expr = match &terms {
                            DistinctOrderTerms::AnyColumn => pick_scoped_column_ref(ctx)?,
                            DistinctOrderTerms::Columns(exprs) => {
                                exprs[ctx.gen_range(exprs.len())].clone()
                            }
                        };
                    }
                }
                None => distinct = false,
            }
        }

        Ok(SelectStmt {
            with_clause: None,
            distinct,
            columns,
            from,
            joins,
            where_clause,
            group_by,
            compounds: vec![],
            order_by,
            limit,
            offset,
        })
    }
}

/// The terms that an ORDER BY of a SELECT DISTINCT with result `columns` may
/// use in PostgreSQL.
enum DistinctOrderTerms {
    /// `SELECT DISTINCT *` from one table: any column in scope.
    AnyColumn,
    /// The result columns that read a column and are not a number, which
    /// ORDER BY would read as a column position.
    Columns(Vec<Expr>),
}

/// Returns the ORDER BY terms that a SELECT DISTINCT with result `columns`
/// may use, or `None` when no result column is usable, so the SELECT must
/// not be DISTINCT. With a join, `*` merges the columns of USING and NATURAL
/// into one result column that a qualified column does not name.
fn distinct_order_by_terms(columns: &[SelectColumn], join: bool) -> Option<DistinctOrderTerms> {
    if columns.is_empty() {
        return (!join).then_some(DistinctOrderTerms::AnyColumn);
    }
    let exprs: Vec<Expr> = columns
        .iter()
        .filter(|column| column.expr.contains_column_ref() && !looks_like_literal(&column.expr))
        .map(|column| column.expr.clone())
        .collect();
    (!exprs.is_empty()).then_some(DistinctOrderTerms::Columns(exprs))
}

/// Generate a GROUP BY clause with optional HAVING.
#[trace_gen(Origin::GroupBy)]
fn generate_group_by_clause<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<GroupByClause, GenError> {
    let select_config = &generator.policy().select_config;
    let multi = ctx.has_multiple_tables();

    // Collect (qualifier, col_name) pairs from scoped tables
    let qualified_cols: Vec<(Option<String>, String)> = if multi {
        ctx.tables_in_scope()
            .iter()
            .flat_map(|st| {
                let q = st.qualifier.clone();
                st.table
                    .columns
                    .iter()
                    .map(move |c| (Some(q.clone()), c.name.clone()))
            })
            .collect()
    } else {
        ctx.tables_in_scope()
            .iter()
            .flat_map(|st| st.table.columns.iter().map(|c| (None, c.name.clone())))
            .collect()
    };

    if qualified_cols.is_empty() {
        return Err(GenError::schema_empty("columns"));
    }

    // Pick GROUP BY columns
    let max = generator.policy().max_group_by_items;
    let picked = ctx.subsequence(&qualified_cols, 1..=max);
    let exprs: Vec<Expr> = picked
        .into_iter()
        .map(|(q, name)| Expr::column_ref(ctx, q, name))
        .collect();

    // Optionally generate HAVING
    let having = if ctx.gen_bool_with_prob(select_config.having_probability) {
        Some(generate_having(generator, ctx)?)
    } else {
        None
    };

    Ok(GroupByClause { exprs, having })
}

/// Generate an aggregate function call on a random column.
///
/// The function policy controls which aggregates are available. The default
/// policy disables array aggregates because SQLite does not support them.
fn generate_aggregate_call<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    if generator.policy().dialect == Dialect::Postgres {
        return generate_typed_aggregate_call(generator, ctx, None);
    }
    let config = &generator.policy().expr_config;
    if ctx.gen_bool_with_prob(config.count_star_probability) {
        return generate_count_star(generator, ctx);
    }
    let ordered = ctx.gen_bool_with_prob(config.aggregate_order_by_probability);
    let mut functions = generator.policy().function_config.clone();
    if ordered {
        functions.allow_order_dependent_aggregates = true;
    }
    let func = functions.select_aggregate_function(ctx)?;

    // Pick a column from scoped tables, with qualifier when multi-table
    let multi = ctx.has_multiple_tables();
    let qualified_cols: Vec<(Option<String>, String)> = ctx
        .tables_in_scope()
        .iter()
        .flat_map(|st| {
            let q = st.qualifier.clone();
            let is_multi = multi;
            st.table.columns.iter().map(move |c| {
                let qualifier = if is_multi { Some(q.clone()) } else { None };
                (qualifier, c.name.clone())
            })
        })
        .collect();

    if qualified_cols.is_empty() {
        return Err(GenError::schema_empty("columns"));
    }
    let (qualifier, col_name) = ctx.choose(&qualified_cols).unwrap().clone();

    let mut arg = Expr::column_ref(ctx, qualifier, col_name);
    let distinct = ordered && ctx.gen_bool_with_prob(config.aggregate_distinct_probability);
    if func.name == "JSON_GROUP_ARRAY" {
        let storage_type = Expr::function_call(ctx, "TYPEOF".into(), vec![arg.clone()]);
        let blob_type = Expr::literal(ctx, Literal::Text("blob".into()));
        let is_blob = Expr::binary_op(ctx, storage_type, BinOp::Eq, blob_type);
        let bytes = Expr::function_call(ctx, "HEX".into(), vec![arg.clone()]);
        arg = Expr::case_expr(ctx, None, vec![(is_blob, bytes)], Some(arg));
    }
    if distinct {
        arg = ctx.scope(Origin::AggregateDistinct, |ctx| {
            Expr::cast(ctx, arg, DataType::Text)
        });
    } else if ordered && func.name == "JSON_GROUP_ARRAY" && ctx.gen_bool() {
        arg = Expr::function_call(ctx, "JSON_ARRAY".into(), vec![arg]);
    }
    let mut args = vec![arg.clone()];
    if !distinct {
        for _ in 1..func.arg_count(ctx) {
            let (qualifier, column) = ctx.choose(&qualified_cols).unwrap().clone();
            args.push(Expr::column_ref(ctx, qualifier, column));
        }
    }
    let mut order_by = Vec::new();
    if ordered {
        let separate_distinct_key = distinct && ctx.gen_bool();
        let key = if separate_distinct_key {
            Expr::function_call(ctx, "LENGTH".into(), vec![arg.clone()])
        } else if distinct || ctx.gen_bool() {
            arg.clone()
        } else {
            let (qualifier, column) = ctx.choose(&qualified_cols).unwrap().clone();
            Expr::column_ref(ctx, qualifier, column)
        };
        order_by.push(aggregate_order_item(ctx, key));
        if distinct {
            if separate_distinct_key {
                order_by.push(aggregate_order_item(ctx, arg.clone()));
            }
        } else {
            for arg in &args {
                order_by.push(aggregate_order_item(ctx, arg.clone()));
                let storage_type = Expr::function_call(ctx, "TYPEOF".into(), vec![arg.clone()]);
                order_by.push(aggregate_order_item(ctx, storage_type));
                let bytes = Expr::function_call(ctx, "HEX".into(), vec![arg.clone()]);
                order_by.push(aggregate_order_item(ctx, bytes));
            }
        }
    }
    let filter = if ctx.gen_bool_with_prob(config.aggregate_filter_probability) {
        Some(Box::new(generate_aggregate_filter(generator, ctx)?))
    } else {
        None
    };
    let Expr::FunctionCall(mut call) = Expr::function_call(ctx, func.name.to_string(), args) else {
        unreachable!();
    };
    call.distinct = distinct;
    call.order_by = order_by;
    call.filter = filter;
    Ok(Expr::FunctionCall(call))
}

/// Generate a PostgreSQL aggregate call over a column in scope. With `want`,
/// the call returns a value of that type.
///
/// Each function gets arguments it accepts, as `PG_AGGREGATE_FUNCTIONS`
/// lists them. An aggregate whose result depends on the input order, such
/// as `string_agg`, only comes with an ORDER BY or when the policy allows
/// such aggregates. An aggregate that hits an avoided known gap is not
/// generated.
fn generate_typed_aggregate_call<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    want: Option<DataType>,
) -> Result<Expr, GenError> {
    let policy = generator.policy();
    let config = &policy.expr_config;
    if want.is_none_or(|want| want == DataType::Integer)
        && ctx.gen_bool_with_prob(config.count_star_probability)
    {
        return generate_count_star(generator, ctx);
    }
    let ordered = ctx.gen_bool_with_prob(config.aggregate_order_by_probability);
    let order_dependent = ordered || policy.function_config.allow_order_dependent_aggregates;
    let multi = ctx.has_multiple_tables();
    let columns: Vec<(Option<String>, ColumnDef)> = ctx
        .tables_in_scope()
        .iter()
        .flat_map(|scoped| {
            let qualifier = multi.then(|| scoped.qualifier.clone());
            scoped
                .table
                .columns
                .iter()
                .filter(|column| is_pg_type(column.data_type))
                .map(move |column| (qualifier.clone(), column.clone()))
        })
        .collect();
    let mut choices: Vec<(&'static str, usize, DataType)> = Vec::new();
    let mut removed = BTreeSet::new();
    for (index, (_, column)) in columns.iter().enumerate() {
        for aggregate in PG_AGGREGATE_FUNCTIONS {
            if !aggregate.accepts.contains(&column.data_type)
                || (aggregate.order_dependent && !order_dependent)
            {
                continue;
            }
            if !aggregate.generated_by(policy) {
                removed.extend(aggregate.gap);
                continue;
            }
            choices.push((
                aggregate.name,
                index,
                aggregate.result_type(column.data_type),
            ));
        }
    }
    for gap in removed {
        ctx.record_avoided_gap(gap);
    }
    choices.retain(|(_, _, result)| want.is_none_or(|want| *result == want));
    let (name, index, _) = *ctx
        .choose(&choices)
        .ok_or_else(|| GenError::exhausted("aggregate", "no column to aggregate"))?;
    let (qualifier, column) = columns[index].clone();
    let arg = Expr::column_ref(ctx, qualifier, column.name.clone());
    let distinct = ctx.gen_bool_with_prob(config.aggregate_distinct_probability);
    let mut args = vec![arg.clone()];
    if name == "string_agg" {
        args.push(Expr::literal(ctx, Literal::Text(",".to_string())));
    }
    // Ordering by the argument itself is a total order of the values that
    // reach the aggregate, and it is the only ORDER BY that PostgreSQL allows
    // with DISTINCT.
    let order_by = if ordered {
        vec![aggregate_order_item(ctx, arg)]
    } else {
        Vec::new()
    };
    let filter = if ctx.gen_bool_with_prob(config.aggregate_filter_probability) {
        Some(Box::new(generate_aggregate_filter(generator, ctx)?))
    } else {
        None
    };
    let Expr::FunctionCall(mut call) = Expr::function_call(ctx, name.to_string(), args) else {
        unreachable!("function_call builds a function call");
    };
    call.distinct = distinct;
    call.order_by = order_by;
    call.filter = filter;
    let call = Expr::FunctionCall(call);
    // The sum of a bigint is a numeric, and of a smallint or an integer a
    // bigint. The cast gives every sum of integers one type.
    if name == "sum" && column.data_type == DataType::Integer {
        Ok(Expr::cast_as(ctx, call, DataType::Numeric, "numeric"))
    } else {
        Ok(call)
    }
}

/// Generate `COUNT(*)`, sometimes with a FILTER clause.
#[trace_gen(Origin::CountStar)]
fn generate_count_star<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    let Expr::FunctionCall(mut call) = Expr::count_star(ctx) else {
        unreachable!();
    };
    if ctx.gen_bool_with_prob(generator.policy().expr_config.aggregate_filter_probability) {
        call.filter = Some(Box::new(generate_aggregate_filter(generator, ctx)?));
    }
    Ok(Expr::FunctionCall(call))
}

fn aggregate_order_item(ctx: &mut Context, expr: Expr) -> OrderByItem {
    OrderByItem {
        expr,
        direction: if ctx.gen_bool() {
            OrderDirection::Asc
        } else {
            OrderDirection::Desc
        },
        nulls: *ctx
            .choose(&[None, Some(NullsOrder::First), Some(NullsOrder::Last)])
            .unwrap(),
    }
}

/// Generate SELECT columns for a grouped query.
///
/// Each column is either a GROUP BY column ref or an aggregate call,
/// ensuring non-aggregated columns appear in GROUP BY.
fn generate_grouped_select_columns<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    group_by_exprs: &[Expr],
) -> Result<Vec<SelectColumn>, GenError> {
    // Extract GROUP BY column refs (qualifier, name) so we reproduce them exactly
    let group_by_refs: Vec<(Option<String>, String)> = group_by_exprs
        .iter()
        .filter_map(|e| match e {
            Expr::ColumnRef(cr) => Some((cr.table.clone(), cr.column.clone())),
            _ => None,
        })
        .collect();

    let num_cols = ctx.gen_range_inclusive(1, group_by_refs.len() + 2);
    let mut columns = Vec::with_capacity(num_cols);
    let mut has_group_col = false;

    for _ in 0..num_cols {
        if ctx.gen_bool_with_prob(0.5) && !group_by_refs.is_empty() {
            // Pick a GROUP BY column ref (preserving qualifier)
            let (q, name) = ctx.choose(&group_by_refs).unwrap().clone();
            columns.push(SelectColumn {
                expr: Expr::column_ref(ctx, q, name),
                alias: None,
            });
            has_group_col = true;
        } else {
            // Generate an aggregate call
            columns.push(SelectColumn {
                expr: generate_aggregate_call(generator, ctx)?,
                alias: None,
            });
        }
    }

    // Ensure at least one GROUP BY column is present
    if !has_group_col && !group_by_refs.is_empty() {
        let (q, name) = ctx.choose(&group_by_refs).unwrap().clone();
        columns[0] = SelectColumn {
            expr: Expr::column_ref(ctx, q, name),
            alias: None,
        };
    }

    Ok(columns)
}

/// Generate HAVING clause: `aggregate_call comparison_op literal`.
#[trace_gen(Origin::Having)]
fn generate_having<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    if generator.policy().dialect == Dialect::Postgres {
        return generate_typed_having(generator, ctx);
    }
    let agg = generate_aggregate_call(generator, ctx)?;
    let ops = BinOp::comparison();
    let op = *ctx
        .choose(ops)
        .ok_or_else(|| GenError::schema_empty("comparison_ops"))?;
    let lit = generate_literal(ctx, DataType::Integer, generator.policy());
    let right = Expr::literal(ctx, lit);
    Ok(Expr::binary_op(ctx, agg, op, right))
}

/// Generate the PostgreSQL HAVING clause: an aggregate compared with a
/// literal of its type.
fn generate_typed_having<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    // `count` gives an integer for every column, so integer is always there.
    let mut types = vec![DataType::Integer];
    types.extend(
        ctx.tables_in_scope()
            .iter()
            .flat_map(|scoped| scoped.table.columns.iter())
            .map(|column| column.data_type)
            .filter(|data_type| is_pg_type(*data_type)),
    );
    let want = types[ctx.gen_range(types.len())];
    let (aggregate, result_type) = match generate_typed_aggregate_call(generator, ctx, Some(want)) {
        Ok(aggregate) => (aggregate, want),
        Err(_) => (
            generate_typed_aggregate_call(generator, ctx, Some(DataType::Integer))?,
            DataType::Integer,
        ),
    };
    const OPERATORS: [BinOp; 6] = [
        BinOp::Eq,
        BinOp::Ne,
        BinOp::Lt,
        BinOp::Le,
        BinOp::Gt,
        BinOp::Ge,
    ];
    let op = OPERATORS[ctx.gen_range(OPERATORS.len())];
    let literal = generate_pg_literal(
        ctx,
        result_type,
        PgValueLimit::Unlimited,
        &generator.policy().literal_config,
    );
    let right = typed_literal_expr(ctx, literal, result_type);
    Ok(Expr::binary_op(ctx, aggregate, op, right))
}

/// Generate ORDER BY clause for a grouped query.
///
/// Only orders by columns that appear in GROUP BY.
#[trace_gen(Origin::OrderBy)]
fn generate_grouped_order_by<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    group_by_exprs: &[Expr],
) -> Result<Vec<OrderByItem>, GenError> {
    let select_config = &generator.policy().select_config;
    let max_items = generator.policy().max_order_by_items;
    let picked = ctx.subsequence(group_by_exprs, 1..=max_items);
    let items = picked
        .into_iter()
        .map(|expr| {
            let direction = select_order_direction(ctx, &select_config.order_direction_weights);
            let nulls = select_nulls_order(ctx, &select_config.nulls_order_weights);
            OrderByItem {
                expr,
                direction,
                nulls,
            }
        })
        .collect();

    Ok(items)
}

/// Generate SELECT column list.
///
/// Uses a weighted three-way strategy:
/// 1. SELECT * (empty vec)
/// 2. Column list (subsequence of table columns)
/// 3. Expression list (generated expressions)
fn generate_select_columns<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Vec<SelectColumn>, GenError> {
    let select_config = &generator.policy().select_config;
    let ident_config = &generator.policy().identifier_config;

    let star_weight = if select_config.min_columns == 0 {
        select_config.select_star_weight
    } else {
        0
    };
    let weights = [
        star_weight,
        select_config.column_list_weight,
        select_config.expression_list_weight,
    ];

    let strategy = ctx.weighted_index(&weights).unwrap_or(1);
    let multi = ctx.has_multiple_tables();

    match strategy {
        // SELECT *
        0 => Ok(vec![]),
        // Column list: random subsequence of table columns (with qualifiers if multi-table)
        1 => {
            let qualified_cols: Vec<(Option<String>, String)> = if multi {
                ctx.tables_in_scope()
                    .iter()
                    .flat_map(|st| {
                        let q = st.qualifier.clone();
                        st.table
                            .columns
                            .iter()
                            .map(move |c| (Some(q.clone()), c.name.clone()))
                    })
                    .collect()
            } else {
                ctx.tables_in_scope()
                    .iter()
                    .flat_map(|st| st.table.columns.iter().map(|c| (None, c.name.clone())))
                    .collect()
            };
            let max_cols = qualified_cols.len().max(1);
            let picked = ctx.subsequence(&qualified_cols, 1..=max_cols);
            Ok(picked
                .into_iter()
                .map(|(q, name)| SelectColumn {
                    expr: Expr::column_ref(ctx, q, name),
                    alias: None,
                })
                .collect())
        }
        // Expression list
        _ => {
            let range = &select_config.expression_count_range;
            let num_cols = ctx.gen_range_inclusive((*range.start()).max(1), *range.end());
            let mut columns = Vec::with_capacity(num_cols);
            let restrict = select_config.restrict_mixed_aggregates;
            let window_prob = select_config.window_function_probability.clamp(0.0, 1.0);

            for i in 0..num_cols {
                // Window functions are only valid as a result-column expression
                // (or in ORDER BY of the same SELECT). We don't recurse: the
                // window function call itself is the projection.
                let expr = if window_prob > 0.0 && ctx.gen_bool_with_prob(window_prob) {
                    generate_window_function(
                        ctx,
                        select_config.window_frame_policy,
                        generator
                            .policy()
                            .function_config
                            .allow_order_dependent_aggregates,
                    )?
                } else {
                    let e = generate_expr(generator, ctx, 0)?;
                    // When restricting mixed aggregates and there is no GROUP BY,
                    // an expression that mixes aggregate calls with bare column
                    // refs (e.g. `COUNT(a) + b`) is invalid SQL. Replace it with
                    // a plain column reference.
                    if restrict && e.contains_aggregate() && e.contains_column_ref() {
                        pick_scoped_column_ref(ctx)?
                    } else {
                        e
                    }
                };
                columns.push(SelectColumn {
                    expr,
                    alias: if ident_config.generate_column_aliases {
                        Some(format!("{}{i}", ident_config.expr_alias_prefix))
                    } else {
                        None
                    },
                });
            }
            Ok(columns)
        }
    }
}

/// The set of built-in window functions Turso supports. Mirrors
/// SQLite's built-in list at `window.c:610-625`.
const BUILTIN_WINDOW_FUNCS: &[(&str, WindowFnArity, Peers)] = &[
    ("row_number", WindowFnArity::ZeroArg, Peers::ResultByPlace),
    ("rank", WindowFnArity::ZeroArg, Peers::SameResult),
    ("dense_rank", WindowFnArity::ZeroArg, Peers::SameResult),
    ("percent_rank", WindowFnArity::ZeroArg, Peers::SameResult),
    ("cume_dist", WindowFnArity::ZeroArg, Peers::SameResult),
    ("ntile", WindowFnArity::Ntile, Peers::ResultByPlace),
    ("lag", WindowFnArity::LagLead, Peers::ResultByPlace),
    ("lead", WindowFnArity::LagLead, Peers::ResultByPlace),
    ("first_value", WindowFnArity::OneArg, Peers::ResultByPlace),
    ("last_value", WindowFnArity::OneArg, Peers::ResultByPlace),
    ("nth_value", WindowFnArity::NthValue, Peers::ResultByPlace),
];

// The generator uses these only with a frame clause. With a RANGE or GROUPS
// frame the peers of a row are in its frame together. A ROWS frame makes
// the result of each function depend on the place of the row (see
// `generate_window_function`).
const AGGREGATE_WINDOW_FUNCS: &[(&str, WindowFnArity, Peers)] = &[
    ("sum", WindowFnArity::OneArg, Peers::SameResult),
    ("total", WindowFnArity::OneArg, Peers::SameResult),
    ("count", WindowFnArity::OneArg, Peers::SameResult),
    ("avg", WindowFnArity::OneArg, Peers::SameResult),
    ("min", WindowFnArity::OneArg, Peers::SameResult),
    ("max", WindowFnArity::OneArg, Peers::SameResult),
    ("group_concat", WindowFnArity::Concat, Peers::ResultByPlace),
    ("string_agg", WindowFnArity::Concat, Peers::ResultByPlace),
    (
        "json_group_array",
        WindowFnArity::OneArg,
        Peers::ResultByPlace,
    ),
];

/// What a window function gives for the peers of a window without a frame
/// clause. Peers are the rows of a partition that are equal in the ORDER BY
/// of the window. SQL does not define their order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Peers {
    /// Each peer gets the same result (`rank`, `sum`), so the order of the
    /// peers changes nothing.
    SameResult,
    /// The result depends on the order of the peers: on the place of the
    /// row among them (`row_number`, `lag`), or on the order in which the
    /// function reads them (`group_concat`).
    ResultByPlace,
}

#[derive(Clone, Copy)]
enum WindowFnArity {
    ZeroArg,
    OneArg,
    Ntile,
    NthValue,
    LagLead,
    Concat,
}

/// Generate a `func(...) OVER (...)` projection within the configured
/// window-frame feature set.
fn generate_window_function(
    ctx: &mut Context,
    frame_policy: WindowFramePolicy,
    allow_order_dependent_aggregates: bool,
) -> Result<Expr, GenError> {
    let with_explicit_frame =
        !matches!(frame_policy, WindowFramePolicy::CoercedOnly) && ctx.gen_bool();
    let functions: Vec<_> = if with_explicit_frame {
        AGGREGATE_WINDOW_FUNCS
            .iter()
            .filter(|(name, ..)| {
                allow_order_dependent_aggregates || !aggregate_result_depends_on_input_order(name)
            })
            .copied()
            .collect()
    } else {
        BUILTIN_WINDOW_FUNCS.to_vec()
    };
    let (name, arity, peers) = *ctx
        .choose(&functions)
        .expect("window function sets are non-empty");
    let frame = with_explicit_frame.then(|| generate_window_frame(ctx, frame_policy));

    // Pick a typed column for value args (lag/lead/first_value/etc).
    // We restrict to columns the current scope sees; window functions
    // are projection-only so the scope is the SELECT's FROM clause.
    let arg_col = pick_scoped_column_ref(ctx)?;

    let args: Vec<Expr> = match arity {
        WindowFnArity::ZeroArg => Vec::new(),
        WindowFnArity::OneArg => vec![arg_col],
        WindowFnArity::Ntile => {
            // ntile(N) — N must be a positive integer literal.
            let n = ctx.gen_range_inclusive(1, 6) as i64;
            vec![Expr::literal(ctx, Literal::Integer(n))]
        }
        WindowFnArity::NthValue => {
            // nth_value(expr, N) — N must be a positive integer.
            let n = ctx.gen_range_inclusive(1, 4) as i64;
            vec![arg_col, Expr::literal(ctx, Literal::Integer(n))]
        }
        WindowFnArity::LagLead => {
            // lag/lead take 1-3 args: expr[, offset[, default]].
            let nargs = ctx.gen_range_inclusive(1, 3);
            let mut a = vec![arg_col];
            if nargs >= 2 {
                // Negative offsets are legal and look in the opposite
                // direction; for lag they exercise the streaming-frame
                // miss behavior (forward lookups past the one buffered
                // row return the default).
                let offset = ctx.gen_range_inclusive(0, 8) as i64 - 4;
                a.push(Expr::literal(ctx, Literal::Integer(offset)));
            }
            if nargs >= 3 {
                let default = ctx.gen_range_inclusive(0, 200) as i64 - 100;
                a.push(Expr::literal(ctx, Literal::Integer(default)));
            }
            a
        }
        WindowFnArity::Concat => vec![arg_col, pick_scoped_column_ref(ctx)?],
    };

    // Build the OVER clause: 0-2 PARTITION BY exprs, 0-2 ORDER BY
    // exprs with the same direction. Columns picked from the SELECT
    // scope so they're always valid.
    let n_part = ctx.gen_range_inclusive(0, 2);
    let range_has_offset = frame.is_some_and(|frame| {
        matches!(frame.mode, WindowFrameMode::Range)
            && matches!(
                (frame.start, frame.end),
                (
                    WindowFrameBoundary::Preceding(_) | WindowFrameBoundary::Following(_),
                    _
                ) | (
                    _,
                    WindowFrameBoundary::Preceding(_) | WindowFrameBoundary::Following(_)
                )
            )
    });
    let n_ord = if range_has_offset {
        1
    } else {
        ctx.gen_range_inclusive(0, 2)
    };
    let partition_by: Vec<Expr> = (0..n_part)
        .map(|_| pick_scoped_column_ref(ctx))
        .collect::<Result<_, _>>()?;
    let dir = if ctx.gen_bool() {
        OrderDirection::Asc
    } else {
        OrderDirection::Desc
    };
    let mut order_by: Vec<(Expr, OrderDirection)> = (0..n_ord)
        .map(|_| pick_scoped_column_ref(ctx).map(|e| (e, dir)))
        .collect::<Result<_, _>>()?;
    // SQL does not define the order of the rows of a partition that are
    // equal in the ORDER BY terms. A function with `Peers::ResultByPlace`,
    // and each function with a ROWS frame, gives another result when those
    // rows change places: `lead(a) OVER (ORDER BY b)` gives the `a` of
    // either row after a row when two rows have the same `b`. With every
    // column and its type in the ORDER BY, only rows that have the same
    // value of the same type in every column stay equal, and those can
    // change places without a change of the result. The type is a term
    // because 0 and 0.0 are equal in an ORDER BY.
    let depends_on_order_of_equal_rows = peers == Peers::ResultByPlace
        || frame.is_some_and(|frame| matches!(frame.mode, WindowFrameMode::Rows));
    if depends_on_order_of_equal_rows {
        let terms: Vec<String> = order_by.iter().map(|(term, _)| term.to_string()).collect();
        for (qualifier, column) in scoped_columns(ctx) {
            let value = Expr::column_ref(ctx, qualifier.clone(), column.clone());
            let argument = Expr::column_ref(ctx, qualifier, column);
            let type_of_value = Expr::function_call(ctx, "typeof".to_string(), vec![argument]);
            for term in [value, type_of_value] {
                if !terms.contains(&term.to_string()) {
                    order_by.push((term, dir));
                }
            }
        }
    }

    // Some functions return floats whose default formatting differs
    // between SQLite and Turso (e.g. percent_rank = 1/3). Wrap them in
    // `printf('%.4f', ...)` so the textual comparison agrees while
    // still exercising the same semantics.
    let win = Expr::window_function(ctx, name.to_string(), args, partition_by, order_by, frame);
    if matches!(name, "percent_rank" | "cume_dist") {
        let fmt_str = Expr::literal(ctx, Literal::Text("%.4f".to_string()));
        Ok(Expr::function_call(
            ctx,
            "printf".to_string(),
            vec![fmt_str, win],
        ))
    } else {
        Ok(win)
    }
}

/// Generate an explicit frame within the configured feature set.
fn generate_window_frame(ctx: &mut Context, frame_policy: WindowFramePolicy) -> WindowFrame {
    match frame_policy {
        WindowFramePolicy::CoercedOnly => {
            unreachable!("coerced-only policy does not generate explicit frames")
        }
        WindowFramePolicy::Rows => generate_offset_frame(ctx, WindowFrameMode::Rows),
        WindowFramePolicy::GroupsAndOffsetFreeRange => match ctx.gen_range(3) {
            0 => generate_offset_frame(ctx, WindowFrameMode::Rows),
            1 => generate_offset_frame(ctx, WindowFrameMode::Groups),
            2 => generate_offset_free_range_frame(ctx),
            _ => unreachable!("range is limited to three frame modes"),
        },
        WindowFramePolicy::RangeOffsets => match ctx.gen_range(3) {
            0 => generate_offset_frame(ctx, WindowFrameMode::Rows),
            1 => generate_offset_frame(ctx, WindowFrameMode::Groups),
            2 => generate_offset_frame(ctx, WindowFrameMode::Range),
            _ => unreachable!("range is limited to three frame modes"),
        },
        WindowFramePolicy::Exclude => {
            let mut frame = match ctx.gen_range(3) {
                0 => generate_offset_frame(ctx, WindowFrameMode::Rows),
                1 => generate_offset_frame(ctx, WindowFrameMode::Groups),
                2 => generate_offset_frame(ctx, WindowFrameMode::Range),
                _ => unreachable!("range is limited to three frame modes"),
            };
            // Retain unexcluded frames so the latest policy continues to
            // exercise xInverse in addition to the full-scan EXCLUDE path.
            frame.exclude = if ctx.gen_bool() {
                None
            } else {
                Some(match ctx.gen_range(4) {
                    0 => WindowFrameExclude::NoOthers,
                    1 => WindowFrameExclude::CurrentRow,
                    2 => WindowFrameExclude::Group,
                    3 => WindowFrameExclude::Ties,
                    _ => unreachable!("range is limited to four exclusion variants"),
                })
            };
            frame
        }
    }
}

/// Generate one of the structurally valid boundary combinations for a
/// frame mode that supports integer offsets.
/// The two offsets are deliberately independent so same-kind pairs also
/// exercise frames that are empty for every row.
fn generate_offset_frame(ctx: &mut Context, mode: WindowFrameMode) -> WindowFrame {
    let start_offset = ctx.gen_range_inclusive(0, 4) as u64;
    let end_offset = ctx.gen_range_inclusive(0, 4) as u64;
    use WindowFrameBoundary as Boundary;
    let (start, end) = match ctx.gen_range(13) {
        0 => (
            Boundary::UnboundedPreceding,
            Boundary::Preceding(end_offset),
        ),
        1 => (Boundary::UnboundedPreceding, Boundary::CurrentRow),
        2 => (
            Boundary::UnboundedPreceding,
            Boundary::Following(end_offset),
        ),
        3 => (Boundary::UnboundedPreceding, Boundary::UnboundedFollowing),
        4 => (
            Boundary::Preceding(start_offset),
            Boundary::Preceding(end_offset),
        ),
        5 => (Boundary::Preceding(start_offset), Boundary::CurrentRow),
        6 => (
            Boundary::Preceding(start_offset),
            Boundary::Following(end_offset),
        ),
        7 => (
            Boundary::Preceding(start_offset),
            Boundary::UnboundedFollowing,
        ),
        8 => (Boundary::CurrentRow, Boundary::CurrentRow),
        9 => (Boundary::CurrentRow, Boundary::Following(end_offset)),
        10 => (Boundary::CurrentRow, Boundary::UnboundedFollowing),
        11 => (
            Boundary::Following(start_offset),
            Boundary::Following(end_offset),
        ),
        12 => (
            Boundary::Following(start_offset),
            Boundary::UnboundedFollowing,
        ),
        _ => unreachable!("range is limited to 13 offset frame shapes"),
    };
    WindowFrame {
        mode,
        start,
        end,
        exclude: None,
    }
}

/// Generate one of the four structurally valid RANGE frames without a
/// numeric PRECEDING/FOLLOWING offset.
fn generate_offset_free_range_frame(ctx: &mut Context) -> WindowFrame {
    use WindowFrameBoundary as Boundary;
    let (start, end) = match ctx.gen_range(4) {
        0 => (Boundary::UnboundedPreceding, Boundary::CurrentRow),
        1 => (Boundary::UnboundedPreceding, Boundary::UnboundedFollowing),
        2 => (Boundary::CurrentRow, Boundary::CurrentRow),
        3 => (Boundary::CurrentRow, Boundary::UnboundedFollowing),
        _ => unreachable!("range is limited to four offset-free RANGE shapes"),
    };
    WindowFrame {
        mode: WindowFrameMode::Range,
        start,
        end,
        exclude: None,
    }
}

/// Pick a random column ref from scoped tables (qualified when multi-table).
///
/// Returns an error if the scope is empty — this indicates a generation bug.
fn pick_scoped_column_ref(ctx: &mut Context) -> Result<Expr, GenError> {
    let columns = scoped_columns(ctx);
    let Some((qualifier, name)) = ctx.choose(&columns).cloned() else {
        return Err(GenError::exhausted(
            "column_ref",
            "no tables in scope (generation bug)",
        ));
    };
    Ok(Expr::column_ref(ctx, qualifier, name))
}

/// The columns of the tables in scope, as (qualifier, name). A column has a
/// qualifier when more than one table is in scope.
fn scoped_columns(ctx: &Context) -> Vec<(Option<String>, String)> {
    let multi = ctx.has_multiple_tables();
    ctx.tables_in_scope()
        .iter()
        .flat_map(|scoped| {
            let qualifier = multi.then(|| scoped.qualifier.clone());
            scoped
                .table
                .columns
                .iter()
                .map(move |column| (qualifier.clone(), column.name.clone()))
        })
        .collect()
}

/// Generate ORDER BY clause.
#[trace_gen(Origin::OrderBy)]
fn generate_order_by<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Vec<OrderByItem>, GenError> {
    let select_config = &generator.policy().select_config;
    let max_items = generator.policy().max_order_by_items;

    // Count total columns across scoped tables
    let total_cols: usize = ctx
        .tables_in_scope()
        .iter()
        .map(|st| st.table.columns.len())
        .sum();

    let num_items = ctx.gen_range_inclusive(1, max_items.min(total_cols.max(1)));
    let mut items = Vec::with_capacity(num_items);

    for _ in 0..num_items {
        let col_w = select_config.order_by_column_weight;
        let expr_w = select_config.order_by_expr_weight;

        let expr = match ctx.weighted_index(&[col_w, expr_w]) {
            Some(1) => {
                let e = generate_expr(generator, ctx, 0)?;
                // Avoid bare literals — SQLite interprets integer literals in
                // ORDER BY as column-ordinal positions (e.g. ORDER BY 2).
                // Also catch unary wrappers like -478008 or +3.
                //
                // Also avoid any term without a column reference: it computes
                // the same value for every row, so all keys tie and the order
                // is whatever scan order the engine used. With a LIMIT that
                // makes the surviving rows engine-specific, and both answers
                // are allowed.
                if looks_like_literal(&e) || !e.contains_column_ref() {
                    pick_scoped_column_ref(ctx)?
                } else {
                    e
                }
            }
            _ => pick_scoped_column_ref(ctx)?,
        };

        let direction = select_order_direction(ctx, &select_config.order_direction_weights);
        let nulls = select_nulls_order(ctx, &select_config.nulls_order_weights);

        items.push(OrderByItem {
            expr,
            direction,
            nulls,
        });
    }

    Ok(items)
}

/// Generate LIMIT / OFFSET values.
#[trace_gen(Origin::Limit)]
fn generate_limit_offset<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> (Option<u64>, Option<u64>) {
    let select_config = &generator.policy().select_config;
    let limit = if ctx.gen_bool_with_prob(select_config.limit_probability) {
        Some(ctx.gen_range_inclusive(1, generator.policy().max_limit as usize) as u64)
    } else {
        None
    };
    let offset = if limit.is_some() && ctx.gen_bool_with_prob(select_config.offset_probability) {
        Some(ctx.gen_range_inclusive(0, select_config.max_offset as usize) as u64)
    } else {
        None
    };
    (limit, offset)
}

/// Check whether an expression is a bare literal or a unary op wrapping one
/// (e.g. `-42`, `+3`). SQLite interprets such values as column-ordinal
/// positions in ORDER BY, so we must avoid generating them there.
fn looks_like_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) => true,
        Expr::UnaryOp(u) => looks_like_literal(&u.operand),
        Expr::Parenthesized(inner) => looks_like_literal(inner),
        _ => false,
    }
}

/// Select an order direction based on weights.
fn select_order_direction(
    ctx: &mut Context,
    weights: &crate::policy::OrderDirectionWeights,
) -> OrderDirection {
    let candidates = [
        (OrderDirection::Asc, weights.asc),
        (OrderDirection::Desc, weights.desc),
    ];

    match ctx.weighted_index(&[weights.asc, weights.desc]) {
        Some(idx) => candidates[idx].0,
        None => OrderDirection::Asc, // Default if all weights are zero
    }
}

/// Select a NULLS ordering based on weights.
fn select_nulls_order(
    ctx: &mut Context,
    weights: &crate::policy::NullsOrderWeights,
) -> Option<NullsOrder> {
    match ctx.weighted_index(&[weights.first, weights.last, weights.unspecified]) {
        Some(0) => Some(NullsOrder::First),
        Some(1) => Some(NullsOrder::Last),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// JOIN generation.
// ---------------------------------------------------------------------------

/// Generate JOIN clauses for a SELECT statement.
///
/// Picks a random number of joins (1..=max_joins), selects join types by weight,
/// and generates NATURAL, USING, or ON constraints. Each joined table is pushed
/// into the current scope before generating its constraint.
pub(super) fn generate_join_clauses<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Vec<JoinClause>, GenError> {
    let join_config = &generator.policy().select_config.join_config;
    let max_tables = generator.policy().max_tables;
    let schema_tables = &generator.schema().tables;

    if schema_tables.is_empty() {
        return Ok(vec![]);
    }

    // Clone the primary table from scope
    let primary_table = ctx.tables_in_scope()[0].table.clone();

    let max_joins = join_config.max_joins.min(max_tables.saturating_sub(1));
    if max_joins == 0 {
        return Ok(vec![]);
    }

    let num_joins = ctx.gen_range_inclusive(1, max_joins);
    let mut joins = Vec::with_capacity(num_joins);

    let type_weights = &join_config.join_type_weights;
    let join_types: Vec<JoinType> = (0..num_joins)
        .map(|_| {
            let weights = [
                type_weights.inner,
                type_weights.left,
                type_weights.right,
                type_weights.full,
                type_weights.cross,
                type_weights.comma,
            ];
            match ctx.weighted_index(&weights) {
                Some(0) => JoinType::Inner,
                Some(1) => JoinType::Left,
                Some(2) => JoinType::Right,
                Some(3) => JoinType::Full,
                Some(4) => JoinType::Cross,
                Some(5) => JoinType::Comma,
                _ => JoinType::Inner,
            }
        })
        .collect();
    let from_has_right_or_full = join_types
        .iter()
        .any(|join_type| matches!(join_type, JoinType::Right | JoinType::Full));
    let postgres = generator.policy().dialect == Dialect::Postgres;
    // PostgreSQL reports a USING or NATURAL name that several left tables
    // share as ambiguous for every join type, where SQLite does so only with
    // a RIGHT or FULL join in the FROM list.
    let check_merged_names = from_has_right_or_full || postgres;

    for join_type in join_types {
        // Pick table (with self-join probability)
        // A subquery in FROM has no name that a join can repeat.
        let is_self_join = primary_table.name != DERIVED_TABLE_ALIAS
            && ctx.gen_bool_with_prob(join_config.self_join_probability);
        let joined_table = if is_self_join {
            primary_table.clone()
        } else {
            ctx.choose(schema_tables).unwrap().clone()
        };

        let table_name_is_already_in_scope = ctx
            .tables_in_scope()
            .iter()
            .any(|table| table.table.name == joined_table.name);
        let needs_alias = table_name_is_already_in_scope
            || ctx.gen_bool_with_prob(generator.policy().select_config.table_alias_probability);
        let alias = if needs_alias {
            let mut alias = ctx.next_table_alias();
            // The FROM table can have a random alias of the same form, and
            // PostgreSQL rejects a name that two FROM entries share.
            while postgres && ctx.tables_in_scope().iter().any(|t| t.qualifier == alias) {
                alias = ctx.next_table_alias();
            }
            Some(alias)
        } else {
            None
        };

        // Push joined table into scope so ON condition and subsequent clauses see it
        ctx.push_table(joined_table.clone(), alias.clone());

        let natural = !matches!(join_type, JoinType::Cross | JoinType::Comma)
            && ctx.gen_bool_with_prob(join_config.natural_join_probability)
            && (!check_merged_names || !natural_join_has_ambiguous_column(ctx, &joins))
            && (!postgres || natural_join_columns_have_one_type(ctx));
        let origin = match join_type {
            JoinType::Inner => Origin::Join,
            JoinType::Left => Origin::LeftJoin,
            JoinType::Right => Origin::RightJoin,
            JoinType::Full => Origin::FullJoin,
            JoinType::Cross => Origin::CrossJoin,
            JoinType::Comma => Origin::CommaJoin,
        };
        let constraint = ctx.scope(origin, |ctx| -> Result<_, GenError> {
            if natural {
                ctx.scope(Origin::NaturalJoin, |_| {});
                return Ok(None);
            }
            // PostgreSQL requires ON or USING on every join but CROSS.
            if matches!(join_type, JoinType::Cross | JoinType::Comma)
                || (!postgres && !ctx.gen_bool_with_prob(join_config.join_constraint_probability))
            {
                return Ok(None);
            }
            if ctx.gen_bool_with_prob(join_config.using_probability) {
                let columns =
                    generate_join_using_columns(ctx, &joins, check_merged_names, postgres);
                if !columns.is_empty() {
                    return Ok(Some(JoinConstraint::Using(columns)));
                }
            }
            let condition = if postgres {
                generate_pg_join_on_condition(generator, ctx, join_type)?
            } else {
                generate_join_on_condition(generator, ctx)?
            };
            Ok(Some(JoinConstraint::On(condition)))
        })?;

        joins.push(JoinClause {
            join_type,
            natural,
            table: joined_table.qualified_name(),
            alias,
            constraint,
            closed_groups: vec![],
        });
    }

    Ok(joins)
}

/// Wrap the FROM table and the joins after it in one or more parenthesized
/// groups. Every group starts at the FROM table, so an ON condition inside a
/// group only uses tables that are also inside it.
fn add_parenthesized_groups(ctx: &mut Context, joins: &mut [JoinClause], aliases: bool) {
    let group_count = ctx.gen_range_inclusive(1, joins.len());
    for _ in 0..group_count {
        let last_join = ctx.gen_range(joins.len());
        let alias = (aliases && ctx.gen_bool_with_prob(0.5)).then(|| ctx.next_table_alias());
        joins[last_join].closed_groups.push(alias);
    }
    ctx.scope(Origin::ParenthesizedJoin, |_| {});
}

/// Return true if a right table column name occurs in more than one left table
/// and an earlier join did not merge it. When the FROM list has a RIGHT or FULL
/// join, SQLite rejects a NATURAL join in this case because its generated USING
/// name is ambiguous.
///
/// This is deliberately cautious: it checks every right column, not only the
/// names the NATURAL join would actually use, so it skips some valid NATURAL
/// joins. That only loses coverage.
fn natural_join_has_ambiguous_column(ctx: &Context, left_joins: &[JoinClause]) -> bool {
    let (_, right_table) = join_inputs(ctx);
    right_table
        .columns
        .iter()
        .any(|right_column| !repeated_left_column_is_merged(ctx, left_joins, &right_column.name))
}

/// Return true if each right table column whose name a left table has has
/// the type of the left column. PostgreSQL compares the columns of a NATURAL
/// join, and finds no operator for columns of two type families.
fn natural_join_columns_have_one_type(ctx: &Context) -> bool {
    let (left_tables, right_table) = join_inputs(ctx);
    right_table.columns.iter().all(|right_column| {
        left_tables
            .iter()
            .flat_map(|scoped| scoped.table.columns.iter())
            .filter(|left_column| left_column.name == right_column.name)
            .all(|left_column| left_column.data_type == right_column.data_type)
    })
}

/// Select column names for a USING clause.
///
/// Each name occurs in both inputs. With `check_merged_names` (a RIGHT or
/// FULL join in the FROM list in SQLite, every join in PostgreSQL), prior
/// USING or NATURAL joins must merge repeated left names; otherwise the name
/// is ambiguous. With `same_type`, the left and right columns of a name must
/// have one type, because PostgreSQL compares them.
fn generate_join_using_columns(
    ctx: &mut Context,
    left_joins: &[JoinClause],
    check_merged_names: bool,
    same_type: bool,
) -> Vec<String> {
    let (left_tables, right_table) = join_inputs(ctx);
    // A generated CTE can expose a name more than once. USING accepts each name once.
    let mut used_names = std::collections::HashSet::new();
    let valid_names: Vec<String> = right_table
        .columns
        .iter()
        .filter(|right_column| {
            used_names.insert(right_column.name.clone())
                && left_tables
                    .iter()
                    .any(|table| has_column(&table.table, &right_column.name))
                && (!check_merged_names
                    || repeated_left_column_is_merged(ctx, left_joins, &right_column.name))
                && (!same_type
                    || left_tables
                        .iter()
                        .flat_map(|table| table.table.columns.iter())
                        .filter(|left_column| left_column.name == right_column.name)
                        .all(|left_column| left_column.data_type == right_column.data_type))
        })
        .map(|column| column.name.clone())
        .collect();

    let max_columns = valid_names.len().min(3);
    ctx.subsequence(&valid_names, 1..=max_columns)
}

/// Return true if every left table after the first one that has this column
/// joined with NATURAL or with USING on this name. SQLite requires this when the
/// FROM list has a RIGHT or FULL join.
///
/// The engine enforces the same rule in `left_using_column_sources`, after
/// SQLite's `sqlite3ProcessJoin` (select.c). The generator keeps its own copy
/// so it can predict which statements are valid; the fuzzer catches drift.
fn repeated_left_column_is_merged(ctx: &Context, left_joins: &[JoinClause], name: &str) -> bool {
    let (left_tables, _) = join_inputs(ctx);
    assert_eq!(left_joins.len() + 1, left_tables.len());
    left_tables
        .iter()
        .enumerate()
        .filter(|(_, table)| has_column(&table.table, name))
        .skip(1)
        .all(|(table_index, _)| {
            let join = &left_joins[table_index - 1];
            join.natural
                || matches!(&join.constraint, Some(JoinConstraint::Using(columns)) if columns.iter().any(|column| column == name))
        })
}

/// Return the left tables and the right table of the newest join in scope.
fn join_inputs(ctx: &Context) -> (&[ScopedTable], &Table) {
    let (right, left) = ctx
        .tables_in_scope()
        .split_last()
        .expect("a join needs a right table");
    assert!(!left.is_empty(), "a join needs two tables");
    (left, &right.table)
}

fn has_column(table: &Table, name: &str) -> bool {
    table.columns.iter().any(|column| column.name == name)
}

/// Generate the ON condition for a JOIN.
///
/// With `equi_join_probability`, this generates `left.col = right.col`.
/// Otherwise, it compares those columns with a non-equality operator. For a join
/// chain, the left column can come from any table in the current left input.
fn generate_join_on_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    let join_config = &generator.policy().select_config.join_config;

    let table_count = ctx.tables_in_scope().len();
    assert!(table_count >= 2, "a join condition needs two tables");
    let right_scope = ctx.tables_in_scope()[table_count - 1].clone();
    let left_index = ctx.gen_range(table_count - 1);
    let left_scope = ctx.tables_in_scope()[left_index].clone();
    let left_columns: Vec<(String, DataType)> = left_scope
        .table
        .filterable_columns()
        .map(|column| (column.name.clone(), column.data_type))
        .collect();
    let right_columns: Vec<(String, DataType)> = right_scope
        .table
        .filterable_columns()
        .map(|column| (column.name.clone(), column.data_type))
        .collect();

    if left_columns.is_empty() || right_columns.is_empty() {
        let lit = generate_literal(ctx, DataType::Integer, generator.policy());
        return Ok(Expr::literal(ctx, lit));
    }

    let (left_name, left_type) = ctx.choose(&left_columns).unwrap().clone();
    let same_type_right_columns: Vec<_> = right_columns
        .iter()
        .filter(|(_, data_type)| *data_type == left_type)
        .collect();
    let right_name = if same_type_right_columns.is_empty() {
        ctx.choose(&right_columns).unwrap().0.clone()
    } else {
        ctx.choose(&same_type_right_columns).unwrap().0.clone()
    };
    let op = if ctx.gen_bool_with_prob(join_config.equi_join_probability) {
        BinOp::Eq
    } else {
        let non_equality_ops = [BinOp::Ne, BinOp::Lt, BinOp::Le, BinOp::Gt, BinOp::Ge];
        *ctx.choose(&non_equality_ops).unwrap()
    };
    let left_expr = Expr::column_ref(ctx, Some(left_scope.qualifier), left_name);
    let right_expr = Expr::column_ref(ctx, Some(right_scope.qualifier), right_name);
    Ok(Expr::binary_op(ctx, left_expr, op, right_expr))
}

/// Generate the ON condition of a PostgreSQL join: a comparison of a left and
/// a right column of one type, or, when no two columns have one type, a
/// boolean expression. A FULL JOIN gets an equality, because PostgreSQL runs
/// a FULL JOIN only on conditions it can merge or hash, and `TRUE` when no
/// columns compare.
fn generate_pg_join_on_condition<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    join_type: JoinType,
) -> Result<Expr, GenError> {
    let (left_tables, right_table) = join_inputs(ctx);
    let right_qualifier = ctx.tables_in_scope()[left_tables.len()].qualifier.clone();
    let pairs: Vec<(String, String, String)> = left_tables
        .iter()
        .flat_map(|left| {
            left.table.columns.iter().flat_map(move |left_column| {
                right_table
                    .columns
                    .iter()
                    .filter(move |right_column| {
                        is_pg_type(left_column.data_type)
                            && right_column.data_type == left_column.data_type
                    })
                    .map(move |right_column| {
                        (
                            left.qualifier.clone(),
                            left_column.name.clone(),
                            right_column.name.clone(),
                        )
                    })
            })
        })
        .collect();
    let Some((left_qualifier, left_name, right_name)) = ctx.choose(&pairs).cloned() else {
        return match join_type {
            JoinType::Full => Ok(Expr::literal(ctx, Literal::Boolean(true))),
            JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Cross
            | JoinType::Comma => generate_typed_expr(generator, ctx, 0, DataType::Boolean),
        };
    };
    let join_config = &generator.policy().select_config.join_config;
    let op = if join_type == JoinType::Full
        || ctx.gen_bool_with_prob(join_config.equi_join_probability)
    {
        BinOp::Eq
    } else {
        let non_equality_ops = [BinOp::Ne, BinOp::Lt, BinOp::Le, BinOp::Gt, BinOp::Ge];
        non_equality_ops[ctx.gen_range(non_equality_ops.len())]
    };
    let left_expr = Expr::column_ref(ctx, Some(left_qualifier), left_name);
    let right_expr = Expr::column_ref(ctx, Some(right_qualifier), right_name);
    Ok(Expr::binary_op(ctx, left_expr, op, right_expr))
}

/// Return the declared type of each result column when every result is a table
/// column. Expressions have no dependable declared type for compound queries.
fn compound_column_types(columns: &[SelectColumn], ctx: &Context) -> Option<Vec<DataType>> {
    if columns.is_empty() {
        return Some(
            ctx.tables_in_scope()[0]
                .table
                .columns
                .iter()
                .map(|column| column.data_type)
                .collect(),
        );
    }

    columns
        .iter()
        .map(|column| {
            let Expr::ColumnRef(column_ref) = &column.expr else {
                return None;
            };
            ctx.tables_in_scope()
                .iter()
                .filter(|table| {
                    column_ref.table.as_ref().is_none_or(|qualifier| {
                        qualifier == &table.qualifier || qualifier == &table.table.name
                    })
                })
                .find_map(|table| {
                    table
                        .table
                        .columns
                        .iter()
                        .find(|column| column.name == column_ref.column)
                        .map(|column| column.data_type)
                })
        })
        .collect()
}

/// Generate compound arms for a compound SELECT.
///
/// Each arm picks a table, generates columns matching `column_types`, and
/// optionally generates a WHERE clause. SQLite is free to choose the declared
/// type of a compound result column from any SELECT arm. If the arms use
/// different types, SQLite may turn an integer into a real while Turso leaves it
/// unchanged, and both results are allowed. Using the same type in every arm
/// gives the fuzzer one result to compare.
fn generate_compound_arms<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    column_types: &[DataType],
) -> Result<Vec<CompoundSelectArm>, GenError> {
    let select_config = &generator.policy().select_config;
    let weights = &select_config.compound_operator_weights;
    let max_arms = select_config.compound_max_arms.max(1);
    let num_arms = ctx.gen_range_inclusive(1, max_arms);

    let mut arms = Vec::with_capacity(num_arms);
    for _ in 0..num_arms {
        // Pick operator
        let op_weights = [
            weights.union,
            weights.union_all,
            weights.intersect,
            weights.except,
        ];
        let operator = match ctx.weighted_index(&op_weights) {
            Some(0) => CompoundOperator::Union,
            Some(1) => CompoundOperator::UnionAll,
            Some(2) => CompoundOperator::Intersect,
            Some(3) => CompoundOperator::Except,
            _ => CompoundOperator::UnionAll,
        };

        // Record coverage for the specific compound operator
        let origin = match operator {
            CompoundOperator::Union => Origin::CompoundUnion,
            CompoundOperator::UnionAll => Origin::CompoundUnionAll,
            CompoundOperator::Intersect => Origin::CompoundIntersect,
            CompoundOperator::Except => Origin::CompoundExcept,
        };

        let arm = ctx.scope(origin, |ctx| {
            // Pick a table for this arm
            let tables: Vec<_> = generator
                .schema()
                .tables
                .iter()
                .filter(|table| {
                    column_types
                        .iter()
                        .all(|data_type| table.columns_of_type(*data_type).next().is_some())
                })
                .cloned()
                .collect();
            let table = ctx
                .choose(&tables)
                .ok_or_else(|| {
                    GenError::exhausted("compound_select", "no table has matching columns")
                })?
                .clone();
            let table_name = table.qualified_name();

            // Generate columns in a temporary table scope for this arm's table
            let (columns, where_clause) = ctx.with_table_scope(vec![(table, None)], |ctx| {
                let matching_columns: Vec<Vec<String>> = {
                    let table = &ctx.tables_in_scope()[0].table;
                    column_types
                        .iter()
                        .map(|data_type| {
                            table
                                .columns_of_type(*data_type)
                                .map(|column| column.name.clone())
                                .collect()
                        })
                        .collect()
                };
                let mut cols = Vec::with_capacity(column_types.len());
                for column_names in matching_columns {
                    let column_name = ctx.choose(&column_names).unwrap().clone();
                    let expr = Expr::column_ref(ctx, None, column_name);
                    cols.push(SelectColumn { expr, alias: None });
                }

                // Optionally generate WHERE
                let where_clause =
                    if ctx.gen_bool_with_prob(select_config.compound_where_probability) {
                        Some(generate_condition(generator, ctx)?)
                    } else {
                        None
                    };

                Ok::<_, GenError>((cols, where_clause))
            })?;

            Ok(CompoundSelectArm {
                operator,
                distinct: false,
                columns,
                from: Some(FromClause {
                    source: FromSource::Table(table_name),
                    alias: None,
                }),
                where_clause,
            })
        })?;

        arms.push(arm);
    }

    Ok(arms)
}

/// Generate ORDER BY for compound SELECTs using positional column indices.
///
/// Compound SELECTs require ORDER BY to use integer positions (e.g. `ORDER BY 1`)
/// since column names from the first SELECT may not be valid across arms.
fn generate_compound_order_by(
    ctx: &mut Context,
    num_result_cols: usize,
    select_config: &SelectConfig,
) -> Result<Vec<OrderByItem>, GenError> {
    let max_items = num_result_cols.max(1);
    let num_items = ctx.gen_range_inclusive(1, max_items);
    let mut items = Vec::with_capacity(num_items);

    for _ in 0..num_items {
        let pos = ctx.gen_range_inclusive(1, num_result_cols.max(1));
        let expr = Expr::Literal(Literal::Integer(pos as i64));
        let direction = select_order_direction(ctx, &select_config.order_direction_weights);
        let nulls = select_nulls_order(ctx, &select_config.nulls_order_weights);
        items.push(OrderByItem {
            expr,
            direction,
            nulls,
        });
    }

    Ok(items)
}

/// Generate a WITH clause containing 1..max_ctes CTEs.
///
/// Returns the `WithClause` and a `Vec<Table>` representing the CTE tables
/// that can be used as FROM sources or JOIN targets. This function is public
/// so it can be reused by INSERT/UPDATE/DELETE generation.
#[trace_gen(Origin::Cte)]
pub(super) fn generate_with_clause<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<(WithClause, Vec<Table>), GenError> {
    let cte_config = &generator.policy().select_config.cte_config;
    let num_ctes = ctx.gen_range_inclusive(1, cte_config.max_ctes);
    let mut cte_defs = Vec::with_capacity(num_ctes);
    let mut cte_tables = Vec::with_capacity(num_ctes);

    // Collect existing schema table names to avoid conflicts
    let schema_names: Vec<String> = generator
        .schema()
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect();

    for i in 0..num_ctes {
        // Generate a unique CTE name
        let cte_name = generate_cte_name(i, &schema_names, &cte_tables);

        // Generate the inner SELECT for this CTE (with CTEs disabled)
        let inner_select = generate_cte_inner_select(generator, ctx)?;

        // Derive effective columns from the inner SELECT
        let effective_columns =
            derive_effective_columns(&inner_select, generator, &cte_tables, &schema_names);

        // Generate column aliases. Required when any inner SELECT column is an
        // expression (not a bare column ref) without an explicit alias, because
        // SQLite names such columns by the expression text (e.g.
        // "GROUP_CONCAT(col)") which is unusable as a column reference.
        let needs_aliases = inner_select
            .columns
            .iter()
            .any(|col| !matches!(col.expr, crate::ast::Expr::ColumnRef(_)) && col.alias.is_none());
        let column_aliases = if !effective_columns.is_empty()
            && (needs_aliases || ctx.gen_bool_with_prob(cte_config.column_aliases_probability))
        {
            effective_columns
                .iter()
                .enumerate()
                .map(|(j, _)| format!("c{j}"))
                .collect()
        } else {
            vec![]
        };

        // Choose materialization hint
        let materialization = choose_materialization(ctx, &cte_config.materialization_weights);

        // Build a Table for this CTE so it can be used in FROM/JOINs
        let cte_col_defs: Vec<ColumnDef> = if column_aliases.is_empty() {
            effective_columns
        } else {
            column_aliases
                .iter()
                .zip(effective_columns.iter())
                .map(|(alias, orig)| ColumnDef {
                    name: alias.clone(),
                    data_type: orig.data_type,
                    declared_type: None,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: None,
                })
                .collect()
        };

        let cte_table = Table::new(cte_name.clone(), cte_col_defs);
        cte_tables.push(cte_table);

        cte_defs.push(CteDefinition {
            name: cte_name,
            column_aliases,
            materialization,
            query: inner_select,
        });
    }

    Ok((WithClause { ctes: cte_defs }, cte_tables))
}

/// Generate the inner SELECT for a CTE definition.
///
/// This uses a fresh scope and bypasses CTE generation to prevent recursion.
fn generate_cte_inner_select<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<SelectStmt, GenError> {
    // Create a policy copy with CTE disabled to prevent recursion
    let mut inner_policy = generator.policy().clone();
    inner_policy.select_config.cte_probability = 0.0;
    let inner_gen = SqlGen::<C>::new(generator.schema().clone(), inner_policy);

    if inner_gen.schema().tables.is_empty() {
        return generate_tableless_select(&inner_gen, ctx);
    }

    let table = ctx
        .choose(&inner_gen.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    ctx.with_table_scope([(table, None)], |ctx| {
        generate_select_impl_inner(&inner_gen, ctx, SelectMode::Full, None)
    })
}

/// Derive effective column definitions from a SELECT statement.
///
/// For column refs, uses the column name and type. For expressions,
/// generates `c{i}` names with inferred types. For SELECT *, expands
/// all source table columns.
fn derive_effective_columns<C: Capabilities>(
    select: &SelectStmt,
    generator: &SqlGen<C>,
    cte_tables: &[Table],
    schema_names: &[String],
) -> Vec<ColumnDef> {
    let cols = if select.columns.is_empty() {
        // SELECT * — expand from the FROM table
        if let Some(from) = &select.from {
            // A derived table is not in the schema or CTE lists, so it gets the fallback.
            let table_name = match &from.source {
                FromSource::Table(name) => name.as_str(),
                FromSource::Derived(_) => "",
            };
            // Check schema tables
            if let Some(t) = generator
                .schema()
                .tables
                .iter()
                .find(|t| t.name == table_name)
            {
                t.columns.clone()
            } else if let Some(t) = cte_tables.iter().find(|t| t.name == table_name) {
                // Check CTE tables
                t.columns.clone()
            } else {
                // Fallback: single integer column
                vec![ColumnDef::new("c0", DataType::Integer)]
            }
        } else {
            // Fallback: single integer column
            vec![ColumnDef::new("c0", DataType::Integer)]
        }
    } else {
        select
            .columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                let (name, data_type) = match &col.expr {
                    crate::ast::Expr::ColumnRef(cr) => {
                        let dt = infer_column_type(
                            cr.table.as_deref(),
                            &cr.column,
                            generator,
                            cte_tables,
                            schema_names,
                        );
                        (cr.column.clone(), dt)
                    }
                    _ => {
                        let name = col.alias.clone().unwrap_or_else(|| format!("c{i}"));
                        (name, DataType::Integer)
                    }
                };
                ColumnDef::new(name, data_type)
            })
            .collect()
    };

    // CTE column types are inferred, not declared. Blob columns are
    // considered unfilterable, which causes generate_column_ref to fail
    // when a CTE table is used as a FROM source. Convert Blob → Integer
    // so CTE tables always have filterable columns.
    cols.into_iter()
        .map(|mut c| {
            if c.data_type == DataType::Blob {
                c.data_type = DataType::Integer;
            }
            c
        })
        .collect()
}

/// Infer the data type of a column by looking it up in schema/CTE tables.
fn infer_column_type<C: Capabilities>(
    table_qualifier: Option<&str>,
    column_name: &str,
    generator: &SqlGen<C>,
    cte_tables: &[Table],
    _schema_names: &[String],
) -> DataType {
    let search_tables: Vec<&Table> = if let Some(q) = table_qualifier {
        generator
            .schema()
            .tables
            .iter()
            .chain(cte_tables.iter())
            .filter(|t| t.name == q)
            .collect()
    } else {
        generator
            .schema()
            .tables
            .iter()
            .chain(cte_tables.iter())
            .collect()
    };

    for table in search_tables {
        if let Some(col) = table.columns.iter().find(|c| c.name == column_name) {
            return col.data_type;
        }
    }
    DataType::Integer
}

/// Generate a unique CTE name that doesn't conflict with schema tables or other CTEs.
fn generate_cte_name(index: usize, schema_names: &[String], cte_tables: &[Table]) -> String {
    let name = format!("cte_{index}");
    if schema_names.contains(&name) || cte_tables.iter().any(|t| t.name == name) {
        format!("cte_{index}_{}", cte_tables.len())
    } else {
        name
    }
}

/// Choose a materialization hint based on weights.
fn choose_materialization(
    ctx: &mut Context,
    weights: &crate::policy::CteMaterializationWeights,
) -> CteMaterialization {
    let items = [
        (CteMaterialization::Default, weights.default),
        (CteMaterialization::Materialized, weights.materialized),
        (
            CteMaterialization::NotMaterialized,
            weights.not_materialized,
        ),
    ];
    let weight_vec: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    match ctx.weighted_index(&weight_vec) {
        Some(idx) => items[idx].0,
        None => CteMaterialization::Default,
    }
}

#[trace_gen(Origin::RecursiveCte)]
fn generate_recursive_cte<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<(), GenError> {
    todo!("recursive CTE generation")
}

/// Generate a SELECT to use as a subquery in FROM, and a table that describes
/// its result columns. The table is named `DERIVED_TABLE_ALIAS`. Returns
/// `None` for `SELECT *` and for result columns with the same name, because
/// the outer query cannot refer to those columns by name.
#[trace_gen(Origin::DerivedTable)]
fn generate_derived_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Option<(SelectStmt, Table)>, GenError> {
    let mut select = generate_cte_inner_select(generator, ctx)?;
    if select.columns.is_empty() {
        return Ok(None);
    }
    let schema_names: Vec<String> = generator
        .schema()
        .tables
        .iter()
        .map(|t| t.name.clone())
        .collect();
    let column_types = derive_effective_columns(&select, generator, &[], &schema_names);
    // A bare column keeps its own name so that an ORDER BY on a compound
    // SELECT, which must name a result column, still finds it.
    for (i, column) in select.columns.iter_mut().enumerate() {
        if column.alias.is_none() {
            column.alias = Some(match &column.expr {
                Expr::ColumnRef(column_ref) => column_ref.column.clone(),
                _ => format!("c{i}"),
            });
        }
    }
    let names: Vec<String> = select
        .columns
        .iter()
        .map(|column| column.alias.clone().unwrap())
        .collect();
    let has_duplicate_name = names
        .iter()
        .enumerate()
        .any(|(i, name)| names[..i].iter().any(|n| n.eq_ignore_ascii_case(name)));
    if has_duplicate_name {
        return Ok(None);
    }
    let columns = names
        .into_iter()
        .zip(column_types)
        .map(|(name, column)| ColumnDef::new(name, column.data_type))
        .collect();
    Ok(Some((select, Table::new(DERIVED_TABLE_ALIAS, columns))))
}

#[trace_gen(Origin::AggregateFilter)]
fn generate_aggregate_filter<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    generate_condition(generator, ctx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Full;
    use crate::policy::{FunctionConfig, Policy};
    use crate::schema::{ColumnDef, DataType, SchemaBuilder, Table};

    fn test_generator() -> SqlGen<Full> {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();

        SqlGen::new(schema, Policy::default())
    }

    #[test]
    fn select_generation_includes_query_shapes() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "orders",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("amount", DataType::Real),
                ],
            ))
            .build();
        let mut policy = Policy::default();
        policy.select_config.join_config.join_probability = 0.5;
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut seen = [false; 4];
        for seed in 0..2000 {
            let mut ctx = Context::new_with_seed(seed);
            let Ok(stmt) = generate_select(&generator, &mut ctx) else {
                continue;
            };
            let sql = stmt.to_string();
            seen[0] |= sql.contains("COUNT(*)");
            seen[1] |= !sql.contains(" FROM ");
            seen[2] |= sql.contains(" FROM (SELECT ") && sql.contains(") AS derived");
            seen[3] |= sql.contains(", users") || sql.contains(", orders");
        }
        assert!(seen.into_iter().all(|seen| seen), "{seen:?}");
    }

    #[test]
    fn derived_table_names_every_result_column() {
        let generator = test_generator();
        let mut generated = 0;
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            let Some((select, table)) = generate_derived_table(&generator, &mut ctx).unwrap()
            else {
                continue;
            };
            generated += 1;
            assert_eq!(table.name, DERIVED_TABLE_ALIAS);
            assert_eq!(table.columns.len(), select.columns.len());
            for (column, def) in select.columns.iter().zip(&table.columns) {
                assert_eq!(column.alias.as_deref(), Some(def.name.as_str()));
            }
        }
        assert!(generated > 0);
    }

    #[test]
    fn aggregate_generation_includes_ordering() {
        let mut policy = Policy::default();
        policy.expr_config.aggregate_filter_probability = 0.0;
        policy.expr_config.count_star_probability = 0.0;
        let generator: SqlGen<Full> = SqlGen::new(test_generator().schema().clone(), policy);
        let table = generator.schema().tables[0].clone();
        let mut ordered = 0;
        let mut variants = [false; 4];
        for seed in 0..1000 {
            let mut ctx = Context::new_with_seed(seed);
            let expr = ctx.with_table_scope([(table.clone(), None)], |ctx| {
                generate_aggregate_call(&generator, ctx).unwrap()
            });
            let Expr::FunctionCall(call) = expr else {
                unreachable!()
            };
            ordered += usize::from(!call.order_by.is_empty());
            variants[0] |= call.distinct && call.order_by.len() == 1;
            variants[1] |= call.distinct && call.order_by.len() > 1;
            variants[2] |= !call.order_by.is_empty() && call.args.len() == 2;
            variants[3] |=
                call.name == "JSON_GROUP_ARRAY" && matches!(&call.args[0], Expr::FunctionCall(_));
        }
        assert!(ordered > 0);
        assert!(ordered < 1000);
        assert!(variants.into_iter().all(|seen| seen), "{variants:?}");
    }

    #[test]
    fn aggregate_generation_can_exclude_results_that_depend_on_input_order() {
        let policy = Policy::default()
            .with_function_config(FunctionConfig::default().without_order_dependent_aggregates());
        let generator: SqlGen<Full> = SqlGen::new(test_generator().schema().clone(), policy);
        let table = generator.schema().tables[0].clone();

        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            ctx.with_table_scope([(table.clone(), None)], |ctx| -> Result<(), GenError> {
                let Expr::FunctionCall(call) = generate_aggregate_call(&generator, ctx)? else {
                    unreachable!("aggregate generation must return a function call");
                };
                assert!(
                    !call.order_by.is_empty()
                        || !aggregate_result_depends_on_input_order(&call.name),
                    "seed {seed} generated {}",
                    call.name
                );
                Ok(())
            })
            .unwrap();
        }
    }

    #[test]
    fn window_generation_can_exclude_results_that_depend_on_input_order() {
        let generator = test_generator();
        let table = generator.schema().tables[0].clone();
        let mut generated_aggregate = false;

        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            ctx.with_table_scope([(table.clone(), None)], |ctx| -> Result<(), GenError> {
                let expr = generate_window_function(ctx, WindowFramePolicy::Rows, false)?;
                if let Expr::WindowFunction(window) = expr
                    && window.frame.is_some()
                {
                    generated_aggregate = true;
                    assert!(
                        !aggregate_result_depends_on_input_order(&window.name),
                        "seed {seed} generated {}",
                        window.name
                    );
                }
                Ok(())
            })
            .unwrap();
        }

        assert!(generated_aggregate);
    }

    #[test]
    fn each_window_function_states_what_sqlite_gives_for_its_peers() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t (a, b); INSERT INTO t VALUES ('x', 0), ('y', 0);")
            .unwrap();
        for (name, arity, peers) in BUILTIN_WINDOW_FUNCS.iter().chain(AGGREGATE_WINDOW_FUNCS) {
            let args = match arity {
                WindowFnArity::ZeroArg => "",
                WindowFnArity::OneArg | WindowFnArity::LagLead => "a",
                WindowFnArity::Ntile => "2",
                WindowFnArity::NthValue => "a, 1",
                WindowFnArity::Concat => "a, ','",
            };
            // The result of the function for the rows 'x' and 'y', which
            // are peers, when the window reads them in the order
            // `direction` of their rowids.
            let results = |direction: &str| -> Vec<Option<String>> {
                let sql = format!(
                    "WITH u AS MATERIALIZED (SELECT * FROM t ORDER BY rowid {direction}) \
                     SELECT CAST({name}({args}) OVER (ORDER BY b) AS TEXT) FROM u ORDER BY a"
                );
                let mut statement = conn.prepare(&sql).unwrap();
                statement
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap()
            };
            let by_place = results("ASC") != results("DESC");
            assert_eq!(
                by_place,
                *peers == Peers::ResultByPlace,
                "{name}: {:?} and {:?}",
                results("ASC"),
                results("DESC")
            );
        }
    }

    #[test]
    fn a_window_function_that_reads_neighbor_rows_orders_by_every_column() {
        let generator = test_generator();
        let table = generator.schema().tables[0].clone();
        let mut with_neighbors = 0;
        let mut with_equal_rows = 0;

        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            ctx.with_table_scope([(table.clone(), None)], |ctx| -> Result<(), GenError> {
                let expr = generate_window_function(ctx, WindowFramePolicy::Exclude, false)?;
                let Expr::WindowFunction(window) = expr else {
                    // percent_rank and cume_dist are inside printf.
                    return Ok(());
                };
                let (.., peers) = BUILTIN_WINDOW_FUNCS
                    .iter()
                    .chain(AGGREGATE_WINDOW_FUNCS)
                    .find(|(name, ..)| *name == window.name)
                    .unwrap();
                let reads_neighbors = *peers == Peers::ResultByPlace
                    || window
                        .frame
                        .is_some_and(|frame| matches!(frame.mode, WindowFrameMode::Rows));
                let terms: Vec<String> = window
                    .order_by
                    .iter()
                    .map(|(term, _)| term.to_string())
                    .collect();
                let every_column = table.columns.iter().all(|column| {
                    terms.contains(&column.name)
                        && terms.contains(&format!("typeof({})", column.name))
                });
                if reads_neighbors {
                    with_neighbors += 1;
                    assert!(
                        every_column,
                        "seed {seed}: {} orders by {terms:?} only",
                        window.name
                    );
                } else if !every_column {
                    with_equal_rows += 1;
                }
                Ok(())
            })
            .unwrap();
        }

        assert!(with_neighbors > 20, "{with_neighbors}");
        // The other functions keep an ORDER BY in which rows can be equal.
        assert!(with_equal_rows > 20, "{with_equal_rows}");
    }

    #[test]
    fn test_generate_select() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_select(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("SELECT"));
        assert!(sql.contains("FROM users"));
    }

    #[test]
    fn test_rows_window_frame_policy_generates_aggregate_frames() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            select_star_weight: 0,
            column_list_weight: 0,
            expression_list_weight: 1,
            expression_count_range: 1..=1,
            group_by_probability: 0.0,
            cte_probability: 0.0,
            compound_probability: 0.0,
            window_function_probability: 1.0,
            window_frame_policy: WindowFramePolicy::Rows,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("v", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut generated_rows_frame = false;
        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            let select =
                generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
            let sql = select.to_string();
            if sql.contains(" ROWS BETWEEN ") {
                assert!(
                    [
                        "sum(",
                        "total(",
                        "count(",
                        "avg(",
                        "min(",
                        "max(",
                        "group_concat(",
                        "string_agg(",
                        "json_group_array(",
                    ]
                    .iter()
                    .any(|name| sql.contains(name)),
                    "explicit frames must be attached to supported sliding aggregates: {sql}"
                );
                generated_rows_frame = true;
                break;
            }
        }
        assert!(
            generated_rows_frame,
            "ROWS policy should generate an explicit frame"
        );
    }

    #[test]
    fn test_groups_and_range_window_frame_policy_generates_supported_modes() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            select_star_weight: 0,
            column_list_weight: 0,
            expression_list_weight: 1,
            expression_count_range: 1..=1,
            group_by_probability: 0.0,
            cte_probability: 0.0,
            compound_probability: 0.0,
            window_function_probability: 1.0,
            window_frame_policy: WindowFramePolicy::GroupsAndOffsetFreeRange,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("v", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut saw_rows = false;
        let mut saw_groups = false;
        let mut saw_range = false;

        for seed in 0..500 {
            let mut ctx = Context::new_with_seed(seed);
            let select =
                generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
            let sql = select.to_string();
            let has_explicit_frame = [
                (" ROWS BETWEEN ", &mut saw_rows),
                (" GROUPS BETWEEN ", &mut saw_groups),
                (" RANGE BETWEEN ", &mut saw_range),
            ]
            .into_iter()
            .fold(false, |found, (needle, seen)| {
                if sql.contains(needle) {
                    *seen = true;
                    true
                } else {
                    found
                }
            });
            if has_explicit_frame {
                assert!(
                    [
                        "sum(",
                        "total(",
                        "count(",
                        "avg(",
                        "min(",
                        "max(",
                        "group_concat(",
                        "string_agg(",
                        "json_group_array(",
                    ]
                    .iter()
                    .any(|name| sql.contains(name)),
                    "explicit frames must be attached to supported sliding aggregates: {sql}"
                );
            }
            if saw_rows && saw_groups && saw_range {
                break;
            }
        }

        assert!(saw_rows, "phase-2 policy should retain ROWS generation");
        assert!(saw_groups, "phase-2 policy should generate GROUPS frames");
        assert!(
            saw_range,
            "phase-2 policy should generate offset-free RANGE frames"
        );
    }

    #[test]
    fn test_range_offset_policy_generates_ordered_numeric_range_frames() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            select_star_weight: 0,
            column_list_weight: 0,
            expression_list_weight: 1,
            expression_count_range: 1..=1,
            group_by_probability: 0.0,
            cte_probability: 0.0,
            compound_probability: 0.0,
            window_function_probability: 1.0,
            window_frame_policy: WindowFramePolicy::RangeOffsets,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("v", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        for seed in 0..500 {
            let mut ctx = Context::new_with_seed(seed);
            let select =
                generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
            let sql = select.to_string();
            let is_offset_range = sql.contains(" RANGE BETWEEN ")
                && (sql.contains(" PRECEDING") || sql.contains(" FOLLOWING"));
            if is_offset_range {
                assert!(
                    sql.contains("ORDER BY "),
                    "RANGE offsets require exactly one ORDER BY expression: {sql}"
                );
                assert!(
                    [
                        "sum(",
                        "total(",
                        "count(",
                        "avg(",
                        "min(",
                        "max(",
                        "group_concat(",
                        "string_agg(",
                        "json_group_array(",
                    ]
                    .iter()
                    .any(|name| sql.contains(name)),
                    "explicit frames must be attached to supported sliding aggregates: {sql}"
                );
                return;
            }
        }
        panic!("RANGE-offset policy should generate a numeric RANGE boundary");
    }

    #[test]
    fn test_exclude_policy_generates_all_variants() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            select_star_weight: 0,
            column_list_weight: 0,
            expression_list_weight: 1,
            expression_count_range: 1..=1,
            group_by_probability: 0.0,
            cte_probability: 0.0,
            compound_probability: 0.0,
            window_function_probability: 1.0,
            window_frame_policy: WindowFramePolicy::Exclude,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("v", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut saw_no_others = false;
        let mut saw_current_row = false;
        let mut saw_group = false;
        let mut saw_ties = false;
        let mut saw_offset_range = false;
        let mut saw_unexcluded_removable_prefix = false;

        for seed in 0..2000 {
            let mut ctx = Context::new_with_seed(seed);
            let select =
                generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
            let sql = select.to_string();

            saw_no_others |= sql.contains(" EXCLUDE NO OTHERS");
            saw_current_row |= sql.contains(" EXCLUDE CURRENT ROW");
            saw_group |= sql.contains(" EXCLUDE GROUP");
            saw_ties |= sql.contains(" EXCLUDE TIES");

            let is_offset_range = sql.contains(" RANGE BETWEEN ")
                && (sql.contains(" PRECEDING") || sql.contains(" FOLLOWING"));
            if is_offset_range && sql.contains(" EXCLUDE ") {
                assert!(
                    sql.contains("ORDER BY "),
                    "RANGE offsets require exactly one ORDER BY expression: {sql}"
                );
                saw_offset_range = true;
            }
            saw_unexcluded_removable_prefix |= sql.contains(" BETWEEN ")
                && !sql.contains("BETWEEN UNBOUNDED PRECEDING")
                && !sql.contains(" EXCLUDE ")
                && [
                    "min(",
                    "max(",
                    "group_concat(",
                    "string_agg(",
                    "json_group_array(",
                ]
                .iter()
                .any(|name| sql.contains(name));

            if saw_no_others
                && saw_current_row
                && saw_group
                && saw_ties
                && saw_offset_range
                && saw_unexcluded_removable_prefix
            {
                return;
            }
        }

        panic!(
            "EXCLUDE policy coverage incomplete: no_others={saw_no_others}, \
             current_row={saw_current_row}, group={saw_group}, ties={saw_ties}, \
             offset_range={saw_offset_range}, \
             unexcluded_removable_prefix={saw_unexcluded_removable_prefix}"
        );
    }

    #[test]
    fn scalar_subqueries_pick_a_deterministic_row() {
        // LIMIT 1 must select the same row in both engines, so a scalar
        // subquery may not use DISTINCT, and its ORDER BY must fully decide
        // the winner: the primary key as a tiebreaker, or (when grouped)
        // every GROUP BY expression.
        let generator = test_generator();
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            ctx.with_table_scope(
                [(generator.schema().tables[0].clone(), None)],
                |ctx| -> Result<(), GenError> {
                    let stmt = generate_simple_select(&generator, ctx)?;
                    assert!(!stmt.distinct, "seed {seed}: scalar subquery uses DISTINCT");
                    if let Some(gb) = &stmt.group_by {
                        let ordered: Vec<String> =
                            stmt.order_by.iter().map(|i| i.expr.to_string()).collect();
                        for e in &gb.exprs {
                            assert!(
                                ordered.contains(&e.to_string()),
                                "seed {seed}: GROUP BY expr {e} missing from ORDER BY"
                            );
                        }
                    } else {
                        let last = stmt.order_by.last().expect("scalar must have ORDER BY");
                        assert!(
                            matches!(&last.expr, Expr::ColumnRef(c) if c.column == "id"
                                || c.column == "rowid"),
                            "seed {seed}: last ORDER BY term is not the tiebreaker: {}",
                            last.expr
                        );
                    }
                    Ok(())
                },
            )
            .unwrap();
        }
    }

    #[test]
    fn order_by_terms_always_reference_a_column() {
        // A term that computes the same value for every row (e.g.
        // REPLACE('a','b','c')) makes every key tie, so with a LIMIT the
        // surviving rows depend on engine scan order.
        let generator = test_generator();
        for seed in 0..300 {
            let mut ctx = Context::new_with_seed(seed);
            ctx.with_table_scope(
                [(generator.schema().tables[0].clone(), None)],
                |ctx| -> Result<(), GenError> {
                    let items = generate_order_by(&generator, ctx)?;
                    for item in items {
                        assert!(
                            item.expr.contains_column_ref(),
                            "seed {seed} produced constant ORDER BY term: {}",
                            item.expr
                        );
                    }
                    Ok(())
                },
            )
            .unwrap();
        }
    }

    #[test]
    fn test_compound_arms_use_matching_column_types() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "mixed",
                vec![
                    ColumnDef::new("integer_value", DataType::Integer),
                    ColumnDef::new("real_value", DataType::Real),
                ],
            ))
            .table(Table::new(
                "integers",
                vec![ColumnDef::new("integer_value", DataType::Integer)],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, Policy::default());
        let mut ctx = Context::new_with_seed(42);

        let arms =
            generate_compound_arms(&generator, &mut ctx, &[DataType::Integer, DataType::Real])
                .unwrap();

        for arm in arms {
            assert_eq!(arm.from.unwrap().source.to_string(), "mixed");
            assert_eq!(arm.columns[0].expr.to_string(), "integer_value");
            assert_eq!(arm.columns[1].expr.to_string(), "real_value");
        }
    }

    #[test]
    fn test_generate_simple_select() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let select = generate_simple_select(&generator, &mut ctx);
        assert!(select.is_ok());

        let select = select.unwrap();
        assert_eq!(select.columns.len(), 1);
        assert_eq!(select.limit, Some(1));
    }

    #[test]
    fn test_generate_group_by_clause() {
        let generator = test_generator();
        let table = generator.schema().tables[0].clone();
        let mut ctx = Context::new_with_seed(42);

        let clause = ctx
            .with_table_scope([(table, None)], |ctx| {
                generate_group_by_clause(&generator, ctx)
            })
            .unwrap();
        assert!(!clause.exprs.is_empty());
        assert!(clause.exprs.len() <= generator.policy().max_group_by_items);
    }

    #[test]
    fn test_generate_select_with_group_by() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            group_by_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(42);

        let select = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
        let sql = select.to_string();
        assert!(
            sql.contains("GROUP BY"),
            "SQL should contain GROUP BY: {sql}"
        );
    }

    #[test]
    fn test_generate_select_with_distinct() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            distinct_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(42);

        let select = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
        let sql = select.to_string();
        assert!(
            sql.contains("DISTINCT"),
            "SQL should contain DISTINCT: {sql}"
        );
    }

    #[test]
    fn test_expression_order_by() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            order_by_probability: 1.0,
            order_by_column_weight: 0,
            order_by_expr_weight: 100,
            group_by_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_expr_order_by = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                let sql = select.to_string();
                if sql.contains("ORDER BY") {
                    // Expression ORDER BY will contain operators or function calls,
                    // not just bare column names
                    let order_part = sql.split("ORDER BY").nth(1).unwrap_or("");
                    if order_part.contains('(')
                        || order_part.contains('+')
                        || order_part.contains('-')
                        || order_part.contains('*')
                        || order_part.contains("CASE")
                        || order_part.contains("CAST")
                    {
                        found_expr_order_by = true;
                        break;
                    }
                }
            }
        }
        assert!(
            found_expr_order_by,
            "Should generate expression-based ORDER BY items"
        );
    }

    #[test]
    fn test_nulls_ordering() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            order_by_probability: 1.0,
            group_by_probability: 0.0,
            nulls_order_weights: crate::policy::NullsOrderWeights {
                first: 50,
                last: 50,
                unspecified: 0,
            },
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_nulls = false;
        for seed in 0..30 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                let sql = select.to_string();
                if sql.contains("NULLS FIRST") || sql.contains("NULLS LAST") {
                    found_nulls = true;
                    break;
                }
            }
        }
        assert!(found_nulls, "Should generate NULLS FIRST or NULLS LAST");
    }

    #[test]
    fn test_rich_subquery_with_group_by() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            subquery_group_by_probability: 1.0,
            subquery_where_probability: 0.0,
            subquery_order_by_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_grouped = false;
        for seed in 0..30 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_simple_select(&generator, &mut ctx) {
                let sql = select.to_string();
                assert_eq!(select.columns.len(), 1, "Should have exactly 1 column");
                assert_eq!(select.limit, Some(1), "Should have LIMIT 1");
                if sql.contains("GROUP BY") {
                    found_grouped = true;
                    // Verify the output column contains an aggregate
                    let col_str = select.columns[0].expr.to_string();
                    assert!(
                        col_str.contains('('),
                        "Grouped subquery column should be aggregate: {col_str}"
                    );
                    break;
                }
            }
        }
        assert!(found_grouped, "Should generate subqueries with GROUP BY");
    }

    #[test]
    fn test_having_only_with_group_by() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            group_by_probability: 0.0,
            having_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(42);

        let select = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
        let sql = select.to_string();
        assert!(
            !sql.contains("HAVING"),
            "SQL should not contain HAVING without GROUP BY: {sql}"
        );
    }

    #[test]
    fn test_restrict_mixed_aggregates_default_on() {
        let config = crate::policy::SelectConfig::default();
        assert!(
            config.restrict_mixed_aggregates,
            "restrict_mixed_aggregates should be true by default"
        );
    }

    #[test]
    fn test_generate_select_with_join() {
        use crate::policy::JoinConfig;

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 2,
                ..Default::default()
            },
            group_by_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .table(Table::new(
                "orders",
                vec![
                    ColumnDef::new("order_id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                    ColumnDef::new("amount", DataType::Real),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_join = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                let sql = select.to_string();
                if sql.contains("JOIN") {
                    found_join = true;
                    break;
                }
            }
        }
        assert!(found_join, "Should generate at least one JOIN query");
    }

    #[test]
    fn parenthesized_groups_start_at_the_from_table() {
        use crate::policy::JoinConfig;

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 3,
                parenthesized_group_probability: 1.0,
                ..Default::default()
            },
            group_by_probability: 0.0,
            cte_probability: 0.0,
            compound_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .table(Table::new(
                "orders",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_aliased_group = false;
        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            let select =
                generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
            let group_count: usize = select
                .joins
                .iter()
                .map(|join| join.closed_groups.len())
                .sum();
            assert!(group_count >= 1);
            let sql = select.to_string();
            let from = format!(" FROM {}", "(".repeat(group_count));
            assert!(sql.contains(&from), "{sql}");
            found_aliased_group |= select
                .joins
                .iter()
                .any(|join| join.closed_groups.iter().any(Option::is_some));
        }
        assert!(found_aliased_group);
    }

    #[test]
    fn right_and_full_join_generation_covers_predicates_and_chains() {
        use crate::policy::{JoinConfig, JoinTypeWeights};

        let mut policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 3,
                join_type_weights: JoinTypeWeights {
                    inner: 0,
                    left: 0,
                    right: 1,
                    full: 1,
                    cross: 0,
                    comma: 0,
                },
                natural_join_probability: 0.0,
                join_constraint_probability: 1.0,
                using_probability: 0.0,
                equi_join_probability: 0.5,
                self_join_probability: 0.25,
                parenthesized_group_probability: 0.0,
            },
            ..Default::default()
        });
        policy.max_tables = 4;
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "a",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .table(Table::new(
                "b",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .table(Table::new(
                "c",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .build();
        let first_table = schema.tables[0].clone();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut saw_right = false;
        let mut saw_full = false;
        let mut saw_equality = false;
        let mut saw_non_equality = false;
        let mut saw_chain = false;
        let mut saw_later_left_table = false;
        let mut saw_repeated_table_alias = false;
        let mut saw_right_origin = false;
        let mut saw_full_origin = false;
        let mut saw_right_condition_coverage = false;
        let mut saw_full_condition_coverage = false;

        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            let joins = ctx
                .with_table_scope([(first_table.clone(), None)], |ctx| {
                    generate_join_clauses(&generator, ctx)
                })
                .unwrap();
            saw_chain |= joins.len() > 1;
            for join in &joins {
                saw_right |= join.join_type == JoinType::Right;
                saw_full |= join.join_type == JoinType::Full;
                saw_repeated_table_alias |= join.table == "a" && join.alias.is_some();
                let Some(JoinConstraint::On(Expr::BinaryOp(condition))) = &join.constraint else {
                    panic!("RIGHT and FULL joins must compare two columns: {join:?}");
                };
                saw_equality |= condition.op == BinOp::Eq;
                saw_non_equality |= condition.op != BinOp::Eq;
                let Expr::ColumnRef(left) = &condition.left else {
                    panic!("join left operand must be a column: {condition:?}");
                };
                let Expr::ColumnRef(right) = &condition.right else {
                    panic!("join right operand must be a column: {condition:?}");
                };
                assert_ne!(left.table, right.table, "join aliases must be distinct");
                saw_later_left_table |= left.table.as_deref() != Some("a");
            }
            let coverage = ctx.take_coverage();
            for (path, expression_counts) in &coverage.by_origin {
                saw_right_origin |= path.0.contains(&Origin::RightJoin);
                saw_full_origin |= path.0.contains(&Origin::FullJoin);
                saw_right_condition_coverage |=
                    path.0.contains(&Origin::RightJoin) && !expression_counts.is_empty();
                saw_full_condition_coverage |=
                    path.0.contains(&Origin::FullJoin) && !expression_counts.is_empty();
            }
        }

        assert!(saw_right, "generator did not create a right join");
        assert!(saw_full, "generator did not create a full join");
        assert!(
            saw_equality,
            "generator did not create an equality condition"
        );
        assert!(
            saw_non_equality,
            "generator did not create a non-equality condition"
        );
        assert!(saw_chain, "generator did not create a join chain");
        assert!(
            saw_later_left_table,
            "a chained join never used a prior joined table"
        );
        assert!(
            saw_repeated_table_alias,
            "a repeated table never received an alias"
        );
        assert!(saw_right_origin, "right join coverage was not recorded");
        assert!(saw_full_origin, "full join coverage was not recorded");
        assert!(
            saw_right_condition_coverage,
            "right join condition coverage was not recorded"
        );
        assert!(
            saw_full_condition_coverage,
            "full join condition coverage was not recorded"
        );
    }

    #[test]
    fn right_and_full_join_generation_covers_using_natural_and_no_constraint() {
        use crate::policy::{JoinConfig, JoinTypeWeights};

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 1,
                join_type_weights: JoinTypeWeights {
                    inner: 0,
                    left: 0,
                    right: 1,
                    full: 1,
                    cross: 0,
                    comma: 0,
                },
                natural_join_probability: 0.25,
                join_constraint_probability: 0.75,
                using_probability: 0.5,
                self_join_probability: 1.0,
                ..Default::default()
            },
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "a",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .build();
        let first_table = schema.tables[0].clone();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut saw_natural_right = false;
        let mut saw_natural_full = false;
        let mut saw_using = false;
        let mut saw_no_constraint = false;

        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            let joins = ctx
                .with_table_scope([(first_table.clone(), None)], |ctx| {
                    generate_join_clauses(&generator, ctx)
                })
                .unwrap();
            let join = &joins[0];
            saw_natural_right |= join.natural && join.join_type == JoinType::Right;
            saw_natural_full |= join.natural && join.join_type == JoinType::Full;
            saw_using |= matches!(&join.constraint, Some(JoinConstraint::Using(columns)) if columns == &["x"]);
            saw_no_constraint |= !join.natural && join.constraint.is_none();
            if join.natural {
                assert!(
                    join.constraint.is_none(),
                    "NATURAL JOIN cannot use ON or USING"
                );
            }
        }

        assert!(
            saw_natural_right,
            "generator did not create NATURAL RIGHT JOIN"
        );
        assert!(
            saw_natural_full,
            "generator did not create NATURAL FULL JOIN"
        );
        assert!(saw_using, "generator did not create a USING clause");
        assert!(
            saw_no_constraint,
            "generator did not create a join without a constraint"
        );
    }

    #[test]
    fn natural_join_does_not_need_a_shared_column_name() {
        use crate::policy::{JoinConfig, JoinTypeWeights};

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 1,
                join_type_weights: JoinTypeWeights {
                    inner: 1,
                    left: 0,
                    right: 0,
                    full: 0,
                    cross: 0,
                    comma: 0,
                },
                natural_join_probability: 1.0,
                self_join_probability: 0.0,
                ..Default::default()
            },
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "a",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .table(Table::new(
                "b",
                vec![ColumnDef::new("y", DataType::Integer)],
            ))
            .build();
        let first_table = schema.tables[0].clone();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        for seed in 0..20 {
            let mut ctx = Context::new_with_seed(seed);
            let joins = ctx
                .with_table_scope([(first_table.clone(), None)], |ctx| {
                    generate_join_clauses(&generator, ctx)
                })
                .unwrap();
            if joins[0].table == "b" {
                assert_eq!(joins[0].join_type, JoinType::Inner);
                assert!(joins[0].natural);
                assert!(joins[0].constraint.is_none());
                return;
            }
        }

        panic!("generator did not select the table with a different column name");
    }

    #[test]
    fn inner_join_before_right_join_does_not_use_an_ambiguous_column() {
        use crate::policy::{JoinConfig, JoinTypeWeights};

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 3,
                join_type_weights: JoinTypeWeights {
                    inner: 1,
                    left: 0,
                    right: 1,
                    full: 0,
                    cross: 0,
                    comma: 0,
                },
                natural_join_probability: 0.0,
                join_constraint_probability: 1.0,
                using_probability: 0.5,
                self_join_probability: 0.0,
                ..Default::default()
            },
            ..Default::default()
        });
        let table = |name: &str| Table::new(name, vec![ColumnDef::new("x", DataType::Integer)]);
        let schema = SchemaBuilder::new()
            .table(table("a"))
            .table(table("b"))
            .table(table("c"))
            .table(table("d"))
            .build();
        let first_table = schema.tables[0].clone();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let uses_x = |join: &JoinClause| matches!(&join.constraint, Some(JoinConstraint::Using(columns)) if columns == &["x"]);
        let mut saw_inner_join_on_before_right_join = false;
        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            let joins = ctx
                .with_table_scope([(first_table.clone(), None)], |ctx| {
                    generate_join_clauses(&generator, ctx)
                })
                .unwrap();
            let Some(right_join) = joins
                .iter()
                .position(|join| join.join_type == JoinType::Right)
            else {
                continue;
            };
            saw_inner_join_on_before_right_join |=
                joins[..right_join].iter().any(|join| !uses_x(join));
            assert!(
                joins
                    .iter()
                    .skip_while(|join| uses_x(join))
                    .all(|join| !uses_x(join)),
                "USING(x) after a join that did not merge x is ambiguous: {joins:?}"
            );
        }
        assert!(saw_inner_join_on_before_right_join);
    }

    #[test]
    fn right_and_full_natural_join_require_repeated_left_names_to_be_merged() {
        let table = |name: &str| Table::new(name, vec![ColumnDef::new("x", DataType::Integer)]);
        let mut ctx = Context::new_with_seed(1);
        let unmerged_join = JoinClause {
            join_type: JoinType::Inner,
            natural: false,
            table: "b".to_string(),
            alias: None,
            constraint: None,
            closed_groups: vec![],
        };
        let merged_join = JoinClause {
            constraint: Some(JoinConstraint::Using(vec!["x".to_string()])),
            ..unmerged_join.clone()
        };

        ctx.with_table_scope(
            [(table("a"), None), (table("b"), None), (table("c"), None)],
            |ctx| {
                assert!(natural_join_has_ambiguous_column(
                    ctx,
                    std::slice::from_ref(&unmerged_join)
                ));
                assert!(!natural_join_has_ambiguous_column(
                    ctx,
                    std::slice::from_ref(&merged_join)
                ));
            },
        );
    }

    #[test]
    fn using_clause_does_not_repeat_a_column_name() {
        let mut ctx = Context::new_with_seed(1);
        let left = Table::new("a", vec![ColumnDef::new("x", DataType::Integer)]);
        let right = Table::new(
            "b",
            vec![
                ColumnDef::new("x", DataType::Integer),
                ColumnDef::new("x", DataType::Integer),
            ],
        );

        let columns = ctx.with_table_scope([(left, None), (right, None)], |ctx| {
            generate_join_using_columns(ctx, &[], true, false)
        });

        assert_eq!(columns, ["x"]);
    }

    #[test]
    fn test_join_generates_qualified_columns() {
        use crate::policy::JoinConfig;

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 1,
                self_join_probability: 0.0,
                ..Default::default()
            },
            group_by_probability: 0.0,
            select_star_weight: 0,
            column_list_weight: 100,
            expression_list_weight: 0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "orders",
                vec![
                    ColumnDef::new("order_id", DataType::Integer).primary_key(),
                    ColumnDef::new("amount", DataType::Real),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_qualified = false;
        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                if !select.joins.is_empty() {
                    let sql = select.to_string();
                    // With multiple tables, column refs should be qualified (contain a dot)
                    // Check that the SELECT columns part contains qualified references
                    if let Some(select_part) = sql.strip_prefix("SELECT ") {
                        if let Some(cols_part) = select_part.split(" FROM ").next() {
                            if cols_part.contains('.') {
                                found_qualified = true;
                                break;
                            }
                        }
                    }
                }
            }
        }
        assert!(
            found_qualified,
            "JOIN queries should produce qualified column references"
        );
    }

    #[test]
    fn test_self_join_uses_aliases() {
        use crate::policy::JoinConfig;

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 1,
                self_join_probability: 1.0,
                ..Default::default()
            },
            group_by_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_self_join = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                if !select.joins.is_empty() {
                    let sql = select.to_string();
                    // Self-join should have aliases (AS tN)
                    if sql.contains("JOIN users AS ") {
                        found_self_join = true;
                        // The joined table must have an alias
                        assert!(
                            select.joins[0].alias.is_some(),
                            "Self-join must have alias: {sql}"
                        );
                        break;
                    }
                }
            }
        }
        assert!(found_self_join, "Should generate self-join with aliases");
    }

    #[test]
    fn test_no_mixed_aggregates_in_non_grouped_select() {
        // Force expression-list strategy, disable GROUP BY
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            select_star_weight: 0,
            column_list_weight: 0,
            expression_list_weight: 100,
            group_by_probability: 0.0,
            restrict_mixed_aggregates: true,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("a", DataType::Integer).primary_key(),
                    ColumnDef::new("b", DataType::Text),
                    ColumnDef::new("c", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                if select.group_by.is_some() {
                    continue; // skip grouped (shouldn't happen with prob 0.0)
                }
                let has_agg = select.columns.iter().any(|c| c.expr.contains_aggregate());
                let has_non_agg = select.columns.iter().any(|c| !c.expr.contains_aggregate());
                assert!(
                    !(has_agg && has_non_agg),
                    "seed {seed}: non-grouped SELECT mixes aggregates and non-aggregates: {select}"
                );
            }
        }
    }

    #[test]
    fn test_require_order_by_with_limit_policy() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            limit_probability: 1.0,
            order_by_probability: 0.0,
            require_order_by_with_limit: true,
            compound_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            let select =
                generate_select_impl(&generator, &mut ctx, SelectMode::Full, None).unwrap();
            assert!(select.limit.is_some(), "Expected LIMIT to be present");
            assert!(
                !select.order_by.is_empty(),
                "Expected ORDER BY when LIMIT is present with require_order_by_with_limit=true"
            );
        }
    }

    #[test]
    fn test_generate_select_with_cte() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            cte_probability: 1.0,
            group_by_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                let sql = select.to_string();
                if sql.contains("WITH") && sql.contains("AS") {
                    found_cte = true;
                    break;
                }
            }
        }
        assert!(found_cte, "Should generate SELECT with CTE");
    }

    #[test]
    fn test_cte_does_not_recurse() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            cte_probability: 1.0,
            group_by_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                if let Some(with) = &select.with_clause {
                    for cte in &with.ctes {
                        // Inner CTE query should NOT have its own WITH clause
                        assert!(
                            cte.query.with_clause.is_none(),
                            "CTE inner query should not have a WITH clause (no recursion)"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_scalar_subquery_no_cte() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            cte_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        // Scalar mode should never get CTEs
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Scalar, None)
            {
                assert!(
                    select.with_clause.is_none(),
                    "Scalar subquery should not have CTE"
                );
            }
        }
    }

    #[test]
    fn scalar_aggregate_subquery_can_reference_an_outer_column() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            subquery_where_probability: 0.0,
            subquery_correlation_probability: 1.0,
            subquery_aggregate_probability: 1.0,
            subquery_group_by_probability: 0.0,
            subquery_order_by_probability: 0.0,
            ..Default::default()
        });
        let outer = Table::new("outer_rows", vec![ColumnDef::new("key", DataType::Integer)]);
        let schema = SchemaBuilder::new()
            .table(outer.clone())
            .table(Table::new(
                "inner_rows",
                vec![
                    ColumnDef::new("key", DataType::Integer),
                    ColumnDef::new("amount", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);
        let mut ctx = Context::new_with_seed(7);
        let select = ctx
            .with_table_scope([(outer, Some("outer".to_string()))], |ctx| {
                generate_select_impl(&generator, ctx, SelectMode::Scalar, None)
            })
            .unwrap();
        let sql = select.to_string();

        assert!(
            select.limit.is_none(),
            "one aggregate row needs no LIMIT: {sql}"
        );
        assert!(
            select.columns[0].expr.contains_aggregate(),
            "expected an aggregate result: {sql}"
        );
        assert!(sql.contains("outer.key"), "expected outer reference: {sql}");
        assert!(ctx.take_generated_correlated_subquery());
    }

    #[test]
    fn semi_join_subqueries_can_reference_an_outer_column() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            subquery_where_probability: 0.0,
            subquery_correlation_probability: 1.0,
            ..Default::default()
        });
        let outer = Table::new("outer_rows", vec![ColumnDef::new("key", DataType::Integer)]);
        let schema = SchemaBuilder::new()
            .table(outer.clone())
            .table(Table::new(
                "inner_rows",
                vec![
                    ColumnDef::new("key", DataType::Integer),
                    ColumnDef::new("amount", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        for mode in [SelectMode::Exists, SelectMode::In] {
            let mut ctx = Context::new_with_seed(7);
            let select = ctx
                .with_table_scope([(outer.clone(), Some("outer".to_string()))], |ctx| {
                    generate_select_impl(&generator, ctx, mode, None)
                })
                .unwrap();
            let sql = select.to_string();

            assert_eq!(select.columns.len(), 1, "expected one result: {sql}");
            assert!(select.limit.is_none(), "expected no LIMIT: {sql}");
            assert!(select.group_by.is_none(), "expected no GROUP BY: {sql}");
            assert!(select.order_by.is_empty(), "expected no ORDER BY: {sql}");
            assert!(!select.distinct, "expected no DISTINCT: {sql}");
            assert!(sql.contains("outer.key"), "expected outer reference: {sql}");
            assert!(ctx.take_generated_correlated_subquery());
        }
    }

    #[test]
    fn supported_correlation_keys_vary_count_and_operand_order() {
        let outer = Table::new(
            "outer_rows",
            vec![
                ColumnDef::new("key1", DataType::Integer),
                ColumnDef::new("key2", DataType::Integer),
            ],
        );
        let inner = Table::new(
            "inner_rows",
            vec![
                ColumnDef::new("key1", DataType::Integer),
                ColumnDef::new("key2", DataType::Integer),
            ],
        );
        let mut saw_two_keys = false;
        let mut saw_outer_column_on_left = false;
        let mut saw_inner_column_on_left = false;

        for seed in 0..100 {
            let mut ctx = Context::new_with_seed(seed);
            let predicate =
                ctx.with_table_scope([(outer.clone(), Some("outer".to_string()))], |ctx| {
                    ctx.with_table_scope(
                        [(inner.clone(), Some("inner".to_string()))],
                        generate_supported_correlation_predicate,
                    )
                });
            let sql = predicate
                .expect("matching key types should correlate")
                .to_string();
            saw_two_keys |= sql.matches(" = ").count() == 2;
            for equality in sql.split(" AND ") {
                saw_outer_column_on_left |= equality.starts_with("outer.");
                saw_inner_column_on_left |= equality.starts_with("inner.");
            }
        }

        assert!(saw_two_keys, "expected at least one composite correlation");
        assert!(
            saw_outer_column_on_left && saw_inner_column_on_left,
            "expected both equality operand orders"
        );
    }

    #[test]
    fn test_cte_can_be_used_as_from_source() {
        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            cte_probability: 1.0,
            group_by_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte_from = false;
        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                if select.with_clause.is_some() {
                    if let Some(from) = &select.from {
                        if from.source.to_string().starts_with("cte_") {
                            found_cte_from = true;
                            break;
                        }
                    }
                }
            }
        }
        assert!(found_cte_from, "CTE table should be usable as FROM source");
    }

    #[test]
    fn test_cte_can_be_join_target() {
        use crate::policy::JoinConfig;

        let policy = Policy::default().with_select_config(crate::policy::SelectConfig {
            cte_probability: 1.0,
            group_by_probability: 0.0,
            join_config: JoinConfig {
                join_probability: 1.0,
                max_joins: 2,
                ..Default::default()
            },
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte_join = false;
        for seed in 0..200 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(select) = generate_select_impl(&generator, &mut ctx, SelectMode::Full, None) {
                if select.with_clause.is_some() {
                    let sql = select.to_string();
                    if sql.contains("JOIN cte_") {
                        found_cte_join = true;
                        break;
                    }
                }
            }
        }
        assert!(found_cte_join, "CTE table should be usable as JOIN target");
    }
}
