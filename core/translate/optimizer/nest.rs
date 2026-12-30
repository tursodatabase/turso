//! Moves joined tables of a SELECT into a derived table.
//!
//! The loop code of a SELECT joins one table at each step. A plan that joins
//! the result of a join of some tables (a bushy join) runs as a nested plan:
//! the tables become one derived table of the statement, as when the
//! statement has a parenthesized join. [nest_tables] makes this change:
//!
//! ```sql
//! -- Before
//! SELECT a.x, c.y FROM a, b, c
//! WHERE a.id = b.a_id AND b.id = c.b_id AND c.z = 5;
//!
//! -- After the tables b and c move into a derived table
//! SELECT a.x, n.c1
//! FROM a, (SELECT b.a_id AS c0, c.y AS c1 FROM b, c WHERE b.id = c.b_id AND c.z = 5) AS n
//! WHERE a.id = n.c0;
//! ```
//!
//! The derived table has one column for each column of the moved tables that
//! the statement reads outside the derived table. A condition that reads only
//! the moved tables moves with them. The two statements give the same rows,
//! because each moved table has an inner join with the other tables.
//!
//! The optimizer adds the equalities that the conditions of a statement
//! imply, such as `b.a_id = c.a_id` for `b.a_id = a.id AND c.a_id = a.id`
//! (`add_implied_column_equalities`). Such an equality is often the only
//! condition between two moved tables. It moves with them and becomes a
//! condition that the nested plan verifies, because the conditions that
//! imply it stay outside.

use smallvec::SmallVec;

use crate::{
    ast::{Expr, TableInternalId},
    schema::Table,
    translate::{
        emitter::Resolver,
        expr::{expr_references_any_subquery, walk_expr, walk_expr_mut, WalkControl},
        plan::{
            plan_has_outer_scope_dependency, Distinctness, JoinInfo, JoinOrder, JoinOrigin,
            JoinType, JoinedTable, NameSource, NonFromClauseSubquery, QueryDestination,
            ResultSetColumn, SelectPlan, TableReferences, WhereTerm, WhereTermOrigin,
        },
        planner::TableMask,
    },
    turso_assert, Result,
};

use super::{constraints::implied_column_equalities, default_join_order};

/// The ids of the tables that move. Most nested plans have few tables.
type TableIds = SmallVec<[TableInternalId; 4]>;

/// Whether [nest_tables] can move the joined tables at the positions `tables`
/// of `plan` into a derived table: the statement can have nested plans
/// ([can_have_nested_plans]), each table is one of the [nestable_tables], and
/// one table or more stays outside.
pub(super) fn can_nest_tables(plan: &SelectPlan, tables: &[usize], resolver: &Resolver) -> bool {
    if tables.is_empty()
        || tables.len() >= plan.joined_tables().len()
        || !can_have_nested_plans(plan)
    {
        return false;
    }
    nestable_tables(
        &plan.table_references,
        &plan.where_clause,
        &plan.non_from_clause_subqueries,
        resolver,
    )
    .is_ok_and(|nestable| tables.iter().all(|&table| nestable.get(table)))
}

/// Whether [nest_tables] can work on `plan`. A window keeps a second copy
/// of its expressions, and the read of a simple aggregate has its own plan.
pub(super) fn can_have_nested_plans(plan: &SelectPlan) -> bool {
    plan.window.is_none() && plan.simple_aggregate.is_none()
}

/// The joined tables that [nest_tables] can move into a derived table, for a
/// statement with these tables, `WHERE` terms and subqueries.
///
/// The conditions keep the change simple. Each of them refuses a table for
/// which the change needs more work, and not a table for which the derived
/// table gives other rows:
///
/// - The table is a B-tree table with an inner join, without `USING` columns
///   and without a fixed place in the join order.
/// - No join of the statement keeps unmatched rows of its right table.
/// - No correlated subquery and no correlated table of the statement can
///   read a moved table.
/// - No condition of an outer join or of an anti join reads the table.
/// - No consumed condition reads the table, except an equality that the
///   other conditions imply: the part of the plan that verifies a consumed
///   condition can be a part that the change removes.
pub(super) fn nestable_tables(
    table_references: &TableReferences,
    where_clause: &[WhereTerm],
    subqueries: &[NonFromClauseSubquery],
    resolver: &Resolver,
) -> Result<TableMask> {
    let mut nestable = TableMask::default();
    let joined_tables = table_references.joined_tables();
    let reads_an_outer_table = |table: &JoinedTable| match &table.table {
        Table::FromClauseSubquery(subquery) => plan_has_outer_scope_dependency(&subquery.plan),
        _ => table.join_info.as_ref().is_some_and(|join| join.lateral),
    };
    if table_references.has_right_or_full_join()
        || subqueries.iter().any(|subquery| subquery.correlated)
        || joined_tables.iter().any(reads_an_outer_table)
    {
        return Ok(nestable);
    }
    let implied = implied_equalities(table_references, where_clause, resolver)?;
    for (position, table) in joined_tables.iter().enumerate() {
        let is_plain_inner_table = matches!(table.table, Table::BTree(_))
            && table.row_filter.is_none()
            && table.join_info.as_ref().is_none_or(|join| {
                join.join_type == JoinType::Inner
                    && join.using.is_empty()
                    && !join.lateral
                    && !join.no_reorder
            });
        if !is_plain_inner_table {
            continue;
        }
        let id = [table.internal_id];
        let has_a_term_that_keeps_its_place = where_clause.iter().any(|term| {
            let keeps_its_place = (term.consumed && !is_implied(&implied, term))
                || matches!(
                    term.origin,
                    WhereTermOrigin::TableFunction(_)
                        | WhereTermOrigin::Join(JoinOrigin::Outer(_) | JoinOrigin::Anti(_))
                );
            keeps_its_place && reads_one_of(&term.expr, &id)
        });
        if !has_a_term_that_keeps_its_place {
            nestable.set(position)?;
        }
    }
    Ok(nestable)
}

/// Move the joined tables at the positions `tables` of `plan` into a derived
/// table with the id `derived_table_id`. The derived table joins the tables
/// in the order of `tables`. Return the position of the derived table in the
/// joined tables of `plan`.
///
/// `plan` is a statement before its table reads are chosen: each table has
/// its default read.
#[turso_macros::spec(requires: can_nest_tables(plan, tables, resolver))]
pub(super) fn nest_tables(
    plan: &mut SelectPlan,
    tables: &[usize],
    derived_table_id: TableInternalId,
    resolver: &Resolver,
) -> Result<usize> {
    turso_assert!(
        can_nest_tables(plan, tables, resolver),
        "the tables cannot move into a derived table"
    );
    let ids = table_ids(plan, tables);

    // A condition moves when it reads only moved tables. A condition with a
    // subquery stays: the subquery belongs to the statement.
    let implied = implied_equalities(&plan.table_references, &plan.where_clause, resolver)?;
    let mut nested_where = Vec::new();
    let mut outer_where = Vec::with_capacity(plan.where_clause.len());
    for mut term in std::mem::take(&mut plan.where_clause) {
        let term_is_implied = term.consumed && is_implied(&implied, &term);
        if reads_only(&term.expr, &ids) && !expr_references_any_subquery(&term.expr) {
            // The conditions that imply the equality stay outside, so the
            // nested plan must verify it.
            term.consumed = false;
            nested_where.push(term);
        } else if !term_is_implied {
            outer_where.push(term);
        }
        // An implied equality that stays outside is dropped: the search of
        // the changed statement adds the equalities that its conditions
        // imply.
    }
    plan.where_clause = outer_where;

    // Each column of a moved table that the statement still reads becomes a
    // column of the derived table.
    let mut columns: Vec<Expr> = Vec::new();
    let mut read_derived_column = |expr: &mut Expr| -> Result<WalkControl> {
        let moved = match expr {
            Expr::Column { table, .. } | Expr::RowId { table, .. } => ids.contains(table),
            _ => false,
        };
        if !moved {
            return Ok(WalkControl::Continue);
        }
        let column = columns
            .iter()
            .position(|column| column == expr)
            .unwrap_or_else(|| {
                columns.push(expr.clone());
                columns.len() - 1
            });
        *expr = Expr::Column {
            database: None,
            table: derived_table_id,
            column,
            is_rowid_alias: false,
        };
        Ok(WalkControl::SkipChildren)
    };
    for_each_expr_mut(plan, &mut read_derived_column)?;

    // An ON condition of a moved table that stays outside is now a condition
    // of the join of the derived table.
    for term in &mut plan.where_clause {
        if let WhereTermOrigin::Join(JoinOrigin::Inner(table)) = &mut term.origin {
            if ids.contains(table) {
                *table = derived_table_id;
            }
        }
    }

    // Take the moved tables out of the statement, in the order of `tables`.
    let mut positions: SmallVec<[usize; 4]> = SmallVec::from_slice(tables);
    positions.sort_unstable();
    let position = positions[0];
    let joined_tables = plan.table_references.joined_tables_mut();
    let mut moved: Vec<(usize, JoinedTable)> = positions
        .iter()
        .rev()
        .map(|&table| (table, joined_tables.remove(table)))
        .collect();
    let mut nested_tables = Vec::with_capacity(tables.len());
    for (place, &table) in tables.iter().enumerate() {
        let index = moved
            .iter()
            .position(|(position, _)| *position == table)
            .expect("each position of `tables` has a moved table");
        let (_, mut joined_table) = moved.swap_remove(index);
        joined_table.join_info = (place > 0).then(inner_join);
        nested_tables.push(joined_table);
    }

    let nested_plan = SelectPlan {
        join_order: JoinOrder::new(),
        table_references: TableReferences::new(nested_tables, vec![]),
        result_columns: columns
            .into_iter()
            .enumerate()
            .map(|(index, expr)| ResultSetColumn {
                expr,
                alias: Some(compact_str::format_compact!("c{index}")),
                implicit_column_name: None,
                written_name: None,
                contains_aggregates: false,
                value_type: None,
                name_source: NameSource::Expression,
            })
            .collect(),
        where_clause: nested_where,
        group_by: None,
        order_by: vec![],
        aggregates: vec![],
        limit: None,
        offset: None,
        contains_constant_false_condition: false,
        query_destination: QueryDestination::placeholder_for_subquery(),
        distinctness: Distinctness::NonDistinct,
        values: vec![],
        window: None,
        non_from_clause_subqueries: vec![],
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        simple_aggregate: None,
        codegen_error: None,
        bound_clauses: None,
    };

    let mut derived_table = JoinedTable::new_subquery(
        format!("(join-{position})"),
        nested_plan,
        (position > 0).then(inner_join),
        derived_table_id,
        resolver,
    )?;
    for column in 0..derived_table.columns().len() {
        derived_table.mark_column_used(column);
    }
    let joined_tables = plan.table_references.joined_tables_mut();
    joined_tables.insert(position, derived_table);
    // The table that is now the first one has no join with a table before it.
    if position == 0 {
        if let Some(next) = joined_tables.get_mut(1) {
            next.join_info.get_or_insert_with(inner_join);
        }
    } else {
        joined_tables[0].join_info = None;
    }
    plan.join_order = default_join_order(&plan.table_references);
    Ok(position)
}

/// The equalities that the conditions of `where_clause` imply. The search
/// of the table reads added them to `where_clause` as consumed conditions.
fn implied_equalities(
    table_references: &TableReferences,
    where_clause: &[WhereTerm],
    resolver: &Resolver,
) -> Result<Vec<WhereTerm>> {
    if !where_clause.iter().any(|term| term.consumed) {
        return Ok(Vec::new());
    }
    implied_column_equalities(
        where_clause.iter().filter(|term| !term.consumed),
        table_references,
        resolver,
    )
}

/// Whether the consumed condition `term` is one of the `implied` equalities.
fn is_implied(implied: &[WhereTerm], term: &WhereTerm) -> bool {
    implied.iter().any(|implied| implied.expr == term.expr)
}

/// The join of a table that has no `ON` condition of its own.
fn inner_join() -> JoinInfo {
    JoinInfo {
        join_type: JoinType::Inner,
        using: vec![],
        no_reorder: false,
        lateral: false,
    }
}

/// The ids of the joined tables at the positions `tables` of `plan`.
fn table_ids(plan: &SelectPlan, tables: &[usize]) -> TableIds {
    tables
        .iter()
        .map(|&table| plan.joined_tables()[table].internal_id)
        .collect()
}

/// Whether `expr` reads a table of `ids`.
fn reads_one_of(expr: &Expr, ids: &[TableInternalId]) -> bool {
    let mut reads = false;
    let _ = walk_expr(expr, &mut |expr: &Expr| -> Result<WalkControl> {
        if let Expr::Column { table, .. } | Expr::RowId { table, .. } = expr {
            reads |= ids.contains(table);
        }
        Ok(WalkControl::Continue)
    });
    reads
}

/// Whether `expr` reads a table, and each table that it reads is in `ids`.
fn reads_only(expr: &Expr, ids: &[TableInternalId]) -> bool {
    let mut reads = false;
    let mut reads_another = false;
    let _ = walk_expr(expr, &mut |expr: &Expr| -> Result<WalkControl> {
        if let Expr::Column { table, .. } | Expr::RowId { table, .. } = expr {
            if ids.contains(table) {
                reads = true;
            } else {
                reads_another = true;
            }
        }
        Ok(WalkControl::Continue)
    });
    reads && !reads_another
}

/// Call `f` for each expression of `plan` and for each expression in it. A
/// plan without a window has each of its expressions one time in these lists.
fn for_each_expr_mut(
    plan: &mut SelectPlan,
    f: &mut impl FnMut(&mut Expr) -> Result<WalkControl>,
) -> Result<()> {
    for column in &mut plan.result_columns {
        walk_expr_mut(&mut column.expr, f)?;
    }
    for term in &mut plan.where_clause {
        walk_expr_mut(&mut term.expr, f)?;
    }
    if let Some(group_by) = &mut plan.group_by {
        for expr in &mut group_by.exprs {
            walk_expr_mut(expr, f)?;
        }
        for expr in group_by.having.iter_mut().flatten() {
            walk_expr_mut(expr, f)?;
        }
        for expr in &mut group_by.exprs_saved_for_output {
            walk_expr_mut(expr, f)?;
        }
    }
    for (expr, _, _) in &mut plan.order_by {
        walk_expr_mut(expr, f)?;
    }
    for aggregate in &mut plan.aggregates {
        walk_expr_mut(&mut aggregate.original_expr, f)?;
        for arg in &mut aggregate.args {
            walk_expr_mut(arg, f)?;
        }
        if let Some(filter) = &mut aggregate.filter_expr {
            walk_expr_mut(filter, f)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::Operator;
    use crate::schema::Type;
    use crate::translate::optimizer::constraints::add_implied_column_equalities;
    use crate::translate::optimizer::join::tests::{
        _create_binary_expr, _create_btree_table, _create_column_expr, _create_column_list,
        _create_numeric_literal, _create_table_reference,
    };
    use crate::translate::plan::Operation;
    use crate::vdbe::builder::TableRefIdCounter;

    /// A plan of the tables `a`, `b` and `c`, each with the columns `x` and
    /// `y`, with the conditions `a.x = b.x`, `b.y = c.y` and `c.x = 5`, which
    /// selects `a.y` and `c.x`.
    fn plan_of_three_tables(table_ids: &mut TableRefIdCounter) -> SelectPlan {
        let tables = ["a", "b", "c"]
            .into_iter()
            .enumerate()
            .map(|(index, name)| {
                let table =
                    _create_btree_table(name, _create_column_list(&["x", "y"], Type::Integer));
                _create_table_reference(table, (index > 0).then(inner_join), table_ids.next())
            })
            .collect::<Vec<_>>();
        let ids = tables
            .iter()
            .map(|table| table.internal_id)
            .collect::<Vec<_>>();
        let column = |table: usize, column: usize| _create_column_expr(ids[table], column, false);
        let result_column = |expr: Expr| ResultSetColumn {
            expr,
            alias: None,
            implicit_column_name: None,
            written_name: None,
            contains_aggregates: false,
            value_type: None,
            name_source: NameSource::Expression,
        };
        let table_references = TableReferences::new(tables, vec![]);
        SelectPlan {
            join_order: default_join_order(&table_references),
            table_references,
            result_columns: vec![result_column(column(0, 1)), result_column(column(2, 0))],
            where_clause: vec![
                _create_binary_expr(column(0, 0), Operator::Equals, column(1, 0)),
                _create_binary_expr(column(1, 1), Operator::Equals, column(2, 1)),
                _create_binary_expr(column(2, 0), Operator::Equals, _create_numeric_literal("5")),
            ],
            group_by: None,
            order_by: vec![],
            aggregates: vec![],
            limit: None,
            offset: None,
            contains_constant_false_condition: false,
            query_destination: QueryDestination::placeholder_for_subquery(),
            distinctness: Distinctness::NonDistinct,
            values: vec![],
            window: None,
            non_from_clause_subqueries: vec![],
            input_cardinality_hint: None,
            estimated_output_rows: None,
            estimated_cost: None,
            simple_aggregate: None,
            codegen_error: None,
            bound_clauses: None,
        }
    }

    fn nested_plan(table: &JoinedTable) -> &SelectPlan {
        let Table::FromClauseSubquery(subquery) = &table.table else {
            panic!("the table is not a derived table");
        };
        let crate::translate::plan::Plan::Select(plan) = subquery.plan.as_ref() else {
            panic!("the derived table has no SELECT plan");
        };
        plan
    }

    #[test]
    fn moved_tables_become_one_derived_table_with_their_conditions() -> Result<()> {
        let mut table_ids = TableRefIdCounter::new();
        let mut plan = plan_of_three_tables(&mut table_ids);
        let ids = table_ids_of(&plan);
        let derived_table_id = table_ids.next();
        assert!(can_nest_tables(
            &plan,
            &[1, 2],
            &Resolver::empty_for_tests()
        ));

        let position = nest_tables(
            &mut plan,
            &[1, 2],
            derived_table_id,
            &Resolver::empty_for_tests(),
        )?;

        assert_eq!(position, 1);
        let tables = plan.joined_tables();
        assert_eq!(table_ids_of(&plan), [ids[0], derived_table_id]);
        assert!(tables[0].join_info.is_none());
        assert!(tables[1].join_info.is_some());
        assert!(matches!(tables[1].op, Operation::Scan(_)));

        // The conditions `b.y = c.y` and `c.x = 5` read only moved tables.
        let nested = nested_plan(&tables[1]);
        assert_eq!(table_ids_of(nested), [ids[1], ids[2]]);
        assert_eq!(nested.where_clause.len(), 2);
        assert!(nested.joined_tables()[0].join_info.is_none());
        assert!(nested.joined_tables()[1].join_info.is_some());

        // The derived table gives `c.x` and `b.x`: the columns of the moved
        // tables that the statement reads outside the derived table, in the
        // order in which the statement reads them. `a.x = b.x` stays, and
        // reads `b.x` from the derived table.
        let derived_column = |column| _create_column_expr(derived_table_id, column, false);
        assert_eq!(plan.where_clause.len(), 1);
        assert_eq!(
            plan.where_clause[0].expr,
            _create_binary_expr(
                _create_column_expr(ids[0], 0, false),
                Operator::Equals,
                derived_column(1)
            )
            .expr
        );
        assert_eq!(
            nested
                .result_columns
                .iter()
                .map(|column| column.expr.clone())
                .collect::<Vec<_>>(),
            [
                _create_column_expr(ids[2], 0, false),
                _create_column_expr(ids[1], 0, false)
            ]
        );
        assert_eq!(plan.result_columns[1].expr, derived_column(0));
        assert_eq!(tables[1].columns().len(), 2);
        Ok(())
    }

    #[test]
    fn implied_equality_becomes_a_condition_of_the_nested_plan() -> Result<()> {
        let mut table_ids = TableRefIdCounter::new();
        let mut plan = plan_of_three_tables(&mut table_ids);
        let ids = table_ids_of(&plan);
        let column = |table: usize, column: usize| _create_column_expr(ids[table], column, false);
        // `b.x = a.x AND c.x = a.x` implies `b.x = c.x`, which is the only
        // condition between `b` and `c`.
        plan.where_clause = vec![
            _create_binary_expr(column(1, 0), Operator::Equals, column(0, 0)),
            _create_binary_expr(column(2, 0), Operator::Equals, column(0, 0)),
        ];
        let resolver = Resolver::empty_for_tests();
        add_implied_column_equalities(&mut plan.where_clause, &plan.table_references, &resolver)?;
        assert_eq!(plan.where_clause.len(), 3);
        assert!(plan.where_clause[2].consumed);
        assert!(can_nest_tables(&plan, &[1, 2], &resolver));

        // A consumed condition that no other condition implies keeps the
        // tables that it reads at their places.
        let mut other_plan = plan.clone();
        other_plan.where_clause[2].expr =
            _create_binary_expr(column(1, 1), Operator::Equals, column(2, 1)).expr;
        assert!(!can_nest_tables(&other_plan, &[1, 2], &resolver));

        let derived_table_id = table_ids.next();
        nest_tables(&mut plan, &[1, 2], derived_table_id, &resolver)?;

        // The nested plan verifies the equality, and the statement has only
        // the conditions that are not consumed.
        let nested = nested_plan(&plan.joined_tables()[1]);
        assert_eq!(nested.where_clause.len(), 1);
        assert!(!nested.where_clause[0].consumed);
        assert_eq!(
            nested.where_clause[0].expr,
            _create_binary_expr(column(1, 0), Operator::Equals, column(2, 0)).expr
        );
        assert_eq!(plan.where_clause.len(), 2);
        assert!(plan.where_clause.iter().all(|term| !term.consumed));
        Ok(())
    }

    #[test]
    fn derived_table_takes_the_place_of_the_first_moved_table() -> Result<()> {
        let mut table_ids = TableRefIdCounter::new();
        let mut plan = plan_of_three_tables(&mut table_ids);
        let ids = table_ids_of(&plan);
        let derived_table_id = table_ids.next();

        // The derived table joins `b` before `a`.
        let position = nest_tables(
            &mut plan,
            &[1, 0],
            derived_table_id,
            &Resolver::empty_for_tests(),
        )?;

        assert_eq!(position, 0);
        assert_eq!(table_ids_of(&plan), [derived_table_id, ids[2]]);
        assert!(plan.joined_tables()[0].join_info.is_none());
        assert!(plan.joined_tables()[1].join_info.is_some());
        let nested = nested_plan(&plan.joined_tables()[0]);
        assert_eq!(table_ids_of(nested), [ids[1], ids[0]]);
        assert!(nested.joined_tables()[0].join_info.is_none());
        assert!(nested.joined_tables()[1].join_info.is_some());
        Ok(())
    }

    #[test]
    fn tables_of_an_outer_join_cannot_move() {
        let mut table_ids = TableRefIdCounter::new();
        let mut plan = plan_of_three_tables(&mut table_ids);
        assert!(!can_nest_tables(&plan, &[], &Resolver::empty_for_tests()));
        assert!(!can_nest_tables(
            &plan,
            &[0, 1, 2],
            &Resolver::empty_for_tests()
        ));

        let outer_table = plan.joined_tables()[2].internal_id;
        plan.where_clause[1].origin = WhereTermOrigin::Join(JoinOrigin::Outer(outer_table));
        // The condition of the outer join reads `b`.
        assert!(!can_nest_tables(
            &plan,
            &[0, 1],
            &Resolver::empty_for_tests()
        ));

        plan.table_references.joined_tables_mut()[2]
            .join_info
            .as_mut()
            .unwrap()
            .join_type = JoinType::LeftOuter;
        assert!(!can_nest_tables(
            &plan,
            &[1, 2],
            &Resolver::empty_for_tests()
        ));
    }

    fn table_ids_of(plan: &SelectPlan) -> Vec<TableInternalId> {
        plan.joined_tables()
            .iter()
            .map(|table| table.internal_id)
            .collect()
    }
}
