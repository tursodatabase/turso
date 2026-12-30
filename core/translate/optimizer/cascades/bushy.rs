//! The stage of the search that looks for a bushy plan.
//!
//! The search of the memo gives the best left-deep plan: the right input of
//! each join is a table. In a bushy plan, the right input of a join can be a
//! join. Such a plan can cost less when the tables of the right input have
//! conditions that keep few rows: the statement joins them one time, and
//! does not search them for each row of the tables before them.
//!
//! This stage keeps the order of the tables of the best left-deep plan as
//! the order of the elements of its plans, and looks for the best plan in
//! which some parts of that order are nested plans. "Adaptive Optimization
//! of Very Large Join Queries" (Neumann and Radke, SIGMOD 2018), section
//! 4.2, has this idea: with a fixed order of the tables, each input of a
//! join is a part of the order, so a table of plans for the parts of the
//! order gives the best plan, and the work does not grow with the number of
//! join orders. The paper gets its order from the IKKBZ algorithm. The use
//! of the order of the best left-deep plan is from this implementation.
//!
//! The paper also keeps the order inside each part, because each of its
//! joins is a hash join. A plan of Turso searches an index for most joins,
//! so the order inside a nested plan decides its cost. Thus a nested plan
//! here is the best plan of the memo for the tables of the part: the stage
//! asks the search of the memo for the group of these tables
//! (`Search::best_plan_of_tables`). This difference from the paper is from
//! this implementation.
//!
//! In the terms of the memo, a nested plan is the plan of a group, and the
//! join of a group with a nested plan is a join whose right input is a
//! group of two tables or more. The best plan of the first tables of the
//! order depends on its last element, as for the last table of a left-deep
//! plan: a table can be the build table of a hash join, and a nested plan
//! cannot. The stage does not use tasks for these joins. The first tables
//! of the order have a fixed list of inputs, so the stage fills its table
//! from the short lists of first tables to the long lists.
//!
//! The stage only proposes a plan. The loop code of a statement joins one
//! table at each step, so the optimizer moves the tables of each nested
//! plan into a derived table, plans that form of the statement, and keeps
//! it if it costs less (see `nest_tables`).

use smallvec::SmallVec;

use crate::translate::optimizer::{
    cost::Cost,
    join::{join_lhs_and_nested, join_lhs_and_rhs, ready_where_work, JoinN, JoinSearch, JoinStep},
};
use crate::translate::plan::JoinOrderMember;
use crate::translate::planner::TableMask;
use crate::Result;

use super::search::Search;

/// One element of a plan with nested plans: a table, or the tables of a
/// nested plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::translate::optimizer) enum PlanElement {
    Table(usize),
    Nested(SmallVec<[usize; 4]>),
}

/// A plan that [bushy_plan] proposes.
#[derive(Debug, Clone)]
pub(in crate::translate::optimizer) struct NestedJoinPlan {
    /// The estimate of the stage for the cost of the plan.
    pub(in crate::translate::optimizer) cost: Cost,
    /// The elements of the plan in the order of the join. One element or
    /// more is a nested plan.
    pub(in crate::translate::optimizer) elements: Vec<PlanElement>,
    /// The estimate of the rows of the join after each element.
    pub(in crate::translate::optimizer) rows: Vec<f64>,
}

/// How the best plan of the first tables of the order joins its last
/// element.
#[derive(Clone, Copy)]
enum LastJoin {
    /// The plan has one table.
    FirstTable,
    /// The last table joins the plan of the tables before it. The flag tells
    /// if that plan ends with a nested plan.
    Table { left_ends_with_nested_plan: bool },
    /// The tables after the position `middle` of the order are a nested
    /// plan. The flag tells if the plan of the tables up to `middle` ends
    /// with a nested plan.
    Nested {
        middle: usize,
        left_ends_with_nested_plan: bool,
    },
}

/// A plan of the first tables of the order.
struct PrefixPlan {
    plan: JoinN,
    last_join: LastJoin,
}

/// The best plans of the first tables of the order, up to one position.
#[derive(Default)]
struct Prefix {
    /// The best plan whose last element is a table.
    with_last_table: Option<PrefixPlan>,
    /// The best plan whose last element is a nested plan.
    with_last_nested_plan: Option<PrefixPlan>,
}

impl Prefix {
    fn plan(&self, ends_with_nested_plan: bool) -> Option<&PrefixPlan> {
        if ends_with_nested_plan {
            self.with_last_nested_plan.as_ref()
        } else {
            self.with_last_table.as_ref()
        }
    }

    /// The plan that costs less, and whether it ends with a nested plan.
    /// The plan that ends with a table wins when the two cost the same.
    fn best(&self) -> Option<(&PrefixPlan, bool)> {
        match (&self.with_last_table, &self.with_last_nested_plan) {
            (Some(table), Some(nested)) if nested.plan.cost < table.plan.cost => {
                Some((nested, true))
            }
            (Some(table), _) => Some((table, false)),
            (None, Some(nested)) => Some((nested, true)),
            (None, None) => None,
        }
    }
}

/// Find the best plan that has the elements in the order of the tables of
/// `best`, the best left-deep plan, and that has one nested plan or more.
/// A table can be in a nested plan if it is in `nestable`. `search` is the
/// search that found `best`: its memo gives the plan of each nested plan.
///
/// Return `None` if no such plan costs less than `best`.
pub(super) fn bushy_plan(
    search: &mut Search,
    join: &JoinSearch,
    members: &[JoinOrderMember],
    best: &JoinN,
    nestable: &TableMask,
) -> Result<Option<NestedJoinPlan>> {
    let order: SmallVec<[usize; 8]> = best.table_numbers().collect();
    let num_tables = order.len();
    // A nested plan has two tables or more, and comes after one table or
    // more.
    let has_nestable_pair = (1..num_tables.saturating_sub(1))
        .any(|place| nestable.get(order[place]) && nestable.get(order[place + 1]));
    if !has_nestable_pair {
        return Ok(None);
    }

    let mut prefixes: Vec<Prefix> = Vec::with_capacity(num_tables);
    for end in 0..num_tables {
        let prefix = plans_of_prefix(
            search, join, members, &order, &prefixes, end, nestable, best,
        )?;
        prefixes.push(prefix);
    }

    // The best plan of all tables that has a nested plan: its last element
    // is a table or a nested plan.
    let with_last_table = proposal(&prefixes, &order, false);
    let with_last_nested_plan = proposal(&prefixes, &order, true);
    let proposal = match (with_last_table, with_last_nested_plan) {
        (Some(table), Some(nested)) if nested.cost < table.cost => Some(nested),
        (Some(table), _) => Some(table),
        (None, nested) => nested,
    };
    tracing::debug!(
        tables = num_tables,
        left_deep_cost = best.cost.0,
        nested_cost = proposal.as_ref().map(|plan| plan.cost.0),
        elements = ?proposal.as_ref().map(|plan| &plan.elements),
        "join search bushy stage done"
    );
    // EXPERIMENT, not for a commit.
    if std::env::var("TURSO_X_FORCE_NESTED").is_ok() {
        return Ok(proposal);
    }
    Ok(proposal.filter(|plan| plan.cost < best.cost))
}

/// The best plans of the tables of `order` up to the position `end`.
/// `prefixes` has the plans of each shorter list of first tables. A plan
/// that costs more than `best` is not a part of a better plan.
#[expect(clippy::too_many_arguments)]
fn plans_of_prefix(
    search: &mut Search,
    join: &JoinSearch,
    members: &[JoinOrderMember],
    order: &[usize],
    prefixes: &[Prefix],
    end: usize,
    nestable: &TableMask,
    best: &JoinN,
) -> Result<Prefix> {
    // EXPERIMENT, not for a commit.
    let limit = if std::env::var("TURSO_X_FORCE_NESTED").is_ok() {
        Cost(f64::MAX)
    } else {
        best.cost
    };
    let last_table = order[end];
    let tables = tables_of(&order[..=end])?;
    let output_rows = join.cardinality.rows(&tables)?;
    let ready_where = ready_where_work(
        join.where_terms,
        &tables,
        last_table,
        join.joined_tables[last_table].internal_id,
    );
    let mut prefix = Prefix::default();

    if end == 0 {
        let plan = join_lhs_and_rhs(
            join,
            None,
            JoinStep {
                lhs_mask: &TableMask::default(),
                ready_where: &ready_where,
                output_rows,
            },
            &[members[last_table]],
            search.access_methods(),
            limit,
            Cost(f64::INFINITY),
        )?;
        prefix.with_last_table = plan.map(|plan| PrefixPlan {
            plan,
            last_join: LastJoin::FirstTable,
        });
        return Ok(prefix);
    }

    // The last table joins each plan of the tables before it.
    let left = &prefixes[end - 1];
    let left_tables = tables_of(&order[..end])?;
    let mut join_order: SmallVec<[JoinOrderMember; 8]> = SmallVec::new();
    for left_ends_with_nested_plan in [false, true] {
        let Some(lhs) = left.plan(left_ends_with_nested_plan) else {
            continue;
        };
        join_order.clear();
        join_order.extend(lhs.plan.table_numbers().map(|table| members[table]));
        join_order.push(members[last_table]);
        let replace_cost = prefix
            .with_last_table
            .as_ref()
            .map_or(Cost(f64::INFINITY), |plan| plan.plan.cost);
        let plan = join_lhs_and_rhs(
            join,
            Some(&lhs.plan),
            JoinStep {
                lhs_mask: &left_tables,
                ready_where: &ready_where,
                output_rows,
            },
            &join_order,
            search.access_methods(),
            limit,
            replace_cost,
        )?;
        if let Some(plan) = plan {
            if plan.cost < replace_cost {
                prefix.with_last_table = Some(PrefixPlan {
                    plan,
                    last_join: LastJoin::Table {
                        left_ends_with_nested_plan,
                    },
                });
            }
        }
    }

    // The tables after `middle` are a nested plan of two tables or more.
    // The first one is the shortest: a nested plan with a table that cannot
    // move has no plan, and so each longer one.
    for middle in (0..end.saturating_sub(1)).rev() {
        if !nestable.get(order[middle + 1]) || !nestable.get(order[end]) {
            break;
        }
        let Some((lhs, left_ends_with_nested_plan)) = prefixes[middle].best() else {
            continue;
        };
        // The nested plan must cost less than what the plan of the tables
        // before it leaves of the limit.
        let nested_limit = Cost(limit.0 - lhs.plan.cost.0);
        let nested_tables = tables_of(&order[middle + 1..=end])?;
        let Some(nested) = search.best_plan_of_tables(&nested_tables, nested_limit)? else {
            continue;
        };
        let upper_bound = prefix
            .with_last_nested_plan
            .as_ref()
            .map_or(Cost(limit.0.next_up()), |plan| plan.plan.cost);
        let plan = join_lhs_and_nested(
            join,
            &lhs.plan,
            &nested,
            &tables_of(&order[..=middle])?,
            &nested_tables,
            output_rows,
            upper_bound,
        )?;
        if let Some(plan) = plan {
            prefix.with_last_nested_plan = Some(PrefixPlan {
                plan,
                last_join: LastJoin::Nested {
                    middle,
                    left_ends_with_nested_plan,
                },
            });
        }
    }
    Ok(prefix)
}

/// The plan of all tables of `order` in `prefixes` that ends with a table
/// or with a nested plan, if it has a nested plan.
fn proposal(
    prefixes: &[Prefix],
    order: &[usize],
    ends_with_nested_plan: bool,
) -> Option<NestedJoinPlan> {
    let mut end = order.len() - 1;
    let mut ends_with_nested_plan = ends_with_nested_plan;
    let cost = prefixes[end].plan(ends_with_nested_plan)?.plan.cost;
    // The elements from the last one to the first one.
    let mut elements = Vec::new();
    let mut rows = Vec::new();
    loop {
        let plan = prefixes[end].plan(ends_with_nested_plan)?;
        rows.push(plan.plan.output_cardinality);
        match plan.last_join {
            LastJoin::FirstTable => {
                elements.push(PlanElement::Table(order[end]));
                break;
            }
            LastJoin::Table {
                left_ends_with_nested_plan,
            } => {
                elements.push(PlanElement::Table(order[end]));
                end -= 1;
                ends_with_nested_plan = left_ends_with_nested_plan;
            }
            LastJoin::Nested {
                middle,
                left_ends_with_nested_plan,
            } => {
                // The tables of the nested plan, in the order of the
                // statement: the search of the derived table orders them.
                let mut tables: SmallVec<[usize; 4]> =
                    SmallVec::from_slice(&order[middle + 1..=end]);
                tables.sort_unstable();
                elements.push(PlanElement::Nested(tables));
                end = middle;
                ends_with_nested_plan = left_ends_with_nested_plan;
            }
        }
    }
    elements.reverse();
    rows.reverse();
    elements
        .iter()
        .any(|element| matches!(element, PlanElement::Nested(_)))
        .then_some(NestedJoinPlan {
            cost,
            elements,
            rows,
        })
}

fn tables_of(tables: &[usize]) -> Result<TableMask> {
    let mut mask = TableMask::default();
    for &table in tables {
        mask.set(table)?;
    }
    Ok(mask)
}
