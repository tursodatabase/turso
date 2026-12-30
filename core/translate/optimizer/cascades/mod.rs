//! The search for the best plan that joins the tables of a statement.
//!
//! The search has the design of the Cascades optimizer, as "Extensible Query
//! Optimizers in Practice" (Ding, Narasayya and Chaudhuri, Foundations and
//! Trends in Databases, 2024) describes it in section 2.3:
//!
//! - The memo ([memo]) holds groups. A group holds the logical expressions
//!   that give the same rows: the joins of one set of tables. The inputs of
//!   an expression are groups, so the memo holds each join of a set of tables
//!   one time, for all the join orders that contain it.
//! - A transformation rule ([rules]) makes new logical expressions from an
//!   expression of the memo. The search starts from the join of the tables in
//!   no order, and the rule makes the join orders.
//! - An implementation rule makes a plan for a logical expression. The cost
//!   functions of [super::join] give the cost of the plan.
//! - The search ([search]) keeps its work as tasks on a stack. It explores a
//!   group only when a task needs the expressions of the group.
//! - The memo keeps the best plan for each physical property that a later
//!   join step can need. This property is the last table of the plan.
//! - A plan must cost less than a cost limit. The search drops a part of a
//!   plan when the part costs more than the limit.
//!
//! The search has stages, as section 2.4 of the monograph describes:
//!
//! 1. A statement with one table needs no search.
//! 2. A join of more than [GREEDY_JOIN_THRESHOLD] tables gets the plan of
//!    [greedy_join_plan].
//! 3. The plan that joins the tables in the order of the statement gives the
//!    cost limit.
//! 4. The search of the memo looks for a plan that costs less.

mod memo;
mod rules;
mod search;

use smallvec::SmallVec;

use super::{
    access_method::AccessMethod,
    cardinality::JoinCardinality,
    constraints::TableConstraints,
    cost::{Cost, RowCountEstimate, TableRows},
    join::{
        greedy_join_plan, plan_in_written_order, JoinN, JoinPlanningContext, JoinSearch,
        TableOrderRules, WhereTermsInfo, GREEDY_JOIN_THRESHOLD, JOIN_TABLES_INLINE,
    },
    multi_index::MultiIndexTableWork,
    IndexMethodCandidate,
};
use crate::translate::plan::{JoinOrderMember, JoinedTable};
use crate::{LimboError, Result};

use rules::Guidance;
use search::Search;

/// Find the best plan that joins `joined_tables`. `planning_context` holds
/// the inputs of the statement, and the choices that change the cost of a
/// table read, such as an order target for sort elimination or simple MIN/MAX
/// planning.
///
/// Return `None` if there are no tables.
#[expect(clippy::too_many_arguments)]
pub(super) fn find_best_join_plan<'a>(
    joined_tables: &[JoinedTable],
    initial_input_cardinality: f64,
    planning_context: JoinPlanningContext<'_>,
    constraints: &'a [TableConstraints],
    base_table_rows: &[RowCountEstimate],
    access_methods_arena: &'a mut Vec<AccessMethod>,
    index_method_candidates: &[IndexMethodCandidate],
    cardinality: &JoinCardinality,
) -> Result<Option<JoinN>> {
    if joined_tables.is_empty() {
        return Ok(None);
    }

    let num_tables = joined_tables.len();
    let JoinPlanningContext {
        table_references,
        subqueries,
        where_clause,
        params,
        resolver,
        ..
    } = planning_context;

    // The search does not change the WHERE terms, so the multi-index planning
    // work that depends only on a table and the terms is done once per table.
    // Most searches have one table, so this list and the list of table row
    // estimates keep the entry of one table inline.
    let multi_index_work: SmallVec<[MultiIndexTableWork; 1]> = joined_tables
        .iter()
        .map(|_| MultiIndexTableWork::default())
        .collect();
    let where_terms = WhereTermsInfo::new(
        where_clause,
        table_references,
        subqueries,
        resolver,
        num_tables,
    )?;
    let table_rows: SmallVec<[TableRows; 1]> = base_table_rows
        .iter()
        .map(|rows| TableRows::new(*rows, params))
        .collect();
    let join = JoinSearch {
        joined_tables,
        initial_input_cardinality,
        planning_context,
        constraints,
        base_table_rows,
        table_rows: &table_rows,
        multi_index_work: &multi_index_work,
        where_terms: &where_terms,
        index_method_candidates,
        cardinality,
    };
    if num_tables > GREEDY_JOIN_THRESHOLD {
        return greedy_join_plan(&join, access_methods_arena).map(Some);
    }

    // Each plan that the search keeps adds its access method to the arena.
    // For the searches of the TPC-H, TPC-DS, JOB and ClickBench queries, the
    // arena ends with at most 2^(n+2) access methods for n tables, except for
    // a few searches of 6 tables. Reserve them at once: each time the arena
    // doubles, all of its access methods are copied. The reserved memory that
    // the search does not use is never written.
    //
    // The search of one table keeps only the plan in the written order, which
    // adds one access method. `reserve` would make room for at least 4.
    if num_tables == 1 {
        access_methods_arena.reserve_exact(1);
    } else {
        access_methods_arena.reserve(4 << num_tables);
    }

    let members = join_order_members(joined_tables);
    let written_plan = plan_in_written_order(&join, &members, access_methods_arena)?;
    if num_tables == 1 {
        return match written_plan {
            Some(plan) => Ok(Some(plan)),
            None => Err(LimboError::PlanningError("no query solution".to_string())),
        };
    }

    // The search keeps a plan, or a part of a plan, only when it costs less
    // than the plan in the written order. The caller can give a lower limit:
    // the cost of another form of the statement.
    let mut limit = written_plan
        .as_ref()
        .map_or(Cost(f64::MAX), |plan| plan.cost);
    if let Some(cost_limit) = planning_context.cost_limit {
        if cost_limit < limit {
            limit = cost_limit;
        }
    }

    let order_rules = TableOrderRules::new(joined_tables)?;
    let guidance = Guidance {
        order_rules: &order_rules,
        table_connections: &where_terms.table_connections,
    };
    let mut search = Search::new(&join, &members, &guidance, access_methods_arena)?;
    let all_tables = search.add_join_of_all_tables()?;
    search.optimize(all_tables, limit)?;
    match search.best_plan(all_tables, written_plan, limit) {
        Some(plan) => Ok(Some(plan)),
        None => Err(LimboError::PlanningError("no query solution".to_string())),
    }
}

/// The member of each table in a join order, in the order of the statement.
///
/// The member of a table does not depend on where the table is in a join
/// order. The search builds many join orders, so it copies the members from
/// this list, and does not read them from the joined tables each time. Most
/// queries join few tables, so the list keeps them inline.
fn join_order_members(
    joined_tables: &[JoinedTable],
) -> SmallVec<[JoinOrderMember; JOIN_TABLES_INLINE]> {
    joined_tables
        .iter()
        .enumerate()
        .map(|(i, t)| JoinOrderMember {
            table_id: t.internal_id,
            original_idx: i,
            is_outer: t.join_info.as_ref().is_some_and(|j| j.is_outer()),
        })
        .collect()
}
