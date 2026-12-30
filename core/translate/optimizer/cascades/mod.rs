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
//! The search has stages, as section 2.4 of the monograph describes
//! ("Multi-stage optimization"). A statement with one table needs no search:
//! this is the trivial plan of that section. For a join of at most
//! [GREEDY_JOIN_THRESHOLD] tables ([plan_of_small_join]):
//!
//! 1. Quick plans give the cost limit: the plan that joins the tables in the
//!    order of the statement and, when the memo is large enough
//!    ([MEMO_PLANS_PER_GREEDY_PLAN]), the plan of [greedy_join_plan].
//! 2. The search of the memo looks at each join order for a plan that costs
//!    less.
//!
//! The memo of each join order of a larger join can be too large.
//! [plan_of_large_join] gives the plan of such a join.
//!
//! These parts are not from the monograph. The comment of each part gives
//! its source:
//!
//! - The cost limit from a quick plan and from the best plan so far
//!   ([plan_of_small_join], `Search::limit_of_root`).
//! - The guidance from the join graph ([Guidance]).
//! - The stages of a large join and the limit on their tasks
//!   ([plan_of_large_join], [Band]).
//! - The rule for two plans with the same cost (`Search::best_plan`).

mod bushy;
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
        first_tables_by_promise, greedy_join_plan, plan_in_order, JoinN, JoinPlanningContext,
        JoinSearch, TableOrderRules, WhereTermsInfo, GREEDY_JOIN_THRESHOLD, JOIN_TABLES_INLINE,
    },
    multi_index::MultiIndexTableWork,
    IndexMethodCandidate,
};
use crate::translate::plan::{JoinOrderMember, JoinedTable};
use crate::translate::planner::TableMask;
use crate::{turso_assert, LimboError, Result};

pub(super) use bushy::{NestedJoinPlan, PlanElement};
use rules::{Band, Guidance, MemoSize};
use search::Search;

/// The plan of [greedy_join_plan] gives the first cost limit of the search
/// of the memo only when the search can cost this many plans for each plan
/// that the greedy algorithm costs.
///
/// The lower limit saves a part of the plans that the search costs: about
/// 40% for the queries of the Join Order Benchmark, and almost none for the
/// TPC-H queries. Thus the greedy plan is worth its cost only when that cost
/// is a small part of the work of the search. This is not so for a join of
/// few tables, and for a join of many tables with few join conditions.
const MEMO_PLANS_PER_GREEDY_PLAN: u64 = 20;

/// The most tasks that the stages of [plan_of_large_join] can do together.
///
/// The number is from this implementation. It is about the work of the
/// search of each join order of [GREEDY_JOIN_THRESHOLD] tables with many
/// join conditions: query 24a of the Join Order Benchmark has 12 tables, and
/// its search does 95,480 tasks when the tables have no statistics. Thus a
/// join of more tables gets about the work that a join of
/// [GREEDY_JOIN_THRESHOLD] tables can get.
///
/// [TASKS_PER_COST_UNIT] does not limit the stages when the tables have no
/// statistics, because the cost of each plan is then very high.
const MAX_TASKS_OF_STAGES: f64 = 100_000.0;

/// The number of tasks that the stages of [plan_of_large_join] can do for
/// each unit of the cost of the best plan so far.
///
/// One unit of cost is one page read. When the page is in the cache, the
/// statement does about as much work for one unit of cost as the search
/// does for two tasks. Thus the search for a better plan is less work than
/// the estimated work of the statement, and a statement that reads few rows
/// gets its plan quickly. Section 2.4 of the monograph describes this cost
/// threshold, and the limit as a number of tasks.
const TASKS_PER_COST_UNIT: f64 = 2.0;

/// The width of the [Band] of a stage of [plan_of_large_join].
const BAND_WIDTH: usize = 2;

/// The width of the [Band] of one stage of [plan_of_large_join]: the stage
/// after the first stage of [BAND_WIDTH] that finds no better plan.
///
/// "Adaptive Optimization of Very Large Join Queries" (Neumann and Radke,
/// SIGMOD 2018), section 4.3, gives the reason for a larger width: the
/// search cannot move a table more than `k` places, and with a larger `k`
/// it "has much more freedom to correct mistakes the greedy phase has
/// introduced". The same section says that `k` controls the time of the
/// search. A stage of this width does 1.2 to 3.5 times the tasks of a stage
/// of [BAND_WIDTH].
///
/// The width, and the rule that one stage has it, are from this
/// implementation. Queries 33a and 33b of the Join Order Benchmark show the
/// need: their stages of [BAND_WIDTH] end at a plan that costs 2.7 and 3.9
/// times the plan that the stages find with one stage of this width.
///
/// Two larger searches gave no better plan for the nine queries of that
/// benchmark with more than [GREEDY_JOIN_THRESHOLD] tables: a stage of this
/// width after each stage that finds no better plan, and stages of a width
/// of 4 and more for the tasks that remain. With statistics, the plans were
/// the same. Without statistics, where only [MAX_TASKS_OF_STAGES] limits
/// the stages, the best plan cost at most 0.06% less, and the stages did
/// 1.3 and 3.8 times the tasks.
const WIDE_BAND_WIDTH: usize = 3;

/// The plans that [find_join_plans] gives.
pub(super) struct JoinPlans {
    /// The best plan in which each join has a table as its right input.
    pub(super) best: JoinN,
    /// A plan with nested plans that costs less than `best` in the estimate
    /// of [bushy::bushy_plan].
    pub(super) nested: Option<NestedJoinPlan>,
}

/// What limits the plans of [find_join_plans].
#[derive(Clone, Copy, Default)]
pub(super) struct JoinShape<'a> {
    /// The tables that can be in a nested plan. Without them, the search
    /// proposes no plan with nested plans.
    pub(super) nestable_tables: Option<&'a TableMask>,
    /// The join order of the plan, and the estimate of the rows of the join
    /// after each table. Without them, the search finds the order.
    pub(super) fixed_order: Option<(&'a [usize], &'a [f64])>,
}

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
    let plans = find_join_plans(
        joined_tables,
        initial_input_cardinality,
        planning_context,
        constraints,
        base_table_rows,
        access_methods_arena,
        index_method_candidates,
        cardinality,
        JoinShape::default(),
    )?;
    Ok(plans.map(|plans| plans.best))
}

/// As [find_best_join_plan], with the limits of `shape`, and with a
/// proposal for a plan with nested plans.
#[expect(clippy::too_many_arguments)]
pub(super) fn find_join_plans<'a>(
    joined_tables: &[JoinedTable],
    initial_input_cardinality: f64,
    planning_context: JoinPlanningContext<'_>,
    constraints: &'a [TableConstraints],
    base_table_rows: &[RowCountEstimate],
    access_methods_arena: &'a mut Vec<AccessMethod>,
    index_method_candidates: &[IndexMethodCandidate],
    cardinality: &JoinCardinality,
    shape: JoinShape<'_>,
) -> Result<Option<JoinPlans>> {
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
    let members = join_order_members(joined_tables);
    let plans = if let Some((order, rows)) = shape.fixed_order {
        let order: SmallVec<[JoinOrderMember; JOIN_TABLES_INLINE]> =
            order.iter().map(|&table| members[table]).collect();
        plan_in_order(&join, &order, Some(rows), access_methods_arena)?
            .map(|best| JoinPlans { best, nested: None })
    } else if num_tables > GREEDY_JOIN_THRESHOLD {
        // FIXME: the stage of the bushy plans needs the memo of each join
        // order, which a join of this many tables does not have.
        plan_of_large_join(&join, &members, access_methods_arena)?
            .map(|best| JoinPlans { best, nested: None })
    } else {
        plan_of_small_join(&join, &members, access_methods_arena, shape.nestable_tables)?
    };
    match plans {
        Some(plans) => Ok(Some(plans)),
        None => Err(LimboError::PlanningError("no query solution".to_string())),
    }
}

/// Find the best plan of a join of at most [GREEDY_JOIN_THRESHOLD] tables:
/// the search of the memo looks at each join order. Return `None` if no join
/// order has a plan.
///
/// The search has one more stage when `nestable_tables` has the tables that
/// can be in a nested plan: [bushy::bushy_plan] looks for a plan with nested
/// plans that costs less. Section 2.4 of the monograph ("Multi-stage
/// optimization") describes stages that look at more plans after a stage
/// found a good plan.
fn plan_of_small_join(
    join: &JoinSearch,
    members: &[JoinOrderMember],
    access_methods_arena: &mut Vec<AccessMethod>,
    nestable_tables: Option<&TableMask>,
) -> Result<Option<JoinPlans>> {
    // Each plan that the search keeps adds its access method to the arena.
    // For the searches of the TPC-H, TPC-DS, JOB and ClickBench queries, the
    // arena ends with at most 2^(n+2) access methods for n tables, except for
    // a few searches of 6 tables. Reserve them at once: each time the arena
    // doubles, all of its access methods are copied. The reserved memory that
    // the search does not use is never written.
    //
    // The search of one table keeps only the plan in the written order, which
    // adds one access method. `reserve` would make room for at least 4.
    let num_tables = members.len();
    if num_tables == 1 {
        access_methods_arena.reserve_exact(1);
    } else {
        access_methods_arena.reserve(4 << num_tables);
    }

    let written_plan = plan_in_order(join, members, None, access_methods_arena)?;
    if num_tables == 1 {
        return Ok(written_plan.map(|best| JoinPlans { best, nested: None }));
    }

    // The search keeps a plan, or a part of a plan, only when it costs less
    // than the plan in the written order. The caller can give a lower limit:
    // the cost of another form of the statement.
    let mut limit = written_plan
        .as_ref()
        .map_or(Cost(f64::MAX), |plan| plan.cost);
    if let Some(cost_limit) = join.planning_context.cost_limit {
        if cost_limit < limit {
            limit = cost_limit;
        }
    }
    // A plan that costs less than the plan in the written order lowers the
    // limit before the search, so the search costs fewer plans. The
    // monograph (section 2.4) says this of a macro rule that gives a plan
    // with a low cost early: "it can improve the efficiency of the search
    // with more effective cost-based pruning". "Exploiting Upper and Lower
    // Bounds in Top-Down Query Optimization" (Shapiro and others, IDEAS
    // 2001), section 5.4, shows that the limit prunes most when the search
    // has a cheap plan early. "Algorithms for Efficient Top-Down Join
    // Enumeration" (Fender, 2014), section 4.3, gets the first limit from a
    // greedy heuristic in the same way.
    let order_rules = TableOrderRules::new(join)?;
    let guidance = Guidance::new(&order_rules, &join.where_terms.table_connections, None)?;
    let mut quick_plan = written_plan;
    let mut quick_plan_is_greedy = false;
    if guidance.memo_size().costed_plans >= MEMO_PLANS_PER_GREEDY_PLAN * plans_of_greedy(num_tables)
    {
        let first_table = first_tables_by_promise(join)?[0];
        if let Some(greedy_plan) = greedy_join_plan(join, first_table, access_methods_arena)? {
            // The search must still find its best plan when that plan costs
            // the same as the greedy plan. Thus the greedy plan changes the
            // work of the search, but not the plan that the search finds.
            let greedy_limit = Cost(greedy_plan.cost.0.next_up());
            if greedy_limit < limit {
                limit = greedy_limit;
            }
            if quick_plan
                .as_ref()
                .is_none_or(|plan| greedy_plan.cost < plan.cost)
            {
                quick_plan = Some(greedy_plan);
                quick_plan_is_greedy = true;
            }
        }
    }

    let mut search = Search::new(join, members, &guidance, access_methods_arena, u64::MAX)?;
    let all_tables = search.add_join_of_all_tables()?;
    let is_complete = search.optimize(all_tables, limit)?;
    turso_assert!(is_complete, "a search without a limit on its tasks ends");
    // The plan in the written order wins over a plan of the search with the
    // same cost. A plan of the search wins over the greedy plan with the
    // same cost.
    let best = if quick_plan_is_greedy {
        search.best_plan(all_tables, None, limit).or(quick_plan)
    } else {
        search.best_plan(all_tables, quick_plan, limit)
    };
    let Some(best) = best else {
        return Ok(None);
    };
    let nested = match nestable_tables {
        Some(nestable) => bushy::bushy_plan(&mut search, join, members, &best, nestable)?,
        None => None,
    };
    Ok(Some(JoinPlans { best, nested }))
}

/// Find the plan of a join of more than [GREEDY_JOIN_THRESHOLD] tables.
/// Return `None` if no join order has a plan.
///
/// The search has stages, as section 2.4 of the monograph describes them:
/// it finds a good plan early and makes it better over time, each stage
/// looks at more join orders, and the limit of the search is a number of
/// tasks and not a time, so that a statement gets the same plan on each run.
///
/// 1. A quick plan. [greedy_join_plan] gives a plan that starts with the
///    table with the most promise. The monograph calls a heuristic that
///    gives a complete join order in one move a macro rule, which makes sure
///    that the search looks at the heuristic plan. SQL Server starts the
///    search of a large join in the same way: "it will usually consider
///    linear join chains based on an initial good order (or set of orders)"
///    (Conor Cunningham, "Conor vs. Join Search Space").
/// 2. Stages near the best plan. [Stages::search_near_plan] searches the
///    memo of the join orders near the quick plan for better plans. Neumann
///    and Radke (section 4.3) start from one greedy plan and make it better
///    in the same way, with a more expensive algorithm on a part of the
///    plan. The [Band] is that part. A wider band follows a stage that
///    finds no better plan ([WIDE_BAND_WIDTH]).
/// 3. The stage of each join order, when its memo is small enough for the
///    tasks that remain. "Adaptive Optimization of Very Large Join Queries"
///    (Neumann and Radke, SIGMOD 2018), section 4.1, decides in the same
///    way: it counts the connected subgraphs of the join graph, which is the
///    size of the table of the complete search, and it uses the complete
///    search when the count is in its budget, "regardless of the number of
///    relations". Thus a join of many tables with few join conditions gets
///    the complete search.
///
/// The stages together do at most [TASKS_PER_COST_UNIT] tasks for each unit
/// of the cost of the best plan so far, and at most [MAX_TASKS_OF_STAGES].
/// The limit of SQL Server is of the same type: a number of tasks that
/// "can be lower depending on the estimated cost of the best plan found so
/// far" (Microsoft, "Troubleshoot slow queries affected by query optimizer
/// timeout"). The quick plan counts as the tasks of the plans that it costs,
/// and a stage also counts the work of its guidance. Neumann and Radke
/// (section 4.3) count the size of the table of each run of their inner
/// algorithm against one budget in the same way.
///
/// A greedy plan for each other first table is not a part of the stages.
/// It costs as many plans again for each table, and it gave no better plan
/// for the queries of the Join Order Benchmark with more than
/// [GREEDY_JOIN_THRESHOLD] tables.
///
/// The monograph says that a stage can use the expressions of the stage
/// before it from the memo. Each stage here starts a new memo: the guidance
/// of a stage decides the expressions of a group, so a group of one stage
/// is not complete for the next stage.
fn plan_of_large_join(
    join: &JoinSearch,
    members: &[JoinOrderMember],
    access_methods_arena: &mut Vec<AccessMethod>,
) -> Result<Option<JoinN>> {
    let order_rules = TableOrderRules::new(join)?;
    let mut stages = Stages {
        join,
        members,
        order_rules: &order_rules,
        arena_base: access_methods_arena.len(),
        tasks_done: 0,
    };
    let tasks_of_quick_plan = MemoSize::TASKS_TO_COST_PLAN * plans_of_greedy(members.len());
    // The greedy algorithm has no plan for a first table whose read has no
    // plan. The next table by promise is then the first table.
    let mut quick_plan = None;
    for first_table in first_tables_by_promise(join)? {
        quick_plan = greedy_join_plan(join, first_table, access_methods_arena)?;
        stages.tasks_done += tasks_of_quick_plan;
        tracing::debug!(
            tables = members.len(),
            first_table,
            cost = quick_plan.as_ref().map(|plan| plan.cost.0),
            tasks = stages.tasks_done,
            "join search quick plan"
        );
        if quick_plan.is_some() {
            break;
        }
        // The greedy algorithm added the access methods of the plans that
        // it costed.
        access_methods_arena.truncate(stages.arena_base);
    }
    let Some(quick_plan) = quick_plan else {
        return Ok(None);
    };
    let (mut best_plan, looked_at_each_order) =
        stages.search_near_plan(quick_plan, access_methods_arena)?;
    if !looked_at_each_order {
        let tasks_left = max_tasks_of_stages(&best_plan).saturating_sub(stages.tasks_done);
        // The number of the groups of all join orders can double with each
        // table of the join, so the stage starts only when the guidance
        // shows that its memo is small enough. The guidance stops when the
        // memo is too large, so this test is at most about a third of the
        // work of the tasks that remain.
        let guidance = Guidance::with_limit(
            &order_rules,
            &join.where_terms.table_connections,
            None,
            tasks_left,
        )?;
        if let Some(guidance) = guidance {
            let (plan, _) = stages.better_plan(&guidance, 0, &best_plan, access_methods_arena)?;
            if let Some(plan) = plan {
                best_plan = plan;
            }
            // The stage added the access methods of each plan that it kept.
            keep_only_plan(access_methods_arena, stages.arena_base, &mut best_plan);
        }
    }
    Ok(Some(best_plan))
}

/// The most plans that [greedy_join_plan] costs for a join of `num_tables`
/// tables: the read of the first table and then, at each place of the join
/// order, one plan for each table that is not in the join order.
fn plans_of_greedy(num_tables: usize) -> u64 {
    let num_tables = num_tables as u64;
    num_tables * (num_tables - 1) / 2 + 1
}

/// The most tasks that the stages of [plan_of_large_join] can do together
/// when `best_plan` is the best plan so far.
fn max_tasks_of_stages(best_plan: &JoinN) -> u64 {
    // A search can find no plan that costs less than a cost that is not a
    // finite number. The estimates of a join of many large tables without
    // join conditions give such a cost.
    if best_plan.cost.0.is_finite() {
        (best_plan.cost.0 * TASKS_PER_COST_UNIT).min(MAX_TASKS_OF_STAGES) as u64
    } else {
        0
    }
}

/// The state of the stages of [plan_of_large_join].
struct Stages<'s, 'a, 'p> {
    join: &'s JoinSearch<'a, 'p>,
    members: &'s [JoinOrderMember],
    order_rules: &'s TableOrderRules,
    /// The length of the arena before the stages. The arena has the access
    /// methods of the best plan so far after it.
    arena_base: usize,
    /// The number of tasks that the stages did.
    tasks_done: u64,
}

impl Stages<'_, '_, '_> {
    /// Search the join orders near `plan` for better plans. Return the best
    /// plan, and whether it is the best plan of each join order.
    ///
    /// Each stage is a search of the memo, with a [Band] around the best
    /// plan so far as its guidance, and the cost of that plan as its cost
    /// limit. The monograph (section 2.4) gives guidance as the way to make
    /// stages. Thus the best plan never becomes worse. When a stage finds a
    /// better plan, the next stage looks around that plan with a band of
    /// [BAND_WIDTH]. The first time that a stage finds no better plan, one
    /// stage of [WIDE_BAND_WIDTH] looks around the same plan. The stages
    /// end the next time that a stage finds no better plan, or when the
    /// stages did the tasks that the cost of the best plan so far permits.
    ///
    /// The arena ends with the access methods of the returned plan after
    /// [Stages::arena_base].
    fn search_near_plan(
        &mut self,
        mut plan: JoinN,
        access_methods_arena: &mut Vec<AccessMethod>,
    ) -> Result<(JoinN, bool)> {
        let mut looked_at_each_order = false;
        let mut is_done = false;
        let mut width = BAND_WIDTH;
        let mut used_wide_band = false;
        loop {
            // A stage adds the access methods of each plan that it keeps.
            keep_only_plan(access_methods_arena, self.arena_base, &mut plan);
            if is_done || self.tasks_done >= max_tasks_of_stages(&plan) {
                break;
            }
            let band = Band::new(plan.table_numbers(), width)?;
            let guidance = Guidance::new(
                self.order_rules,
                &self.join.where_terms.table_connections,
                Some(&band),
            )?;
            let (better_plan, has_ended) =
                self.better_plan(&guidance, width, &plan, access_methods_arena)?;
            // A band that refused no join did not limit the stage.
            looked_at_each_order = has_ended && !band.refused_tables();
            match better_plan {
                Some(better_plan) => {
                    plan = better_plan;
                    width = BAND_WIDTH;
                }
                // The stage looked at each join order of its band. A wider
                // band has more join orders.
                None if has_ended && !used_wide_band => {
                    width = WIDE_BAND_WIDTH;
                    used_wide_band = true;
                }
                None => is_done = true,
            }
            is_done |= looked_at_each_order;
        }
        Ok((plan, looked_at_each_order))
    }

    /// One stage: search the memo of the join orders that `guidance` permits
    /// for a plan that costs less than `plan`. `band_width` is the width of
    /// the band of the guidance, or 0 when the guidance permits each join
    /// order. The tasks that remain are the limit of the stage. Return the
    /// better plan, and `false` if the limit stopped the stage.
    fn better_plan(
        &mut self,
        guidance: &Guidance,
        band_width: usize,
        plan: &JoinN,
        access_methods_arena: &mut Vec<AccessMethod>,
    ) -> Result<(Option<JoinN>, bool)> {
        let limit = plan.cost;
        self.tasks_done += Guidance::TASKS_OF_SET * guidance.memo_size().groups;
        let tasks_left = max_tasks_of_stages(plan).saturating_sub(self.tasks_done);
        let mut search = Search::new(
            self.join,
            self.members,
            guidance,
            access_methods_arena,
            tasks_left,
        )?;
        let all_tables = search.add_join_of_all_tables()?;
        let has_ended = search.optimize(all_tables, limit)?;
        self.tasks_done += search.tasks_done();
        // A stage that the limit stops did not look at each join order that
        // the guidance permits, but each plan that it found is correct.
        let better_plan = search.best_plan(all_tables, None, limit);
        tracing::debug!(
            tables = self.members.len(),
            is_near_best_plan = band_width > 0,
            band_width,
            tasks = search.tasks_done(),
            has_ended,
            cost = limit.0,
            better_cost = better_plan.as_ref().map(|plan| plan.cost.0),
            "join search stage done"
        );
        Ok((better_plan, has_ended))
    }
}

/// Remove each access method after `arena_base` from the arena, except the
/// access methods of `plan`. The plan gets their new positions.
fn keep_only_plan(
    access_methods_arena: &mut Vec<AccessMethod>,
    arena_base: usize,
    plan: &mut JoinN,
) {
    let access_methods = plan
        .best_access_methods()
        .map(|position| access_methods_arena[position].clone())
        .collect::<SmallVec<[AccessMethod; JOIN_TABLES_INLINE]>>();
    access_methods_arena.truncate(arena_base);
    for ((_, position), access_method) in plan.data.iter_mut().zip(access_methods) {
        *position = access_methods_arena.len();
        access_methods_arena.push(access_method);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::translate::optimizer::join::{
        has_connected_legal_candidate, join_lhs_and_rhs, ready_where_work, tables_are_connected,
        tests::with_join_search, JoinStep,
    };
    use crate::translate::plan::JoinType;
    use crate::translate::planner::TableMask;

    /// The lowest cost of the plans of the join orders that the rules of the
    /// search permit. This function costs the plan of each join order, so
    /// its result does not depend on the memo, the guidance or a cost limit.
    fn lowest_cost_of_each_join_order(join: &JoinSearch) -> Result<Option<Cost>> {
        /// Cost each join order that starts with the tables of `order`, whose
        /// plan is `lhs`.
        fn cost_join_orders(
            join: &JoinSearch,
            order_rules: &TableOrderRules,
            order: &mut Vec<JoinOrderMember>,
            lhs: Option<&JoinN>,
            lowest_cost: &mut Option<Cost>,
        ) -> Result<()> {
            let members = join_order_members(join.joined_tables);
            let num_tables = members.len();
            let mut tables = TableMask::default();
            for member in order.iter() {
                tables.set(member.original_idx)?;
            }
            if let (Some(plan), true) = (lhs, order.len() == num_tables) {
                if lowest_cost.is_none_or(|cost| plan.cost < cost) {
                    *lowest_cost = Some(plan.cost);
                }
                return Ok(());
            }
            let connections = &join.where_terms.table_connections;
            let must_have_join_condition = !order.is_empty()
                && has_connected_legal_candidate(&tables, num_tables, connections, order_rules);
            for table in 0..num_tables {
                if tables.get(table)
                    || !order_rules.can_follow(&tables, table)
                    || (must_have_join_condition
                        && !tables_are_connected(&tables, table, connections))
                {
                    continue;
                }
                let mut joined = tables.clone();
                joined.set(table)?;
                let table_id = join.joined_tables[table].internal_id;
                order.push(JoinOrderMember {
                    is_outer: members[table].is_outer && !order.is_empty(),
                    ..members[table]
                });
                let plan = join_lhs_and_rhs(
                    join,
                    lhs,
                    JoinStep {
                        lhs_mask: &tables,
                        ready_where: &ready_where_work(join.where_terms, &joined, table, table_id),
                        output_rows: join.cardinality.rows(&joined)?,
                    },
                    order,
                    &mut Vec::new(),
                    Cost(f64::MAX),
                    Cost(f64::INFINITY),
                )?;
                if let Some(plan) = &plan {
                    cost_join_orders(join, order_rules, order, Some(plan), lowest_cost)?;
                }
                order.pop();
            }
            Ok(())
        }

        let order_rules = TableOrderRules::new(join)?;
        let mut lowest_cost = None;
        cost_join_orders(join, &order_rules, &mut Vec::new(), None, &mut lowest_cost)?;
        Ok(lowest_cost)
    }

    /// The search of the memo keeps only the best plan of each set of tables
    /// for each last table, and it drops what costs more than its cost
    /// limit. Its plan must cost the same as the best of all join orders.
    #[test]
    fn small_join_gets_the_cheapest_join_order() -> Result<()> {
        let inner = Some(JoinType::Inner);
        let rows = [100_000.0, 10.0, 5_000.0, 300.0, 70_000.0, 2_000.0];
        let each_pair = |num_tables: usize| {
            (0..num_tables)
                .flat_map(|first| (first + 1..num_tables).map(move |second| (first, second)))
                .collect::<Vec<_>>()
        };
        let joins = [
            ("cross join", vec![None; 4], vec![]),
            (
                "chain",
                vec![None; 6],
                vec![(0, 1), (1, 2), (2, 3), (3, 4), (4, 5)],
            ),
            (
                "star",
                vec![None; 6],
                vec![(0, 1), (0, 2), (0, 3), (0, 4), (0, 5)],
            ),
            ("each pair of 5 tables", vec![None; 5], each_pair(5)),
            // The memo of this join is large enough for the greedy plan to
            // give the first cost limit.
            ("each pair of 6 tables", vec![None; 6], each_pair(6)),
            (
                "left join",
                vec![None, Some(JoinType::LeftOuter), inner, inner, inner],
                vec![(0, 1), (0, 2), (2, 3), (1, 4)],
            ),
        ];
        for (name, join_types, equal_columns) in joins {
            with_join_search(
                &join_types,
                &rows[..join_types.len()],
                &equal_columns,
                |join| {
                    let members = join_order_members(join.joined_tables);
                    let plan = plan_of_small_join(join, &members, &mut Vec::new(), None)?;
                    let cost = plan.map(|plans| plans.best.cost);
                    assert!(cost.is_some(), "{name}");
                    assert_eq!(cost, lowest_cost_of_each_join_order(join)?, "{name}");
                    Ok(())
                },
            )?;
        }
        Ok(())
    }

    /// The best plan of the search of each join order of `join`.
    fn best_plan_of_each_join_order(join: &JoinSearch) -> Result<Option<JoinN>> {
        let members = join_order_members(join.joined_tables);
        let order_rules = TableOrderRules::new(join)?;
        let guidance = Guidance::new(&order_rules, &join.where_terms.table_connections, None)?;
        let mut access_methods = Vec::new();
        let mut search = Search::new(join, &members, &guidance, &mut access_methods, u64::MAX)?;
        let all_tables = search.add_join_of_all_tables()?;
        assert!(search.optimize(all_tables, Cost(f64::MAX))?);
        Ok(search.best_plan(all_tables, None, Cost(f64::MAX)))
    }

    /// The lowest cost of the plans of [greedy_join_plan].
    fn lowest_cost_of_quick_plans(join: &JoinSearch) -> Result<Cost> {
        let mut lowest_cost = Cost(f64::INFINITY);
        for first_table in first_tables_by_promise(join)? {
            if let Some(plan) = greedy_join_plan(join, first_table, &mut Vec::new())? {
                if plan.cost < lowest_cost {
                    lowest_cost = plan.cost;
                }
            }
        }
        Ok(lowest_cost)
    }

    /// The number of rows of each table of a join of 13 tables.
    const ROWS_OF_13_TABLES: [f64; 13] = [
        400.0, 3.0, 3.0, 8.0, 8.0, 20_000.0, 400.0, 400.0, 20_000.0, 3.0, 300_000.0, 400.0, 3.0,
    ];

    /// `t0.key = t1.key AND t1.key = t2.key AND ...` for 13 tables: a join
    /// order starts with tables that are next to each other in this chain,
    /// so the memo of each join order has only 91 groups. The search of
    /// each join order runs, and its plan costs less than each quick plan.
    #[test]
    fn large_join_with_a_small_memo_gets_the_cheapest_join_order() -> Result<()> {
        let chain = (0..12).map(|table| (table, table + 1)).collect::<Vec<_>>();
        with_join_search(&[None; 13], &ROWS_OF_13_TABLES, &chain, |join| {
            let members = join_order_members(join.joined_tables);
            let mut access_methods = Vec::new();
            let plan = plan_of_large_join(join, &members, &mut access_methods)?;
            let plan = plan.expect("a join with join conditions has a plan");
            assert_eq!(access_methods.len(), members.len());
            assert!(plan.cost < lowest_cost_of_quick_plans(join)?);
            let best_plan = best_plan_of_each_join_order(join)?;
            assert_eq!(Some(plan.cost), best_plan.map(|plan| plan.cost));
            Ok(())
        })
    }

    /// 13 tables with a join condition for each pair of tables: the memo of
    /// each join order has 2^13 groups. The stages near the best quick plan
    /// never give a plan that costs more than it. The quick plans of this
    /// join cost about 10^15, and plans that add the same costs in a
    /// different order differ in the last digit. The comparison permits
    /// that difference.
    #[test]
    fn large_join_gets_a_plan_that_is_not_worse_than_each_quick_plan() -> Result<()> {
        let each_pair = (0..13)
            .flat_map(|first| (first + 1..13).map(move |second| (first, second)))
            .collect::<Vec<_>>();
        with_join_search(&[None; 13], &ROWS_OF_13_TABLES, &each_pair, |join| {
            let members = join_order_members(join.joined_tables);
            let mut access_methods = Vec::new();
            let plan = plan_of_large_join(join, &members, &mut access_methods)?;
            let plan = plan.expect("a join with join conditions has a plan");
            assert_eq!(access_methods.len(), members.len());
            let mut tables = plan.table_numbers().collect::<Vec<_>>();
            tables.sort_unstable();
            assert_eq!(tables, (0..13).collect::<Vec<_>>());
            let lowest_cost = lowest_cost_of_quick_plans(join)?;
            assert!(plan.cost.0 <= lowest_cost.0 * (1.0 + 4.0 * f64::EPSILON));
            Ok(())
        })
    }

    /// A search finds no plan that costs less than a cost that is not a
    /// finite number, so the stages do no tasks for it.
    #[test]
    fn stages_do_tasks_in_proportion_to_the_cost_of_the_best_plan() -> Result<()> {
        with_join_search(&[None], &[], &[], |join| {
            let members = join_order_members(join.joined_tables);
            let plan = plan_of_small_join(join, &members, &mut Vec::new(), None)?;
            let mut plan = plan.expect("the read of a table has a plan").best;
            plan.cost = Cost(100.0);
            assert_eq!(
                max_tasks_of_stages(&plan),
                (100.0 * TASKS_PER_COST_UNIT) as u64
            );
            plan.cost = Cost(f64::MAX);
            assert_eq!(max_tasks_of_stages(&plan), MAX_TASKS_OF_STAGES as u64);
            plan.cost = Cost(f64::INFINITY);
            assert_eq!(max_tasks_of_stages(&plan), 0);
            Ok(())
        })
    }
}
