//! The tasks of the search.
//!
//! The search keeps its work as tasks on a stack and always does the last
//! task first. The tasks are the tasks of Algorithm 2 of "Extensible Query
//! Optimizers in Practice" (Ding, Narasayya and Chaudhuri, 2024), section
//! 2.3.3. The comment of each task gives its name there. The tasks come
//! from "The Cascades Framework for Query Optimization" (Graefe, 1995),
//! section 2: a task to optimize a group or an expression has a cost limit
//! and the physical properties that the plan must have, and it gives a plan
//! or a failure.

use smallvec::SmallVec;

use crate::alloc::TryClone;
use crate::translate::optimizer::{
    access_method::AccessMethod,
    cost::Cost,
    join::{join_lhs_and_rhs, ready_where_work, JoinN, JoinSearch, JoinStep},
};
use crate::translate::plan::JoinOrderMember;
use crate::translate::planner::TableMask;
use crate::{turso_assert, turso_debug_assert, Result};

use super::memo::{ExprId, GroupId, LogicalOp, Memo};
use super::rules::{Guidance, MemoSize, RuleId, TransformationRule, TRANSFORMATION_RULES};

/// One search for the best plan that joins all tables of a statement.
pub(super) struct Search<'s, 'a, 'p> {
    /// The inputs of the cost functions.
    join: &'s JoinSearch<'a, 'p>,
    /// The member of each table in a join order.
    members: &'s [JoinOrderMember],
    guidance: &'s Guidance,
    memo: Memo,
    /// The tasks that are not done. The search does the last one first.
    tasks: Vec<Task>,
    /// The access methods of the plans that the search keeps.
    access_methods: &'s mut Vec<AccessMethod>,
    /// The join order of the plan that the search costs. The search costs
    /// many plans, so it uses this list again for each of them.
    join_order: Vec<JoinOrderMember>,
    /// The expressions that one transformation rule made. The search uses
    /// this list again for each rule.
    new_exprs: Vec<ExprId>,
    /// The number of tasks that the search did. A plan that the search
    /// costed counts as [MemoSize::TASKS_TO_COST_PLAN] tasks.
    tasks_done: u64,
    /// The search stops when it did this number of tasks.
    max_tasks: u64,
    /// The number of plans that the search costed.
    plans_costed: u32,
    /// The group of the join of all tables, after [Search::optimize] starts.
    root: Option<GroupId>,
    /// A plan of all tables is useful only if it costs less than this limit.
    /// It starts as the limit of [Search::optimize]. Each better plan of all
    /// tables lowers it for the tasks that are not done. This is the update
    /// of the upper bound in "Exploiting Upper and Lower Bounds in Top-Down
    /// Query Optimization" (Shapiro and others, 2001), figure 4.
    ///
    /// The limit is the same for each task, so it never grows for a group,
    /// and the search never looks at a group again with a higher limit.
    limit_of_root: Cost,
}

/// The physical property that a task needs from the plan of a group.
#[derive(Clone, Copy)]
enum Required {
    /// A plan with each possible last table.
    EachLastTable,
    /// A plan whose last table has this number.
    LastTable(usize),
}

/// A unit of work of the search.
#[derive(Clone, Copy)]
enum Task {
    /// `OptGrp`: find the best plans of a group that cost less than `limit`.
    OptimizeGroup {
        group: GroupId,
        required: Required,
        limit: Cost,
    },
    /// `ExplGrp`: make the logical expressions of a group.
    ExploreGroup { group: GroupId },
    /// `ExplExpr`: start each transformation rule that matches an expression.
    ExploreExpr { expr: ExprId },
    /// `OptExpr`: start the implementation rule that matches an expression,
    /// and explore the inputs of the expression.
    OptimizeExpr { expr: ExprId, limit: Cost },
    /// `ApplyRule` for a transformation rule. The new expressions have no
    /// cost, so this task has no cost limit.
    Transform {
        expr: ExprId,
        rule: &'static dyn TransformationRule,
    },
    /// `ApplyRule` for an implementation rule.
    Implement {
        expr: ExprId,
        rule: RuleId,
        limit: Cost,
    },
    /// `OptInputs`: find the best plan of each input, then cost the plans of
    /// the expression. `next_left_expr` is the position, in the left input,
    /// of the first expression whose plan is not costed. `waited` tells that
    /// the search of that expression ran.
    OptimizeInputs {
        expr: ExprId,
        next_left_expr: u32,
        waited: bool,
        limit: Cost,
    },
}

impl<'s, 'a, 'p> Search<'s, 'a, 'p> {
    pub(super) fn new(
        join: &'s JoinSearch<'a, 'p>,
        members: &'s [JoinOrderMember],
        guidance: &'s Guidance,
        access_methods: &'s mut Vec<AccessMethod>,
        max_tasks: u64,
    ) -> Result<Self> {
        Ok(Search {
            join,
            members,
            guidance,
            memo: Memo::with_tables(members.len())?,
            tasks: Vec::new(),
            access_methods,
            join_order: Vec::with_capacity(members.len()),
            new_exprs: Vec::new(),
            tasks_done: 0,
            max_tasks,
            plans_costed: 0,
            root: None,
            limit_of_root: Cost(f64::INFINITY),
        })
    }

    /// Add the join of all tables, in no order, to the memo. This is the
    /// logical expression that the search starts from. Return its group. The
    /// statement must have two or more tables.
    pub(super) fn add_join_of_all_tables(&mut self) -> Result<GroupId> {
        let mut tables = TableMask::default();
        for table in 0..self.members.len() {
            tables.set(table)?;
        }
        self.memo.add_join_set_group(tables)
    }

    /// Find, for each table that can be the last table, the best plan of
    /// `group` that costs less than `limit`.
    ///
    /// Return `false` if the search stopped because it did the largest
    /// number of tasks that it can do. The memo then does not have the best
    /// plans.
    pub(super) fn optimize(&mut self, group: GroupId, limit: Cost) -> Result<bool> {
        if !self.search_group(group, limit)? {
            return Ok(false);
        }
        tracing::debug!(
            tables = self.members.len(),
            groups = self.memo.group_count(),
            expressions = self.memo.expr_count(),
            tasks = self.tasks_done,
            plans_costed = self.plans_costed,
            max_plans_costed = self.guidance.memo_size().costed_plans,
            "join search done"
        );
        Ok(true)
    }

    /// Do the tasks that find the best plans of `group` that cost less than
    /// `limit`. Return `false` if the search stopped because it did the
    /// largest number of tasks that it can do.
    fn search_group(&mut self, group: GroupId, limit: Cost) -> Result<bool> {
        self.root = Some(group);
        self.limit_of_root = limit;
        self.tasks.push(Task::OptimizeGroup {
            group,
            required: Required::EachLastTable,
            limit,
        });
        while let Some(task) = self.tasks.pop() {
            // The limit is a number of tasks and not a time, so the search
            // gives the same plan on each run (section 2.4 of the
            // monograph).
            if self.tasks_done >= self.max_tasks {
                self.tasks.clear();
                return Ok(false);
            }
            self.tasks_done += 1;
            match task {
                Task::OptimizeGroup {
                    group,
                    required,
                    limit,
                } => self.optimize_group(group, required, self.lowered(limit)),
                Task::ExploreGroup { group } => self.explore_group(group),
                Task::ExploreExpr { expr } => self.explore_expr(expr),
                Task::OptimizeExpr { expr, limit } => self.optimize_expr(expr, self.lowered(limit)),
                Task::Transform { expr, rule } => self.transform(expr, rule)?,
                Task::Implement { expr, rule, limit } => {
                    self.implement(expr, rule, self.lowered(limit))
                }
                Task::OptimizeInputs {
                    expr,
                    next_left_expr,
                    waited,
                    limit,
                } => self.optimize_inputs(expr, next_left_expr, waited, self.lowered(limit))?,
            }
        }
        Ok(true)
    }

    pub(super) fn tasks_done(&self) -> u64 {
        self.tasks_done
    }

    /// The access methods of the plans that the search keeps.
    pub(super) fn access_methods(&mut self) -> &mut Vec<AccessMethod> {
        self.access_methods
    }

    /// The best plan that joins only `tables`, as the first tables of a
    /// statement, if one costs less than `limit`. The stage of the bushy
    /// plans runs such a plan as a nested plan.
    ///
    /// The memo has the group of these tables when a join order of the
    /// search started with them. Its winners are then final for each limit
    /// up to the cost of the best plan of all tables, because that cost was
    /// the lowest limit of the search.
    ///
    /// Return `None` also if the search stopped because it did the largest
    /// number of tasks that it can do.
    pub(super) fn best_plan_of_tables(
        &mut self,
        tables: &TableMask,
        limit: Cost,
    ) -> Result<Option<JoinN>> {
        turso_debug_assert!(tables.count() > 1);
        let group = match self.memo.find_group(tables) {
            Some(group) => group,
            None => self.memo.add_join_set_group(tables.try_clone()?)?,
        };
        // The search of these tables has its own root: each better plan of
        // them lowers its limit.
        let root = self.root;
        let limit_of_root = self.limit_of_root;
        let has_ended = self.search_group(group, limit)?;
        self.root = root;
        self.limit_of_root = limit_of_root;
        Ok(if has_ended {
            self.best_plan(group, None, limit)
        } else {
            None
        })
    }

    /// The best plan of all tables: `quick_plan`, or a plan of the search for
    /// `group` that costs less than `quick_plan` and less than `limit`.
    ///
    /// Two plans of the search can cost the same. The order of the result
    /// rows of a statement without ORDER BY depends on the plan, so a fixed
    /// rule decides: the plan whose last table has the highest number in the
    /// FROM clause wins. [Search::join_table] decides between the plans of
    /// the tables before the last table in the same way. Thus tables that
    /// cost the same in each order keep the order of the statement. The rule
    /// is from this implementation. It makes the plan of a statement
    /// independent of the cost limit of the search, and thus of the quick
    /// plans.
    pub(super) fn best_plan(
        &self,
        group: GroupId,
        quick_plan: Option<JoinN>,
        limit: Cost,
    ) -> Option<JoinN> {
        let mut best_plan = quick_plan.as_ref();
        let mut best_plan_is_of_search = false;
        // The expressions of a group are in the order of their last table.
        for &expr in &self.memo.group(group).exprs {
            let Some(plan) = self.memo.plan(expr) else {
                continue;
            };
            let is_better = plan.cost < limit
                && best_plan.is_none_or(|best| {
                    plan.cost < best.cost || (best_plan_is_of_search && plan.cost == best.cost)
                });
            if is_better {
                best_plan = Some(plan);
                best_plan_is_of_search = true;
            }
        }
        best_plan.cloned()
    }

    /// The limit of a task that was made with `limit`: plans of all tables
    /// that the search found after it made the task can lower the limit.
    fn lowered(&self, limit: Cost) -> Cost {
        if self.limit_of_root < limit {
            self.limit_of_root
        } else {
            limit
        }
    }

    fn optimize_group(&mut self, group: GroupId, required: Required, limit: Cost) {
        if !self.memo.group(group).explored {
            // The best plan can come from each expression of the group, so
            // the rules make the expressions first.
            self.tasks.push(Task::OptimizeGroup {
                group,
                required,
                limit,
            });
            self.tasks.push(Task::ExploreGroup { group });
            return;
        }
        match required {
            Required::EachLastTable => {
                // The stack gives the tasks in the opposite order.
                for &expr in self.memo.group(group).exprs.iter().rev() {
                    self.tasks.push(Task::OptimizeExpr { expr, limit });
                }
            }
            Required::LastTable(table) => {
                if let Some(expr) = self.memo.expr_with_last_table(group, table) {
                    self.tasks.push(Task::OptimizeExpr { expr, limit });
                }
            }
        }
    }

    fn explore_group(&mut self, group: GroupId) {
        if self.memo.group(group).explored {
            return;
        }
        self.memo.group_mut(group).explored = true;
        for &expr in self.memo.group(group).exprs.iter().rev() {
            self.tasks.push(Task::ExploreExpr { expr });
        }
    }

    fn explore_expr(&mut self, expr: ExprId) {
        let applied_rules = self.memo.expr(expr).applied_rules;
        let mut moves: SmallVec<[&'static dyn TransformationRule; 2]> = SmallVec::new();
        for rule in TRANSFORMATION_RULES {
            if !applied_rules.contains(rule.id()) && rule.matches(&self.memo, expr) {
                moves.push(rule);
            }
        }
        // The stack gives the tasks in the opposite order, so the rule with
        // the largest promise goes last.
        moves.sort_by_key(|rule| rule.promise());
        for rule in moves {
            self.tasks.push(Task::Transform { expr, rule });
        }
    }

    fn transform(&mut self, expr: ExprId, rule: &'static dyn TransformationRule) -> Result<()> {
        self.memo.expr_mut(expr).applied_rules.insert(rule.id());
        let mut new_exprs = std::mem::take(&mut self.new_exprs);
        let applied = rule.apply(&mut self.memo, expr, self.guidance, &mut new_exprs);
        // A rule can match an expression that another rule made.
        for new_expr in new_exprs.drain(..).rev() {
            if TRANSFORMATION_RULES
                .iter()
                .any(|rule| rule.matches(&self.memo, new_expr))
            {
                self.tasks.push(Task::ExploreExpr { expr: new_expr });
            }
        }
        self.new_exprs = new_exprs;
        applied
    }

    fn optimize_expr(&mut self, expr: ExprId, limit: Cost) {
        if self.memo.expr(expr).winner.is_final_for(limit) {
            return;
        }
        match self.memo.expr(expr).op {
            LogicalOp::Get { .. } => self.tasks.push(Task::Implement {
                expr,
                rule: RuleId::ReadFirstTable,
                limit,
            }),
            LogicalOp::Join { left, .. } => {
                self.tasks.push(Task::Implement {
                    expr,
                    rule: RuleId::JoinTable,
                    limit,
                });
                // The plans of the join start from the plans of the left
                // input: one for each of its expressions.
                if !self.memo.group(left).explored {
                    self.tasks.push(Task::ExploreGroup { group: left });
                }
            }
            // No rule implements the join of tables in no order.
            LogicalOp::JoinSet => self.memo.set_searched(expr, limit),
        }
    }

    /// An implementation rule makes the physical expression of a logical
    /// expression. The two rules of this search make one physical expression
    /// each, and the cost function chooses its access method, so the search
    /// keeps no data for it: the next task costs it.
    fn implement(&mut self, expr: ExprId, rule: RuleId, limit: Cost) {
        turso_debug_assert!(match self.memo.expr(expr).op {
            LogicalOp::Get { .. } => rule == RuleId::ReadFirstTable,
            LogicalOp::Join { .. } => rule == RuleId::JoinTable,
            LogicalOp::JoinSet => false,
        });
        self.tasks.push(Task::OptimizeInputs {
            expr,
            next_left_expr: 0,
            waited: false,
            limit,
        });
    }

    fn optimize_inputs(
        &mut self,
        expr: ExprId,
        next_left_expr: u32,
        waited: bool,
        limit: Cost,
    ) -> Result<()> {
        match self.memo.expr(expr).op {
            LogicalOp::Get { table } => self.read_first_table(expr, table, limit),
            LogicalOp::Join { left, right } => {
                self.join_table(expr, left, right, next_left_expr, waited, limit)
            }
            LogicalOp::JoinSet => unreachable!("no rule implements a join in no order"),
        }
    }

    /// Cost the read of `table` as the first table of a plan.
    fn read_first_table(&mut self, expr: ExprId, table: usize, limit: Cost) -> Result<()> {
        let table_reference = &self.join.joined_tables[table];
        let group = self.memo.expr(expr).group;
        let output_rows = self.output_rows(group)?;
        let ready_where = ready_where_work(
            self.join.where_terms,
            &self.memo.group(group).tables,
            table,
            table_reference.internal_id,
        );
        self.join_order.clear();
        self.join_order.push(JoinOrderMember {
            table_id: table_reference.internal_id,
            original_idx: table,
            is_outer: false,
        });
        self.plans_costed += 1;
        self.tasks_done += MemoSize::TASKS_TO_COST_PLAN;
        let plan = join_lhs_and_rhs(
            self.join,
            None,
            JoinStep {
                lhs_mask: &TableMask::default(),
                ready_where: &ready_where,
                output_rows,
            },
            &self.join_order,
            self.access_methods,
            limit,
            Cost(f64::INFINITY),
        )?;
        if let Some(plan) = plan {
            self.memo.set_plan(expr, plan);
        }
        self.memo.set_searched(expr, limit);
        Ok(())
    }

    /// Cost the join of each plan of `left` with the table of `right`, and
    /// keep the best plan as the winner of `expr`.
    ///
    /// The plans of `left` are the winners of its expressions: the best plan
    /// for each last table. When the search did not look for one of them
    /// yet, this task starts that search and comes back after it.
    fn join_table(
        &mut self,
        expr: ExprId,
        left: GroupId,
        right: GroupId,
        mut next_left_expr: u32,
        mut waited: bool,
        limit: Cost,
    ) -> Result<()> {
        let rhs_table = self.memo.group(right).first_table();
        let group = self.memo.expr(expr).group;
        let output_rows = self.output_rows(group)?;
        // The terms that become ready are the same for each plan of the
        // left input.
        let ready_where = ready_where_work(
            self.join.where_terms,
            &self.memo.group(group).tables,
            rhs_table,
            self.join.joined_tables[rhs_table].internal_id,
        );
        while let Some(&left_expr) = self.memo.group(left).exprs.get(next_left_expr as usize) {
            // The join of the tables in no order has no plan. It is the last
            // expression of the group.
            let Some(lhs_last_table) = self.memo.last_table(left_expr) else {
                break;
            };
            if !self.memo.expr(left_expr).winner.is_final_for(limit) {
                turso_assert!(!waited, "the search of an input must give a result");
                self.tasks.push(Task::OptimizeInputs {
                    expr,
                    next_left_expr,
                    waited: true,
                    limit,
                });
                self.tasks.push(Task::OptimizeGroup {
                    group: left,
                    required: Required::LastTable(lhs_last_table),
                    limit,
                });
                return Ok(());
            }
            next_left_expr += 1;
            waited = false;
            let Some(lhs) = self.memo.plan(left_expr) else {
                continue;
            };
            // A join costs more than its left input. The plan of the left
            // input can cost more than the limit when the search found it
            // before a plan of all tables lowered the limit.
            if lhs.cost > limit {
                continue;
            }

            self.join_order.clear();
            self.join_order
                .extend(lhs.table_numbers().map(|table| self.members[table]));
            self.join_order.push(self.members[rhs_table]);

            // A plan below the limit replaces the winner if it does not
            // cost more. Plans with the same cost: the last one stays. Its
            // left input ends with a later table of the statement, as the
            // rule of [Search::best_plan] says.
            let replace_cost = self
                .memo
                .plan(expr)
                .map_or(Cost(f64::INFINITY), |winner| Cost(winner.cost.0.next_up()));
            let arena_len = self.access_methods.len();
            self.plans_costed += 1;
            self.tasks_done += MemoSize::TASKS_TO_COST_PLAN;
            let plan = join_lhs_and_rhs(
                self.join,
                Some(lhs),
                JoinStep {
                    lhs_mask: &self.memo.group(left).tables,
                    ready_where: &ready_where,
                    output_rows,
                },
                &self.join_order,
                self.access_methods,
                limit,
                replace_cost,
            )?;
            let Some(plan) = plan else {
                self.access_methods.truncate(arena_len);
                continue;
            };
            let is_better = plan.cost < limit
                && self
                    .memo
                    .plan(expr)
                    .is_none_or(|winner| plan.cost <= winner.cost);
            if is_better {
                // A plan of all tables with the same cost can still win: the
                // rule of [Search::best_plan] decides between them.
                if self.root == Some(group) {
                    self.limit_of_root = Cost(plan.cost.0.next_up());
                }
                self.memo.set_plan(expr, plan);
            } else {
                self.access_methods.truncate(arena_len);
            }
        }
        self.memo.set_searched(expr, limit);
        Ok(())
    }

    /// The [JoinStep::output_rows] of each plan of `group`.
    fn output_rows(&mut self, group: GroupId) -> Result<f64> {
        let cardinality = self.join.cardinality;
        let group = self.memo.group_mut(group);
        Ok(match group.rows {
            Some(rows) => rows,
            None => *group.rows.insert(cardinality.rows(&group.tables)?),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::translate::optimizer::{
        cascades::join_order_members,
        join::{plan_in_order, tests::with_join_search, TableOrderRules},
    };
    use crate::translate::plan::JoinType;

    /// What a search without a cost limit left in the memo.
    struct MemoSummary {
        /// For the tables of each group, the last table of each join of the
        /// group, and whether the join has a plan.
        groups: BTreeMap<Vec<usize>, Vec<(usize, bool)>>,
        /// The [Guidance::memo_size] of the search.
        size: MemoSize,
        /// The number of tasks that the search did.
        tasks: u64,
    }

    impl MemoSummary {
        /// The last tables of the joins of the group of `tables`. A set of
        /// tables that has no group has no joins.
        fn last_tables(&self, tables: &[usize]) -> Vec<usize> {
            self.groups
                .get(tables)
                .into_iter()
                .flatten()
                .map(|(table, _)| *table)
                .collect()
        }

        /// The last tables of the plans of the group of `tables`.
        fn last_tables_of_plans(&self, tables: &[usize]) -> Vec<usize> {
            self.groups
                .get(tables)
                .into_iter()
                .flatten()
                .filter(|(_, has_plan)| *has_plan)
                .map(|(table, _)| *table)
                .collect()
        }
    }

    /// [search_with_most_tasks] without a limit on the tasks.
    fn search_without_limit(
        join_types: &[Option<JoinType>],
        equal_columns: &[(usize, usize)],
    ) -> Result<MemoSummary> {
        let memo = search_with_most_tasks(join_types, equal_columns, u64::MAX)?;
        Ok(memo.expect("a search without a limit on its tasks ends"))
    }

    /// Search the plans of the statement that [with_join_search] makes from
    /// `join_types` and `equal_columns`. The tables have no statistics, so
    /// each join order costs the same and the search keeps each plan.
    ///
    /// Return `None` if the search stopped after `max_tasks` tasks.
    fn search_with_most_tasks(
        join_types: &[Option<JoinType>],
        equal_columns: &[(usize, usize)],
        max_tasks: u64,
    ) -> Result<Option<MemoSummary>> {
        with_join_search(join_types, &[], equal_columns, |join| {
            let members = join_order_members(join.joined_tables);
            let order_rules = TableOrderRules::new(join)?;
            let guidance = Guidance::new(&order_rules, &join.where_terms.table_connections, None)?;
            let size = guidance.memo_size();
            let mut access_methods = Vec::new();
            let mut search =
                Search::new(join, &members, &guidance, &mut access_methods, max_tasks)?;
            let all_tables = search.add_join_of_all_tables()?;
            if !search.optimize(all_tables, Cost(f64::MAX))? {
                assert_eq!(search.tasks_done(), max_tasks);
                return Ok(None);
            }

            let memo = &search.memo;
            let groups = memo
                .groups()
                .iter()
                .map(|group| {
                    let exprs = group
                        .exprs
                        .iter()
                        .filter_map(|expr| {
                            let last_table = memo.last_table(*expr)?;
                            Some((last_table, memo.plan(*expr).is_some()))
                        })
                        .collect();
                    (group.tables.iter().collect(), exprs)
                })
                .collect::<BTreeMap<Vec<usize>, Vec<(usize, bool)>>>();
            assert_eq!(groups.len(), memo.group_count());
            // The memo starts with the group of each table. The search does not
            // reach the group of a table that cannot be the first table.
            let first_tables = groups
                .iter()
                .filter(|(tables, _)| tables.len() == 2)
                .flat_map(|(tables, exprs)| {
                    let exprs = exprs.iter();
                    exprs.map(|(last_table, _)| tables[usize::from(tables[0] == *last_table)])
                })
                .collect::<std::collections::BTreeSet<usize>>();
            let is_reached =
                |tables: &[usize]| tables.len() > 1 || first_tables.contains(&tables[0]);
            let reached = || groups.iter().filter(|(tables, _)| is_reached(tables));
            // The search costs the read of a table one time, and a join one
            // time for each plan of its left input.
            let costed_plans = |tables: &[usize], last_table: usize| {
                let lhs: Vec<usize> = tables
                    .iter()
                    .copied()
                    .filter(|t| *t != last_table)
                    .collect();
                groups.get(&lhs).map_or(1, |exprs| exprs.len() as u64)
            };
            assert_eq!(
                size,
                MemoSize {
                    groups: reached().count() as u64,
                    plans: reached().map(|(_, exprs)| exprs.len() as u64).sum(),
                    costed_plans: reached()
                        .flat_map(|(tables, exprs)| {
                            let exprs = exprs.iter();
                            exprs.map(|(last_table, _)| costed_plans(tables, *last_table))
                        })
                        .sum(),
                }
            );
            assert!(search.tasks_done() <= size.max_tasks());
            Ok(Some(MemoSummary {
                groups,
                size,
                tasks: search.tasks_done(),
            }))
        })
    }

    /// The tables of a cross join can come in each order. A set of k tables
    /// has k last tables, so the memo of n tables has a group for each of the
    /// 2^n - 1 sets, and each table of a set is the last table of one join.
    #[test]
    fn memo_of_a_cross_join_has_each_left_deep_order() -> Result<()> {
        for num_tables in 2..=8usize {
            let memo = search_without_limit(&vec![None; num_tables], &[])?;
            assert_eq!(memo.groups.len(), (1 << num_tables) - 1);
            for (tables, exprs) in &memo.groups {
                assert_eq!(&memo.last_tables(tables), tables);
                assert!(
                    exprs.iter().all(|(_, has_plan)| *has_plan),
                    "tables {tables:?}: {exprs:?}"
                );
            }
        }
        Ok(())
    }

    /// The memo of a cross join of `n` tables has the largest size for `n`
    /// tables, and the search does nearly the largest number of tasks for
    /// this size.
    #[test]
    fn search_of_a_cross_join_does_the_most_tasks_of_its_memo_size() -> Result<()> {
        for num_tables in 2..=8u64 {
            let memo = search_without_limit(&vec![None; num_tables as usize], &[])?;
            assert_eq!(
                memo.size,
                MemoSize {
                    groups: (1 << num_tables) - 1,
                    plans: num_tables << (num_tables - 1),
                    // A join of k tables has k - 1 plans of its left input.
                    costed_plans: num_tables
                        + ((num_tables * (num_tables - 1)) << (num_tables - 2)),
                }
            );
            // No rule transforms the read of a table, and no join waits for
            // a join of all tables.
            let max_tasks = memo.size.max_tasks();
            assert_eq!(
                memo.tasks,
                max_tasks - 3 * num_tables,
                "{num_tables} tables"
            );
        }
        Ok(())
    }

    /// A search stops when it did the largest number of tasks that it can
    /// do.
    #[test]
    fn search_stops_at_its_task_limit() -> Result<()> {
        let tasks = search_without_limit(&[None; 4], &[])?.tasks;
        assert!(search_with_most_tasks(&[None; 4], &[], tasks)?.is_some());
        assert!(search_with_most_tasks(&[None; 4], &[], tasks - 1)?.is_none());
        Ok(())
    }

    /// `table_0 LEFT JOIN table_1 JOIN table_2`: table 0 comes before table
    /// 1, and table 2 can be at each position.
    #[test]
    fn memo_has_only_the_orders_that_a_left_join_permits() -> Result<()> {
        let memo = search_without_limit(
            &[None, Some(JoinType::LeftOuter), Some(JoinType::Inner)],
            &[],
        )?;
        assert_eq!(
            memo.groups.keys().cloned().collect::<Vec<_>>(),
            [
                vec![0],
                vec![0, 1],
                vec![0, 1, 2],
                vec![0, 2],
                vec![1],
                vec![2]
            ]
        );
        assert_eq!(memo.last_tables(&[0, 1]), [1]);
        assert_eq!(memo.last_tables(&[0, 2]), [0, 2]);
        assert_eq!(memo.last_tables(&[0, 1, 2]), [1, 2]);
        Ok(())
    }

    /// `table_0 JOIN table_1 ON table_1.key = table_0.key LEFT JOIN table_2
    /// ON table_2.key = table_0.key`: the predicate of the outer join reads
    /// only table 0. Thus table 2 can come before table 1, which is before
    /// it in the FROM clause.
    #[test]
    fn memo_has_the_outer_join_before_a_table_that_its_predicate_does_not_read() -> Result<()> {
        let memo = search_without_limit(
            &[None, Some(JoinType::Inner), Some(JoinType::LeftOuter)],
            &[(0, 1), (0, 2)],
        )?;
        assert_eq!(memo.last_tables(&[0, 2]), [2]);
        assert_eq!(memo.last_tables(&[0, 1]), [0, 1]);
        assert_eq!(memo.last_tables(&[0, 1, 2]), [1, 2]);
        assert_eq!(memo.last_tables(&[1, 2]), [] as [usize; 0]);
        Ok(())
    }

    /// `table_0.key = table_1.key AND table_1.key = table_2.key`: tables 0
    /// and 2 have no join condition, and table 1 has one with each of them.
    /// Thus the memo has no join of tables 0 and 2, and table 1 is not the
    /// last table of a plan of the three tables.
    #[test]
    fn memo_has_no_cross_join_that_is_not_necessary() -> Result<()> {
        let memo = search_without_limit(&[None; 3], &[(0, 1), (1, 2)])?;
        assert_eq!(memo.last_tables(&[0, 2]), [] as [usize; 0]);
        assert_eq!(memo.last_tables_of_plans(&[0, 1, 2]), [0, 2]);
        assert_eq!(memo.last_tables_of_plans(&[0, 1]), [0, 1]);
        assert_eq!(memo.last_tables_of_plans(&[1, 2]), [1, 2]);
        Ok(())
    }

    /// Two pairs of tables with a join condition in each pair, and no
    /// condition between the pairs: a plan joins one pair, then the other.
    /// The memo has the cross join of a pair with a table of the other pair,
    /// because no other table has a join condition with the pair.
    #[test]
    fn memo_has_the_cross_join_that_is_necessary() -> Result<()> {
        let memo = search_without_limit(&[None; 4], &[(0, 1), (2, 3)])?;
        assert_eq!(memo.last_tables(&[1, 2]), [] as [usize; 0]);
        assert_eq!(memo.last_tables_of_plans(&[0, 1]), [0, 1]);
        assert_eq!(memo.last_tables_of_plans(&[0, 1, 2]), [2]);
        assert_eq!(memo.last_tables_of_plans(&[0, 1, 2, 3]), [0, 1, 2, 3]);
        Ok(())
    }

    /// Each join order of a cross join of three tables of the same size
    /// costs the same. The plan in the order of the statement wins, with and
    /// without a quick plan with the same cost.
    #[test]
    fn best_plan_of_plans_with_the_same_cost_does_not_depend_on_the_search() -> Result<()> {
        with_join_search(&[None; 3], &[], &[], |join| {
            let members = join_order_members(join.joined_tables);
            let order_rules = TableOrderRules::new(join)?;
            let guidance = Guidance::new(&order_rules, &join.where_terms.table_connections, None)?;
            let mut access_methods = Vec::new();
            let written_plan = plan_in_order(join, &members, None, &mut access_methods)?
                .expect("a cross join has a plan in the written order");
            let mut search = Search::new(join, &members, &guidance, &mut access_methods, u64::MAX)?;
            let all_tables = search.add_join_of_all_tables()?;
            assert!(search.optimize(all_tables, Cost(f64::MAX))?);

            let no_limit = Cost(f64::MAX);
            let plan = search.best_plan(all_tables, None, no_limit);
            let plan = plan.expect("a search without a cost limit finds a plan");
            assert_eq!(plan.table_numbers().collect::<Vec<_>>(), [0, 1, 2]);
            assert_eq!(plan.cost, written_plan.cost);
            let plan = search.best_plan(all_tables, Some(written_plan), no_limit);
            let plan = plan.expect("the quick plan is a plan");
            assert_eq!(plan.table_numbers().collect::<Vec<_>>(), [0, 1, 2]);
            Ok(())
        })
    }

    /// A plan of all tables lowers the cost limit of the search, so the
    /// search does not cost each plan of the memo. `t0` has a join condition
    /// with each other table. A join order with the large `t4` before the
    /// small tables costs more than the best plan before it has all tables.
    #[test]
    fn plan_of_all_tables_lowers_the_cost_limit() -> Result<()> {
        let rows = [1_000.0, 2.0, 2.0, 2.0, 50_000.0];
        let equal_columns = [(0, 1), (0, 2), (0, 3), (0, 4)];
        with_join_search(&[None; 5], &rows, &equal_columns, |join| {
            let members = join_order_members(join.joined_tables);
            let order_rules = TableOrderRules::new(join)?;
            let guidance = Guidance::new(&order_rules, &join.where_terms.table_connections, None)?;
            let mut access_methods = Vec::new();
            let mut search = Search::new(join, &members, &guidance, &mut access_methods, u64::MAX)?;
            let all_tables = search.add_join_of_all_tables()?;
            assert!(search.optimize(all_tables, Cost(f64::MAX))?);
            assert!(search.limit_of_root < Cost(f64::MAX));
            assert!(
                u64::from(search.plans_costed) < guidance.memo_size().costed_plans,
                "{} of {} plans",
                search.plans_costed,
                guidance.memo_size().costed_plans
            );
            Ok(())
        })
    }
}
