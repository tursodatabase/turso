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

use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;

use crate::translate::optimizer::{
    access_method::AccessMethod,
    cost::Cost,
    join::{join_lhs_and_rhs, ready_where_work, JoinN, JoinSearch, JoinStep},
};
use crate::translate::plan::JoinOrderMember;
use crate::translate::planner::TableMask;
use crate::{turso_assert, turso_debug_assert, Result};

use super::memo::{ExprId, GroupId, LogicalOp, Memo};
use super::rules::{Guidance, RuleId, TransformationRule, TRANSFORMATION_RULES};

/// One search for the best plan that joins all tables of a statement.
pub(super) struct Search<'s, 'a, 'p> {
    /// The inputs of the cost functions.
    join: &'s JoinSearch<'a, 'p>,
    /// The member of each table in a join order.
    members: &'s [JoinOrderMember],
    guidance: &'s Guidance<'s>,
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
    /// The number of tasks that the search did.
    tasks_done: u64,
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
        guidance: &'s Guidance<'s>,
        access_methods: &'s mut Vec<AccessMethod>,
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
    pub(super) fn optimize(&mut self, group: GroupId, limit: Cost) -> Result<()> {
        self.tasks.push(Task::OptimizeGroup {
            group,
            required: Required::EachLastTable,
            limit,
        });
        while let Some(task) = self.tasks.pop() {
            self.tasks_done += 1;
            match task {
                Task::OptimizeGroup {
                    group,
                    required,
                    limit,
                } => self.optimize_group(group, required, limit),
                Task::ExploreGroup { group } => self.explore_group(group),
                Task::ExploreExpr { expr } => self.explore_expr(expr),
                Task::OptimizeExpr { expr, limit } => self.optimize_expr(expr, limit),
                Task::Transform { expr, rule } => self.transform(expr, rule)?,
                Task::Implement { expr, rule, limit } => self.implement(expr, rule, limit),
                Task::OptimizeInputs {
                    expr,
                    next_left_expr,
                    waited,
                    limit,
                } => self.optimize_inputs(expr, next_left_expr, waited, limit)?,
            }
        }
        tracing::debug!(
            tables = self.members.len(),
            groups = self.memo.group_count(),
            expressions = self.memo.expr_count(),
            tasks = self.tasks_done,
            "join search done"
        );
        Ok(())
    }

    /// The best plan of all tables: `written_plan`, or a plan of the search
    /// for `group` that costs less than `written_plan` and less than `limit`.
    pub(super) fn best_plan(
        &self,
        group: GroupId,
        written_plan: Option<JoinN>,
        limit: Cost,
    ) -> Option<JoinN> {
        // Two plans with different last tables can cost the same. The search
        // before this one kept the plans in a hash map with the last table
        // as the key, and the first plan in the order of the map won. The
        // order of the result rows of a statement without ORDER BY depends
        // on the plan, so the same map decides here.
        let mut plan_of_last_table: HashMap<usize, &JoinN> = HashMap::default();
        for &expr in &self.memo.group(group).exprs {
            if let (Some(plan), Some(last_table)) =
                (self.memo.plan(expr), self.memo.last_table(expr))
            {
                // That search put each better plan of a last table into the
                // map. A map can grow at each put, also when the key is
                // already there, and a map that grows changes its order.
                for _ in 0..self.memo.plan_changes(expr) {
                    plan_of_last_table.insert(last_table, plan);
                }
            }
        }
        let mut best_plan = written_plan;
        for plan in plan_of_last_table.into_values() {
            if limit <= plan.cost {
                continue;
            }
            if best_plan.as_ref().is_none_or(|best| plan.cost < best.cost) {
                best_plan = Some(plan.clone());
            }
        }
        best_plan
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

            self.join_order.clear();
            self.join_order
                .extend(lhs.table_numbers().map(|table| self.members[table]));
            self.join_order.push(self.members[rhs_table]);

            // A plan below the limit replaces the winner only if it costs
            // less. Plans with the same cost: the first one stays.
            let replace_cost = self
                .memo
                .plan(expr)
                .map_or(Cost(f64::INFINITY), |winner| winner.cost);
            let arena_len = self.access_methods.len();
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
                    .is_none_or(|winner| plan.cost < winner.cost);
            if is_better {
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
    use crate::ast::Operator;
    use crate::schema::{Schema, Type};
    use crate::stats::AnalyzeStats;
    use crate::translate::emitter::Resolver;
    use crate::translate::optimizer::{
        cardinality::JoinCardinality,
        cascades::join_order_members,
        constraints::constraints_from_where_clause,
        cost::{RowCountEstimate, TableRows},
        cost_params::DEFAULT_PARAMS,
        join::{
            tests::{
                _create_binary_expr, _create_btree_table, _create_column_expr, _create_column_list,
                _create_table_reference,
            },
            JoinPlanningContext, TableOrderRules, WhereTermsInfo,
        },
        multi_index::MultiIndexTableWork,
        AvailableIndexes,
    };
    use crate::translate::plan::{JoinInfo, JoinType, TableReferences};
    use crate::vdbe::builder::TableRefIdCounter;

    /// What a search without a cost limit left in the memo.
    struct MemoSummary {
        /// For the tables of each group, the last table of each join of the
        /// group, and whether the join has a plan.
        groups: BTreeMap<Vec<usize>, Vec<(usize, bool)>>,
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

    /// Search the plans of a statement with one table for each entry of
    /// `join_types`, in this order. `None` is the join type of a table after
    /// a comma. Each pair of `equal_columns` is a WHERE term that makes the
    /// columns of two tables equal. The search has no cost limit, so it
    /// keeps each plan.
    fn search_without_limit(
        join_types: &[Option<JoinType>],
        equal_columns: &[(usize, usize)],
    ) -> Result<MemoSummary> {
        let schema = Schema::default();
        let resolver = Resolver::empty_for_tests();
        let analyze_stats = AnalyzeStats::default();
        let available_indexes = AvailableIndexes::default();
        let mut table_ids = TableRefIdCounter::new();
        let joined_tables = join_types
            .iter()
            .enumerate()
            .map(|(table, join_type)| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{table}"),
                        _create_column_list(&["key"], Type::Integer),
                    ),
                    join_type.map(|join_type| JoinInfo {
                        join_type,
                        using: vec![],
                        no_reorder: false,
                        lateral: false,
                    }),
                    table_ids.next(),
                )
            })
            .collect::<Vec<_>>();
        let where_clause = equal_columns
            .iter()
            .map(|(first, second)| {
                _create_binary_expr(
                    _create_column_expr(joined_tables[*first].internal_id, 0, false),
                    Operator::Equals,
                    _create_column_expr(joined_tables[*second].internal_id, 0, false),
                )
            })
            .collect::<Vec<_>>();
        let table_references = TableReferences::new(joined_tables, vec![]);
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &schema,
            &DEFAULT_PARAMS,
            &resolver,
        )?;
        let joined_tables = table_references.joined_tables();
        let base_table_rows =
            vec![RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS); joined_tables.len()];
        let table_rows = base_table_rows
            .iter()
            .map(|rows| TableRows::new(*rows, &DEFAULT_PARAMS))
            .collect::<Vec<_>>();
        let multi_index_work = joined_tables
            .iter()
            .map(|_| MultiIndexTableWork::default())
            .collect::<Vec<_>>();
        let where_terms = WhereTermsInfo::new(
            &where_clause,
            &table_references,
            &[],
            &resolver,
            joined_tables.len(),
        )?;
        let planning_context = JoinPlanningContext {
            maybe_order_target: None,
            cost_limit: None,
            allow_automatic_index: resolver.automatic_index,
            resolver: &resolver,
            schema: &schema,
            analyze_stats: &analyze_stats,
            available_indexes: &available_indexes,
            table_references: &table_references,
            subqueries: &[],
            where_clause: &where_clause,
            params: &DEFAULT_PARAMS,
        };
        let cardinality = JoinCardinality::new(
            planning_context,
            joined_tables,
            &constraints,
            &base_table_rows,
            &[],
            1.0,
        )?;
        let join = JoinSearch {
            joined_tables,
            initial_input_cardinality: 1.0,
            planning_context,
            constraints: &constraints,
            base_table_rows: &base_table_rows,
            table_rows: &table_rows,
            multi_index_work: &multi_index_work,
            where_terms: &where_terms,
            index_method_candidates: &[],
            cardinality: &cardinality,
        };
        let members = join_order_members(joined_tables);
        let order_rules = TableOrderRules::new(joined_tables)?;
        let guidance = Guidance {
            order_rules: &order_rules,
            table_connections: &where_terms.table_connections,
        };
        let mut access_methods = Vec::new();
        let mut search = Search::new(&join, &members, &guidance, &mut access_methods)?;
        let all_tables = search.add_join_of_all_tables()?;
        search.optimize(all_tables, Cost(f64::MAX))?;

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
        Ok(MemoSummary { groups })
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
}
