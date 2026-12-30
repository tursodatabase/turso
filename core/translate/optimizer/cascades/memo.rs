//! The memo of the search: the groups, their logical expressions and the best
//! plan of each expression.
//!
//! Section 2.2.1 of "Extensible Query Optimizers in Practice" (Ding,
//! Narasayya and Chaudhuri, 2024) describes the memo: each class of
//! equivalent expressions is a group, and an expression is an operator that
//! has groups as its inputs. Thus the memo holds the join of a set of tables
//! one time, for all the join orders that start with these tables.

use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;

use crate::alloc::TryClone;
use crate::translate::optimizer::{cost::Cost, join::JoinN};
use crate::translate::planner::TableMask;
use crate::{turso_debug_assert, Result};

use super::rules::RuleSet;

/// The position of a group in the memo.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct GroupId(u32);

/// The position of a logical expression in the memo.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct ExprId(u32);

/// The operator of a logical expression. The inputs of an operator are
/// groups: each expression of an input group can be the input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LogicalOp {
    /// Read the table with this number in the FROM clause.
    Get { table: usize },
    /// Join the tables of the group, in no order. A group of two or more
    /// tables starts with this expression, and a transformation rule makes
    /// the joins with an order from it. No plan implements it.
    JoinSet,
    /// Join the rows of `left` with the rows of `right`. In a plan, the
    /// tables of `left` come before the tables of `right`.
    Join { left: GroupId, right: GroupId },
}

/// A logical expression of a group.
pub(super) struct LogicalExpr {
    pub(super) op: LogicalOp,
    pub(super) group: GroupId,
    /// The transformation rules that the search applied to this expression.
    /// The monograph (section 2.3.2) keeps a bitmap for each expression for
    /// this purpose.
    pub(super) applied_rules: RuleSet,
    /// What the search knows about the best plan of this expression.
    pub(super) winner: Winner,
}

/// The best plan of a logical expression.
///
/// The cost of a join step depends on the last table of the plan before it,
/// for example because a hash join builds its table from that table. Thus
/// the last table is a physical property of a plan, and the memo keeps the
/// best plan for each last table of a group. System R kept the best plan
/// for each interesting order for the same reason, and the physical
/// properties of Volcano and Cascades are the general form of an interesting
/// order (sections 1.2 and 2.2.1 of the monograph). An expression of a group
/// has one last table, so the memo keeps the best plan with the expression.
///
/// The winner also records the cost limit of a search that found no plan,
/// so that the search does not look again for a plan below that limit.
/// "Exploiting Upper and Lower Bounds in Top-Down Query Optimization"
/// (Shapiro and others, IDEAS 2001), figure 4, calls the place of these
/// results the winner's circle of a group.
#[derive(Clone, Copy, Default)]
pub(super) struct Winner {
    /// The best plan, as a position in the plans of the memo.
    plan: Option<u32>,
    /// How many plans were the best plan, one after the other.
    plan_changes: u32,
    /// The search looked at each plan of the expression that costs less than
    /// this limit. It is `None` before the first search.
    searched_limit: Option<Cost>,
}

impl Winner {
    /// Whether a search with this cost limit can find nothing new. A plan
    /// below an earlier limit is the best plan for each limit.
    pub(super) fn is_final_for(&self, limit: Cost) -> bool {
        self.plan.is_some()
            || self
                .searched_limit
                .is_some_and(|searched| searched >= limit)
    }
}

/// A set of logical expressions that give the same rows: the joins of one
/// set of tables.
pub(super) struct Group {
    /// The tables that the expressions of the group join.
    pub(super) tables: TableMask,
    /// The expressions of the group: the joins in the order of their last
    /// table, then the join of the tables in no order. The search costs the
    /// plans of a group in this order, so the order decides which of two
    /// plans with the same cost wins.
    pub(super) exprs: SmallVec<[ExprId; 4]>,
    /// Whether the search started the transformation rules for the
    /// expressions of the group.
    pub(super) explored: bool,
    /// The estimate of the number of rows that each expression of the group
    /// gives. This is a logical property of the group (section 2.1 of the
    /// monograph). The search estimates it when the first plan of the group
    /// needs it.
    pub(super) rows: Option<f64>,
}

impl Group {
    /// The table with the lowest number in the group.
    pub(super) fn first_table(&self) -> usize {
        self.tables
            .iter()
            .next()
            .expect("a group has one table or more")
    }
}

/// The groups and expressions that the search made.
pub(super) struct Memo {
    groups: Vec<Group>,
    exprs: Vec<LogicalExpr>,
    /// The group of each set of tables. This is `GetGroup` in the monograph:
    /// two joins are in the same group when they join the same tables.
    group_of_tables: HashMap<TableMask, GroupId>,
    /// The plans of the winners.
    plans: Vec<JoinN>,
}

impl Memo {
    /// A memo with one group for each table. The group of a table has the
    /// number of the table as its position.
    pub(super) fn with_tables(num_tables: usize) -> Result<Self> {
        let mut memo = Memo {
            groups: Vec::with_capacity(num_tables),
            exprs: Vec::with_capacity(num_tables),
            group_of_tables: HashMap::default(),
            plans: Vec::new(),
        };
        for table in 0..num_tables {
            let mut tables = TableMask::default();
            tables.set(table)?;
            let group = memo.add_group(tables)?;
            memo.add_expr(group, LogicalOp::Get { table });
        }
        Ok(memo)
    }

    pub(super) fn table_group(&self, table: usize) -> GroupId {
        GroupId(table as u32)
    }

    pub(super) fn group(&self, group: GroupId) -> &Group {
        &self.groups[group.0 as usize]
    }

    pub(super) fn group_mut(&mut self, group: GroupId) -> &mut Group {
        &mut self.groups[group.0 as usize]
    }

    pub(super) fn expr(&self, expr: ExprId) -> &LogicalExpr {
        &self.exprs[expr.0 as usize]
    }

    pub(super) fn expr_mut(&mut self, expr: ExprId) -> &mut LogicalExpr {
        &mut self.exprs[expr.0 as usize]
    }

    /// The group that joins `tables`, if the memo has it.
    pub(super) fn find_group(&self, tables: &TableMask) -> Option<GroupId> {
        self.group_of_tables.get(tables).copied()
    }

    /// Add the group that joins `tables`, two or more, with the join of the
    /// tables in no order as its expression. The memo must not have the
    /// group.
    pub(super) fn add_join_set_group(&mut self, tables: TableMask) -> Result<GroupId> {
        turso_debug_assert!(tables.count() > 1);
        let group = self.add_group(tables)?;
        self.add_expr(group, LogicalOp::JoinSet);
        Ok(group)
    }

    /// Add the join of `left` and `right` to `group`. The memo must not have
    /// the expression.
    pub(super) fn add_join(&mut self, group: GroupId, left: GroupId, right: GroupId) -> ExprId {
        self.add_expr(group, LogicalOp::Join { left, right })
    }

    /// The last table of the plans of `expr`, if `expr` can have a plan. The
    /// right input of a join must be a table.
    pub(super) fn last_table(&self, expr: ExprId) -> Option<usize> {
        match self.expr(expr).op {
            LogicalOp::Get { table } => Some(table),
            LogicalOp::JoinSet => None,
            LogicalOp::Join { right, .. } => {
                turso_debug_assert!(self.group(right).tables.count() == 1);
                Some(self.group(right).first_table())
            }
        }
    }

    /// The expression of `group` whose plans have `table` as the last table.
    pub(super) fn expr_with_last_table(&self, group: GroupId, table: usize) -> Option<ExprId> {
        let exprs = &self.group(group).exprs;
        let position = exprs
            .binary_search_by_key(&(table as u32), |expr| self.right_input_position(*expr))
            .ok()?;
        Some(exprs[position])
    }

    /// The best plan of `expr`, if the search found one.
    pub(super) fn plan(&self, expr: ExprId) -> Option<&JoinN> {
        self.expr(expr)
            .winner
            .plan
            .map(|plan| &self.plans[plan as usize])
    }

    /// Make `plan` the best plan of `expr`.
    pub(super) fn set_plan(&mut self, expr: ExprId, plan: JoinN) {
        match self.expr(expr).winner.plan {
            Some(position) => self.plans[position as usize] = plan,
            None => {
                self.plans.push(plan);
                self.expr_mut(expr).winner.plan = Some(self.plans.len() as u32 - 1);
            }
        }
        self.expr_mut(expr).winner.plan_changes += 1;
    }

    /// How many plans were the best plan of `expr`, one after the other.
    pub(super) fn plan_changes(&self, expr: ExprId) -> u32 {
        self.expr(expr).winner.plan_changes
    }

    /// Record that the search looked at each plan of `expr` that costs less
    /// than `limit`.
    pub(super) fn set_searched(&mut self, expr: ExprId, limit: Cost) {
        let winner = &mut self.expr_mut(expr).winner;
        if winner
            .searched_limit
            .is_none_or(|searched| searched < limit)
        {
            winner.searched_limit = Some(limit);
        }
    }

    pub(super) fn group_count(&self) -> usize {
        self.groups.len()
    }

    pub(super) fn expr_count(&self) -> usize {
        self.exprs.len()
    }

    #[cfg(test)]
    pub(super) fn groups(&self) -> &[Group] {
        &self.groups
    }

    fn add_group(&mut self, tables: TableMask) -> Result<GroupId> {
        let group = GroupId(self.groups.len() as u32);
        let previous = self.group_of_tables.insert(tables.try_clone()?, group);
        turso_debug_assert!(
            previous.is_none(),
            "the memo has one group for a set of tables"
        );
        self.groups.push(Group {
            tables,
            exprs: SmallVec::new(),
            explored: false,
            rows: None,
        });
        Ok(group)
    }

    fn add_expr(&mut self, group: GroupId, op: LogicalOp) -> ExprId {
        let expr = ExprId(self.exprs.len() as u32);
        self.exprs.push(LogicalExpr {
            op,
            group,
            applied_rules: RuleSet::default(),
            winner: Winner::default(),
        });
        let key = self.right_input_position(expr);
        let position = self
            .group(group)
            .exprs
            .partition_point(|other| self.right_input_position(*other) < key);
        self.group_mut(group).exprs.insert(position, expr);
        expr
    }

    /// The position of `expr` in the order of the expressions of its group.
    ///
    /// For a join, this is the position of the group of the right input. The
    /// group of a table has the number of the table as its position, so for
    /// a table this is the number of the last table of the plans of `expr`.
    /// The read of a table gives the number of that table. The join of the
    /// tables in no order comes last.
    fn right_input_position(&self, expr: ExprId) -> u32 {
        match self.expr(expr).op {
            LogicalOp::Join { right, .. } => right.0,
            LogicalOp::Get { table } => table as u32,
            LogicalOp::JoinSet => u32::MAX,
        }
    }
}
