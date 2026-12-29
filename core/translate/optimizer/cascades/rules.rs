//! The rules of the search.
//!
//! A transformation rule makes new logical expressions from an expression of
//! the memo. The new expressions give the same rows, so they go into the same
//! group. An implementation rule makes a plan for an expression. The search
//! in [super::search] holds the implementation rules, because they need the
//! cost functions.

use crate::alloc::TryClone;
use crate::translate::optimizer::join::{
    has_connected_legal_candidate, tables_are_connected, TableOrderRules,
};
use crate::translate::planner::TableMask;
use crate::Result;

use super::memo::{ExprId, LogicalOp, Memo};

/// The name of a rule. Its number is its bit in a [RuleSet].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RuleId {
    /// The transformation rule [ExpandJoinSet].
    ExpandJoinSet,
    /// The implementation rule that reads a table as the first table of a
    /// plan.
    ReadFirstTable,
    /// The implementation rule that joins a table to the plan of the tables
    /// before it. The cost function chooses between a loop with a scan or a
    /// seek, a hash join and an index method.
    JoinTable,
}

/// A set of rules. Each expression has one: the rules that the search
/// applied to the expression, and must not apply again (section 2.3.2 of
/// the monograph).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct RuleSet(u32);

impl RuleSet {
    pub(super) fn contains(self, rule: RuleId) -> bool {
        self.0 & (1 << rule as u32) != 0
    }

    pub(super) fn insert(&mut self, rule: RuleId) {
        self.0 |= 1 << rule as u32;
    }
}

/// What limits the expressions that the transformation rules make. The
/// monograph calls this guidance: the search does not look at an expression
/// that is equivalent but that the guidance refuses.
pub(super) struct Guidance<'s> {
    /// The tables that an outer join, a semi join or an anti join keeps
    /// before other tables.
    pub(super) order_rules: &'s TableOrderRules,
    /// For each table, the tables that have a join condition with it.
    pub(super) table_connections: &'s [TableMask],
}

impl Guidance<'_> {
    /// Whether the rules make the join of `lhs` with `table`. `tables` is
    /// `lhs` and `table`.
    fn permits_last_table(&self, tables: &TableMask, lhs: &TableMask, table: usize) -> bool {
        // The join gives the rows of the group only when `table` can come
        // after each other table of the group.
        if !self.order_rules.can_be_last(tables, table) {
            return false;
        }
        // No join without a join condition when another table has a join
        // condition with the tables of `lhs`: the plan that joins that table
        // first is nearly always better.
        tables_are_connected(lhs, table, self.table_connections)
            || !has_connected_legal_candidate(
                lhs,
                self.table_connections.len(),
                self.table_connections,
                self.order_rules,
            )
    }
}

/// A rule that makes logical expressions for the group of an expression.
pub(super) trait TransformationRule: Sync {
    fn id(&self) -> RuleId;

    /// Whether the operator of `expr` matches the pattern of the rule. This
    /// is `CheckPattern` in the monograph.
    fn matches(&self, memo: &Memo, expr: ExprId) -> bool;

    /// The search applies the rule with the largest promise first (section
    /// 2.3.2 of the monograph).
    fn promise(&self) -> u32;

    /// Add the expressions that the rule makes from `expr` to the memo, and
    /// their positions to `new_exprs`.
    fn apply(
        &self,
        memo: &mut Memo,
        expr: ExprId,
        guidance: &Guidance,
        new_exprs: &mut Vec<ExprId>,
    ) -> Result<()>;
}

/// The transformation rules of the search.
pub(super) static TRANSFORMATION_RULES: [&dyn TransformationRule; 1] = [&ExpandJoinSet];

/// `JoinSet(S) → JoinSet(S - {T}) ⋈ T`, for each table `T` of `S` that can be
/// the last table of a join order.
///
/// The left input is the join of the other tables in no order, so the same
/// rule orders them when a plan needs them. Thus the rule makes each
/// left-deep join order, and it makes each expression one time. The
/// monograph calls a rule that changes the shape of an expression this much
/// in one move a macro rule (section 2.4), and a rule that gives all its
/// results in one application a function rule (section 2.3.1).
///
/// Rules that change places of two inputs, such as the rules for linear join
/// trees of Pellenkoft, Galindo-Legaria and Kersten (VLDB 1997), make the
/// same join orders. But they reach some join orders only through a cross
/// join that the search does not use, so they must make each such cross join
/// too. This rule makes only the joins that the guidance permits.
struct ExpandJoinSet;

impl TransformationRule for ExpandJoinSet {
    fn id(&self) -> RuleId {
        RuleId::ExpandJoinSet
    }

    fn matches(&self, memo: &Memo, expr: ExprId) -> bool {
        memo.expr(expr).op == LogicalOp::JoinSet
    }

    fn promise(&self) -> u32 {
        1
    }

    fn apply(
        &self,
        memo: &mut Memo,
        expr: ExprId,
        guidance: &Guidance,
        new_exprs: &mut Vec<ExprId>,
    ) -> Result<()> {
        let group = memo.expr(expr).group;
        let tables = memo.group(group).tables.try_clone()?;
        for table in tables.iter() {
            let mut lhs = tables.try_clone()?;
            lhs.clear(table);
            if !guidance.permits_last_table(&tables, &lhs, table) {
                continue;
            }
            let left = match memo.find_group(&lhs) {
                Some(left) => left,
                None => memo.add_join_set_group(lhs)?,
            };
            new_exprs.push(memo.add_join(group, left, memo.table_group(table)));
        }
        Ok(())
    }
}
