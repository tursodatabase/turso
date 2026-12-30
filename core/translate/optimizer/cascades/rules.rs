//! The rules of the search.
//!
//! A transformation rule makes new logical expressions from an expression of
//! the memo. The new expressions give the same rows, so they go into the same
//! group. An implementation rule makes a plan for an expression. The search
//! in [super::search] holds the implementation rules, because they need the
//! cost functions.

use std::cell::Cell;
use std::collections::VecDeque;

use rustc_hash::FxHashMap as HashMap;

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
/// monograph calls this guidance (sections 2.3.1 and 2.3.2): it scopes the
/// search space, and it can "implement heuristics to reduce the search space
/// at the expression level". The search does not look at an expression that
/// is equivalent but that the guidance refuses.
///
/// The guidance is the sets of tables with which a join order can start,
/// and for each set the tables that can be its last table. A join order
/// obeys these rules:
///
/// - The [TableOrderRules] of the statement.
/// - No join without a join condition when another table has a join
///   condition with the tables before it: the plan that joins that table
///   first is nearly always better.
/// - The [Band], in a stage of the search of a large join.
///
/// [ExpandJoinSet] makes a join order from its last table to its first
/// table. A test of only the last table lets it make groups with which no
/// join order can start. An example is the two ends of a chain of join
/// conditions without the tables between them. Such a group gets no plan,
/// but the search does the tasks of the group, and of each group below it.
/// "Optimal Top-Down Join Enumeration" (DeHaan and Tompa, SIGMOD 2007),
/// sections 3.2 and 3.3, shows this cost of a top-down search, and the
/// solution: the search must divide a set of tables only into parts that
/// can have a plan. For left-deep join orders without cross joins, these
/// are the tables whose removal keeps the join graph of the set connected.
/// The rules of Turso also permit a cross join when no table has a join
/// condition, and they keep some tables before others, so this guidance
/// finds the sets with a walk from each possible first table. The walk
/// looks at each set one time. It is the count of the connected subgraphs
/// in "Adaptive Optimization of Very Large Join Queries" (Neumann and Radke,
/// SIGMOD 2018), figure 3, with the rules of Turso.
pub(super) struct Guidance {
    /// For each set of tables with which a join order can start, the tables
    /// of the set that can be the last of them.
    last_tables: HashMap<TableMask, TableMask>,
    size: MemoSize,
}

impl Guidance {
    /// The work to find one set of tables of the guidance, in tasks of the
    /// search. In a release build, the guidance executes about 1,000
    /// instructions for a set, and the search about 350 for a task.
    pub(super) const TASKS_OF_SET: u64 = 3;

    /// The guidance for the tables of `table_connections`: for each table,
    /// the tables that have a join condition with it. `band` is `None` when
    /// the search looks at each join order.
    pub(super) fn new(
        order_rules: &TableOrderRules,
        table_connections: &[TableMask],
        band: Option<&Band>,
    ) -> Result<Self> {
        let guidance = Self::with_limit(order_rules, table_connections, band, u64::MAX)?;
        Ok(guidance.expect("a guidance without a limit on the size of its memo"))
    }

    /// As [Guidance::new], but `None` if the guidance and the search of its
    /// memo can do more than `max_tasks` tasks. This function stops when it
    /// knows that, so its work is in proportion to `max_tasks` then. Neumann
    /// and Radke stop their count in the same way.
    pub(super) fn with_limit(
        order_rules: &TableOrderRules,
        table_connections: &[TableMask],
        band: Option<&Band>,
        max_tasks: u64,
    ) -> Result<Option<Self>> {
        let num_tables = table_connections.len();
        let mut last_tables: HashMap<TableMask, TableMask> = HashMap::default();
        let mut size = MemoSize {
            groups: 0,
            plans: 0,
            costed_plans: 0,
        };
        let is_too_large = |size: MemoSize| {
            let tasks_of_guidance = Self::TASKS_OF_SET.saturating_mul(size.groups);
            size.max_tasks().saturating_add(tasks_of_guidance) > max_tasks
        };
        // The sets whose next tables are not in `last_tables`. A set comes
        // out after each set with fewer tables, so its last tables are
        // complete then.
        let mut sets: VecDeque<TableMask> = VecDeque::new();
        let no_tables = TableMask::default();
        for table in 0..num_tables {
            if !order_rules.can_follow(&no_tables, table) {
                continue;
            }
            let mut tables = TableMask::default();
            tables.set(table)?;
            if num_tables > 1 && !band.is_none_or(|band| band.permits(&tables)) {
                continue;
            }
            // The group of one table has one expression, which reads the
            // table.
            size.groups += 1;
            size.plans += 1;
            size.costed_plans += 1;
            last_tables.insert(tables.try_clone()?, tables.try_clone()?);
            sets.push_back(tables);
        }
        while let Some(prefix) = sets.pop_front() {
            if is_too_large(size) {
                return Ok(None);
            }
            // The search costs a join one time for each plan of its left
            // input: one for each last table.
            let plans_of_prefix = last_tables.get(&prefix).map_or(0, TableMask::count) as u64;
            let has_connected_candidate =
                has_connected_legal_candidate(&prefix, num_tables, table_connections, order_rules);
            for table in 0..num_tables {
                if prefix.get(table) || !order_rules.can_follow(&prefix, table) {
                    continue;
                }
                if has_connected_candidate
                    && !tables_are_connected(&prefix, table, table_connections)
                {
                    continue;
                }
                let mut tables = prefix.try_clone()?;
                tables.set(table)?;
                if let Some(last_tables) = last_tables.get_mut(&tables) {
                    last_tables.set(table)?;
                } else {
                    // The band comes last: it then records only the sets
                    // that a search of each join order makes. The band is
                    // about the tables before a join, so not about the join
                    // of all tables.
                    let is_join_of_all_tables = tables.count() == num_tables;
                    if !is_join_of_all_tables && !band.is_none_or(|band| band.permits(&tables)) {
                        continue;
                    }
                    let mut last_table = TableMask::default();
                    last_table.set(table)?;
                    last_tables.insert(tables.try_clone()?, last_table);
                    size.groups += 1;
                    if !is_join_of_all_tables {
                        sets.push_back(tables);
                    }
                }
                size.plans += 1;
                size.costed_plans += plans_of_prefix;
            }
        }
        if is_too_large(size) {
            return Ok(None);
        }
        Ok(Some(Guidance { last_tables, size }))
    }

    /// The size of the memo of a search of each table with this guidance.
    /// With a band, the memo can be smaller: the band can refuse each join
    /// order that starts with a set of tables.
    pub(super) fn memo_size(&self) -> MemoSize {
        self.size
    }

    /// The tables that can be the last table of a join order of `tables`.
    /// There is none if no join order starts with `tables`.
    fn last_tables(&self, tables: &TableMask) -> impl Iterator<Item = usize> + '_ {
        self.last_tables.get(tables).into_iter().flatten()
    }
}

/// The size of the memo of a search.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct MemoSize {
    /// The number of groups that the search reaches.
    pub(super) groups: u64,
    /// The number of expressions that can have a plan: the reads of a table
    /// and the joins.
    pub(super) plans: u64,
    /// The number of plans that the search costs when no cost limit stops
    /// it: a join one time for each last table of its left input.
    pub(super) costed_plans: u64,
}

impl MemoSize {
    /// The largest number of tasks that the search does for one expression
    /// with a plan.
    const TASKS_OF_PLAN: u64 = 5;

    /// The work to cost one plan, in tasks. The search counts this work as
    /// tasks, so that the limit on its tasks is a limit on its work. In a
    /// release build, the search executes 3,400 to 4,300 instructions to
    /// cost a plan, and 300 to 400 for a task that costs no plan.
    pub(super) const TASKS_TO_COST_PLAN: u64 = 10;

    /// The largest number of tasks of a search with one cost limit whose
    /// memo has this size.
    ///
    /// The names of the tasks are those of Algorithm 2 of the monograph.
    /// The search explores a group one time, with an `ExplGrp`, an
    /// `ExplExpr` and an `ApplyRule` task. It looks for the plan of an
    /// expression one time, with an `OptExpr`, an `ApplyRule` and an
    /// `OptInputs` task. The join that needs this plan first waits for it,
    /// with an `OptGrp` task and one more `OptInputs` task. The three other
    /// tasks are for the group of all tables.
    pub(super) fn max_tasks(self) -> u64 {
        let tasks =
            (3 * self.groups).saturating_add(Self::TASKS_OF_PLAN.saturating_mul(self.plans));
        let cost_tasks = Self::TASKS_TO_COST_PLAN.saturating_mul(self.costed_plans);
        tasks.saturating_add(cost_tasks).saturating_add(3)
    }
}

/// The join orders that are near one join order.
///
/// A stage of the search of a large join looks only at these join orders.
/// The idea is Iterative Dynamic Programming (Kossmann and Stocker, ACM
/// Transactions on Database Systems, 2000), as "Adaptive Optimization of
/// Very Large Join Queries" (Neumann and Radke, SIGMOD 2018), section 4.3,
/// describes it: make a plan with a greedy algorithm, then make it better
/// with a more expensive algorithm that moves a table at most `k` places.
/// There, the expensive algorithm runs on the subtrees of a bushy plan. The
/// plans of Turso are left-deep, so a subtree is a set of first tables, and
/// the band is the limit on the places for the sets of first tables. This
/// form of the limit is from this implementation, not from a paper.
///
/// A set of `k` tables is in the band when it has the first `k - width`
/// tables of the join order, and no table after the first `k + width`
/// tables. A join order is in the band when the set of its first `k` tables
/// is in the band for each `k`. Thus a table of such a join order is at most
/// `width` places before or after its place in the join order of the band.
///
/// The number of sets of `k` tables in the band does not grow with the
/// number of tables of the join: at most `2 * width` tables can be in or out
/// of a set.
pub(super) struct Band {
    /// `prefixes[k]` has the first `k` tables of the join order.
    prefixes: Vec<TableMask>,
    width: usize,
    /// Whether the band refused a set of tables.
    refused: Cell<bool>,
}

impl Band {
    /// The band of `width` around the join order `tables`.
    pub(super) fn new(tables: impl Iterator<Item = usize>, width: usize) -> Result<Self> {
        let mut prefix = TableMask::default();
        let mut prefixes = vec![prefix.try_clone()?];
        for table in tables {
            prefix.set(table)?;
            prefixes.push(prefix.try_clone()?);
        }
        Ok(Band {
            prefixes,
            width,
            refused: Cell::new(false),
        })
    }

    /// Whether the band refused a set of tables since its start. If not,
    /// the band did not limit the search.
    pub(super) fn refused_tables(&self) -> bool {
        self.refused.get()
    }

    fn permits(&self, tables: &TableMask) -> bool {
        let count = tables.count();
        let num_tables = self.prefixes.len() - 1;
        let necessary = &self.prefixes[count.saturating_sub(self.width)];
        let possible = &self.prefixes[(count + self.width).min(num_tables)];
        let is_in_band =
            tables.contains_all_set_bits_of(necessary) && possible.contains_all_set_bits_of(tables);
        if !is_in_band {
            self.refused.set(true);
        }
        is_in_band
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
        for table in guidance.last_tables(&tables) {
            let mut lhs = tables.try_clone()?;
            lhs.clear(table);
            let left = match memo.find_group(&lhs) {
                Some(left) => left,
                None => memo.add_join_set_group(lhs)?,
            };
            new_exprs.push(memo.add_join(group, left, memo.table_group(table)));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alloc::TursoIteratorExt;
    use crate::translate::optimizer::join::tests::with_join_search;
    use crate::translate::plan::JoinType;

    fn tables(tables: &[usize]) -> TableMask {
        let tables = tables.iter().copied().try_collect();
        tables.expect("the memory for a set of tables")
    }

    /// The band of width 1 around the join order 3, 1, 0, 2. A table of a
    /// join order in the band is at most one place from its place in this
    /// join order.
    #[test]
    fn band_has_the_first_tables_of_the_join_orders_near_its_join_order() -> Result<()> {
        let band = Band::new([3, 1, 0, 2].into_iter(), 1)?;
        // The first table is one of the first two tables of the join order.
        assert!(band.permits(&tables(&[3])));
        assert!(band.permits(&tables(&[1])));
        assert!(!band.refused_tables());
        assert!(!band.permits(&tables(&[0])));
        assert!(band.refused_tables());
        // The first two tables are the first table of the join order, and
        // one of the two tables after it.
        assert!(band.permits(&tables(&[3, 1])));
        assert!(band.permits(&tables(&[3, 0])));
        assert!(!band.permits(&tables(&[3, 2])));
        assert!(!band.permits(&tables(&[1, 0])));
        // The first three tables are the first two tables of the join order,
        // and one more table.
        assert!(band.permits(&tables(&[3, 1, 0])));
        assert!(band.permits(&tables(&[3, 1, 2])));
        assert!(!band.permits(&tables(&[3, 0, 2])));
        assert!(band.permits(&tables(&[0, 1, 2, 3])));
        Ok(())
    }

    /// The guidance of the statement that [with_join_search] makes, with a
    /// table for each entry of `join_types`.
    fn guidance(
        join_types: &[Option<JoinType>],
        equal_columns: &[(usize, usize)],
        band: Option<&Band>,
        max_tasks: u64,
    ) -> Result<Option<Guidance>> {
        with_join_search(join_types, &[], equal_columns, |join| {
            Guidance::with_limit(
                &TableOrderRules::new(join.joined_tables)?,
                &join.where_terms.table_connections,
                band,
                max_tasks,
            )
        })
    }

    fn last_tables(guidance: &Guidance, set: &[usize]) -> Vec<usize> {
        guidance.last_tables(&tables(set)).collect()
    }

    /// `t0.key = t1.key AND t1.key = t2.key AND t2.key = t3.key`: a join
    /// order starts with tables that are next to each other in this chain.
    /// The search with a test of only the last table also made the groups of
    /// `{0, 2}`, `{0, 3}`, `{1, 3}`, `{0, 1, 3}` and `{0, 2, 3}`.
    #[test]
    fn guidance_of_a_chain_has_only_the_sets_that_start_a_join_order() -> Result<()> {
        let guidance = guidance(&[None; 4], &[(0, 1), (1, 2), (2, 3)], None, u64::MAX)?;
        let guidance = guidance.expect("a guidance without a limit");
        assert_eq!(
            guidance.memo_size(),
            MemoSize {
                // 4 sets of 1 table, 3 of 2 tables, 2 of 3 tables, and the
                // set of all tables.
                groups: 10,
                // A set of 2 or more tables has a join for each of its two
                // ends.
                plans: 4 + 2 * 6,
                // The left input of a join of 2 tables has 1 plan, and that
                // of a join of more tables has 2 plans.
                costed_plans: 4 + 3 * 2 + 3 * 4,
            }
        );
        assert_eq!(last_tables(&guidance, &[1]), [1]);
        assert_eq!(last_tables(&guidance, &[1, 2]), [1, 2]);
        assert_eq!(last_tables(&guidance, &[0, 1, 2]), [0, 2]);
        assert_eq!(last_tables(&guidance, &[0, 1, 2, 3]), [0, 3]);
        assert_eq!(last_tables(&guidance, &[0, 2]), [] as [usize; 0]);
        assert_eq!(last_tables(&guidance, &[0, 1, 3]), [] as [usize; 0]);
        Ok(())
    }

    /// The guidance with a limit is there only when the guidance and the
    /// search of its memo do at most that many tasks.
    #[test]
    fn guidance_stops_when_its_memo_is_too_large() -> Result<()> {
        let size = guidance(&[None; 5], &[], None, u64::MAX)?
            .expect("a guidance without a limit")
            .memo_size();
        let tasks = size.max_tasks() + Guidance::TASKS_OF_SET * size.groups;
        assert!(guidance(&[None; 5], &[], None, tasks)?.is_some());
        assert!(guidance(&[None; 5], &[], None, tasks - 1)?.is_none());
        Ok(())
    }

    /// The guidance of a cross join of four tables, with the band of width 1
    /// around the join order 3, 1, 0, 2.
    #[test]
    fn guidance_with_a_band_has_only_the_sets_of_the_band() -> Result<()> {
        let band = Band::new([3, 1, 0, 2].into_iter(), 1)?;
        let guidance = guidance(&[None; 4], &[], Some(&band), u64::MAX)?;
        let guidance = guidance.expect("a guidance without a limit");
        assert!(band.refused_tables());
        assert_eq!(guidance.memo_size().groups, 7);
        assert_eq!(last_tables(&guidance, &[3]), [3]);
        assert_eq!(last_tables(&guidance, &[1]), [1]);
        assert_eq!(last_tables(&guidance, &[0]), [] as [usize; 0]);
        assert_eq!(last_tables(&guidance, &[1, 3]), [1, 3]);
        assert_eq!(last_tables(&guidance, &[0, 3]), [0]);
        assert_eq!(last_tables(&guidance, &[0, 1]), [] as [usize; 0]);
        assert_eq!(last_tables(&guidance, &[0, 1, 3]), [0, 1]);
        assert_eq!(last_tables(&guidance, &[1, 2, 3]), [2]);
        assert_eq!(last_tables(&guidance, &[0, 1, 2, 3]), [0, 2]);
        Ok(())
    }
}
