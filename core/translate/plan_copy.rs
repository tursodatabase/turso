//! A copy of a bound query that has table IDs of its own.
//!
//! The body of a CTE is bound one time, and two uses of the CTE can be open at the same time, as
//! in `FROM c x, c y`. Cursors are found by table ID, so each use needs new IDs.

use crate::ast::{self, Expr, TableInternalId, Typed, Unresolved};
use crate::schema::{FromClauseSubquery, Table};
use crate::sync::Arc;
use crate::translate::bind::BindContext;
use crate::translate::emitter::Resolver;
use crate::translate::expand::BoundCte;
use crate::translate::expr::{walk_expr_mut, WalkControl};
use crate::translate::plan::{
    plan_has_outer_scope_dependency, Aggregate, Distinctness, GroupBy, JoinOrderMember, JoinOrigin,
    JoinedTable, NonFromClauseSubquery, Operation, Plan, RecursiveCtePlan, Scan, SelectPlan,
    SubqueryState, WhereTerm, WhereTermOrigin, Window, WindowFunction,
};
use crate::translate::select::BoundSelectClauses;
use crate::Result;
use rustc_hash::FxHashMap as HashMap;

/// Returns the table for one more use of `cte`. `is_read_again` is false for the first use.
/// Fails when the uses of a CTE must share rows that depend on a row of an outer query.
#[inline(never)]
pub(super) fn copy_bound_cte(
    cte: &BoundCte,
    is_read_again: bool,
    resolver: &Resolver,
    binder: &mut BindContext<'_>,
) -> Result<Box<JoinedTable>> {
    let mut table = cte.table.clone();
    let mut copy = PlanCopy {
        cte,
        is_read_again,
        binder,
        levels_down: cte.remaining_query_depth - resolver.remaining_query_depth(),
        table_ids: HashMap::default(),
        cte_ids: HashMap::default(),
        shares_rows_of_an_outer_row: false,
    };
    copy.table(&mut table);
    if copy.shares_rows_of_an_outer_row {
        return Err(crate::LimboError::NotSupported(
            "a WITH query that is used more than once, calls a volatile function and reads an \
             outer query"
                .to_string(),
        ));
    }
    let ids = copy.table_ids;
    for (old, new) in &ids {
        if let Some(affinities) = resolver.subqueries.row_value(*old) {
            resolver.subqueries.insert_row_value(*new, affinities);
        }
    }
    resolver.typing.copy_facts_of_tables(&ids);
    Ok(table)
}

/// Changes the parts of a cloned query that must differ from the original.
///
/// Each method lists all fields of its struct, so a new field does not compile until someone
/// decides here whether it holds an ID.
struct PlanCopy<'a, 'b> {
    cte: &'a BoundCte,
    /// The body is computed for another use of the CTE too.
    is_read_again: bool,
    binder: &'a mut BindContext<'b>,
    /// How many levels of queries the use is below the WITH clause.
    levels_down: usize,
    /// The new ID of each table and subquery of the body.
    table_ids: HashMap<TableInternalId, TableInternalId>,
    /// The new ID of each CTE that the body defines.
    cte_ids: HashMap<usize, usize>,
    /// The uses of `cte`, or of a CTE that its body reads, must share rows, and those rows depend
    /// on a row of an outer query. The rows are stored one time for the statement, so the
    /// statement cannot run.
    shares_rows_of_an_outer_row: bool,
}

impl PlanCopy<'_, '_> {
    /// Replaces the ID of a table or subquery of the body. A table of an enclosing query keeps its
    /// ID.
    fn table_id(&mut self, id: &mut TableInternalId) {
        assert!(
            *id < self.cte.table_ids.end,
            "the body of a CTE reads only its own tables and those of enclosing queries"
        );
        if self.cte.table_ids.contains(id) {
            *id = *self
                .table_ids
                .entry(*id)
                .or_insert_with(|| self.binder.table_reference_counter.next());
        }
    }

    fn cte_id(&mut self, id: &mut usize) {
        if self.cte.cte_ids.contains(id) {
            *id = *self
                .cte_ids
                .entry(*id)
                .or_insert_with(|| self.binder.alloc_cte_id());
        }
    }

    fn table(&mut self, table: &mut JoinedTable) {
        let JoinedTable {
            op,
            unmatched_right_rows_plan: _,
            table,
            identifier: _,
            has_alias: _,
            internal_id,
            join_info: _,
            col_used_mask: _,
            column_use_counts: _,
            expression_index_usages,
            namespace: _,
            indexed: _,
            plan_estimate: _,
            row_filter,
            permissions: _,
        } = table;
        self.table_id(internal_id);
        match op {
            Operation::Scan(Scan::VirtualTable {
                idx_num: _,
                idx_str: _,
                constraints,
            }) => self.exprs(constraints),
            Operation::Scan(
                Scan::BTreeTable { .. } | Scan::Subquery { .. } | Scan::RecursiveCteInput,
            ) => {}
            Operation::Search(_)
            | Operation::IndexMethodQuery(_)
            | Operation::HashJoin(_)
            | Operation::MultiIndexScan(_) => unreachable!("a bound table is a scan"),
        }
        if let Table::FromClauseSubquery(subquery) = table {
            // The original and its copies share the subquery.
            let FromClauseSubquery {
                name: _,
                plan,
                columns: _,
                renamed_columns: _,
                parenthesized_join_columns: _,
                result_columns_start_reg: _,
                materialized_cursor_id: _,
                cte,
                rules: _,
            } = Arc::make_mut(subquery);
            if let Some(cte) = cte {
                if self.is_read_again && !self.cte.cte_ids.contains(&cte.id) {
                    cte.reads.read_again();
                    self.shares_rows_of_an_outer_row |=
                        cte.reads.must_share_rows() && plan_has_outer_scope_dependency(plan);
                }
                self.cte_id(&mut cte.id);
            }
            self.plan(plan);
        }
        self.exprs(row_filter.as_deref_mut());
        self.exprs(
            expression_index_usages
                .iter_mut()
                .map(|usage| &mut *usage.expr),
        );
    }

    fn plan(&mut self, plan: &mut Plan) {
        match plan {
            Plan::Select(select) => self.select(select),
            Plan::CompoundSelect {
                left,
                right_most,
                limit,
                offset,
                order_by: _,
            } => {
                for (select, _) in left {
                    self.select(select);
                }
                self.select(right_most);
                self.exprs(limit.as_deref_mut());
                self.exprs(offset.as_deref_mut());
            }
            Plan::RecursiveCte(cte) => {
                let RecursiveCtePlan {
                    name: _,
                    initial_query,
                    recursive_query,
                    input_table_id,
                    union_all: _,
                    limit,
                    offset,
                    queue_order: _,
                    query_destination: _,
                } = &mut **cte;
                self.table_id(input_table_id);
                self.plan(initial_query);
                self.plan(recursive_query);
                self.exprs(limit.as_deref_mut());
                self.exprs(offset.as_deref_mut());
            }
            Plan::Delete(_) | Plan::Update(_) => unreachable!("a CTE is a SELECT"),
        }
    }

    fn select(&mut self, select: &mut SelectPlan) {
        let SelectPlan {
            table_references,
            join_order,
            result_columns,
            where_clause,
            group_by,
            order_by,
            aggregates,
            limit,
            offset,
            contains_constant_false_condition: _,
            query_destination: _,
            distinctness,
            values,
            window,
            constant_frame_offsets,
            non_from_clause_subqueries,
            input_cardinality_hint: _,
            estimated_output_rows: _,
            estimated_cost: _,
            simple_aggregate: _,
            codegen_error: _,
            bound_clauses,
        } = select;
        let (joined_tables, other_ids) = table_references.tables_and_other_ids_mut();
        for table in joined_tables {
            self.table(table);
        }
        for id in other_ids {
            self.table_id(id);
        }
        for JoinOrderMember {
            table_id,
            original_idx: _,
            is_outer: _,
        } in join_order
        {
            self.table_id(table_id);
        }
        self.exprs(result_columns.iter_mut().map(|column| &mut column.expr));
        for WhereTerm {
            expr,
            origin,
            consumed: _,
        } in where_clause
        {
            self.expr(expr);
            match origin {
                WhereTermOrigin::Where => {}
                WhereTermOrigin::Join(
                    JoinOrigin::Inner(id) | JoinOrigin::Outer(id) | JoinOrigin::Anti(id),
                )
                | WhereTermOrigin::TableFunction(
                    JoinOrigin::Inner(id) | JoinOrigin::Outer(id) | JoinOrigin::Anti(id),
                ) => self.table_id(id),
            }
        }
        if let Some(group_by) = group_by {
            let GroupBy {
                exprs,
                sort_order: _,
                nulls_order: _,
                sort_elided: _,
                having,
                exprs_saved_for_output,
                synthesized: _,
            } = &mut **group_by;
            self.exprs(exprs);
            self.exprs(having.iter_mut().flatten());
            self.exprs(exprs_saved_for_output);
        }
        self.exprs(order_by.iter_mut().map(|(expr, ..)| &mut **expr));
        for Aggregate {
            order_cursor: _,
            func: _,
            args,
            original_expr,
            distinctness,
            filter_expr,
            fraction_reg: _,
        } in aggregates
        {
            self.exprs(args);
            self.expr(original_expr);
            self.exprs(filter_expr.as_deref_mut());
            self.distinctness(distinctness);
        }
        self.exprs(limit.as_deref_mut());
        self.exprs(offset.as_deref_mut());
        self.distinctness(distinctness);
        self.exprs(values.iter_mut().flatten().map(|value| &mut **value));
        if let Some(window) = window {
            self.window(window);
        }
        self.exprs(constant_frame_offsets);
        for subquery in non_from_clause_subqueries {
            self.subquery(subquery);
        }
        if let Some(clauses) = bound_clauses {
            let BoundSelectClauses {
                sequence: _,
                remaining_query_depth,
                distinctness,
                order_by_errors: _,
                order_by_codegen_error: _,
                windows,
                aggregates_before_order_by: _,
                columns_never_evaluated: _,
                exists_query: _,
            } = &mut **clauses;
            *remaining_query_depth -= self.levels_down;
            for window in windows {
                self.window(window);
            }
            if let Some(ast::SelectDistinctness::DistinctOn(exprs)) = distinctness {
                self.exprs(exprs.iter_mut().map(|expr| &mut **expr));
            }
        }
    }

    fn subquery(&mut self, subquery: &mut NonFromClauseSubquery) {
        let NonFromClauseSubquery {
            internal_id,
            same_query,
            // Planning puts registers and cursors here. A bound subquery has none.
            query_type: _,
            state,
            correlated: _,
            origin: _,
            eval_phase: _,
            reads_aggregate: _,
            calls_volatile: _,
            preferred_eval_after_table,
        } = subquery;
        self.table_id(internal_id);
        for id in same_query.iter_mut().chain(preferred_eval_after_table) {
            self.table_id(id);
        }
        let SubqueryState::Unevaluated { plan: Some(plan) } = state else {
            unreachable!("a bound subquery is not evaluated");
        };
        self.plan(plan);
    }

    fn window(&mut self, window: &mut Window) {
        let Window {
            name: _,
            partition_by,
            deduplicated_partition_by_len: _,
            order_by,
            frame,
            functions,
        } = window;
        self.exprs(partition_by);
        self.exprs(order_by.iter_mut().map(|(expr, ..)| expr));
        self.exprs(frame.offsets_mut());
        for WindowFunction {
            func: _,
            original_expr,
            rewritten,
            argument_evaluation: _,
        } in functions
        {
            assert!(rewritten.is_none(), "planning rewrites window calls");
            self.expr(original_expr);
        }
    }

    fn distinctness(&mut self, distinctness: &mut Distinctness) {
        match distinctness {
            Distinctness::NonDistinct
            | Distinctness::Distinct {
                ctx: None,
                ordered: _,
            }
            | Distinctness::DistinctOn { key_count: _ } => {}
            Distinctness::Distinct { ctx: Some(_), .. }
            | Distinctness::DistinctOnRowsInOrder { .. } => {
                unreachable!("planning makes the cursor and the keys of DISTINCT")
            }
        }
    }

    fn exprs<'e>(&mut self, exprs: impl IntoIterator<Item = &'e mut Expr>) {
        for expr in exprs {
            self.expr(expr);
        }
    }

    fn expr(&mut self, expr: &mut Expr) {
        for_each_table_id_mut(expr, &mut |id| self.table_id(id));
    }
}

/// Calls `visit` on the ID of each table and subquery that `expr` reads.
pub(super) fn for_each_table_id_mut(expr: &mut Expr, visit: &mut dyn FnMut(&mut TableInternalId)) {
    walk_expr_mut(expr, &mut |expr| {
        // Do not add a `_` arm. A new kind of node must not compile until this match says whether
        // it has an ID.
        match expr {
            Expr::Column {
                database: _database,
                table,
                column: _column,
                is_rowid_alias: _is_rowid_alias,
            } => visit(table),
            Expr::RowId {
                database: _database,
                table,
            } => visit(table),
            Expr::SubqueryResult {
                subquery_id,
                lhs: _lhs,
                not_in: _not_in,
                query_type: _query_type,
            } => visit(subquery_id),
            Expr::Typed(typed) => match &mut **typed {
                Typed::WholeRow { table, .. } => visit(table),
                Typed::Const { .. }
                | Typed::Param { .. }
                | Typed::ExecParam { .. }
                | Typed::Func { .. }
                | Typed::Op { .. }
                | Typed::DistinctFrom { .. }
                | Typed::NullIf { .. }
                | Typed::ScalarArrayOp { .. }
                | Typed::Relabel { .. }
                | Typed::CoerceViaIo { .. }
                | Typed::ArrayCoerce { .. }
                | Typed::Collate { .. }
                | Typed::Case { .. }
                | Typed::CaseTest { .. }
                | Typed::CoerceToDomain { .. }
                | Typed::CoerceToDomainValue { .. }
                | Typed::Array { .. }
                | Typed::Row { .. }
                | Typed::Coalesce { .. }
                | Typed::MinMax { .. }
                | Typed::BooleanTest { .. }
                | Typed::RowNullTest { .. }
                | Typed::RowCompare { .. }
                | Typed::SqlValueFunction { .. }
                | Typed::Aggregate { .. }
                | Typed::WindowFunc { .. }
                | Typed::SubscriptingRef { .. }
                | Typed::ArraySubLink { .. }
                | Typed::InlinableCall { .. } => {}
            },
            Expr::Unresolved(node) => match &**node {
                Unresolved::Operator { .. }
                | Unresolved::Quantified { .. }
                | Unresolved::BooleanTest { .. }
                | Unresolved::NullIf { .. }
                | Unresolved::Coalesce(..)
                | Unresolved::MinMax { .. }
                | Unresolved::Row(..)
                | Unresolved::Array(..)
                | Unresolved::WholeRow(..)
                | Unresolved::BitString(..)
                | Unresolved::SqlValueFunction { .. }
                | Unresolved::Subscript { .. }
                | Unresolved::FieldSelect { .. }
                | Unresolved::ArraySubLink(..)
                | Unresolved::SqlSyntaxCall(..) => {}
            },
            Expr::Between { .. }
            | Expr::Binary(..)
            | Expr::Register { .. }
            | Expr::AggregateOfEnclosingQuery { .. }
            | Expr::Case { .. }
            | Expr::Cast { .. }
            | Expr::Collate(..)
            | Expr::DoublyQualified(..)
            | Expr::Exists(..)
            | Expr::FunctionCall { .. }
            | Expr::FunctionCallStar { .. }
            | Expr::MergedColumn(..)
            | Expr::Id(..)
            | Expr::InList { .. }
            | Expr::InSelect { .. }
            | Expr::InTable { .. }
            | Expr::IsNull(..)
            | Expr::Like { .. }
            | Expr::Literal(..)
            | Expr::Name(..)
            | Expr::NotNull(..)
            | Expr::Parenthesized(..)
            | Expr::Qualified(..)
            | Expr::Raise(..)
            | Expr::Subquery(..)
            | Expr::Unary(..)
            | Expr::Parameter(..)
            | Expr::Default => {}
        }
        Ok(WalkControl::Continue)
    })
    .expect("the visitor does not fail");
}
