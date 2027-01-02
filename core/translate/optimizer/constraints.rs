use super::{
    access_method::AccessMethodSearch, cost_params::CostModelParams, join::JoinPlanningContext,
    AvailableIndexes,
};
use crate::alloc::TursoIteratorExt;
use crate::ast::{self, SortOrder, TableInternalId};
use crate::dialect::{DialectTyper, KeyRequirement};
use crate::translate::expr_context::{ExprContext, TableMetadata};
use crate::translate::optimizer::column_selectivity::{
    leaves_of_condition, ColumnEstimate, SampleFilter,
};
use crate::{
    function::{Func, ScalarFunc},
    numeric::Numeric,
    schema::{Column, Index, IndexColumn, Schema, Table},
    translate::{
        collate::CollationSeq,
        expr::{
            as_binary_components, bound_to_table, comparison_of, do_comparison_affinity,
            expr_is_volatile, get_expr_affinity, in_list_operands, key_operand, truth_test_rhs,
            unwrap_parens, walk_expr_mut, Comparison, KeyUse, Rhs, WalkControl,
        },
        expression_index::{index_expression_position, schema_expr_is},
        plan::{
            is_non_null_literal, InSeekSource, JoinInfo, JoinOrderMember, JoinOrigin, JoinedTable,
            NonFromClauseSubquery, Plan, QueryDestination, SubqueryState, TableReferences,
            WhereTerm, WhereTermOrigin,
        },
        planner::{
            break_predicate_at_and_boundaries, rewrite_between_exprs, table_mask_from_expr,
            TableMask,
        },
        Resolver,
    },
    types::Value,
    util::{exprs_are_equivalent, parse_numeric_literal},
    vdbe::affinity::Affinity,
    Result,
};
use crate::{turso_assert, turso_debug_assert};
use smallvec::SmallVec;
use std::sync::Arc;
use turso_ext::{ConstraintInfo, ConstraintOp};

/// Represents a single condition derived from a `WHERE` clause term
/// that constrains a specific column of a table.
///
/// Constraints are precomputed for each table involved in a query. They are used
/// during query optimization to estimate the cost of different access paths (e.g., using an index)
/// and to determine the optimal join order. A constraint can only be applied if all tables
/// referenced in its expression (other than the constrained table itself) are already
/// available in the current join context, i.e. on the left side in the join order
/// relative to the table. Expression indexes are represented by leaving `table_col_pos` empty
/// and storing the indexed expression in `expr`.
#[derive(Debug, Clone)]
pub struct Constraint {
    /// The position of the original `WHERE` clause term this constraint derives from,
    /// and which side of the [ast::Expr::Binary] comparison contains the expression
    /// that constrains the column.
    /// E.g. in SELECT * FROM t WHERE t.x = 10, the constraint is (0, BinaryExprSide::Rhs)
    /// because the RHS '10' is the constraining expression.
    ///
    /// This is tracked so we can:
    ///
    /// 1. Extract the constraining expression for use in an index seek key, and
    /// 2. Remove the relevant binary expression from the WHERE clause, if used as an index seek key.
    pub(super) where_clause_pos: (usize, BinaryExprSide),
    /// The comparison operator (e.g., `=`, `>`, `<`) used in the constraint.
    pub(super) operator: ConstraintOperator,
    /// The zero-based index of the constrained column within the table's schema.
    /// None for expression-index constraints.
    pub(super) table_col_pos: Option<usize>,
    /// The expression constrained by this constraint, if it is not a simple column reference.
    /// Boxed, because few constraints have it and the planner makes a
    /// constraint for each side of each WHERE term that a table can use.
    pub expr: Option<Box<ast::Expr>>,
    /// For multi-index scan branches: the constraining expression and its affinity.
    /// When set, `get_constraining_expr` uses this instead of looking up in where_clause.
    /// This is needed because multi-index branches come from sub-expressions of an OR/AND,
    /// not directly from a top-level WHERE term. Boxed for the same reason as `expr`.
    pub(super) constraining_expr: Option<Box<(ast::Operator, ast::Expr, Affinity)>>,
    /// A bitmask representing the set of tables that appear on the *constraining* side
    /// of the comparison expression. For example, in SELECT * FROM t1,t2,t3 WHERE t1.x = t2.x + t3.x,
    /// the lhs_mask contains t2 and t3. Thus, this constraint can only be used if t2 and t3
    /// have already been joined (i.e. are on the left side of the join order relative to t1).
    pub(super) lhs_mask: TableMask,
    /// An estimated selectivity factor (0.0 to 1.0) indicating the fraction of rows
    /// expected to satisfy this constraint. Used for cost and cardinality estimation.
    pub(super) selectivity: f64,
    /// Whether the constraint can participate in range-seek index matching
    /// (the eq/lower_bound/upper_bound model in RangeConstraintRef).
    /// False for IN constraints (which use a separate multi-value seek path)
    /// and for collation mismatches.
    pub usable: bool,
    /// Whether this term can constrain the table before an outer join adds NULL rows.
    ///
    /// For `a LEFT JOIN b ON true WHERE b.x IS NULL`, this is false.
    /// The join must test `b.x IS NULL` after it creates the NULL row.
    pub(super) outer_join_compatible: bool,
    /// Whether this constraint references the implicit rowid (tables without an INTEGER PRIMARY KEY alias).
    /// When true and `table_col_pos` is None, this constraint targets the rowid pseudo-column.
    pub(super) is_rowid: bool,
    /// The constraint's resolved comparison affinity, as defined by SQLite's
    /// `comparisonAffinity` in `expr.c`. Cached at construction time so the
    /// `sqlite3IndexAffinityOk` check can run without re-resolving the
    /// WhereTerm at every index-selection callsite.
    ///
    /// `None` for forms whose comparison affinity has no single resolved value:
    /// FTS MATCH and virtual-table push-downs (operators outside SQLite's
    /// comparison set), and row-value IN (`(a,b) IN (...)`, which SQLite
    /// handles per-LHS-column via `sqlite3VectorFieldSubexpr` — Turso does
    /// not yet plumb per-column affinity into the index-selection path, so
    /// such constraints fall through to scans).
    comparison_affinity: Option<Affinity>,
    /// Whether this constraint's seek key can be NULL and still match rows.
    /// True only for `IS` whose constraining value is not known to be
    /// non-NULL. `a IS 5` gets false: a literal 5 is never NULL, so the
    /// constraint filters exactly like `a = 5`. `a IS NULL`, `a IS ?` and
    /// `a IS other.col` get true — an index (even a UNIQUE one) can store
    /// many NULL keys, so such a constraint can match many rows and its cost
    /// and row estimates must not be taken from equality statistics.
    null_matching: bool,
    /// The collation the term compares with (see
    /// [crate::translate::collate::comparison_collation]). An index can serve
    /// the term only when its key column has this collation. For `x IN (...)`
    /// it is the collation of x; for `x IN (SELECT y ...)` it is the collation
    /// of `x = y`. None for terms that are not collating comparisons (LIKE,
    /// MATCH and other virtual-table operators).
    pub collation: Option<CollationSeq>,
    /// The typer chose the operator of the term, so `collation` is the order
    /// of the column's type. See [KeyUse::typed].
    typed: bool,
    /// Whether the constraining expression calls a volatile function, such as
    /// `random()`. A term the loop evaluates for each row then compares the
    /// column with a different value in each row.
    pub(super) constraining_expr_is_volatile: bool,
    /// The selectivity comes from the statistics of the column
    /// ([ColumnEstimate]). When a column has such bounds, one of them has
    /// the estimate of all of them together and the others have 1
    /// ([pair_the_bounds_of_columns]).
    pub(super) from_column_stats: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum ConstraintOperator {
    AstNativeOperator(ast::Operator),
    Like {
        not: bool,
    },
    /// `value_selectivity` is the selectivity of `=` with one value on the
    /// column, as for an `=` constraint. A seek with the IN column in its key
    /// reads the rows of one key for each IN value.
    ///
    /// `values_of_subquery_column` is for an IN with a subquery: the number
    /// of values that the result column of the subquery has in its table.
    /// It is `None` for an IN with a list, and when the schema and the
    /// statistics do not give the number. The estimate of the rows of a join
    /// uses it.
    In {
        not: bool,
        estimated_values: f64,
        value_selectivity: f64,
        values_of_subquery_column: Option<f64>,
    },
}

impl ConstraintOperator {
    pub(in crate::translate) fn as_ast_operator(&self) -> Option<ast::Operator> {
        let ConstraintOperator::AstNativeOperator(op) = self else {
            return None;
        };
        Some(*op)
    }
}

impl From<ast::Operator> for ConstraintOperator {
    fn from(op: ast::Operator) -> Self {
        ConstraintOperator::AstNativeOperator(op)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BinaryExprSide {
    Lhs,
    Rhs,
}

impl Constraint {
    /// Get the constraining expression and operator, e.g. ('>=', '2+3') from 't.x >= 2+3'
    pub(super) fn get_constraining_expr(
        &self,
        where_clause: &[WhereTerm],
        referenced_tables: Option<&TableReferences>,
        resolver: Option<&Resolver>,
    ) -> (ast::Operator, ast::Expr, Affinity) {
        // For multi-index branches, use the pre-computed constraining expression
        if let Some(constraining) = &self.constraining_expr {
            return constraining.as_ref().clone();
        }

        let (idx, side) = self.where_clause_pos;
        let where_term = &where_clause[idx];
        let Ok(Some(
            comparison @ Comparison {
                rhs: Rhs::Value(rhs),
                ..
            },
        )) = comparison_of(&where_term.expr)
        else {
            panic!("Expected a valid binary expression");
        };
        // `text_col < (SELECT int_col ...)` must use the subquery column's
        // affinity. With the TEXT side's affinity alone, the seek would
        // compare the integer as text.
        let mut affinity = match resolver {
            Some(resolver) => comparison.affinity(&ExprContext::new(referenced_tables, resolver)),
            None => comparison.affinity(&TableMetadata::new(referenced_tables)),
        }
        .unwrap_or(Affinity::Blob);
        let constraining = match side {
            BinaryExprSide::Lhs => comparison.lhs,
            BinaryExprSide::Rhs => rhs,
        };
        if affinity.expr_needs_no_affinity_change(constraining) {
            affinity = Affinity::Blob;
        }
        (
            self.operator
                .as_ast_operator()
                .expect("a constraint of a comparison of two values has an operator"),
            constraining.clone(),
            affinity,
        )
    }

    pub(super) fn get_constraining_expr_ref<'a>(
        &self,
        where_clause: &'a [WhereTerm],
    ) -> &'a ast::Expr {
        let (idx, side) = self.where_clause_pos;
        let where_term = &where_clause[idx];
        let Ok(Some(Comparison {
            lhs,
            rhs: Rhs::Value(rhs),
            ..
        })) = comparison_of(&where_term.expr)
        else {
            panic!("Expected a valid binary expression");
        };
        if side == BinaryExprSide::Lhs {
            lhs
        } else {
            rhs
        }
    }

    /// Returns true when an index column with affinity `idx_aff` can satisfy
    /// this constraint per SQLite's `sqlite3IndexAffinityOk`. Constraints
    /// whose form has no SQLite-defined comparison affinity (FTS MATCH,
    /// virtual-table push-downs, row-value IN) carry `None` and bypass the
    /// check — those paths handle types themselves.
    pub(super) fn satisfies_index_affinity(&self, idx_aff: Affinity) -> bool {
        match self.comparison_affinity {
            Some(comparison_aff) => idx_aff.index_affinity_ok(comparison_aff),
            None => true,
        }
    }

    /// Whether this is `x IN (value, ...)` on a column of the table, which an
    /// index search can use as one key column: it seeks once for each value.
    /// The values must not read a table of the query, because the search reads
    /// them into a temporary index before its loop starts.
    fn is_in_list_seek_key(&self, where_clause: &[WhereTerm]) -> bool {
        matches!(self.operator, ConstraintOperator::In { not: false, .. })
            && !self.is_rowid
            && self.table_col_pos.is_some()
            && self.lhs_mask.is_empty()
            && !self.constraining_expr_is_volatile
            && in_list_operands(&where_clause[self.where_clause_pos.0].expr).is_some()
    }

    /// Whether this constraint can drive an index seek on its target column.
    /// Whether the term can drive a seek in a temporary index built over
    /// `columns`, whose key columns have the collation of their table column.
    /// - `typer`: the statement's typer, which gives the order of a typed column. A column whose
    ///   type has equality but no order, such as xid, cannot be a key.
    pub(super) fn can_drive_index_seek(
        &self,
        columns: &[Column],
        typer: Option<&dyn DialectTyper>,
    ) -> Result<bool> {
        if !self.usable || !self.outer_join_compatible {
            return Ok(false);
        }
        let Some(pos) = self.table_col_pos else {
            return Ok(false);
        };
        let col = columns.get(pos).unwrap_or_else(|| {
            unreachable!("constraint table_col_pos {pos} out of bounds for {columns:?}")
        });
        // A term over a typed column that the typer did not choose, as in a
        // statement with SQLite's rules over a PostgreSQL catalog table, has
        // no order of the column's type to build the index with.
        if col.value_type().is_some() && !self.typed {
            return Ok(false);
        }
        let Some(collation) = self.collation.clone() else {
            return Ok(self.satisfies_index_affinity(col.affinity()));
        };
        Ok(col
            .search_key_collation(typer)?
            .is_some_and(|order| collation == order)
            && self.satisfies_index_affinity(col.affinity()))
    }

    /// Whether an index key column can serve this term: a seek compares keys
    /// with the key column's collation, so it must be the collation the term
    /// compares with (SQLite's `azColl` check in `whereScanNext`).
    pub(super) fn index_column_can_serve(&self, index_column: &IndexColumn) -> bool {
        self.collation
            .clone()
            .is_none_or(|collation| collation == index_column.collation)
    }
}

#[derive(Debug, Clone)]
/// A reference to a [Constraint] in a [TableConstraints].
///
/// This is used to track which constraints may be used as an index seek key.
pub struct ConstraintRef {
    /// The position of the constraint in the [TableConstraints::constraints] vector.
    pub(super) constraint_vec_pos: usize,
    /// The position of the constrained column in the index. Always 0 for rowid indices.
    pub(super) index_col_pos: usize,
    /// The sort order of the constrained column in the index. Always ascending for rowid indices.
    pub sort_order: SortOrder,
    /// Where the constrained index column stores NULLs in its forward layout.
    pub nulls_order: ast::NullsOrder,
}

/// A collection of [ConstraintRef]s for a given index, or if index is None, for the table's rowid index.
/// For example, given a table `T (x,y,z)` with an index `T_I (y desc,z)`, take the following query:
/// ```sql
/// SELECT * FROM T WHERE y = 10 AND z = 20;
/// ```
///
/// This will produce the following [ConstraintUseCandidate]:
///
/// ConstraintUseCandidate {
///     index: Some(T_I)
///     refs: [
///         ConstraintRef {
///             constraint_vec_pos: 0, // y = 10
///             index_col_pos: 0, // y
///             sort_order: SortOrder::Desc,
///         },
///         ConstraintRef {
///             constraint_vec_pos: 1, // z = 20
///             index_col_pos: 1, // z
///             sort_order: SortOrder::Asc,
///         },
///     ],
/// }
///
#[derive(Debug)]
pub struct ConstraintUseCandidate {
    /// The index that may be used to satisfy the constraints. If none, the table's rowid index is used.
    pub index: Option<Arc<Index>>,
    /// References to the constraints that may be used as an access path for the index.
    /// Refs are sorted by [ConstraintRef::index_col_pos]
    pub(super) refs: Vec<ConstraintRef>,
}

#[derive(Debug)]
/// A collection of [Constraint]s and their potential [ConstraintUseCandidate]s for a given table.
pub struct TableConstraints {
    /// The internal ID of the [TableReference] that these constraints are for.
    pub table_id: TableInternalId,
    /// The constraints for the table, i.e. any [WhereTerm]s that reference columns from this table.
    pub(super) constraints: Vec<Constraint>,
    /// Candidates for indexes that may use the constraints to perform a lookup.
    pub(super) candidates: Vec<ConstraintUseCandidate>,
    /// Conditions that a temporary index may use for a lookup.
    pub(super) temporary_index_terms: SmallVec<[ConstraintRef; 4]>,
    /// The rows of the row sample of the table that pass its conditions with
    /// a constant. `None` for a table without a row sample.
    pub(super) sample_filter: Option<SampleFilter>,
}

impl TableConstraints {
    /// Remove the index key references of IN constraints, for a read whose
    /// loop code cannot seek once for each IN value.
    pub(super) fn remove_in_seek_keys(&mut self) {
        let constraints = &self.constraints;
        for candidate in self.candidates.iter_mut() {
            candidate.refs.retain(|cref| {
                !matches!(
                    constraints[cref.constraint_vec_pos].operator,
                    ConstraintOperator::In { .. }
                )
            });
        }
    }
}

/// The collation of `column` in a temporary index. A search key compares in the order of the
/// column ([Column::key_collation]). The other columns only keep the entries in a fixed order
/// that no search reads, so a typed column there keeps the order of its stored values.
pub(super) fn temporary_index_collation(
    column: &Column,
    is_key: bool,
    typer: Option<&dyn DialectTyper>,
) -> Result<CollationSeq> {
    match column.value_type() {
        Some(_) if !is_key => Ok(CollationSeq::BINARY),
        _ => column.key_collation(typer, KeyRequirement::Order),
    }
}

/// Build the search terms for an automatic index.
///
/// Terms for the same table column use the same index column.
fn automatic_index_terms(
    table: &JoinedTable,
    constraints: &TableConstraints,
    typer: Option<&dyn DialectTyper>,
) -> Result<SmallVec<[ConstraintRef; 4]>> {
    let columns = table.columns();
    let mut usable_constraints: SmallVec<[(usize, &Constraint); 4]> = SmallVec::new();
    for (term_index, term) in constraints.constraints.iter().enumerate() {
        if term.can_drive_index_seek(columns, typer)? {
            usable_constraints.push((term_index, term));
        }
    }
    let usable_terms: SmallVec<[&Constraint; 4]> =
        usable_constraints.iter().map(|(_, term)| *term).collect();
    let index_columns = ordered_ephemeral_key_columns(&usable_terms);

    let mut terms: SmallVec<[ConstraintRef; 4]> = usable_constraints
        .iter()
        .filter_map(|&(term_index, term)| {
            let table_col_pos = term.table_col_pos?;
            Some(ConstraintRef {
                constraint_vec_pos: term_index,
                index_col_pos: index_columns
                    .iter()
                    .position(|column| *column == table_col_pos)?,
                sort_order: SortOrder::Asc,
                nulls_order: ast::NullsOrder::First,
            })
        })
        .collect();
    terms.sort_by_key(|term| term.index_col_pos);
    Ok(terms)
}

/// Estimate selectivity for IN expressions given the number of values and table row count.
fn estimate_in_selectivity(in_list_len: f64, row_count: f64, not: bool) -> f64 {
    if not {
        // NOT IN: each value in the list excludes roughly 1/ndv of the rows.
        // Without ANALYZE stats we don't know ndv, so we use the equality
        // selectivity heuristic (sel_eq_unindexed = 0.1) per excluded value.
        // This gives NOT IN (v1,v2,v3) ≈ (1 - 0.1)^3 ≈ 0.729, which is a
        // reasonable estimate that the filter does meaningful work.
        let per_value_sel = 0.1_f64; // matches sel_eq_unindexed default
        (1.0 - per_value_sel).powf(in_list_len).max(0.01)
    } else {
        (in_list_len / row_count).min(1.0)
    }
}

/// Estimate the selectivity of a constraint based on the operator, column type, and ANALYZE stats.
///
/// When ANALYZE stats are available, we use:
/// - For unique/PK columns: 1 / row_count (one row expected per lookup)
/// - For non-unique indexed columns: uses index stats to find avg rows per distinct value
///
/// The sqlite_stat1 format stores: total_rows, avg_rows_per_key_col1, avg_rows_per_key_col1_col2, ...
/// So selectivity = avg_rows_per_key / total_rows
///
/// Falls back to hardcoded estimates when stats are unavailable.
fn estimate_selectivity(
    schema: &Schema,
    table_reference: &JoinedTable,
    column: Option<&Column>,
    index: Option<&Index>,
    op: ConstraintOperator,
    params: &CostModelParams,
    is_rowid: bool,
) -> f64 {
    // Get ANALYZE stats for this table if available
    let table_stats = schema
        .analyze_stats
        .table_stats(table_reference.namespace.id, table_reference.table.name());
    let row_count = table_stats.and_then(|s| s.row_count).unwrap_or(0);

    match op {
        ConstraintOperator::AstNativeOperator(ast::Operator::Equals) => {
            known_equality_selectivity(
                table_reference,
                column,
                index,
                table_stats,
                params,
                is_rowid,
            )
            .unwrap_or_else(|| {
                if index.is_some() && table_stats.is_none() {
                    params.sel_eq_indexed
                } else {
                    // Don't scale by row_count - keep it distinct from PK selectivity
                    params.sel_eq_unindexed
                }
            })
        }
        ConstraintOperator::AstNativeOperator(ast::Operator::Greater)
        | ConstraintOperator::AstNativeOperator(ast::Operator::GreaterEquals)
        | ConstraintOperator::AstNativeOperator(ast::Operator::Less)
        | ConstraintOperator::AstNativeOperator(ast::Operator::LessEquals) => params.sel_range,
        ConstraintOperator::AstNativeOperator(ast::Operator::Is) => params.sel_is_null,
        ConstraintOperator::AstNativeOperator(ast::Operator::IsNot) => params.sel_is_not_null,
        ConstraintOperator::Like { not: false } => params.sel_like,
        ConstraintOperator::Like { not: true } => params.sel_not_like,
        ConstraintOperator::In {
            not,
            estimated_values,
            ..
        } => estimate_in_selectivity(estimated_values, row_count as f64, not),
        _ => params.sel_other,
    }
}

#[expect(clippy::too_many_arguments)]
/// Estimate selectivity for a single WHERE/ON constraint applied to `table_reference`.
fn estimate_constraint_selectivity(
    schema: &Schema,
    table_reference: &JoinedTable,
    column: Option<&Column>,
    operator: ConstraintOperator,
    null_matching: bool,
    index: Option<&Index>,
    params: &CostModelParams,
    is_rowid: bool,
) -> f64 {
    // `a IS 5` filters exactly like `a = 5` — the key is never NULL — so give
    // it the `=` estimate. Only a NULL-matching `IS` keeps its own, much less
    // selective, estimate (see [Constraint::null_matching]).
    let operator = if operator.as_ast_operator() == Some(ast::Operator::Is) && !null_matching {
        ConstraintOperator::from(ast::Operator::Equals)
    } else {
        operator
    };
    estimate_selectivity(
        schema,
        table_reference,
        column,
        index,
        operator,
        params,
        is_rowid,
    )
}

fn selectivity_index_for_column<'a>(
    schema: &Schema,
    table_reference: &JoinedTable,
    available_indexes: &'a AvailableIndexes,
    column_pos: usize,
) -> Option<&'a Index> {
    let table_stats = schema
        .analyze_stats
        .table_stats(table_reference.namespace.id, table_reference.table.name());
    available_indexes
        .btree_indexes_for_column(table_reference.internal_id, column_pos)
        .find(|index| {
            if index.unique && index.columns.len() == 1 {
                return true;
            }
            let Some(table_stats) = table_stats else {
                return true;
            };
            table_stats.index_stat(&index.name).is_some_and(|idx_stat| {
                matches!(
                    (
                        idx_stat.total_rows,
                        idx_stat.avg_rows_per_distinct_prefix.first()
                    ),
                    (Some(total), Some(&avg_rows)) if total > 0 && avg_rows > 0
                )
            })
        })
}

fn expression_matches_table(
    expr: &ast::Expr,
    table_reference: &JoinedTable,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
) -> bool {
    match table_mask_from_expr(expr, table_references, subqueries) {
        Ok(mask) => table_references
            .joined_tables()
            .iter()
            .position(|t| t.internal_id == table_reference.internal_id)
            .is_some_and(|idx| mask.get(idx) && mask.count() == 1),
        Err(_) => false,
    }
}

pub(super) fn add_implied_column_equalities(
    where_clause: &mut Vec<WhereTerm>,
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<()> {
    let mut columns = Vec::new();
    let mut parents = Vec::new();
    let mut direct_pairs = Vec::new();

    for term in where_clause
        .iter()
        .filter(|term| !term.origin.is_outer_join())
    {
        let Some((left, operator, right)) = turso_macros::funnel_bypass!(
            id = "comparison-read",
            reason = "the pass writes a comparison node of the engine from each pair that it reads, so it reads only that node",
            as_binary_components(&term.expr)?
        ) else {
            continue;
        };
        // FIXME(pg-opfamily): this pass does not read typed comparisons, so the planner cannot
        // derive `a = c` from `a = b` and `b = c` (PostgreSQL's EquivalenceClass).
        resolver.typing.assert_no_typer(
            "a typed statement's comparison is a typed node, not an SQLite comparison node",
        );
        if operator.as_ast_operator() != Some(ast::Operator::Equals) {
            continue;
        }
        let (Some((left_table, left_column)), Some((right_table, right_column))) =
            (plain_column(left), plain_column(right))
        else {
            continue;
        };
        if left_table == right_table
            || table_is_anti_joined(table_references, left_table)
            || table_is_anti_joined(table_references, right_table)
        {
            continue;
        }

        let affinity_metadata = TableMetadata::new(Some(table_references));
        let collation_metadata = ExprContext::new(Some(table_references), resolver);
        let left_affinity = get_expr_affinity(left, &affinity_metadata);
        let right_affinity = get_expr_affinity(right, &affinity_metadata);
        let left_collation = collation_metadata.expr_collation(left)?;
        let right_collation = collation_metadata.expr_collation(right)?;
        if left_affinity != right_affinity
            || left_collation != right_collation
            || !matches!(
                left_collation,
                CollationSeq::BINARY | CollationSeq::NOCASE | CollationSeq::RTRIM
            )
        {
            continue;
        }

        let left_index = find_or_add_equal_column(
            &mut columns,
            &mut parents,
            left_table,
            left_column,
            left.clone(),
        );
        let right_index = find_or_add_equal_column(
            &mut columns,
            &mut parents,
            right_table,
            right_column,
            right.clone(),
        );
        direct_pairs.push(ordered_pair(left_index, right_index));
        union_equal_columns(&mut parents, left_index, right_index);
    }

    let mut inferred = Vec::new();
    for member in 0..columns.len() {
        let representative = equal_column_root(&mut parents, member);
        if representative == member
            || columns[representative].table == columns[member].table
            || direct_pairs.contains(&ordered_pair(representative, member))
            || both_columns_are_rowid_aliases(&columns[representative].expr, &columns[member].expr)
        {
            continue;
        }
        inferred.push(WhereTerm {
            // A typed statement cannot get here: see `assert_no_typer` above.
            // ast-grep-ignore: no-untyped-node-after-typing
            expr: ast::Expr::Binary(
                Box::new(columns[representative].expr.clone()),
                ast::Operator::Equals,
                Box::new(columns[member].expr.clone()),
            ),
            origin: WhereTermOrigin::Where,
            // The inferred term can select an access path. The original
            // equalities still verify the result during execution.
            consumed: true,
        });
    }

    where_clause.extend(inferred);
    Ok(())
}

fn both_columns_are_rowid_aliases(left: &ast::Expr, right: &ast::Expr) -> bool {
    matches!(
        left,
        ast::Expr::Column {
            is_rowid_alias: true,
            ..
        }
    ) && matches!(
        right,
        ast::Expr::Column {
            is_rowid_alias: true,
            ..
        }
    )
}

struct EqualColumn {
    table: TableInternalId,
    column: usize,
    expr: ast::Expr,
}

fn plain_column(expr: &ast::Expr) -> Option<(TableInternalId, usize)> {
    let ast::Expr::Column { table, column, .. } = expr else {
        return None;
    };
    Some((*table, *column))
}

fn table_is_anti_joined(table_references: &TableReferences, table: TableInternalId) -> bool {
    table_references
        .find_joined_table_by_internal_id(table)
        .and_then(|table| table.join_info.as_ref())
        .is_some_and(JoinInfo::is_anti)
}

fn find_or_add_equal_column(
    columns: &mut Vec<EqualColumn>,
    parents: &mut Vec<usize>,
    table: TableInternalId,
    column: usize,
    expr: ast::Expr,
) -> usize {
    if let Some(index) = columns
        .iter()
        .position(|item| item.table == table && item.column == column)
    {
        return index;
    }
    let index = columns.len();
    columns.push(EqualColumn {
        table,
        column,
        expr,
    });
    parents.push(index);
    index
}

fn ordered_pair(left: usize, right: usize) -> (usize, usize) {
    (left.min(right), left.max(right))
}

fn union_equal_columns(parents: &mut [usize], left: usize, right: usize) {
    let left_root = equal_column_root(parents, left);
    let right_root = equal_column_root(parents, right);
    if left_root != right_root {
        let representative = left_root.min(right_root);
        parents[left_root] = representative;
        parents[right_root] = representative;
    }
}

fn equal_column_root(parents: &mut [usize], column: usize) -> usize {
    let parent = parents[column];
    if parent == column {
        return column;
    }
    let root = equal_column_root(parents, parent);
    parents[column] = root;
    root
}

/// Precompute all potentially usable [Constraints] from a WHERE clause.
/// The resulting list of [TableConstraints] is then used to evaluate the best access methods for various join orders.
///
/// This method do not perform much filtering of constraints and delegate this tasks to the consumers of the method
/// Consumers must inspect [TableConstraints] and its candidates and pick best constraints for optimized access
#[turso_macros::spec(ensures: |out| match out {
    Ok(tables) => tables.iter().flat_map(|t| &t.candidates).all(|c| {
        c.refs.is_sorted_by_key(|r| r.index_col_pos)
            && (c.index.is_some()
                || c.refs.iter().all(|r| r.index_col_pos == 0 && r.sort_order == SortOrder::Asc))
    }),
    Err(_) => true,
})]
pub(super) fn constraints_from_where_clause(
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    subqueries: &[NonFromClauseSubquery],
    schema: &Schema,
    params: &CostModelParams,
    resolver: &Resolver,
) -> Result<Vec<TableConstraints>> {
    // A term's collation is the same for every table it constrains, and
    // deciding it means working out the types of its operands, so each term's
    // collation is decided at most once, the first time a table needs it.
    // Most WHERE clauses have a few terms, so the slots of 4 terms are inline.
    let mut term_collations: SmallVec<[Option<CollationSeq>; 4]> =
        smallvec::smallvec![None; where_clause.len()];
    // A collect into a `Result` does not know the number of tables, so its
    // list starts with room for 4 entries of 160 bytes, also for one table.
    let joined_tables = table_references.joined_tables();
    let mut constraints = Vec::with_capacity(joined_tables.len());
    for table_reference in joined_tables {
        constraints.push(table_constraints_from_where_clause(
            table_reference,
            where_clause,
            &mut term_collations,
            table_references,
            available_indexes,
            subqueries,
            schema,
            params,
            resolver,
        )?);
    }
    Ok(constraints)
}

/// Collect the [Constraint]s that `where_clause` puts on one table, and the
/// index candidates that can use them. [constraints_from_where_clause] does
/// this for every table of `table_references`.
///
/// `term_collations` has one slot for each term of `where_clause`. A slot holds
/// the collation of the term after a table needed it.
#[expect(clippy::too_many_arguments)]
pub(super) fn table_constraints_from_where_clause(
    table_reference: &JoinedTable,
    where_clause: &[WhereTerm],
    term_collations: &mut [Option<CollationSeq>],
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    subqueries: &[NonFromClauseSubquery],
    schema: &Schema,
    params: &CostModelParams,
    resolver: &Resolver,
) -> Result<TableConstraints> {
    let sample_filter = SampleFilter::of(
        schema,
        resolver,
        table_reference,
        table_references.joined_tables().len() > 1,
    );
    table_constraints_with_sample_filter(
        table_reference,
        where_clause,
        term_collations,
        table_references,
        available_indexes,
        subqueries,
        schema,
        params,
        resolver,
        sample_filter,
    )
}

/// [table_constraints_from_where_clause] with the filter of the row sample
/// of the table. The filter gets the conditions of the table that it can
/// apply.
#[expect(clippy::too_many_arguments)]
fn table_constraints_with_sample_filter(
    table_reference: &JoinedTable,
    where_clause: &[WhereTerm],
    term_collations: &mut [Option<CollationSeq>],
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    subqueries: &[NonFromClauseSubquery],
    schema: &Schema,
    params: &CostModelParams,
    resolver: &Resolver,
    sample_filter: Option<SampleFilter>,
) -> Result<TableConstraints> {
    let rowid_alias_column = table_reference
        .columns()
        .iter()
        .position(|c| c.is_rowid_alias());

    // Room for a candidate for each index and for the rowid candidate below:
    // a collect of a filter would make room for 4 candidates, also for a
    // table without an index.
    let indexes = available_indexes.indexes_for_table(table_reference.internal_id);
    let mut candidates = Vec::with_capacity(indexes.map_or(0, |indexes| indexes.len()) + 1);
    if let Some(indexes) = indexes {
        candidates.extend(
            indexes
                .iter()
                // Skip IndexMethod-based indexes (FTS, vector, etc.) - they use
                // pattern matching rather than btree index scans
                .filter(|index| index.index_method.is_none())
                // A partial index can omit rows that a later RIGHT JOIN
                // or FULL JOIN must keep.
                .filter(|index| {
                    index.where_clause.is_none()
                        || !table_references
                            .is_left_of_right_or_full_join(table_reference.internal_id)
                })
                .map(|index| ConstraintUseCandidate {
                    index: Some(index.clone()),
                    refs: Vec::new(),
                }),
        );
    }
    let mut cs = TableConstraints {
        table_id: table_reference.internal_id,
        constraints: Vec::new(),
        temporary_index_terms: SmallVec::new(),
        candidates,
        sample_filter,
    };
    // Add a candidate for the rowid index, which is always available when the table has a rowid alias.
    cs.candidates.push(ConstraintUseCandidate {
        index: None,
        refs: Vec::new(),
    });

    let index_for_column = |column_pos| {
        selectivity_index_for_column(schema, table_reference, available_indexes, column_pos)
    };
    // The position of the table in the table masks of the statement.
    let position_in_masks = table_references
        .joined_tables()
        .iter()
        .position(|table| table.internal_id == table_reference.internal_id);

    for (i, term) in where_clause.iter().enumerate() {
        let join_origin = term.origin.join_origin();
        // Constraints originating from an outer JOIN must always be evaluated in that join's RHS table's loop,
        // regardless of which tables the constraint references.
        if let Some(outer_join_tbl) = join_origin.and_then(JoinOrigin::outer_table) {
            if outer_join_tbl != table_reference.internal_id {
                continue;
            }
        }

        // A term must not constrain the loop of a table that an outer join
        // can null-extend, except in the three cases below. Consuming the
        // term into the access path filters that table's rows, which
        // changes which rows of the other side count as unmatched. The
        // join then emits NULL rows that never see the term.
        //
        // Exception 1: terms from this table's own ON clause define what
        // counts as a match, so they are always fine.
        //
        // Exception 2: on the right side of a plain LEFT JOIN, the engine
        // re-checks consumed WHERE terms when it emits the NULL row. Any
        // operator except `IS` is never true on a NULL row, so the
        // re-check removes that row. This does not apply to `IS`, to an ON
        // term of a later join, or to a table at or left of a RIGHT JOIN or
        // FULL JOIN, whose unmatched-row pass can bypass the access path.
        //
        // Exception 3: a table-function argument defines its source.
        // It is not a post-join filter on that source.
        let can_use_before_null_extension = |is_op: bool| {
            let table = table_reference.internal_id;
            term.origin.table_function_table() == Some(table)
                || join_origin.is_some_and(|origin| origin.right_table() == table)
                || (!table_references.is_at_or_left_of_right_or_full_join(table)
                    && ((join_origin.is_none() && !is_op)
                        || !table_references.outer_join_may_null_extend(table)))
        };

        // A term that compares two values.
        let comparison = comparison_of(&term.expr)?;
        if let Some(
            comparison @ Comparison {
                rhs: Rhs::Value(rhs),
                ..
            },
        ) = comparison
        {
            let context = ExprContext::new(Some(table_references), resolver);
            // The engine decides the collation of the term here, also when
            // the term constrains no column of this table. The collation is
            // the same for each constraint of the term.
            comparison.collation(&context, &mut term_collations[i])?;
            let is_volatile =
                |constraining_expr: &ast::Expr| expr_is_volatile(constraining_expr, resolver);
            // A side of the term that is a column of the table, its rowid, or
            // an expression of only this table is constrained by the other
            // side. When the constrained side is the RHS, the operator is
            // reversed: `5 > t.b` constrains `t.b < 5`.
            for (constrained, constraining, key_side, side) in [
                (
                    comparison.lhs,
                    rhs,
                    BinaryExprSide::Lhs,
                    BinaryExprSide::Rhs,
                ),
                (
                    rhs,
                    comparison.lhs,
                    BinaryExprSide::Rhs,
                    BinaryExprSide::Lhs,
                ),
            ] {
                // Look through COLLATE and a cast that keeps the stored value, such as varchar to
                // text.
                let constrained = key_operand(constrained, resolver.catalog.typer_if_any());
                let (table_col_pos, expr, is_rowid, table_column, index) = match constrained {
                    ast::Expr::Column {
                        table,
                        column,
                        database: _database,
                        is_rowid_alias: _is_rowid_alias,
                    } => {
                        if *table != table_reference.internal_id {
                            continue;
                        }
                        (
                            Some(*column),
                            None,
                            false,
                            Some(&table_reference.table.columns()[*column]),
                            index_for_column(*column),
                        )
                    }
                    ast::Expr::RowId {
                        table,
                        database: _database,
                    } => {
                        if *table != table_reference.internal_id {
                            continue;
                        }
                        let table_column =
                            rowid_alias_column.map(|alias| &table_reference.table.columns()[alias]);
                        (rowid_alias_column, None, true, table_column, None)
                    }
                    _ if expression_matches_table(
                        constrained,
                        table_reference,
                        table_references,
                        subqueries,
                    ) =>
                    {
                        (None, Some(Box::new(constrained.clone())), false, None, None)
                    }
                    _ => continue,
                };
                // The comparison affinity and the NULL rule are found only
                // for a constraint, because most terms constrain no column
                // of this table.
                let Some(key_use) =
                    comparison.key_use(key_side, &context, &mut term_collations[i])?
                else {
                    continue;
                };
                let is_op = matches!(key_use.operator.as_ast_operator(), Some(ast::Operator::Is));
                let lhs_mask = table_mask_from_expr(constraining, table_references, subqueries)?;
                // `=` with a value of a column that has one row for each
                // value finds one row. PostgreSQL has the same rule
                // (var_eq_const() and var_eq_non_const() of selfuncs.c: "If
                // we matched the var to a unique index, DISTINCT or GROUP-BY
                // clause, assume there is exactly one match regardless of
                // anything else").
                let finds_one_row = !key_use.null_matching
                    && matches!(
                        key_use.operator.as_ast_operator(),
                        Some(ast::Operator::Equals | ast::Operator::Is)
                    )
                    && has_one_row_for_each_value(table_reference, table_column, index, is_rowid);
                // The rules compare the column with a value that does not
                // change from one row of the table to the next. For a
                // comparison of two columns of one table, PostgreSQL has no
                // rule (get_restriction_variable() returns false for
                // "var op var").
                let reads_own_table = position_in_masks.is_some_and(|table| lhs_mask.get(table));
                let column_estimate = table_column
                    .filter(|_| !finds_one_row && !reads_own_table)
                    .and_then(|column| {
                        ColumnEstimate::of(schema, resolver, table_reference, column)
                    });
                let from_column_stats = column_estimate.and_then(|estimate| {
                    if matches!(key_use.operator, ConstraintOperator::Like { .. }) {
                        // The statistics have the values of the text of a
                        // LIKE, and not of its pattern.
                        (key_side == BinaryExprSide::Lhs)
                            .then(|| estimate.like(&term.expr, params.sel_like))?
                    } else {
                        estimate.comparison(&key_use, constraining)
                    }
                });
                let selectivity = from_column_stats.unwrap_or_else(|| {
                    estimate_constraint_selectivity(
                        schema,
                        table_reference,
                        table_column,
                        key_use.operator,
                        key_use.null_matching,
                        index,
                        params,
                        is_rowid,
                    )
                });
                if expr.is_some() {
                    let matching_side = match side {
                        BinaryExprSide::Rhs => "lhs",
                        BinaryExprSide::Lhs => "rhs",
                    };
                    tracing::debug!(
                        table = table_reference.table.name(),
                        where_clause_pos = i,
                        operator = ?key_use.operator,
                        lhs_mask = ?lhs_mask,
                        selectivity,
                        "expr constraint ({matching_side} matches table)"
                    );
                }
                // A condition of the WHERE clause or of an inner join
                // that compares a column with a constant removes rows of the
                // table. A condition of an outer join does not.
                if let (Some(filter), Some(column)) = (cs.sample_filter.as_mut(), table_column) {
                    if lhs_mask.is_empty() && !term.origin.is_outer_join() {
                        if matches!(key_use.operator, ConstraintOperator::Like { .. }) {
                            if key_side == BinaryExprSide::Lhs {
                                filter.keep_like(i, column, &term.expr);
                            }
                        } else {
                            filter.keep_comparison(i, column, &key_use, constraining);
                        }
                    }
                }
                cs.constraints.push(Constraint {
                    where_clause_pos: (i, side),
                    operator: key_use.operator,
                    table_col_pos,
                    expr,
                    constraining_expr: None,
                    lhs_mask,
                    selectivity,
                    usable: true,
                    outer_join_compatible: can_use_before_null_extension(is_op),
                    is_rowid,
                    comparison_affinity: key_use.affinity,
                    null_matching: key_use.null_matching,
                    collation: key_use.collation,
                    typed: key_use.typed,
                    constraining_expr_is_volatile: is_volatile(constraining)?,
                    from_column_stats: from_column_stats.is_some(),
                });
            }
        }

        // `x IN (value, ...)`: the term compares x with each value of the
        // list.
        if let Some(
            comparison @ Comparison {
                rhs: Rhs::List(values),
                ..
            },
        ) = comparison
        {
            let context = ExprContext::new(Some(table_references), resolver);
            let estimated_values = values.len() as f64;
            let mut rhs_mask = TableMask::default();
            let mut rhs_is_volatile = false;
            for value in values.iter() {
                rhs_mask.union_with(&table_mask_from_expr(value, table_references, subqueries)?)?;
                rhs_is_volatile |= expr_is_volatile(value, resolver)?;
            }
            let table_stats = schema
                .analyze_stats
                .table_stats(table_reference.namespace.id, table_reference.table.name());
            let row_count = table_stats
                .and_then(|s| s.row_count)
                .unwrap_or(params.rows_per_table_fallback as u64)
                as f64;
            // The engine decides the collation of the term here, also when
            // the term constrains no column of this table.
            comparison.collation(&context, &mut term_collations[i])?;

            // Look through COLLATE and a cast that keeps the stored value, such as varchar to text.
            let lhs = key_operand(comparison.lhs, resolver.catalog.typer_if_any());
            if let Some((table_col_pos, is_rowid)) =
                in_operand_column(lhs, table_reference.internal_id, rowid_alias_column)
            {
                // The constraint is for a test of equality with each value:
                // IN, or NOT IN, which tests that no value is equal. A
                // search for each value uses the first.
                let in_test = comparison
                    .key_use(BinaryExprSide::Lhs, &context, &mut term_collations[i])?
                    .and_then(|key_use| match key_use.operator.as_ast_operator() {
                        Some(ast::Operator::Equals) => Some((key_use, false)),
                        Some(ast::Operator::NotEquals) => Some((key_use, true)),
                        // A typed list can test another operator. A search cannot use it.
                        _ => None,
                    });
                if let Some((key_use, not)) = in_test {
                    // Each value of a column that has one row for each
                    // value finds one row, as for `=`.
                    let from_column_stats = table_col_pos
                        .map(|pos| &table_reference.table.columns()[pos])
                        .filter(|column| {
                            !has_one_row_for_each_value(
                                table_reference,
                                Some(column),
                                table_col_pos.and_then(index_for_column),
                                is_rowid,
                            )
                        })
                        .and_then(|column| {
                            ColumnEstimate::of(schema, resolver, table_reference, column)
                        })
                        .and_then(|estimate| estimate.in_list(&key_use, values.iter(), not));
                    let value_selectivity = in_value_selectivity(
                        schema,
                        table_reference,
                        table_col_pos.and_then(index_for_column),
                        table_col_pos,
                        is_rowid,
                        params,
                    );
                    if let (Some(filter), Some(column)) = (
                        cs.sample_filter.as_mut(),
                        table_col_pos.map(|pos| &table_reference.table.columns()[pos]),
                    ) {
                        if rhs_mask.is_empty() && !term.origin.is_outer_join() {
                            filter.keep_in_list(i, column, &key_use, values.iter(), not);
                        }
                    }
                    cs.constraints.push(Constraint {
                        where_clause_pos: (i, BinaryExprSide::Rhs),
                        operator: ConstraintOperator::In {
                            not,
                            estimated_values,
                            value_selectivity,
                            values_of_subquery_column: None,
                        },
                        table_col_pos,
                        expr: None,
                        constraining_expr: None,
                        lhs_mask: rhs_mask,
                        selectivity: from_column_stats.unwrap_or_else(|| {
                            estimate_in_selectivity(estimated_values, row_count, not)
                        }),
                        usable: false, // `is_in_list_seek_key` decides if an IN is a seek key column
                        outer_join_compatible: can_use_before_null_extension(false),
                        is_rowid,
                        comparison_affinity: key_use.affinity,
                        null_matching: false,
                        collation: key_use.collation,
                        typed: key_use.typed,
                        constraining_expr_is_volatile: rhs_is_volatile,
                        from_column_stats: from_column_stats.is_some(),
                    });
                }
            }
        }

        // Handle IN subquery: col IN (SELECT ...)
        // With `scan`, a search of an index on the left column would not run the operator of the
        // IN, as in `float8_col IN (SELECT float4_col ..)`.
        // FIXME(pg-opfamily): SLOW. The index on the left column is not used for such an IN.
        // See https://github.com/tursodatabase/turso/issues/14119
        if let ast::Expr::SubqueryResult {
            subquery_id,
            lhs: Some(lhs_expr),
            not_in,
            query_type:
                ast::SubqueryType::In {
                    affinity_str,
                    scan: false,
                    ..
                },
        } = &term.expr
        {
            // Find the subquery to check if it's correlated
            let subquery = subqueries
                .iter()
                .find(|s| s.internal_id == *subquery_id)
                .expect("subquery not found");
            // Only use as constraint if NOT correlated
            if !subquery.correlated {
                let table_stats = schema
                    .analyze_stats
                    .table_stats(table_reference.namespace.id, table_reference.table.name());
                let row_count = table_stats
                    .and_then(|s| s.row_count)
                    .unwrap_or(params.rows_per_table_fallback as u64)
                    as f64;
                let inner_select = match &subquery.state {
                    SubqueryState::Unevaluated {
                        plan: Some(inner_plan),
                    } => match inner_plan.as_ref() {
                        Plan::Select(plan) => Some(plan),
                        _ => None,
                    },
                    _ => None,
                };
                // Use the inner plan's row count instead of always using 25.
                // FIXME: The plan does not estimate distinct result values.
                // Until it does, cap this estimate at the square root of the
                // table row count.
                let planned_rows = inner_select.and_then(|plan| plan.estimated_output_rows);
                let estimated_values = planned_rows
                    .map(|rows| rows.clamp(0.0, row_count.sqrt().max(1.0)))
                    .unwrap_or_else(|| params.in_subquery_rows.min(row_count));
                let selectivity = estimate_in_selectivity(estimated_values, row_count, *not_in);
                // SQLite's `comparisonAffinity` for IN-subquery combines the
                // LHS column affinity with each result column via
                // `sqlite3CompareAffinity` — that result is already cached on
                // `SubqueryType::In::affinity_str`. For a single-LHS-column
                // IN it is the first character; row-value IN has no single
                // resolved affinity and is left as `None`.
                let is_row_value = matches!(
                    unwrap_parens(lhs_expr.as_ref()).ok(),
                    Some(ast::Expr::Parenthesized(exprs)) if exprs.len() != 1
                );
                let cmp_aff = (!is_row_value)
                    .then(|| affinity_str.chars().next().map(Affinity::from_char))
                    .flatten();
                let cmp_collation = Some(in_subquery_collation(subquery)?);

                let lhs = key_operand(lhs_expr, resolver.catalog.typer_if_any());
                if let Some((table_col_pos, is_rowid)) =
                    in_operand_column(lhs, table_reference.internal_id, rowid_alias_column)
                {
                    let value_selectivity = in_value_selectivity(
                        schema,
                        table_reference,
                        table_col_pos.and_then(index_for_column),
                        table_col_pos,
                        is_rowid,
                        params,
                    );
                    cs.constraints.push(Constraint {
                        where_clause_pos: (i, BinaryExprSide::Rhs),
                        operator: ConstraintOperator::In {
                            not: *not_in,
                            estimated_values,
                            value_selectivity,
                            values_of_subquery_column: inner_select.and_then(|plan| {
                                values_of_first_result_column(plan, schema, resolver, params)
                            }),
                        },
                        table_col_pos,
                        expr: None,
                        constraining_expr: None,
                        lhs_mask: TableMask::default(), // non-correlated = no dependencies
                        selectivity,
                        usable: false, // IN uses a separate seek path (consider_in_list_seek)
                        outer_join_compatible: can_use_before_null_extension(false),
                        is_rowid,
                        comparison_affinity: cmp_aff,
                        null_matching: false,
                        collation: cmp_collation,
                        // The typer does not choose the operator of
                        // `x IN (SELECT y ...)`.
                        typed: false,
                        constraining_expr_is_volatile: false,
                        from_column_stats: false,
                    });
                }
            }
        }
    }
    pair_the_bounds_of_columns(&mut cs.constraints, where_clause, |column| {
        ColumnEstimate::of(
            schema,
            resolver,
            table_reference,
            &table_reference.table.columns()[column],
        )
    });
    // sort equalities first so that index keys will be properly constructed.
    // see e.g.: https://www.solarwinds.com/blog/the-left-prefix-index-rule
    // A stable partition, not a comparison: comparing two equalities as
    // "less" in both directions is not a valid ordering, and now that `IS`
    // counts as an equality there are more pairs that would hit it.
    cs.constraints
        .sort_by_key(|c| !is_equality_operator(c.operator));

    // For each constraint we found, add a reference to it for each index that may be able to use it.
    for (i, constraint) in cs.constraints.iter_mut().enumerate() {
        let is_in_key = constraint.is_in_list_seek_key(where_clause);
        // Skip constraints that don't participate in range-seek matching (IN, collation mismatches)
        if !(constraint.usable || is_in_key) || !constraint.outer_join_compatible {
            continue;
        }

        // An IN on the rowid uses [crate::translate::plan::Search::InSeek].
        if !is_in_key
            && (constraint.is_rowid
                || rowid_alias_column.is_some_and(|p| constraint.table_col_pos == Some(p)))
        {
            let rowid_candidate = cs
                .candidates
                .iter_mut()
                .find_map(|candidate| {
                    if candidate.index.is_none() {
                        Some(candidate)
                    } else {
                        None
                    }
                })
                .unwrap();
            rowid_candidate.refs.push(ConstraintRef {
                constraint_vec_pos: i,
                index_col_pos: 0,
                sort_order: SortOrder::Asc,
                nulls_order: ast::NullsOrder::First,
            });
        }
        for index in available_indexes
            .indexes_for_table(table_reference.internal_id)
            .into_iter()
            .flat_map(|indexes| indexes.iter())
            .filter(|idx| idx.index_method.is_none())
        {
            let typer = resolver.catalog.typer_if_any();
            if let Some(position_in_index) = match constraint.table_col_pos {
                Some(pos) => index.column_table_pos_to_index_pos(pos).or_else(|| {
                    relabeled_key_position(
                        index,
                        typer,
                        |key| matches!(key, ast::Expr::Column { column, .. } if *column == pos),
                    )
                }),
                None => constraint.expr.as_ref().and_then(|e| {
                    index_expression_position(index, e, table_reference).or_else(|| {
                        relabeled_key_position(index, typer, |key| {
                            schema_expr_is(Some(key), e, table_reference)
                        })
                    })
                }),
            } {
                // FIXME: An IN on the first index column still uses
                // [crate::translate::plan::Search::InSeek].
                if is_in_key && (position_in_index == 0 || index.ephemeral) {
                    continue;
                }
                // An index seek compares keys with the index column's
                // collation, so the index serves the term only when that
                // is the collation the term compares with.
                if !constraint.index_column_can_serve(&index.columns[position_in_index]) {
                    continue;
                }
                if let Some(table_col_pos) = constraint.table_col_pos {
                    let constrained_column = &table_reference.table.columns()[table_col_pos];
                    let idx_col_aff = constrained_column.affinity();
                    if !constraint.satisfies_index_affinity(idx_col_aff) {
                        continue;
                    }
                }
                if let Some(index_candidate) = cs.candidates.iter_mut().find_map(|candidate| {
                    if candidate.index.as_ref().is_some_and(|i| {
                        Arc::ptr_eq(index, i)
                            && (index.where_clause.is_none()
                                || partial_index_predicate_terms(
                                    index,
                                    table_reference,
                                    where_clause,
                                )
                                .is_some())
                    }) {
                        Some(candidate)
                    } else {
                        None
                    }
                }) {
                    index_candidate.refs.push(ConstraintRef {
                        constraint_vec_pos: i,
                        index_col_pos: position_in_index,
                        sort_order: index.columns[position_in_index].order,
                        nulls_order: index.columns[position_in_index].effective_nulls_order(),
                    });
                }
            }
        }
    }

    for candidate in cs.candidates.iter_mut() {
        // Sort by index_col_pos, ascending -- index columns must be consumed in contiguous order.
        candidate.refs.sort_by_key(|cref| cref.index_col_pos);
    }
    cs.candidates.retain(|c| {
        if let Some(idx) = &c.index {
            if idx.where_clause.is_some()
                && c.refs.is_empty()
                && partial_index_predicate_terms(idx, table_reference, where_clause).is_none()
            {
                // A partial index with no column constraints can still drive a
                // scan, but only if every conjunct of its WHERE clause is implied
                // by the query's WHERE. Otherwise it would skip rows the query
                // needs.
                return false;
            }
        }
        true
    });
    cs.temporary_index_terms =
        automatic_index_terms(table_reference, &cs, resolver.catalog.typer_if_any())?;

    // A term with OR whose conditions read only this table removes rows of
    // the table. The filter of the row sample applies the conditions that
    // the OR combines one by one: each of them is a term of a WHERE clause
    // for a second filter, which has the rows of each of them.
    let applies_or_terms = cs
        .sample_filter
        .as_ref()
        .is_some_and(|filter| !filter.is_of_parts());
    for (i, term) in where_clause.iter().enumerate() {
        if !applies_or_terms
            || term.origin.is_outer_join()
            || !matches!(
                unwrap_parens(&term.expr),
                Ok(ast::Expr::Binary(_, ast::Operator::Or, _))
            )
        {
            continue;
        }
        let tables = table_mask_from_expr(&term.expr, table_references, subqueries)?;
        if tables.count() != 1 || position_in_masks.is_none_or(|position| !tables.get(position)) {
            continue;
        }
        let mut leaves = Vec::new();
        leaves_of_condition(&term.expr, &mut leaves);
        let parts: Vec<WhereTerm> = leaves
            .into_iter()
            .map(|leaf| WhereTerm {
                expr: leaf.clone(),
                origin: term.origin,
                consumed: false,
            })
            .collect();
        let mut collations = vec![None; parts.len()];
        let of_parts = cs.sample_filter.as_ref().map(SampleFilter::of_parts);
        let of_parts = table_constraints_with_sample_filter(
            table_reference,
            &parts,
            &mut collations,
            table_references,
            available_indexes,
            subqueries,
            schema,
            params,
            resolver,
            of_parts,
        )?
        .sample_filter;
        if let (Some(filter), Some(of_parts)) = (cs.sample_filter.as_mut(), of_parts) {
            filter.keep_condition(i, &term.expr, of_parts);
        }
    }
    Ok(cs)
}

/// The number of values that the first result column of `plan` has in its
/// table. `None` if the result column is not a column of a b-tree table of
/// `plan`, or if the schema and the statistics do not give the number.
fn values_of_first_result_column(
    plan: &crate::translate::plan::SelectPlan,
    schema: &Schema,
    resolver: &Resolver,
    params: &CostModelParams,
) -> Option<f64> {
    let (table_id, column_pos, is_rowid) =
        match unwrap_parens(&plan.result_columns.first()?.expr).ok()? {
            ast::Expr::Column {
                database: _database,
                table,
                column,
                is_rowid_alias,
            } => (*table, Some(*column), *is_rowid_alias),
            ast::Expr::RowId {
                database: _database,
                table,
            } => (*table, None, true),
            _ => return None,
        };
    let table_reference = plan
        .table_references
        .joined_tables()
        .iter()
        .find(|table| table.internal_id == table_id)?;
    // A value that an index method computes, such as a score, is not a
    // column of the table.
    let is_table_column = column_pos.is_none_or(|column_pos| {
        !plan
            .table_references
            .provided_by_index_method(table_id, column_pos)
    });
    if !matches!(table_reference.table, Table::BTree(_)) || !is_table_column {
        return None;
    }
    let available_indexes =
        AvailableIndexes::for_table_references(resolver, &plan.table_references);
    let index = column_pos.and_then(|column_pos| {
        selectivity_index_for_column(schema, table_reference, &available_indexes, column_pos)
    });
    let selectivity = known_equality_selectivity(
        table_reference,
        column_pos.map(|column_pos| &table_reference.table.columns()[column_pos]),
        index,
        schema
            .analyze_stats
            .table_stats(table_reference.namespace.id, table_reference.table.name()),
        params,
        is_rowid,
    )?;
    Some(1.0 / selectivity)
}

/// The selectivity of `=` with one value on a column of `table_reference`,
/// or on its rowid when `is_rowid` is true. `None` if the schema and the
/// statistics of the table do not give it, and only a default is available.
///
/// - A rowid, a primary key of one column and a unique index on one column
///   have one row for each value.
/// - `sqlite_stat1` stores `total_rows avg_rows_per_key_col1 ..` for an
///   index, so the selectivity of its first column is
///   `avg_rows_per_key_col1 / total_rows`.
fn known_equality_selectivity(
    table_reference: &JoinedTable,
    column: Option<&Column>,
    index: Option<&Index>,
    table_stats: Option<&crate::stats::TableStat>,
    params: &CostModelParams,
    is_rowid: bool,
) -> Option<f64> {
    if has_one_row_for_each_value(table_reference, column, index, is_rowid) {
        let row_count = table_stats.and_then(|s| s.row_count).unwrap_or(0);
        return Some(if row_count > 0 {
            1.0 / row_count as f64
        } else {
            // Fallback: use hardcoded estimate based on expected table size
            1.0 / params.rows_per_table_fallback
        });
    }
    let index_stat = table_stats?.index_stat(&index?.name)?;
    match (
        index_stat.total_rows,
        index_stat.avg_rows_per_distinct_prefix.first(),
    ) {
        (Some(total), Some(&avg_rows)) if total > 0 && avg_rows > 0 => {
            Some(avg_rows as f64 / total as f64)
        }
        _ => None,
    }
}

impl Constraint {
    /// The comparison of the constraint compares the stored values of the
    /// column of `estimate` in the order of its statistics.
    pub(super) fn compares_stored_values_of(&self, estimate: &ColumnEstimate) -> bool {
        estimate.is_for_comparison(
            self.typed,
            self.collation.as_ref(),
            self.comparison_affinity,
        )
    }

    /// The comparison of the constraint compares the stored values of
    /// `column` in the order of the collation of the column.
    pub(super) fn compares_stored_values_of_column(&self, column: &Column) -> bool {
        crate::column_stats::ColumnSpec::of(column).is_some_and(|spec| {
            !self.typed
                && self.collation.as_ref() == Some(&CollationSeq::Text(spec.collation))
                && self
                    .comparison_affinity
                    .is_none_or(|affinity| column.affinity().index_affinity_ok(affinity))
        })
    }
}

/// Whether each value of the column is in at most one row: the rowid, a
/// primary key of one column, or the column of a unique index on one column.
/// `index` is the index that gives the selectivity of the column.
fn has_one_row_for_each_value(
    table_reference: &JoinedTable,
    column: Option<&Column>,
    index: Option<&Index>,
    is_rowid: bool,
) -> bool {
    // One column of a primary key with several columns is not unique on its
    // own. The same is true for the first column of a unique index on several
    // columns, like the TPC-H index on (l_orderkey, l_linenumber).
    let is_single_column_primary_key = column.is_some_and(|c| c.primary_key())
        && matches!(
            &table_reference.table,
            Table::BTree(table) if table.primary_key_columns.len() == 1
        );
    is_rowid
        || column.is_some_and(|c| c.is_rowid_alias())
        || is_single_column_primary_key
        || index.is_some_and(|index| index.unique && index.columns.len() == 1)
}

/// Give the bounds of each column that come from the statistics of the
/// column the estimate of PostgreSQL for them together
/// (clauselist_selectivity() of `src/backend/optimizer/path/clausesel.c`).
///
/// Two bounds of one side, "such as x < y AND x <= z": "Keep only the more
/// restrictive one" (addRangeClause()). A lower bound with an upper bound:
/// the two estimates are not independent, and the rule of
/// [ColumnEstimate::range_pair] gives the estimate of the pair.
///
/// The optimizer multiplies the selectivities of the constraints of a table.
/// So one bound gets the estimate of all the bounds of the column, and the
/// others get 1. The bounds of a column compare it with constants, so each
/// plan applies them together.
fn pair_the_bounds_of_columns<'a>(
    constraints: &mut [Constraint],
    where_clause: &[WhereTerm],
    estimate_of_column: impl Fn(usize) -> Option<ColumnEstimate<'a>>,
) {
    /// The bounds of one column. A bound of an ON clause of an outer join
    /// and a bound of the WHERE clause apply at different steps of the
    /// join, so they do not make a pair.
    struct Bounds {
        column: usize,
        origin: Option<JoinOrigin>,
        /// The position of the most restrictive lower bound.
        low: Option<usize>,
        /// The position of the most restrictive upper bound.
        high: Option<usize>,
    }
    let mut columns: SmallVec<[Bounds; 2]> = SmallVec::new();
    // The bounds that a more restrictive bound of the same side replaces.
    let mut replaced: SmallVec<[usize; 2]> = SmallVec::new();
    for (position, constraint) in constraints.iter().enumerate() {
        if !constraint.from_column_stats {
            continue;
        }
        let Some(column) = constraint.table_col_pos else {
            continue;
        };
        let is_low = match constraint.operator.as_ast_operator() {
            Some(ast::Operator::Greater | ast::Operator::GreaterEquals) => true,
            Some(ast::Operator::Less | ast::Operator::LessEquals) => false,
            _ => continue,
        };
        let origin = where_clause[constraint.where_clause_pos.0]
            .origin
            .join_origin();
        let bounds = match columns
            .iter()
            .position(|bounds| bounds.column == column && bounds.origin == origin)
        {
            Some(found) => &mut columns[found],
            None => {
                columns.push(Bounds {
                    column,
                    origin,
                    low: None,
                    high: None,
                });
                columns.last_mut().expect("the entry that this arm added")
            }
        };
        let kept = if is_low {
            &mut bounds.low
        } else {
            &mut bounds.high
        };
        match *kept {
            Some(other) if constraints[other].selectivity <= constraint.selectivity => {
                replaced.push(position);
            }
            Some(other) => {
                replaced.push(other);
                *kept = Some(position);
            }
            None => *kept = Some(position),
        }
    }
    for position in replaced {
        constraints[position].selectivity = 1.0;
    }
    for bounds in columns {
        let (Some(low), Some(high)) = (bounds.low, bounds.high) else {
            continue;
        };
        let Some(estimate) = estimate_of_column(bounds.column) else {
            continue;
        };
        constraints[low].selectivity =
            estimate.range_pair(constraints[low].selectivity, constraints[high].selectivity);
        constraints[high].selectivity = 1.0;
    }
}

/// Returns the position of the index key that is a relabel node or a COLLATE over a value that
/// `is_key` accepts, such as `v::text` on a varchar column. As in PostgreSQL, a search ignores
/// both nodes on the index key and on the term operand ([key_operand]).
fn relabeled_key_position(
    index: &Index,
    typer: Option<&dyn crate::dialect::DialectTyper>,
    is_key: impl Fn(&ast::Expr) -> bool,
) -> Option<usize> {
    (0..index.columns.len()).position(|pos| {
        index.bound_key_expr(pos).is_some_and(|key| {
            let under = key_operand(key, typer);
            !std::ptr::eq(under, key) && is_key(under)
        })
    })
}

/// The position of the column and whether it is the rowid, for the left
/// operand of `x IN (...)` when the operand is a column or the rowid of the
/// table `table_id`.
fn in_operand_column(
    operand: &ast::Expr,
    table_id: TableInternalId,
    rowid_alias_column: Option<usize>,
) -> Option<(Option<usize>, bool)> {
    match operand {
        ast::Expr::Column {
            table,
            column,
            database: _database,
            is_rowid_alias: _is_rowid_alias,
        } if *table == table_id => Some((Some(*column), rowid_alias_column == Some(*column))),
        ast::Expr::RowId {
            table,
            database: _database,
        } if *table == table_id => Some((rowid_alias_column, true)),
        _ => None,
    }
}

/// The collation `x IN (SELECT y ...)` compares with. The subquery's ephemeral
/// index was built with it (the collation of `x = y`), so it is read from there.
fn in_subquery_collation(subquery: &NonFromClauseSubquery) -> Result<CollationSeq> {
    let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state else {
        return Err(crate::LimboError::InternalError(
            "an IN subquery must have its plan while its terms are analyzed".into(),
        ));
    };
    match plan.select_query_destination() {
        Some(QueryDestination::EphemeralIndex { index, .. }) => {
            Ok(index.columns[0].collation.clone())
        }
        _ => Err(crate::LimboError::InternalError(
            "an IN subquery must write to an ephemeral index".into(),
        )),
    }
}

/// A reference to a [Constraint]s in a [TableConstraints] for single column.
///
/// This is specialized version of [ConstraintRef] which specifically holds range-like constraints:
/// - x = 10 (eq is set)
/// - x >= 10, x > 10 (lower_bound is set)
/// - x <= 10, x < 10 (upper_bound is set)
/// - x > 10 AND x < 20 (both lower_bound and upper_bound are set)
///
/// eq, lower_bound and upper_bound holds None or position of the constraint in the [Constraint] array

#[derive(Debug, Clone)]
pub(super) struct EqConstraintRef {
    /// Position of the constraint in the [Constraint] array.
    pub(super) constraint_pos: usize,
    /// Whether this equality comes from `IS` instead of `=`. An `IS` equality
    /// matches NULL keys, and an index (even a UNIQUE one) can store many NULL
    /// keys, so an `IS` equality does not pin the column to at most one row.
    pub(super) null_matching: bool,
    /// For `x IN (...)`: the estimated number of IN values. The search seeks
    /// once for each value, so the column holds more than one value in the
    /// rows that it returns. None for `=` and `IS`.
    pub(super) in_values: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct RangeConstraintRef {
    /// position of the column in the table definition
    pub(super) table_col_pos: Option<usize>,
    /// position of the column in the index definition
    pub(super) index_col_pos: usize,
    /// sort order for the column in the index definition
    pub sort_order: SortOrder,
    /// where the index column stores NULLs in its forward layout
    pub nulls_order: ast::NullsOrder,
    /// equality constraint
    pub(super) eq: Option<EqConstraintRef>,
    /// lower bound constraint (either > or >=)
    pub(super) lower_bound: Option<usize>,
    /// upper bound constraint (either < or <=)
    pub(super) upper_bound: Option<usize>,
}

#[derive(Debug, Clone)]
/// Represent seek range which can be used in query planning to emit range scan over table or index
pub struct SeekRangeConstraint {
    pub sort_order: SortOrder,
    pub nulls_order: ast::NullsOrder,
    pub(in crate::translate) eq: Option<(ast::Operator, ast::Expr, Affinity)>,
    pub(in crate::translate) lower_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
    pub(in crate::translate) upper_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
    /// For `x IN (...)`: the values of the IN. The search reads them in a loop
    /// and seeks once for each value. Then `eq` holds `x = x`, and the key
    /// gets the IN value, not the expression in `eq`.
    pub(in crate::translate) in_values: Option<InSeekSource>,
}

impl SeekRangeConstraint {
    fn new_eq(
        sort_order: SortOrder,
        nulls_order: ast::NullsOrder,
        eq: (ast::Operator, ast::Expr, Affinity),
    ) -> Self {
        Self {
            sort_order,
            nulls_order,
            eq: Some(eq),
            lower_bound: None,
            upper_bound: None,
            in_values: None,
        }
    }
    fn new_range(
        sort_order: SortOrder,
        nulls_order: ast::NullsOrder,
        lower_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
        upper_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
    ) -> Self {
        turso_assert!(lower_bound.is_some() || upper_bound.is_some());
        Self {
            sort_order,
            nulls_order,
            eq: None,
            lower_bound,
            upper_bound,
            in_values: None,
        }
    }
}

impl RangeConstraintRef {
    /// Convert the [RangeConstraintRef] to a [SeekRangeConstraint] usable in a [crate::translate::plan::SeekDef::key].
    pub(super) fn as_seek_range_constraint(
        &self,
        constraints: &[Constraint],
        where_clause: &[WhereTerm],
        referenced_tables: Option<&TableReferences>,
        resolver: Option<&Resolver>,
    ) -> SeekRangeConstraint {
        if let Some(EqConstraintRef {
            constraint_pos,
            in_values: Some(_),
            ..
        }) = self.eq
        {
            let constraint = &constraints[constraint_pos];
            let Some((lhs, rhs)) =
                in_list_operands(&where_clause[constraint.where_clause_pos.0].expr)
            else {
                unreachable!("an IN seek key must come from an IN list");
            };
            // The values get the affinity that the IN compares with, as in
            // [crate::translate::plan::Search::InSeek].
            let affinity = do_comparison_affinity(
                constraint.comparison_affinity.unwrap_or(Affinity::Blob),
                Affinity::None,
            );
            return SeekRangeConstraint {
                in_values: Some(InSeekSource::LiteralList {
                    values: rhs.into_iter().cloned().collect(),
                    affinity,
                }),
                ..SeekRangeConstraint::new_eq(
                    self.sort_order,
                    self.nulls_order,
                    (ast::Operator::Equals, lhs.clone(), affinity),
                )
            };
        }
        if let Some(ref eq) = self.eq {
            return SeekRangeConstraint::new_eq(
                self.sort_order,
                self.nulls_order,
                constraints[eq.constraint_pos].get_constraining_expr(
                    where_clause,
                    referenced_tables,
                    resolver,
                ),
            );
        }
        SeekRangeConstraint::new_range(
            self.sort_order,
            self.nulls_order,
            self.lower_bound.map(|x| {
                constraints[x].get_constraining_expr(where_clause, referenced_tables, resolver)
            }),
            self.upper_bound.map(|x| {
                constraints[x].get_constraining_expr(where_clause, referenced_tables, resolver)
            }),
        )
    }

    /// Whether this key column is an IN: the search seeks once for each IN
    /// value, so the column holds more than one value.
    pub(super) fn is_in_key(&self) -> bool {
        self.eq.as_ref().is_some_and(|eq| eq.in_values.is_some())
    }
}

/// Find which [Constraint]s are usable for a given join order.
/// Returns a slice of the references to the constraints that are usable.
/// A constraint is considered usable for a given table if all of the other tables referenced by the constraint
/// are on the left side in the join order relative to the table.
///
/// This enforces the normal B-tree prefix rules:
/// - usable index columns must form a contiguous prefix starting at column 0
/// - once a prefix column has no usable constraint, later columns cannot be used
/// - once a prefix column uses a range constraint, later columns cannot be used
///
/// Multiple constraints on the same index column are merged into a single
/// [RangeConstraintRef]. Equality wins over range constraints; otherwise we keep
/// at most one lower bound and one upper bound for that column.
pub(super) fn usable_constraints_for_lhs_mask(
    constraints: &[Constraint],
    refs: &[ConstraintRef],
    lhs_mask: &TableMask,
    table_idx: usize,
) -> SmallVec<[RangeConstraintRef; 2]> {
    let mut usable = SmallVec::new();
    fill_usable_constraints_for_lhs_mask(constraints, refs, lhs_mask, table_idx, &mut usable);
    usable
}

/// Like [usable_constraints_for_lhs_mask], but it writes the refs into `usable`,
/// which must be empty. A caller that tries many candidates can use one buffer
/// for all of them, and the refs are not copied when the function returns.
#[turso_macros::spec(ensures: usable_constraints_form_seek_prefix(usable))]
pub(super) fn fill_usable_constraints_for_lhs_mask(
    constraints: &[Constraint],
    refs: &[ConstraintRef],
    lhs_mask: &TableMask,
    table_idx: usize,
    usable: &mut SmallVec<[RangeConstraintRef; 2]>,
) {
    turso_debug_assert!(refs.is_sorted_by_key(|x| x.index_col_pos));
    turso_debug_assert!(usable.is_empty());

    let mut current_required_column_pos = 0;
    for cref in refs.iter() {
        let constraint = &constraints[cref.constraint_vec_pos];
        let other_side_refers_to_self = constraint.lhs_mask.get(table_idx);
        if other_side_refers_to_self {
            // Self-referential constraints cannot seed a lookup, but if they are
            // on a later index column they also terminate the usable prefix.
            if cref.index_col_pos > current_required_column_pos {
                break;
            }
            continue;
        }
        if !lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask) {
            // Join-dependent constraints are only usable when every referenced
            // outer table is already on the left side of the join order. As
            // above, a missing earlier prefix column terminates the prefix.
            if cref.index_col_pos > current_required_column_pos {
                break;
            }
            continue;
        }
        if Some(cref.index_col_pos) == usable.last().map(|x| x.index_col_pos) {
            // Merge multiple usable constraints for the same index column into a
            // single equality-or-range group.
            assert_eq!(cref.sort_order, usable.last().unwrap().sort_order);
            assert_eq!(cref.index_col_pos, usable.last().unwrap().index_col_pos);
            assert_eq!(
                constraints[cref.constraint_vec_pos].table_col_pos,
                usable.last().unwrap().table_col_pos
            );
            if usable.last().unwrap().eq.is_some() {
                // An equality already fixes this column exactly, so extra
                // constraints on the same column do not change the seek shape.
                continue;
            }
            match constraints[cref.constraint_vec_pos]
                .operator
                .as_ast_operator()
            {
                Some(ast::Operator::Greater) | Some(ast::Operator::GreaterEquals) => {
                    usable.last_mut().unwrap().lower_bound = Some(cref.constraint_vec_pos);
                }
                Some(ast::Operator::Less) | Some(ast::Operator::LessEquals) => {
                    usable.last_mut().unwrap().upper_bound = Some(cref.constraint_vec_pos);
                }
                _ => {}
            }
            continue;
        }
        if cref.index_col_pos != current_required_column_pos {
            // We found a gap in the usable prefix, so later index columns are
            // not usable for the lookup.
            break;
        }
        if usable.last().is_some_and(|x| x.eq.is_none()) {
            // The previous prefix column is already a range, so no later column
            // can participate in the seek key.
            break;
        }
        if usable.last().is_some_and(RangeConstraintRef::is_in_key) {
            // FIXME: SQLite also uses the key columns after an IN column. The
            // seek key stops at the IN column until the loop code supports
            // more than one IN column and a range after an IN column.
            break;
        }
        let operator = constraints[cref.constraint_vec_pos].operator;
        let table_col_pos = constraints[cref.constraint_vec_pos].table_col_pos;
        if is_equality_operator(operator)
            && usable
                .last()
                .is_some_and(|x| x.table_col_pos == table_col_pos)
        {
            // Duplicate equalities on the same column do not expand the usable
            // prefix or change the seek shape.
            continue;
        }
        let constraint_group = match operator.as_ast_operator() {
            Some(ast::Operator::Equals | ast::Operator::Is) => RangeConstraintRef {
                table_col_pos,
                index_col_pos: cref.index_col_pos,
                sort_order: cref.sort_order,
                nulls_order: cref.nulls_order,
                eq: Some(EqConstraintRef {
                    constraint_pos: cref.constraint_vec_pos,
                    null_matching: constraints[cref.constraint_vec_pos].null_matching,
                    in_values: None,
                }),
                lower_bound: None,
                upper_bound: None,
            },
            None => match operator {
                ConstraintOperator::In {
                    not: false,
                    estimated_values,
                    ..
                } => RangeConstraintRef {
                    table_col_pos,
                    index_col_pos: cref.index_col_pos,
                    sort_order: cref.sort_order,
                    nulls_order: cref.nulls_order,
                    eq: Some(EqConstraintRef {
                        constraint_pos: cref.constraint_vec_pos,
                        null_matching: false,
                        in_values: Some(estimated_values),
                    }),
                    lower_bound: None,
                    upper_bound: None,
                },
                _ => continue,
            },
            Some(ast::Operator::Greater) | Some(ast::Operator::GreaterEquals) => {
                RangeConstraintRef {
                    table_col_pos,
                    index_col_pos: cref.index_col_pos,
                    sort_order: cref.sort_order,
                    nulls_order: cref.nulls_order,
                    eq: None,
                    lower_bound: Some(cref.constraint_vec_pos),
                    upper_bound: None,
                }
            }
            Some(ast::Operator::Less) | Some(ast::Operator::LessEquals) => RangeConstraintRef {
                table_col_pos,
                index_col_pos: cref.index_col_pos,
                sort_order: cref.sort_order,
                nulls_order: cref.nulls_order,
                eq: None,
                lower_bound: None,
                upper_bound: Some(cref.constraint_vec_pos),
            },
            _ => continue,
        };
        usable.push(constraint_group);
        current_required_column_pos += 1;
    }
}

/// Checks the B-tree prefix rules of [usable_constraints_for_lhs_mask]: the
/// index columns are 0, 1, 2, ... and only the last column can be a range.
#[cfg(anodized_panic)]
fn usable_constraints_form_seek_prefix(usable: &[RangeConstraintRef]) -> bool {
    usable
        .iter()
        .enumerate()
        .all(|(pos, cref)| cref.index_col_pos == pos)
        && usable.iter().rev().skip(1).all(|cref| cref.eq.is_some())
}

pub(super) fn usable_constraints_for_join_order<'a>(
    constraints: &'a [Constraint],
    refs: &'a [ConstraintRef],
    join_order: &[JoinOrderMember],
) -> Result<Vec<RangeConstraintRef>> {
    turso_debug_assert!(refs.is_sorted_by_key(|x| x.index_col_pos));

    let table_idx = join_order.last().unwrap().original_idx;
    let lhs_mask = join_order
        .iter()
        .take(join_order.len() - 1)
        .map(|j| j.original_idx)
        .try_collect()?;
    Ok(usable_constraints_for_lhs_mask(constraints, refs, &lhs_mask, table_idx).into_vec())
}

/// Order key columns for a temporary index.
///
/// Equalities come first because an index cannot use a column after a range.
/// A column with both an equality and a range stays in the equality part.
pub(super) fn ordered_ephemeral_key_columns(constraints: &[&Constraint]) -> SmallVec<[usize; 4]> {
    let mut equality_cols = SmallVec::<[usize; 4]>::new();
    let mut range_only_cols = SmallVec::<[usize; 4]>::new();

    for constraint in constraints {
        let Some(col_pos) = constraint.table_col_pos else {
            continue;
        };
        match constraint.operator.as_ast_operator() {
            Some(ast::Operator::Equals | ast::Operator::Is) => equality_cols.push(col_pos),
            Some(
                ast::Operator::Greater
                | ast::Operator::GreaterEquals
                | ast::Operator::Less
                | ast::Operator::LessEquals,
            ) => range_only_cols.push(col_pos),
            _ => {}
        }
    }

    equality_cols.sort_unstable();
    equality_cols.dedup();
    range_only_cols.sort_unstable();
    range_only_cols.dedup();
    range_only_cols.retain(|col_pos| !equality_cols.contains(col_pos));

    let mut ordered = equality_cols;
    ordered.extend(range_only_cols);
    ordered
}

fn query_term_implies_predicate(query: &ast::Expr, predicate: &ast::Expr) -> bool {
    if exprs_are_equivalent(query, predicate) {
        return true;
    }
    let implied = match unwrap_parens(predicate).unwrap_or(predicate) {
        ast::Expr::Binary(left, ast::Operator::Or, right) => {
            query_term_implies_predicate(query, left) || query_term_implies_predicate(query, right)
        }
        predicate => null_test(predicate).is_some_and(|(operand, is_null)| {
            // SQLite parses `x ISNULL` like `x IS NULL`, and `x NOTNULL` like
            // `x IS NOT NULL`, so each spelling proves the other.
            let same_test = null_test(query).is_some_and(|(query_operand, query_is_null)| {
                query_is_null == is_null && exprs_are_equivalent(query_operand, operand)
            });
            same_test || (!is_null && expr_implies_not_null(query, operand, false))
        }),
    };
    // `iif(x, y)` is TRUE only when `x` is TRUE, so it implies what `x` implies.
    implied
        || iif_condition(query)
            .is_some_and(|condition| query_term_implies_predicate(condition, predicate))
}

/// Returns `(x, true)` for `x IS NULL` and `x ISNULL`, and `(x, false)` for
/// `x IS NOT NULL`, `x NOTNULL` and `x NOT NULL`.
pub(super) fn null_test(expr: &ast::Expr) -> Option<(&ast::Expr, bool)> {
    let is_null_literal = |expr: &ast::Expr| matches!(expr, ast::Expr::Literal(ast::Literal::Null));
    match unwrap_parens(expr).unwrap_or(expr) {
        ast::Expr::IsNull(operand) => Some((operand.as_ref(), true)),
        ast::Expr::NotNull(operand) => Some((operand.as_ref(), false)),
        ast::Expr::Binary(operand, ast::Operator::Is, rhs) if is_null_literal(rhs) => {
            Some((operand.as_ref(), true))
        }
        ast::Expr::Binary(operand, ast::Operator::IsNot, rhs) if is_null_literal(rhs) => {
            Some((operand.as_ref(), false))
        }
        _ => None,
    }
}

/// Returns `x` if `expr` is one of these, where `z` is NULL, FALSE or 0:
///
///   iif(x, y)    CASE WHEN x THEN y END
///   iif(x, y, z) CASE WHEN x THEN y ELSE z END
///
/// Port of SQLite's `sqlite3ExprIsIIF` (expr.c).
fn iif_condition(expr: &ast::Expr) -> Option<&ast::Expr> {
    let (condition, otherwise) = match unwrap_parens(expr).unwrap_or(expr) {
        ast::Expr::FunctionCall {
            name,
            args,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } if matches!(
            Func::resolve_function(name.as_str(), args.len()),
            Ok(Some(Func::Scalar(ScalarFunc::Iif)))
        ) =>
        {
            match args.as_slice() {
                [condition, _] => (condition, None),
                [condition, _, otherwise] => (condition, Some(otherwise)),
                _ => return None,
            }
        }
        ast::Expr::Case {
            base: None,
            when_then_pairs,
            else_expr,
        } => match when_then_pairs.as_slice() {
            [(condition, _)] => (condition, else_expr.as_ref()),
            _ => return None,
        },
        _ => return None,
    };
    otherwise
        .is_none_or(|otherwise| expr_is_never_true(otherwise))
        .then_some(condition.as_ref())
}

/// Returns true if `expr` is NULL, FALSE or an integer literal 0.
///
/// Port of SQLite's `sqlite3ExprIsNotTrue` (expr.c).
fn expr_is_never_true(expr: &ast::Expr) -> bool {
    match unwrap_parens(expr).unwrap_or(expr) {
        ast::Expr::Literal(ast::Literal::Null | ast::Literal::False) => true,
        expr => expr_is_integer_zero(expr),
    }
}

fn expr_is_integer_zero(expr: &ast::Expr) -> bool {
    use ast::UnaryOperator::{Negative, Positive};
    match unwrap_parens(expr).unwrap_or(expr) {
        ast::Expr::Unary(Positive | Negative, inner) => expr_is_integer_zero(inner),
        ast::Expr::Literal(ast::Literal::Numeric(text)) => matches!(
            parse_numeric_literal(text),
            Ok(Value::Numeric(Numeric::Integer(0)))
        ),
        _ => false,
    }
}

/// Returns true if `expr` can be TRUE only when `operand` is not NULL. With
/// `when_not_null`, the claim is stronger: `expr` can be non-NULL only when
/// `operand` is not NULL. An expression such as `NOT x` is TRUE when `x` is
/// FALSE, so it asks for the stronger claim about `x`.
///
/// Port of SQLite's `exprImpliesNotNull` (expr.c). Returns false when unsure.
fn expr_implies_not_null(expr: &ast::Expr, operand: &ast::Expr, when_not_null: bool) -> bool {
    use ast::{Operator::*, UnaryOperator};
    if exprs_are_equivalent(expr, operand) {
        return !matches!(operand, ast::Expr::Literal(ast::Literal::Null));
    }
    let implies =
        |expr: &ast::Expr, when_not_null: bool| expr_implies_not_null(expr, operand, when_not_null);
    match expr {
        // `x IN (...)` and `x NOT IN (...)` are NULL for a NULL x, unless the
        // list is empty.
        ast::Expr::InList {
            lhs,
            rhs,
            not: _not,
        } => !rhs.is_empty() && implies(lhs, true),

        // A subquery can return no rows. `x IN (...)` is then FALSE for a
        // NULL x, and `x NOT IN (...)` is TRUE.
        ast::Expr::SubqueryResult {
            lhs: Some(lhs),
            not_in: false,
            query_type: ast::SubqueryType::In { .. },
            subquery_id: _subquery_id,
        } => !when_not_null && implies(lhs, true),

        // `x BETWEEN y AND z` can be FALSE when one of its inputs is NULL.
        ast::Expr::Between {
            lhs,
            not: false,
            start,
            end,
        } => !when_not_null && (implies(start, true) || implies(end, true) || implies(lhs, true)),

        // These are NULL when an input is NULL.
        ast::Expr::Binary(
            lhs,
            Equals | NotEquals | Less | LessEquals | Greater | GreaterEquals | Add | Subtract
            | BitwiseOr | LeftShift | RightShift | Concat,
            rhs,
        ) => implies(rhs, true) || implies(lhs, true),

        // These are also NULL when an input is NULL, and they are TRUE only
        // when both inputs are TRUE.
        ast::Expr::Binary(lhs, Multiply | Modulus | BitwiseAnd | Divide, rhs) => {
            implies(rhs, when_not_null) || implies(lhs, when_not_null)
        }

        // `x IS TRUE` and `x IS FALSE` are FALSE for a NULL x.
        ast::Expr::Binary(lhs, Is, rhs) if truth_test_rhs(rhs).is_some() => {
            !when_not_null && implies(lhs, true)
        }

        ast::Expr::Unary(UnaryOperator::Not | UnaryOperator::BitwiseNot, inner) => {
            implies(inner, true)
        }
        ast::Expr::Unary(UnaryOperator::Positive | UnaryOperator::Negative, inner)
        | ast::Expr::Collate(inner, _) => implies(inner, when_not_null),
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => implies(&exprs[0], when_not_null),

        _ => false,
    }
}

/// Returns `None` if the query WHERE does not prove every conjunct in the
/// index WHERE.
///
/// Otherwise, it returns the positions of query terms that exactly match an
/// index conjunct and can be consumed. A term that proves one side of an OR
/// makes the index usable but is not returned because it must remain a filter.
///
/// For example, using this partial index:
///
/// CREATE INDEX idx on t(a) WHERE length(a) < 5 AND substr(a, 1, 1) == 'B';
///
/// this will return 1 and 2:
///
/// SELECT a FROM t WHERE substr(a, 2, 2) == 'C' AND length(a) < 5 AND substr(a, 1, 1) == 'B';
///
/// And this will return `None`:
///
/// CREATE INDEX idx on t(a) WHERE length(a) < 1234 AND substr(a, 1, 1) == 'B';
pub(super) fn partial_index_predicate_terms(
    index: &Index,
    table_reference: &JoinedTable,
    query_where_clause: &[WhereTerm],
) -> Option<SmallVec<[usize; 4]>> {
    let index_where = index
        .bound_where_clause()
        .expect("partial_index_predicate_terms requires a partial index");
    let usable_terms = || {
        query_where_clause
            .iter()
            .enumerate()
            .filter(|(_, term)| table_reference.where_term_can_prove_partial_index(term))
    };
    // Bind the index WHERE expression's column references to this query's
    // table reference so it can be compared symmetrically against bound query
    // WHERE terms. Each conjunct of the index WHERE must be implied by some
    // query WHERE term for the partial index to be safe to use.
    let mut bound = bound_to_table(index_where, table_reference.internal_id);
    rewrite_between_exprs(&mut bound, None).ok()?;
    let mut index_conjuncts: Vec<ast::Expr> = Vec::new();
    break_predicate_at_and_boundaries(bound, &mut index_conjuncts);
    let mut matched_terms = SmallVec::<[usize; 4]>::new();
    for index_conjunct in index_conjuncts.iter() {
        // As in SQLite's whereUsablePartialIndex(), a term must not prove the
        // conjunct when the conjunct's columns belong to no table: then the
        // proof does not depend on the rows of this table.
        let unbound_conjunct = without_table_columns(index_conjunct);
        let proves_from_table =
            |term: &WhereTerm| !query_term_implies_predicate(&term.expr, &unbound_conjunct);
        // A term that is the conjunct is true for every row in the index, so
        // it is consumed. Look for one first: a covering index read relies on
        // it (see `JoinedTable::apply_expression_index_coverage`).
        if let Some((term_idx, _)) = usable_terms().find(|(_, term)| {
            exprs_are_equivalent(index_conjunct, &term.expr) && proves_from_table(term)
        }) {
            if !matched_terms.contains(&term_idx) {
                matched_terms.push(term_idx);
            }
            continue;
        }
        // A term that only implies the conjunct, such as one that proves one
        // branch of an OR, makes the index usable but stays a filter.
        usable_terms().find(|(_, term)| {
            query_term_implies_predicate(&term.expr, index_conjunct) && proves_from_table(term)
        })?;
    }
    Some(matched_terms)
    // TODO: recognize more implications (e.g. `x > 10` implies `x > 5`).
}

/// Returns `expr` with its columns bound to a table that no query has, so that
/// no column of a query term matches them.
fn without_table_columns(expr: &ast::Expr) -> ast::Expr {
    let no_table = TableInternalId::from(usize::MAX);
    let mut expr = expr.clone();
    let _ = walk_expr_mut(&mut expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } = e {
            *table = no_table;
        }
        Ok(WalkControl::Continue)
    });
    expr
}

pub(in crate::translate) fn partial_index(index: Option<&Arc<Index>>) -> Option<&Index> {
    let index = index?;
    index.where_clause.as_ref()?;
    Some(index.as_ref())
}

/// Estimate the selectivity of a partial index's WHERE clause, i.e. what
/// fraction of the table's rows pass the predicate (and therefore appear in
/// the partial index). The expression is bound to the table's column space
/// first so that leaf comparisons can dispatch through the standard
/// `estimate_selectivity` path — picking up ANALYZE stats when available.
pub(super) fn estimate_partial_index_where_selectivity(
    index: &Index,
    table_reference: &JoinedTable,
    schema: &Schema,
    available_indexes: &AvailableIndexes,
    params: &CostModelParams,
) -> f64 {
    let where_expr = index
        .bound_where_clause()
        .expect("estimate_partial_index_where_selectivity requires a partial index");
    let bound = bound_to_table(where_expr, table_reference.internal_id);
    estimate_bound_expr_selectivity(&bound, table_reference, schema, available_indexes, params)
}

fn estimate_bound_expr_selectivity(
    expr: &ast::Expr,
    table_reference: &JoinedTable,
    schema: &Schema,
    available_indexes: &AvailableIndexes,
    params: &CostModelParams,
) -> f64 {
    use ast::Expr;
    let expr = crate::translate::expr::unwrap_parens(expr).unwrap_or(expr);

    // Try to resolve the constrained column from a binary leaf so we can use
    // ANALYZE-aware selectivity. Returns (Column, column_pos, is_rowid).
    let resolve_side = |side: &ast::Expr| -> Option<(Option<&Column>, Option<usize>, bool)> {
        match side {
            Expr::Column {
                table,
                column,
                database: _database,
                is_rowid_alias: _is_rowid_alias,
            } if *table == table_reference.internal_id => Some((
                Some(&table_reference.table.columns()[*column]),
                Some(*column),
                false,
            )),
            Expr::RowId {
                table,
                database: _database,
            } if *table == table_reference.internal_id => {
                let rowid_alias = table_reference
                    .columns()
                    .iter()
                    .position(|c| c.is_rowid_alias());
                Some((
                    rowid_alias.map(|p| &table_reference.table.columns()[p]),
                    rowid_alias,
                    true,
                ))
            }
            _ => None,
        }
    };
    let leaf_selectivity = |lhs: &ast::Expr, rhs: &ast::Expr, op: ConstraintOperator| -> f64 {
        let resolved = resolve_side(lhs).or_else(|| resolve_side(rhs));
        let (col, col_pos, is_rowid) = resolved.unwrap_or((None, None, false));
        let index = col_pos.and_then(|pos| {
            selectivity_index_for_column(schema, table_reference, available_indexes, pos)
        });
        // For `IS`, the key can be NULL unless one side is a non-NULL literal
        // (the constrained column is on the other side).
        let null_matching = op.as_ast_operator() == Some(ast::Operator::Is)
            && !(is_non_null_literal(lhs) || is_non_null_literal(rhs));
        estimate_constraint_selectivity(
            schema,
            table_reference,
            col,
            op,
            null_matching,
            index,
            params,
            is_rowid,
        )
    };

    match expr {
        Expr::Binary(lhs, ast::Operator::And, rhs) => {
            let l = estimate_bound_expr_selectivity(
                lhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            let r = estimate_bound_expr_selectivity(
                rhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            l * r
        }
        Expr::Binary(lhs, ast::Operator::Or, rhs) => {
            let l = estimate_bound_expr_selectivity(
                lhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            let r = estimate_bound_expr_selectivity(
                rhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            (l + r - l * r).min(1.0)
        }
        Expr::Binary(_, ast::Operator::Is, rhs)
            if matches!(rhs.as_ref(), Expr::Literal(ast::Literal::Null)) =>
        {
            params.sel_is_null
        }
        Expr::Binary(_, ast::Operator::IsNot, rhs)
            if matches!(rhs.as_ref(), Expr::Literal(ast::Literal::Null)) =>
        {
            params.sel_is_not_null
        }
        Expr::Binary(lhs, op, rhs) => leaf_selectivity(lhs, rhs, (*op).into()),
        Expr::IsNull(_) => params.sel_is_null,
        Expr::NotNull(_) => params.sel_is_not_null,
        Expr::Between {
            not,
            lhs: _lhs,
            start: _start,
            end: _end,
        } => {
            if *not {
                1.0 - params.sel_range
            } else {
                params.sel_range
            }
        }
        Expr::InList { lhs, not, rhs } => {
            let resolved = resolve_side(lhs);
            let (col, col_pos, is_rowid) = resolved.unwrap_or((None, None, false));
            let index = col_pos.and_then(|pos| {
                selectivity_index_for_column(schema, table_reference, available_indexes, pos)
            });
            estimate_constraint_selectivity(
                schema,
                table_reference,
                col,
                ConstraintOperator::In {
                    not: *not,
                    estimated_values: rhs.len() as f64,
                    value_selectivity: in_value_selectivity(
                        schema,
                        table_reference,
                        index,
                        col_pos,
                        is_rowid,
                        params,
                    ),
                    values_of_subquery_column: None,
                },
                false,
                index,
                params,
                is_rowid,
            )
        }
        Expr::Like {
            not,
            lhs: _lhs,
            op: _op,
            rhs: _rhs,
            escape: _escape,
        } => {
            if *not {
                params.sel_not_like
            } else {
                params.sel_like
            }
        }
        Expr::Unary(ast::UnaryOperator::Not, inner) => {
            1.0 - estimate_bound_expr_selectivity(
                inner,
                table_reference,
                schema,
                available_indexes,
                params,
            )
        }
        _ => params.sel_other,
    }
}

/// The selectivity of `=` with one value on the column at `table_col_pos`, or
/// on the rowid when `is_rowid` is true. `index` is the index whose stats give
/// the estimate, as for an `=` constraint.
fn in_value_selectivity(
    schema: &Schema,
    table_reference: &JoinedTable,
    index: Option<&Index>,
    table_col_pos: Option<usize>,
    is_rowid: bool,
    params: &CostModelParams,
) -> f64 {
    let column = table_col_pos.map(|pos| &table_reference.table.columns()[pos]);
    estimate_constraint_selectivity(
        schema,
        table_reference,
        column,
        ConstraintOperator::from(ast::Operator::Equals),
        false,
        index,
        params,
        is_rowid,
    )
}

pub(super) fn convert_to_vtab_constraint(
    constraints: &[Constraint],
    join_order: &[JoinOrderMember],
) -> Result<Vec<ConstraintInfo>> {
    let table_idx = join_order.last().unwrap().original_idx;
    let lhs_mask: TableMask = join_order
        .iter()
        .take(join_order.len() - 1)
        .map(|j| j.original_idx)
        .try_collect()?;
    let constraints = constraints
        .iter()
        .enumerate()
        .filter_map(|(i, constraint)| {
            // SQLite does not show an outer-join-incompatible term to xBestIndex.
            // The `usable` field in ConstraintInfo only reports input readiness.
            if !constraint.outer_join_compatible {
                return None;
            }
            let table_col_pos = constraint.table_col_pos?;
            let other_side_refers_to_self = constraint.lhs_mask.get(table_idx);
            if other_side_refers_to_self {
                return None;
            }
            let all_required_tables_are_on_left_side =
                lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask);
            to_ext_constraint_op(&constraint.operator).map(|op| ConstraintInfo {
                column_index: table_col_pos as u32,
                op,
                usable: all_required_tables_are_on_left_side,
                index: i,
            })
        })
        .collect();
    Ok(constraints)
}

/// Whether `op` constrains an index column to a single value, making it usable
/// as an index seek key.
///
/// `IS` belongs here next to `=`: SQLite treats it as an index-usable equality
/// that additionally matches NULL (`x IS NULL` seeks the index's NULL entries,
/// and `x IS ?` with a NULL bind finds the rows whose key component is NULL).
/// The only difference is in codegen: an `=` seek can stop early when its key is
/// NULL because `NULL = NULL` is not true, while an `IS` seek must seek with the
/// NULL key. See [`SeekDef::is_null_matching_key_component`].
fn is_equality_operator(op: ConstraintOperator) -> bool {
    matches!(
        op.as_ast_operator(),
        Some(ast::Operator::Equals | ast::Operator::Is)
    )
}

fn to_ext_constraint_op(op: &ConstraintOperator) -> Option<ConstraintOp> {
    let ConstraintOperator::AstNativeOperator(op) = op else {
        return None;
    };
    match op {
        ast::Operator::Equals => Some(ConstraintOp::Eq),
        ast::Operator::Less => Some(ConstraintOp::Lt),
        ast::Operator::LessEquals => Some(ConstraintOp::Le),
        ast::Operator::Greater => Some(ConstraintOp::Gt),
        ast::Operator::GreaterEquals => Some(ConstraintOp::Ge),
        ast::Operator::NotEquals => Some(ConstraintOp::Ne),
        _ => None,
    }
}

/// Result of analyzing a single term for multi-index scan potential.
/// The AND analysis of a multi-index scan makes one for each branch.
#[derive(Debug)]
pub(super) struct AnalyzedTerm {
    /// The constraint derived from this term.
    pub(super) constraint: Constraint,
    /// The best index for this term, if any.
    pub(super) best_index: Option<Arc<Index>>,
    /// Constraint references for this term.
    pub(super) constraint_refs: Vec<RangeConstraintRef>,
}

/// Lightweight prepass result for a binary term that can seed a multi-index branch.
#[derive(Debug, Clone)]
pub(super) struct IndexableTermSummary {
    /// The constrained table column, if any.
    pub(super) table_col_pos: Option<usize>,
    /// The chosen index for this term, or `None` for rowid access.
    pub(super) best_index: Option<Arc<Index>>,
}

struct BinaryTermIndexInfo<'a> {
    /// What the term tests about the column or the rowid.
    key_use: KeyUse,
    table_col_pos: Option<usize>,
    constraining_expr: &'a ast::Expr,
    side: BinaryExprSide,
    is_rowid: bool,
}

/// The index that can find the values of a binary term.
struct BinaryTermIndexMatch {
    best_index: Option<Arc<Index>>,
    constraint_refs: Vec<RangeConstraintRef>,
}

impl AccessMethodSearch<'_, '_> {
    /// Summarize a binary term that constrains `rhs_table` with a value that
    /// does not depend on another table of the query, such as `t.a = 5`.
    /// Return `None` for other terms, such as the join term `t.a = u.b`.
    pub(super) fn summarize_binary_term_for_index(
        &self,
        expr: &ast::Expr,
    ) -> Option<IndexableTermSummary> {
        let JoinPlanningContext {
            table_references,
            subqueries,
            resolver,
            ..
        } = *self.planning_context;
        let rowid_alias_column = self
            .rhs_table
            .columns()
            .iter()
            .position(|c| c.is_rowid_alias());
        let info = analyze_binary_term_index_info(
            expr,
            self.rhs_table.internal_id,
            rowid_alias_column,
            &ExprContext::new(Some(table_references), resolver),
        )?;
        let lhs_mask = table_mask_from_expr(info.constraining_expr, table_references, subqueries)
            .unwrap_or_else(|_| TableMask::default());
        if !lhs_mask.is_empty() {
            return None;
        }
        let index_match = self.match_binary_term_to_index(&info, rowid_alias_column)?;

        Some(IndexableTermSummary {
            table_col_pos: info.table_col_pos,
            best_index: index_match.best_index,
        })
    }

    /// Analyzes a single binary expression to determine if it can use an index
    /// of `rhs_table`. The AND analysis of a multi-index scan uses this.
    /// Returns `Some(AnalyzedTerm)` if the expression is a usable indexed constraint,
    /// `None` otherwise.
    pub(super) fn analyze_binary_term_for_index(
        &self,
        expr: &ast::Expr,
        where_term_idx: usize,
    ) -> Option<AnalyzedTerm> {
        let Self {
            planning_context,
            rhs_table: table_reference,
            ..
        } = *self;
        let JoinPlanningContext {
            schema,
            table_references,
            subqueries,
            params,
            resolver,
            ..
        } = *planning_context;
        let table_id = table_reference.internal_id;
        let rowid_alias_column = table_reference
            .columns()
            .iter()
            .position(|c| c.is_rowid_alias());
        let info = analyze_binary_term_index_info(
            expr,
            table_id,
            rowid_alias_column,
            &ExprContext::new(Some(table_references), resolver),
        )?;
        let BinaryTermIndexMatch {
            best_index,
            constraint_refs,
        } = self.match_binary_term_to_index(&info, rowid_alias_column)?;
        let BinaryTermIndexInfo {
            key_use:
                KeyUse {
                    operator,
                    collation,
                    affinity,
                    null_matching,
                    typed,
                },
            table_col_pos,
            constraining_expr,
            side,
            is_rowid,
        } = info;
        let affinity = affinity.unwrap_or(Affinity::Blob);

        let table_column = table_col_pos.and_then(|pos| table_reference.table.columns().get(pos));
        let selectivity = estimate_constraint_selectivity(
            schema,
            table_reference,
            table_column,
            operator,
            null_matching,
            best_index.as_deref(),
            params,
            is_rowid,
        );

        let lhs_mask = table_mask_from_expr(constraining_expr, table_references, subqueries)
            .unwrap_or_else(|_| TableMask::default());
        let is_volatile = expr_is_volatile(constraining_expr, resolver).ok()?;

        // Cannot use index seek if the constraining expression references the same table
        // being scanned, since the expression value varies per row and cannot be evaluated
        // before the scan (e.g. TYPEOF(b) NOT BETWEEN a AND a where both columns are from
        // the same table).
        if let Some(table_pos) = table_references
            .joined_tables()
            .iter()
            .position(|t| t.internal_id == table_id)
        {
            if lhs_mask.get(table_pos) {
                return None;
            }
        }

        // Store the pre-computed constraining expression for multi-index branches
        let stored_constraining_expr = operator
            .as_ast_operator()
            .map(|ast_op| Box::new((ast_op, constraining_expr.clone(), affinity)));

        let constraint = Constraint {
            where_clause_pos: (where_term_idx, side),
            operator,
            table_col_pos,
            expr: None,
            constraining_expr: stored_constraining_expr,
            lhs_mask,
            selectivity,
            usable: true,
            outer_join_compatible: true,
            is_rowid,
            comparison_affinity: Some(affinity),
            null_matching,
            collation,
            typed,
            constraining_expr_is_volatile: is_volatile,
            from_column_stats: false,
        };

        Some(AnalyzedTerm {
            constraint,
            best_index,
            constraint_refs,
        })
    }

    /// Find the index of `rhs_table` that can look up the values of the term
    /// that `info` describes. Return `None` if no index and no rowid lookup can.
    fn match_binary_term_to_index(
        &self,
        info: &BinaryTermIndexInfo,
        rowid_alias_column: Option<usize>,
    ) -> Option<BinaryTermIndexMatch> {
        let (best_index, constraint_refs) =
            self.find_best_index_for_constraint(info, rowid_alias_column);
        if constraint_refs.is_empty() {
            return None;
        }

        Some(BinaryTermIndexMatch {
            best_index,
            constraint_refs,
        })
    }

    /// Find the best index for a single constraint.
    fn find_best_index_for_constraint(
        &self,
        info: &BinaryTermIndexInfo,
        rowid_alias_column: Option<usize>,
    ) -> (Option<Arc<Index>>, Vec<RangeConstraintRef>) {
        let BinaryTermIndexInfo {
            key_use:
                KeyUse {
                    operator,
                    ref collation,
                    affinity,
                    ..
                },
            table_col_pos,
            is_rowid,
            ..
        } = *info;
        let affinity = affinity.unwrap_or(Affinity::Blob);
        let table_reference = self.rhs_table;
        let query_where_clause = self.planning_context.where_clause;
        let indexes = self
            .planning_context
            .available_indexes
            .indexes_for_table(table_reference.internal_id);

        // Handle implicit rowid (no alias column, table_col_pos is None)
        if is_rowid && table_col_pos.is_none() {
            let constraint_ref =
                single_constraint_ref(None, SortOrder::Asc, ast::NullsOrder::First, operator);
            return (None, vec![constraint_ref]);
        }

        let Some(col_pos) = table_col_pos else {
            return (None, vec![]);
        };

        // Check rowid index first if this is a rowid constraint
        if rowid_alias_column == Some(col_pos) {
            let constraint_ref = single_constraint_ref(
                Some(col_pos),
                SortOrder::Asc,
                ast::NullsOrder::First,
                operator,
            );
            return (None, vec![constraint_ref]);
        }

        if !table_reference
            .table
            .columns()
            .get(col_pos)
            .is_some_and(|column| column.affinity().index_affinity_ok(affinity))
        {
            return (None, vec![]);
        }

        // Find the best index that has this column as its first column
        if let Some(indexes) = indexes {
            for index in indexes.iter().filter(|idx| idx.index_method.is_none()) {
                if index.where_clause.is_some()
                    && partial_index_predicate_terms(
                        index.as_ref(),
                        table_reference,
                        query_where_clause,
                    )
                    .is_none()
                {
                    continue;
                }
                if let Some(idx_col_pos) = index.column_table_pos_to_index_pos(col_pos) {
                    // For multi-index OR, we prefer indexes where the constraint column
                    // is the first column (leftmost prefix)
                    if idx_col_pos == 0 && collation.as_ref() == Some(&index.columns[0].collation) {
                        let constraint_ref = single_constraint_ref(
                            Some(col_pos),
                            index.columns[0].order,
                            index.columns[0].effective_nulls_order(),
                            operator,
                        );
                        return (Some(index.clone()), vec![constraint_ref]);
                    }
                }
            }
        }

        (None, vec![])
    }
}

/// What the term `expr` tests about a column of the table `table_id`, or
/// about its rowid, when a search on an index or on the rowid can use the
/// term. None for each other term.
fn analyze_binary_term_index_info<'a>(
    expr: &'a ast::Expr,
    table_id: TableInternalId,
    rowid_alias_column: Option<usize>,
    context: &ExprContext<'_, '_>,
) -> Option<BinaryTermIndexInfo<'a>> {
    let comparison = comparison_of(expr).ok().flatten()?;
    let lhs = comparison.lhs;
    let Rhs::Value(rhs) = comparison.rhs else {
        return None;
    };

    // Check if this is an indexable constraint on our table
    let (table_col_pos, constraining_expr, side, is_rowid) = match lhs {
        ast::Expr::Column {
            table,
            column,
            database: _database,
            is_rowid_alias: _is_rowid_alias,
        } if *table == table_id => (Some(*column), rhs, BinaryExprSide::Rhs, false),
        ast::Expr::RowId {
            table,
            database: _database,
        } if *table == table_id => (rowid_alias_column, rhs, BinaryExprSide::Rhs, true),
        _ => match rhs {
            ast::Expr::Column {
                table,
                column,
                database: _database,
                is_rowid_alias: _is_rowid_alias,
            } if *table == table_id => (Some(*column), lhs, BinaryExprSide::Lhs, false),
            ast::Expr::RowId {
                table,
                database: _database,
            } if *table == table_id => (rowid_alias_column, lhs, BinaryExprSide::Lhs, true),
            _ => return None, // Doesn't reference our table
        },
    };

    // The key is the operand that `constraining_expr` is not. For the right
    // operand the term tests the mirrored operator: `1 > t.b` tests `t.b < 1`.
    let key_side = match side {
        BinaryExprSide::Rhs => BinaryExprSide::Lhs,
        BinaryExprSide::Lhs => BinaryExprSide::Rhs,
    };
    let key_use = comparison
        .key_use(key_side, context, &mut None)
        .ok()
        .flatten()?;

    // Check if the operator is usable for index seeks
    let is_usable_op = matches!(
        key_use.operator.as_ast_operator(),
        Some(
            ast::Operator::Equals
                | ast::Operator::Greater
                | ast::Operator::GreaterEquals
                | ast::Operator::Less
                | ast::Operator::LessEquals
        )
    );

    if !is_usable_op {
        return None;
    }

    Some(BinaryTermIndexInfo {
        key_use,
        table_col_pos,
        constraining_expr,
        side,
        is_rowid,
    })
}

/// The reference to the single constraint of a one-term branch: the first
/// column of the index (or the rowid), used as an equality, a lower bound or
/// an upper bound as `operator` says.
fn single_constraint_ref(
    table_col_pos: Option<usize>,
    sort_order: SortOrder,
    nulls_order: ast::NullsOrder,
    operator: ConstraintOperator,
) -> RangeConstraintRef {
    let operator = operator.as_ast_operator();
    RangeConstraintRef {
        table_col_pos,
        index_col_pos: 0,
        sort_order,
        nulls_order,
        eq: (operator == Some(ast::Operator::Equals)).then_some(EqConstraintRef {
            constraint_pos: 0,
            null_matching: false,
            in_values: None,
        }),
        lower_bound: match operator {
            Some(ast::Operator::Greater | ast::Operator::GreaterEquals) => Some(0),
            _ => None,
        },
        upper_bound: match operator {
            Some(ast::Operator::Less | ast::Operator::LessEquals) => Some(0),
            _ => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn not_in_empty_list_does_not_imply_not_null() {
        let column = ast::Expr::Column {
            database: None,
            table: TableInternalId::from(1),
            column: 0,
            is_rowid_alias: false,
        };
        let not_in = |rhs| ast::Expr::InList {
            lhs: Box::new(column.clone()),
            not: true,
            rhs,
        };
        let value = Box::new(ast::Expr::Literal(ast::Literal::Numeric("1".into())));

        assert!(expr_implies_not_null(&not_in(vec![value]), &column, false));
        assert!(!expr_implies_not_null(&not_in(vec![]), &column, false));
    }
}
