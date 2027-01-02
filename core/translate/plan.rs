use crate::ast::{
    self, Expr, FrameBound, FrameClause, FrameMode, ResolveType, SortOrder, SubqueryType,
};
use crate::dialect::WindowArgumentEvaluation;
use crate::namespace::NamespaceRef;
use crate::schema::ident::{IdentRules, SqliteIdentRules};
use crate::security::permission::{ColumnUse, RecordedPermissions};
use crate::{
    alloc::{self, TursoIteratorExt, TursoTryWithCapacityExt, TursoVecExt},
    function::{AccumulatorFunc, AggFunc},
    schema::{
        BTreeTable, ColDef, Column, FromClauseSubquery, Index, IndexColumn,
        ParenthesizedJoinColumnVisibility, PseudoCursorType, RecursiveCteInput, RenamedColumn,
        Table, ROWID_SENTINEL, SCHEMA_TABLE_NAME_ALT, TEMP_SCHEMA_TABLE_NAME_ALT,
    },
    translate::{
        collate::{expr_text_collation, CollationSeq},
        emitter::{Resolver, UpdateRowSource},
        expr::{
            comparison_of, expr_data_type, get_expr_affinity, lookup_unqualified_column,
            Comparison, HashUse, StorageClassMask,
        },
        expr_context::{ExprContext, ExprProperties},
        expression_index::{index_expression_position, schema_expr_is, single_table_column_usage},
        optimizer::{
            constraints::{BinaryExprSide, SeekRangeConstraint},
            AvailableIndexes, Optimizable,
        },
        planner::determine_where_to_eval_term,
    },
    types::KeyInfo,
    types::SeekOp,
    util::exprs_are_equivalent,
    vdbe::{
        affinity::{self, Affinity},
        builder::{CursorKey, CursorType, ProgramBuilder, Subroutine},
        insn::{to_u32, CmpInsFlags, HashDistinctData, IdxInsertFlags, Insn},
        BranchOffset, CursorID,
    },
    Result, VirtualTable, MAIN_DB_ID, TEMP_DB_ID,
};
use compact_str::CompactString;
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::{cmp::Ordering, marker::PhantomData, sync::Arc};

use crate::ast::TableInternalId;

use super::emitter::OperationMode;
use super::expr::{skip_parens_and_collate, unwrap_parens};

/// Infer the affinity of a subquery result column from its expression.
///
/// Used for subquery result columns. SQLite derives column affinity from:
/// - Column references: the declared column type
/// - CAST expressions: the cast target type
/// - Subqueries: recursively from the subquery's result expression
/// - Literals, function calls, and other computed expressions: no affinity
///
/// The affinity (and whether it's a real declared one) determines comparison
/// behavior in IN expressions, etc.
fn infer_type_from_expr(
    expr: &ast::Expr,
    tables: Option<&TableReferences>,
    resolver: &Resolver,
) -> Affinity {
    get_expr_affinity(expr, &ExprContext::new(tables, resolver))
}

/// Computes the affinity of each column of a compound (UNION/INTERSECT/EXCEPT)
/// subquery, matching SQLite's `sqlite3SubqueryColumnTypes` (select.c). An arm
/// that is a VALUES list counts as the SELECTs SQLite builds for it (see
/// [values_parts]), so a lone VALUES list can be passed as the only arm.
///
/// For each column, scanning the arms left-to-right, the affinity is the first
/// arm's affinity, skipping leading arms that have no affinity (adopting the
/// next arm's). If every arm has no affinity the result is BLOB (none).
/// Otherwise the column keeps that affinity unless a later arm yields a
/// conflicting datatype class (TEXT affinity + a numeric arm, or numeric
/// affinity + a text arm), in which case it is downgraded to BLOB (none) so the
/// column is compared by storage class. A numeric column whose first arm's
/// expression is a CAST is also marked as SQLite's FLEXNUM (see
/// [CompoundColumnAffinity::flexible_numeric]).
pub(super) fn compound_column_affinities(
    arms: &[&SelectPlan],
    resolver: &Resolver,
) -> Vec<CompoundColumnAffinity> {
    let column_count = arms.first().map_or(0, |arm| arm.result_columns.len());
    let arm_parts: Vec<_> = arms
        .iter()
        .map(|arm| {
            let metadata = ExprContext::new(Some(&arm.table_references), resolver);
            let parts = if arm.values.is_empty() {
                vec![CompoundPart::Select(&arm.result_columns)]
            } else {
                values_parts(&arm.values, &metadata, resolver)
                    .into_iter()
                    .map(|part| match part {
                        ValuesPart::Row(row) => CompoundPart::Row(row),
                        ValuesPart::CoRoutine => CompoundPart::CoRoutine,
                    })
                    .collect()
            };
            (metadata, parts)
        })
        .collect();
    (0..column_count)
        .map(|i| compound_column_affinity(arms, &arm_parts, i))
        .collect()
}

/// One SELECT of a compound, as [compound_column_affinities] reads it.
enum CompoundPart<'a> {
    /// A SELECT with these result columns.
    Select(&'a [ResultSetColumn]),
    /// One row of a VALUES list.
    Row(&'a [Box<ast::Expr>]),
    /// Constant rows of a VALUES list read through a co-routine.
    CoRoutine,
}

fn compound_column_affinity(
    arms: &[&SelectPlan],
    arm_parts: &[(ExprContext<'_, '_>, Vec<CompoundPart>)],
    i: usize,
) -> CompoundColumnAffinity {
    let plain = |affinity| CompoundColumnAffinity {
        affinity,
        flexible_numeric: false,
    };
    let column_types = |expr: Option<&ast::Expr>, metadata: &ExprContext<'_, '_>| match expr {
        Some(expr) => (
            get_expr_affinity(expr, metadata),
            expr_data_type(expr, metadata),
        ),
        None => (Affinity::None, StorageClassMask::from_null()),
    };
    let mut parts = Vec::new();
    for (metadata, arm) in arm_parts {
        for part in arm {
            parts.push(match part {
                CompoundPart::Select(columns) => {
                    column_types(columns.get(i).map(|rc| &rc.expr), metadata)
                }
                CompoundPart::Row(row) => column_types(row.get(i).map(|expr| &**expr), metadata),
                // A co-routine's column has no affinity and can hold any type.
                CompoundPart::CoRoutine => (Affinity::None, StorageClassMask::all()),
            });
        }
    }
    let Some(&(mut affinity, _)) = parts.first() else {
        return plain(Affinity::None);
    };
    let first_expr_is_cast = match arms.first() {
        Some(arm) if arm.values.is_empty() => arm.result_columns.get(i).map(|rc| &rc.expr),
        Some(arm) => arm
            .values
            .first()
            .and_then(|row| row.get(i))
            .map(|expr| &**expr),
        None => None,
    }
    .is_some_and(|expr| matches!(unwrap_parens(expr), Ok(ast::Expr::Cast { .. })));

    let mut data_types = StorageClassMask::from_null();
    let mut idx = 0;
    // Skip leading arms with no affinity, adopting the next arm's affinity.
    while affinity == Affinity::None && idx + 1 < parts.len() {
        data_types |= parts[idx].1;
        idx += 1;
        affinity = parts[idx].0;
    }
    if affinity == Affinity::None {
        return plain(Affinity::None);
    }
    // This arm has a real affinity; accumulate the remaining arms' classes.
    for &(_, data_type) in &parts[idx + 1..] {
        data_types |= data_type;
    }
    match affinity {
        Affinity::Text if data_types.has_numeric() => plain(Affinity::Blob),
        a if a.is_numeric() && data_types.has_text() => plain(Affinity::Blob),
        a if a.is_numeric() && parts.len() > 1 && first_expr_is_cast => CompoundColumnAffinity {
            affinity: a,
            flexible_numeric: true,
        },
        _ => plain(affinity),
    }
}

/// The affinity of a column of a compound SELECT or a VALUES list.
pub(super) struct CompoundColumnAffinity {
    pub(super) affinity: Affinity,
    /// Whether SQLite gives the column its FLEXNUM affinity instead. CREATE
    /// TABLE AS then declares the column NUM and stores each value with its
    /// own type, so a REAL from the first SELECT does not turn the integers of
    /// the others into reals. No SELECT gives text here, so storing the values
    /// without any conversion is the same. Comparisons treat FLEXNUM like any
    /// numeric affinity.
    pub(super) flexible_numeric: bool,
}

/// One of the SELECTs that SQLite builds for a VALUES list.
enum ValuesPart<'a> {
    /// A single row.
    Row(&'a [Box<ast::Expr>]),
    /// Constant rows read through a co-routine. Its columns have no affinity
    /// and can hold values of any type.
    CoRoutine,
}

/// The SELECTs that SQLite combines with UNION ALL for a VALUES list, as
/// `sqlite3MultiValues` (insert.c) builds them. A row is a SELECT of its own
/// when it is not constant, or when the SELECT before it is a single row that
/// is not constant or has an affinity. Other rows go into a co-routine.
///
/// SQLite also gives every row its own SELECT when the statement has a WITH
/// clause or belongs to the schema, such as a view. Turso does not do that, so
/// there a constant row after a first row without affinity does not count.
#[allow(clippy::vec_box)]
fn values_parts<'a>(
    values: &'a [Vec<Box<ast::Expr>>],
    metadata: &impl ExprProperties,
    resolver: &Resolver,
) -> Vec<ValuesPart<'a>> {
    let is_constant = |row: &[Box<ast::Expr>]| row.iter().all(|expr| expr.is_constant(resolver));
    let has_affinity = |row: &[Box<ast::Expr>]| {
        row.iter()
            .any(|expr| get_expr_affinity(expr, metadata) != Affinity::None)
    };
    let mut parts = Vec::new();
    for row in values {
        let joins_co_routine = match parts.last() {
            None => false,
            Some(ValuesPart::Row(previous)) => {
                is_constant(row) && is_constant(previous) && !has_affinity(previous)
            }
            Some(ValuesPart::CoRoutine) => is_constant(row),
        };
        match parts.last_mut() {
            Some(last) if joins_co_routine => *last = ValuesPart::CoRoutine,
            _ => parts.push(ValuesPart::Row(row)),
        }
    }
    parts
}

#[derive(Debug, Clone)]
pub struct ResultSetColumn {
    /// `a + 1` in `SELECT a + 1 FROM t`
    pub expr: ast::Expr,
    /// `col` in `SELECT a AS col FROM t`
    pub(crate) alias: Option<CompactString>,
    /// Original SQL expression text for display as column name.
    /// Only used when there is no explicit alias and the expression is not
    /// a simple column reference. This preserves the verbatim SQL text
    /// (e.g. "f1+F2") as the column name, matching SQLite behavior.
    pub(crate) implicit_column_name: Option<CompactString>,
    /// The name of a column reference without an alias, as written and
    /// without its table: `X` in `SELECT t.X`, `rowid` in `SELECT rowid`.
    /// It names the column in a FROM subquery or a CTE.
    pub(crate) written_name: Option<CompactString>,
    // TODO: encode which aggregates (e.g. index bitmask of plan.aggregates) are present in this column
    pub(crate) contains_aggregates: bool,
    /// The column's type in a typed dialect, once the result list is complete. In a set
    /// operation, the common type of all arms.
    pub(crate) value_type: Option<ast::ValueType>,
    /// What names the column when it has no alias. See [NameSource].
    pub(crate) name_source: NameSource,
}

impl ResultSetColumn {
    pub fn name<'a>(&'a self, tables: &'a TableReferences) -> Option<&'a str> {
        if let Some(alias) = &self.alias {
            return Some(alias);
        }
        // SQLite's parser keeps no node for parentheses, so `(t.x)` is named x.
        self.expr_name(unwrap_parens(&self.expr).unwrap_or(&self.expr), tables)
    }

    /// The name of the column this result column gives a view or CREATE
    /// TABLE AS. SQLite's sqlite3ColumnsFromExprList() names it after it resolves
    /// names: unlike `name`, it also looks through COLLATE, so
    /// `t.x COLLATE nocase` is named x. The result set itself is named by
    /// `name`, as SQLite's sqlite3GenerateColumnNames() names it
    /// `t.x COLLATE nocase`.
    pub(super) fn output_column_name<'a>(&'a self, tables: &'a TableReferences) -> Option<&'a str> {
        if let Some(alias) = &self.alias {
            return Some(alias);
        }
        self.expr_name(skip_parens_and_collate(&self.expr), tables)
    }

    /// The name of the column this result column gives a FROM subquery or a
    /// CTE. SQLite's sqlite3ColumnsFromExprList() names it before it resolves
    /// names, so a column reference has its name as written: `rowid` and
    /// `t.X` are named rowid and X, also when the table has a rowid alias
    /// column.
    fn subquery_column_name<'a>(&'a self, tables: &'a TableReferences) -> Option<&'a str> {
        if let Some(name) = self.alias.as_ref().or(self.written_name.as_ref()) {
            return Some(name);
        }
        self.output_column_name(tables)
    }

    /// The name of `expr`, which is this column's expression or a part of it
    /// that names the column: the name of a column reference, else
    /// `implicit_column_name`.
    fn expr_name<'a>(
        &'a self,
        expr: &'a ast::Expr,
        tables: &'a TableReferences,
    ) -> Option<&'a str> {
        match (&self.name_source, expr) {
            (NameSource::Text, _) => self.implicit_column_name.as_deref(),
            (NameSource::Column { .. }, ast::Expr::Column { .. } | ast::Expr::RowId { .. }) => {
                self.name_source.column().map(|(_, name)| name)
            }
            (
                _,
                ast::Expr::Column {
                    table,
                    column,
                    database: _database,
                    is_rowid_alias: _is_rowid_alias,
                },
            ) => {
                if let Some(joined_table_ref) = tables.find_joined_table_by_internal_id(*table) {
                    if let Operation::IndexMethodQuery(module) = &joined_table_ref.op {
                        if module.covered_columns.contains_key(column) {
                            return None;
                        }
                    }
                    Some(
                        joined_table_ref
                            .table
                            .get_column_at(*column)
                            .unwrap()
                            .name
                            .as_str(),
                    )
                } else {
                    // Column references an outer query table (correlated subquery).
                    let (_, table_ref) = tables.find_table_by_internal_id(*table)?;
                    Some(table_ref.get_column_at(*column)?.name.as_str())
                }
            }
            (
                _,
                ast::Expr::RowId {
                    table,
                    database: _database,
                },
            ) => {
                let (_, table_ref) = tables.find_table_by_internal_id(*table)?;
                column_name_of(table_ref, None)
            }
            _ => self.implicit_column_name.as_deref(),
        }
    }

    /// Returns the canonical short type name for this column's affinity,
    /// matching SQLite's `azType[]` in `createTableStmt()` (build.c).
    pub(super) fn declared_type(
        &self,
        tables: &TableReferences,
        resolver: &Resolver,
    ) -> &'static str {
        get_expr_affinity(&self.expr, &ExprContext::new(Some(tables), resolver)).short_type_name()
    }
}

/// What names a result column that has no alias. The planner records it when
/// it binds the column, as SQLite names the result columns before it rewrites
/// them. A rewrite, such as the window rewrite or the unnesting of a
/// subquery, can later replace the expression with a column of a subquery,
/// but the name stays.
#[derive(Debug, Clone)]
pub(crate) enum NameSource {
    /// The expression as it is when the name is asked for. The columns that
    /// the planner makes have this source.
    Expression,
    /// `implicit_column_name`: the bound expression is not a column
    /// reference.
    Text,
    /// The column that the bound expression reads: column `column` of
    /// `table`, or its rowid when `column` is None.
    Column { table: Table, column: Option<usize> },
}

impl NameSource {
    /// The source of the name of a result column with the bound expression
    /// `expr`. A column reference records the column of `tables` that it
    /// reads. Without `tables`, a column reference is named by its expression.
    pub(super) fn of(expr: &ast::Expr, tables: Option<&TableReferences>) -> Self {
        let (table, column) = match skip_parens_and_collate(expr) {
            ast::Expr::Column {
                database: _database,
                table,
                column,
                is_rowid_alias: _is_rowid_alias,
            } => (*table, Some(*column)),
            ast::Expr::RowId {
                database: _database,
                table,
            } => (*table, None),
            _ => return Self::Text,
        };
        match tables.and_then(|tables| tables.find_table_by_internal_id(table)) {
            Some((_, table)) => Self::Column {
                table: table.clone(),
                column,
            },
            None => Self::Expression,
        }
    }

    /// For a `Column` source, its table and the name of its column.
    pub(crate) fn column(&self) -> Option<(&Table, &str)> {
        let Self::Column { table, column } = self else {
            return None;
        };
        Some((table, column_name_of(table, *column)?))
    }
}

/// The name of column `column` of `table`, or of its rowid when `column` is
/// None: the name of the rowid alias column, else `rowid`.
fn column_name_of(table: &Table, column: Option<usize>) -> Option<&str> {
    let Some(column) = column else {
        let rowid_alias = match table {
            Table::BTree(table) => table.get_rowid_alias_column(),
            _ => None,
        };
        return Some(rowid_alias.map_or("rowid", |(_, column)| column.name.as_str()));
    };
    Some(table.get_column_at(column)?.name.as_str())
}

#[derive(Debug, Clone)]
pub struct GroupBy {
    pub(crate) exprs: Vec<ast::Expr>,
    /// Sort direction for each GROUP BY key column. Always present once
    /// `compute_group_by_sort_order` has run; the outer optimizer reads
    /// this to derive the materialized CTE's output order.
    pub sort_order: Vec<SortOrder>,
    /// NULLS ordering for each GROUP BY key column. Populated when ORDER BY
    /// with explicit NULLS FIRST/LAST is merged into GROUP BY.
    pub nulls_order: Vec<Option<ast::NullsOrder>>,
    /// When true the scan already provides the GROUP BY order and no
    /// sorter is emitted. The `sort_order` is kept so that the outer
    /// query can still read the effective output order.
    pub(super) sort_elided: bool,
    /// having clause split into a vec at 'AND' boundaries.
    pub(crate) having: Option<Vec<ast::Expr>>,
    /// Columns that are read by subqueries running once per group, and GROUP BY
    /// expressions in the direct arguments of aggregates. The table scan has
    /// moved on by then, so each group saves these values, like the columns of
    /// its result row.
    pub(super) exprs_saved_for_output: Vec<ast::Expr>,
    /// True when the optimizer added this GROUP BY while unnesting a subquery.
    pub(super) synthesized: bool,
}

/// The JOIN that supplied a term and whether that JOIN keeps unmatched rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinOrigin {
    /// An ON or USING term from an inner join.
    Inner(TableInternalId),
    /// An ON or USING term from an outer join.
    Outer(TableInternalId),
    /// A term from the subquery of a NOT EXISTS that became an anti-join.
    Anti(TableInternalId),
}

impl JoinOrigin {
    pub fn new(right_table: TableInternalId, is_outer: bool) -> Self {
        if is_outer {
            Self::Outer(right_table)
        } else {
            Self::Inner(right_table)
        }
    }

    /// Get the right table of the JOIN.
    pub(crate) fn right_table(self) -> TableInternalId {
        match self {
            Self::Inner(table) | Self::Outer(table) | Self::Anti(table) => table,
        }
    }

    /// Get the right table only when the JOIN is outer.
    pub(super) fn outer_table(self) -> Option<TableInternalId> {
        match self {
            Self::Inner(_) | Self::Anti(_) => None,
            Self::Outer(table) => Some(table),
        }
    }

    /// Whether the JOIN is outer.
    pub(crate) fn is_outer(self) -> bool {
        matches!(self, Self::Outer(_))
    }
}

/// The SQL source that supplied a term.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WhereTermOrigin {
    /// A term from a WHERE clause.
    Where,
    /// A term from an ON or USING clause.
    ///
    /// An outer-join term must run in its right-table loop, even when it reads
    /// only left tables. An earlier check can remove a required NULL row.
    Join(JoinOrigin),
    /// A hidden-column constraint made from a table-function argument.
    ///
    /// This term also has a join origin. The separate variant lets the
    /// unmatched-right read rebuild the argument instead of treating it as an ON term.
    TableFunction(JoinOrigin),
}

impl WhereTermOrigin {
    /// Get the join origin when the term belongs to a join source.
    pub(crate) fn join_origin(self) -> Option<JoinOrigin> {
        match self {
            Self::Where => None,
            Self::Join(origin) | Self::TableFunction(origin) => Some(origin),
        }
    }

    pub(super) fn is_outer_join(self) -> bool {
        self.join_origin().is_some_and(JoinOrigin::is_outer)
    }

    /// Get the table for a table-function argument.
    pub(super) fn table_function_table(self) -> Option<TableInternalId> {
        match self {
            Self::TableFunction(origin) => Some(origin.right_table()),
            Self::Where | Self::Join(_) => None,
        }
    }
}

/// In a query plan, WHERE clause conditions and JOIN conditions are all folded into a vector of WhereTerm.
/// This is done so that we can evaluate the conditions at the correct loop depth.
/// We also need to keep track of whether the condition came from an OUTER JOIN. Take this example:
/// SELECT * FROM users u LEFT JOIN products p ON u.id = 5.
/// Even though the condition only refers to 'u', we CANNOT evaluate it at the users loop, because we need to emit NULL
/// values for the columns of 'p', for EVERY row in 'u', instead of completely skipping any rows in 'u' where the condition is false.
#[derive(Debug, Clone)]
pub struct WhereTerm {
    /// The original condition expression.
    pub expr: ast::Expr,
    /// The clause or table function that supplied this term.
    pub(crate) origin: WhereTermOrigin,
    /// Whether the condition has been consumed by the optimizer in some way, and it should not be evaluated
    /// in the normal place where WHERE terms are evaluated.
    /// A term may have been consumed e.g. if:
    /// - it has been converted into a constraint in a seek key
    /// - it has been removed due to being trivially true or false
    pub consumed: bool,
}

impl WhereTerm {
    pub(super) fn should_eval_before_loop(
        &self,
        join_order: &[JoinOrderMember],
        subqueries: &[NonFromClauseSubquery],
        table_references: Option<&TableReferences>,
        resolver: &Resolver,
    ) -> bool {
        if self.consumed {
            return false;
        }
        let Ok(eval_at) = self.eval_at(join_order, subqueries, table_references, resolver) else {
            return false;
        };
        eval_at == EvalAt::BeforeLoop
    }

    pub(super) fn should_eval_at_loop(
        &self,
        loop_idx: usize,
        join_order: &[JoinOrderMember],
        subqueries: &[NonFromClauseSubquery],
        table_references: Option<&TableReferences>,
        resolver: &Resolver,
    ) -> bool {
        if self.consumed {
            return false;
        }
        let Ok(eval_at) = self.eval_at(join_order, subqueries, table_references, resolver) else {
            return false;
        };
        eval_at == EvalAt::Loop(loop_idx)
    }

    fn eval_at(
        &self,
        join_order: &[JoinOrderMember],
        subqueries: &[NonFromClauseSubquery],
        table_references: Option<&TableReferences>,
        resolver: &Resolver,
    ) -> Result<EvalAt> {
        determine_where_to_eval_term(self, join_order, subqueries, table_references, resolver)
    }
}

impl From<Expr> for WhereTerm {
    fn from(value: Expr) -> Self {
        Self {
            expr: value,
            origin: WhereTermOrigin::Where,
            consumed: false,
        }
    }
}

/// The loop index where to evaluate the condition.
/// For example, in `SELECT * FROM u JOIN p WHERE u.id = 5`, the condition can already be evaluated at the first loop (idx 0),
/// because that is the rightmost table that it references.
///
/// Conditions like 1=2 can be evaluated before the main loop is opened, because they are constant.
/// In theory we should be able to statically analyze them all and reduce them to a single boolean value,
/// but that is not implemented yet.
#[derive(Debug, Clone, PartialEq, Eq, Copy)]
pub(crate) enum EvalAt {
    Loop(usize),
    BeforeLoop,
}

#[allow(clippy::non_canonical_partial_ord_impl)]
impl PartialOrd for EvalAt {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (EvalAt::Loop(a), EvalAt::Loop(b)) => a.partial_cmp(b),
            (EvalAt::BeforeLoop, EvalAt::BeforeLoop) => Some(Ordering::Equal),
            (EvalAt::BeforeLoop, _) => Some(Ordering::Less),
            (_, EvalAt::BeforeLoop) => Some(Ordering::Greater),
        }
    }
}

impl Ord for EvalAt {
    fn cmp(&self, other: &Self) -> Ordering {
        self.partial_cmp(other)
            .expect("total ordering not implemented for EvalAt")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SubqueryEvalPhase {
    BeforeLoop,
    Loop(usize),
    /// Evaluate inside the row body so an unmatched-right scan runs it again.
    RowOutput,
    GroupedOutput,
    UngroupedAggregateOutput,
    PreWrite,
    PostWriteReturning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum SubqueryOrigin {
    #[default]
    SelectList,
    /// The arguments of a function in FROM, in a typed dialect.
    FromFunction,
    SelectWhere,
    SelectGroupBy,
    SelectHaving,
    SelectOrderBy,
    SelectLimitOffset,
    DmlWhere,
    DmlSet,
    DmlReturning,
    ExprWithoutFromClause,
}

impl SubqueryOrigin {
    pub(super) fn phase_floor(self) -> SubqueryEvalPhase {
        match self {
            SubqueryOrigin::SelectList
            | SubqueryOrigin::FromFunction
            | SubqueryOrigin::SelectWhere
            | SubqueryOrigin::SelectGroupBy
            | SubqueryOrigin::SelectHaving
            | SubqueryOrigin::SelectOrderBy
            | SubqueryOrigin::SelectLimitOffset
            | SubqueryOrigin::ExprWithoutFromClause => SubqueryEvalPhase::BeforeLoop,
            SubqueryOrigin::DmlWhere => SubqueryEvalPhase::BeforeLoop,
            SubqueryOrigin::DmlSet => SubqueryEvalPhase::PreWrite,
            SubqueryOrigin::DmlReturning => SubqueryEvalPhase::PostWriteReturning,
        }
    }

    pub(super) fn is_post_write_returning(self) -> bool {
        matches!(self, SubqueryOrigin::DmlReturning)
    }

    pub(super) fn is_write_statement(self) -> bool {
        matches!(
            self,
            SubqueryOrigin::DmlWhere | SubqueryOrigin::DmlSet | SubqueryOrigin::DmlReturning
        )
    }
}

/// One ORDER BY key of a compound SELECT:
/// `(result_column_index, sort_order, nulls_order, explicit_collation)`.
/// The column index is 0-based into the result set. The explicit collation is
/// set when the term carries a COLLATE override and otherwise the referenced
/// column's own collation is used.
pub(super) type CompoundOrderByKey = (
    usize,
    SortOrder,
    Option<ast::NullsOrder>,
    Option<CollationSeq>,
);

/// A query plan is either a SELECT or a DELETE (for now)
/// Variants are boxed so that moving a `Plan` around the prepare path
/// (returns from plan builders, argument to emitters) costs a pointer
/// move rather than ~880 B on the stack.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum Plan {
    Select(Box<SelectPlan>),
    CompoundSelect {
        left: Vec<(SelectPlan, ast::CompoundOperator)>,
        right_most: Box<SelectPlan>,
        limit: Option<Box<Expr>>,
        offset: Option<Box<Expr>>,
        /// ORDER BY for compound selects, or `None` when the query has none.
        order_by: Option<Vec<CompoundOrderByKey>>,
    },
    /// Runs the initial query once, then runs the recursive query for each queued row.
    RecursiveCte(Box<RecursiveCtePlan>),
    Delete(Box<DeletePlan>),
    Update(Box<UpdatePlan>),
}

#[derive(Debug, Clone)]
/// Everything needed to emit one self-referencing CTE.
pub struct RecursiveCtePlan {
    pub name: String,
    pub(super) initial_query: Box<Plan>,
    pub(super) recursive_query: Box<Plan>,
    pub(super) input_table_id: TableInternalId,
    pub(super) union_all: bool,
    pub limit: Option<Box<Expr>>,
    pub offset: Option<Box<Expr>>,
    pub(super) queue_order: Option<Vec<CompoundOrderByKey>>,
    pub(super) query_destination: QueryDestination,
}

impl Plan {
    /// [result_value_types] for the result columns of this query.
    pub(super) fn result_value_types(&self) -> Option<Vec<ast::ValueType>> {
        result_value_types(naming_select(self).0)
    }

    /// Return the estimated work for this plan's expected number of calls.
    pub(super) fn estimated_cost(&self) -> Option<f64> {
        match self {
            Plan::Select(plan) => plan.estimated_cost,
            Plan::CompoundSelect {
                left, right_most, ..
            } => left
                .iter()
                .map(|(plan, _)| plan.estimated_cost)
                .chain(core::iter::once(right_most.estimated_cost))
                .try_fold(0.0, |total, cost| cost.map(|cost| total + cost)),
            Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => None,
        }
    }

    /// Returns true if this SELECT plan contains a reference to the given table.
    /// For compound selects, checks all component selects.
    /// Returns false for Delete/Update plans.
    fn select_contains_table(&self, table: &Table) -> bool {
        match self {
            Plan::Select(select_plan) => select_plan.table_references.contains_table(table),
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                right_most.table_references.contains_table(table)
                    || left
                        .iter()
                        .any(|(plan, _)| plan.table_references.contains_table(table))
            }
            Plan::RecursiveCte(plan) => {
                plan.initial_query.select_contains_table(table)
                    || plan.recursive_query.select_contains_table(table)
            }
            Plan::Delete(_) | Plan::Update(_) => false,
        }
    }

    /// Returns the query destination for Select/CompoundSelect plans.
    /// Returns None for Delete/Update plans.
    pub(super) fn select_query_destination(&self) -> Option<&QueryDestination> {
        match self {
            Plan::Select(select_plan) => Some(&select_plan.query_destination),
            Plan::CompoundSelect { right_most, .. } => Some(&right_most.query_destination),
            Plan::RecursiveCte(plan) => Some(&plan.query_destination),
            Plan::Delete(_) | Plan::Update(_) => None,
        }
    }

    /// Returns a mutable reference to the query destination for Select/CompoundSelect plans.
    /// Returns None for Delete/Update plans.
    pub(super) fn select_query_destination_mut(&mut self) -> Option<&mut QueryDestination> {
        match self {
            Plan::Select(select_plan) => Some(&mut select_plan.query_destination),
            Plan::CompoundSelect { right_most, .. } => Some(&mut right_most.query_destination),
            Plan::RecursiveCte(plan) => Some(&mut plan.query_destination),
            Plan::Delete(_) | Plan::Update(_) => None,
        }
    }

    /// Returns a mutable reference to the LIMIT of a SELECT plan. For a compound
    /// SELECT it is the LIMIT of the whole compound.
    /// Returns None for Delete/Update plans.
    pub(super) fn select_limit_mut(&mut self) -> Option<&mut Option<Box<Expr>>> {
        match self {
            Plan::Select(select_plan) => Some(&mut select_plan.limit),
            Plan::CompoundSelect { limit, .. } => Some(limit),
            Plan::RecursiveCte(plan) => Some(&mut plan.limit),
            Plan::Delete(_) | Plan::Update(_) => None,
        }
    }

    /// Returns the result columns of a SELECT or compound SELECT plan. For a
    /// compound SELECT the columns of the right-most component are returned,
    /// since every component must agree on column count and naming.
    ///
    /// # Panics
    ///
    /// Panics if called on a DELETE or UPDATE plan, which have no result
    /// columns.
    #[turso_macros::spec(requires: match self {
        Plan::CompoundSelect { left, right_most, .. } => left
            .iter()
            .all(|(plan, _)| plan.result_columns.len() == right_most.result_columns.len()),
        _ => true,
    })]
    pub(super) fn select_result_columns(&self) -> &[ResultSetColumn] {
        match self {
            Plan::Select(select_plan) => &select_plan.result_columns,
            Plan::CompoundSelect { right_most, .. } => &right_most.result_columns,
            Plan::RecursiveCte(plan) => plan.initial_query.select_result_columns(),
            Plan::Delete(_) | Plan::Update(_) => {
                panic!("select_result_columns called on a non-SELECT plan")
            }
        }
    }

    /// Returns the table references of a SELECT or compound SELECT plan. For
    /// a compound SELECT the references of the right-most component are
    /// returned.
    ///
    /// # Panics
    ///
    /// Panics if called on a DELETE or UPDATE plan.
    pub(super) fn select_table_references(&self) -> &TableReferences {
        match self {
            Plan::Select(select_plan) => &select_plan.table_references,
            Plan::CompoundSelect { right_most, .. } => &right_most.table_references,
            Plan::RecursiveCte(plan) => plan.initial_query.select_table_references(),
            Plan::Delete(_) | Plan::Update(_) => {
                panic!("select_table_references called on a non-SELECT plan")
            }
        }
    }

    /// Returns the IDs of every outer-query reference that this plan actually
    /// uses. For a compound SELECT, the result spans all of its component
    /// SELECTs. DELETE and UPDATE plans have no outer-query references and
    /// always return an empty vector.
    pub(super) fn used_outer_query_ref_ids(&self) -> Vec<TableInternalId> {
        self.used_outer_query_refs()
            .iter()
            .map(|outer_ref| outer_ref.internal_id)
            .collect()
    }

    /// Returns every outer-query reference that this plan actually uses. For a
    /// compound SELECT, the result spans all of its component SELECTs. DELETE
    /// and UPDATE plans have no outer-query references and always return an
    /// empty vector.
    pub(super) fn used_outer_query_refs(&self) -> Vec<&OuterQueryReference> {
        fn collect_from_select<'a>(plan: &'a SelectPlan, out: &mut Vec<&'a OuterQueryReference>) {
            for outer_ref in plan.table_references.outer_query_refs().iter() {
                if outer_ref.is_used() {
                    out.push(outer_ref);
                }
            }
        }
        let mut ids = Vec::new();
        match self {
            Plan::Select(plan) => collect_from_select(plan, &mut ids),
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                for (plan, _) in left {
                    collect_from_select(plan, &mut ids);
                }
                collect_from_select(right_most, &mut ids);
            }
            Plan::RecursiveCte(plan) => {
                ids.extend(plan.initial_query.used_outer_query_refs());
                ids.extend(plan.recursive_query.used_outer_query_refs());
            }
            Plan::Delete(_) | Plan::Update(_) => {}
        }
        ids
    }

    /// Returns true if this plan or any of its subplans read from the given table.
    /// (Not for Delete/Update plans)
    fn reads_table(&self, namespace: NamespaceRef, table_name: &str) -> bool {
        match self {
            Plan::Select(select_plan) => select_plan.reads_table(namespace, table_name),
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                left.iter()
                    .any(|(select_plan, _)| select_plan.reads_table(namespace, table_name))
                    || right_most.reads_table(namespace, table_name)
            }
            Plan::RecursiveCte(plan) => {
                plan.initial_query.reads_table(namespace, table_name)
                    || plan.recursive_query.reads_table(namespace, table_name)
            }
            Plan::Delete(_) | Plan::Update(_) => false,
        }
    }
}

/// The destination of the results of a query.
/// Typically, the results of a query are returned to the caller.
/// However, there are some cases where the results are not returned to the caller,
/// but rather are yielded to a parent query via coroutine, or stored in a temp table,
/// later used by the parent query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EphemeralRowidMode {
    /// The last result column is used as the rowid key.
    FromResultColumns {
        /// Do not store a row whose key is NULL. The write set of an
        /// UPDATE ... FROM can give such a row: an aggregate over no rows, or
        /// a RIGHT JOIN row that matches no target row. SQLite's SRT_Upfrom
        /// skips it in the same way. Other queries never give a NULL key, so
        /// they do not emit the check.
        skip_null_key: bool,
    },
    /// Generate a fresh rowid for each inserted row.
    Auto,
}

#[derive(Debug, Clone)]
pub(crate) enum QueryDestination {
    /// The results of the query are returned to the caller.
    ResultRows,
    /// The results of the query are yielded to a parent query via coroutine.
    CoroutineYield {
        /// The register that holds the program offset that handles jumping to/from the coroutine.
        yield_reg: usize,
        /// The index of the first instruction in the bytecode that implements the coroutine.
        coroutine_implementation_start: BranchOffset,
    },
    /// The results of the query are stored in an ephemeral index,
    /// later used by the parent query.
    EphemeralIndex {
        /// The cursor ID of the ephemeral index that will be used to store the results.
        cursor_id: CursorID,
        /// The index that will be used to store the results.
        index: Arc<Index>,
        /// Optional MakeRecord affinity string to apply before inserting keys.
        /// For `IN (SELECT ...)` this must match the left-hand side expression affinity.
        affinity_str: Option<Arc<String>>,
        /// Whether this is a delete operation that will remove the index entries
        is_delete: bool,
    },
    /// The results of the query are stored in an ephemeral table,
    /// later used by the parent query.
    EphemeralTable {
        /// The cursor ID of the ephemeral table that will be used to store the results.
        cursor_id: CursorID,
        /// The table that will be used to store the results.
        table: Arc<BTreeTable>,
        /// How to determine the rowid key for inserts.
        rowid_mode: EphemeralRowidMode,
    },
    /// Insert rows produced by a recursive CTE into its work queue.
    RecursiveCteQueue {
        cursor_id: CursorID,
        queue: RecursiveCteQueue,
        /// Index of rows already produced by a recursive `UNION`.
        seen_rows: Option<(CursorID, Arc<Index>)>,
    },
    /// The result of an EXISTS subquery are stored in a single register.
    ExistsSubqueryResult {
        /// The register that holds the result of the EXISTS subquery.
        result_reg: usize,
    },
    /// The results of a subquery that is neither 'EXISTS' nor 'IN' are stored in a range of registers.
    RowValueSubqueryResult {
        /// The start register of the range that holds the result of the subquery.
        result_reg_start: usize,
        /// The number of registers that hold the result of the subquery.
        num_regs: usize,
        /// The register that counts the stored rows, when a second row is an
        /// error (see [ast::SubqueryType::RowValue]).
        row_count_reg: Option<usize>,
    },
    /// The rows of a typed `ARRAY(subquery)`. Each row adds its one column's value to the
    /// `aggregate` state in `result_reg` (see [ast::SubqueryType::Array]).
    ArraySubqueryResult {
        result_reg: usize,
        aggregate: Arc<crate::dialect::DialectAggregate>,
    },
    /// The results of the query are stored in a RowSet (for DELETE operations with triggers).
    /// Rowids are added to the RowSet using RowSetAdd, then read back using RowSetRead.
    RowSet {
        /// The register that holds the RowSet object.
        rowset_reg: usize,
    },
    /// Decision made at some point after query plan construction.
    Unset,
}

/// The B-tree that holds the work queue of a recursive CTE.
#[derive(Debug, Clone)]
pub(crate) enum RecursiveCteQueue {
    /// Without ORDER BY, rows are read in the order they were added, so the
    /// queue is an ephemeral rowid table, as in SQLite.
    Fifo { table: Arc<BTreeTable> },
    /// With ORDER BY, the queue is an ephemeral index keyed on the ORDER BY
    /// terms, then a sequence number, then the result columns.
    Ordered {
        index: Arc<Index>,
        /// Result columns that determine which queued row is read next.
        sort_keys: alloc::Vec<RecursiveCteQueueKey>,
    },
}

#[derive(Debug, Clone, Copy)]
/// One result column used to order the recursive CTE work queue.
pub(crate) struct RecursiveCteQueueKey {
    pub(super) result_column_index: usize,
    /// `None` when the index sort order already puts NULLs in the requested
    /// position.
    pub(super) nulls_override: Option<ast::NullsOrder>,
}

impl QueryDestination {
    pub(super) fn placeholder_for_subquery() -> Self {
        QueryDestination::CoroutineYield {
            yield_reg: usize::MAX, // will be set later in bytecode emission
            coroutine_implementation_start: BranchOffset::Placeholder, // will be set later in bytecode emission
        }
    }
}

/// The join order of a query. Most queries read one table, so the order
/// keeps one member inline and needs no allocation for it.
pub(super) type JoinOrder = smallvec::SmallVec<[JoinOrderMember; 1]>;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct JoinOrderMember {
    /// The internal ID of the[TableReference]
    pub table_id: TableInternalId,
    /// The index of the table in the original join order.
    /// This is used to index into e.g. [TableReferences::joined_tables()]
    pub(super) original_idx: usize,
    /// Whether this member is the right side of an OUTER JOIN
    pub(super) is_outer: bool,
}

#[derive(Debug, Clone, PartialEq)]

/// Whether a column is DISTINCT or not.
pub(crate) enum Distinctness {
    /// The column is not a DISTINCT column.
    NonDistinct,
    /// The column is a DISTINCT column,
    /// and includes a translation context for handling duplicates.
    Distinct {
        ctx: Option<DistinctCtx>,
        /// rows already come sorted by the distinct columns
        ordered: bool,
    },
    /// `DISTINCT ON`: of the rows that follow each other with equal values in the first
    /// `key_count` ORDER BY terms, only the first is returned.
    DistinctOn { key_count: usize },
    /// `DISTINCT ON` of a query whose rows arrive in ORDER BY order without a sort: of the
    /// rows that follow each other with equal values in `keys`, only the first is returned.
    DistinctOnRowsInOrder {
        keys: Vec<ast::Expr>,
        registers: Option<DistinctOnRegisters>,
    },
}

impl Distinctness {
    pub(super) fn from_ast(distinctness: Option<&ast::Distinctness>) -> Self {
        match distinctness {
            Some(ast::Distinctness::Distinct) => Self::Distinct {
                ctx: None,
                ordered: false,
            },
            Some(ast::Distinctness::All) => Self::NonDistinct,
            None => Self::NonDistinct,
        }
    }
    pub(crate) fn is_distinct(&self) -> bool {
        !matches!(self, Distinctness::NonDistinct)
    }
    pub(crate) fn is_distinct_on(&self) -> bool {
        matches!(
            self,
            Distinctness::DistinctOn { .. } | Distinctness::DistinctOnRowsInOrder { .. }
        )
    }
    pub(super) fn is_ordered(&self) -> bool {
        matches!(self, Distinctness::Distinct { ordered: true, .. })
    }
    pub(super) fn set_ordered(&mut self, value: bool) {
        if let Distinctness::Distinct { ordered, .. } = self {
            *ordered = value;
        }
    }
}

/// Registers that DISTINCT ON uses to tell whether a row starts a new group.
#[derive(Debug, Clone, PartialEq)]
pub struct DistinctOnRegisters {
    /// The key of the last row that was returned.
    reg_previous_key_start: usize,
    /// The key of the current row.
    pub(super) reg_key_start: usize,
    /// 0 until a row has been returned.
    reg_has_previous_key: usize,
    key_count: usize,
}

impl DistinctOnRegisters {
    pub fn alloc(program: &mut ProgramBuilder, key_count: usize) -> Self {
        let registers = Self {
            // `Insn::Compare` needs its first run of registers to come before its second.
            reg_previous_key_start: program.alloc_registers(key_count),
            reg_key_start: program.alloc_registers(key_count),
            reg_has_previous_key: program.alloc_register(),
            key_count,
        };
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: registers.reg_has_previous_key,
        });
        registers
    }

    /// Jumps to `label_skip_row` when the key at `reg_key_start` equals the key of the last
    /// row that was returned.
    pub(super) fn emit_skip_unless_first_row_of_group(
        &self,
        program: &mut ProgramBuilder,
        key_collations: Vec<CollationSeq>,
        label_skip_row: BranchOffset,
    ) {
        let label_new_group = program.allocate_label();
        program.emit_insn(Insn::IfNot {
            reg: self.reg_has_previous_key,
            target_pc: label_new_group,
            jump_if_null: true,
        });
        program.emit_insn(Insn::Compare {
            start_reg_a: self.reg_previous_key_start,
            start_reg_b: self.reg_key_start,
            count: self.key_count,
            key_info: key_collations
                .into_iter()
                .map(|collation| KeyInfo {
                    sort_order: SortOrder::Asc,
                    collation,
                    nulls_order: None,
                })
                .collect(),
        });
        program.emit_insn(Insn::Jump {
            target_pc_lt: label_new_group,
            target_pc_eq: label_skip_row,
            target_pc_gt: label_new_group,
        });
        program.preassign_label_to_next_insn(label_new_group);
        program.emit_insn(Insn::Integer {
            value: 1,
            dest: self.reg_has_previous_key,
        });
        program.emit_insn(Insn::Copy {
            src_reg: self.reg_key_start,
            dst_reg: self.reg_previous_key_start,
            extra_amount: self.key_count - 1,
        });
    }
}

#[derive(Debug, Clone, PartialEq)]
enum DistinctMethod {
    Hash {
        hash_table_id: usize,
    },
    Ordered {
        previous_key_reg: usize,
        has_previous_reg: usize,
    },
    /// An ephemeral index of the keys seen so far. A typed dialect uses it for keys that only
    /// its own comparison orders, because a hash table uses SQLite's rules.
    Index {
        cursor_id: usize,
        record_reg: usize,
    },
}

/// Translation context for handling DISTINCT columns.
#[derive(Debug, Clone, PartialEq)]
pub struct DistinctCtx {
    method: DistinctMethod,
    /// Collations for each distinct key column.
    collations: Vec<CollationSeq>,
    /// The label for the on conflict branch.
    /// When a duplicate is found, the program will jump to the offset this label points to.
    pub(super) label_on_conflict: BranchOffset,
}

impl DistinctCtx {
    pub fn new(
        program: &mut ProgramBuilder,
        collations: Vec<CollationSeq>,
        ordered: bool,
    ) -> Result<Self> {
        if let Some(collation) = collations.iter().find(|collation| collation.is_custom()) {
            crate::bail_parse_error!("DISTINCT does not support the custom collation {collation}");
        }
        let method = if ordered {
            DistinctMethod::Ordered {
                previous_key_reg: program.alloc_registers(collations.len()),
                has_previous_reg: program.alloc_register(),
            }
        } else if collations.iter().any(|collation| !collation.can_hash()) {
            DistinctMethod::Index {
                cursor_id: program
                    .alloc_cursor_id(CursorType::BTreeIndex(distinct_keys_index(&collations)?)),
                record_reg: program.alloc_register(),
            }
        } else {
            DistinctMethod::Hash {
                hash_table_id: program.alloc_hash_table_id(),
            }
        };
        Ok(Self {
            method,
            collations,
            label_on_conflict: program.allocate_label(),
        })
    }

    pub(super) fn is_ordered(&self) -> bool {
        matches!(self.method, DistinctMethod::Ordered { .. })
    }

    // a subquery can run many times, so we reset every time
    pub(super) fn emit_reset(&self, program: &mut ProgramBuilder) {
        match &self.method {
            DistinctMethod::Hash { hash_table_id } => {
                program.emit_insn(Insn::HashClear {
                    hash_table_id: *hash_table_id,
                });
            }
            DistinctMethod::Ordered {
                has_previous_reg, ..
            } => {
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: *has_previous_reg,
                });
            }
            // Opening an ephemeral index that is already open clears it.
            DistinctMethod::Index {
                cursor_id,
                record_reg: _record_reg,
            } => {
                program.emit_insn(Insn::OpenEphemeral {
                    cursor_id: *cursor_id,
                    is_table: false,
                });
            }
        }
    }

    pub(super) fn emit_deduplication_insns(
        &self,
        program: &mut ProgramBuilder,
        num_regs: usize,
        start_reg: usize,
    ) {
        match &self.method {
            DistinctMethod::Hash { hash_table_id } => {
                program.emit_insn(Insn::HashDistinct {
                    data: Box::new(HashDistinctData {
                        hash_table_id: *hash_table_id,
                        key_start_reg: start_reg,
                        num_keys: num_regs,
                        collations: self.collations.clone(),
                        target_pc: self.label_on_conflict,
                    }),
                });
            }
            DistinctMethod::Ordered {
                previous_key_reg,
                has_previous_reg,
            } => {
                let new_key = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: *has_previous_reg,
                    target_pc: new_key,
                    jump_if_null: true,
                });
                for (i, collation) in self.collations.iter().enumerate() {
                    program.emit_insn(Insn::Ne {
                        lhs: previous_key_reg + i,
                        rhs: start_reg + i,
                        target_pc: new_key,
                        flags: CmpInsFlags::default().null_eq(),
                        collation: collation.clone(),
                    });
                }
                program.emit_insn(Insn::Goto {
                    target_pc: self.label_on_conflict,
                });
                program.preassign_label_to_next_insn(new_key);
                program.emit_insn(Insn::Copy {
                    src_reg: start_reg,
                    dst_reg: *previous_key_reg,
                    extra_amount: num_regs - 1,
                });
                program.emit_insn(Insn::Integer {
                    value: 1,
                    dest: *has_previous_reg,
                });
            }
            DistinctMethod::Index {
                cursor_id,
                record_reg,
            } => {
                program.emit_insn(Insn::Found {
                    cursor_id: *cursor_id,
                    target_pc: self.label_on_conflict,
                    record_reg: start_reg,
                    num_regs,
                });
                program.emit_insn(Insn::MakeRecord {
                    start_reg: to_u32(start_reg),
                    count: to_u32(num_regs),
                    dest_reg: to_u32(*record_reg),
                    index_name: None,
                    affinity_str: None,
                });
                program.emit_insn(Insn::IdxInsert {
                    cursor_id: *cursor_id,
                    record_reg: *record_reg,
                    unpacked_start: Some(start_reg),
                    unpacked_count: Some(num_regs as u32),
                    flags: IdxInsertFlags::new(),
                });
            }
        }
    }
}

/// The ephemeral index of [DistinctMethod::Index] for keys with `collations`.
fn distinct_keys_index(collations: &[CollationSeq]) -> Result<Arc<Index>> {
    Ok(Arc::new(Index {
        columns: collations
            .iter()
            .enumerate()
            .map(|(position, collation)| {
                IndexColumn::new(position.to_string(), position, collation.clone())
            })
            .try_collect::<alloc::Vec<_>>()?,
        name: crate::schema::ident::Ident::internal("distinct_keys".to_string()),
        root_page: 0,
        ephemeral: true,
        table_name: String::new(),
        unique: false,
        has_rowid: false,
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint: None,
        bound: None,
    }))
}

/// Detected simple-aggregate optimization.
///
/// Analogous to SQLite's `isSimpleCount()` / `minMaxQuery()`. When set on a
/// `SelectPlan`, the emitter can use a specialised fast path instead of a full
/// scan + accumulate loop.
#[derive(Debug, Clone)]
pub struct MinMaxDef {
    pub(super) func: AggFunc,
    pub(super) argument: ast::Expr,
    pub(super) order: SortOrder,
    /// The collation that orders the argument values.
    pub collation: CollationSeq,
}

#[derive(Debug, Clone)]
pub(super) enum SimpleAggregate {
    /// `SELECT count(*) FROM <tbl>` — uses the `Insn::Count` opcode directly.
    Count,
    /// `SELECT min(expr) FROM …` or `SELECT max(expr) FROM …` — the optimizer
    /// will pick an index that delivers rows in the right order so the emitter
    /// only needs to read the first non-NULL row.
    MinMax(Box<MinMaxDef>),
}

#[derive(Debug, Clone)]
pub struct SelectPlan {
    pub(crate) table_references: TableReferences,
    /// The order in which the tables are joined. Tables have usize Ids (their index in joined_tables)
    pub(super) join_order: JoinOrder,
    /// the columns inside SELECT ... FROM
    pub(crate) result_columns: Vec<ResultSetColumn>,
    /// where clause split into a vec at 'AND' boundaries. all join conditions also get shoved in here,
    /// and we keep track of which join they came from (mainly for OUTER JOIN processing)
    pub(crate) where_clause: Vec<WhereTerm>,
    /// The GROUP BY clause. It is boxed because most queries have none, and
    /// inline it makes each plan 120 bytes larger.
    pub(crate) group_by: Option<Box<GroupBy>>,
    /// order by clause
    pub(crate) order_by: Vec<(Box<ast::Expr>, SortOrder, Option<ast::NullsOrder>)>,
    /// all the aggregates collected from the result columns, order by, and (TODO) having clauses
    pub(crate) aggregates: Vec<Aggregate>,
    /// limit clause
    pub limit: Option<Box<Expr>>,
    /// offset clause
    pub offset: Option<Box<Expr>>,
    /// query contains a constant condition that is always false
    pub(super) contains_constant_false_condition: bool,
    /// the destination of the resulting rows from this plan.
    pub(super) query_destination: QueryDestination,
    /// whether the query is DISTINCT
    pub(crate) distinctness: Distinctness,
    /// values: https://sqlite.org/syntax/select-core.html
    // The parser gives these expressions boxed. Unboxing them copies each one.
    #[allow(clippy::vec_box)]
    pub values: Vec<Vec<Box<Expr>>>,
    /// The window definition and all window functions associated with it. There is at most one
    /// window per SELECT. If the original query contains more, they are pushed down into subqueries.
    /// Boxed because only queries with window functions have a window, and each move of a
    /// `SelectPlan` would copy its 152 bytes.
    pub(crate) window: Option<Box<Window>>,
    /// The constant frame offsets of all windows that the query writes, also of one that no call
    /// uses. We compute them only to see if they fail: `SELECT a FROM t WINDOW w AS (ROWS 1/0
    /// PRECEDING)`.
    pub(super) constant_frame_offsets: Vec<Expr>,
    /// Subqueries that appear in any part of the query apart from the FROM clause
    pub(crate) non_from_clause_subqueries: Vec<NonFromClauseSubquery>,
    /// Estimated number of times this SELECT will be invoked by its parent scope.
    ///
    /// Top-level queries and standalone FROM-subqueries default to 1. Correlated
    /// non-FROM subqueries may be re-optimized after their parent join order is
    /// known so their inner FROM-subqueries can cost repeated probes correctly.
    pub(super) input_cardinality_hint: Option<f64>,
    /// Estimated output rows from the optimizer's join order computation.
    /// Used to propagate cardinality estimates for CTE/subquery tables.
    pub(super) estimated_output_rows: Option<f64>,
    /// Estimated work for this query after its table reads are chosen.
    /// Parent queries use this when they compare a subquery with a join.
    pub(super) estimated_cost: Option<f64>,
    /// When set, this query is a simple aggregate (COUNT(*), MIN, or MAX)
    /// that can be satisfied without a full table scan.
    pub(super) simple_aggregate: Option<SimpleAggregate>,
    /// The error that coding this query reports, which binding held (see
    /// [crate::translate::expr::QueryBindContext::codegen_error]).
    pub(super) codegen_error: Option<crate::LimboError>,
    /// Clauses that still have their bound expressions until planning consumes them.
    pub(super) bound_clauses: Option<Box<super::select::BoundSelectClauses>>,
}

impl SelectPlan {
    /// The expressions that give result column `column` its values: that of
    /// every row of a VALUES list, whose result columns hold only
    /// placeholders, or else the result column's expression.
    pub(super) fn column_exprs(&self, column: usize) -> impl Iterator<Item = &ast::Expr> + Clone {
        let values = self.values.iter().map(move |row| row[column].as_ref());
        let result_column = self
            .values
            .is_empty()
            .then(|| &self.result_columns[column].expr);
        values.chain(result_column)
    }

    pub(super) fn joined_tables(&self) -> &[JoinedTable] {
        self.table_references.joined_tables()
    }

    /// The affinity of each result column when a scalar or IN subquery reads
    /// this SELECT. SQLite takes it from the last SELECT it builds, so for a
    /// VALUES list that is the last row, or no affinity when the last rows are
    /// read through a co-routine (see [values_parts]).
    pub(super) fn subquery_column_affinities(
        &self,
        metadata: &impl ExprProperties,
        resolver: &Resolver,
    ) -> Vec<Affinity> {
        if self.values.is_empty() {
            return self
                .result_columns
                .iter()
                .map(|rc| get_expr_affinity(&rc.expr, metadata))
                .collect();
        }
        match values_parts(&self.values, metadata, resolver).last() {
            Some(ValuesPart::Row(row)) => row
                .iter()
                .map(|expr| get_expr_affinity(expr, metadata))
                .collect(),
            _ => vec![Affinity::None; self.result_columns.len()],
        }
    }

    pub(super) fn agg_args_count(&self) -> usize {
        self.aggregates.iter().map(|agg| agg.args.len()).sum()
    }

    /// Whether this query or any of its subqueries reference columns from the outer query.
    fn is_correlated(&self) -> bool {
        self.table_references
            .outer_query_refs()
            .iter()
            .any(|t| t.is_used())
            || self.non_from_clause_subqueries.iter().any(|s| s.correlated)
            || self
                .table_references
                .joined_tables()
                .iter()
                .any(|t| match &t.table {
                    Table::FromClauseSubquery(subquery) => plan_is_correlated(&subquery.plan),
                    _ => false,
                })
    }

    fn reads_table(&self, namespace: NamespaceRef, table_name: &str) -> bool {
        self.table_references.joined_tables().iter().any(|table| {
            table.matches(namespace, table_name)
                || match &table.table {
                    Table::FromClauseSubquery(subquery) => {
                        subquery.plan.reads_table(namespace, table_name)
                    }
                    Table::BTree(_) | Table::Virtual(_) | Table::RecursiveCteInput(_) => false,
                }
        }) || self
            .non_from_clause_subqueries
            .iter()
            .any(|subquery| subquery.reads_table(namespace, table_name))
    }
}

/// Why an UPDATE/DELETE must gather target rowids first, then apply writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DmlSafetyReason {
    /// UPDATE ... FROM computes writes from the materialized result of the FROM clause.
    UpdateFrom,
    /// Triggers exist, so we lock in target rows before writing.
    Trigger,
    /// The statement has a RETURNING clause. SQLite implements RETURNING as a
    /// trigger, so it collects the rowids first and then writes the rows in
    /// rowid order. Matching that order decides which row an OR IGNORE
    /// conflict keeps and the order of the RETURNING rows.
    Returning,
    /// WHERE has a subquery, so we lock in target rows before writing.
    SubqueryInWhere,
    /// The plan reads rowids from multiple index branches (multi-index scan).
    MultiIndexScan,
    /// REPLACE may delete conflicting rows while we are scanning.
    ReplaceMode,
    /// The statement updates key columns used by the scan itself.
    KeyMutation,
    /// The index method cursor does not materialize results up front,
    /// so writes could invalidate the live iterator.
    IndexMethodNotMaterialized,
    /// A foreign key that references the target table has an ON UPDATE or ON DELETE
    /// action (CASCADE, SET NULL or SET DEFAULT), and the statement can change or delete
    /// the parent key of that foreign key. The action can write the target table while
    /// the scan is open.
    FkCascade,
    /// Foreign key constraints are on, the WHERE clause can find more than one row, and
    /// one of these is true: the UPDATE changes a child key or a parent key; the DELETE
    /// removes rows of a child or parent table. SQLite then collects the rowids first and
    /// writes the rows in rowid order.
    ForeignKeyChange,
    /// The UPDATE scans an index where SQLite scans the table, and the order of the rows can
    /// change the result. The rowids are collected first, so that the rows are written in rowid
    /// order.
    ScanOrder,
}

/// Safety decisions made while planning UPDATE/DELETE.
#[derive(Debug, Clone, Default)]
pub(super) struct DmlSafety {
    /// Why the safer "collect first, write later" mode was enabled.
    pub(super) reasons: SmallVec<[DmlSafetyReason; 2]>,
}

impl DmlSafety {
    pub(super) fn requires_stable_write_set(&self) -> bool {
        !self.reasons.is_empty()
    }

    pub(super) fn require(&mut self, reason: DmlSafetyReason) {
        if !self.reasons.contains(&reason) {
            self.reasons.push(reason);
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct DeletePlan {
    pub(super) table_references: TableReferences,
    /// the columns inside SELECT ... FROM
    pub(super) result_columns: Vec<ResultSetColumn>,
    /// where clause split into a vec at 'AND' boundaries.
    pub(super) where_clause: Vec<WhereTerm>,
    /// query contains a constant condition that is always false
    pub(super) contains_constant_false_condition: bool,
    /// Indexes that must be updated by the delete operation.
    pub(super) indexes: Vec<Arc<Index>>,
    /// When DELETE cannot safely write while scanning, we first collect rowids into a RowSet.
    pub(super) rowset_plan: Option<SelectPlan>,
    /// Register ID for the RowSet (if rowset_plan is Some)
    pub(super) rowset_reg: Option<usize>,
    /// Subqueries that appear in the WHERE clause (for non-rowset path)
    pub(super) non_from_clause_subqueries: Vec<NonFromClauseSubquery>,
    /// Whether this DELETE plan uses the safer pre-materialization path, and why.
    pub(super) safety: DmlSafety,
    /// True if foreign key constraints are on and the target table is the child
    /// or the parent of a foreign key (sqlite3FkRequired in SQLite). False for
    /// a TRUNCATE when the dialect runs no foreign key actions on table removal
    /// ([crate::dialect::ForeignKeyFacts::table_removal_runs_actions]). The
    /// DELETE emitter emits foreign key instructions for the deleted rows only
    /// when this is true.
    pub(super) checks_fks: bool,
    /// True if the DELETE fires the DELETE triggers of the target table (see
    /// [crate::translate::emitter::delete::delete_fires_triggers]). False for
    /// a TRUNCATE: PostgreSQL never fires row triggers for TRUNCATE.
    pub(super) fires_triggers: bool,
}

#[derive(Debug, Clone)]
pub struct UpdateSetClause {
    pub(super) column_index: usize,
    /// Names the SET list used for this column, as written. UPDATE OF triggers
    /// match against these, so `SET rowid` and `SET id` differ even when `id` is
    /// the INTEGER PRIMARY KEY. Most columns are named once, so the list keeps
    /// one name inline.
    pub(super) column_names: smallvec::SmallVec<[ast::Name; 1]>,
    /// The SET value. In UPDATE ... FROM, this reads the column of the
    /// scratch table that the write-set SELECT fills with the value.
    pub expr: Box<ast::Expr>,
}

impl UpdateSetClause {
    pub fn new(column_index: usize, column_name: ast::Name, expr: Box<ast::Expr>) -> Self {
        Self {
            column_index,
            column_names: smallvec::smallvec![column_name],
            expr,
        }
    }
}

/// Whether an UPDATE, or the DO UPDATE of an UPSERT, changes the key of its rows: it sets the
/// rowid ([ROWID_SENTINEL]) or the rowid alias column in `set_columns`, or a BEFORE trigger can
/// set the rowid alias column (`columns_modified_by_triggers`). `columns` are the columns of the
/// table.
pub(super) fn update_changes_key(
    columns: &[Column],
    set_columns: impl IntoIterator<Item = usize>,
    columns_modified_by_triggers: &ColumnMask,
) -> bool {
    let is_key = |index: usize| index == ROWID_SENTINEL || columns[index].is_rowid_alias();
    set_columns.into_iter().any(is_key) || columns_modified_by_triggers.iter().any(is_key)
}

/// The SELECT plan that is used for either a) UPDATE...FROM or b) a normal UPDATE where the write set must be prematerialized;
/// see [crate::translate::plan::DmlSafety].
#[derive(Debug, Clone)]
pub(super) struct WriteSetPlan {
    pub(super) select: SelectPlan,
    pub(super) scratch_table_id: TableInternalId,
}

#[derive(Debug, Clone)]
pub(crate) struct UpdatePlan {
    /// The table whose rows this UPDATE mutates.
    pub(super) target_table: JoinedTable,
    /// The read-side FROM graph for `UPDATE ... FROM`.
    ///
    /// Plain UPDATE statements keep this empty except for any outer-query
    /// references (for example preplanned CTE definitions) that are still needed
    /// when binding subqueries later in the pipeline.
    pub(super) from_tables: TableReferences,
    /// Conflict resolution strategy (e.g., OR IGNORE, OR REPLACE)
    pub(super) or_conflict: Option<ResolveType>,
    /// SET clause assignments
    pub(super) set_clauses: Vec<UpdateSetClause>,
    pub(super) where_clause: Vec<WhereTerm>,
    /// Optional RETURNING clause.
    pub(super) returning: Option<Vec<ResultSetColumn>>,
    /// Whether the WHERE clause is always false.
    pub(super) contains_constant_false_condition: bool,
    pub(super) indexes_to_update: Vec<Arc<Index>>,
    /// The columns that the BEFORE UPDATE triggers of the statement set in
    /// NEW. The statement writes them as it writes the SET columns.
    pub(super) columns_modified_by_triggers: ColumnMask,
    /// Prebuilt write-set SELECT for Halloween protection / UPDATE FROM.
    pub(super) write_set_plan: Option<WriteSetPlan>,
    /// For ALTER TABLE turso-db emits appropriate DDL statement in the "updates"
    /// cell of CDC table. This field is present only for update plans created for
    /// ALTER TABLE when CDC mode has "updates" values.
    pub(super) cdc_update_alter_statement: Option<String>,
    /// The subqueries that the UPDATE runs. In UPDATE ... FROM, these are the
    /// subqueries of RETURNING; the write-set SELECT has the others. In a plain
    /// UPDATE, these are the subqueries of SET, WHERE and RETURNING, until a
    /// write-set SELECT takes the WHERE subqueries.
    pub(super) non_from_clause_subqueries: Vec<NonFromClauseSubquery>,
    /// Whether this UPDATE plan uses the safer pre-materialization path, and why.
    pub(super) safety: DmlSafety,
    /// The checks of row-level security that each new row must pass.
    pub(super) row_checks: Vec<crate::translate::row_security::RowCheck>,
}

impl UpdatePlan {
    /// Combine the UPDATE target (always first) and the `FROM`-clause tables
    /// into one `TableReferences` — the read-side scope used for planning
    /// outer-`WHERE` subqueries, `EXPLAIN QUERY PLAN`, and rendering the plan
    /// back to SQL text via `WriteSql`.
    /// The plan stores the two separately because the write-side emitter
    /// treats the target table specially; this helper rejoins them for readers.
    pub(super) fn build_read_scope_tables(&self) -> TableReferences {
        let mut read_scope_tables = TableReferences::new(vec![self.target_table.clone()], vec![]);
        read_scope_tables.extend(self.from_tables.clone());
        read_scope_tables
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IterationDirection {
    Forwards,
    Backwards,
}

/// The name SQLite gives the FROM item `table` in `<tbl>.*` and in the saved
/// columns of a parenthesized join: the alias, or else the name the table is
/// stored under. For the schema table that is `sqlite_master`
/// (`sqlite_temp_master` in temp), whichever name FROM used.
pub(super) fn alias_or_stored_name(table: &JoinedTable) -> &str {
    if table.has_alias || !is_schema_table(&table.table) {
        return &table.identifier;
    }
    if table.namespace.database_id == TEMP_DB_ID {
        TEMP_SCHEMA_TABLE_NAME_ALT
    } else {
        SCHEMA_TABLE_NAME_ALT
    }
}

pub(super) fn is_schema_table(table: &Table) -> bool {
    matches!(table, Table::BTree(btree) if btree.root_page == 1)
}

/// The type of join between two tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinType {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    /// Semi-join: keep outer row if inner match found (EXISTS).
    Semi,
    /// Anti-join: keep outer row if NO inner match found (NOT EXISTS).
    Anti,
}

impl JoinType {
    /// Convert parser join flags into the join type used after name binding.
    ///
    /// The parser keeps SQLite's accepted spellings as flags. For example,
    /// `LEFT RIGHT JOIN` means FULL JOIN.
    pub(crate) fn from_join_operator(operator: &ast::JoinOperator) -> Self {
        let ast::JoinOperator::TypedJoin(Some(join_type)) = operator else {
            return Self::Inner;
        };
        let has_left = join_type.contains(ast::JoinType::LEFT);
        let has_right = join_type.contains(ast::JoinType::RIGHT);
        if has_left && has_right {
            Self::FullOuter
        } else if has_right {
            Self::RightOuter
        } else if has_left {
            Self::LeftOuter
        } else {
            Self::Inner
        }
    }

    /// Return true when this join keeps unmatched rows from its right side.
    pub(crate) fn keeps_right_rows(self) -> bool {
        matches!(self, Self::RightOuter | Self::FullOuter)
    }
}

/// Join information for a table reference.
#[derive(Debug, Clone)]
pub(crate) struct JoinInfo {
    /// The type of join.
    pub(crate) join_type: JoinType,
    /// The USING clause for the join, if any. NATURAL JOIN is transformed into USING (col1, col2, ...).
    pub(crate) using: Vec<ast::Name>,
    /// When true, the optimizer must not reorder this table relative to its
    /// neighbors. Set for CROSS JOIN to match SQLite semantics.
    pub(crate) no_reorder: bool,
    pub(crate) lateral: bool,
}

impl JoinInfo {
    pub(crate) fn merges_column(
        &self,
        rules: &dyn crate::schema::ident::IdentRules,
        column_name: &str,
    ) -> bool {
        self.using
            .iter()
            .any(|name| crate::schema::ident::same(rules, name.as_str(), column_name))
    }

    /// Whether this is an OUTER JOIN (LEFT, RIGHT or FULL).
    pub(super) fn is_outer(&self) -> bool {
        matches!(
            self.join_type,
            JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter
        )
    }

    /// Whether this join keeps unmatched rows from the left side.
    pub(super) fn keeps_left_rows(&self) -> bool {
        matches!(self.join_type, JoinType::LeftOuter | JoinType::FullOuter)
    }

    /// Whether this join keeps unmatched rows from the right side.
    pub(super) fn keeps_right_rows(&self) -> bool {
        self.join_type.keeps_right_rows()
    }

    /// Whether this is a FULL OUTER JOIN.
    pub(super) fn is_full_outer(&self) -> bool {
        self.join_type == JoinType::FullOuter
    }

    /// Whether this is a semi-join (EXISTS).
    pub(super) fn is_semi(&self) -> bool {
        self.join_type == JoinType::Semi
    }

    /// Whether this is an anti-join (NOT EXISTS).
    pub(super) fn is_anti(&self) -> bool {
        self.join_type == JoinType::Anti
    }

    /// Whether this is a semi-join or anti-join (EXISTS/NOT EXISTS).
    pub(super) fn is_semi_or_anti(&self) -> bool {
        matches!(self.join_type, JoinType::Semi | JoinType::Anti)
    }

    /// Whether the optimizer must preserve this table's position in the join order.
    pub(super) fn is_ordering_constrained(&self) -> bool {
        self.is_outer() || self.is_semi_or_anti() || self.no_reorder || self.lateral
    }
}

/// A bound column and all table columns that can supply its value.
///
/// The source list lets the planner keep each required table column available.
/// This is necessary when FULL JOIN produces a value from several sources.
pub struct ResolvedColumn {
    /// The expression that returns the visible column value.
    pub expr: Expr,
    /// The table columns that the expression reads.
    pub(super) source_columns: SmallVec<[(TableInternalId, usize); 4]>,
}

/// Bind an unqualified column with SQLite's left-to-right USING rules.
/// See [unqualified_column_sources].
pub(super) fn resolve_unqualified_column(
    tables: &[JoinedTable],
    column_name: &str,
) -> Result<Option<ResolvedColumn>> {
    resolve_unqualified_column_except(tables, column_name, &[], None)
}

/// Like [resolve_unqualified_column], but ignores the `excluded` tables. `dialect` gives the
/// error for a name that several tables have, and None gives SQLite's error.
pub(super) fn resolve_unqualified_column_except(
    tables: &[JoinedTable],
    column_name: &str,
    excluded: &[TableInternalId],
    dialect: Option<&dyn crate::Dialect>,
) -> Result<Option<ResolvedColumn>> {
    let found = unqualified_name_sources(
        rules_of_tables(tables),
        tables,
        column_name,
        |table| table.join_info.as_ref(),
        |table| (!excluded.contains(&table.internal_id)).then_some(&table.table),
    );
    if found.ambiguous {
        let refusal = crate::dialect::Refusal::AmbiguousColumn {
            table: None,
            column: column_name,
        };
        return Err(match dialect {
            Some(dialect) => dialect.refusal_error(refusal),
            None => refusal.sqlite_error(),
        });
    }
    // With no match, the binder must still try rowid names and outer query scopes.
    Ok((!found.sources.is_empty()).then(|| {
        merge_columns(
            found
                .sources
                .into_iter()
                .map(|(table_index, column_index)| {
                    let table = &tables[table_index];
                    (table.internal_id, &table.table, column_index)
                }),
        )
    }))
}

/// Like [unqualified_column_sources], but also finds the row id of a table in a parenthesized
/// join. A declared column shadows it. As in SQLite, it is ambiguous when a table outside the
/// parentheses has a row id too. `table` gives None for a source to ignore.
pub(super) fn unqualified_name_sources<'a, S>(
    rules: &dyn crate::schema::ident::IdentRules,
    sources: &'a [S],
    column_name: &str,
    join_info: impl Fn(&'a S) -> Option<&'a JoinInfo>,
    table: impl Fn(&'a S) -> Option<&'a Table>,
) -> UnqualifiedColumnSources {
    let find = |include_rowid: bool| {
        unqualified_column_sources(rules, sources, column_name, &join_info, |source| {
            table(source).map_or(ColumnLookup::Missing, |table| {
                lookup_unqualified_column(table, column_name, include_rowid)
            })
        })
    };
    let declared = find(false);
    if declared.ambiguous || !declared.sources.is_empty() {
        return declared;
    }
    let mut row_ids = find(true);
    row_ids.ambiguous |=
        !row_ids.sources.is_empty() && sources.iter().filter_map(&table).any(Table::has_rowid);
    row_ids
}

/// The FROM sources that supply an unqualified column.
pub(crate) struct UnqualifiedColumnSources {
    /// `(source index, column index)` pairs, first source first. Empty when no
    /// source has the column.
    pub(crate) sources: SmallVec<[(usize, usize); 4]>,
    /// Whether the name is ambiguous. `sources` then holds the copies found
    /// before the ambiguity.
    pub(super) ambiguous: bool,
}

/// The result of looking up an unqualified column name in one FROM source.
pub(crate) enum ColumnLookup {
    Found(usize),
    Missing,
    /// The source has more than one column with this name. A parenthesized
    /// join can keep a copy of the name from each joined table.
    Ambiguous,
}

/// Find the FROM sources that supply an unqualified column, from left to right.
///
/// INNER and LEFT JOIN USING keep the copy found so far. RIGHT JOIN USING
/// replaces it, because the left copy is NULL in an unmatched right row. FULL
/// JOIN USING adds a fallback, because either copy can be NULL.
///
/// As in SQLite, an ambiguous name is only ambiguous if no later RIGHT JOIN
/// replaces it with USING:
///
/// ```sql
/// SELECT a FROM (SELECT 1 AS a, 2 AS a) AS s RIGHT JOIN t3 USING(a); -- t3.a
/// SELECT a FROM (SELECT 1 AS a, 2 AS a) AS s, t3;  -- ambiguous column name: a
/// ```
///
/// Query binding and view metadata both use this, so their results agree.
pub(crate) fn unqualified_column_sources<'a, S>(
    rules: &dyn crate::schema::ident::IdentRules,
    sources: &'a [S],
    column_name: &str,
    join_info: impl Fn(&'a S) -> Option<&'a JoinInfo>,
    lookup: impl Fn(&'a S) -> ColumnLookup,
) -> UnqualifiedColumnSources {
    let mut found = SmallVec::new();
    let mut ambiguous = false;
    for (source_index, source) in sources.iter().enumerate() {
        let already_found = !found.is_empty() || ambiguous;
        let using_join_type = join_info(source)
            .filter(|join_info| join_info.merges_column(rules, column_name))
            .map(|join_info| join_info.join_type);
        if already_found && matches!(using_join_type, Some(JoinType::Inner | JoinType::LeftOuter)) {
            continue;
        }
        let column_index = match lookup(source) {
            ColumnLookup::Found(column_index) => column_index,
            ColumnLookup::Missing => continue,
            ColumnLookup::Ambiguous => {
                ambiguous = true;
                continue;
            }
        };

        if !already_found {
            found.push((source_index, column_index));
            continue;
        }

        match using_join_type {
            // A repeated name is valid only when this source merged it with USING.
            None => ambiguous = true,
            Some(JoinType::RightOuter) => {
                found.clear();
                ambiguous = false;
                found.push((source_index, column_index));
            }
            Some(JoinType::FullOuter) => found.push((source_index, column_index)),
            Some(JoinType::Inner | JoinType::LeftOuter | JoinType::Semi | JoinType::Anti) => {}
        }
    }
    UnqualifiedColumnSources {
        sources: found,
        ambiguous,
    }
}

/// Find the earlier FROM sources that a USING or NATURAL join compares with.
///
/// Returns `(source index, column index)` pairs; an empty list means no
/// earlier source has the column. Without a RIGHT or FULL JOIN in the FROM
/// list, SQLite compares only the first copy. With one, every copy after the
/// first must have been merged by an earlier USING, as in
/// `sqlite3ProcessJoin` (select.c):
///
/// ```sql
/// SELECT * FROM t1 JOIN t2 USING(a) JOIN t3 USING(a) RIGHT JOIN t4 ON 1;  -- ok
/// SELECT * FROM t1 JOIN t2 ON 1 JOIN t3 USING(a) RIGHT JOIN t4 ON 1;
/// -- ambiguous reference to a in USING()
/// ```
///
/// The planner and view metadata both use this, so they report the same errors.
#[turso_macros::spec(ensures: |out| match out {
    Ok(found) => (has_right_or_full_join || found.len() <= 1)
        && found.windows(2).all(|pair| pair[0].0 < pair[1].0)
        && found.last().is_none_or(|&(source_index, _)| source_index < sources.len()),
    Err(_) => true,
})]
pub(crate) fn left_using_column_sources<'a, S>(
    rules: &dyn crate::schema::ident::IdentRules,
    sources: &'a [S],
    column_name: &str,
    has_right_or_full_join: bool,
    join_info: impl Fn(&'a S) -> Option<&'a JoinInfo>,
    column_index: impl Fn(&'a S) -> Option<usize>,
) -> Result<SmallVec<[(usize, usize); 4]>> {
    let mut found = SmallVec::<[(usize, usize); 4]>::new();
    for (source_index, source) in sources.iter().enumerate() {
        let Some(column_index) = column_index(source) else {
            continue;
        };
        if !found.is_empty() && !has_right_or_full_join {
            break;
        }
        if !found.is_empty()
            && !join_info(source)
                .is_some_and(|join_info| join_info.merges_column(rules, column_name))
        {
            crate::bail_parse_error!("ambiguous reference to {} in USING()", column_name);
        }
        found.push((source_index, column_index));
    }
    Ok(found)
}

/// Build the value of a USING column from the table columns that can supply it.
///
/// One source gives a plain column. Several sources give an
/// [Expr::MergedColumn], which returns the first non-NULL source value.
pub(super) fn merge_columns<'a>(
    sources: impl IntoIterator<Item = (TableInternalId, &'a Table, usize)>,
) -> ResolvedColumn {
    let column_expr =
        |table_id: TableInternalId, table: &Table, column_index: usize| Expr::Column {
            database: None,
            table: table_id,
            column: column_index,
            is_rowid_alias: table.columns()[column_index].is_rowid_alias(),
        };
    let mut sources = sources.into_iter();
    let (table_id, table, column_index) = sources
        .next()
        .expect("a merged column has at least one source");
    let mut source_columns = SmallVec::new();
    source_columns.push((table_id, column_index));
    let first = column_expr(table_id, table, column_index);
    // Almost all columns have one source, and their value is the plain column.
    // Return it without the Vec and the Box of a merged column.
    let Some((table_id, table, column_index)) = sources.next() else {
        return ResolvedColumn {
            expr: first,
            source_columns,
        };
    };
    source_columns.push((table_id, column_index));
    let mut expressions = vec![
        Box::new(first),
        Box::new(column_expr(table_id, table, column_index)),
    ];
    for (table_id, table, column_index) in sources {
        expressions.push(Box::new(column_expr(table_id, table, column_index)));
        source_columns.push((table_id, column_index));
    }
    ResolvedColumn {
        expr: Expr::MergedColumn(expressions),
        source_columns,
    }
}

/// The separate read that finds the unmatched right rows of a RIGHT or FULL JOIN.
#[derive(Debug, Clone)]
pub(crate) struct UnmatchedRightRowsPlan {
    /// The operation that reads the right source.
    pub(super) operation: Operation,
    /// Subqueries used by `conditions`, planned again for this one-table read.
    pub(super) subqueries: Vec<NonFromClauseSubquery>,
    /// WHERE conditions to check for each unmatched right row.
    /// Outer-join terms are not included.
    pub(super) conditions: Vec<Expr>,
}

/// A joined table in the query plan.
/// For example,
/// ```sql
/// SELECT * FROM users u JOIN products p JOIN (SELECT * FROM users) sub;
/// ```
/// has three table references where
/// - all have [Operation::Scan]
/// - identifiers are `t`, `p`, `sub`
/// - `t` and `p` are [Table::BTree] while `sub` is [Table::FromClauseSubquery]
/// - join_info is None for the first table reference, and Some(JoinInfo { join_type: JoinType::Inner, using: vec![] }) for the second and third table references
#[derive(Debug, Clone)]
pub struct JoinedTable {
    /// The operation that this table reference performs.
    pub op: Operation,
    /// How a RIGHT or FULL JOIN reads unmatched right rows after the main join loop.
    /// SQLite plans this read separately from the main loop. `None` means a default scan.
    /// Boxed because only RIGHT and FULL joins have this plan, and each move of a
    /// `JoinedTable` would copy its 360 bytes.
    pub(crate) unmatched_right_rows_plan: Option<Box<UnmatchedRightRowsPlan>>,
    /// Table object, which contains metadata about the table, e.g. columns.
    pub(crate) table: Table,
    /// The name of the table as referred to in the query, either the literal name or an alias e.g. "users" or "u"
    pub(crate) identifier: CompactString,
    /// Whether FROM gave this table an alias. Then `identifier` is the alias,
    /// and only the alias can qualify the table's columns.
    pub(crate) has_alias: bool,
    /// Internal ID of the table reference, used in e.g. [Expr::Column] to refer to this table.
    pub(crate) internal_id: TableInternalId,
    /// The join info for this table reference, if it is the right side of a join (which all except the first table reference have)
    pub(crate) join_info: Option<JoinInfo>,
    /// Bitmask of columns that are referenced in the query.
    /// Used to decide whether a covering index can be used.
    pub(crate) col_used_mask: ColumnUsedMask,
    /// Count of how many times each column is referenced.
    ///
    /// Expression indexes can satisfy a column requirement if the column is
    /// only used to build the expression itself. Tracking counts lets us
    /// subtract a column from the covering set only when every usage is
    /// accounted for by an expression index.
    pub(crate) column_use_counts: Vec<usize>,
    /// Expressions referencing this table that may be satisfied by an expression index.
    ///
    /// Each entry stores the normalized expression text and the columns it
    /// needs. During covering checks we ask: does an index contain this
    /// expression? If yes, all columns that *only* feed this expression can be
    /// removed from the required-column set.
    pub(crate) expression_index_usages: Vec<ExpressionIndexUsage>,
    /// The namespace the table is in.
    pub(crate) namespace: NamespaceRef,
    /// INDEXED BY / NOT INDEXED hint from the SQL statement.
    pub(crate) indexed: Option<ast::Indexed>,
    /// Cost and row estimates for the selected table access.
    pub(crate) plan_estimate: Option<TablePlanEstimate>,
    /// The condition that row-level security puts on the rows of the table.
    /// It is checked as soon as the loop reads a row, before any other
    /// condition, so no expression of the query sees a row it fails.
    /// Boxed because only tables with row-level security have this condition.
    pub(crate) row_filter: Option<Box<ast::Expr>>,
    /// The record of the privileges that the statement needs on the table,
    /// for a table that the statement reads with privileges. A read of a
    /// column by an expression of the statement adds the column to the
    /// record, see [`TableReferences::mark_column_used`]. None for the table
    /// that a statement writes: the statement gives the record the columns
    /// that it reads from that table after it is planned.
    pub(crate) permissions: Option<RecordedPermissions>,
}

/// Cost and row estimates for one table in a selected join plan.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TablePlanEstimate {
    /// Rows from the join prefix before this table access.
    pub(super) input_rows: f64,
    /// Rows that this access returns for each input row.
    pub(super) rows_per_input: f64,
    /// Rows from the join prefix after this table access.
    pub(super) output_rows: f64,
    /// Cost of this table access for all input rows.
    pub(super) access_cost: f64,
    /// Cost of the join prefix through this table access.
    pub(super) total_cost: f64,
}

#[derive(Debug, Clone)]
pub(crate) struct OuterQueryReference {
    /// The name of the table as referred to in the query, either the literal name or an alias e.g. "users" or "u"
    pub(super) identifier: CompactString,
    /// Whether FROM gave this table an alias. Then `identifier` is the alias,
    /// and only the alias can qualify the table's columns.
    pub(super) has_alias: bool,
    /// Internal ID of the table reference, used in e.g. [Expr::Column] to refer to this table.
    pub(super) internal_id: TableInternalId,
    /// Table object, which contains metadata about the table, e.g. columns.
    pub(crate) table: Table,
    /// The namespace the table is in, used to match schema-qualified names.
    pub(crate) namespace: NamespaceRef,
    /// The join that added this table in the outer scope's FROM list, so an
    /// unqualified name follows the same USING rules there as it does in the
    /// outer query itself (see [unqualified_column_sources]). None for the
    /// first table and for references that are not part of a FROM list.
    pub(super) join_info: Option<JoinInfo>,
    /// Bitmask of columns that are referenced in the query.
    /// Used to track dependencies, so that it can be resolved
    /// when a WHERE clause subquery should be evaluated;
    /// i.e., if the subquery depends on tables T and U,
    /// then both T and U need to be in scope for the subquery to be evaluated.
    pub(super) col_used_mask: ColumnUsedMask,
    /// Whether the rowid of this table is referenced. Tracked separately from
    /// col_used_mask because rowid is not a real column and setting a fake
    /// column index in col_used_mask could mislead covering index decisions.
    pub(super) rowid_referenced: bool,
    /// Whether an outer join in an outer scope can replace this table's values
    /// with NULL. The local FROM list does not contain that outer join.
    pub(super) outer_join_may_null_extend: bool,
    /// Scope depth for this outer reference. 0 = immediate outer scope,
    /// 1 = grandparent scope, etc. Used to avoid false "ambiguous column"
    /// errors when the same column name exists at different nesting depths.
    /// Only binding reads it, and only in the tables of the query that it is
    /// binding, which [crate::translate::expr::BindScope::flatten] made from
    /// the scope of that query. A bound subquery that then moves to another
    /// query, as the arguments of an aggregate that an enclosing query
    /// computes or a copy of an alias value do, keeps the depths that it was
    /// bound with, but it is not bound again, so these depths are not read.
    /// Code after binding finds a table by its `internal_id`.
    pub(super) scope_depth: usize,
    /// The record of the privileges that the statement needs on the table,
    /// as [`JoinedTable::permissions`] has it.
    pub(super) permissions: Option<RecordedPermissions>,
}

impl OuterQueryReference {
    /// Returns the columns of the table that this outer query reference refers to.
    pub(super) fn columns(&self) -> &[Column] {
        self.table.columns()
    }

    /// Marks a column as used; used means that the column is referenced in the query.
    fn mark_column_used(&mut self, column_index: usize) -> Result<()> {
        self.col_used_mask.set(column_index)?;
        Ok(())
    }

    /// Whether the OuterQueryReference is used by the current query scope.
    /// This is used primarily to determine at what loop depth a subquery should be evaluated.
    pub(super) fn is_used(&self) -> bool {
        !self.col_used_mask.is_empty() || self.rowid_referenced
    }
}

#[derive(Debug, Clone)]
/// A collection of table references in a given SQL statement.
///
/// `TableReferences::joined_tables` is the list of tables that are joined together.
/// Example: SELECT * FROM t JOIN u JOIN v -- the joined tables are t, u and v.
///
/// `TableReferences::outer_query_refs` are references to tables outside the current scope.
/// Example: SELECT * FROM t WHERE EXISTS (SELECT * FROM u WHERE u.foo = t.foo)
/// -- here, 'u' is an outer query reference for the subquery (SELECT * FROM u WHERE u.foo = t.foo),
/// since that query does not declare 't' in its FROM clause.
///
///
/// Typically a query will only have joined tables, but the following may have outer query references:
/// - CTEs that refer to other preceding CTEs
/// - Correlated subqueries, i.e. subqueries that depend on the outer scope
pub struct TableReferences {
    /// Tables that are joined together in this query scope.
    joined_tables: Vec<JoinedTable>,
    /// Tables from outer scopes that are referenced in this query scope.
    outer_query_refs: Vec<OuterQueryReference>,
    /// None until the first record: see [ScopeRecords].
    records: Option<Box<ScopeRecords>>,
}

/// The records of a [TableReferences] that only scalar subqueries and joins
/// that hide tables from their ON condition add. Each plan, program builder
/// and prepared program keeps a [TableReferences], and most queries add no
/// record, so the lists are boxed at the first record.
#[derive(Debug, Clone, Default)]
struct ScopeRecords {
    /// The affinity of each single-column scalar subquery in this query scope.
    scalar_subquery_affinities: Vec<(TableInternalId, Affinity)>,
    /// The right table of each join whose ON condition cannot name some joined
    /// tables, with those tables. Subqueries in the ON condition are planned
    /// after all tables are joined, so they read this to leave the tables out.
    join_condition_hidden_tables: Vec<(TableInternalId, Vec<TableInternalId>)>,
}

impl Default for TableReferences {
    fn default() -> Self {
        Self::new_empty()
    }
}

/// The rules of the tables in `tables`, which all belong to one schema. With
/// no table there is no name to compare, and the rules of SQLite stand in.
pub(super) fn rules_of_tables(tables: &[JoinedTable]) -> &'static dyn IdentRules {
    tables
        .first()
        .map_or_else(SqliteIdentRules::get, |table| table.table.ident_rules())
}

impl TableReferences {
    /// The rules that compare the names of the tables in this scope.
    pub(super) fn ident_rules(&self) -> &'static dyn IdentRules {
        self.joined_tables
            .iter()
            .map(|table| &table.table)
            .chain(self.outer_query_refs.iter().map(|table| &table.table))
            .next()
            .map_or_else(SqliteIdentRules::get, |table| table.ident_rules())
    }

    /// The maximum number of tables that can be joined together in a query.
    /// SQLite has the same limit (BMS, the number of bits in its table bitmask).
    pub(super) const MAX_JOINED_TABLES: usize = 64;
    pub const fn new(
        joined_tables: Vec<JoinedTable>,
        outer_query_refs: Vec<OuterQueryReference>,
    ) -> Self {
        Self {
            joined_tables,
            outer_query_refs,
            records: None,
        }
    }

    /// The scope that an UPDATE reads its target table in. The WHERE terms were
    /// planned against `from_tables`, so their scalar subqueries are recorded there.
    pub(super) fn for_update_target(
        target_table: JoinedTable,
        from_tables: &TableReferences,
    ) -> Self {
        Self {
            joined_tables: vec![target_table],
            outer_query_refs: from_tables.outer_query_refs.to_vec(),
            records: from_tables
                .records
                .as_deref()
                .filter(|records| !records.scalar_subquery_affinities.is_empty())
                .map(|records| {
                    Box::new(ScopeRecords {
                        scalar_subquery_affinities: records.scalar_subquery_affinities.clone(),
                        join_condition_hidden_tables: Vec::new(),
                    })
                }),
        }
    }

    pub(crate) const fn new_empty() -> Self {
        Self {
            joined_tables: Vec::new(),
            outer_query_refs: Vec::new(),
            records: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.joined_tables.is_empty() && self.outer_query_refs.is_empty()
    }

    /// Add a new [JoinedTable] to the query plan.
    ///
    /// # Panics
    ///
    /// Panics if the plan already has a table with the same internal ID.
    /// Lookups by internal ID find only the first such table, so the second
    /// table would get no conditions and give wrong rows.
    pub(super) fn add_joined_table(&mut self, joined_table: JoinedTable) {
        assert!(
            !self
                .joined_tables
                .iter()
                .any(|table| table.internal_id == joined_table.internal_id),
            "the plan already has a table with internal ID {}",
            joined_table.internal_id
        );
        self.joined_tables.push(joined_table);
    }

    /// Add a new [OuterQueryReference] to the query plan.
    pub(super) fn add_outer_query_reference(&mut self, outer_query_reference: OuterQueryReference) {
        self.outer_query_refs.push(outer_query_reference);
    }

    /// Record the affinity of the column that a single-column scalar subquery selects.
    pub(super) fn add_scalar_subquery_affinity(
        &mut self,
        subquery_id: TableInternalId,
        affinity: Affinity,
    ) {
        self.records_mut()
            .scalar_subquery_affinities
            .push((subquery_id, affinity));
    }

    /// Take the recorded affinities of `other`, for when its WHERE terms move into this query.
    pub(super) fn take_scalar_subquery_affinities_from(&mut self, other: &mut TableReferences) {
        let Some(other_records) = other.records.as_deref_mut() else {
            return;
        };
        if other_records.scalar_subquery_affinities.is_empty() {
            return;
        }
        self.records_mut()
            .scalar_subquery_affinities
            .append(&mut other_records.scalar_subquery_affinities);
    }

    pub(super) fn scalar_subquery_affinity(
        &self,
        subquery_id: TableInternalId,
    ) -> Option<Affinity> {
        self.records
            .as_deref()?
            .scalar_subquery_affinities
            .iter()
            .find(|(id, _)| *id == subquery_id)
            .map(|(_, affinity)| *affinity)
    }

    /// Record that the ON condition of the join with `right_table` cannot name `hidden`.
    pub(super) fn hide_tables_from_join_condition(
        &mut self,
        right_table: TableInternalId,
        hidden: Vec<TableInternalId>,
    ) {
        self.records_mut()
            .join_condition_hidden_tables
            .push((right_table, hidden));
    }

    /// The tables that a WHERE term from `origin` cannot name.
    pub(super) fn tables_hidden_from_term(&self, origin: WhereTermOrigin) -> &[TableInternalId] {
        let WhereTermOrigin::Join(join) = origin else {
            return &[];
        };
        self.records
            .as_deref()
            .and_then(|records| {
                records
                    .join_condition_hidden_tables
                    .iter()
                    .find(|(id, _)| *id == join.right_table())
            })
            .map_or(&[], |(_, hidden)| hidden)
    }

    /// The rare records, made if the references have none, for an insert.
    fn records_mut(&mut self) -> &mut ScopeRecords {
        self.records.get_or_insert_with(Box::default)
    }

    /// Returns an immutable reference to the [JoinedTable]s in the query plan.
    pub(crate) fn joined_tables(&self) -> &[JoinedTable] {
        &self.joined_tables
    }

    /// Returns a mutable reference to the [JoinedTable]s in the query plan.
    pub(crate) const fn joined_tables_mut(&mut self) -> &mut Vec<JoinedTable> {
        &mut self.joined_tables
    }

    /// Whether an outer join in the FROM list can give this table's columns
    /// NULLs ("null-extend" it).
    ///
    /// The right table of a LEFT JOIN or FULL JOIN can get NULLs for an unmatched left row.
    /// A RIGHT JOIN or FULL JOIN can also give NULLs to every table on its left.
    /// Those left tables have no join information of their own.
    pub(super) fn outer_join_may_null_extend(&self, table: TableInternalId) -> bool {
        let Some(pos) = self
            .joined_tables
            .iter()
            .position(|t| t.internal_id == table)
        else {
            // A correlated subquery does not have the outer FROM list. Its
            // table reference carries the nullability from that outer scope.
            return self
                .find_outer_query_ref_by_internal_id(table)
                .is_some_and(|outer_ref| outer_ref.outer_join_may_null_extend);
        };
        if self.joined_tables[pos]
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::keeps_left_rows)
        {
            return true;
        }
        any_right_or_full_join(&self.joined_tables[pos + 1..])
    }

    /// Whether this table's index cursor can be on a null row while its
    /// expressions are read. That happens when an outer join null-extends the
    /// table (SQLite's JT_LEFT and JT_LTORJ), and during the unmatched-row pass
    /// of a RIGHT or FULL JOIN, which reads the table through a separate cursor
    /// (SQLite's JT_RIGHT).
    pub(super) fn index_cursor_may_be_null_row(&self, table: TableInternalId) -> bool {
        self.outer_join_may_null_extend(table)
            || self
                .find_joined_table_by_internal_id(table)
                .and_then(|joined_table| joined_table.join_info.as_ref())
                .is_some_and(JoinInfo::keeps_right_rows)
    }

    /// Whether the FROM list has a RIGHT JOIN or FULL JOIN.
    pub(super) fn has_right_or_full_join(&self) -> bool {
        any_right_or_full_join(&self.joined_tables)
    }

    /// Whether this table is the right table of a RIGHT JOIN or FULL JOIN, or
    /// is left of one. The unmatched-row pass of that join can read this table
    /// without going through its normal loop.
    pub(super) fn is_at_or_left_of_right_or_full_join(&self, table: TableInternalId) -> bool {
        let Some(pos) = self
            .joined_tables
            .iter()
            .position(|t| t.internal_id == table)
        else {
            return false;
        };
        any_right_or_full_join(&self.joined_tables[pos..])
    }

    /// Whether this table is left of a RIGHT JOIN or FULL JOIN.
    pub(super) fn is_left_of_right_or_full_join(&self, table: TableInternalId) -> bool {
        let Some(pos) = self
            .joined_tables
            .iter()
            .position(|t| t.internal_id == table)
        else {
            return false;
        };
        any_right_or_full_join(&self.joined_tables[pos + 1..])
    }

    /// Resets the expression index usages for all joined tables.
    pub(super) fn reset_expression_index_usages(&mut self) {
        for table in self.joined_tables.iter_mut() {
            table.clear_expression_index_usages();
        }
    }

    /// Called before optimization so we can reuse the same registration
    /// for result columns, ORDER BY, and GROUP BY expressions. If a
    /// SELECT lists `LOWER(name)` and an index exists on `LOWER(name)`, we
    /// can plan a covering scan because the expression value lives inside
    /// the index key.
    ///
    /// Example: SELECT a+b FROM t WHERE a+b=5 with INDEX ON t(a+b)
    /// We want to remember that (a+b) is available on an index key and that
    /// columns a and b are only needed to produce that expression. Later we
    /// can avoid opening the table cursor if all column references are
    /// covered by expression keys.
    ///
    /// `where_term` is the WHERE term when `expr` is that whole term.
    pub(super) fn register_expression_index_usage(
        &mut self,
        expr: &ast::Expr,
        where_term: Option<&WhereTerm>,
        available_indexes: &AvailableIndexes,
    ) {
        let Some((table_id, columns_mask)) = single_table_column_usage(expr) else {
            return;
        };
        let Some(table_ref) = self.find_joined_table_by_internal_id(table_id) else {
            return;
        };
        let proves_partial_index =
            where_term.is_some_and(|term| table_ref.where_term_can_prove_partial_index(term));
        if columns_mask.is_empty() {
            return;
        }
        if let Some(pos) = table_ref
            .expression_index_usages
            .iter()
            .position(|usage| exprs_are_equivalent(&usage.expr, expr))
        {
            if let Some(table_ref_mut) = self.find_joined_table_by_internal_id_mut(table_id) {
                table_ref_mut.expression_index_usages[pos].only_proves_partial_index &=
                    proves_partial_index;
            }
            return;
        }
        // An outer join can set this table to a null row. That row computes
        // the expression from the table columns, so the index key does not
        // cover them.
        let may_be_null_row = self.index_cursor_may_be_null_row(table_id);
        let indexes = || {
            available_indexes
                .indexes_for_table(table_id)
                .into_iter()
                .flatten()
        };
        let key_indexes = indexes()
            .filter(|index| {
                !may_be_null_row && index_expression_position(index, expr, table_ref).is_some()
            })
            .map(|index| index.name.as_str().to_string())
            .collect();
        let where_clause_indexes = indexes()
            .filter(|index| schema_expr_is(index.bound_where_clause(), expr, table_ref))
            .map(|index| index.name.as_str().to_string())
            .collect();
        if let Some(table_ref_mut) = self.find_joined_table_by_internal_id_mut(table_id) {
            table_ref_mut
                .expression_index_usages
                .push(ExpressionIndexUsage {
                    expr: Box::new(expr.clone()),
                    columns_mask,
                    key_indexes,
                    where_clause_indexes,
                    only_proves_partial_index: proves_partial_index,
                });
        }
    }

    /// Returns an immutable reference to the [OuterQueryReference]s in the query plan.
    pub(super) fn outer_query_refs(&self) -> &[OuterQueryReference] {
        &self.outer_query_refs
    }

    /// Remove outer references after an optimizer rewrite has removed every
    /// expression that uses them.
    pub(super) fn clear_outer_query_refs(&mut self) {
        self.outer_query_refs.clear();
    }

    /// Returns an immutable reference to the [OuterQueryReference] with the given internal ID.
    pub(crate) fn find_outer_query_ref_by_internal_id(
        &self,
        internal_id: TableInternalId,
    ) -> Option<&OuterQueryReference> {
        self.outer_query_refs
            .iter()
            .find(|t| t.internal_id == internal_id)
    }

    /// Returns a mutable reference to the [OuterQueryReference] with the given internal ID.
    pub(super) fn find_outer_query_ref_by_internal_id_mut(
        &mut self,
        internal_id: TableInternalId,
    ) -> Option<&mut OuterQueryReference> {
        self.outer_query_refs
            .iter_mut()
            .find(|t| t.internal_id == internal_id)
    }

    /// Returns an immutable reference to the [Table] with the given internal ID,
    /// plus a boolean indicating whether the table is a joined table from the current query scope (false),
    /// or an outer query reference (true).
    pub(crate) fn find_table_by_internal_id(
        &self,
        internal_id: TableInternalId,
    ) -> Option<(bool, &Table)> {
        self.joined_tables
            .iter()
            .find(|t| t.internal_id == internal_id)
            .map(|t| (false, &t.table))
            .or_else(|| {
                self.outer_query_refs
                    .iter()
                    .find(|t| t.internal_id == internal_id)
                    .map(|t| (true, &t.table))
            })
    }

    /// Returns `(internal_id, &Table)` for the table with the given identifier.
    /// Searches `joined_tables` first, then `outer_query_refs`.
    pub(super) fn find_table_and_internal_id_by_identifier(
        &self,
        identifier: &str,
    ) -> Option<(TableInternalId, &Table)> {
        self.joined_tables
            .iter()
            .find(|t| t.identifier == identifier)
            .map(|t| (t.internal_id, &t.table))
            .or_else(|| {
                self.outer_query_refs
                    .iter()
                    .find(|t| t.identifier == identifier)
                    .map(|t| (t.internal_id, &t.table))
            })
    }

    /// Returns an immutable reference to the [JoinedTable] with the given internal ID.
    pub(crate) fn find_joined_table_by_internal_id(
        &self,
        internal_id: TableInternalId,
    ) -> Option<&JoinedTable> {
        self.joined_tables
            .iter()
            .find(|t| t.internal_id == internal_id)
    }

    /// Whether `column` of the joined table `internal_id` is a value its index method query
    /// provides (see [IndexMethodQuery::covered_columns]) instead of a column of the table: it
    /// stands for an expression the index method computes, such as a score or a distance.
    pub(super) fn provided_by_index_method(
        &self,
        internal_id: TableInternalId,
        column: usize,
    ) -> bool {
        self.find_joined_table_by_internal_id(internal_id)
            .is_some_and(|table| match &table.op {
                Operation::IndexMethodQuery(query) => query.covered_columns.contains_key(&column),
                _ => false,
            })
    }

    /// Returns a mutable reference to the [JoinedTable] with the given internal ID.
    pub(super) fn find_joined_table_by_internal_id_mut(
        &mut self,
        internal_id: TableInternalId,
    ) -> Option<&mut JoinedTable> {
        self.joined_tables
            .iter_mut()
            .find(|t| t.internal_id == internal_id)
    }

    /// Marks a column as used; used means that the column is referenced in the query.
    ///
    /// This is how an expression of the statement reads a column, so the
    /// statement then needs SELECT on the column, as PostgreSQL's
    /// `markVarForSelectPriv` records. Code that reads a column for the
    /// engine, as a row filter of row-level security does, marks the column
    /// on the table itself.
    pub(super) fn mark_column_used(&mut self, internal_id: TableInternalId, column_index: usize) {
        if let Some(joined_table) = self.find_joined_table_by_internal_id_mut(internal_id) {
            joined_table.mark_column_used(column_index);
            select_column(
                joined_table.permissions.as_ref(),
                &joined_table.table,
                Some(column_index),
            );
        } else if let Some(outer_query_ref) =
            self.find_outer_query_ref_by_internal_id_mut(internal_id)
        {
            outer_query_ref
                .mark_column_used(column_index)
                .expect("TODO: alloc error");
            select_column(
                outer_query_ref.permissions.as_ref(),
                &outer_query_ref.table,
                Some(column_index),
            );
        } else {
            panic!("table with internal id {internal_id} not found in table references");
        }
    }

    /// Records that an expression of the statement reads the rowid of a
    /// table by name. No privilege on a column lets a role read the rowid,
    /// so the statement then needs SELECT on the table.
    pub(super) fn select_rowid(&self, internal_id: TableInternalId) {
        if let Some(joined_table) = self.find_joined_table_by_internal_id(internal_id) {
            select_column(joined_table.permissions.as_ref(), &joined_table.table, None);
        } else if let Some(outer_query_ref) = self.find_outer_query_ref_by_internal_id(internal_id)
        {
            select_column(
                outer_query_ref.permissions.as_ref(),
                &outer_query_ref.table,
                None,
            );
        }
    }

    /// Marks the rowid of a table as referenced. This is tracked separately
    /// from column usage because rowid is not a real column.
    pub(super) fn mark_rowid_referenced(&mut self, internal_id: TableInternalId) {
        if let Some(outer_query_ref) = self.find_outer_query_ref_by_internal_id_mut(internal_id) {
            outer_query_ref.rowid_referenced = true;
        }
        // For joined tables, rowid references don't need special tracking
        // since correlated subquery detection only looks at outer_query_refs.
    }

    pub(crate) fn contains_table(&self, table: &Table) -> bool {
        self.joined_tables
            .iter()
            .map(|t| &t.table)
            .chain(self.outer_query_refs.iter().map(|t| &t.table))
            .any(|t| match t {
                Table::FromClauseSubquery(subquery_table) => {
                    subquery_table.plan.select_contains_table(table)
                }
                _ => t == table,
            })
    }

    pub fn extend(&mut self, other: TableReferences) {
        fn take_or_append<T>(dst: &mut Vec<T>, mut src: Vec<T>) {
            if dst.is_empty() {
                *dst = src;
            } else if !src.is_empty() {
                dst.append(&mut src);
            }
        }

        let TableReferences {
            joined_tables,
            outer_query_refs,
            records,
        } = other;

        // Avoid `Vec::extend` here: `JoinedTable` is large, and many prepare
        // paths append into an empty `TableReferences`. Taking ownership of the
        // source vectors lets us reuse their allocation instead of reallocating
        // and copying every element into a fresh buffer.
        take_or_append(&mut self.joined_tables, joined_tables);
        take_or_append(&mut self.outer_query_refs, outer_query_refs);
        if let Some(mut records) = records {
            if let Some(own) = self.records.as_deref_mut() {
                take_or_append(
                    &mut own.scalar_subquery_affinities,
                    std::mem::take(&mut records.scalar_subquery_affinities),
                );
                take_or_append(
                    &mut own.join_condition_hidden_tables,
                    std::mem::take(&mut records.join_condition_hidden_tables),
                );
            } else {
                self.records = Some(records);
            }
        }
    }
}

/// Records in `permissions` that the statement reads the column at `column`
/// of `table`, or its rowid when `column` is None.
fn select_column(permissions: Option<&RecordedPermissions>, table: &Table, column: Option<usize>) {
    // The column can be the hidden rowid column of a table in a parenthesized join.
    if let (Table::FromClauseSubquery(join), Some(column)) = (table, column) {
        let is_rowid = table
            .parenthesized_join_columns()
            .is_some_and(|columns| columns[column].source.is_rowid());
        if let (true, Plan::Select(plan)) = (is_rowid, join.plan.as_ref()) {
            let Expr::RowId { table, .. } = plan.result_columns[column].expr else {
                unreachable!("a rowid column of a parenthesized join reads a rowid");
            };
            plan.table_references.select_rowid(table);
        }
    }
    let Some(permissions) = permissions else {
        return;
    };
    let name = column.map(|column| table.columns()[column].name.as_str());
    permissions.use_column(ColumnUse::Select, name);
}

fn any_right_or_full_join(tables: &[JoinedTable]) -> bool {
    tables
        .iter()
        .any(|t| t.join_info.as_ref().is_some_and(JoinInfo::keeps_right_rows))
}

/// Tracks which columns are used in a query.
pub(crate) type ColumnUsedMask = BitSet;

/// ColumnMask wraps [BitSet] and adds a special-case so that it can store [ROWID_SENTINEL]
/// in `O(1)` space
//TODO instead of carrying naked usize's around, we should ideally have a `ColumnID` type alias,
// just like we have `CursorID`, so that we can make [ColumnMask] type-safe.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct ColumnMask {
    bitset: BitSet,
    has_rowid_sentinel: bool,
}

impl ColumnMask {
    pub fn set(&mut self, idx: usize) -> Result<(), alloc::TryReserveError> {
        if idx == ROWID_SENTINEL {
            self.has_rowid_sentinel = true;
        } else {
            self.bitset.set(idx)?;
        }
        Ok(())
    }

    pub(crate) fn union_with(&mut self, other: &ColumnMask) -> Result<(), alloc::TryReserveError> {
        self.bitset.union_with(&other.bitset)?;
        self.has_rowid_sentinel |= other.has_rowid_sentinel;
        Ok(())
    }

    pub fn get(&self, idx: usize) -> bool {
        if idx == ROWID_SENTINEL {
            self.has_rowid_sentinel
        } else {
            self.bitset.get(idx)
        }
    }

    pub fn count(&self) -> usize {
        self.bitset.count() + self.has_rowid_sentinel as usize
    }

    pub fn is_empty(&self) -> bool {
        self.bitset.is_empty() && !self.has_rowid_sentinel
    }

    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        let rowid_sentinel = self.has_rowid_sentinel.then_some(ROWID_SENTINEL);
        self.bitset.iter().chain(rowid_sentinel)
    }
}

impl std::ops::SubAssign<&Self> for ColumnMask {
    fn sub_assign(&mut self, rhs: &Self) {
        self.bitset -= &rhs.bitset;
        self.has_rowid_sentinel &= !rhs.has_rowid_sentinel;
    }
}

impl alloc::TursoFromIterator<usize> for ColumnMask {
    fn try_from_iter<I: IntoIterator<Item = usize>>(
        iter: I,
    ) -> Result<Self, alloc::TryReserveError> {
        let mut mask = ColumnMask::default();
        mask.try_extend(iter)?;
        Ok(mask)
    }

    fn try_extend<I: IntoIterator<Item = usize>>(
        &mut self,
        iter: I,
    ) -> Result<(), alloc::TryReserveError> {
        for idx in iter {
            self.set(idx)?;
        }
        Ok(())
    }
}

pub struct ColumnMaskIter<B: std::borrow::Borrow<BitSet>> {
    inner: BitSetIter<usize, B>,
    pending_rowid: bool,
}

impl<B: std::borrow::Borrow<BitSet>> Iterator for ColumnMaskIter<B> {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(v) = self.inner.next() {
            return Some(v);
        }
        if self.pending_rowid {
            self.pending_rowid = false;
            return Some(ROWID_SENTINEL);
        }
        None
    }
}

impl<'a> IntoIterator for &'a ColumnMask {
    type Item = usize;
    type IntoIter = ColumnMaskIter<&'a BitSet>;

    fn into_iter(self) -> Self::IntoIter {
        ColumnMaskIter {
            inner: (&self.bitset).into_iter(),
            pending_rowid: self.has_rowid_sentinel,
        }
    }
}

impl IntoIterator for ColumnMask {
    type Item = usize;
    type IntoIter = ColumnMaskIter<BitSet>;

    fn into_iter(self) -> Self::IntoIter {
        ColumnMaskIter {
            inner: self.bitset.into_iter(),
            pending_rowid: self.has_rowid_sentinel,
        }
    }
}

impl alloc::TryClone for ColumnMask {
    type Error = alloc::TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            bitset: self.bitset.try_clone()?,
            has_rowid_sentinel: self.has_rowid_sentinel,
        })
    }
}

/// Dense bitset optimized for the common case where all elements ≤64, with heap-allocated overflow.
///
/// *WARNING*: This bitset occupies `O(max_num)` space when `max_num > 64`,
/// so it is best used for smaller numbers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BitSet<T = usize> {
    inline: u64,
    /// invariant: `overflow` is `None` iff no bits ≥ 64 are set.
    overflow: Option<alloc::Vec<u64>>,
    _phantom: PhantomData<fn() -> T>,
}

impl<T> Default for BitSet<T> {
    fn default() -> Self {
        Self {
            inline: 0,
            overflow: None,
            _phantom: PhantomData,
        }
    }
}

impl<T> alloc::TryClone for BitSet<T> {
    type Error = alloc::TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        Ok(Self {
            inline: self.inline,
            overflow: self.overflow.try_clone()?,
            _phantom: PhantomData,
        })
    }
}

/// This iterator, inspired by Kernighan's bit-counting algorighm, is `O(num_words + popcount)`
/// for the whole bitset.
pub struct BitSetIter<T, B: std::borrow::Borrow<BitSet<T>>> {
    bitset: B,
    /// Remaining bits to drain from the word currently pointed at by `word`.
    current: u64,
    /// `0` = inline word, `1..=overflow.len()` = `overflow[word - 1]`.
    word: usize,
    _phantom: PhantomData<fn() -> T>,
}

impl<T: From<usize>, B: std::borrow::Borrow<BitSet<T>>> Iterator for BitSetIter<T, B> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.current != 0 {
                let bit = self.current.trailing_zeros() as usize;
                self.current &= self.current - 1;
                let base = if self.word == 0 {
                    0
                } else {
                    BitSet::<T>::INLINE_BITS + (self.word - 1) * 64
                };
                return Some(T::from(base + bit));
            }
            self.word += 1;
            let overflow = self.bitset.borrow().overflow.as_ref()?;
            self.current = *overflow.get(self.word - 1)?;
        }
    }
}

impl<'a, T: From<usize>> IntoIterator for &'a BitSet<T> {
    type Item = T;
    type IntoIter = BitSetIter<T, &'a BitSet<T>>;

    fn into_iter(self) -> Self::IntoIter {
        BitSetIter {
            current: self.inline,
            bitset: self,
            word: 0,
            _phantom: PhantomData,
        }
    }
}

impl<T: From<usize>> IntoIterator for BitSet<T> {
    type Item = T;
    type IntoIter = BitSetIter<T, BitSet<T>>;

    fn into_iter(self) -> Self::IntoIter {
        BitSetIter {
            current: self.inline,
            bitset: self,
            word: 0,
            _phantom: PhantomData,
        }
    }
}

impl<T> BitSet<T> {
    const INLINE_BITS: usize = 64;
}

impl<T: From<usize>> BitSet<T>
where
    usize: From<T>,
{
    #[turso_macros::spec(maintains: self.overflow_is_trimmed())]
    #[inline]
    pub fn set(&mut self, index: T) -> Result<(), alloc::TryReserveError> {
        let index: usize = index.into();
        if index < Self::INLINE_BITS {
            self.inline |= 1 << index;
            return Ok(());
        }
        self.set_overflow_bit(index)
    }

    #[cold]
    #[inline(never)]
    fn set_overflow_bit(&mut self, index: usize) -> Result<(), alloc::TryReserveError> {
        let overflow_idx = (index - Self::INLINE_BITS) / 64;
        let bit = (index - Self::INLINE_BITS) % 64;
        // Reserve before `overflow` becomes `Some`, so that a failed
        // reservation does not leave `Some(empty)`.
        let overflow = match &mut self.overflow {
            Some(overflow) => overflow,
            None => {
                let mut overflow = alloc::vec![];
                overflow.try_reserve(overflow_idx + 1)?;
                self.overflow.insert(overflow)
            }
        };
        if overflow_idx >= overflow.len() {
            overflow.try_reserve(overflow_idx + 1 - overflow.len())?;
            overflow.resize(overflow_idx + 1, 0);
        }
        overflow[overflow_idx] |= 1 << bit;
        Ok(())
    }

    pub fn get(&self, index: T) -> bool {
        let index: usize = index.into();
        if index < Self::INLINE_BITS {
            (self.inline >> index) & 1 != 0
        } else {
            let Some(overflow) = &self.overflow else {
                return false;
            };
            let overflow_idx = (index - Self::INLINE_BITS) / 64;
            let bit = (index - Self::INLINE_BITS) % 64;
            overflow
                .get(overflow_idx)
                .is_some_and(|word| (word >> bit) & 1 != 0)
        }
    }

    #[turso_macros::spec(maintains: self.overflow_is_trimmed())]
    pub fn clear(&mut self, index: T) {
        let index: usize = index.into();
        if index < Self::INLINE_BITS {
            self.inline &= !(1 << index);
        } else if let Some(overflow) = &mut self.overflow {
            let overflow_idx = (index - Self::INLINE_BITS) / 64;
            let bit = (index - Self::INLINE_BITS) % 64;
            if let Some(word) = overflow.get_mut(overflow_idx) {
                *word &= !(1 << bit);
            }
            self.trim_overflow();
        }
    }

    pub(super) fn contains_all_set_bits_of(&self, other: &Self) -> bool {
        if (self.inline & other.inline) != other.inline {
            return false;
        }
        match (&self.overflow, &other.overflow) {
            (_, None) => true,
            (None, Some(_)) => false,
            (Some(self_ov), Some(other_ov)) => {
                if other_ov.len() > self_ov.len() {
                    return false;
                }
                self_ov
                    .iter()
                    .zip(other_ov.iter())
                    .all(|(&s, &o)| (s & o) == o)
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.inline == 0 && self.overflow.is_none()
    }

    pub(super) fn is_only(&self, index: T) -> bool {
        let index: usize = index.into();
        if index < Self::INLINE_BITS {
            self.inline == (1 << index)
                && self
                    .overflow
                    .as_ref()
                    .is_none_or(|ov| ov.iter().all(|&w| w == 0))
        } else {
            if self.inline != 0 {
                return false;
            }
            let Some(overflow) = &self.overflow else {
                return false;
            };
            let overflow_idx = (index - Self::INLINE_BITS) / 64;
            let bit = (index - Self::INLINE_BITS) % 64;
            // The overflow vector must be long enough to contain the target index
            if overflow_idx >= overflow.len() {
                return false;
            }
            overflow.iter().enumerate().all(|(i, &w)| {
                if i == overflow_idx {
                    w == (1 << bit)
                } else {
                    w == 0
                }
            })
        }
    }

    #[turso_macros::spec(maintains: self.overflow_is_trimmed())]
    fn subtract(&mut self, other: &Self) {
        self.inline &= !other.inline;
        if let (Some(self_ov), Some(other_ov)) = (&mut self.overflow, &other.overflow) {
            for (s, &o) in self_ov.iter_mut().zip(other_ov.iter()) {
                *s &= !o;
            }
            self.trim_overflow();
        }
    }

    #[turso_macros::spec(maintains: self.overflow_is_trimmed())]
    #[inline]
    pub(super) fn union_with(&mut self, other: &Self) -> Result<(), alloc::TryReserveError> {
        self.inline |= other.inline;
        match &other.overflow {
            None => Ok(()),
            Some(other_ov) => self.union_overflow_with(other_ov),
        }
    }

    #[cold]
    #[inline(never)]
    fn union_overflow_with(&mut self, other_ov: &[u64]) -> Result<(), alloc::TryReserveError> {
        // Reserve before `overflow` becomes `Some`, so that a failed
        // reservation does not leave `Some(empty)`.
        let self_ov = match &mut self.overflow {
            Some(self_ov) => self_ov,
            None => {
                let mut self_ov = alloc::vec![];
                self_ov.try_reserve(other_ov.len())?;
                self.overflow.insert(self_ov)
            }
        };
        if self_ov.len() < other_ov.len() {
            self_ov.try_reserve(other_ov.len() - self_ov.len())?;
            self_ov.resize(other_ov.len(), 0);
        }
        for (s, &o) in self_ov.iter_mut().zip(other_ov.iter()) {
            *s |= o;
        }
        Ok(())
    }

    pub fn iter(&self) -> BitSetIter<T, &Self> {
        BitSetIter {
            current: self.inline,
            bitset: self,
            word: 0,
            _phantom: PhantomData,
        }
    }

    /// returns the number of set bits
    pub fn count(&self) -> usize {
        let mut count = self.inline.count_ones() as usize;
        if let Some(ref ov) = self.overflow {
            for &word in ov {
                count += word.count_ones() as usize;
            }
        }
        count
    }

    /// Returns the number of set bits strictly below `index`.
    pub fn rank(&self, index: T) -> usize {
        let index: usize = index.into();
        if index == 0 {
            return 0;
        }
        if index <= Self::INLINE_BITS {
            let mask = if index < 64 {
                (1u64 << index) - 1
            } else {
                u64::MAX
            };
            return (self.inline & mask).count_ones() as usize;
        }
        let mut count = self.inline.count_ones() as usize;
        let Some(ref ov) = self.overflow else {
            return count;
        };
        let remaining = index - Self::INLINE_BITS;
        let full_words = remaining / 64;
        let extra_bits = remaining % 64;
        for &word in ov.iter().take(full_words) {
            count += word.count_ones() as usize;
        }
        if extra_bits > 0 {
            if let Some(&word) = ov.get(full_words) {
                count += (word & ((1u64 << extra_bits) - 1)).count_ones() as usize;
            }
        }
        count
    }

    pub(crate) fn intersects(&self, other: &Self) -> bool {
        if (self.inline & other.inline) != 0 {
            return true;
        }
        match (&self.overflow, &other.overflow) {
            (Some(self_ov), Some(other_ov)) => self_ov
                .iter()
                .zip(other_ov.iter())
                .any(|(&a, &b)| (a & b) != 0),
            _ => false,
        }
    }

    fn trim_overflow(&mut self) {
        if let Some(overflow) = &mut self.overflow {
            while overflow.last() == Some(&0) {
                overflow.pop();
            }
            if overflow.is_empty() {
                self.overflow = None;
            }
        }
    }
}

impl<T: From<usize>> std::ops::SubAssign<&Self> for BitSet<T>
where
    usize: From<T>,
{
    fn sub_assign(&mut self, rhs: &Self) {
        self.subtract(rhs);
    }
}

impl<T: From<usize>> alloc::TursoFromIterator<T> for BitSet<T>
where
    usize: From<T>,
{
    fn try_from_iter<I: IntoIterator<Item = T>>(iter: I) -> Result<Self, alloc::TryReserveError> {
        let mut set = Self::default();
        set.try_extend(iter)?;
        Ok(set)
    }

    fn try_extend<I: IntoIterator<Item = T>>(
        &mut self,
        iter: I,
    ) -> Result<(), alloc::TryReserveError> {
        for index in iter {
            self.set(index)?;
        }
        Ok(())
    }
}

impl<T> TryFrom<u128> for BitSet<T> {
    type Error = alloc::TryReserveError;

    #[turso_macros::spec(ensures: |out| match out {
        Ok(set) => set.overflow_is_trimmed(),
        Err(_) => true,
    })]
    fn try_from(from: u128) -> Result<Self, Self::Error> {
        let high = (from >> 64) as u64;
        let overflow = match high != 0 {
            true => Some(alloc::try_vec![high]?),
            false => None,
        };
        Ok(Self {
            inline: from as u64,
            overflow,
            _phantom: PhantomData,
        })
    }
}

#[cfg(anodized_panic)]
impl<T> BitSet<T> {
    /// Checks the invariant of `overflow`: it is `None`, or its last word is
    /// not zero.
    #[cfg(anodized_panic)]
    fn overflow_is_trimmed(&self) -> bool {
        self.overflow
            .as_ref()
            .is_none_or(|ov| ov.last().is_some_and(|&word| word != 0))
    }
}

#[derive(Clone, Debug)]
pub struct ExpressionIndexUsage {
    /// The bound expression. Example: `lower(name)` for INDEX ON t(lower(name)).
    pub expr: Box<ast::Expr>,
    /// Columns required to compute the expression. Helps decide whether using
    /// the expression value from the index fully covers those column reads.
    columns_mask: ColumnUsedMask,
    /// The names of the indexes that store the expression in their key.
    key_indexes: Vec<String>,
    /// The names of the partial indexes whose WHERE clause is the expression.
    where_clause_indexes: Vec<String>,
    /// Every use of the expression is a whole WHERE term that can prove the
    /// predicate of a partial index on this table.
    only_proves_partial_index: bool,
}

/// Represents one key pair in a hash join equality condition.
/// For `expr1 = expr2`, this tracks which WHERE term contains the equality
/// and which side of the equality belongs to the build table.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HashJoinKey {
    /// Index into the where_clause vector
    pub(super) where_clause_idx: usize,
    /// Which side of the binary equality expression belongs to the build table.
    /// The other side belongs to the probe table.
    pub(super) build_side: BinaryExprSide,
}

impl HashJoinKey {
    /// Get the build table's expression from the WHERE clause.
    pub(super) fn get_build_expr<'a>(&self, where_clause: &'a [WhereTerm]) -> &'a ast::Expr {
        let (lhs, rhs) = self.operands(where_clause);
        if self.build_side == BinaryExprSide::Lhs {
            lhs
        } else {
            rhs
        }
    }

    /// Get the probe table's expression from the WHERE clause.
    pub(super) fn get_probe_expr<'a>(&self, where_clause: &'a [WhereTerm]) -> &'a ast::Expr {
        let (lhs, rhs) = self.operands(where_clause);
        if self.build_side == BinaryExprSide::Lhs {
            rhs // probe is the opposite side
        } else {
            lhs
        }
    }

    /// How the hash table of the join, which keeps the rows of the build
    /// table, finds the pairs of rows that pass the term of this key.
    pub(super) fn hash_use<'a>(
        &self,
        where_clause: &'a [WhereTerm],
        context: &ExprContext<'_, '_>,
    ) -> Result<HashUse<'a>> {
        let Some(hash_use) = self
            .comparison(where_clause)
            .hash_use(self.build_side, context)?
        else {
            panic!("HashJoinKey: the planner chose a term that a hash table can serve");
        };
        Ok(hash_use)
    }

    /// The term of this key in the WHERE clause.
    fn comparison<'a>(&self, where_clause: &'a [WhereTerm]) -> Comparison<'a> {
        let where_term = &where_clause[self.where_clause_idx];
        let Ok(Some(comparison)) = comparison_of(&where_term.expr) else {
            panic!("HashJoinKey: expected a valid binary expression");
        };
        comparison
    }

    /// The left and the right operand of the term of this key.
    fn operands<'a>(&self, where_clause: &'a [WhereTerm]) -> (&'a ast::Expr, &'a ast::Expr) {
        let Some(operands) = self.comparison(where_clause).equality_operands() else {
            panic!("HashJoinKey: expected a valid binary expression");
        };
        operands
    }
}

/// Hash join semantics. Build = LHS (populates hash table), Probe = RHS (scanned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HashJoinType {
    /// Only matching rows emitted.
    Inner,
    /// All build rows appear; unmatched build rows get NULLs for the probe side.
    LeftOuter,
    /// Only unmatched build rows appear.
    LeftAnti,
    /// Like LeftOuter, plus unmatched probe rows get NULLs for the build side.
    FullOuter,
}

impl HashJoinType {
    pub(super) fn keeps_unmatched_build_rows(self) -> bool {
        matches!(self, Self::LeftOuter | Self::LeftAnti | Self::FullOuter)
    }
}

/// Hash join operation metadata
#[derive(Debug, Clone)]
pub(crate) struct HashJoinOp {
    /// Index of the build table in the join order
    pub(super) build_table_idx: usize,
    /// Index of the probe table in the join order
    pub(super) probe_table_idx: usize,
    /// Join key references, each entry points to an equality condition in the [WhereTerm]
    /// and indicates which side of the equality belongs to the build table.
    pub(super) join_keys: Vec<HashJoinKey>,
    /// Memory budget for hash table
    pub(super) mem_budget: usize,
    /// Whether to store a filtered build input before building the hash table.
    pub(super) materialize_build_input: bool,
    /// Whether to use a bloom filter on the probe side.
    pub(super) use_bloom_filter: bool,
    /// Join semantics.
    pub(super) join_type: HashJoinType,
}

/// Distinguishes union (OR) from intersection (AND) operations for multi-index scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SetOperation {
    /// Union: rowid appears in result if it's in ANY branch (OR)
    Union,
    /// Intersection: rowid appears in result only if it's in ALL branches (AND).
    /// Carries the indices of additional WHERE terms consumed beyond the primary one.
    Intersection { additional_consumed_terms: BitSet },
}

/// Multi-index scan operation metadata for OR-by-union or AND-by-intersection optimization.
///
/// When a WHERE clause contains an OR of terms that can each use a different index,
/// we can scan each index separately and combine the results using a RowSet for deduplication.
/// For example: `WHERE a = 1 OR b = 2` with indexes on `a` and `b`.
///
/// Similarly, when a WHERE clause contains AND terms on different indexed columns,
/// we can scan each index and intersect the results to reduce the number of table fetches.
/// For example: `WHERE a = 1 AND b = 2` with separate indexes on `a` and `b`.
#[derive(Debug, Clone)]
pub(crate) struct MultiIndexScanOp {
    /// Each branch represents one term with its own index access
    pub(super) branches: Vec<MultiIndexBranch>,
    /// The set operation to perform when combining branches
    pub(super) set_op: SetOperation,
}

/// Residual filters that apply only to union (OR) branches.
///
/// Each OR disjunct may be a compound expression (e.g. `a = 1 AND c > 5`), so
/// after the index seek satisfies the indexable part, these residuals filter
/// the remaining conditions.
#[derive(Debug, Clone)]
pub(super) struct UnionBranchPrePostFilters {
    /// Outer-table-only residuals evaluated before the branch's index seek.
    /// These reference only tables from earlier (outer) loops, so they can
    /// short-circuit the entire branch without touching the index.
    pub(super) pre_filter_exprs: Vec<ast::Expr>,
    /// Residual filter expressions that could not be satisfied by the index seek.
    /// Applied within the branch loop after positioning on the table row.
    pub(super) post_filter_exprs: Vec<ast::Expr>,
    /// Whether residual evaluation needs the scanned table cursor positioned.
    pub(super) requires_table_cursor: bool,
}

/// A single branch of a multi-index scan, representing one disjunct of an OR expression.
#[derive(Debug, Clone)]
pub struct MultiIndexBranch {
    /// The index to use for this branch, or None for rowid access
    pub index: Option<Arc<Index>>,
    /// How this branch probes the table/index.
    pub(super) access: MultiIndexBranchAccess,
    /// Residual filters for union (OR) branches. `None` for intersection branches.
    pub(super) union_residuals: Option<UnionBranchPrePostFilters>,
}

/// Access shape for a single multi-index branch.
#[derive(Debug, Clone)]
#[expect(clippy::large_enum_variant)]
pub(super) enum MultiIndexBranchAccess {
    /// Ordinary seek/range scan on either the rowid btree or a secondary index.
    Seek { seek_def: SeekDef },
    /// Repeated equality seeks driven by an IN-list or IN-subquery RHS.
    InSeek { source: InSeekSource },
}

#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum Operation {
    // Scan operation
    // This operation is used to scan a table.
    Scan(Scan),
    // Search operation
    // This operation is used to search for a row in a table using an index
    // (i.e. a primary key or a secondary index)
    Search(Search),
    // Access through custom index method query
    IndexMethodQuery(IndexMethodQuery),
    // Hash join operation
    // This operation is used on the probe side of a hash join.
    // The build table is accessed normally (via Scan), and the probe table
    // uses this operation to indicate it should probe the hash table.
    HashJoin(HashJoinOp),
    // Multi-index scan operation for OR-by-union optimization.
    // This operation scans multiple indexes (one per OR branch) and combines
    // results using RowSet deduplication.
    MultiIndexScan(MultiIndexScanOp),
}

impl Operation {
    pub(super) fn default_scan_for(table: &Table) -> Self {
        match table {
            Table::BTree(_) => Operation::Scan(Scan::BTreeTable {
                iter_dir: IterationDirection::Forwards,
                index: None,
            }),
            Table::Virtual(_) => Operation::Scan(Scan::VirtualTable {
                idx_num: -1,
                idx_str: None,
                constraints: Vec::new(),
            }),
            Table::FromClauseSubquery(_) => Operation::Scan(Scan::Subquery {
                iter_dir: IterationDirection::Forwards,
            }),
            Table::RecursiveCteInput(_) => Operation::Scan(Scan::RecursiveCteInput),
        }
    }

    pub fn index(&self) -> Option<&Arc<Index>> {
        match self {
            Operation::Scan(Scan::BTreeTable { index, .. }) => index.as_ref(),
            Operation::Search(Search::Seek { index, .. })
            | Operation::Search(Search::InSeek { index, .. }) => index.as_ref(),
            Operation::IndexMethodQuery(IndexMethodQuery { index, .. }) => Some(index),
            Operation::Scan(_) => None,
            Operation::Search(Search::RowidEq { .. }) => None,
            Operation::HashJoin(_) => None,
            // Multi-index scan uses multiple indexes; return None as there's no single index
            Operation::MultiIndexScan(_) => None,
        }
    }

    /// Returns true if this operation is guaranteed to access at most one row.
    /// Used to determine whether UPDATE/DELETE is single-write.
    ///
    /// Conservative: returns false when unsure (e.g. table scans, range seeks,
    /// non-unique index seeks).
    pub(super) fn affects_max_1_row(&self) -> bool {
        match self {
            // RowidEq is always a single-row point lookup.
            Operation::Search(Search::RowidEq { .. }) => true,
            // Seek on a unique index with all columns equality-constrained.
            Operation::Search(Search::Seek { index, seek_def }) => {
                let Some(idx) = index else {
                    // Seek on rowid (no index): check if the seek is an equality
                    // point lookup. This happens when prefix has one eq constraint
                    // and no range component.
                    return seek_def.prefix.len() == 1
                        && seek_def.prefix[0].eq.is_some()
                        && matches!(seek_def.start.last_component, SeekKeyComponent::None);
                };
                // An IN column seeks once for each IN value, so the search
                // can touch more than one row.
                if !idx.unique || seek_def.in_key_component().is_some() {
                    return false;
                }
                // All index columns must have equality constraints.
                let num_index_cols = idx.columns.len();
                let num_eq_prefix = seek_def.prefix.iter().filter(|c| c.eq.is_some()).count();
                if num_eq_prefix != num_index_cols {
                    return false;
                }
                // Only plain `=` components guarantee one row. An `IS`
                // component matches NULL keys, and a UNIQUE index stores every
                // NULL key separately, so e.g. `WHERE a IS NULL` can touch
                // many rows.
                (0..seek_def.prefix.len()).all(|i| !seek_def.is_null_matching_key_component(i))
            }
            // Table scans, hash joins, multi-index scans, etc. are not single-row.
            _ => false,
        }
    }
}

/// How a query names the columns it gives an outer query, when no explicit
/// column list names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OutputColumnNames {
    /// By [ResultSetColumn::subquery_column_name]: a FROM subquery or a CTE.
    AsWritten,
    /// By [ResultSetColumn::output_column_name]: a view. SQLite's
    /// sqlite3ViewGetColumnNames() names the columns of a view after it
    /// resolves names, as CREATE TABLE AS does.
    Resolved,
}

/// The columns a query gives an outer query.
pub(super) fn query_output_columns(
    plan: &Plan,
    explicit_columns: Option<&[String]>,
    names: OutputColumnNames,
    resolver: &Resolver,
) -> Result<alloc::Vec<Column>> {
    let (result_columns, table_references) = naming_select(plan);
    if let Some(types) = result_value_types(result_columns) {
        return typed_query_output_columns(
            result_columns,
            &types,
            table_references,
            explicit_columns,
            names,
        );
    }
    resolver
        .typing
        .assert_no_untyped_result_columns(result_columns);

    let compound_arms = match plan {
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            let mut arms = left
                .iter()
                .map(|(select, _)| select)
                .try_collect::<alloc::Vec<_>>()?;
            arms.try_push(right_most)?;
            Some(arms)
        }
        _ => None,
    };
    let column_affinities: Option<Vec<Affinity>> = match (&compound_arms, plan) {
        (Some(arms), _) => Some(
            compound_column_affinities(arms, resolver)
                .into_iter()
                .map(|column| column.affinity)
                .collect(),
        ),
        // Turso has no FLEXNUM affinity, which compares like a numeric one but
        // stores values unchanged. A VALUES column that SQLite gives FLEXNUM
        // keeps no affinity, so a join's automatic index still stores 2 as an
        // integer.
        (None, Plan::Select(select)) if !select.values.is_empty() => Some(
            compound_column_affinities(&[&**select], resolver)
                .into_iter()
                .map(|column| {
                    if column.flexible_numeric {
                        Affinity::None
                    } else {
                        column.affinity
                    }
                })
                .collect(),
        ),
        _ => None,
    };

    let mut columns = result_columns
        .iter()
        .enumerate()
        .map(|(column_index, result_column)| {
            let name = explicit_columns
                .and_then(|names| names.get(column_index).cloned())
                .or_else(|| {
                    match names {
                        OutputColumnNames::AsWritten => {
                            result_column.subquery_column_name(table_references)
                        }
                        OutputColumnNames::Resolved => {
                            result_column.output_column_name(table_references)
                        }
                    }
                    .map(String::from)
                })
                .unwrap_or_else(|| default_column_name(column_index));
            let affinity = column_affinities
                .as_ref()
                .map(|affinities| affinities[column_index])
                .unwrap_or_else(|| {
                    infer_type_from_expr(&result_column.expr, Some(table_references), resolver)
                });
            let column_type = affinity.to_type();
            let mut column = Column::new(
                name,
                column_type.to_string(),
                None,
                None,
                column_type,
                None,
                ColDef::default(),
            );
            column.override_affinity(affinity);
            column
        })
        .try_collect::<alloc::Vec<_>>()?;

    let context = ExprContext::new(Some(table_references), resolver);
    for (column, result_column) in columns.iter_mut().zip(result_columns) {
        // A compound's column has the text collation of the leftmost SELECT
        // only, as in SQLite. The compound itself removes duplicates with the
        // collation of `compound_column_collation`, which looks at every
        // SELECT.
        let text_collation = expr_text_collation(&result_column.expr, &context, context.catalog())?;
        column.set_collation(Some(text_collation));
    }
    Ok(columns)
}

/// [query_output_columns] for typed result columns. Each column has its typer type and
/// no SQLite type.
fn typed_query_output_columns(
    result_columns: &[ResultSetColumn],
    types: &[ast::ValueType],
    table_references: &TableReferences,
    explicit_columns: Option<&[String]>,
    names: OutputColumnNames,
) -> Result<alloc::Vec<Column>> {
    let mut columns = alloc::Vec::try_with_capacity_ext(result_columns.len())?;
    for (column_index, (result_column, value_type)) in result_columns.iter().zip(types).enumerate()
    {
        let name = explicit_columns
            .and_then(|names| names.get(column_index).cloned())
            .or_else(|| {
                match names {
                    OutputColumnNames::AsWritten => {
                        result_column.subquery_column_name(table_references)
                    }
                    OutputColumnNames::Resolved => {
                        result_column.output_column_name(table_references)
                    }
                }
                .map(String::from)
            })
            // A typed dialect's parser or binding names each result column.
            .expect("a typed result column has a name");
        let mut column = Column::new(
            name,
            String::new(),
            None,
            None,
            crate::schema::Type::Blob,
            None,
            ColDef::default(),
        );
        column.set_value_type(*value_type);
        columns.try_push(column)?;
    }
    Ok(columns)
}

/// The columns of a subquery in FROM, and the columns whose name is not the
/// name that the query gave them.
fn subquery_output_columns(
    plan: &Plan,
    explicit_columns: Option<&[String]>,
    names: OutputColumnNames,
    resolver: &Resolver,
) -> Result<(alloc::Vec<Column>, alloc::Vec<RenamedColumn>)> {
    let mut columns = query_output_columns(plan, explicit_columns, names, resolver)?;
    let names_in_query = output_column_names_in_query(plan, explicit_columns, &columns);
    make_column_names_unique(
        resolver.schema().ident_rules(),
        columns.iter_mut().map(|column| &mut column.name),
    );
    let renamed_columns = names_in_query
        .into_iter()
        .zip(&columns)
        .enumerate()
        .filter(|(_, (name_in_query, column))| *name_in_query != column.name)
        .map(|(index, (name_in_query, _))| RenamedColumn {
            index,
            name_in_query,
        })
        .try_collect::<alloc::Vec<_>>()?;
    Ok((columns, renamed_columns))
}

/// The name that the query `plan` gave each of its output columns, which
/// `columns` are before their names are made unique. A column that reads a
/// renamed column of a subquery under its new name, as `SELECT *` does, has
/// the name that the subquery gave it: the new name is not a name of the
/// query.
fn output_column_names_in_query(
    plan: &Plan,
    explicit_columns: Option<&[String]>,
    columns: &[Column],
) -> Vec<String> {
    let (result_columns, table_references) = naming_select(plan);
    columns
        .iter()
        .zip(result_columns)
        .enumerate()
        .map(|(index, (column, result_column))| {
            if explicit_columns.is_some_and(|names| index < names.len()) {
                return column.name.clone();
            }
            let Expr::Column {
                table,
                column: source_index,
                ..
            } = &result_column.expr
            else {
                return column.name.clone();
            };
            let Some((_, source)) = table_references.find_table_by_internal_id(*table) else {
                return column.name.clone();
            };
            if source.columns()[*source_index].name == column.name {
                source.column_name_in_query(*source_index).to_string()
            } else {
                column.name.clone()
            }
        })
        .collect()
}

/// The name of a result column without a name whose bound expression `expr` is the row of a
/// table of `tables`: the name of the table in the query, as `t` in `SELECT t FROM t`.
pub(super) fn whole_row_name(expr: &ast::Expr, tables: &TableReferences) -> Option<String> {
    let ast::Expr::Typed(node) = expr else {
        return None;
    };
    let ast::Typed::WholeRow { table, .. } = &**node else {
        return None;
    };
    let joined = tables.find_joined_table_by_internal_id(*table);
    let outer = || tables.find_outer_query_ref_by_internal_id(*table);
    joined
        .map(|table| &table.identifier)
        .or_else(|| outer().map(|table| &table.identifier))
        .map(|name| name.to_string())
}

/// The name of a result column that was written as `name`, when `name` is a function in FROM
/// whose row is the value of its one column: `g` in `SELECT g FROM generate_series(1, 2) g(n)`.
/// `expr` is the bound expression, the column.
pub(super) fn function_value_name(
    expr: &ast::Expr,
    name: &str,
    tables: &TableReferences,
) -> Option<String> {
    let ast::Expr::Column { table, column, .. } = expr else {
        return None;
    };
    let (_, scan) = tables.find_table_by_internal_id(*table)?;
    let is_function = matches!(scan, Table::Virtual(table) if matches!(table.vtab_type, crate::vtab::VirtualTableType::Function(_)));
    let is_column =
        crate::schema::ident::same(scan.ident_rules(), &scan.columns()[*column].name, name);
    (is_function && !is_column).then(|| name.to_string())
}

/// The name that the dialect gives a result column without a name after a
/// scalar subquery in `expr`, the bound expression of the column. `subqueries`
/// holds the subqueries that binding `expr` added, with their plans.
pub(super) fn result_column_name_from_subquery(
    expr: &ast::Expr,
    subqueries: &[NonFromClauseSubquery],
    resolver: &Resolver,
) -> Option<String> {
    resolver
        .catalog
        .dialect
        .result_column_name_from_subquery(expr, &|subquery_id| {
            let subquery = subqueries
                .iter()
                .find(|subquery| subquery.internal_id == subquery_id)?;
            let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state else {
                return None;
            };
            let (result_columns, tables) = naming_select(plan);
            result_columns
                .first()?
                .subquery_column_name(tables)
                .map(str::to_string)
        })
}

/// The result columns that give the output columns of `plan` their names,
/// and the tables that the result columns read: those of the first SELECT.
pub(super) fn naming_select(plan: &Plan) -> (&[ResultSetColumn], &TableReferences) {
    match plan {
        Plan::Select(select_plan) => (&select_plan.result_columns, &select_plan.table_references),
        Plan::CompoundSelect {
            left, right_most, ..
        } => left
            .first()
            .map(|(select, _)| (&select.result_columns[..], &select.table_references))
            .unwrap_or((&right_most.result_columns, &right_most.table_references)),
        Plan::RecursiveCte(recursive_cte) => (
            recursive_cte.initial_query.select_result_columns(),
            recursive_cte.initial_query.select_table_references(),
        ),
        Plan::Delete(_) | Plan::Update(_) => {
            unreachable!("DELETE/UPDATE plans cannot define query output columns")
        }
    }
}

/// The dialect type of each result column, or None when the statement has no typer.
/// A typer types all result columns at once, so either all have types or none do.
pub(super) fn result_value_types(columns: &[ResultSetColumn]) -> Option<Vec<ast::ValueType>> {
    let typed = columns.first()?.value_type.is_some();
    assert!(
        columns
            .iter()
            .all(|column| column.value_type.is_some() == typed),
        "the result columns of a query have their types together or not at all"
    );
    typed.then(|| {
        columns
            .iter()
            .filter_map(|column| column.value_type)
            .collect()
    })
}

/// Make column names unique as SQLite's sqlite3ColumnsFromExprList() does.
/// A name that an earlier name already uses, without regard to the case of
/// ASCII letters, gets the suffix `:N` with the lowest N that gives an
/// unused name. A `:N` suffix that the name already has is replaced, not
/// extended.
pub(crate) fn make_column_names_unique<'a>(
    rules: &dyn IdentRules,
    names: impl IntoIterator<Item = &'a mut String>,
) {
    let mut used_names: rustc_hash::FxHashSet<String> = rustc_hash::FxHashSet::default();
    for name in names {
        let base_name = strip_numbered_suffix(name).to_string();
        let mut count = 0;
        while !used_names.insert(rules.key(name).into_owned()) {
            count += 1;
            *name = format!("{base_name}:{count}");
        }
    }
}

/// `name` without a `:N` suffix. As in SQLite, the part before the colon
/// can be empty, so the base name of `:1` is the empty string.
fn strip_numbered_suffix(name: &str) -> &str {
    let without_digits = name.trim_end_matches(|c: char| c.is_ascii_digit());
    without_digits.strip_suffix(':').unwrap_or(name)
}

/// The name that SQLite gives a result column that has no name: `column` and
/// the position of the column, counted from 1. sqlite3ColumnsFromExprList()
/// and sqlite3GenerateColumnNames() name such a column this way.
pub(super) fn default_column_name(index: usize) -> String {
    format!("column{}", index + 1)
}

impl JoinedTable {
    /// Returns the btree table for this table reference, if it is a BTreeTable.
    pub(super) fn btree(&self) -> Option<Arc<BTreeTable>> {
        match &self.table {
            Table::BTree(_) => self.table.btree(),
            _ => None,
        }
    }
    pub(super) fn virtual_table(&self) -> Option<Arc<VirtualTable>> {
        match &self.table {
            Table::Virtual(_) => self.table.virtual_table(),
            _ => None,
        }
    }

    fn matches(&self, namespace: NamespaceRef, table_name: &str) -> bool {
        self.namespace == namespace
            && matches!(self.table, Table::BTree(_) | Table::Virtual(_))
            && crate::schema::ident::same(self.table.ident_rules(), self.table.name(), table_name)
    }

    /// A TableReference for a subquery that the planner made, for example for a window.
    pub(super) fn new_subquery(
        identifier: String,
        plan: SelectPlan,
        join_info: Option<JoinInfo>,
        internal_id: TableInternalId,
        resolver: &Resolver,
    ) -> Result<Self> {
        let plan = Plan::Select(Box::new(plan));
        let (columns, renamed_columns) =
            subquery_output_columns(&plan, None, OutputColumnNames::AsWritten, resolver)?;

        let table = Table::FromClauseSubquery(Arc::new(FromClauseSubquery {
            name: identifier.clone(),
            plan: Box::new(plan),
            columns,
            renamed_columns,
            parenthesized_join_columns: None,
            result_columns_start_reg: None,
            materialized_cursor_id: None,
            cte: None,
            rules: resolver.schema().ident_rules(),
        }));
        Ok(Self {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            identifier: identifier.into(),
            has_alias: false,
            internal_id,
            join_info,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            indexed: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
        })
    }

    /// Creates a new TableReference for a subquery from a Plan (either SelectPlan or CompoundSelect).
    /// If `explicit_columns` is provided, those names override the derived column names from the SELECT.
    /// `names` says how the derived column names are chosen.
    /// If `cte_id` is provided, this subquery is a CTE reference that can share materialized data.
    /// If `materialize_hint` is true, the CTE was declared with AS MATERIALIZED and should always
    /// be materialized regardless of reference count.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn new_subquery_from_plan(
        identifier: String,
        plan: Plan,
        join_info: Option<JoinInfo>,
        internal_id: TableInternalId,
        explicit_columns: Option<&[String]>,
        names: OutputColumnNames,
        cte_id: Option<usize>,
        materialize_hint: bool,
        resolver: &Resolver,
    ) -> Result<Self> {
        let (columns, renamed_columns) =
            subquery_output_columns(&plan, explicit_columns, names, resolver)?;
        // Get result columns and table references from the plan
        // materialize_hint is set true for explicit WITH ... AS MATERIALIZED hint.
        // Multi-reference CTEs are also detected at emission time via reference counting,
        // and they may be materialized regardless of explicit keyword usage.
        let cte = cte_id.map(|id| crate::schema::FromClauseSubqueryCteMetadata {
            id,
            shared_materialization: false,
            materialize_hint,
        });
        Ok(Self::new_from_clause_subquery(
            identifier.clone(),
            join_info,
            internal_id,
            FromClauseSubquery {
                name: identifier,
                plan: Box::new(plan),
                columns,
                renamed_columns,
                parenthesized_join_columns: None,
                result_columns_start_reg: None,
                materialized_cursor_id: None,
                cte,
                rules: resolver.schema().ident_rules(),
            },
        ))
    }

    pub(super) fn new_from_clause_subquery(
        identifier: String,
        join_info: Option<JoinInfo>,
        internal_id: TableInternalId,
        subquery: FromClauseSubquery,
    ) -> Self {
        let table = Table::FromClauseSubquery(Arc::new(subquery));
        Self {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            identifier: identifier.into(),
            has_alias: false,
            internal_id,
            join_info,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            indexed: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
        }
    }

    pub(super) fn new_recursive_cte_input(
        identifier: String,
        query: &Plan,
        internal_id: TableInternalId,
        explicit_columns: Option<&[String]>,
        resolver: &Resolver,
    ) -> Result<Self> {
        let (mut columns, renamed_columns) = subquery_output_columns(
            query,
            explicit_columns,
            OutputColumnNames::AsWritten,
            resolver,
        )?;
        // The recursive self-reference reads SQLite's queue table, whose
        // columns have no declared type: comparisons in the recursive term
        // see the stored value without the anchor query's affinity. Only the
        // outer read of the CTE keeps the derived affinity.
        for column in columns.iter_mut() {
            column.override_affinity(Affinity::Blob);
        }
        let table = Table::RecursiveCteInput(Arc::new(RecursiveCteInput {
            name: identifier.clone(),
            columns,
            renamed_columns,
            rules: resolver.schema().ident_rules(),
        }));
        Ok(Self {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            identifier: identifier.into(),
            has_alias: false,
            internal_id,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace: NamespaceRef::root_of(MAIN_DB_ID),
            indexed: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
        })
    }

    pub(super) fn columns(&self) -> &[Column] {
        self.table.columns()
    }

    pub(super) fn columns_for_star(&self) -> impl Iterator<Item = (usize, &Column)> {
        self.columns()
            .iter()
            .enumerate()
            .filter(|(column_index, _)| !self.column_is_hidden_from_star(*column_index))
    }

    /// Parenthesized joins keep source copies and rowids for qualified names.
    /// SQLite does not show those extra values in an unqualified star.
    fn column_is_hidden_from_star(&self, column_index: usize) -> bool {
        self.columns()[column_index].hidden()
            || self
                .table
                .parenthesized_join_columns()
                .is_some_and(|join_columns| {
                    let saved_column = &join_columns[column_index];
                    saved_column.visibility != ParenthesizedJoinColumnVisibility::Visible
                        || saved_column.source.is_rowid()
                })
    }

    /// Mark a column as used in the query.
    /// This is used to determine whether a covering index can be used.
    pub(super) fn mark_column_used(&mut self, index: usize) {
        if index >= self.column_use_counts.len() {
            self.column_use_counts.resize(index + 1, 0);
        }
        self.column_use_counts[index] += 1;
        self.col_used_mask.set(index).expect("TODO: alloc error");
    }

    /// Clear any previously registered expression index usages.
    pub(super) fn clear_expression_index_usages(&mut self) {
        self.expression_index_usages.clear();
    }

    /// Returns true if `term` can prove the predicate of a partial index on
    /// this table. A term can prove it only if it filters this table's rows.
    pub(super) fn where_term_can_prove_partial_index(&self, term: &WhereTerm) -> bool {
        if let Some(join_info) = &self.join_info {
            if join_info.is_full_outer() {
                return false;
            }
            if join_info.is_outer() {
                return term.origin.join_origin() == Some(JoinOrigin::Outer(self.internal_id));
            }
        }
        self.is_filtered_by(term)
    }

    /// Whether the rows of this table for which `term` is not true cannot match. An outer join
    /// to another table and a NOT EXISTS keep the rows of this table for which their terms are
    /// not true.
    pub(super) fn is_filtered_by(&self, term: &WhereTerm) -> bool {
        match term.origin.join_origin() {
            Some(JoinOrigin::Outer(table) | JoinOrigin::Anti(table)) => table == self.internal_id,
            Some(JoinOrigin::Inner(_)) | None => true,
        }
    }

    /// Whether this is the inner table of a semi-join or an anti-join that runs as a nested
    /// loop, so that it gives no rows of its own to the later loops. A hash anti-join gives them
    /// the outer rows without a match, in a subroutine.
    pub(super) fn is_nested_semi_or_anti_join(&self) -> bool {
        let is_hash_anti_join = matches!(
            &self.op,
            Operation::HashJoin(join) if join.join_type == HashJoinType::LeftAnti
        );
        !is_hash_anti_join
            && self
                .join_info
                .as_ref()
                .is_some_and(|join_info| join_info.is_semi_or_anti())
    }

    /// Provided an index that may contain expression keys, remove any
    /// columns from `required_columns` that are fully covered by expression index values.
    fn apply_expression_index_coverage(
        &self,
        index: &Index,
        required_columns: &mut ColumnUsedMask,
    ) {
        let mut coverage_counts = vec![0usize; self.column_use_counts.len()];
        let mut any_covered = false;
        for usage in &self.expression_index_usages {
            // If the index stores the expression (e.g. idx on lower(name)), all
            // columns needed *solely* for that expression can be treated as
            // covered by the index key. Example:
            //   CREATE INDEX idx ON t(lower(name));
            //   SELECT lower(name) FROM t;
            // Column `name` is not otherwise needed, so we can rely on the
            // expression value from the index and drop the table cursor.
            //
            // A WHERE term that is the whole partial index WHERE expression
            // is consumed when the index is used (see
            // `partial_index_predicate_terms`), so it reads no columns. The
            // expression is still evaluated anywhere else, such as inside
            // `(c > 0) = 1`.
            let index_name = index.name.as_str();
            let matches_where_clause = usage.only_proves_partial_index
                && usage
                    .where_clause_indexes
                    .iter()
                    .any(|name| name == index_name);
            if matches_where_clause || usage.key_indexes.iter().any(|name| name == index_name) {
                any_covered = true;
                for col_idx in usage.columns_mask.iter() {
                    if col_idx >= coverage_counts.len() {
                        coverage_counts.resize(col_idx + 1, 0);
                    }
                    coverage_counts[col_idx] += 1;
                }
            }
        }
        if !any_covered {
            return;
        }
        for (col_idx, &covered) in coverage_counts.iter().enumerate() {
            if covered == 0 {
                continue;
            }
            // Only drop the requirement if *all* references to this column are
            // satisfied by expression-index values. If the column is also
            // selected or filtered directly, the table data is still needed.
            if self.column_use_counts.get(col_idx).copied().unwrap_or(0) == covered {
                required_columns.clear(col_idx);
            }
        }
    }

    /// Open the necessary cursors for this table reference.
    /// Generally a table cursor is always opened unless a SELECT query can use a covering index.
    /// An index cursor is opened if an index is used in any way for reading data from the table.
    pub(super) fn open_cursors(
        &self,
        program: &mut ProgramBuilder,
        mode: OperationMode,
        resolver: &Resolver,
    ) -> Result<(Option<CursorID>, Option<CursorID>)> {
        let index = self.op.index();
        match &self.table {
            Table::BTree(btree) => {
                let use_covering_index = self.utilizes_covering_index();
                let index_is_ephemeral = index.is_some_and(|index| index.ephemeral);
                let table_not_required = matches!(mode, OperationMode::SELECT)
                    && use_covering_index
                    && !index_is_ephemeral
                    && !self.requires_table_cursor_for_unmatched_rows();
                let table_cursor_id = if table_not_required {
                    None
                } else if let OperationMode::UPDATE(UpdateRowSource::PrebuiltEphemeralTable {
                    target_table,
                    ..
                }) = &mode
                {
                    // The cursor for the ephemeral table was already allocated earlier. Let's allocate one for the target table,
                    // in case it wasn't already allocated when populating the ephemeral table.
                    Some(program.alloc_cursor_id_keyed_if_not_exists(
                        CursorKey::table(target_table.internal_id),
                        match &target_table.table {
                            Table::BTree(btree) => CursorType::BTreeTable(btree.clone()),
                            Table::Virtual(virtual_table) => {
                                CursorType::VirtualTable(virtual_table.clone())
                            }
                            _ => unreachable!("target table must be a btree or virtual table"),
                        },
                    ))
                } else {
                    // Check if this is a materialized view. Must look up the
                    // schema of the table's own database: a table in an
                    // attached database can share a name with a materialized
                    // view in a different database.
                    let cursor_type = match resolver.with_schema(self.namespace.database_id, |s| {
                        s.get_materialized_view(self.namespace.id, btree.name.as_str())
                    }) {
                        Some(view_mutex) => CursorType::MaterializedView(btree.clone(), view_mutex),
                        None => CursorType::BTreeTable(btree.clone()),
                    };
                    Some(program.alloc_cursor_id_keyed_if_not_exists(
                        CursorKey::table(self.internal_id),
                        cursor_type,
                    ))
                };

                let index_cursor_id = index
                    .map(|index| {
                        program.alloc_cursor_index_if_not_exists(
                            CursorKey::index(self.internal_id, index.clone()),
                            index,
                        )
                    })
                    .transpose()?;
                Ok((table_cursor_id, index_cursor_id))
            }
            Table::Virtual(virtual_table) => {
                let table_cursor_id = Some(program.alloc_cursor_id_keyed_if_not_exists(
                    CursorKey::table(self.internal_id),
                    CursorType::VirtualTable(virtual_table.clone()),
                ));
                let index_cursor_id = None;
                Ok((table_cursor_id, index_cursor_id))
            }
            Table::FromClauseSubquery(..) => {
                let index_cursor_id = index
                    .map(|index| {
                        program.alloc_cursor_index_if_not_exists(
                            CursorKey::index(self.internal_id, index.clone()),
                            index,
                        )
                    })
                    .transpose()?;
                Ok((None, index_cursor_id))
            }
            Table::RecursiveCteInput(input) => {
                let cursor_id = program.alloc_cursor_id_keyed_if_not_exists(
                    CursorKey::table(self.internal_id),
                    CursorType::Pseudo(PseudoCursorType::new_with_columns(&input.columns)),
                );
                Ok((Some(cursor_id), None))
            }
        }
    }

    /// Resolve the already opened cursors for this table reference.
    pub(super) fn resolve_cursors(
        &self,
        program: &mut ProgramBuilder,
        mode: OperationMode,
    ) -> Result<(Option<CursorID>, Option<CursorID>)> {
        let index = self.op.index();
        let table_cursor_id = if let Table::FromClauseSubquery(from_clause_subquery) = &self.table {
            from_clause_subquery.materialized_cursor_id
        } else if let OperationMode::UPDATE(UpdateRowSource::PrebuiltEphemeralTable {
            target_table,
            ..
        }) = &mode
        {
            program.resolve_cursor_id_safe(&CursorKey::table(target_table.internal_id))
        } else {
            program.resolve_cursor_id_safe(&CursorKey::table(self.internal_id))
        };
        let index_cursor_id = index.map(|index| {
            program.resolve_cursor_id(&CursorKey::index(self.internal_id, index.clone()))
        });
        Ok((table_cursor_id, index_cursor_id))
    }

    /// Returns true if a given index is a covering index for this [TableReference].
    pub(super) fn index_is_covering(&self, index: &Index) -> bool {
        let Table::BTree(btree) = &self.table else {
            return false;
        };
        if index.index_method.is_some() {
            return false;
        }
        if self.col_used_mask.is_empty() {
            // With no referenced columns, a complete index can provide the row-producing
            // scan without opening the table. Partial-index completeness depends on the
            // query predicate, so keep this path conservative.
            return index.where_clause.is_none();
        }

        if self.expression_index_usages.is_empty() {
            Self::index_covers_columns(index, btree, &self.col_used_mask)
        } else {
            let mut required_columns = self.col_used_mask.clone();
            self.apply_expression_index_coverage(index, &mut required_columns);
            if required_columns.is_empty() {
                return true;
            }
            Self::index_covers_columns(index, btree, &required_columns)
        }
    }

    pub(super) fn index_covers_columns_except(
        &self,
        index: &Index,
        ignored: impl Iterator<Item = usize> + Clone,
    ) -> bool {
        let Table::BTree(btree) = &self.table else {
            return false;
        };
        let rowid_alias_pos = if btree.has_rowid {
            btree.get_rowid_alias_column().map(|(pos, _)| pos)
        } else {
            None
        };
        self.col_used_mask.iter().all(|column| {
            let uses = self.column_use_counts.get(column).copied().unwrap_or(0);
            let ignored_uses = ignored.clone().filter(|ignored| *ignored == column).count();
            rowid_alias_pos == Some(column)
                || uses <= ignored_uses
                || Self::index_provides_column(index, btree, column)
        })
    }

    fn index_provides_column(index: &Index, btree: &BTreeTable, column: usize) -> bool {
        index.column_table_pos_to_index_pos(column).is_some()
            && !btree.columns()[column].is_virtual_generated()
    }

    fn index_covers_columns(
        index: &Index,
        btree: &BTreeTable,
        required_columns: &ColumnUsedMask,
    ) -> bool {
        // If a table has a rowid, the index is guaranteed to contain it as well.
        let rowid_alias_pos = if btree.has_rowid {
            btree.get_rowid_alias_column().map(|(pos, _)| pos)
        } else {
            None
        };

        if let Some(pos) = rowid_alias_pos {
            if required_columns.is_only(pos) {
                // If the index would be ONLY used for the rowid, don't bother.
                // Example: SELECT id FROM t where id is a rowid alias - just scan the table.
                return false;
            }
        }

        // Check that every required column is covered by the index
        for required_col in required_columns.iter() {
            if rowid_alias_pos == Some(required_col) {
                // rowid is always implicitly covered by the index
                continue;
            }
            if !Self::index_provides_column(index, btree, required_col) {
                return false;
            }
        }
        true
    }

    /// Returns true if the index selected for use with this [TableReference] is a covering index,
    /// meaning that it contains all the columns that are referenced in the query.
    pub(super) fn utilizes_covering_index(&self) -> bool {
        if self.requires_table_cursor_for_unmatched_rows() {
            return false;
        }
        let Some(index) = self.op.index() else {
            return false;
        };
        self.index_is_covering(index.as_ref())
    }

    pub(super) fn selected_index_stores_used_columns(&self) -> bool {
        let (Some(index), Table::BTree(btree)) = (self.op.index(), &self.table) else {
            return false;
        };
        if index.index_method.is_some() {
            return false;
        }
        if self.col_used_mask.is_empty() {
            return index.where_clause.is_none();
        }
        Self::index_covers_columns(index.as_ref(), btree, &self.col_used_mask)
    }

    /// Whether unmatched-row output requires the table cursor.
    ///
    /// RIGHT and FULL JOIN use the table rowid to record matches.
    /// The unmatched-row pass scans the table after the index loop ends, so index-only reads are unsafe.
    pub(super) fn requires_table_cursor_for_unmatched_rows(&self) -> bool {
        self.join_info
            .as_ref()
            .is_some_and(JoinInfo::keeps_right_rows)
    }

    pub(super) fn column_is_used(&self, index: usize) -> bool {
        self.col_used_mask.get(index)
    }
}

/// A definition of a rowid/index search.
///
/// [SeekKey] is the condition that is used to seek to a specific row in a table/index.
/// [SeekKey] also used to represent range scan termination condition.
#[derive(Debug, Clone)]
pub struct SeekDef {
    /// Common prefix of the key which is shared between start/end fields
    /// For example, given:
    /// - CREATE INDEX i ON t (x, y desc)
    /// - SELECT * FROM t WHERE x = 1 AND y >= 30
    ///
    /// Then, prefix=[(eq=1, ASC)], start=Some((ge, Expr(30))), end=Some((gt, Sentinel))
    pub(super) prefix: Vec<SeekRangeConstraint>,
    /// The condition to use when seeking. See [SeekKey] for more details.
    pub start: SeekKey,
    /// The condition to use when terminating the scan that follows the seek. See [SeekKey] for more details.
    pub end: SeekKey,
    /// The direction of the scan that follows the seek.
    pub(super) iter_dir: IterationDirection,
}

pub(crate) struct SeekDefKeyIterator<'a, T> {
    seek_def: &'a SeekDef,
    seek_key: &'a SeekKey,
    pos: usize,
    _t: PhantomData<T>,
}

impl<'a> Iterator for SeekDefKeyIterator<'a, SeekKeyComponent<&'a ast::Expr>> {
    type Item = SeekKeyComponent<&'a ast::Expr>;

    fn next(&mut self) -> Option<Self::Item> {
        let result = if self.pos < self.seek_def.prefix.len() {
            Some(SeekKeyComponent::Expr(
                &self.seek_def.prefix[self.pos].eq.as_ref().unwrap().1,
            ))
        } else if self.pos == self.seek_def.prefix.len() {
            match &self.seek_key.last_component {
                SeekKeyComponent::Expr(expr) => Some(SeekKeyComponent::Expr(expr)),
                SeekKeyComponent::Null => Some(SeekKeyComponent::Null),
                SeekKeyComponent::None => None,
            }
        } else {
            None
        };
        self.pos += 1;
        result
    }
}

impl<'a> Iterator for SeekDefKeyIterator<'a, Affinity> {
    type Item = Affinity;

    fn next(&mut self) -> Option<Self::Item> {
        let result = if self.pos < self.seek_def.prefix.len() {
            Some(self.seek_def.prefix[self.pos].eq.as_ref().unwrap().2)
        } else if self.pos == self.seek_def.prefix.len() {
            match &self.seek_key.last_component {
                SeekKeyComponent::Expr(..) => Some(self.seek_key.affinity),
                // NULL sentinel does not require conversion; use NONE affinity so width matches.
                SeekKeyComponent::Null => Some(Affinity::Blob),
                SeekKeyComponent::None => None,
            }
        } else {
            None
        };
        self.pos += 1;
        result
    }
}

impl SeekDef {
    /// returns amount of values in the given seek key
    /// - so, for SELECT * FROM t WHERE x = 10 AND y = 20 AND y >= 30 there will be 3 values (10, 20, 30)
    pub fn size(&self, key: &SeekKey) -> usize {
        self.prefix.len()
            + match key.last_component {
                SeekKeyComponent::Expr(_) => 1,
                SeekKeyComponent::Null => 1,
                SeekKeyComponent::None => 0,
            }
    }
    /// iterate over value expressions in the given seek key
    pub fn iter<'a>(
        &'a self,
        key: &'a SeekKey,
    ) -> SeekDefKeyIterator<'a, SeekKeyComponent<&'a ast::Expr>> {
        SeekDefKeyIterator {
            seek_def: self,
            seek_key: key,
            pos: 0,
            _t: PhantomData,
        }
    }

    /// iterate over affinity in the given seek key
    pub(super) fn iter_affinity<'a>(
        &'a self,
        key: &'a SeekKey,
    ) -> SeekDefKeyIterator<'a, Affinity> {
        SeekDefKeyIterator {
            seek_def: self,
            seek_key: key,
            pos: 0,
            _t: PhantomData,
        }
    }

    /// Whether the key component at `pos` is an IN column: the search reads
    /// the IN values in a loop and seeks once for each value.
    pub(super) fn is_in_key_component(&self, pos: usize) -> bool {
        self.prefix
            .get(pos)
            .is_some_and(|component| component.in_values.is_some())
    }

    /// The position and the values of the IN column of the key, if the key
    /// has one.
    pub(super) fn in_key_component(&self) -> Option<(usize, &InSeekSource)> {
        self.prefix
            .iter()
            .enumerate()
            .find_map(|(pos, component)| Some((pos, component.in_values.as_ref()?)))
    }

    /// Whether the key component at `pos` came from a NULL-matching equality
    /// (`x IS <expr>`) rather than `x = <expr>`.
    ///
    /// A NULL key value means different things for the two: `NULL = NULL` is not
    /// true, so an `=` seek can skip the loop entirely once its key turns out to
    /// be NULL, while an `IS` seek must seek with the NULL key because index keys
    /// compare NULLs as equal. Only equality prefix components can be
    /// NULL-matching; range bounds never are.
    ///
    /// `x IS 5` does not count: a literal 5 is never NULL, so the component
    /// behaves exactly like `x = 5`.
    pub(super) fn is_null_matching_key_component(&self, pos: usize) -> bool {
        self.prefix.get(pos).is_some_and(|component| {
            component
                .eq
                .as_ref()
                .is_some_and(|(op, expr, _)| *op == ast::Operator::Is && !is_non_null_literal(expr))
        })
    }
}

/// True only for literal values that are never NULL: numbers, strings, blobs,
/// TRUE and FALSE. Columns and parameters do not count — their runtime value
/// can be NULL. A column does not count even when declared NOT NULL, because
/// an outer join can still null-extend it.
pub(super) fn is_non_null_literal(expr: &ast::Expr) -> bool {
    matches!(
        expr,
        ast::Expr::Literal(
            ast::Literal::Numeric(_)
                | ast::Literal::String(_)
                | ast::Literal::Blob(_)
                | ast::Literal::True
                | ast::Literal::False
        )
    )
}

/// Build the affinity string for a synthesized ephemeral seek index.
///
/// The seek key only constrains the leading key prefix, but the backing record
/// stored in the ephemeral index still includes the remaining payload columns
/// (and possibly a synthetic rowid). Pad those trailing slots with NONE affinity
/// so MakeRecord sees the same layout the index insert path produced.
pub(super) fn synthesized_seek_affinity_str(
    index: &Index,
    seek_def: &SeekDef,
) -> Option<Arc<String>> {
    let num_key_cols = seek_def.size(&seek_def.start);
    let total_cols = index.columns.len() + if index.has_rowid { 1 } else { 0 };
    let mut aff: String = seek_def
        .iter_affinity(&seek_def.start)
        .map(|a| a.aff_mask())
        .collect();
    for _ in num_key_cols..total_cols {
        aff.push(affinity::SQLITE_AFF_BLOB);
    }
    aff.chars()
        .any(|c| c != affinity::SQLITE_AFF_BLOB)
        .then(|| Arc::new(aff))
}

/// [SeekKeyComponent] represents the optional trailing component of a seek key.
/// Besides user-provided expressions, planner logic may inject a synthetic NULL sentinel
/// to encode SQLite-compatible boundary behavior on composite indexes.
/// This enum accepts generic argument E so we can use both
/// SeekKeyComponent<ast::Expr> and SeekKeyComponent<&ast::Expr>.
#[derive(Debug, Clone)]
pub(crate) enum SeekKeyComponent<E> {
    Expr(E),
    Null,
    None,
}

/// A condition to use when seeking.
#[derive(Debug, Clone)]
pub struct SeekKey {
    /// Complete key must be constructed from common [SeekDef::prefix] and optional last_component
    pub(super) last_component: SeekKeyComponent<ast::Expr>,

    /// The comparison operator to use when seeking.
    pub op: SeekOp,

    /// Affinity of the comparison
    pub(super) affinity: Affinity,
}

/// Represents the type of table scan performed during query execution.
#[derive(Clone, Debug)]
pub(crate) enum Scan {
    /// A scan of a B-tree–backed table, optionally using an index, and with an iteration direction.
    BTreeTable {
        /// The iter_dir is used to indicate the direction of the iterator.
        iter_dir: IterationDirection,
        /// The index that we are using to scan the table, if any.
        index: Option<Arc<Index>>,
    },
    /// A scan of a virtual table, delegated to the table’s `filter` and related methods.
    VirtualTable {
        /// Index identifier returned by the table's `best_index` method.
        idx_num: i32,
        /// Optional index name returned by the table’s `best_index` method.
        idx_str: Option<String>,
        /// Constraining expressions to be passed to the table’s `filter` method.
        /// The order of expressions matches the argument order expected by the virtual table.
        constraints: Vec<Expr>,
    },
    /// A scan of a subquery in the `FROM` clause.
    Subquery {
        /// Coroutine-backed scans run forwards. Materialized subqueries may
        /// also be scanned backwards when the planner relies on intrinsic
        /// subquery order for an extremum fast path.
        iter_dir: IterationDirection,
    },
    /// The one-row input consumed by the recursive part of a recursive CTE.
    RecursiveCteInput,
}

/// An enum that represents a search operation that can be used to search for a row in a table using an index
/// (i.e. a primary key or a secondary index)
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub(crate) enum Search {
    /// A rowid equality point lookup. This is a special case that uses the SeekRowid bytecode instruction and does not loop.
    RowidEq { cmp_expr: ast::Expr },
    /// A search on a table btree (via `rowid`) or a secondary index search. Uses bytecode instructions like SeekGE, SeekGT etc.
    Seek {
        index: Option<Arc<Index>>,
        /// Boxed, because a seek definition is large and most tables are
        /// scanned or found by rowid. Inline, it made the operation of each
        /// table of a plan more than twice as large.
        seek_def: Box<SeekDef>,
    },
    /// An IN-driven index seek. Iterates an ephemeral B-tree of IN values and
    /// for each value seeks into the real index (or table, if seek by rowid).
    InSeek {
        index: Option<Arc<Index>>,
        source: InSeekSource,
    },
}

/// Where IN-seek values come from.
#[derive(Clone, Debug)]
pub(crate) enum InSeekSource {
    /// Literal values to materialize into a new ephemeral index at open_loop time.
    LiteralList {
        values: Vec<ast::Expr>,
        affinity: Affinity,
    },
    /// Subquery already materialized by emit_non_from_clause_subquery;
    /// open_loop reuses the existing ephemeral cursor.
    Subquery { cursor_id: CursorID },
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub struct IndexMethodQuery {
    /// index method to use
    pub index: Arc<Index>,
    /// idx of the pattern from [crate::index_method::IndexMethodAttachment::definition] which planner chose to use for the access
    pub(super) pattern_idx: usize,
    /// captured arguments for the pattern chosen by the planner
    pub(super) arguments: Vec<Expr>,
    /// mapping from index of [ast::Expr::Column] to the column index of IndexMethod response
    pub(super) covered_columns: HashMap<usize, usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Aggregate {
    pub(super) order_cursor: Option<usize>,
    pub(crate) func: AggFunc,
    pub args: Vec<ast::Expr>,
    pub(crate) original_expr: ast::Expr,
    pub(crate) distinctness: Distinctness,
    /// The FILTER clause. Few aggregates have one, so the expression is
    /// boxed: inline, it makes each aggregate 120 bytes larger.
    pub(crate) filter_expr: Option<Box<ast::Expr>>,
    /// For `percentile_cont`/`percentile_disc`: register holding the fraction
    /// after it has been evaluated and range-checked once per invocation,
    /// before the aggregate row loop. Populated by `InitLoop::emit`.
    pub(crate) fraction_reg: Option<usize>,
}

impl Aggregate {
    pub fn new(
        func: AggFunc,
        args: &[Box<Expr>],
        expr: &Expr,
        distinctness: Distinctness,
        filter_expr: Option<Box<ast::Expr>>,
    ) -> Self {
        Aggregate {
            order_cursor: None,
            func,
            args: args.iter().map(|arg| *arg.clone()).collect(),
            original_expr: expr.clone(),
            distinctness,
            filter_expr,
            fraction_reg: None,
        }
    }

    pub(crate) fn order_by(&self) -> &[ast::SortedColumn] {
        if matches!(self.func, AggFunc::Min | AggFunc::Max) {
            return &[];
        }
        match &self.original_expr {
            ast::Expr::FunctionCall {
                order_by,
                name: _name,
                distinctness: _distinctness,
                args: _args,
                within_group: _within_group,
                filter_over: _filter_over,
                schema_expr: _schema_expr,
            } => order_by,
            ast::Expr::Typed(typed) => {
                let ast::Typed::Aggregate { order_by, .. } = &**typed else {
                    unreachable!("the typed node of an aggregate call is Typed::Aggregate");
                };
                order_by
            }
            _ => &[],
        }
    }

    /// The direct arguments of a typed call with WITHIN GROUP, or None for other calls.
    /// `args` then holds the sorted arguments.
    /// Example: `0.5` in `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)`, and `args` is `x`.
    pub(super) fn direct_arguments(&self) -> Option<&[ast::Expr]> {
        let ast::Expr::Typed(typed) = &self.original_expr else {
            return None;
        };
        match &**typed {
            ast::Typed::Aggregate {
                within_group: true,
                args,
                ..
            } => Some(args),
            _ => None,
        }
    }

    pub(super) fn distinct_uses_order_key(&self) -> bool {
        self.is_distinct()
            && self.args.len() == 1
            && self.order_by().len() == 1
            && exprs_are_equivalent(&self.args[0], &self.order_by()[0].expr)
    }

    /// All expressions that the aggregate computes: those of each row, and the direct arguments.
    pub(super) fn computed_exprs(&self) -> impl Iterator<Item = &ast::Expr> {
        self.input_exprs()
            .chain(self.direct_arguments().unwrap_or_default())
    }

    /// The expressions that the aggregate computes for each row.
    pub(super) fn input_exprs(&self) -> impl Iterator<Item = &ast::Expr> {
        self.args
            .iter()
            .chain(self.filter_expr.as_deref())
            .chain(self.order_by().iter().map(|term| term.expr.as_ref()))
    }

    pub(super) fn is_distinct(&self) -> bool {
        self.distinctness.is_distinct()
    }
}

/// Represents the window definition and all window functions associated with a single SELECT.
///
/// All functions in a single `Window` share the same partition/order/frame. When
/// a user OVER clause is referenced by functions with different coerced frames
/// (e.g. `row_number() OVER w` coerces to `ROWS UNBOUNDED..CURRENT` while
/// `rank() OVER w` coerces to `RANGE UNBOUNDED..CURRENT`), the planner splits
/// them into separate `Window` instances with identical partition/order but
/// distinct frames. The existing nested-subquery rewrite in
/// `prepare_window_subquery` then produces one ephemeral-table pass per
/// `Window` — matching SQLite's behaviour where mixed-frame queries compile to
/// nested coroutine layers.
#[derive(Debug, Clone)]
pub struct Window {
    /// The window name, either provided in the original statement or synthetically generated by
    /// the planner. This is optional because it can be assigned at different stages of query
    /// processing, but it should eventually always be set.
    pub name: Option<String>,
    /// Expressions from the PARTITION BY clause.
    pub(super) partition_by: Vec<Expr>,
    /// The number of unique expressions in the PARTITION BY clause. This determines how many of
    /// the leftmost columns in the subquery output make up the partition key.
    pub(super) deduplicated_partition_by_len: Option<usize>,
    /// Expressions from the ORDER BY clause.
    pub(super) order_by: Vec<(Expr, SortOrder, Option<ast::NullsOrder>)>,
    /// The single coerced frame shared by every function in this window.
    /// Mirrors SQLite's assert at `window.c:1679` ("All OVER clauses in the
    /// same window function aggregate step must be the same"). Functions
    /// whose coerced frames disagree are split into separate `Window`
    /// instances by the planner.
    pub frame: Frame,
    /// All window functions associated with this window.
    pub functions: Vec<WindowFunction>,
}

impl Window {
    const DEFAULT_SORT_ORDER: SortOrder = SortOrder::Asc;

    /// The expressions of the window definition: its keys and its frame offsets. The arguments of
    /// its functions are not here.
    pub(super) fn exprs(&self) -> impl Iterator<Item = &Expr> {
        let Window {
            partition_by,
            order_by,
            frame,
            name: _,
            deduplicated_partition_by_len: _,
            functions: _,
        } = self;
        partition_by
            .iter()
            .chain(order_by.iter().map(|(expr, _, _)| expr))
            .chain(frame.offsets())
    }

    /// Build a `Window` from an inline `OVER (...)` AST node
    pub(super) fn new_unnamed(ast: &ast::Window, frame: Frame) -> Result<Self> {
        Ok(Window {
            name: None,
            partition_by: ast.partition_by.iter().map(|arg| *arg.clone()).collect(),
            deduplicated_partition_by_len: None,
            order_by: ast
                .order_by
                .iter()
                .map(|col| {
                    (
                        *col.expr.clone(),
                        col.order.unwrap_or(Self::DEFAULT_SORT_ORDER),
                        col.nulls,
                    )
                })
                .collect(),
            frame,
            functions: vec![],
        })
    }

    /// Build a `Window` from a previously-bound named definition plus a
    /// resolved frame.
    pub(super) fn from_named_bound(name: String, bound: NamedWindowBound, frame: Frame) -> Self {
        Window {
            name: Some(name),
            partition_by: bound.partition_by,
            deduplicated_partition_by_len: None,
            order_by: bound.order_by,
            frame,
            functions: vec![],
        }
    }

    /// Whether this window can host a function with the given coerced frame.
    /// Two windows are equivalent (and can be merged) when the user OVER
    /// clause matches AND the coerced frames agree — see SQLite's invariant
    /// at `window.c:1679`.
    pub(super) fn is_equivalent(&self, ast: &ast::Window, frame: &Frame) -> bool {
        // The effective frames must agree exactly (mode, bounds including
        // offset expressions, EXCLUDE). Two occurrences of the same OVER
        // clause then share one Window; a window that is NOT merged here
        // spawns its own subquery layer, and only the layer that owns a
        // function's rewrite pass populates `WindowFunction::rewritten` —
        // a duplicate layer would emit against un-rewritten expressions.
        self.has_definition(
            frame,
            ast.partition_by.iter().map(AsRef::as_ref),
            ast.order_by.iter().map(|column| {
                (
                    column.expr.as_ref(),
                    column.order.unwrap_or(Self::DEFAULT_SORT_ORDER),
                    column.nulls,
                )
            }),
        )
    }

    /// Whether `other` has the same PARTITION BY, ORDER BY and frame, as
    /// SQLite's sqlite3WindowCompare. A named window and an inline window can
    /// have the same definition.
    pub(super) fn has_same_definition(&self, other: &Window) -> bool {
        self.has_definition(
            &other.frame,
            other.partition_by.iter(),
            other
                .order_by
                .iter()
                .map(|(expr, order, nulls)| (expr, *order, *nulls)),
        )
    }

    /// Whether this window has the given frame, PARTITION BY and ORDER BY.
    fn has_definition<'a>(
        &self,
        frame: &Frame,
        partition_by: impl ExactSizeIterator<Item = &'a Expr>,
        order_by: impl ExactSizeIterator<Item = (&'a Expr, SortOrder, Option<ast::NullsOrder>)>,
    ) -> bool {
        &self.frame == frame
            && self.partition_by.len() == partition_by.len()
            && self
                .partition_by
                .iter()
                .zip(partition_by)
                .all(|(a, b)| exprs_are_equivalent(a, b))
            && self.order_by.len() == order_by.len()
            && self.order_by.iter().zip(order_by).all(
                |((expr_a, order_a, nulls_a), (expr_b, order_b, nulls_b))| {
                    exprs_are_equivalent(expr_a, expr_b)
                        && *order_a == order_b
                        && *nulls_a == nulls_b
                },
            )
    }
}

/// Convert a parsed `FRAME` clause into the planner's `Frame`.
/// Returns `Ok(None)` when the user wrote no FRAME clause, `Ok(Some(frame))`
/// for an accepted clause, `Err` for shapes SQLite rejects.
/// Validation rules ported from `sqlite3WindowCreate` (`window.c:1179-1250`)
/// and the parser-level guard at `window.c:680-684`.
pub(super) fn validate_frame_clause(
    clause: &Option<FrameClause>,
    order_by_len: usize,
) -> Result<Option<Frame>> {
    let Some(clause) = clause else {
        return Ok(None);
    };
    let FrameClause {
        mode,
        start,
        end,
        exclude,
    } = clause;

    let start_bound = start.clone();
    // No END clause means CURRENT ROW per SQL standard.
    let end_bound = end.clone().unwrap_or(FrameBound::CurrentRow);

    // Combinations that can never describe a real frame (start past
    // the end, etc.). SQLite rejects the same set at
    // `window.c:1217-1221`.
    let illegal = matches!(
        (&start_bound, &end_bound),
        (FrameBound::UnboundedFollowing, _)
            | (_, FrameBound::UnboundedPreceding)
            | (FrameBound::CurrentRow, FrameBound::Preceding(_))
            | (FrameBound::Following(_), FrameBound::Preceding(_))
            | (FrameBound::Following(_), FrameBound::CurrentRow)
    );
    if illegal {
        crate::bail_parse_error!("unsupported frame specification");
    }

    // RANGE with an N PRECEDING/FOLLOWING bound does arithmetic on the
    // ORDER BY value, so it needs exactly one ORDER BY column. SQLite
    // enforces the same rule at `window.c:680-684`.
    if *mode == FrameMode::Range
        && (matches!(
            &start_bound,
            FrameBound::Preceding(_) | FrameBound::Following(_)
        ) || matches!(
            &end_bound,
            FrameBound::Preceding(_) | FrameBound::Following(_)
        ))
        && order_by_len != 1
    {
        crate::bail_parse_error!(
            "RANGE with offset PRECEDING/FOLLOWING requires one ORDER BY expression"
        );
    }

    Ok(Some(Frame {
        mode: *mode,
        start: start_bound,
        end: end_bound,
        exclude: exclude.clone(),
        ignored: None,
    }))
}

/// A named WINDOW clause definition, captured before any function references
/// it. The effective frame belongs to the resolved `Window` instance the
/// planner spawns when a function attaches. Whether the user wrote a frame is
/// retained because SQLite forbids chaining from a framed base window.
///
/// `bound` holds the already-bound `partition_by` / `order_by`. The
/// first `resolve_window` that needs them *takes* them by moving;
/// subsequent attachments under a different coerced frame deep-clone
/// from a sister resolved `Window`. This keeps the common case
/// (1 function per name, or N functions all sharing one frame) at
/// zero extra clones vs. the old "mutated stub" model.
#[derive(Debug, Clone)]
pub struct NamedWindowDef {
    pub name: String,
    /// User-written FRAME clause preserved so a function attaching by
    /// `Over::Name` can compute its effective frame from it.
    pub(super) user_frame_clause: Option<FrameClause>,
    /// The bound PARTITION BY / ORDER BY expressions. The first function
    /// to attach takes them (leaving `None`); any later function under a
    /// different coerced frame copies them back from a resolved `Window`.
    /// They live here, rather than inside the frame, so taking them
    /// doesn't disturb `user_frame_clause`.
    pub(super) bound: Option<NamedWindowBound>,
    /// The names in `bound` are bound. The first window function call that
    /// uses the window binds them (see `bind_named_window`).
    pub(super) names_bound: bool,
}

#[derive(Debug, Clone)]
pub(super) struct NamedWindowBound {
    pub(super) partition_by: Vec<Expr>,
    pub(super) order_by: Vec<(Expr, SortOrder, Option<ast::NullsOrder>)>,
}

/// A window function's effective frame. The bounds are interpreted per `mode`:
/// `Rows` counts physical rows, `Range` and `Groups` work over peer groups of
/// the window's ORDER BY values.
///
/// Example: `<mode: RANGE> <start: UNBOUNDED PRECEDING> TO <end: CURRENT ROW>`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub(crate) mode: ast::FrameMode,
    pub start: FrameBound,
    pub end: FrameBound,
    /// The EXCLUDE clause the user wrote, or `None` if they wrote none.
    ///
    /// `Some(NoOthers)` (an explicit `EXCLUDE NO OTHERS`) excludes
    /// nothing, so it returns the same rows as `None`. We keep the two
    /// apart anyway: like SQLite, any EXCLUDE clause — even NO OTHERS —
    /// switches the window to the slower path that recomputes each
    /// function over the whole frame per output row. Only `None` gets the
    /// fast streaming path. A dialect's window also has `NoOthers` when its
    /// frame start moves, and then we add and take out rows
    /// (`emit_moving_frame`).
    pub(crate) exclude: Option<ast::FrameExclude>,
    /// The frame that the user wrote, when the function ignores it but a bad offset in it is an
    /// error: `lag(a) OVER (ORDER BY a ROWS -1 PRECEDING)` fails. The bounds above are then the
    /// ones we picked ourselves.
    pub(crate) ignored: Option<Box<Frame>>,
}

impl Frame {
    /// The frame whose offsets we must compute and check.
    pub(super) fn with_checked_offsets(&self) -> &Frame {
        self.ignored.as_deref().unwrap_or(self)
    }

    /// Every offset that we compute, also when the function ignores the frame.
    pub(super) fn offsets(&self) -> impl Iterator<Item = &ast::Expr> {
        let frame = self.with_checked_offsets();
        [&frame.start, &frame.end]
            .into_iter()
            .filter_map(FrameBound::offset)
    }

    /// Same as [Self::offsets], but you can change them.
    pub(super) fn offsets_mut(&mut self) -> impl Iterator<Item = &mut ast::Expr> {
        let Frame {
            start,
            end,
            ignored,
            ..
        } = self;
        let (start, end) = match ignored.as_deref_mut() {
            Some(frame) => (&mut frame.start, &mut frame.end),
            None => (start, end),
        };
        [start, end].into_iter().filter_map(FrameBound::offset_mut)
    }

    pub(crate) fn bound(&self, position: crate::dialect::FrameBoundPosition) -> &FrameBound {
        match position {
            crate::dialect::FrameBoundPosition::Start => &self.start,
            crate::dialect::FrameBoundPosition::End => &self.end,
        }
    }
}

impl Default for Frame {
    fn default() -> Self {
        Self {
            mode: ast::FrameMode::Range,
            start: FrameBound::UnboundedPreceding,
            end: FrameBound::CurrentRow,
            exclude: None,
            ignored: None,
        }
    }
}

/// One window function call belonging to a `Window`.
///
/// Window queries are planned by wrapping the original FROM/WHERE in a
/// subquery, pushing each window function's arguments and FILTER predicate
/// into that subquery as new output columns, and rewriting the call to read
/// those columns instead of the original tables. See `plan_windows` in
/// `translate/window.rs` for the full rewrite, including worked examples.
/// "Source subquery" below refers to that wrapper subquery.
#[derive(Debug, Clone)]
pub(crate) struct WindowFunction {
    /// The resolved function. Aggregate window functions and specialized window
    /// functions such as ROW_NUMBER() are supported.
    pub(super) func: AccumulatorFunc,
    /// The expression from which the function was resolved. Used as the lookup
    /// key when matching SQL occurrences back to this entry during rewriting.
    pub(super) original_expr: Expr,
    /// Populated the first time `rewrite_terminal_expr` matches this function.
    /// Later occurrences of the same call reuse this cached rewrite so they
    /// resolve to the same result register.
    pub(super) rewritten: Option<RewrittenWindowCall>,
    /// When the arguments are computed. The dialect decides it.
    pub(super) argument_evaluation: WindowArgumentEvaluation,
}

/// The rewritten form of a window function call, populated once `WindowFunction`
/// has been mapped onto its source subquery.
#[derive(Debug, Clone)]
pub struct RewrittenWindowCall {
    /// `WindowFunction::original_expr` with its arguments, FILTER predicate, and
    /// OVER clause rewritten to reference the source subquery.
    pub expr: Expr,
    /// The FILTER predicate, rewritten to reference the source subquery's
    /// output columns. AggStep evaluates this once per input row and skips
    /// the step when it is false. A copy of the predicate already inside
    /// `expr.filter_over`, lifted to a bare `Expr` so AggStep doesn't have to
    /// pattern-match it back out on every row.
    pub(super) filter_expr: Option<Expr>,
}

impl WindowFunction {
    /// The expression that downstream lookups should match against: the
    /// rewritten form once available, otherwise the original.
    pub(super) fn current_expr(&self) -> &Expr {
        self.rewritten
            .as_ref()
            .map(|r| &r.expr)
            .unwrap_or(&self.original_expr)
    }

    /// Whether the call computes its arguments only for the rows that the function reads.
    pub(super) fn computes_arguments_when_read(&self) -> bool {
        self.argument_evaluation == WindowArgumentEvaluation::WhenRead
    }
}

#[derive(Debug, Clone)]
pub(crate) enum SubqueryState {
    /// The subquery has not been evaluated yet.
    /// The 'plan' field is only optional because it is .take()'d when the the subquery
    /// is translated into bytecode.
    Unevaluated { plan: Option<Box<Plan>> },
    /// The subquery has been evaluated.
    /// The [evaluated_at] field contains the loop index where the subquery was evaluated.
    /// The query plan struct no longer exists because translating the plan currently
    /// requires an ownership transfer. We retain the outer table references so
    /// later masking/evaluation logic can still reason about dependencies.
    Evaluated {
        /// Join-loop position where the subquery was emitted into bytecode.
        evaluated_at: EvalAt,
        /// Outer table ids referenced by the subquery when it was planned.
        /// We keep these so later analysis can still understand dependencies
        /// even after the plan is consumed.
        outer_ref_ids: Vec<TableInternalId>,
        /// Set when the subquery was emitted as a subroutine that a `Gosub`
        /// can run again, for example against the NULL row of an aggregate
        /// query that read no rows.
        subroutine: Option<Subroutine>,
    },
}

#[derive(Debug, Clone)]
/// A subquery that is not part of the `FROM` clause.
/// This is used for subqueries in the WHERE clause, HAVING clause, ORDER BY clause, LIMIT clause, OFFSET clause, etc.
/// Currently only subqueries in the WHERE clause are supported.
pub struct NonFromClauseSubquery {
    pub(super) internal_id: TableInternalId,
    /// An earlier scalar subquery with the same text in the same clause.
    pub(super) same_query: Option<TableInternalId>,
    pub(super) query_type: SubqueryType,
    pub state: SubqueryState,
    pub(crate) correlated: bool,
    pub(super) origin: SubqueryOrigin,
    pub(super) eval_phase: SubqueryEvalPhase,
    /// The nearest enclosing query whose aggregate the subquery reads,
    /// counted in queries out from the query of `origin`, and the name of
    /// that aggregate. A subquery that reads an aggregate of its own query
    /// (depth 0) runs after the aggregate is computed.
    pub(super) reads_aggregate: Option<(usize, String)>,
    /// The subquery calls a volatile function, such as `nextval`, at any depth. Always false in
    /// SQLite mode, where nothing reads it.
    pub(super) calls_volatile: bool,
    /// Run after this table, either because a later loop needs fewer calls or
    /// because this table's hash join loads columns the subquery reads.
    pub(super) preferred_eval_after_table: Option<TableInternalId>,
}

impl NonFromClauseSubquery {
    /// Returns true if the subquery has been evaluated (translated into bytecode).
    pub(super) fn has_been_evaluated(&self) -> bool {
        matches!(self.state, SubqueryState::Evaluated { .. })
    }

    pub(super) fn is_post_write_returning(&self) -> bool {
        self.origin.is_post_write_returning()
            && matches!(self.eval_phase, SubqueryEvalPhase::PostWriteReturning)
    }

    pub(super) fn reads_table(&self, namespace: NamespaceRef, table_name: &str) -> bool {
        match &self.state {
            SubqueryState::Unevaluated { plan: Some(plan) } => {
                Plan::reads_table(plan, namespace, table_name)
            }
            _ => false,
        }
    }

    /// Whether the value of the bound subquery depends on a row of the enclosing query.
    pub(super) fn reads_outer_row(&self) -> bool {
        matches!(&self.state, SubqueryState::Unevaluated { plan: Some(plan) }
            if plan_has_outer_scope_dependency(plan))
    }

    /// Returns the loop index where the subquery should be evaluated in this join order.
    ///
    /// If the subquery references tables from the parent query, it is evaluated at
    /// the right-most loop that makes those tables available. For hash joins, this
    /// may map a build-table reference to the probe loop where its rows are produced.
    /// The optimizer can choose a later loop when that loop needs fewer calls.
    #[turso_macros::spec(ensures: |out| match out {
        Ok(EvalAt::Loop(i)) => *i < join_order.len(),
        _ => true,
    })]
    pub(super) fn get_eval_at(
        &self,
        join_order: &[JoinOrderMember],
        table_references: Option<&TableReferences>,
    ) -> Result<EvalAt> {
        let plan = match &self.state {
            SubqueryState::Unevaluated { plan } => plan.as_ref().unwrap(),
            SubqueryState::Evaluated { evaluated_at, .. } => {
                return Ok(*evaluated_at);
            }
        };
        let required_eval_at = eval_at_for_plan(plan, join_order, table_references)?;
        let preferred_eval_at = self
            .preferred_eval_after_table
            .and_then(|table_id| resolve_outer_ref_loop(table_id, join_order, table_references))
            .map(EvalAt::Loop)
            .unwrap_or(EvalAt::BeforeLoop);
        Ok(required_eval_at.max(preferred_eval_at))
    }

    /// Consumes the plan and returns it, and sets the subquery to the evaluated state.
    ///
    /// This captures any outer references before the plan is moved so later
    /// phases can still reason about dependencies.
    pub(super) fn consume_plan(&mut self, evaluated_at: EvalAt) -> Box<Plan> {
        match &mut self.state {
            SubqueryState::Unevaluated { plan } => {
                let outer_ref_ids = plan
                    .as_ref()
                    .map(|plan| plan.used_outer_query_ref_ids())
                    .unwrap_or_default();
                let plan = plan.take().unwrap();
                self.state = SubqueryState::Evaluated {
                    evaluated_at,
                    outer_ref_ids,
                    subroutine: None,
                };
                plan
            }
            SubqueryState::Evaluated { .. } => {
                panic!("subquery has already been evaluated");
            }
        }
    }

    pub(super) fn set_subroutine(&mut self, new_subroutine: Option<Subroutine>) {
        let SubqueryState::Evaluated { subroutine, .. } = &mut self.state else {
            panic!("subquery must be emitted before its subroutine is recorded");
        };
        *subroutine = new_subroutine;
    }
}

/// Determine the earliest evaluation point for a nested plan by walking all SELECT components.
fn eval_at_for_plan(
    plan: &Plan,
    join_order: &[JoinOrderMember],
    table_references: Option<&TableReferences>,
) -> Result<EvalAt> {
    match plan {
        Plan::Select(select_plan) => {
            eval_at_for_select_plan(select_plan, join_order, table_references)
        }
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            let mut eval_at = EvalAt::BeforeLoop;
            for (select_plan, _) in left.iter() {
                eval_at = eval_at.max(eval_at_for_select_plan(
                    select_plan,
                    join_order,
                    table_references,
                )?);
            }
            eval_at = eval_at.max(eval_at_for_select_plan(
                right_most,
                join_order,
                table_references,
            )?);
            Ok(eval_at)
        }
        Plan::RecursiveCte(recursive_cte) => {
            let initial_query =
                eval_at_for_plan(&recursive_cte.initial_query, join_order, table_references)?;
            let recursive_query =
                eval_at_for_plan(&recursive_cte.recursive_query, join_order, table_references)?;
            Ok(initial_query.max(recursive_query))
        }
        Plan::Delete(_) | Plan::Update(_) => Ok(EvalAt::BeforeLoop),
    }
}

/// Returns true if a plan (including compound SELECTs) references outer-scope tables.
pub(super) fn plan_is_correlated(plan: &Plan) -> bool {
    match plan {
        Plan::Select(select_plan) => select_plan.is_correlated(),
        Plan::CompoundSelect {
            left, right_most, ..
        } => left.iter().any(|(plan, _)| plan.is_correlated()) || right_most.is_correlated(),
        Plan::RecursiveCte(recursive_cte) => {
            plan_is_correlated(&recursive_cte.initial_query)
                || plan_is_correlated(&recursive_cte.recursive_query)
        }
        Plan::Delete(_) | Plan::Update(_) => false,
    }
}

fn select_plan_has_outer_scope_dependency_with_tables(
    plan: &SelectPlan,
    accessible_table_ids: &mut Vec<TableInternalId>,
) -> bool {
    let outer_scope_base_len = accessible_table_ids.len();
    accessible_table_ids.extend(
        plan.table_references
            .joined_tables()
            .iter()
            .map(|table| table.internal_id),
    );

    let has_outer_scope_dependency =
        plan.table_references
            .outer_query_refs()
            .iter()
            .any(|outer_ref| {
                outer_ref.is_used() && !accessible_table_ids.contains(&outer_ref.internal_id)
            })
            || plan
                .non_from_clause_subqueries
                .iter()
                .any(|subquery| match &subquery.state {
                    SubqueryState::Unevaluated {
                        plan: Some(subquery_plan),
                    } => plan_has_outer_scope_dependency_with_tables(
                        subquery_plan,
                        accessible_table_ids,
                    ),
                    SubqueryState::Unevaluated { plan: None } => false,
                    SubqueryState::Evaluated { outer_ref_ids, .. } => outer_ref_ids
                        .iter()
                        .any(|outer_ref_id| !accessible_table_ids.contains(outer_ref_id)),
                })
            || plan
                .table_references
                .joined_tables()
                .iter()
                .any(|table| match &table.table {
                    Table::FromClauseSubquery(subquery) => {
                        plan_has_outer_scope_dependency_with_tables(
                            subquery.plan.as_ref(),
                            accessible_table_ids,
                        )
                    }
                    _ => false,
                });

    accessible_table_ids.truncate(outer_scope_base_len);
    has_outer_scope_dependency
}

fn plan_has_outer_scope_dependency_with_tables(
    plan: &Plan,
    accessible_table_ids: &mut Vec<TableInternalId>,
) -> bool {
    match plan {
        Plan::Select(select_plan) => {
            select_plan_has_outer_scope_dependency_with_tables(select_plan, accessible_table_ids)
        }
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            left.iter().any(|(select_plan, _)| {
                select_plan_has_outer_scope_dependency_with_tables(
                    select_plan,
                    accessible_table_ids,
                )
            }) || select_plan_has_outer_scope_dependency_with_tables(
                right_most,
                accessible_table_ids,
            )
        }
        Plan::RecursiveCte(recursive_cte) => {
            plan_has_outer_scope_dependency_with_tables(
                &recursive_cte.initial_query,
                accessible_table_ids,
            ) || plan_has_outer_scope_dependency_with_tables(
                &recursive_cte.recursive_query,
                accessible_table_ids,
            )
        }
        Plan::Delete(_) | Plan::Update(_) => false,
    }
}

/// Returns true when evaluating this plan depends on table values from an
/// enclosing query scope outside the plan itself.
///
/// This is narrower than [`plan_is_correlated()`]: a plan may contain
/// internally correlated scalar subqueries (for example, a scalar subquery that
/// references another table in the same CTE) without depending on an enclosing
/// query row. Those plans are still safe to materialize once and reuse.
pub(super) fn plan_has_outer_scope_dependency(plan: &Plan) -> bool {
    plan_has_outer_scope_dependency_with_tables(plan, &mut Vec::new())
}

/// Determine when a SELECT plan can be evaluated, including nested non-FROM and FROM-clause subqueries.
fn eval_at_for_select_plan(
    plan: &SelectPlan,
    join_order: &[JoinOrderMember],
    table_references: Option<&TableReferences>,
) -> Result<EvalAt> {
    let mut eval_at = EvalAt::BeforeLoop;
    let used_outer_refs = plan
        .table_references
        .outer_query_refs()
        .iter()
        .filter(|t| t.is_used());

    for outer_ref in used_outer_refs {
        if let Some(loop_idx) =
            resolve_outer_ref_loop(outer_ref.internal_id, join_order, table_references)
        {
            eval_at = eval_at.max(EvalAt::Loop(loop_idx));
        }
    }
    for subquery in plan.non_from_clause_subqueries.iter() {
        match &subquery.state {
            SubqueryState::Unevaluated { .. } => {
                eval_at = eval_at.max(subquery.get_eval_at(join_order, table_references)?);
            }
            // A nested subquery is already emitted when it is inside a pre-materialized CTE.
            // Its `evaluated_at` is a loop of the nested plan, not of `join_order`.
            SubqueryState::Evaluated { outer_ref_ids, .. } => {
                for outer_ref_id in outer_ref_ids {
                    if let Some(loop_idx) =
                        resolve_outer_ref_loop(*outer_ref_id, join_order, table_references)
                    {
                        eval_at = eval_at.max(EvalAt::Loop(loop_idx));
                    }
                }
            }
        }
    }
    for joined_table in plan.table_references.joined_tables().iter() {
        if let Table::FromClauseSubquery(from_clause_subquery) = &joined_table.table {
            eval_at = eval_at.max(eval_at_for_plan(
                from_clause_subquery.plan.as_ref(),
                join_order,
                table_references,
            )?);
        }
    }
    Ok(eval_at)
}

/// Resolves the loop index for an outer-table reference.
///
/// If the table is not present in the join order, we look for a hash join
/// where that table is the build side and map it to the probe loop.
fn resolve_outer_ref_loop(
    table_id: TableInternalId,
    join_order: &[JoinOrderMember],
    table_references: Option<&TableReferences>,
) -> Option<usize> {
    if let Some(loop_idx) = join_order.iter().position(|t| t.table_id == table_id) {
        return Some(loop_idx);
    }
    let tables = table_references?;
    for (probe_idx, member) in join_order.iter().enumerate() {
        let probe_table = &tables.joined_tables()[member.original_idx];
        if let Operation::HashJoin(ref hj) = probe_table.op {
            let build_table = &tables.joined_tables()[hj.build_table_idx];
            if build_table.internal_id == table_id {
                return Some(probe_idx);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use crate::alloc::TursoFromIterator;

    use super::*;
    use rand_chacha::{
        rand_core::{RngCore, SeedableRng},
        ChaCha8Rng,
    };

    type TestResult = std::result::Result<(), alloc::TryReserveError>;

    /// The planner moves and clones joined tables by value, and each move
    /// copies all the bytes of a `JoinedTable`.
    #[test]
    fn joined_table_stays_small() {
        let size = std::mem::size_of::<JoinedTable>();
        assert!(size <= 640, "JoinedTable is {size} bytes");
    }

    #[test]
    fn test_column_used_mask_empty() -> TestResult {
        let mask = ColumnUsedMask::default();
        assert!(mask.is_empty());

        let mut mask2 = ColumnUsedMask::default();
        mask2.set(0)?;
        assert!(!mask2.is_empty());
        Ok(())
    }

    #[test]
    fn test_column_used_mask_set_and_get() -> TestResult {
        let mut mask = ColumnUsedMask::default();

        let max_columns = 10000;
        let mut set_indices = Vec::new();
        let mut rng = ChaCha8Rng::seed_from_u64(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        );

        for i in 0..max_columns {
            if rng.next_u32() % 3 == 0 {
                set_indices.push(i);
                mask.set(i)?;
            }
        }

        // Verify set bits are present
        for &i in &set_indices {
            assert!(mask.get(i), "Expected bit {i} to be set");
        }

        // Verify unset bits are not present
        for i in 0..max_columns {
            if !set_indices.contains(&i) {
                assert!(!mask.get(i), "Expected bit {i} to not be set");
            }
        }
        Ok(())
    }

    #[test]
    fn test_column_used_mask_subset_relationship() -> TestResult {
        let mut full_mask = ColumnUsedMask::default();
        let mut subset_mask = ColumnUsedMask::default();

        let max_columns = 5000;
        let mut rng = ChaCha8Rng::seed_from_u64(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        );

        // Create a pattern where subset has fewer bits
        for i in 0..max_columns {
            if rng.next_u32() % 5 == 0 {
                full_mask.set(i)?;
                if i % 2 == 0 {
                    subset_mask.set(i)?;
                }
            }
        }

        // full_mask contains all bits of subset_mask
        assert!(full_mask.contains_all_set_bits_of(&subset_mask));

        // subset_mask does not contain all bits of full_mask
        assert!(!subset_mask.contains_all_set_bits_of(&full_mask));

        // A mask contains itself
        assert!(full_mask.contains_all_set_bits_of(&full_mask));
        assert!(subset_mask.contains_all_set_bits_of(&subset_mask));
        Ok(())
    }

    #[test]
    fn test_column_used_mask_empty_subset() -> TestResult {
        let mut mask = ColumnUsedMask::default();
        for i in (0..1000).step_by(7) {
            mask.set(i)?;
        }

        let empty_mask = ColumnUsedMask::default();

        // Empty mask is subset of everything
        assert!(mask.contains_all_set_bits_of(&empty_mask));
        assert!(empty_mask.contains_all_set_bits_of(&empty_mask));
        Ok(())
    }

    #[test]
    fn test_column_used_mask_sparse_indices() -> TestResult {
        let mut sparse_mask = ColumnUsedMask::default();

        // Test with very sparse, large indices
        let sparse_indices = vec![0, 137, 1042, 5389, 10000, 50000, 100000, 500000, 1000000];

        for &idx in &sparse_indices {
            sparse_mask.set(idx)?;
        }

        for &idx in &sparse_indices {
            assert!(sparse_mask.get(idx), "Expected bit {idx} to be set");
        }

        // Check some indices that shouldn't be set
        let unset_indices = vec![1, 100, 1000, 5000, 25000, 75000, 250000, 750000];
        for &idx in &unset_indices {
            assert!(!sparse_mask.get(idx), "Expected bit {idx} to not be set");
        }

        assert!(!sparse_mask.is_empty());
        Ok(())
    }

    #[test]
    fn test_column_used_mask_clear() -> TestResult {
        let mut mask = ColumnUsedMask::default();

        // Test inline clear
        mask.set(5)?;
        mask.set(10)?;
        assert!(mask.get(5));
        mask.clear(5);
        assert!(!mask.get(5));
        assert!(mask.get(10));

        // Test overflow clear
        mask.set(100)?;
        mask.set(200)?;
        assert!(mask.get(100));
        mask.clear(100);
        assert!(!mask.get(100));
        assert!(mask.get(200));

        // Clear non-existent bit should be no-op
        mask.clear(999);
        assert!(!mask.get(999));
        Ok(())
    }

    #[test]
    fn test_column_used_mask_is_only() -> TestResult {
        // Test inline is_only
        let mut mask = ColumnUsedMask::default();
        mask.set(5)?;
        assert!(mask.is_only(5));
        assert!(!mask.is_only(0));
        assert!(!mask.is_only(100));

        mask.set(10)?;
        assert!(!mask.is_only(5));
        assert!(!mask.is_only(10));

        // Test overflow is_only
        let mut mask2 = ColumnUsedMask::default();
        mask2.set(100)?;
        assert!(mask2.is_only(100));
        assert!(!mask2.is_only(0));
        assert!(!mask2.is_only(50));

        mask2.set(200)?;
        assert!(!mask2.is_only(100));

        // Test empty mask
        let empty = ColumnUsedMask::default();
        assert!(!empty.is_only(0));
        assert!(!empty.is_only(100));
        Ok(())
    }

    #[test]
    fn test_column_used_mask_subtract() -> TestResult {
        let mut mask1 = ColumnUsedMask::default();
        let mut mask2 = ColumnUsedMask::default();

        // Set up mask1 with inline and overflow bits
        for i in [1, 5, 10, 63, 64, 100, 200] {
            mask1.set(i)?;
        }

        // Set up mask2 with some overlapping bits
        for i in [5, 10, 100] {
            mask2.set(i)?;
        }

        mask1.subtract(&mask2);

        // Should remain
        assert!(mask1.get(1));
        assert!(mask1.get(63));
        assert!(mask1.get(64));
        assert!(mask1.get(200));

        // Should be cleared
        assert!(!mask1.get(5));
        assert!(!mask1.get(10));
        assert!(!mask1.get(100));
        Ok(())
    }

    #[test]
    fn test_column_used_mask_iter() -> TestResult {
        let mut mask = ColumnUsedMask::default();
        let indices = vec![0, 5, 63, 64, 65, 127, 128, 200, 1000];

        for &i in &indices {
            mask.set(i)?;
        }

        let collected: Vec<usize> = mask.iter().collect();
        assert_eq!(collected, indices);

        // Empty mask iter
        let empty = ColumnUsedMask::default();
        assert_eq!(empty.iter().count(), 0);
        Ok(())
    }

    #[test]
    fn test_column_used_mask_bitor_assign() -> TestResult {
        let mut mask1 = ColumnUsedMask::default();
        let mut mask2 = ColumnUsedMask::default();

        // Inline bits
        mask1.set(1)?;
        mask1.set(5)?;
        mask2.set(5)?;
        mask2.set(10)?;

        // Overflow bits
        mask1.set(100)?;
        mask2.set(200)?;

        mask1.union_with(&mask2)?;

        assert!(mask1.get(1));
        assert!(mask1.get(5));
        assert!(mask1.get(10));
        assert!(mask1.get(100));
        assert!(mask1.get(200));

        // mask2 should be unchanged
        assert!(!mask2.get(1));
        assert!(mask2.get(5));
        assert!(mask2.get(10));
        assert!(!mask2.get(100));
        assert!(mask2.get(200));
        Ok(())
    }

    #[test]
    fn test_column_used_mask_boundary_conditions() -> TestResult {
        let mut mask = ColumnUsedMask::default();

        // Test at inline/overflow boundary
        mask.set(63)?; // last inline bit
        mask.set(64)?; // first overflow bit

        assert!(mask.get(63));
        assert!(mask.get(64));
        assert!(!mask.get(62));
        assert!(!mask.get(65));

        // Test is_only at boundary
        let mut mask2 = ColumnUsedMask::default();
        mask2.set(63)?;
        assert!(mask2.is_only(63));

        let mut mask3 = ColumnUsedMask::default();
        mask3.set(64)?;
        assert!(mask3.is_only(64));
        Ok(())
    }

    #[test]
    fn test_column_mask_rowid_sentinel() -> TestResult {
        // ColumnMask stores `usize::MAX` (ROWID_SENTINEL) in an out-of-band bool
        // so that the underlying dense BitSet never sees it. The small API surface
        // that ColumnMask exposes must all honor the sentinel consistently.

        // set / get round-trip on the sentinel alone
        let mut mask = ColumnMask::default();
        assert!(!mask.get(usize::MAX));
        mask.set(usize::MAX)?;
        assert!(mask.get(usize::MAX));
        assert_eq!(mask.count(), 1);

        // sentinel coexists with dense bits
        let mut mixed = ColumnMask::default();
        mixed.set(0)?;
        mixed.set(63)?;
        mixed.set(64)?; // crosses into overflow
        mixed.set(500)?;
        mixed.set(usize::MAX)?;
        assert!(mixed.get(0));
        assert!(mixed.get(63));
        assert!(mixed.get(64));
        assert!(mixed.get(500));
        assert!(mixed.get(usize::MAX));
        assert_eq!(mixed.count(), 5);

        // iter yields dense positions in ascending order, then usize::MAX at the end
        let collected: Vec<usize> = (&mixed).into_iter().collect();
        assert_eq!(collected, vec![0, 63, 64, 500, usize::MAX]);
        // count() and iter().count() must agree
        assert_eq!(mixed.count(), (&mixed).into_iter().count());

        // fallible collection round-trip through the sentinel
        let built = ColumnMask::try_from_iter([0usize, 63, 64, 500, usize::MAX])?;
        assert_eq!(built, mixed);
        let round = ColumnMask::try_from_iter(&mixed)?;
        assert_eq!(round, mixed);
        let mut extended = ColumnMask::default();
        extended.try_extend([0usize, 63, 64, 500, usize::MAX])?;
        assert_eq!(extended, mixed);

        // owned IntoIterator (used by flat_map in the UPDATE emitter)
        let mixed_owned: Vec<usize> = mixed.clone().into_iter().collect();
        assert_eq!(mixed_owned, vec![0, 63, 64, 500, usize::MAX]);
        Ok(())
    }

    fn rng_from_env_or_time() -> (ChaCha8Rng, u64) {
        let seed = std::env::var("TEST_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64
            });
        (ChaCha8Rng::seed_from_u64(seed), seed)
    }

    /// Reference implementation using BTreeSet for correctness comparison
    struct ReferenceMask(std::collections::BTreeSet<usize>);

    impl ReferenceMask {
        fn new() -> Self {
            Self(std::collections::BTreeSet::new())
        }
        fn set(&mut self, index: usize) {
            self.0.insert(index);
        }
        fn get(&self, index: usize) -> bool {
            self.0.contains(&index)
        }
        fn clear(&mut self, index: usize) {
            self.0.remove(&index);
        }
        fn is_empty(&self) -> bool {
            self.0.is_empty()
        }
        fn is_only(&self, index: usize) -> bool {
            self.0.len() == 1 && self.0.contains(&index)
        }
        fn contains_all_set_bits_of(&self, other: &Self) -> bool {
            other.0.is_subset(&self.0)
        }
        fn subtract(&mut self, other: &Self) {
            for &idx in &other.0 {
                self.0.remove(&idx);
            }
        }
        fn bitor_assign(&mut self, other: &Self) {
            for &idx in &other.0 {
                self.0.insert(idx);
            }
        }
    }

    #[test]
    fn test_column_used_mask_fuzz() -> TestResult {
        fn pick_index(rng: &mut ChaCha8Rng, max_index: u32) -> usize {
            (rng.next_u32() % max_index) as usize
        }

        let (mut rng, seed) = rng_from_env_or_time();
        eprintln!("test_column_used_mask_random_ops seed: {seed}");

        let mut mask = ColumnUsedMask::default();
        let mut reference = ReferenceMask::new();

        let num_ops = 100000;
        let max_index = 4096;

        for _ in 0..num_ops {
            let op = rng.next_u32() % 10;
            let idx = pick_index(&mut rng, max_index);

            match op {
                0..=2 => {
                    // Set (more frequent)
                    mask.set(idx)?;
                    reference.set(idx);
                }
                3 => {
                    // Get
                    assert_eq!(
                        mask.get(idx),
                        reference.get(idx),
                        "get({idx}) mismatch, seed={seed}"
                    );
                }
                4 => {
                    // Clear
                    mask.clear(idx);
                    reference.clear(idx);
                }
                5 => {
                    // IsEmpty
                    assert_eq!(
                        mask.is_empty(),
                        reference.is_empty(),
                        "is_empty mismatch, seed={seed}"
                    );
                }
                6 => {
                    // IsOnly
                    assert_eq!(
                        mask.is_only(idx),
                        reference.is_only(idx),
                        "is_only({idx}) mismatch, seed={seed}"
                    );
                }
                7 => {
                    // ContainsAllSetBitsOf with random other mask
                    let mut other_mask = ColumnUsedMask::default();
                    let mut other_ref = ReferenceMask::new();
                    for _ in 0..(rng.next_u32() % 20) {
                        let other_idx = pick_index(&mut rng, max_index);
                        other_mask.set(other_idx)?;
                        other_ref.set(other_idx);
                    }
                    assert_eq!(
                        mask.contains_all_set_bits_of(&other_mask),
                        reference.contains_all_set_bits_of(&other_ref),
                        "contains_all_set_bits_of mismatch, seed={seed}"
                    );
                }
                8 => {
                    // BitOrAssign with random other mask
                    let mut other_mask = ColumnUsedMask::default();
                    let mut other_ref = ReferenceMask::new();
                    for _ in 0..(rng.next_u32() % 20) {
                        let other_idx = pick_index(&mut rng, max_index);
                        other_mask.set(other_idx)?;
                        other_ref.set(other_idx);
                    }
                    mask.union_with(&other_mask)?;
                    reference.bitor_assign(&other_ref);
                }
                9 => {
                    // Subtract with random other mask
                    let mut other_mask = ColumnUsedMask::default();
                    let mut other_ref = ReferenceMask::new();
                    for _ in 0..(rng.next_u32() % 20) {
                        let other_idx = pick_index(&mut rng, max_index);
                        other_mask.set(other_idx)?;
                        other_ref.set(other_idx);
                    }
                    mask.subtract(&other_mask);
                    reference.subtract(&other_ref);
                }
                _ => unreachable!(),
            }
        }

        // Final verification: iter should produce same results
        let mask_set: std::collections::BTreeSet<usize> = mask.iter().collect();
        assert_eq!(mask_set, reference.0, "final iter mismatch, seed={seed}");
        Ok(())
    }

    #[test]
    fn test_bitset_properties_fuzz() -> TestResult {
        fn sample_other(
            rng: &mut ChaCha8Rng,
            max_index: usize,
        ) -> Result<(BitSet, std::collections::BTreeSet<usize>), alloc::TryReserveError> {
            let mut m = BitSet::default();
            let mut r = std::collections::BTreeSet::new();
            for _ in 0..(rng.next_u32() % 20) {
                let i = (rng.next_u32() as usize) % max_index;
                m.set(i)?;
                r.insert(i);
            }
            Ok((m, r))
        }

        let (mut rng, seed) = rng_from_env_or_time();
        eprintln!("test_bitset_properties_fuzz seed: {seed}");

        let mut mask = BitSet::default();
        let mut reference = std::collections::BTreeSet::<usize>::new();
        let max_index: usize = 2048;
        let num_ops = 30_000;

        for step in 0..num_ops {
            let op = rng.next_u32() % 16;
            let idx = (rng.next_u32() as usize) % max_index;

            match op {
                0..=3 => {
                    // Set (weighted to grow the set)
                    mask.set(idx)?;
                    reference.insert(idx);
                }
                4 => {
                    // Clear
                    mask.clear(idx);
                    reference.remove(&idx);
                }
                5 => {
                    // count() agrees with reference size
                    assert_eq!(
                        mask.count(),
                        reference.len(),
                        "step={step} seed={seed} op=count"
                    );
                }
                6 => {
                    // rank(k) agrees with |{x in ref : x < k}|
                    let expected = reference.range(..idx).count();
                    assert_eq!(
                        mask.rank(idx),
                        expected,
                        "step={step} seed={seed} op=rank({idx})"
                    );
                }
                7 => {
                    // intersects() agrees with BTreeSet intersection
                    let (other_mask, other_ref) = sample_other(&mut rng, max_index)?;
                    let expected = reference.intersection(&other_ref).next().is_some();
                    assert_eq!(
                        mask.intersects(&other_mask),
                        expected,
                        "step={step} seed={seed} op=intersects"
                    );
                    // Symmetry: intersects is commutative
                    assert_eq!(
                        other_mask.intersects(&mask),
                        expected,
                        "step={step} seed={seed} op=intersects-symmetric"
                    );
                }
                8 => {
                    // Fallible collection: building a fresh BitSet from the reference
                    // must compare equal to the mask.
                    let built = BitSet::try_from_iter(reference.iter().copied())?;
                    assert_eq!(built, mask, "step={step} seed={seed} op=try_from_iter");
                }
                9 => {
                    // iter() -> try_from_iter() round trip is the identity
                    let round = BitSet::try_from_iter(mask.iter())?;
                    assert_eq!(round, mask, "step={step} seed={seed} op=iter-roundtrip");

                    // iter() yields bits in strictly increasing order, matching the reference
                    let collected: Vec<usize> = mask.iter().collect();
                    for w in collected.windows(2) {
                        assert!(
                            w[0] < w[1],
                            "step={step} seed={seed} iter not strictly increasing"
                        );
                    }
                    let ref_vec: Vec<usize> = reference.iter().copied().collect();
                    assert_eq!(
                        collected, ref_vec,
                        "step={step} seed={seed} iter contents vs ref"
                    );
                }
                10 => {
                    // TryFrom<u128>: sample a random u128, verify per-bit and count
                    let val = ((rng.next_u32() as u128) << 96)
                        | ((rng.next_u32() as u128) << 64)
                        | ((rng.next_u32() as u128) << 32)
                        | (rng.next_u32() as u128);
                    let bs = BitSet::try_from(val)?;
                    assert_eq!(
                        bs.count(),
                        val.count_ones() as usize,
                        "step={step} seed={seed} TryFrom<u128>({val:#x}) count"
                    );
                    for i in 0..128 {
                        let expected = (val >> i) & 1 != 0;
                        assert_eq!(
                            bs.get(i),
                            expected,
                            "step={step} seed={seed} TryFrom<u128>({val:#x}) get({i})"
                        );
                    }
                    // Path equivalence: same bits via set() must compare equal
                    let mut manual = BitSet::default();
                    for i in 0..128 {
                        if (val >> i) & 1 != 0 {
                            manual.set(i)?;
                        }
                    }
                    assert_eq!(
                        bs, manual,
                        "step={step} seed={seed} TryFrom<u128>({val:#x}) vs manual"
                    );
                    // TryFrom<u128>(0) must equal default (equality anchor)
                    assert_eq!(
                        BitSet::<usize>::try_from(0u128)?,
                        BitSet::<usize>::default(),
                        "step={step} seed={seed} TryFrom<u128>(0) != default"
                    );
                }
                11 => {
                    // SubAssign (delegates to subtract)
                    let (other_mask, other_ref) = sample_other(&mut rng, max_index)?;
                    mask -= &other_mask;
                    for i in &other_ref {
                        reference.remove(i);
                    }
                }
                12 => {
                    // union_with
                    let (other_mask, other_ref) = sample_other(&mut rng, max_index)?;
                    mask.union_with(&other_mask)?;
                    for i in other_ref {
                        reference.insert(i);
                    }
                }
                13 => {
                    // Cross-method: count() == iter().count() == rank(usize::MAX)
                    let c = mask.count();
                    assert_eq!(
                        c,
                        mask.iter().count(),
                        "step={step} seed={seed} count vs iter().count()"
                    );
                    assert_eq!(
                        c,
                        mask.rank(usize::MAX),
                        "step={step} seed={seed} count vs rank(MAX)"
                    );
                }
                14 => {
                    // Cross-method: contains_all(other) && !other.is_empty() => intersects(other)
                    let (other_mask, other_ref) = sample_other(&mut rng, max_index)?;
                    if mask.contains_all_set_bits_of(&other_mask) && !other_ref.is_empty() {
                        assert!(
                            mask.intersects(&other_mask),
                            "step={step} seed={seed} contains_all should imply intersects"
                        );
                    }
                }
                15 => {
                    // Cross-method: is_empty() iff count() == 0
                    assert_eq!(
                        mask.is_empty(),
                        mask.count() == 0,
                        "step={step} seed={seed} is_empty vs count==0"
                    );
                    assert_eq!(
                        mask.is_empty(),
                        reference.is_empty(),
                        "step={step} seed={seed} is_empty vs ref"
                    );
                }
                _ => unreachable!(),
            }
        }

        // Final verification: complete iter vs reference, and count agreement
        let collected: std::collections::BTreeSet<usize> = mask.iter().collect();
        assert_eq!(collected, reference, "final iter mismatch, seed={seed}");
        assert_eq!(
            mask.count(),
            reference.len(),
            "final count mismatch, seed={seed}"
        );
        Ok(())
    }

    /// A failed reservation must leave the set unchanged. The index `usize::MAX`
    /// needs about 2^61 bytes of overflow words, so the allocator refuses it.
    #[test]
    fn test_bitset_failed_set_keeps_set_empty() {
        let mut mask: BitSet = BitSet::default();
        assert!(mask.set(usize::MAX).is_err());
        assert!(mask.is_empty());
        assert_eq!(mask, BitSet::default());
    }

    #[test]
    fn test_bitset_with_table_internal_id() -> TestResult {
        let a = TableInternalId::from(3);
        let b = TableInternalId::from(70); // exercises overflow path
        let c = TableInternalId::from(200);

        let mut mask: BitSet<TableInternalId> = BitSet::default();
        mask.set(a)?;
        mask.set(b)?;
        mask.set(c)?;

        assert!(mask.get(a));
        assert!(mask.get(b));
        assert!(mask.get(c));
        assert!(!mask.get(TableInternalId::from(4)));
        assert_eq!(mask.count(), 3);

        mask.clear(b);
        assert!(!mask.get(b));
        assert_eq!(mask.count(), 2);

        // Iterator yields TableInternalId, not usize.
        let collected: Vec<TableInternalId> = (&mask).into_iter().collect();
        assert_eq!(collected, vec![a, c]);

        // Fallible collection preserves TableInternalId.
        let rebuilt = BitSet::<TableInternalId>::try_from_iter([a, c])?;
        assert_eq!(rebuilt, mask);
        let mut extended = BitSet::<TableInternalId>::default();
        extended.try_extend([a, c])?;
        assert_eq!(extended, mask);
        Ok(())
    }

    #[test]
    fn test_column_mask_sub_assign() -> TestResult {
        let mut a = ColumnMask::try_from_iter([1, 3, ROWID_SENTINEL])?;
        let b = ColumnMask::try_from_iter([3, ROWID_SENTINEL])?;
        a -= &b;
        assert!(a.get(1));
        assert!(!a.get(3));
        assert!(!a.get(ROWID_SENTINEL));
        assert_eq!(a.count(), 1);

        // Subtracting without rowid sentinel leaves it intact
        let mut a = ColumnMask::try_from_iter([2, 4, ROWID_SENTINEL])?;
        let b = ColumnMask::try_from_iter([2])?;
        a -= &b;
        assert!(!a.get(2));
        assert!(a.get(4));
        assert!(a.get(ROWID_SENTINEL));
        assert_eq!(a.count(), 2);
        Ok(())
    }
}
