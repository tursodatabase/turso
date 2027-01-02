//! Core's calls into the dialect's typer ([crate::dialect::StatementTyper]) for one statement.
//! For SQLite there is no typer, and each call does nothing.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use compact_str::CompactString;
use rustc_hash::FxHashMap as HashMap;

use super::plan::{
    JoinType, JoinedTable, Plan, ResolvedColumn, ResultSetColumn, SelectPlan, TableReferences,
};
use crate::ast::{self, Expr, TableInternalId};
use crate::dialect::{
    AssignKind, AssignTarget, CallResolution, ExprClauseKind, ResultListUse, StatementClock,
    StatementTyper, UnifyKind, UsingJoinKind, WrittenCall,
};
use crate::schema::{BTreeTable, Column};
use crate::translate::expr::{walk_expr, WalkControl};
use crate::Result;
use smallvec::SmallVec;

/// The statement's typer, or None for SQLite. With None, a method does nothing or gives SQLite's
/// result, and a method that only a typed dialect needs panics.
/// Clones share one typer, so a forked [crate::translate::emitter::Resolver] uses it too.
#[derive(Debug, Clone)]
pub(crate) struct TyperHandle(Option<Rc<StatementTypingState>>);

impl TyperHandle {
    /// Creates the statement's typer, or None when the dialect of `catalog` has no typer.
    /// The typer has no clock outside [Self::with_clock].
    pub(crate) fn start(catalog: &crate::translate::catalog::CatalogContext<'_>) -> Self {
        let typer = catalog.typer_if_any();
        // The typer makes the value of a merged column, and a typed statement cannot read SQLite's
        // Expr::MergedColumn. So the two must agree.
        assert_eq!(
            typer.is_some(),
            catalog.dialect.facts().names.using_makes_new_column,
            "a dialect has a typer exactly when USING makes a new column in it"
        );
        Self(typer.map(|typer| {
            let clock = StatementClock::none();
            let typer = typer.statement_typer(catalog.search_order(), catalog.usage_role(), &clock);
            Rc::new(StatementTypingState::new(typer, clock))
        }))
    }

    /// Runs `f` while the typer reads the clock of `connection`, or no clock for None. Without
    /// a clock, the typer refuses a constant such as `'today'::date`.
    pub(super) fn with_clock<T>(
        &self,
        connection: Option<&crate::sync::Arc<crate::Connection>>,
        f: impl FnOnce() -> T,
    ) -> T {
        let Some(typing) = &self.0 else {
            return f();
        };
        let outer = typing.clock.replace(connection.cloned());
        let result = f();
        typing.clock.replace(outer);
        result
    }

    /// The times that the typer read, or None when it read none.
    /// Example: `SELECT 'now'::timestamptz` reads the start of the transaction.
    pub(super) fn clock_times(&self) -> Option<crate::dialect::StatementTimes> {
        self.0.as_ref().and_then(|typing| typing.clock.times_read())
    }

    /// True when the statement has a typer. Call it only where the SQLite path and the typed
    /// path split before any typed node exists. `scripts/lint/rules/` lists each such place.
    pub(super) fn has_typer(&self) -> bool {
        self.0.is_some()
    }

    /// Returns the typer. Panics for SQLite, so call it only for a typed node or column.
    #[track_caller]
    pub(super) fn typer(&self) -> &StatementTypingState {
        self.0
            .as_deref()
            .expect("only a typed statement has typed nodes and typed columns")
    }

    /// Panics with `what` when the statement has a typer.
    #[track_caller]
    pub(super) fn assert_no_typer(&self, what: &str) {
        assert!(self.0.is_none(), "{what}");
    }

    /// Panics when the statement has a typer and `expr` still has a node that only SQLite emits.
    /// Example: a `FunctionCall` that the typer did not replace.
    pub(super) fn assert_no_untyped_nodes(&self, expr: &Expr) {
        if self.0.is_some() {
            crate::translate::expr::assert_no_untyped_nodes(expr);
        }
    }

    /// Calls `check` in a typed statement.
    pub(super) fn when_typed(&self, check: impl FnOnce()) {
        if self.0.is_some() {
            check();
        }
    }

    /// Calls [StatementTypingState::keep_written_calls].
    pub(super) fn keep_written_calls(&self) {
        if let Some(typing) = &self.0 {
            typing.keep_written_calls();
        }
    }

    /// Returns [StatementTypingState::written_calls], or an empty list without a typer.
    pub(super) fn written_calls(&self) -> Vec<WrittenCall> {
        match &self.0 {
            Some(typing) => typing.written_calls(),
            None => Vec::new(),
        }
    }

    /// Calls [StatementTypingState::type_node]. Does nothing without a typer.
    pub(super) fn type_node(
        &self,
        node: &mut Expr,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => typing.type_node(node, tables),
            None => Ok(()),
        }
    }

    /// Calls [StatementTypingState::finish_expr].
    pub(crate) fn finish(
        &self,
        expr: &mut Expr,
        place: ExprClauseKind,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => typing.finish_expr(expr, place, tables),
            None => Ok(()),
        }
    }

    /// Calls [StatementTypingState::assign_to_column].
    pub(super) fn assign_to_column(
        &self,
        expr: &mut Expr,
        column: &Column,
        kind: AssignKind,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => typing.assign_to_column(expr, column, kind, tables),
            None => Ok(()),
        }
    }

    /// The number of calls of a volatile function, such as `nextval`, that the statement bound so
    /// far. 0 without a typer.
    pub(super) fn volatile_calls(&self) -> usize {
        self.0
            .as_ref()
            .map_or(0, |typing| typing.volatile_calls.get())
    }

    /// The columns of the row of `table`, when the statement names the row: `t` or `(t).a`.
    pub(super) fn whole_row_columns(&self, table: TableInternalId) -> Option<Vec<usize>> {
        self.0.as_ref()?.whole_rows.borrow().get(&table).cloned()
    }

    /// Calls [StatementTyper::simplify]. Does nothing for a statement with no typer.
    pub(super) fn simplify(&self, expr: &mut Expr) {
        if let Some(typing) = &self.0 {
            typing.typer.borrow().simplify(expr);
        }
    }

    /// Calls [StatementTypingState::assign_insert_value].
    pub(super) fn assign_insert_value<'c>(
        &self,
        value: &mut Expr,
        column: impl FnOnce() -> Option<&'c Column>,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => typing.assign_insert_value(value, column(), tables),
            None => Ok(()),
        }
    }

    /// Calls [crate::translate::update::assign_set_values].
    pub(super) fn assign_set_values(
        &self,
        set: &mut ast::Set,
        tables: &TableReferences,
        dialect: &dyn crate::dialect::Dialect,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => {
                crate::translate::update::assign_set_values(set, tables, typing, dialect)
            }
            None => Ok(()),
        }
    }

    /// Calls [StatementTypingState::finish_result_list].
    pub(super) fn finish_result_list(
        &self,
        columns: &mut [ResultSetColumn],
        usage: ResultListUse,
        tables: &TableReferences,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => typing.finish_result_list(columns, usage, tables),
            None => Ok(()),
        }
    }

    /// Calls [StatementTypingState::finish_unevaluated_result_list].
    pub(super) fn finish_unevaluated_result_list(
        &self,
        columns: &mut [ResultSetColumn],
        tables: &TableReferences,
        keep_evaluated_parts: impl Fn(&mut Expr) -> Result<()>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => {
                typing.finish_unevaluated_result_list(columns, tables, keep_evaluated_parts)
            }
            None => Ok(()),
        }
    }

    /// Calls [StatementTypingState::finish_result_exprs].
    pub(super) fn finish_result_exprs(
        &self,
        columns: &mut [&mut Expr],
        usage: ResultListUse,
        tables: &TableReferences,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => typing.finish_result_exprs(columns, usage, tables),
            None => Ok(()),
        }
    }

    /// Returns [StatementTypingState::value_type], or None with no typer.
    pub(super) fn value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
    ) -> Option<ast::ValueType> {
        self.0
            .as_deref()
            .map(|typing| typing.value_type(expr, tables))
    }

    /// Returns [StatementTypingState::schema_value_type], or None with no typer.
    pub(super) fn schema_value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
        self_table: &BTreeTable,
    ) -> Option<ast::ValueType> {
        self.0
            .as_deref()
            .map(|typing| typing.schema_value_type(expr, tables, self_table))
    }

    /// Returns [StatementTypingState::bound_value_type], or None with no typer.
    pub(super) fn bound_value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
        self_table: impl FnOnce() -> Option<std::sync::Arc<BTreeTable>>,
    ) -> Result<Option<ast::ValueType>> {
        self.0
            .as_deref()
            .map(|typing| typing.bound_value_type(expr, tables, self_table()))
            .transpose()
    }

    /// Completes a bound RETURNING list.
    pub(super) fn finish_returning_list(
        &self,
        returning: &mut [ast::ResultColumn],
        tables: &TableReferences,
    ) -> Result<()> {
        let Some(typing) = &self.0 else {
            return Ok(());
        };
        if returning.is_empty() {
            return Ok(());
        }
        let mut exprs: Vec<&mut Expr> = returning
            .iter_mut()
            .filter_map(|column| match column {
                ast::ResultColumn::Expr(expr, _) => Some(expr.as_mut()),
                _ => None,
            })
            .collect();
        typing.finish_result_exprs(&mut exprs, ResultListUse::Query, tables)
    }

    /// Fails when a column that `*` expands to has no dialect type, as a named column fails.
    /// Example: a virtual table column whose declared type the dialect does not have.
    pub(super) fn check_star_columns_have_types(
        &self,
        columns: &[ast::ResultColumn],
        tables: &TableReferences,
    ) -> Result<()> {
        if self.0.is_none() {
            return Ok(());
        }
        for column in columns {
            let ast::ResultColumn::Expr(expr, _) = column else {
                continue;
            };
            if let Expr::Column {
                database: _,
                table,
                column,
                is_rowid_alias: _,
            } = &**expr
            {
                crate::translate::expr::check_column_has_type(*table, *column, Some(tables))?;
            }
        }
        Ok(())
    }

    /// The name of a result column whose column reference a rewrite replaced, such as a
    /// trigger's `NEW.x`: `written`, the name of the reference as written, because a typed
    /// statement names each result column. None without a typer: SQLite gives the column no
    /// name, so that a compound ORDER BY does not match it by name.
    pub(super) fn replaced_column_name(&self, written: &str) -> Option<CompactString> {
        self.0.as_ref().map(|_| CompactString::from(written))
    }

    /// Asserts that a result column of a typed statement has a name. Otherwise it gets an
    /// SQLite name such as `columnN`.
    pub(super) fn assert_result_column_has_name(
        &self,
        column: &ResultSetColumn,
        tables: &TableReferences,
    ) {
        assert!(
            self.0.is_none() || column.name(tables).is_some(),
            "a typed statement's result column has a name"
        );
    }

    /// Panics when the statement has a typer and `columns` is not empty.
    /// - `columns`: the result columns that have no type.
    pub(super) fn assert_no_untyped_result_columns(&self, columns: &[ResultSetColumn]) {
        assert!(
            self.0.is_none() || columns.is_empty(),
            "a typed statement's result column has no type"
        );
    }

    /// Calls [StatementTypingState::set_subquery_columns].
    pub(super) fn set_subquery_columns(
        &self,
        subquery_id: TableInternalId,
        plan: &Plan,
        calls_volatile_function: bool,
    ) {
        if let Some(typing) = &self.0 {
            typing.set_subquery_columns(subquery_id, plan, calls_volatile_function);
        }
    }

    /// Calls [StatementTypingState::copy_subquery_columns].
    pub(super) fn copy_subquery_columns(
        &self,
        subquery_id: TableInternalId,
        copy_id: TableInternalId,
    ) {
        if let Some(typing) = &self.0 {
            typing.copy_subquery_columns(subquery_id, copy_id);
        }
    }

    /// Types the column `name` of a JOIN USING, and returns the condition of the join for it:
    /// `left = right` for SQLite, or the dialect's comparison. A typed dialect also stores the
    /// typed value of the merged column, for [Self::merged_using_value].
    /// Example: `a JOIN b USING (id)` with an int4 `a.id` and an int8 `b.id` calls `int48eq`, and
    /// `id` is `b.id`.
    /// - `left`: the column of the left side, by SQLite's rules. A typed dialect does not use it
    ///   when an earlier join merged the column.
    /// - `left_tables`: the tables on the left of the join, since the last comma.
    /// - `tables`: its last joined table is the right table of the join.
    pub(super) fn type_using_column(
        &self,
        left: Expr,
        right: Expr,
        join_type: JoinType,
        name: &str,
        left_tables: &[JoinedTable],
        tables: &TableReferences,
    ) -> Result<Expr> {
        let Some(typing) = &self.0 else {
            return Ok(Expr::Binary(
                Box::new(left),
                ast::Operator::Equals,
                Box::new(right),
            ));
        };
        let right_table = tables.joined_tables().last().expect("the join has a table");
        // The left side of the comparison is the typed value of a column that an earlier join
        // merged.
        // Example: `a RIGHT JOIN b USING (i) JOIN c USING (i)` compares `b.i = c.i`.
        let left = match self.merged_using_value(
            left_tables.iter().map(|table| table.internal_id),
            tables.ident_rules(),
            name,
        ) {
            Some((_, merged)) => merged.expr,
            None => {
                assert!(
                    matches!(left, Expr::Column { .. }),
                    "a USING column that no join merged has one table column"
                );
                left
            }
        };
        let equality =
            crate::translate::expand::typed_using_equality(&left, &right, tables, typing)?;
        let value = typing.typer.borrow_mut().merge_using_columns(
            &left,
            &right,
            match join_type {
                JoinType::Inner => UsingJoinKind::Inner,
                JoinType::LeftOuter => UsingJoinKind::Left,
                JoinType::RightOuter => UsingJoinKind::Right,
                JoinType::FullOuter => UsingJoinKind::Full,
                JoinType::Semi | JoinType::Anti => {
                    unreachable!(
                        "only EXISTS makes a semi-join or an anti-join, and it has no USING"
                    )
                }
            },
            &typing.bound_names(Some(tables)),
        )?;
        let mut source_columns = SmallVec::new();
        walk_expr(&value, &mut |read: &Expr| {
            if let Expr::Column { table, column, .. } = read {
                source_columns.push((*table, *column));
            }
            Ok(WalkControl::Continue)
        })?;
        typing
            .merged_using_columns
            .borrow_mut()
            .push(MergedUsingColumn {
                right_table: right_table.internal_id,
                first_left_table: left_tables[0].internal_id,
                name: ast::Name::exact_str(name),
                value: ResolvedColumn {
                    expr: value,
                    source_columns,
                },
            });
        Ok(equality)
    }

    /// The value of the column `name` that the last join that merges it gives, in a dialect where
    /// USING makes a new column, such as PostgreSQL. None in SQLite, and when no join merges it.
    /// Example: `i` in `SELECT i FROM a FULL JOIN b USING (i)` is `COALESCE(a.i, b.i)`.
    /// Also gives the first table of the left side of that join. The tables before it are outside
    /// the join, so their columns of this name are not merged.
    /// - `tables`: the tables that the name can read, from left to right.
    pub(super) fn merged_using_value(
        &self,
        tables: impl DoubleEndedIterator<Item = TableInternalId>,
        rules: &dyn crate::schema::ident::IdentRules,
        name: &str,
    ) -> Option<(TableInternalId, ResolvedColumn)> {
        let merged = self.0.as_ref()?.merged_using_columns.borrow();
        tables.rev().find_map(|table| {
            merged
                .iter()
                .find(|column| column.right_table == table && column.has_name(rules, name))
                .map(|column| (column.first_left_table, column.value.clone()))
        })
    }

    /// The columns that USING merges in the joins whose left side starts with `table`, in the order
    /// of PostgreSQL's `*`. Call it only in a dialect where USING makes a new column
    /// ([crate::dialect::NameFacts::using_makes_new_column]).
    ///
    /// They stand before the columns of `table`. A join gives its merged columns before all
    /// columns of its left side, so those of the last join come first.
    /// Example: with `a (x, i, j)`, `*` of `a JOIN b USING (i) JOIN c USING (j)` starts with
    /// `j, i, x`. SQLite leaves the merged columns at their place in `a`, so it gives `x, i, j`.
    pub(super) fn merged_using_columns_before(
        &self,
        table: &JoinedTable,
    ) -> Vec<(ast::Name, ResolvedColumn)> {
        let merged = self.typer().merged_using_columns.borrow();
        let starting_here: Vec<&MergedUsingColumn> = merged
            .iter()
            .filter(|column| column.first_left_table == table.internal_id)
            .collect();
        let mut columns: Vec<(ast::Name, ResolvedColumn)> = Vec::new();
        for join in starting_here
            .chunk_by(|column, next| column.right_table == next.right_table)
            .rev()
        {
            for column in join {
                // A later join can merge the column again: `a JOIN b USING (i) JOIN c USING (i)`.
                let is_merged_again = columns
                    .iter()
                    .any(|(name, _)| column.has_name(table.table.ident_rules(), name.as_str()));
                if !is_merged_again {
                    columns.push((column.name.clone(), column.value.clone()));
                }
            }
        }
        columns
    }

    /// Whether USING merges the column `name` of `tables[table_index]`. `*` gives the merged
    /// column and not this one. Call it only in a dialect where USING makes a new column
    /// ([crate::dialect::NameFacts::using_makes_new_column]).
    /// Example: in PostgreSQL, `a, b JOIN c USING (i)` merges `b.i` and `c.i`, but not `a.i`,
    /// because a comma starts a new join. SQLite merges `a.i` and `c.i` there.
    pub(super) fn using_merges_table_column(
        &self,
        tables: &[JoinedTable],
        table_index: usize,
        name: &str,
    ) -> bool {
        let rules = tables[table_index].table.ident_rules();
        let position =
            |id: TableInternalId| tables.iter().position(|table| table.internal_id == id);
        let merged = self.typer().merged_using_columns.borrow();
        // The join that merges the column joins the tables from its first left table to its
        // right table.
        merged.iter().any(|column| {
            column.has_name(rules, name)
                && position(column.first_left_table).is_some_and(|first| first <= table_index)
                && position(column.right_table).is_some_and(|last| table_index <= last)
        })
    }

    /// Returns the DEFAULT of the column's type, else NULL, cast to the column's type, for a
    /// column with no DEFAULT that INSERT does not set. The cast runs the domain's checks, as in
    /// PostgreSQL's build_column_default. Example: with `CREATE DOMAIN d AS int NOT NULL` and a
    /// column of type `d`, `INSERT INTO t DEFAULT VALUES` fails.
    pub(super) fn type_default(
        &self,
        column: &Column,
        resolver: &crate::translate::emitter::Resolver,
    ) -> Result<Option<Expr>> {
        use crate::translate::expr::{bind_column_default, DefaultBind};
        if self.0.is_none() {
            return Ok(None);
        }
        let type_default = match column.value_type() {
            Some(value_type) => resolver.catalog.typer().type_default(value_type.ty.id)?,
            None => None,
        };
        let mut default = type_default.unwrap_or(Expr::Literal(ast::Literal::Null));
        resolver.in_stored_expression(|| {
            bind_column_default(&mut default, DefaultBind::Stored, column, resolver)
        })?;
        Ok(Some(default))
    }

    /// Calls [crate::translate::select::assign_query_value].
    pub(super) fn assign_query_value(
        &self,
        plan: &mut Plan,
        target: &AssignTarget<'_>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => crate::translate::select::assign_query_value(plan, target, typing),
            None => Ok(()),
        }
    }

    /// Calls [crate::translate::select::assign_insert_source].
    pub(super) fn assign_insert_source(
        &self,
        plan: &mut Plan,
        target_column: crate::translate::select::InsertTargetColumn<'_, '_>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => {
                crate::translate::select::assign_insert_source(plan, target_column, typing)
            }
            None => Ok(()),
        }
    }

    /// Calls [crate::translate::collate::unify_values_columns].
    #[allow(clippy::vec_box)]
    pub(super) fn unify_values_columns(
        &self,
        values: &mut [Vec<Box<Expr>>],
        result_columns: &mut [ResultSetColumn],
        tables: &TableReferences,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => crate::translate::collate::unify_values_columns(
                values,
                result_columns,
                tables,
                typing,
            ),
            None => Ok(()),
        }
    }

    /// Calls [crate::translate::collate::unify_compound_columns].
    pub(super) fn unify_compound_columns(
        &self,
        left: &mut [(SelectPlan, ast::CompoundOperator)],
        right_most: &mut SelectPlan,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => {
                crate::translate::collate::unify_compound_columns(left, right_most, typing)
            }
            None => Ok(()),
        }
    }

    /// Calls [crate::translate::expand::declare_recursive_cte_columns].
    pub(super) fn declare_recursive_cte_columns(&self, non_recursive: &mut Plan) -> Result<()> {
        match &self.0 {
            Some(typing) => {
                crate::translate::expand::declare_recursive_cte_columns(non_recursive, typing)
            }
            None => Ok(()),
        }
    }

    /// Calls [crate::translate::expand::unify_recursive_cte_columns].
    pub(super) fn unify_recursive_cte_columns(
        &self,
        cte_name: &str,
        initial_query: &mut Plan,
        recursive_query: &mut Plan,
        operator: ast::CompoundOperator,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => crate::translate::expand::unify_recursive_cte_columns(
                cte_name,
                initial_query,
                recursive_query,
                operator,
                typing,
            ),
            None => Ok(()),
        }
    }

    /// Calls [StatementTyper::finish_statement], then sets the types of the parameters.
    pub(super) fn finish_statement(
        &self,
        parameters: &mut crate::parameters::Parameters,
    ) -> Result<()> {
        if let Some(typing) = &self.0 {
            parameters.set_dialect_types(typing.typer.borrow_mut().finish_statement()?);
        }
        Ok(())
    }
}

/// The typing state of one statement of a typed dialect.
pub(crate) struct StatementTypingState {
    typer: RefCell<Box<dyn StatementTyper>>,
    /// Each planned subquery expression's [SubqueryColumns].
    subquery_columns: RefCell<HashMap<TableInternalId, SubqueryColumns>>,
    /// The dialect aggregate of each aggregate call. Name binding resolves it from the argument
    /// types, and the planner reads it with [Self::aggregate].
    aggregates: RefCell<Vec<(Expr, crate::sync::Arc<crate::dialect::DialectAggregate>)>>,
    /// The typer's choice for each unqualified call, with its written name and argument
    /// count. None unless the statement stores its expression text
    /// ([crate::translate::stored_names::statement_with_call_schemas]).
    written_calls: RefCell<Option<Vec<WrittenCall>>>,
    /// The value of each column that a JOIN USING makes, in the order of the joins.
    merged_using_columns: RefCell<Vec<MergedUsingColumn>>,
    /// See [TyperHandle::volatile_calls].
    volatile_calls: Cell<usize>,
    /// The columns of each table whose row the statement names. The typed expression of `(t).a` is
    /// only the column `a`, but as in PostgreSQL the role needs SELECT on each column of `t`.
    whole_rows: RefCell<HashMap<TableInternalId, Vec<usize>>>,
    /// The clock that the typer reads ([TyperHandle::with_clock] sets its connection).
    clock: StatementClock,
}

/// A column that JOIN USING makes in a dialect where it is a new column
/// ([crate::dialect::NameFacts::using_makes_new_column]). SQLite has none.
struct MergedUsingColumn {
    /// The right table of the join.
    right_table: TableInternalId,
    /// The first table of the left side of the join. In PostgreSQL a comma in FROM starts a new
    /// left side.
    first_left_table: TableInternalId,
    /// The name in the USING list.
    name: ast::Name,
    /// The value that the name gives. Example: `COALESCE(a.i, b.i)` for a FULL JOIN.
    value: ResolvedColumn,
}

impl MergedUsingColumn {
    fn has_name(&self, rules: &dyn crate::schema::ident::IdentRules, name: &str) -> bool {
        crate::schema::ident::same(rules, self.name.as_str(), name)
    }
}

impl std::fmt::Debug for StatementTypingState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementTypingState")
            .finish_non_exhaustive()
    }
}

impl StatementTypingState {
    pub(crate) fn new(typer: Box<dyn StatementTyper>, clock: StatementClock) -> Self {
        Self {
            typer: RefCell::new(typer),
            subquery_columns: RefCell::default(),
            aggregates: RefCell::default(),
            written_calls: RefCell::default(),
            merged_using_columns: RefCell::default(),
            volatile_calls: Cell::default(),
            whole_rows: RefCell::default(),
            clock,
        }
    }

    /// Starts recording the typer's choice for each unqualified call.
    fn keep_written_calls(&self) {
        self.written_calls.borrow_mut().get_or_insert_default();
    }

    /// Whether the statement records its unqualified calls.
    pub(super) fn keeps_written_calls(&self) -> bool {
        self.written_calls.borrow().is_some()
    }

    /// Records an unqualified call.
    pub(super) fn add_written_call(&self, call: WrittenCall) {
        self.written_calls
            .borrow_mut()
            .as_mut()
            .expect("the statement keeps its written calls")
            .push(call);
    }

    /// The recorded calls, or none when the statement does not record them.
    fn written_calls(&self) -> Vec<WrittenCall> {
        self.written_calls.borrow().clone().unwrap_or_default()
    }

    /// Records that the statement calls a volatile function.
    pub(super) fn count_volatile_call(&self) {
        self.volatile_calls.set(self.volatile_calls.get() + 1);
    }

    /// Records that the statement names the row of `table`, which has the columns `columns`.
    pub(super) fn add_whole_row(&self, table: TableInternalId, columns: Vec<usize>) {
        self.whole_rows.borrow_mut().insert(table, columns);
    }

    /// Keeps the call site and function of the aggregate call `call`, for the planner.
    pub(super) fn add_aggregate(
        &self,
        call: &Expr,
        aggregate: crate::sync::Arc<crate::dialect::DialectAggregate>,
    ) {
        self.aggregates
            .borrow_mut()
            .push((aggregate_at_level_zero(call), aggregate));
    }

    /// Returns the dialect aggregate that [Self::add_aggregate] stored for `call`.
    pub(super) fn aggregate(
        &self,
        call: &Expr,
    ) -> crate::sync::Arc<crate::dialect::DialectAggregate> {
        let call = aggregate_at_level_zero(call);
        self.aggregates
            .borrow()
            .iter()
            .find(|(kept, _)| *kept == call)
            .map(|(_, aggregate)| aggregate.clone())
            .expect("name binding keeps the function of each aggregate call that it writes")
    }

    /// Calls [StatementTyper::type_node].
    pub(super) fn type_node(
        &self,
        node: &mut Expr,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer
            .borrow_mut()
            .type_node(node, &self.bound_names(tables))
    }

    /// Calls [StatementTyper::resolve_call].
    pub(super) fn resolve_call(
        &self,
        call: &mut Expr,
        tables: Option<&TableReferences>,
    ) -> Result<CallResolution> {
        self.typer
            .borrow_mut()
            .resolve_call(call, &self.bound_names(tables))
    }

    /// Calls [StatementTyper::check_window_frame].
    pub(super) fn check_window_frame(
        &self,
        frame: &ast::FrameClause,
        order_by: &[&Expr],
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer
            .borrow_mut()
            .check_window_frame(frame, order_by, &self.bound_names(tables))
    }

    /// Calls [StatementTyper::window_frame_offset] and makes sure that the offset got a type.
    pub(super) fn window_frame_offset(
        &self,
        offset: &mut Expr,
        mode: ast::FrameMode,
        order_by: &[&Expr],
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer.borrow_mut().window_frame_offset(
            offset,
            mode,
            order_by,
            &self.bound_names(tables),
        )?;
        assert_typed(offset);
        Ok(())
    }

    /// Calls [StatementTyper::finish_expr], then asserts that only typed nodes are left.
    pub(super) fn finish_expr(
        &self,
        expr: &mut Expr,
        place: ExprClauseKind,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer
            .borrow_mut()
            .finish_expr(expr, place, &self.bound_names(tables))?;
        assert_typed(expr);
        Ok(())
    }

    /// Calls [StatementTyper::coerce_to_column], then [Self::finish_expr] as [ExprClauseKind::Stored].
    pub(super) fn coerce_to_column(
        &self,
        expr: &mut Expr,
        target: &AssignTarget<'_>,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer
            .borrow_mut()
            .coerce_to_column(expr, target, &self.bound_names(tables))?;
        self.finish_expr(expr, ExprClauseKind::Stored, tables)
    }

    /// Runs `bind` with the lookups of the body of SQL function `function`.
    pub(super) fn in_sql_body<T>(&self, function: ast::FunctionId, bind: impl FnOnce() -> T) -> T {
        self.typer.borrow_mut().enter_sql_body(function);
        let result = bind();
        self.typer.borrow_mut().leave_sql_body();
        result
    }

    /// Calls [StatementTyper::coerce_sql_body_to_result] for the body of an inlined SQL function.
    pub(super) fn coerce_sql_body_to_result(
        &self,
        body: &mut Expr,
        result: ast::ValueType,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer.borrow_mut().coerce_sql_body_to_result(
            body,
            result,
            &self.bound_names(tables),
        )?;
        assert_typed(body);
        Ok(())
    }

    /// Calls [StatementTyper::make_sql_body_strict] for the body of an inlined strict SQL function.
    /// - `parameters`: the types of the Param nodes of `body`.
    pub(super) fn make_sql_body_strict(
        &self,
        body: &mut Expr,
        parameters: &[ast::DialectType],
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer.borrow_mut().make_sql_body_strict(
            body,
            parameters,
            &self.bound_names(tables),
        )?;
        assert_typed(body);
        Ok(())
    }

    /// Casts an INSERT value to the column's type. A value with no column is only finished,
    /// because the INSERT fails later. Example: `INSERT INTO t (a) VALUES (1, 2)`.
    pub(super) fn assign_insert_value(
        &self,
        value: &mut Expr,
        column: Option<&Column>,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        match column {
            Some(column) => self.assign_to_column(value, column, AssignKind::Insert, tables),
            None => self.finish_expr(value, ExprClauseKind::Stored, tables),
        }
    }

    /// Calls [StatementTypingState::coerce_to_column] for `expr`, a value that `column` stores.
    pub(super) fn assign_to_column(
        &self,
        expr: &mut Expr,
        column: &Column,
        kind: AssignKind,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        let name = column.name.as_str();
        // SQLite tables, such as sqlite_schema, have no dialect types.
        let Some(ty) = column.value_type() else {
            return Err(crate::LimboError::NotSupported(format!(
                "a value for column \"{name}\", which has no type in this dialect"
            )));
        };
        let target = AssignTarget {
            column: name,
            ty,
            kind,
        };
        self.coerce_to_column(expr, &target, tables)
    }

    /// Calls [StatementTyper::unify]. Input `i` is bound to `tables[i]`.
    pub(super) fn unify(
        &self,
        inputs: &mut [&mut Expr],
        tables: &[Option<&TableReferences>],
        place: UnifyKind,
    ) -> Result<ast::ValueType> {
        let names: Vec<BoundNames<'_>> = tables
            .iter()
            .map(|tables| self.bound_names(*tables))
            .collect();
        let contexts: Vec<&dyn ast::ColumnTypes> = names
            .iter()
            .map(|names| names as &dyn ast::ColumnTypes)
            .collect();
        self.typer.borrow_mut().unify(inputs, &contexts, place)
    }

    /// Calls [Self::finish_result_exprs], then stores each result column's type in `value_type`.
    pub(super) fn finish_result_list(
        &self,
        columns: &mut [ResultSetColumn],
        usage: ResultListUse,
        tables: &TableReferences,
    ) -> Result<()> {
        {
            let mut exprs: Vec<&mut Expr> = columns.iter_mut().map(|c| &mut c.expr).collect();
            self.finish_result_exprs(&mut exprs, usage, tables)?;
        }
        for column in columns.iter_mut() {
            column.value_type = Some(self.value_type(&column.expr, Some(tables)));
        }
        Ok(())
    }

    /// Finishes the result list of an EXISTS subquery, whose values core does not compute.
    /// `keep_evaluated_parts` replaces each part that never runs with NULL, so the typer does not
    /// check it.
    fn finish_unevaluated_result_list(
        &self,
        columns: &mut [ResultSetColumn],
        tables: &TableReferences,
        keep_evaluated_parts: impl Fn(&mut Expr) -> Result<()>,
    ) -> Result<()> {
        for column in columns.iter_mut() {
            keep_evaluated_parts(&mut column.expr)?;
            if matches!(column.expr, Expr::Literal(ast::Literal::Null)) {
                self.type_node(&mut column.expr, Some(tables))?;
            }
        }
        self.finish_result_list(columns, ResultListUse::Query, tables)
    }

    /// Completes the expressions of a result list or a RETURNING list.
    fn finish_result_exprs(
        &self,
        columns: &mut [&mut Expr],
        usage: ResultListUse,
        tables: &TableReferences,
    ) -> Result<()> {
        for column in columns.iter_mut() {
            self.finish_expr(column, ExprClauseKind::Result, Some(tables))?;
        }
        self.typer.borrow_mut().finish_result_list(
            columns,
            usage,
            &self.bound_names(Some(tables)),
        )?;
        for column in columns.iter() {
            assert_typed(column);
        }
        Ok(())
    }

    /// Calls [StatementTyper::value_type].
    pub(super) fn value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
    ) -> ast::ValueType {
        self.typer
            .borrow()
            .value_type(expr, &self.bound_names(tables))
    }

    /// Returns the type of a bound expression.
    /// - `self_table`: for a schema expression, the table that its columns belong to.
    pub(super) fn bound_value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
        self_table: Option<std::sync::Arc<BTreeTable>>,
    ) -> Result<ast::ValueType> {
        match expr {
            // FIXME(pg-typer-hooks): a register has no type. The code that writes it must keep
            // the type of the value, as [ast::Typed::Param] does.
            Expr::Register {
                register: _register,
            } => Err(crate::dialect::typer::typer_gap_error(
                "an argument that the statement computed before",
            )),
            _ => Ok(match self_table {
                Some(self_table) => self.schema_value_type(expr, tables, &self_table),
                None => self.value_type(expr, tables),
            }),
        }
    }

    /// Calls [StatementTyper::function_columns] for the functions of a FROM item.
    pub(super) fn function_columns(
        &self,
        rows_from: &ast::RowsFrom,
        clause: ExprClauseKind,
        tables: Option<&TableReferences>,
    ) -> Result<(String, Vec<crate::dialect::CallColumns>)> {
        self.typer
            .borrow()
            .function_columns(rows_from, clause, &self.bound_names(tables))
    }

    /// Calls [Self::value_type] for a schema expression of `self_table`, whose own columns are bound
    /// to [TableInternalId::SELF_TABLE].
    fn schema_value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
        self_table: &BTreeTable,
    ) -> ast::ValueType {
        self.typer.borrow().value_type(
            expr,
            &BoundNames {
                self_table: Some(self_table),
                ..self.bound_names(tables)
            },
        )
    }

    /// Calls [StatementTyper::recursive_column_type].
    pub(super) fn recursive_column_type(&self, non_recursive: ast::ValueType) -> ast::ValueType {
        self.typer.borrow().recursive_column_type(non_recursive)
    }

    /// Calls [StatementTyper::check_recursive_column].
    pub(super) fn check_recursive_column(
        &self,
        name: &str,
        index: usize,
        declared: ast::ValueType,
        overall: ast::ValueType,
    ) -> Result<()> {
        self.typer
            .borrow()
            .check_recursive_column(name, index, declared, overall)
    }

    /// Stores the [SubqueryColumns] of a subquery expression, such as `(SELECT max(y) FROM t)`,
    /// for the typer to read when it types the node that holds the subquery.
    fn set_subquery_columns(
        &self,
        subquery_id: TableInternalId,
        plan: &Plan,
        calls_volatile_function: bool,
    ) {
        let mut outer_tables = Vec::new();
        crate::translate::expr::for_each_outer_read(plan, &mut |read| {
            outer_tables.push(read.internal_id);
            Ok(())
        })
        .expect("the visitor does not fail");
        self.subquery_columns.borrow_mut().insert(
            subquery_id,
            SubqueryColumns {
                types: result_value_types(plan),
                outer_tables,
                calls_volatile_function,
            },
        );
    }

    /// Gives `copy_id`, a copy of subquery `subquery_id`, the same column types.
    fn copy_subquery_columns(&self, subquery_id: TableInternalId, copy_id: TableInternalId) {
        let mut subquery_columns = self.subquery_columns.borrow_mut();
        let columns = subquery_columns
            .get(&subquery_id)
            .expect("a subquery is planned before a copy of it is made")
            .clone();
        subquery_columns.insert(copy_id, columns);
    }

    fn bound_names<'a>(&'a self, tables: Option<&'a TableReferences>) -> BoundNames<'a> {
        BoundNames {
            tables,
            self_table: None,
            subquery_columns: &self.subquery_columns,
        }
    }
}

/// The type of each result column of a complete query.
pub(super) fn result_value_types(plan: &Plan) -> Vec<ast::ValueType> {
    plan.result_value_types()
        .expect("a finished typed result list has its types")
}

/// The [ast::ColumnTypes] that the typer reads: the types of the columns that names bind to.
struct BoundNames<'a> {
    tables: Option<&'a TableReferences>,
    /// The table of the columns bound to [TableInternalId::SELF_TABLE], for a schema
    /// expression read after name binding.
    self_table: Option<&'a BTreeTable>,
    subquery_columns: &'a RefCell<HashMap<TableInternalId, SubqueryColumns>>,
}

/// What the typer reads about a subquery expression.
#[derive(Clone)]
struct SubqueryColumns {
    /// The type of each result column.
    types: Vec<ast::ValueType>,
    /// The tables of the queries around the subquery that it reads.
    outer_tables: Vec<TableInternalId>,
    calls_volatile_function: bool,
}

impl ast::ColumnTypes for BoundNames<'_> {
    fn column_type(&self, table: TableInternalId, column: usize) -> ast::ValueType {
        let column = match self.self_table {
            Some(self_table) if table.is_self_table() => self_table.columns().get(column),
            _ => {
                let tables = self
                    .tables
                    .expect("an expression with no tables reads no column");
                let (_, table) = tables
                    .find_table_by_internal_id(table)
                    .expect("name binding found the table of each column");
                table.get_column_at(column)
            }
        };
        column
            .expect("name binding found each column in its table")
            .value_type()
            .expect("every column that a typed statement reads has a type")
    }

    fn subquery_columns(&self, subquery_id: TableInternalId) -> Vec<ast::ValueType> {
        self.subquery(subquery_id).types.clone()
    }

    fn column_level(&self, table: TableInternalId) -> usize {
        if table.is_self_table() {
            return 0;
        }
        let tables = self
            .tables
            .expect("an expression with no tables reads no column");
        // A table that is not an outer table is a table of this query.
        tables
            .find_outer_query_ref_by_internal_id(table)
            .map_or(0, |outer| outer.scope_depth + 1)
    }

    fn subquery_outer_tables(&self, subquery_id: TableInternalId) -> Vec<TableInternalId> {
        self.subquery(subquery_id).outer_tables.clone()
    }

    fn subquery_calls_volatile_function(&self, subquery_id: TableInternalId) -> bool {
        self.subquery(subquery_id).calls_volatile_function
    }
}

impl BoundNames<'_> {
    fn subquery(&self, subquery_id: TableInternalId) -> std::cell::Ref<'_, SubqueryColumns> {
        std::cell::Ref::map(self.subquery_columns.borrow(), |subqueries| {
            subqueries
                .get(&subquery_id)
                .expect("the subquery is planned before the node that reads it is typed")
        })
    }
}

/// Panics when `expr` has a node that the typer must replace.
fn assert_typed(expr: &Expr) {
    let checked = walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        // The row id of the row of a table is a read that name binding wrote, as a column is. It
        // has no type, and no rule reads one.
        if let Expr::Typed(typed) = node {
            if let ast::Typed::WholeRow {
                table,
                row_id,
                fields,
                ..
            } = &**typed
            {
                let is_row_id_of_table = |row_id: &Expr| matches!(row_id, Expr::RowId { table: read, .. } if read == table);
                assert!(
                    row_id.as_ref().is_none_or(is_row_id_of_table),
                    "the row id of the row of a table is the read that name binding wrote"
                );
                fields.iter().for_each(assert_typed);
                return Ok(WalkControl::SkipChildren);
            }
        }
        let name: &'static str = node.into();
        assert!(
            is_typed_node(node),
            "the dialect's typer left the {name} node in a bound expression: {node}"
        );
        Ok(WalkControl::Continue)
    });
    assert!(checked.is_ok(), "the check of the nodes does not fail");
}

/// True when `node` is a kind of node that a typed expression can hold. The typer keeps some
/// core nodes, with typed operands: `m IS NULL` stays an [Expr::IsNull].
pub(in crate::translate) fn is_typed_node(node: &Expr) -> bool {
    match node {
        Expr::Typed(_)
        | Expr::Column { .. }
        | Expr::RowId { .. }
        | Expr::IsNull(_)
        | Expr::NotNull(_)
        | Expr::SubqueryResult { .. }
        | Expr::Register { .. } => true,
        Expr::Binary(_, operator, _) => {
            matches!(operator, ast::Operator::And | ast::Operator::Or)
        }
        Expr::Unary(operator, _) => matches!(operator, ast::UnaryOperator::Not),
        _ => false,
    }
}

/// Returns a copy of `call` with `levels_up` set to 0, so that the call matches when a subquery
/// holds it. Example: in `SELECT (SELECT count(t.x)) FROM t`, `count` belongs to the outer query.
fn aggregate_at_level_zero(call: &Expr) -> Expr {
    let mut call = call.clone();
    let Expr::Typed(typed) = &mut call else {
        unreachable!("a typed aggregate call is an Aggregate node");
    };
    let ast::Typed::Aggregate { levels_up, .. } = &mut **typed else {
        unreachable!("a typed aggregate call is an Aggregate node");
    };
    *levels_up = 0;
    call
}
