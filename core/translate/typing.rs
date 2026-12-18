//! The typing state of one statement, and the engine's calls into
//! [crate::dialect::StatementTyper].

use std::cell::RefCell;
use std::rc::Rc;

use rustc_hash::FxHashMap as HashMap;

use super::plan::{Plan, ResultSetColumn, SelectPlan, TableReferences};
use crate::ast::{self, Expr, TableInternalId};
use crate::dialect::{
    AssignKind, AssignTarget, CallShape, ChosenCall, ExprPlace, ResultListUse, StatementTyper,
    UnifyPlace,
};
use crate::schema::{BTreeTable, Column};
use crate::translate::expr::{walk_expr, WalkControl};
use crate::Result;

/// The typer of the statement, if its dialect has one. The forks of a resolver share it.
/// With no typer, each method does nothing.
#[derive(Debug, Clone)]
pub(crate) struct Typing(Option<Rc<StatementTyping>>);

impl Typing {
    /// Starts the typing of a statement whose names `catalog` resolves.
    pub(crate) fn start(catalog: &crate::translate::catalog::CatalogContext<'_>) -> Self {
        Self(catalog.typer_if_any().map(|typer| {
            Rc::new(StatementTyping::new(
                typer.statement_typer(catalog.search_order(), catalog.usage_role()),
            ))
        }))
    }

    /// Whether the statement has a typer. Ask only where the two paths split before any typed
    /// node exists. `scripts/lint/rules/` names each such place.
    pub(super) fn is_typed(&self) -> bool {
        self.0.is_some()
    }

    /// The typer, for code that holds a typed node or column.
    #[track_caller]
    pub(super) fn typed(&self) -> &StatementTyping {
        self.0
            .as_deref()
            .expect("only a typed statement has typed nodes and typed columns")
    }

    /// Panics with `what` when the statement has a typer.
    #[track_caller]
    pub(super) fn assert_untyped(&self, what: &str) {
        assert!(self.0.is_none(), "{what}");
    }

    /// Panics when the statement has a typer and `expr` needs SQLite code.
    pub(super) fn assert_no_engine_code(&self, expr: &Expr) {
        if self.0.is_some() {
            crate::translate::expr::assert_no_engine_code(expr);
        }
    }

    /// Fails with a typer: a stored value must go through [StatementTyping::assign].
    pub(super) fn refuse_engine_assignment(&self) -> Result<()> {
        match &self.0 {
            Some(_) => Err(crate::dialect::typer::not_wired(
                "a value that a column stores",
            )),
            None => Ok(()),
        }
    }

    /// [StatementTyping::keep_written_calls].
    pub(super) fn keep_written_calls(&self) {
        if let Some(typing) = &self.0 {
            typing.keep_written_calls();
        }
    }

    /// [StatementTyping::written_calls].
    pub(super) fn written_calls(&self) -> Vec<WrittenCall> {
        match &self.0 {
            Some(typing) => typing.written_calls(),
            None => Vec::new(),
        }
    }

    /// [StatementTyping::finish].
    pub(crate) fn finish(
        &self,
        expr: &mut Expr,
        place: ExprPlace,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => typing.finish(expr, place, tables),
            None => Ok(()),
        }
    }

    /// [StatementTyping::assign_to_column].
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

    /// [StatementTyping::assign_insert_value].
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

    /// [crate::translate::update::assign_set_values].
    pub(super) fn assign_set_values(
        &self,
        set: &mut ast::Set,
        tables: &TableReferences,
    ) -> Result<()> {
        match &self.0 {
            Some(typing) => crate::translate::update::assign_set_values(set, tables, typing),
            None => Ok(()),
        }
    }

    /// [StatementTyping::finish_result_list].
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

    /// [StatementTyping::finish_unevaluated_result_list].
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

    /// [StatementTyping::finish_result_exprs].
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

    /// [StatementTyping::value_type], or None with no typer.
    pub(super) fn value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
    ) -> Option<ast::ValueType> {
        self.0
            .as_deref()
            .map(|typing| typing.value_type(expr, tables))
    }

    /// [StatementTyping::schema_value_type], or None with no typer.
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

    /// [StatementTyping::bound_value_type], or None with no typer.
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

    /// Fails when a column that a star expands to has no type, as a named column does.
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

    /// Refuses a column that JOIN USING merges from several tables.
    pub(super) fn refuse_merged_columns(&self, columns: &[ast::ResultColumn]) -> Result<()> {
        let merges_tables = |column: &ast::ResultColumn| matches!(column, ast::ResultColumn::Expr(expr, _) if matches!(**expr, Expr::MergedColumn(_)));
        if self.0.is_some() && columns.iter().any(merges_tables) {
            // FIXME(pg-typer-hooks): see typed_using_equality. The merged
            // column of a FULL or RIGHT JOIN needs a typed COALESCE.
            return Err(crate::dialect::typer::not_wired(
                "a column that JOIN USING merges from several tables",
            ));
        }
        Ok(())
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

    /// Panics when the statement has a typer and `columns`, the result columns with no type,
    /// is not empty.
    pub(super) fn assert_engine_types_results(&self, columns: &[ResultSetColumn]) {
        assert!(
            self.0.is_none() || columns.is_empty(),
            "a typed statement's result column has no type"
        );
    }

    /// [StatementTyping::set_subquery_columns].
    pub(super) fn set_subquery_columns(&self, subquery_id: TableInternalId, plan: &Plan) {
        if let Some(typing) = &self.0 {
            typing.set_subquery_columns(subquery_id, plan);
        }
    }

    /// [StatementTyping::copy_subquery_columns].
    pub(super) fn copy_subquery_columns(
        &self,
        subquery_id: TableInternalId,
        copy_id: TableInternalId,
    ) {
        if let Some(typing) = &self.0 {
            typing.copy_subquery_columns(subquery_id, copy_id);
        }
    }

    /// Replaces the `left = right` of a JOIN USING with the dialect's comparison.
    pub(super) fn type_using_equality(
        &self,
        equality: &mut Expr,
        tables: &TableReferences,
    ) -> Result<()> {
        let Some(typing) = &self.0 else {
            return Ok(());
        };
        let written = std::mem::replace(equality, Expr::Literal(ast::Literal::Null));
        let Expr::Binary(left, ast::Operator::Equals, right) = written else {
            unreachable!("the comparison of a JOIN USING is written as an equality");
        };
        *equality = crate::translate::expand::typed_using_equality(*left, *right, tables, typing)?;
        Ok(())
    }

    /// The value of a column with no DEFAULT when the statement gives none. None with no typer.
    /// It is a NULL converted to the column type, so that a domain checks its constraints.
    pub(super) fn null_of_column(
        &self,
        column: &Column,
        resolver: &crate::translate::emitter::Resolver,
    ) -> Result<Option<Expr>> {
        match &self.0 {
            Some(_) => {
                let mut null = Expr::Literal(ast::Literal::Null);
                crate::translate::expr::bind_column_default(
                    &mut null,
                    crate::translate::expr::DefaultBind::Use,
                    column,
                    resolver,
                )?;
                Ok(Some(null))
            }
            None => Ok(None),
        }
    }

    /// [crate::translate::select::assign_insert_source].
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

    /// [crate::translate::collate::unify_values_columns].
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

    /// [crate::translate::collate::unify_compound_columns].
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

    /// [crate::translate::expand::declare_recursive_cte_columns].
    pub(super) fn declare_recursive_cte_columns(&self, non_recursive: &mut Plan) -> Result<()> {
        match &self.0 {
            Some(typing) => {
                crate::translate::expand::declare_recursive_cte_columns(non_recursive, typing)
            }
            None => Ok(()),
        }
    }

    /// [crate::translate::expand::unify_recursive_cte_columns].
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

    /// [StatementTyper::finish_statement], then sets the types of the parameters.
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
pub(crate) struct StatementTyping {
    typer: RefCell<Box<dyn StatementTyper>>,
    /// The result column types of each planned subquery expression.
    subquery_columns: RefCell<HashMap<TableInternalId, Vec<ast::ValueType>>>,
    /// The code of each aggregate call. Name binding makes it, because the planner does not
    /// know the argument types.
    aggregates: RefCell<Vec<(Expr, crate::sync::Arc<crate::dialect::DialectAggregate>)>>,
    /// The function that the typer chose for each call that the statement
    /// writes without a schema, with the written name and the number of
    /// written arguments. None when the statement does not keep them: only
    /// a statement that stores the text of its expressions does, to store
    /// the schema of each function with it
    /// ([crate::translate::stored_names::statement_with_call_schemas]).
    written_calls: RefCell<Option<Vec<WrittenCall>>>,
}

/// A call that a statement writes without a schema, and what the typer
/// resolved its name to: a function, or a type for the call form of a cast.
#[derive(Debug, Clone)]
pub(crate) struct WrittenCall {
    pub(crate) name: String,
    /// The number of arguments that the statement writes.
    pub(crate) args: usize,
    pub(crate) target: crate::dialect::CallTarget,
}

impl std::fmt::Debug for StatementTyping {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementTyping").finish_non_exhaustive()
    }
}

impl StatementTyping {
    pub(crate) fn new(typer: Box<dyn StatementTyper>) -> Self {
        Self {
            typer: RefCell::new(typer),
            subquery_columns: RefCell::default(),
            aggregates: RefCell::default(),
            written_calls: RefCell::default(),
        }
    }

    /// Starts to keep the function of each call that the statement writes
    /// without a schema.
    fn keep_written_calls(&self) {
        self.written_calls.borrow_mut().get_or_insert_default();
    }

    /// Whether the statement stores the schema of the function of each call
    /// that it writes without one.
    pub(super) fn keeps_written_calls(&self) -> bool {
        self.written_calls.borrow().is_some()
    }

    /// Keeps `call`, a call that the statement writes without a schema.
    pub(super) fn add_written_call(&self, call: WrittenCall) {
        self.written_calls
            .borrow_mut()
            .as_mut()
            .expect("the statement keeps its written calls")
            .push(call);
    }

    /// The calls of [Self::add_written_call], or nothing when the statement
    /// does not keep them.
    fn written_calls(&self) -> Vec<WrittenCall> {
        self.written_calls.borrow().clone().unwrap_or_default()
    }

    /// Keeps `aggregate`, the call site and the code of the aggregate call
    /// `call`, for the planner.
    pub(super) fn add_aggregate(
        &self,
        call: &Expr,
        aggregate: crate::sync::Arc<crate::dialect::DialectAggregate>,
    ) {
        self.aggregates
            .borrow_mut()
            .push((query_free_aggregate(call), aggregate));
    }

    /// The code that [Self::add_aggregate] kept for `call`.
    pub(super) fn aggregate(
        &self,
        call: &Expr,
    ) -> crate::sync::Arc<crate::dialect::DialectAggregate> {
        let call = query_free_aggregate(call);
        self.aggregates
            .borrow()
            .iter()
            .find(|(kept, _)| *kept == call)
            .map(|(_, aggregate)| aggregate.clone())
            .expect("name binding keeps the code of each aggregate call that it writes")
    }

    /// [StatementTyper::type_node].
    pub(super) fn type_node(
        &self,
        node: &mut Expr,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer
            .borrow_mut()
            .type_node(node, &self.bound_names(tables))
    }

    /// [StatementTyper::resolve_call].
    pub(super) fn call(
        &self,
        call: &mut Expr,
        shape: CallShape,
        tables: Option<&TableReferences>,
    ) -> Result<ChosenCall> {
        self.typer
            .borrow_mut()
            .resolve_call(call, shape, &self.bound_names(tables))
    }

    /// [StatementTyper::finish_expr], then asserts that only typed nodes are left.
    pub(crate) fn finish(
        &self,
        expr: &mut Expr,
        place: ExprPlace,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer
            .borrow_mut()
            .finish_expr(expr, place, &self.bound_names(tables))?;
        assert_typed(expr);
        Ok(())
    }

    /// [StatementTyper::coerce_to_column], then completes `expr` as a stored value.
    fn assign(
        &self,
        expr: &mut Expr,
        target: &AssignTarget<'_>,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        self.typer
            .borrow_mut()
            .coerce_to_column(expr, target, &self.bound_names(tables))?;
        self.finish(expr, ExprPlace::Stored, tables)
    }

    /// [StatementTyper::coerce_sql_body_to_result] for the body of an inlined SQL function.
    pub(super) fn function_result(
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

    /// [StatementTyper::make_sql_body_strict] for the body of an inlined strict SQL function.
    /// - `parameters`: the types of the Param nodes of `body`.
    pub(super) fn strict_function_body(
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

    /// Converts an INSERT value to the column's type. A value with no column is only completed,
    /// because the statement reports it as an error.
    pub(super) fn assign_insert_value(
        &self,
        value: &mut Expr,
        column: Option<&Column>,
        tables: Option<&TableReferences>,
    ) -> Result<()> {
        match column {
            Some(column) => self.assign_to_column(value, column, AssignKind::Insert, tables),
            None => self.finish(value, ExprPlace::Stored, tables),
        }
    }

    /// [StatementTyping::assign] for `expr`, a value that `column` stores.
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
        self.assign(expr, &target, tables)
    }

    /// [StatementTyper::unify]. Input `i` is bound to `tables[i]`.
    pub(super) fn unify(
        &self,
        inputs: &mut [&mut Expr],
        tables: &[Option<&TableReferences>],
        place: UnifyPlace,
    ) -> Result<ast::ValueType> {
        let names: Vec<BoundNames<'_>> = tables
            .iter()
            .map(|tables| self.bound_names(*tables))
            .collect();
        let contexts: Vec<&dyn ast::BoundTypes> = names
            .iter()
            .map(|names| names as &dyn ast::BoundTypes)
            .collect();
        self.typer.borrow_mut().unify(inputs, &contexts, place)
    }

    /// Completes each result column, then the list, and sets the type of each column.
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

    /// Completes the result list of an EXISTS query. `keep_evaluated_parts` replaces each part
    /// that is never evaluated with NULL, so that the typer checks no such part.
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
            self.finish(column, ExprPlace::Result, Some(tables))?;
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

    /// [StatementTyper::value_type].
    pub(super) fn value_type(
        &self,
        expr: &Expr,
        tables: Option<&TableReferences>,
    ) -> ast::ValueType {
        self.typer
            .borrow()
            .value_type(expr, &self.bound_names(tables))
    }

    /// The type of a bound expression. `self_table` is the table of a schema expression.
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
            } => Err(crate::dialect::typer::not_wired(
                "an argument that the statement computed before",
            )),
            _ => Ok(match self_table {
                Some(self_table) => self.schema_value_type(expr, tables, &self_table),
                None => self.value_type(expr, tables),
            }),
        }
    }

    /// [StatementTyper::function_columns] for a call in FROM.
    pub(super) fn function_columns(
        &self,
        call: &Expr,
        name: &str,
        alias: Option<&str>,
        columns: Option<&ast::TableCallColumns>,
        tables: Option<&TableReferences>,
    ) -> Result<(String, Vec<(String, ast::ValueType)>)> {
        self.typer
            .borrow()
            .function_columns(call, name, alias, columns, &self.bound_names(tables))
    }

    /// [Self::value_type] for a schema expression of `self_table`, whose own columns are bound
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

    /// [StatementTyper::recursive_column_type].
    pub(super) fn recursive_column_type(&self, non_recursive: ast::ValueType) -> ast::ValueType {
        self.typer.borrow().recursive_column_type(non_recursive)
    }

    /// [StatementTyper::check_recursive_column].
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

    /// Keeps the result column types of a subquery expression for the node that reads it.
    fn set_subquery_columns(&self, subquery_id: TableInternalId, plan: &Plan) {
        self.subquery_columns
            .borrow_mut()
            .insert(subquery_id, result_value_types(plan));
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

/// The column types that name binding found for an expression.
struct BoundNames<'a> {
    tables: Option<&'a TableReferences>,
    /// The table of the columns bound to [TableInternalId::SELF_TABLE], for a schema
    /// expression read after name binding.
    self_table: Option<&'a BTreeTable>,
    subquery_columns: &'a RefCell<HashMap<TableInternalId, Vec<ast::ValueType>>>,
}

impl ast::BoundTypes for BoundNames<'_> {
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
        self.subquery_columns
            .borrow()
            .get(&subquery_id)
            .expect("the subquery is planned before the node that reads it is typed")
            .clone()
    }
}

/// Panics when `expr` has a node that the typer must replace.
fn assert_typed(expr: &Expr) {
    let checked = walk_expr(expr, &mut |node: &Expr| -> Result<WalkControl> {
        let allowed = match node {
            Expr::Typed(_)
            | Expr::Column { .. }
            | Expr::IsNull(_)
            | Expr::NotNull(_)
            | Expr::SubqueryResult { .. }
            | Expr::Register { .. } => true,
            Expr::Binary(_, operator, _) => {
                matches!(operator, ast::Operator::And | ast::Operator::Or)
            }
            Expr::Unary(operator, _) => matches!(operator, ast::UnaryOperator::Not),
            _ => false,
        };
        let name: &'static str = node.into();
        assert!(
            allowed,
            "the dialect's typer left the {name} node in a bound expression: {node}"
        );
        Ok(WalkControl::Continue)
    });
    assert!(checked.is_ok(), "the check of the nodes does not fail");
}

/// `call` with `levels_up` 0, so that a copy of the call in another query matches it.
fn query_free_aggregate(call: &Expr) -> Expr {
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
