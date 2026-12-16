//! Type the expressions of a statement as core binds their names.

use std::sync::Arc;
use turso_core::schema::Schema;
use turso_core::{ast, Connection, Result, SymbolTable};
use turso_pg_parser::ParseError;
use turso_pg_typing::catalog::{Column, Relation};
use turso_pg_typing::resolve::Catalog as ResolverCatalog;
use turso_pg_typing::resolve::{ProcRow, TypeRow};
use turso_pg_typing::{Builtins, Catalog, Error, Kind, TypedExpr};

use crate::function_resolution::resolve_error;
use crate::resolve::PgCatalog;
use std::{cell::RefCell, collections::BTreeMap};
use turso_core::dialect::{
    BindOperand, BoundColumns, StatementTypes, StatementTyping, SubqueryOrigin,
};
use turso_pg_typing::{Analysis, Arm, BoundStatement, Inputs, Place, TypedQuery, Typer};

/// ADD CHECK has no result signature. Its predicate already refers to
/// the exact table and column numbers that core will check on each write.
pub(crate) fn check_constraint(
    conn: &Arc<Connection>,
    expr: &ast::Expr,
    table: &turso_core::schema::Table,
) -> Result<()> {
    let catalog = SessionCatalog::new(conn)?;
    let bound = RefCell::new(bound_table(&catalog, table)?);
    Typer::new(
        &catalog,
        Inputs {
            read_literal: Some(&catalog),
            ..Default::default()
        },
        &RefCell::default(),
        &bound,
    )
    .check_constraint(&mut expr.clone())
    .map_err(analysis_error)
}

/// The engine persists the SQL of an index. Bind it to the same
/// implementations as a query each time core loads its definition.
pub(crate) fn bind_index_expression(
    expr: &mut ast::Expr,
    table: &turso_core::schema::Table,
    predicate: bool,
    schema: &Schema,
    syms: &SymbolTable,
) -> Result<()> {
    if !predicate && matches!(expr, ast::Expr::Column { .. }) {
        return Ok(());
    }
    // FIXME(pg-stored-expr): The engine parser reads the SQL of an
    // index without CallBinding. The stored operator tree would keep it.
    turso_core::walk_expr_mut(expr, &mut |e| {
        if let ast::Expr::FunctionCall {
            name, schema_expr, ..
        } = e
        {
            if schema_expr.operator.is_none() {
                let operator = match name.as_str() {
                    "~~*" => "~~*",
                    "array_contains_all" => "@>",
                    "array_overlap" => "&&",
                    _ => return Ok(turso_core::WalkControl::Continue),
                };
                schema_expr.operator = Some(operator.into());
            }
        }
        Ok(turso_core::WalkControl::Continue)
    })?;
    let catalog = SessionCatalog::from_schema(
        CatalogSource::Stored(schema),
        Builtins.search_path().to_vec(),
    )?;
    let bound = RefCell::new(bound_table(&catalog, table)?);
    let params = RefCell::default();
    let typer = Typer::new(&catalog, Inputs::default(), &params, &bound);
    if predicate {
        typer.predicate(expr)
    } else {
        typer.typed(expr)
    }
    .map_err(analysis_error)?;
    lower_expression(schema, syms, expr, &params.into_inner())
}

fn bound_table(
    catalog: &SessionCatalog<'_>,
    table: &turso_core::schema::Table,
) -> Result<BoundStatement> {
    let mut bound = BoundStatement::default();
    let columns = table
        .columns()
        .iter()
        .map(|c| catalog.column(table.name(), c))
        .collect::<Result<_>>()?;
    bound.tables.insert(
        ast::TableInternalId::SELF_TABLE.into(),
        (
            0,
            Relation {
                name: table.name().into(),
                columns,
                ..Default::default()
            },
        ),
    );
    Ok(bound)
}

/// Resolve written calls before core inlines them. The schema stores SQL,
/// so recover its annotations on load using the stored qualified names.
pub(crate) fn bind_column_default(
    expr: &mut ast::Expr,
    column: &turso_core::schema::Column,
    conn: Option<&Arc<Connection>>,
    schema: &Schema,
    syms: &SymbolTable,
) -> Result<()> {
    let catalog = match conn {
        Some(conn) => SessionCatalog::new(conn)?,
        None => SessionCatalog::from_schema(
            CatalogSource::Stored(schema),
            Builtins.search_path().to_vec(),
        )?,
    };
    // The table and its serial sequences do not have catalog rows yet.
    // Resolve the assignment here and leave input to the bound default.
    let target = catalog.column("DEFAULT", column)?;
    let params = RefCell::default();
    let bound = RefCell::default();
    let typer = Typer::new(&catalog, Inputs::default(), &params, &bound);
    typer
        .assigned(expr, &target, true)
        .map_err(analysis_error)?;
    lower_expression(schema, syms, expr, &params.into_inner())
}

/// The type that a column declared as `name` has: the built-in type that
/// tursopg registers under that name.
pub(crate) fn declared_type(name: &str) -> Option<ast::DialectType> {
    let oid = RegisteredNames.type_oid(name)?;
    Some(ast::DialectType {
        id: ast::TypeId(oid),
        modifier: ast::TypeMod::NONE,
    })
}

/// The PostgreSQL catalog, where a type name is found as tursopg registers
/// it. The translator writes the names of the registered types, such as
/// bigint, not the pg_type names, such as int8.
struct RegisteredNames;

#[turso_macros::delegate(to = Builtins)]
impl Catalog for RegisteredNames {
    fn type_oid(&self, name: &str) -> Option<u32> {
        let oid = crate::catalog::registered_type_oid(&name.to_lowercase())?;
        Some(u32::try_from(oid).expect("a built-in type oid fits in 32 bits"))
    }
}

#[turso_macros::delegate(to = PgCatalog)]
impl ResolverCatalog for RegisteredNames {}

pub(crate) fn begin_statement(
    conn: &Arc<Connection>,
    stmt: &ast::Stmt,
) -> Result<Option<Box<dyn StatementTyping>>> {
    if !matches!(
        stmt,
        ast::Stmt::Select(_)
            | ast::Stmt::Insert { .. }
            | ast::Stmt::Delete { .. }
            | ast::Stmt::Update(_)
            | ast::Stmt::CreateTable {
                body: ast::CreateTableBody::AsSelect(_),
                ..
            }
    ) {
        return Ok(None);
    }
    Ok(Some(Box::new(Statement {
        catalog: SessionCatalog::new(conn)?,
        connection: conn.clone(),
        state: RefCell::new(State::new(stmt)),
        bound: RefCell::default(),
        params: Default::default(),
    })))
}

struct Statement {
    catalog: SessionCatalog<'static>,
    connection: Arc<Connection>,
    state: RefCell<State>,
    bound: RefCell<BoundStatement>,
    params: RefCell<BTreeMap<u32, u32>>,
}

#[derive(Default)]
struct State {
    queries: Vec<Query>,
    completed: TypedQuery,
    returning: Arm,
    insert: Vec<Column>,
    set_values: std::collections::VecDeque<usize>,
    dml: bool,
    execution_error: Option<turso_core::LimboError>,
    missing_input: Option<i64>,
}

impl State {
    fn current_arm(&mut self) -> &mut Arm {
        self.queries
            .last_mut()
            .map_or(&mut self.returning, |q| &mut q.arm)
    }

    fn new(stmt: &ast::Stmt) -> Self {
        Self {
            dml: matches!(
                stmt,
                ast::Stmt::Insert { .. } | ast::Stmt::Delete { .. } | ast::Stmt::Update(_)
            ),
            ..Default::default()
        }
    }
}

#[derive(Default)]
struct Query {
    compound: bool,
    insert: bool,
    arm: Arm,
    left: TypedQuery,
}

fn analysis_error(error: Error) -> turso_core::LimboError {
    match error {
        Error::Rejected(e) => resolve_error(&e),
        Error::Unsupported(reason) => {
            crate::error::not_supported(format!("query analysis ({reason:?})"))
        }
    }
}

impl Statement {
    fn signature(&self, result: Analysis) -> StatementTypes {
        let signature = StatementTypes {
            parameters: result.parameters.clone(),
            results: result.query.targets.iter().map(|e| e.ty).collect(),
        };
        signature
    }

    fn check_execution(&self) -> Result<()> {
        if let Some(error) = self.state.borrow_mut().execution_error.take() {
            return Err(error);
        }
        if let Some(oid) = self.state.borrow().missing_input {
            return Err(crate::error::not_supported(format!(
                "input of type {}",
                Builtins.format_type_name(oid)
            )));
        }
        Ok(())
    }

    fn analysis(&self) -> std::result::Result<Analysis, Error> {
        let mut state = self.state.borrow_mut();
        let State {
            returning,
            completed,
            dml,
            ..
        } = &mut *state;
        let typer = self.typer();
        let query = if *dml {
            let names = vec![String::new(); returning.query.targets.len()];
            returning.output = true;
            typer.finish_arm(std::mem::take(returning), names)?
        } else {
            std::mem::take(completed)
        };
        typer.finish(query)
    }

    fn typer(&self) -> Typer<'_> {
        Typer::new(
            &self.catalog,
            Inputs {
                read_literal: Some(&self.catalog),
                ..Default::default()
            },
            &self.params,
            &self.bound,
        )
    }

    fn with_arm(
        &self,
        bind: &mut BindOperand<'_>,
        resolve: impl FnOnce(&mut Typer<'_>, &mut Arm) -> Result<()>,
    ) -> Result<()> {
        let bind = RefCell::new(bind);
        let operand = |expr: &mut ast::Expr| {
            bind.borrow_mut()(expr).map_err(|error| {
                let report = crate::error::ErrorReport::from(&error);
                Error::Rejected(turso_pg_typing::resolve::ResolveError::Analysis {
                    code: report.sqlstate,
                    step: report.message,
                })
            })
        };
        let mut typer = self.typer();
        typer.bind_operand = Some(&operand);
        // Planning a subquery reenters this statement. Release the parent
        // borrow before the first operand that can start another SELECT.
        let mut arm = std::mem::take(self.state.borrow_mut().current_arm());
        resolve(&mut typer, &mut arm)?;
        *self.state.borrow_mut().current_arm() = arm;
        Ok(())
    }

    fn target_column(&self, table: &turso_core::schema::Table, index: usize) -> Result<Column> {
        if index == turso_core::schema::ROWID_SENTINEL {
            return Ok(Column::rowid());
        }
        let column = &table.columns()[index];
        self.catalog.column(table.name(), column)
    }

    fn descriptor(
        &self,
        table: &turso_core::schema::Table,
        id: ast::TableInternalId,
        context: &dyn BoundColumns,
    ) -> Result<Relation> {
        let name = table.name();
        let mut relation = Relation {
            name: name.into(),
            ..Default::default()
        };
        // FIXME(pg-catalog): Some virtual catalogs omit or reorder columns.
        // Match pg_attribute by name until all catalogs use overlays that
        // declare the PostgreSQL types. Then use the bound columns directly.
        let class = turso_pg_catalog::PG_CLASS
            .iter()
            .find(|r| matches!(table, turso_core::schema::Table::Virtual(_)) && r.relname == name);
        for (idx, c) in table.columns().iter().enumerate() {
            let column_name = c.name.as_str();
            let column = if matches!(table, turso_core::schema::Table::FromClauseSubquery(_)) {
                let ty = context.column_type(id, idx).ok_or_else(|| {
                    crate::error::not_supported(format!(
                        "untyped query output {name}.{column_name}"
                    ))
                })?;
                Column {
                    name: column_name.into(),
                    ty,
                    collation: 0,
                }
            } else if let Some(a) = class.and_then(|class| {
                turso_pg_catalog::PG_ATTRIBUTE.iter().find(|a| {
                    a.attrelid == class.oid && a.attname == column_name && !a.attisdropped
                })
            }) {
                Column {
                    name: column_name.into(),
                    ty: ast::DialectType {
                        id: ast::TypeId(a.atttypid),
                        modifier: ast::TypeMod(a.atttypmod),
                    },
                    collation: a.attcollation,
                }
            } else {
                self.catalog.column(name, c)?
            };
            relation.columns.push(column);
        }
        if let Some(t) = table.btree() {
            relation.primary_key = t
                .primary_key_columns
                .iter()
                .filter_map(|(name, _)| relation.columns.iter().position(|c| c.name == *name))
                .collect();
        }
        Ok(relation)
    }
}

impl StatementTyping for Statement {
    fn execution_error(&self, depth: usize, error: turso_core::LimboError) -> Result<()> {
        use turso_pg_parser::sqlstate::{
            SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_UNDEFINED_FUNCTION,
        };
        // The source call already has a signature. A missing operator or
        // function at this point is a missing engine implementation.
        let error = match crate::error::sqlstate(&error) {
            SQLSTATE_FEATURE_NOT_SUPPORTED => error,
            SQLSTATE_UNDEFINED_FUNCTION if matches!(error, turso_core::LimboError::Dialect(_)) => {
                crate::error::not_supported("execution of the selected overload")
            }
            _ => return Err(error),
        };
        // A subquery generated for the implementation may have failed.
        // Finish typing the caller so its SQL errors still take priority.
        let mut state = self.state.borrow_mut();
        state.queries.truncate(depth);
        state.execution_error.get_or_insert(error);
        Ok(())
    }
    fn has_execution_error(&self) -> bool {
        self.state.borrow().execution_error.is_some()
    }
    fn table_function(
        &self,
        id: ast::TableInternalId,
        table: &turso_core::schema::Table,
        args: &mut [Box<ast::Expr>],
        bind: &mut BindOperand<'_>,
    ) -> Result<()> {
        let name = turso_pg_parser::translator::written_table_function(table.name());
        for arg in args.iter_mut() {
            self.expression(arg, SubqueryOrigin::ExprWithoutFromClause, false, bind)?;
        }
        let mut state = self.state.borrow_mut();
        let arm = state.current_arm();
        if table.name() == "json_each" {
            // The recordset translator reads the JSON document from
            // value and the name of its kind from type. This scan is
            // internal. User calls of json_each scan pg_json_each.
            let mut columns = vec![];
            for (column, oid) in [("key", 23), ("value", 114), ("type", 25)] {
                columns.push(Column {
                    name: column.into(),
                    ty: ast::DialectType {
                        id: ast::TypeId(oid),
                        modifier: ast::TypeMod::NONE,
                    },
                    collation: Builtins.pg_type(i64::from(oid)).unwrap().collation,
                });
            }
            let relation = Relation {
                name: table.name().into(),
                columns,
                ..Default::default()
            };
            self.bound
                .borrow_mut()
                .tables
                .insert(id.into(), (0, relation));
            return Ok(());
        }
        let Some(name) = name else { return Ok(()) };
        let typer = self.typer();
        let clauses = &mut arm.query.clauses;
        let values = clauses.split_off(clauses.len() - args.len());
        let mut relation = Relation {
            name: name.into(),
            ..Default::default()
        };
        // transformRangeFunction expands a multi-argument unnest into one
        // independently resolved call per array.
        if name == "unnest" {
            for value in values {
                clauses.push(
                    typer
                        .project_call(&mut relation, vec![value])
                        .map_err(analysis_error)?,
                );
            }
        } else {
            clauses.push(
                typer
                    .project_call(&mut relation, values)
                    .map_err(analysis_error)?,
            );
        }
        for (col, physical) in relation.columns.iter_mut().zip(table.columns()) {
            col.name.clone_from(&physical.name);
        }
        self.bound
            .borrow_mut()
            .tables
            .insert(id.into(), (0, relation));
        Ok(())
    }

    fn check_order(&self, expr: &ast::Expr) -> Result<()> {
        if matches!(expr, ast::Expr::Literal(ast::Literal::Keyword(word)) if turso_pg_parser::role_keyword::RoleKeyword::from_word(word).is_some())
        {
            return Ok(());
        }
        if let ast::Expr::Literal(value) = expr {
            if !matches!(value,ast::Literal::Numeric(n) if n.parse::<i32>().is_ok() && n!="-2147483648")
            {
                return Err(crate::sqlstate_error(
                    "42601",
                    "non-integer constant in sort key",
                    None,
                ));
            }
        }
        Ok(())
    }
    fn invalid_compound_order(&self, expr: &ast::Expr) -> Result<()> {
        let state = match expr {
            ast::Expr::Id(_) => "42703",
            ast::Expr::Qualified(..) | ast::Expr::DoublyQualified(..) => "42P01",
            _ => "0A000",
        };
        Err(crate::sqlstate_error(
            state,
            "invalid ORDER BY of a set operation",
            None,
        ))
    }
    fn same_target(&self, left: usize, right: usize) -> bool {
        let state = self.state.borrow();
        let targets = &state.queries.last().unwrap().arm.query.targets;
        targets[left] == targets[right]
    }
    fn order_target(&self, index: usize) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let arm = state.current_arm();
        self.typer()
            .order_target(arm, index)
            .map_err(analysis_error)
    }
    fn sort_key_indexes(&self) -> Vec<usize> {
        let state = self.state.borrow();
        let arm = &state.queries.last().unwrap().arm;
        let clauses = &arm.query.clauses;
        arm.sort_keys
            .iter()
            .enumerate()
            .map(|(i, &key)| {
                arm.sort_keys[..i]
                    .iter()
                    .position(|&prev| clauses[prev] == clauses[key])
                    .unwrap_or(i)
            })
            .collect()
    }
    fn query_depth(&self) -> usize {
        self.state.borrow().queries.len()
    }
    fn insert_columns(&self, table: &turso_core::schema::Table, columns: &[usize]) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        let mut state = self.state.borrow_mut();
        for &index in columns {
            if !seen.insert(index) {
                return Err(crate::sqlstate_error(
                    "42701",
                    "duplicate INSERT column",
                    None,
                ));
            }
            state.insert.push(self.target_column(table, index)?);
        }
        Ok(())
    }
    fn insert_default(&self, position: usize) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let State {
            insert,
            returning,
            queries,
            ..
        } = &mut *state;
        let col = insert
            .get(position)
            .ok_or_else(|| crate::sqlstate_error("42601", "too many INSERT values", None))?;
        let value = self
            .typer()
            .assigned(&mut ast::Expr::Default, col, false)
            .map_err(analysis_error)?;
        match queries.last_mut() {
            Some(q) => q.arm.query.targets.push(value),
            None => returning.query.clauses.push(value),
        }
        Ok(())
    }

    fn update_column(
        &self,
        table: &turso_core::schema::Table,
        index: usize,
        duplicate: bool,
        default: bool,
    ) -> Result<()> {
        let col = self.target_column(table, index)?;
        if duplicate {
            return Err(crate::sqlstate_error(
                "42601",
                format!("column \"{}\" specified more than once in UPDATE", col.name),
                None,
            ));
        }
        let mut state = self.state.borrow_mut();
        let State {
            returning,
            set_values,
            ..
        } = &mut *state;
        let typer = self.typer();
        let clauses = &mut returning.query.clauses;
        // DEFAULT has no operands to bind. Its type comes from the target.
        if default {
            clauses.push(
                typer
                    .assigned(&mut ast::Expr::Default, &col, false)
                    .map_err(analysis_error)?,
            );
        } else {
            let idx = set_values
                .pop_front()
                .ok_or_else(|| crate::error::not_supported("multi-column assignment"))?;
            clauses[idx] = typer
                .assign(clauses[idx].clone(), &col)
                .map_err(analysis_error)?;
        }
        Ok(())
    }

    fn start_query(&self, compound: bool, insert: bool) {
        self.state.borrow_mut().queries.push(Query {
            compound,
            insert,
            ..Default::default()
        });
    }
    fn start_arm(&self, select: &ast::OneSelect, order_by: &[ast::SortedColumn]) {
        let mut state = self.state.borrow_mut();
        let q = state.queries.last_mut().unwrap();
        q.left = std::mem::take(&mut q.arm.query);
        q.arm = Arm::new(select, order_by);
        q.arm.insert = q.insert && !q.compound;
        q.arm.output = !q.compound && !q.insert;
    }

    fn column(&self, table: ast::TableInternalId, context: &dyn BoundColumns) -> Result<()> {
        let (source, depth) = context
            .source(table)
            .ok_or_else(|| crate::error::not_supported("unbound table"))?;
        let id = usize::from(table);
        let mut bound = self.bound.borrow_mut();
        if let Some(kind) = context.join_type(table) {
            bound.joins.insert(id, kind);
        }
        if let Some((d, _)) = bound.tables.get_mut(&id) {
            *d = depth;
        } else {
            bound
                .tables
                .insert(id, (depth, self.descriptor(source, table, context)?));
        }
        Ok(())
    }

    fn expression(
        &self,
        expr: &mut ast::Expr,
        place: SubqueryOrigin,
        insert_value: bool,
        bind: &mut BindOperand<'_>,
    ) -> Result<()> {
        use SubqueryOrigin::*;
        let mut state = self.state.borrow_mut();
        let is_select = !state.queries.is_empty();
        // UPDATE FROM binds SET as a SELECT list. In INSERT that scope
        // belongs to the conflict target, which supplies no SET value.
        let assignment = !is_select
            && !insert_value
            && (matches!(place, DmlSet) || state.insert.is_empty() && matches!(place, SelectList));
        let place = match place {
            SelectList if is_select => Place::Target,
            SelectWhere | DmlWhere => Place::Predicate,
            SelectHaving => Place::Having,
            SelectOrderBy => Place::Order,
            SelectGroupBy => Place::Group,
            SelectLimitOffset => Place::Limit,
            DmlReturning => Place::Returning,
            DmlSet if insert_value => Place::Insert,
            _ => Place::Assignment,
        };
        let start = state.current_arm().query.clauses.len();
        drop(state);
        self.with_arm(bind, |typer, arm| {
            typer
                .analyze_bound(arm, place, expr)
                .map_err(analysis_error)
        })?;
        if assignment {
            let mut state = self.state.borrow_mut();
            let end = state.current_arm().query.clauses.len();
            state.set_values.extend(start..end);
        }
        Ok(())
    }

    fn lower_expression(&self, expr: &mut ast::Expr) -> Result<()> {
        lower_expression(
            &self.connection.current_schema(),
            &self.connection.syms.read(),
            expr,
            &self.params.borrow(),
        )
    }

    fn window_definitions(&self, expr: &mut ast::Expr, bind: &mut BindOperand<'_>) -> Result<()> {
        self.with_arm(bind, |typer, arm| {
            turso_core::walk_expr_mut(expr, &mut |e| {
                if let ast::Expr::FunctionCall { filter_over, .. }
                | ast::Expr::FunctionCallStar { filter_over, .. } = e
                {
                    if let Some(ast::Over::Window(w)) = filter_over.over_clause.as_deref_mut() {
                        arm.query
                            .clauses
                            .extend(typer.window(w).map_err(analysis_error)?);
                        return Ok(turso_core::WalkControl::SkipChildren);
                    }
                }
                Ok(turso_core::WalkControl::Continue)
            })?;
            Ok(())
        })
    }

    fn finish_arm(
        &self,
        signature: &mut StatementTypes,
        names: Vec<String>,
        sources: &[(ast::TableInternalId, &str, &str)],
    ) -> Result<Vec<ast::DialectType>> {
        let mut state = self.state.borrow_mut();
        let State {
            queries,
            insert,
            dml,
            ..
        } = &mut *state;
        let q = queries.last_mut().unwrap();
        let width = q.arm.values;
        q.arm.query.set_sources(sources);
        let typer = self.typer();
        let mut result = typer
            .finish_arm(std::mem::take(&mut q.arm), names)
            .map_err(analysis_error)?;
        let types = result.targets.iter().map(|e| e.ty).collect();
        if q.insert && !q.compound && width.is_none() {
            assign_insert_row(&typer, &mut result.targets, insert)?;
        }
        // A compound query must first combine its arms. A nested query
        // can still get parameter types from its parent.
        if !q.compound && queries.len() == 1 && !*dml {
            let result = typer.finish(result).map_err(analysis_error)?;
            *signature = self.signature(result);
        } else {
            queries.last_mut().unwrap().arm.query = result;
        }
        Ok(types)
    }
    fn combine(&self, op: ast::CompoundOperator) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let State { queries, .. } = &mut *state;
        let q = queries.last_mut().unwrap();
        self.typer()
            .combine(&mut q.left, std::mem::take(&mut q.arm.query), op)
            .map_err(analysis_error)?;
        q.arm.query = std::mem::take(&mut q.left);
        Ok(())
    }
    fn finish_query(&self, signature: &mut StatementTypes) -> Result<Vec<ast::DialectType>> {
        let mut state = self.state.borrow_mut();
        let q = state.queries.pop().unwrap();
        let mut result = q.arm.query;
        let types = if q.compound {
            result.targets.iter().map(|e| e.ty).collect()
        } else {
            vec![]
        };
        if q.insert {
            let State {
                returning, insert, ..
            } = &mut *state;
            let typer = self.typer();
            // The set operation supplies one row type. Its arms, including
            // VALUES, must resolve their own types before assignment.
            if q.compound {
                assign_insert_row(&typer, &mut result.targets, insert)?;
            }
            returning
                .query
                .add_source(&typer, result)
                .map_err(analysis_error)?;
        } else {
            state.completed = result;
        }
        if state.queries.is_empty() && !state.dml {
            drop(state);
            if q.compound {
                *signature = self.finish()?;
            } else {
                self.check_execution()?;
            }
        }
        Ok(types)
    }

    fn lower_limit(&self, expr: &mut ast::Expr, offset: bool) {
        turso_pg_parser::translator::PostgreSQLTranslator::lower_limit(expr, offset);
    }
    fn values_row(&self) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let State {
            insert,
            returning,
            queries,
            ..
        } = &mut *state;
        // PostgreSQL transforms every expression in a row before assigning
        // target types. The next row can use parameters resolved by this one.
        let Some(query) = queries.last_mut() else {
            return assign_insert_row(&self.typer(), &mut returning.query.clauses, insert);
        };
        let arm = &mut query.arm;
        let end = arm.query.targets.len();
        let width = end - arm.row_start;
        if arm.row_start != 0 && arm.values != Some(width) {
            return Err(crate::sqlstate_error("42601", "VALUES width", None));
        }
        if arm.insert {
            assign_insert_row(
                &self.typer(),
                &mut arm.query.targets[arm.row_start..],
                insert,
            )?;
        }
        arm.values = Some(width);
        arm.row_start = end;
        Ok(())
    }
    fn group_target(&self, index: usize) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let State { queries, .. } = &mut *state;
        self.typer()
            .group_target(&mut queries.last_mut().unwrap().arm, index)
            .map_err(analysis_error)
    }
    fn recursive(&self, id: ast::TableInternalId, operator: ast::CompoundOperator) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let State { completed, .. } = &mut *state;
        let mut union = self
            .bound
            .borrow_mut()
            .subqueries
            .remove(&usize::from(id))
            .unwrap();
        self.typer()
            .combine(&mut union, std::mem::take(completed), operator)
            .map_err(analysis_error)?;
        *completed = union;
        let initial = &self.bound.borrow().tables[&usize::from(id)].1;
        assert_eq!(initial.columns.len(), completed.targets.len());
        for (column, result) in initial.columns.iter().zip(&completed.targets) {
            if column.ty != result.ty {
                return Err(crate::sqlstate_error(
                    "42804",
                    "recursive column type",
                    None,
                ));
            }
            if column.collation != result.collation {
                return Err(crate::sqlstate_error(
                    "42P21",
                    "recursive column collation",
                    None,
                ));
            }
        }
        Ok(())
    }
    fn subquery(&self, id: ast::TableInternalId, exists: bool) {
        let mut state = self.state.borrow_mut();
        let q = std::mem::take(&mut state.completed);
        // Core can discard the targets of EXISTS. In that case, execution
        // cannot catch a literal that needs an unavailable input function.
        if exists && state.missing_input.is_none() {
            state.missing_input = q.targets.iter().find_map(|t| self.catalog.missing_input(t));
        }
        self.bound.borrow_mut().subqueries.insert(id.into(), q);
    }

    fn copy_subquery(&self, source: ast::TableInternalId, target: ast::TableInternalId) {
        let queries = &mut self.bound.borrow_mut().subqueries;
        let query = queries[&usize::from(source)].clone();
        queries.insert(target.into(), query);
    }

    fn record_source(
        &self,
        id: ast::TableInternalId,
        table: &turso_core::schema::Table,
        recursive: bool,
    ) -> Result<()> {
        let mut state = self.state.borrow_mut();
        let mut source = std::mem::take(&mut state.completed);
        let parent = state.current_arm();
        // Core applies the column aliases of a CTE or view to the table.
        let mut columns: Vec<_> = table
            .columns()
            .iter()
            .zip(&source.targets)
            .map(|(c, e)| Column {
                name: c.name.clone(),
                ty: e.ty,
                collation: e.collation,
            })
            .collect();
        if recursive {
            let typer = self.typer();
            for column in &mut columns {
                typer.recursive_column(column).map_err(analysis_error)?;
            }
        }
        let relation = Relation {
            name: table.name().into(),
            columns,
            record_fields: std::mem::take(&mut source.record_fields),
            ..Default::default()
        };
        self.bound
            .borrow_mut()
            .tables
            .insert(id.into(), (0, relation));
        if recursive {
            self.bound.borrow_mut().subqueries.insert(id.into(), source);
            return Ok(());
        }
        parent
            .query
            .add_source(&self.typer(), source)
            .map_err(analysis_error)
    }

    fn column_types(&self, types: &[ast::DialectType]) -> Result<Vec<ast::Type>> {
        let schema = self.connection.current_schema();
        types
            .iter()
            .map(|&ty| {
                let (registered, array_dimensions) = crate::typing::registered_type(ty.id, &schema)
                    .ok_or_else(|| crate::error::not_supported(format!("type {}", ty.id.0)))?;
                Ok(ast::Type {
                    name: registered.stored_name().to_owned(),
                    size: crate::pg_type::column_size(ty)?,
                    array_dimensions,
                })
            })
            .collect()
    }
    fn finish(&self) -> Result<StatementTypes> {
        let result = self.analysis().map_err(analysis_error)?;
        let signature = self.signature(result);
        self.check_execution()?;
        Ok(signature)
    }
}

fn assign_insert_row(typer: &Typer<'_>, row: &mut [TypedExpr], columns: &[Column]) -> Result<()> {
    for (index, value) in row.iter_mut().enumerate() {
        let col = columns
            .get(index)
            .ok_or_else(|| crate::sqlstate_error("42601", "too many INSERT values", None))?;
        *value = typer.assign(value.clone(), col).map_err(analysis_error)?;
    }
    Ok(())
}

/// Read argument types before replacing columns and subqueries with
/// their execution forms. An engine argument has no source binding.
fn lower_expression(
    schema: &Schema,
    syms: &SymbolTable,
    expr: &mut ast::Expr,
    params: &BTreeMap<u32, u32>,
) -> Result<()> {
    use ast::Expr;
    use turso_pg_parser::translator::PostgreSQLTranslator;
    let mut input = None;
    if let Expr::FunctionCall {
        name,
        args,
        schema_expr,
        within_group,
        filter_over,
        ..
    } = expr
    {
        if schema_expr.function == Some(ast::FunctionId(turso_pg_parser::translator::PG_TYPEOF_OID))
        {
            input = args[0].dialect_type();
        }
        if let Some(id) = schema_expr.function {
            // Core handles input conversion for its built-in functions and
            // for parameters substituted into the body of an SQL function.
            if schema_expr.operator_id.is_none()
                && within_group.is_empty()
                && !crate::procs::proc_with_oid(i64::from(id.0))
                    .is_some_and(|row| crate::procs::is_resolved(row.name))
                && filter_over.over_clause.is_none()
            {
                for arg in args {
                    lower_core_argument(arg);
                }
            }
        } else if let Some(result) = schema_expr.result.filter(|_| name.as_str() == "array") {
            if matches!(result.id.0, 22 | 30) {
                return Err(crate::error::not_supported(
                    "a cast of an ARRAY constructor to a vector",
                ));
            }
            if args
                .iter()
                .any(|arg| arg.dialect_type().is_some_and(|t| t.id.0 == 1700))
            {
                return Err(crate::error::not_supported("function array(numeric)"));
            }
            schema_expr.lowered = true;
        }
    }
    ast::for_each_child_mut(expr, &mut |child| {
        lower_expression(schema, syms, child, params)
    })?;
    // Matching an ORDER BY key depends on whether NULLS LAST was
    // explicit. Apply the default only after the typer records the key.
    if let Expr::FunctionCall { filter_over, .. } | Expr::FunctionCallStar { filter_over, .. } =
        expr
    {
        if let Some(ast::Over::Window(window)) = filter_over.over_clause.as_deref_mut() {
            for term in &mut window.order_by {
                term.nulls.get_or_insert_with(|| {
                    PostgreSQLTranslator::postgres_default_nulls_order(
                        term.order.unwrap_or(ast::SortOrder::Asc),
                    )
                });
            }
        }
    }

    match expr {
        Expr::Resolved { expr: child, ty } => {
            let mut inner = std::mem::take(child);
            lower(&mut inner, *ty).map_err(crate::error::sql_parse_error)?;
            turso_pg_parser::translator::lower_row_null_test(&mut inner);
            *expr = *inner;
        }
        Expr::Cast {
            binding: Some(binding),
            expr: operand,
            type_name: Some(_),
        } if matches!(binding.result.id.0, 20 | 21 | 23) => {
            if let Some(function) = binding
                .function
                .filter(|&id| syms.resolve_function_id(id, 1).is_some())
            {
                *expr = Expr::typed_call(
                    function,
                    vec![std::mem::take(operand)],
                    binding.result.id,
                    None,
                );
            } else if binding.source == binding.result
                && matches!(
                    &**operand,
                    Expr::Column { .. }
                        | Expr::Parameter(_)
                        | Expr::TypedCall { .. }
                        | Expr::TypedConst { .. }
                )
            {
                *expr = *std::mem::take(operand);
            }
        }
        Expr::FunctionCall {
            schema_expr,
            within_group,
            ..
        } if !schema_expr.lowered => {
            if let (Some(id), Some(result)) = (schema_expr.function, schema_expr.result) {
                if schema_expr.operator_id.is_some() {
                    lower_operator(expr);
                } else {
                    if !within_group.is_empty()
                        && matches!(Builtins.aggregate(id.0), Some(('h', _)))
                    {
                        return Err(crate::error::not_supported("hypothetical-set aggregate"));
                    }
                    schema_expr.syntax = None;
                    lower_function(expr, id.0, input, result)
                        .map_err(crate::error::sql_parse_error)?;
                }
            } else if schema_expr.field_notation {
                return Err(crate::error::not_supported("composite field selection"));
            }
        }
        Expr::TypedCall {
            operator: Some((_, syntax)),
            function,
            args,
            argument_types,
            ..
        } => {
            if syms.resolve_function_id(*function, args.len()).is_some() {
                for (ty, arg) in argument_types.iter_mut().zip(args) {
                    *ty = match &**arg {
                        Expr::FunctionCall { schema_expr, .. } if !schema_expr.lowered => None,
                        _ => arg.dialect_type(),
                    };
                }
            } else {
                // The core operator reads its own string input. Keep the
                // resolved type of NULL for the enclosing operator.
                for arg in args.iter_mut() {
                    if let Expr::Cast {
                        binding: Some(cast),
                        type_name: None,
                        expr: input,
                    } = &mut **arg
                    {
                        match &**input {
                            Expr::Literal(ast::Literal::Null) => {
                                **arg = Expr::TypedConst {
                                    value: ast::Literal::Null,
                                    ty: cast.result,
                                };
                            }
                            Expr::Literal(ast::Literal::String(_))
                                if crate::pg_type::built_in_type(i64::from(cast.result.id.0))
                                    .is_some() =>
                            {
                                **arg = *std::mem::take(input);
                            }
                            _ => {}
                        }
                    }
                }
                *expr = match *syntax {
                    ast::OperatorSyntax::Binary(op) => {
                        if op == ast::Operator::Concat
                            && turso_pg_catalog::PgProc::by_oid(function.0)
                                .is_some_and(|row| row.proname == "jsonb_concat")
                        {
                            return Err(crate::error::not_supported("jsonb concatenation"));
                        }
                        let [l, r]: [_; 2] = std::mem::take(args).try_into().unwrap();
                        Expr::Binary(l, op, r)
                    }
                    ast::OperatorSyntax::Prefix(op) => Expr::Unary(op, args.pop().unwrap()),
                };
            }
        }
        Expr::Parameter(p) => {
            if let Some(&ty) = params.get(&p.index.get()).filter(|&&t| t != 705) {
                *p = ast::Parameter::declared(p.index, schema_type_name(schema, ty)?);
            }
        }

        _ => {}
    }
    Ok(())
}

fn lower_core_argument(arg: &mut ast::Expr) {
    if let ast::Expr::Cast {
        binding: Some(cast),
        type_name: None,
        expr,
    } = arg
    {
        // Core cannot decode a value of a type declared in this database.
        if Builtins.pg_type(i64::from(cast.result.id.0)).is_some() {
            *arg = *std::mem::take(expr);
        }
    }
}

const UNKNOWN: ast::DialectType = ast::DialectType {
    id: ast::TypeId(705),
    modifier: ast::TypeMod::NONE,
};

fn lower(expr: &mut ast::Expr, ty: ast::DialectType) -> std::result::Result<(), ParseError> {
    use ast::Expr;
    match expr {
        Expr::Column {
            column: usize::MAX, ..
        } => return Err(ParseError::not_supported("whole-row reference")),
        Expr::Collate(arg, name) => match name.as_str().rsplit('\0').next().unwrap() {
            "default" => *expr = *std::mem::take(arg),
            "C" | "POSIX" | "ucs_basic" | "BINARY" => *name = ast::Name::from_string("BINARY"),
            _ => return Err(ParseError::not_supported("collation")),
        },
        Expr::Unary(ast::UnaryOperator::TruthTest { value, negated }, operand) => {
            let operand = std::mem::take(operand);
            *expr = match value {
                Some(v) => Expr::Binary(
                    operand,
                    if *negated {
                        ast::Operator::IsNot
                    } else {
                        ast::Operator::Is
                    },
                    Box::new(Expr::Literal(if *v {
                        ast::Literal::True
                    } else {
                        ast::Literal::False
                    })),
                ),
                None if *negated => Expr::NotNull(operand),
                None => Expr::IsNull(operand),
            };
        }
        Expr::Literal(ast::Literal::String(_)) if ty.id.0 == 25 => {
            *expr = Expr::Cast {
                binding: Some(ast::CastBinding {
                    function: None,
                    source: UNKNOWN,
                    result: ty,
                }),
                expr: Box::new(std::mem::take(expr)),
                type_name: None,
            };
        }
        Expr::FunctionCall {
            schema_expr, args, ..
        } if matches!(
            schema_expr.syntax.as_deref(),
            Some(ast::CallSyntax::Subscripts { .. })
        ) =>
        {
            if let Some(ast::CallSyntax::Subscripts {
                slice: false,
                dimensions,
            }) = schema_expr.syntax.as_deref()
            {
                if *dimensions > 1 {
                    let mut inputs = std::mem::take(args).into_iter();
                    let base = inputs.next().unwrap();
                    *expr = *inputs.fold(base, |operand, index| {
                        Box::new(ast::Expr::FunctionCall {
                            name: ast::Name::exact("array_element".into()),
                            args: vec![operand, index],
                            distinctness: None,
                            order_by: vec![],
                            within_group: vec![],
                            filter_over: ast::FunctionTail {
                                filter_clause: None,
                                over_clause: None,
                            },
                            schema_expr: Default::default(),
                        })
                    });
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn lower_function(
    expr: &mut ast::Expr,
    oid: u32,
    input: Option<ast::DialectType>,
    result: ast::DialectType,
) -> std::result::Result<(), ParseError> {
    use ast::Expr;
    use turso_pg_parser::translator::PG_TYPEOF_OID;
    let Expr::FunctionCall {
        name,
        args,
        schema_expr,
        ..
    } = expr
    else {
        unreachable!()
    };
    if oid == PG_TYPEOF_OID {
        // Evaluate the operand even when it is NULL. A value alone does not identify its type.
        let ty = input.expect("pg_typeof argument");
        args.push(Box::new(Expr::TypedConst {
            value: ast::Literal::Numeric(ty.id.0.to_string()),
            ty: ast::DialectType {
                id: ast::TypeId(26),
                modifier: ast::TypeMod::NONE,
            },
        }));
        *expr = Expr::typed_call(
            ast::FunctionId(PG_TYPEOF_OID),
            std::mem::take(args),
            result.id,
            None,
        );
        return Ok(());
    }
    if let Some(lookup) = turso_pg_parser::translator::description_lookup(oid, args) {
        *expr = lookup;
        return Ok(());
    }
    let implementation = crate::procs::proc_with_oid(i64::from(oid))
        .filter(|r| r.name == name.as_str())
        .filter(|row| crate::procs::is_resolved(row.name));
    if let Some(row) = implementation {
        if crate::procs::UNIMPLEMENTED_SOURCES.contains(&row.source) {
            return Err(ParseError::not_supported(format!(
                "{}() with arguments of these types",
                row.name
            )));
        }
        *name = ast::Name::exact(row.source.to_owned());
        schema_expr.lowered = true;
    }

    Ok(())
}

fn lower_operator(expr: &mut ast::Expr) {
    use ast::Expr;
    let Expr::FunctionCall {
        schema_expr,
        args,
        name,
        ..
    } = expr
    else {
        unreachable!()
    };
    if let Some(ast::CallSyntax::ScalarArray(_, quantifier)) = schema_expr.syntax.as_deref() {
        let negated = matches!(quantifier, ast::Quantifier::All);
        if let Some(list) = scalar_array_list(args, negated) {
            *expr = list;
        } else {
            args.swap(0, 1);
            *name = ast::Name::exact("array_contains".into());
            schema_expr.syntax = None;
            if negated {
                *expr = Expr::Unary(ast::UnaryOperator::Not, Box::new(std::mem::take(expr)));
            }
        }
        return;
    }
    // NOT ILIKE is a single operator. A boolean NOT would reject
    // a set-valued operand and change which ORDER BY keys match.
    if schema_expr.operator.as_deref() == Some("!~~*") {
        schema_expr.operator = Some("~~*".into());
        *expr = Expr::Unary(ast::UnaryOperator::Not, Box::new(std::mem::take(expr)));
        return;
    }
    if let Some(op @ ("~*" | "!~*")) = schema_expr.operator.as_deref() {
        let [lhs, pattern]: [_; 2] = std::mem::take(args).try_into().unwrap();
        *expr = Expr::Like {
            lhs,
            not: op == "!~*",
            op: ast::LikeOperator::Regexp,
            rhs: Box::new(Expr::Binary(
                Box::new(Expr::Literal(ast::Literal::String("'(?i)'".into()))),
                ast::Operator::Concat,
                pattern,
            )),
            escape: None,
        };
        return;
    }
    if schema_expr.operator.as_deref() == Some("<@") {
        // Core executes containment in the opposite direction.
        let [left, right]: [Box<Expr>; 2] = std::mem::take(args).try_into().unwrap();
        *expr = Expr::Binary(right, ast::Operator::ArrayContains, left);
    }
}

// Keep the executor's scalar comparison rules for a one-dimensional
// constructor. The array has already coerced each element to its common type.
fn scalar_array_list(args: &mut [Box<ast::Expr>], not: bool) -> Option<ast::Expr> {
    use crate::cast_planning::is_array_constructor;
    let [value, array] = args else { return None };
    let ast::Expr::FunctionCall {
        name,
        args: elements,
        ..
    } = &mut **array
    else {
        return None;
    };
    if name.as_str() != "array" || elements.iter().any(|e| is_array_constructor(e)) {
        return None;
    }
    Some(ast::Expr::InList {
        lhs: std::mem::take(value),
        not,
        rhs: std::mem::take(elements),
    })
}

pub(crate) fn type_name(conn: &Connection, oid: u32) -> Result<ast::Type> {
    schema_type_name(&conn.current_schema(), oid)
}

fn schema_type_name(schema: &Schema, oid: u32) -> Result<ast::Type> {
    let oid = i64::from(oid);
    let element = crate::pg_type::built_in_array_element(oid);
    let (name, array) = if let Some(ty) = element.or_else(|| crate::pg_type::built_in_type(oid)) {
        (ty.name.to_owned(), element.is_some())
    } else {
        let ty = crate::catalog::custom_type(schema, oid)
            .ok_or_else(|| crate::error::not_supported(format!("type {oid}")))?;
        (ty.def.stored_name().to_owned(), ty.array_oid == oid)
    };
    Ok(ast::Type {
        name,
        size: None,
        array_dimensions: u32::from(array),
    })
}

enum CatalogSource<'a> {
    Session(Arc<Connection>, Arc<Schema>),
    Stored(&'a Schema),
}

impl CatalogSource<'_> {
    fn schema(&self) -> &Schema {
        match self {
            Self::Session(_, schema) => schema,
            Self::Stored(schema) => schema,
        }
    }

    fn connection(&self) -> &Arc<Connection> {
        let Self::Session(conn, _) = self else {
            unreachable!("stored schema binding has no session")
        };
        conn
    }
}

struct SessionCatalog<'a> {
    source: CatalogSource<'a>,
    path: Vec<i64>,
    functions: Vec<(String, crate::sql_functions::FunctionRow)>,
}

impl<'a> SessionCatalog<'a> {
    fn new(conn: &Arc<Connection>) -> Result<Self> {
        let mut path = Builtins.search_path().to_vec();
        path.extend(
            conn.search_order()
                .iter()
                .map(|q| crate::namespace::namespace_oid(q.target.id)),
        );
        Self::from_schema(
            CatalogSource::Session(conn.clone(), conn.current_schema()),
            path,
        )
    }

    fn from_schema(source: CatalogSource<'a>, path: Vec<i64>) -> Result<Self> {
        let schema = source.schema();
        let mut functions = vec![];
        if let Some(state) = crate::schema_state::schema_state(schema) {
            for function in state.functions.iter() {
                if let Some(row) = function.resolver_row()? {
                    functions.push((function.name.clone(), row));
                }
            }
        }
        Ok(Self {
            source,
            path,
            functions,
        })
    }

    fn missing_input(&self, expr: &TypedExpr) -> Option<i64> {
        if matches!(expr.kind, Kind::Constant(ast::Literal::String(_))) {
            let oid = i64::from(expr.ty.id.0);
            if crate::pg_type::built_in_type(oid).is_none()
                && crate::pg_type::built_in_array_element(oid).is_none()
                && crate::catalog::custom_type(self.source.schema(), oid).is_none()
            {
                return Some(oid);
            }
        }
        expr.children
            .iter()
            .find_map(|child| self.missing_input(child))
    }
}

impl turso_pg_typing::LiteralReader for SessionCatalog<'_> {
    fn read_literal(
        &self,
        oid: i64,
        text: &str,
    ) -> std::result::Result<(), turso_pg_typing::resolve::ResolveError> {
        let error = |e: turso_core::LimboError| {
            let report = crate::error::ErrorReport::from(&e);
            turso_pg_typing::resolve::ResolveError::Analysis {
                code: report.sqlstate,
                step: report.message,
            }
        };
        if let Some(read) = crate::pg_type::type_input(oid) {
            return read(Some(self.source.connection()), text)
                .map(|_| ())
                .map_err(error);
        }
        // A constructor can produce arrays even when columns of that
        // type are unavailable. Read their literals with the same input.
        let element = if let Some(ty) = Builtins.pg_type(oid).filter(|t| {
            t.array_element != 0 && crate::pg_type::built_in_type(t.array_element).is_some()
        }) {
            ty.array_element
        } else {
            let schema = self.source.schema();
            let Some(entry) = crate::catalog::custom_type(schema, oid) else {
                return Ok(());
            };
            if entry.oid == oid {
                let ty = entry.def;
                if let Some(labels) = ty.enum_values() {
                    turso_core::types::EnumValue::position_of(labels, text).ok_or_else(|| {
                        error(turso_core::LimboError::invalid_enum_label(
                            ty.display_name().to_owned(),
                            text.to_owned(),
                        ))
                    })?;
                }
                return Ok(());
            }
            entry.oid
        };
        let array =
            turso_core::read_text_array_of_texts(text).map_err(|e| error(e.into_error(text)))?;
        for item in array.leaves().map_err(error)? {
            if let turso_core::Value::Text(value) = item {
                self.read_literal(element, value.as_str())?;
            }
        }
        Ok(())
    }
}

impl SessionCatalog<'_> {
    fn column(&self, name: &str, col: &turso_core::schema::Column) -> Result<Column> {
        let missing =
            || crate::error::not_supported(format!("column type {} in {name}", col.ty_str));
        let element = crate::catalog::stored_type_oid(self.source.schema(), &col.ty_str)
            .ok_or_else(missing)?;
        let oid = if col.array_dimensions() > 0 {
            self.pg_type(element).ok_or_else(missing)?.array_type
        } else {
            element
        };
        let row = self.pg_type(oid).ok_or_else(missing)?;
        Ok(Column {
            name: col.name.clone(),
            ty: ast::DialectType {
                id: ast::TypeId(oid.try_into().expect("a type OID fits in u32")),
                modifier: ast::TypeMod(
                    crate::catalog::attribute_typmod(col)
                        .try_into()
                        .expect("type modifier fits in i32"),
                ),
            },
            collation: row.collation,
        })
    }
}

#[turso_macros::delegate(to = Builtins)]
impl Catalog for SessionCatalog<'_> {
    fn collation(&self, ns: Option<i64>, name: &str) -> Option<u32> {
        // The storage AST spells COLLATE "C" as COLLATE BINARY.
        Builtins.collation(ns, if name == "BINARY" { "C" } else { name })
    }
    fn search_path(&self) -> &[i64] {
        &self.path
    }

    fn namespace(&self, name: &str) -> Option<i64> {
        if matches!(name, "main" | "temp") {
            return None;
        }
        Builtins.namespace(name).or_else(|| {
            match &self.source {
                CatalogSource::Session(conn, _) => conn.qualifier(name).map(|q| q.target.id),
                CatalogSource::Stored(schema) => schema.namespace_named(name),
            }
            .map(crate::namespace::namespace_oid)
        })
    }

    fn type_oid(&self, name: &str) -> Option<u32> {
        crate::catalog::stored_type_oid(self.source.schema(), name)
            .and_then(|oid| oid.try_into().ok())
            .or_else(|| {
                self.path
                    .iter()
                    .find_map(|&ns| self.qualified_type(ns, name))
            })
    }

    fn qualified_type(&self, namespace: i64, name: &str) -> Option<u32> {
        Builtins.qualified_type(namespace, name).or_else(|| {
            crate::catalog::user_types(self.source.schema()).find_map(|ty| {
                if crate::catalog::type_namespace_oid(ty.def) != namespace {
                    return None;
                }
                if ty.def.display_name() == name {
                    ty.oid.try_into().ok()
                } else if ty.array_oid != 0 && name.strip_prefix('_') == Some(ty.def.display_name())
                {
                    ty.array_oid.try_into().ok()
                } else {
                    None
                }
            })
        })
    }

    fn function(&self, oid: u32) -> Option<turso_pg_typing::FunctionRow> {
        Builtins.function(oid).or_else(|| {
            let (_, row) = self
                .functions
                .iter()
                .find(|(_, r)| r.oid == i64::from(oid))?;
            Some(turso_pg_typing::FunctionRow {
                arg_count: row.arg_types.len(),
                result: row.result.try_into().ok()?,
            })
        })
    }
}

#[turso_macros::delegate(to = Builtins)]
impl ResolverCatalog for SessionCatalog<'_> {
    fn pg_type_oid(&self, name: &str) -> Option<i64> {
        self.type_oid(name).map(i64::from)
    }

    fn pg_type(&self, oid: i64) -> Option<TypeRow> {
        TypeRow::from_pg_type(&crate::catalog::type_properties(self.source.schema(), oid)?)
    }

    fn format_type_name(&self, oid: i64) -> String {
        if let CatalogSource::Session(conn, _) = &self.source {
            if let Some(name) = crate::catalog::custom_type_name(conn, oid) {
                return name;
            }
        }
        if let Some(row) = Builtins.pg_type(oid).filter(|row| row.array_element != 0) {
            return format!("{}[]", PgCatalog.format_type_name(row.array_element));
        }
        PgCatalog.format_type_name(oid)
    }

    fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>> {
        let mut rows = Builtins.pg_proc(name);
        rows.extend(
            self.functions
                .iter()
                .filter(|(n, _)| n == name)
                .map(|(_, row)| row.proc_row()),
        );
        rows
    }
}
