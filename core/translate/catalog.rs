use std::borrow::Cow;
use std::cell::RefCell;

use crate::ast;
use rustc_hash::FxHashMap as HashMap;

use crate::alloc::TursoIteratorExt;
use crate::dialect::SqlFunctionLookup;
use crate::function::Func;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::Schema;
use crate::security::permission::{Action, Object, PermissionDenied};
use crate::security::roles::{RoleId, UsageRole, UsageState};
use crate::sync::Arc;
use crate::util::normalize_ident;
use crate::{AggregateClause, DatabaseCatalog, LimboError, Result, RwLock, SymbolTable};

use super::collate::TextCollation;
use super::insert::expr_contains_subquery;
use super::plan::BitSet;

pub(crate) struct CatalogContext<'a> {
    schema: &'a Schema,
    database_schemas: &'a RwLock<HashMap<usize, Arc<Schema>>>,
    temp_database: &'a RwLock<Option<crate::connection::TempDatabase>>,
    attached_databases: &'a RwLock<DatabaseCatalog>,
    qualifiers: &'a crate::Qualifiers,
    non_main_schema_cache: RefCell<HashMap<usize, Arc<Schema>>>,
    pub symbol_table: &'a SymbolTable,
    pub enable_custom_types: bool,
    /// Schema dialect of the database being compiled against; used when a
    /// fresh placeholder schema must be constructed during resolution.
    pub dialect: Arc<dyn crate::dialect::Dialect>,
    pub(super) database_scope: RefCell<Option<DatabaseScopeContext>>,
    /// Cached flag: true when this connection has an active temp database.
    ///
    /// Computed once at context construction to avoid repeated
    /// `RwLock` reads on every table-name resolution. Safe because a
    /// context is short-lived (single translate pass) and a
    /// connection is single-threaded at the VDBE layer: the temp
    /// database can only be initialized / torn down *between*
    /// contexts on the same connection, not during. If you add a
    /// path that can initialize the temp database *inside* translate
    /// (e.g. via a nested sub-program), update this field on that
    /// path or switch to a live read.
    has_temp_schema: bool,
    /// The namespaces that a name without a qualifier is looked up in, in
    /// order, from the connection's search path. Temp comes before them.
    /// The first one is where CREATE puts an object whose name has no
    /// qualifier.
    search_order: crate::namespace::SearchOrder,
    /// The role that needs USAGE on a namespace of the main database to look
    /// an object up in it, or none: the statement is the engine's, or its
    /// role is a superuser. See
    /// [`CatalogContext::limit_to_usable_namespaces`]. The typer of the
    /// statement shares it, and a fork shares it.
    usage_role: UsageRole,
}

/// How deep an expression may be after the calls of SQL functions in it
/// are inlined, counted in expressions that hold one another, from the top
/// of the expression down. Inlining puts the body of a function in the
/// place of its call, so it can make an expression deeper than the
/// statement that was written. The code that compiles an expression calls
/// itself for each level, and a level that is a function call takes about
/// 36 KB of stack in a debug build. A thread with a 2 MiB stack thus
/// compiles about 55 such levels. A function whose body calls the function
/// again would otherwise be inlined forever.
pub(super) const MAX_INLINE_DEPTH: usize = 48;

/// How many expressions the inlining of one call of a statement may add
/// to the statement: the bodies of the SQL functions that are inlined for
/// the call, and one more copy of an argument for each further time that a
/// body reads its parameter. A body that reads a parameter twice doubles
/// its argument, and a body that makes two calls doubles what the calls
/// stand for, so a short chain of calls could make an expression that
/// takes seconds to compile. A debug build compiles 10,000 expressions in
/// about 50 ms.
const MAX_INLINED_EXPRESSIONS: usize = 10_000;

/// The clauses of a function call that only an aggregate or a window
/// function takes.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AggregateClauses {
    pub distinct: bool,
    pub order_by: bool,
    /// The number of sort terms of WITHIN GROUP.
    pub within_group: usize,
    pub filter: bool,
    pub over: bool,
}

/// Context for restricting table resolution while compiling the body of a
/// database object (a trigger or a view). Mirrors SQLite's view/trigger
/// schema fixer (`sqlite3FixSelect`/`DbFixer` in `src/fix.c`): unqualified
/// table names inside the object's body resolve within the database the
/// object itself lives in, not through the normal temp-first search.
#[derive(Debug, Clone)]
pub(super) struct DatabaseScopeContext {
    /// The namespace the object belongs to.
    pub namespace: NamespaceRef,
    /// "trigger" or "view" (for error messages).
    pub kind: &'static str,
    /// The object's own name (for error messages).
    pub object_name: String,
}

impl DatabaseScopeContext {
    fn restricts_db_references(&self) -> bool {
        self.namespace.database_id != crate::TEMP_DB_ID
    }
}

impl<'a> CatalogContext<'a> {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        schema: &'a Schema,
        database_schemas: &'a RwLock<HashMap<usize, Arc<Schema>>>,
        temp_database: &'a RwLock<Option<crate::connection::TempDatabase>>,
        attached_databases: &'a RwLock<DatabaseCatalog>,
        qualifiers: &'a crate::Qualifiers,
        symbol_table: &'a SymbolTable,
        enable_custom_types: bool,
        dialect: Arc<dyn crate::dialect::Dialect>,
        search_path: Option<&[String]>,
    ) -> Self {
        let has_temp_schema = temp_database.read().is_some();
        Self {
            schema,
            database_schemas,
            temp_database,
            attached_databases,
            qualifiers,
            non_main_schema_cache: RefCell::new(HashMap::default()),
            symbol_table,
            enable_custom_types,
            dialect,
            database_scope: RefCell::new(None),
            has_temp_schema,
            search_order: qualifiers.search_order_targets(search_path),
            usage_role: UsageRole::none(),
        }
    }

    /// Makes the lookups of the statement need USAGE of `role` on the
    /// namespaces of the main database, as in PostgreSQL: a name without a
    /// qualifier is not looked up in a namespace without it, so the search
    /// order leaves those out, and a name qualified with one fails with
    /// `permission denied` (see [`CatalogContext::check_namespace_usage`]).
    pub(crate) fn limit_to_usable_namespaces(&mut self, role: RoleId) {
        let (schema, dialect) = (self.schema, self.dialect.clone());
        self.search_order
            .retain(|namespace| role_may_use_namespace(&*dialect, schema, *namespace, role));
        self.usage_role.set_statement_role(role);
    }

    /// The namespaces in which the statement looks up a name without a
    /// namespace, in order.
    pub(super) fn search_order(&self) -> &[NamespaceRef] {
        &self.search_order
    }

    /// Runs `f` with no USAGE checks, for an expression of a definition that
    /// is stored. PostgreSQL keeps the objects that such a definition names,
    /// so using it needs no USAGE on their namespaces.
    pub(crate) fn without_usage_checks<T>(&self, f: impl FnOnce() -> T) -> T {
        let role = self.usage_role.replace(None);
        let result = f();
        self.usage_role.replace(role);
        result
    }

    /// Runs `f` with the USAGE checks of the role of the statement, for the
    /// body of an SQL function. PostgreSQL parses the body as the caller at
    /// each call, also when a definition that is stored calls the function.
    /// tursopg refuses SECURITY DEFINER, so the caller is always the role
    /// that a lookup in the body needs.
    pub(super) fn as_caller_of_function_body<T>(&self, f: impl FnOnce() -> T) -> T {
        let role = self.usage_role.replace(self.usage_role.statement_role());
        let result = f();
        self.usage_role.replace(role);
        result
    }

    /// Sets the roles whose USAGE on a namespace a lookup needs, and returns
    /// the ones before. [UsageState::NONE] while the statement compiles
    /// something as the superuser.
    pub(super) fn replace_usage_state(&self, state: UsageState) -> UsageState {
        self.usage_role.replace_state(state)
    }

    /// The role whose USAGE a lookup needs, shared with the typer of the
    /// statement.
    pub(super) fn usage_role(&self) -> &UsageRole {
        &self.usage_role
    }

    /// The role whose USAGE on a namespace a name that the statement writes
    /// needs, or None when no role needs it. As in PostgreSQL, a definition
    /// that is stored, such as the body of a view, needs none: it was checked
    /// when it was created, and PostgreSQL keeps the objects it names rather
    /// than their names.
    pub(crate) fn lookup_usage_role(&self) -> Option<RoleId> {
        self.usage_role
            .get()
            .filter(|_| self.database_scope.borrow().is_none())
    }

    /// Fails with `permission denied for schema` when the statement looks an
    /// object up in `namespace`, which a qualifier `name` names, and its role
    /// lacks USAGE on it.
    pub(crate) fn check_namespace_usage(&self, namespace: NamespaceRef, name: &str) -> Result<()> {
        let Some(role) = self.lookup_usage_role() else {
            return Ok(());
        };
        if role_may_use_namespace(&*self.dialect, self.schema, namespace, role) {
            return Ok(());
        }
        Err(namespace_usage_denied(name))
    }

    pub(crate) fn fork(&self) -> Self {
        Self {
            schema: self.schema,
            database_schemas: self.database_schemas,
            temp_database: self.temp_database,
            attached_databases: self.attached_databases,
            qualifiers: self.qualifiers,
            non_main_schema_cache: RefCell::new(HashMap::default()),
            symbol_table: self.symbol_table,
            enable_custom_types: self.enable_custom_types,
            dialect: self.dialect.clone(),
            database_scope: RefCell::new(self.database_scope.borrow().clone()),
            has_temp_schema: self.has_temp_schema,
            search_order: self.search_order.clone(),
            usage_role: self.usage_role.clone(),
        }
    }

    pub fn schema(&self) -> &Schema {
        self.schema
    }

    /// The context of a statement that the engine writes about its own
    /// tables while it compiles the statement of this context. It has the
    /// rules of every statement of the engine (see
    /// [`crate::statement::StatementOrigin::is_engine`]): the dialect of the
    /// engine, names looked up in every database, and no USAGE checks.
    pub(super) fn for_engine_statement(&self) -> Self {
        Self::new(
            self.schema,
            self.database_schemas,
            self.temp_database,
            self.attached_databases,
            self.qualifiers,
            self.symbol_table,
            self.enable_custom_types,
            self.dialect.get_internal_dialect(),
            None,
        )
    }

    /// The typer of the dialect for the schema of the statement, which
    /// holds the types and functions of users. For code that holds a typed
    /// node or a typed column: only a dialect with a typer makes them.
    #[track_caller]
    pub(super) fn typer(&self) -> &dyn crate::dialect::DialectTyper {
        self.typer_if_any()
            .expect("only a dialect with a typer has typed nodes and typed columns")
    }

    /// [Self::typer] for code that holds no typed node and no typed column,
    /// and hands the typer on to code that reads one. None when the dialect
    /// has no typer.
    pub(super) fn typer_if_any(&self) -> Option<&dyn crate::dialect::DialectTyper> {
        self.dialect.typer(Some(self.schema))
    }

    pub fn has_temp_database(&self) -> bool {
        self.has_temp_schema
    }

    pub fn require_custom_types(&self, feature: &str) -> Result<()> {
        if !self.enable_custom_types {
            crate::bail_parse_error!("{} are not supported in SQLite mode", feature);
        }
        Ok(())
    }

    pub(crate) fn with_database_scope<T>(
        &self,
        namespace: NamespaceRef,
        kind: &'static str,
        object_name: String,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let previous = self
            .database_scope
            .borrow_mut()
            .replace(DatabaseScopeContext {
                namespace,
                kind,
                object_name,
            });
        let result = f();
        *self.database_scope.borrow_mut() = previous;
        result
    }

    pub(crate) fn with_view_scope<T>(
        &self,
        namespace: NamespaceRef,
        view_name: String,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.with_database_scope(namespace, "view", view_name, f)
    }

    /// The view whose query is being planned, innermost first, or None
    /// outside any view.
    pub(crate) fn enclosing_view(&self) -> Option<(NamespaceRef, String)> {
        let scope = self.database_scope.borrow();
        let scope = scope.as_ref()?;
        (scope.kind == "view").then(|| (scope.namespace, scope.object_name.clone()))
    }

    pub fn resolve_function(
        &self,
        func_name: &str,
        arg_count: usize,
    ) -> Result<Option<Func>, LimboError> {
        resolve_function(&*self.dialect, self.symbol_table, func_name, arg_count)
    }

    /// The function a typed call runs.
    pub fn resolve_function_id(
        &self,
        function: ast::FunctionId,
        arg_count: usize,
    ) -> Result<Func, LimboError> {
        self.symbol_table
            .resolve_function_id(function, arg_count)
            .map(Func::External)
            .ok_or_else(|| {
                LimboError::InternalError(format!(
                    "no function for id {} with {arg_count} arguments",
                    function.0
                ))
            })
    }

    /// The expression that the engine compiles in place of a call of
    /// function `name` with `args`, or None when the call is not of an SQL
    /// function: it is of a built-in function, an extension function, or no
    /// function at all. A function of the dialect's own comes first, then an
    /// SQL function, then an extension function, so callers ask for the
    /// expression before they look the name up. The calls of SQL functions
    /// inside the expression are inlined too, but not the ones inside the
    /// subqueries of `args`, which are compiled on their own.
    ///
    /// `depth` expressions hold the call in the expression that it is a
    /// part of: the top has 0. A caller that does not know the depth gives
    /// 0 and checks the whole expression with [check_inlined_depth].
    pub(crate) fn inline_function_call(
        &self,
        name: &str,
        args: &[Box<ast::Expr>],
        clauses: AggregateClauses,
        depth: usize,
        written: WrittenCall,
    ) -> Result<Option<ast::Expr>> {
        let mut added = 0;
        let usage_role = match written {
            WrittenCall::ByStatement => self.lookup_usage_role(),
            WrittenCall::InDefinition => None,
        };
        let Some(mut inlined) = self.inline_one_function_call(
            name,
            args,
            clauses,
            (name, depth, usage_role),
            &mut added,
        )?
        else {
            return Ok(None);
        };
        self.inline_function_calls_in(&mut inlined, name, depth + 1, &mut added)?;
        Ok(Some(inlined))
    }

    /// Inlines the calls of SQL functions in `expr`. `expr` is a part of
    /// the expression that takes the place of a call of function
    /// `called`, `depth` levels below the top of the expression that the
    /// call is a part of, and `added` counts the expressions that inlining
    /// has added for it.
    fn inline_function_calls_in(
        &self,
        expr: &mut ast::Expr,
        called: &str,
        depth: usize,
        added: &mut usize,
    ) -> Result<()> {
        use crate::translate::expr::{walk_expr_mut, WalkControl};

        if depth > MAX_INLINE_DEPTH {
            return Err(LimboError::NotSupported(format!(
                "function {called} makes an expression that is nested more than \
                 {MAX_INLINE_DEPTH} levels deep, which is not supported"
            )));
        }
        if let ast::Expr::FunctionCall {
            name,
            distinctness,
            args,
            order_by,
            within_group,
            filter_over,
            schema_expr: _,
        } = &*expr
        {
            let clauses = AggregateClauses::new(distinctness, order_by, within_group, filter_over);
            // As in PostgreSQL, the body of an SQL function is read again
            // for each call, so its calls need USAGE of the role of the
            // statement, also when the call of the function itself is in a
            // stored definition, such as a default.
            let usage_role = self.usage_role.get();
            if let Some(inlined) = self.inline_one_function_call(
                name.as_str(),
                args,
                clauses,
                (called, depth, usage_role),
                added,
            )? {
                *expr = ast::Expr::Parenthesized(vec![Box::new(inlined)]);
            }
        }
        // The walk gives `expr` first and then each expression that `expr`
        // holds. Each of those is inlined with its own depth, so the walk
        // does not go into it.
        let mut is_expr_itself = true;
        walk_expr_mut(expr, &mut |inner| {
            if std::mem::take(&mut is_expr_itself) {
                return Ok(WalkControl::Continue);
            }
            self.inline_function_calls_in(inner, called, depth + 1, added)?;
            Ok(WalkControl::SkipChildren)
        })?;
        Ok(())
    }

    /// The body of the SQL function that a call of `name` with `args`
    /// calls, with `args` in place of the parameters and the calls inside it
    /// as the dialect wrote them. None when the call is not of an SQL
    /// function. The call is a part of the expression that takes the place
    /// of a call of function `called`, `depth` levels below that call, and
    /// `added` counts the expressions that inlining has added for it. The
    /// call needs USAGE of `usage_role` on the namespace of its name.
    fn inline_one_function_call(
        &self,
        name: &str,
        args: &[Box<ast::Expr>],
        clauses: AggregateClauses,
        (called, depth, usage_role): (&str, usize, Option<RoleId>),
        added: &mut usize,
    ) -> Result<Option<ast::Expr>> {
        // The sort terms of WITHIN GROUP are arguments of the function too:
        // such a call names the function that has a parameter for each
        // argument and for each sort term. An SQL function with that many
        // parameters is not an aggregate. Without one, the call names no
        // SQL function, also when one has the name with a parameter for
        // each argument only.
        if clauses.within_group > 0
            && self
                .resolve_sql_function_as(name, args.len() + clauses.within_group, usage_role)?
                .is_none()
        {
            if self
                .resolve_sql_function_as(name, args.len(), usage_role)?
                .is_some()
            {
                crate::bail_parse_error!("no such function: {name}");
            }
            return Ok(None);
        }
        let Some(function) =
            self.resolve_sql_function_as(name, args.len() + clauses.within_group, usage_role)?
        else {
            return Ok(None);
        };
        clauses.check_scalar_function(name)?;
        check_sql_function_body(name, &function.body, &*self.dialect, self.symbol_table)?;
        let mut body = function.body;
        count_added_expressions(added, expression_count(&body)?, called)?;
        let uses = parameter_uses(&body, args.len())?;
        // An argument that the body reads more than once is a copy with its
        // calls of SQL functions inlined, so what such a function computes
        // decides whether the argument is volatile, and not how it is
        // declared. The limits on inlining then also end the look at
        // functions that call each other.
        let substitutes =
            self.arguments_for_parameters(name, args, &uses, called, added, &mut |arg, added| {
                let mut inlined = arg.clone();
                self.inline_function_calls_in(&mut inlined, called, depth + 1, added)?;
                Ok(Cow::Owned(inlined))
            })?;
        substitute_arguments(&mut body, &substitutes)?;
        Ok(Some(body))
    }

    /// The argument that takes the place of each parameter of the SQL function
    /// `name` in its body, which reads parameter n `uses[n]` times. `copy`
    /// gives the argument for a parameter that the body reads more than once.
    /// `added` counts the expressions that the copies add for the call of
    /// function `called`.
    fn arguments_for_parameters<'e>(
        &self,
        name: &str,
        args: &'e [Box<ast::Expr>],
        uses: &[usize],
        called: &str,
        added: &mut usize,
        copy: &mut dyn FnMut(&'e ast::Expr, &mut usize) -> Result<Cow<'e, ast::Expr>>,
    ) -> Result<Vec<Cow<'e, ast::Expr>>> {
        let mut substitutes: Vec<Cow<'_, ast::Expr>> = Vec::with_capacity(args.len());
        for (position, arg) in args.iter().enumerate() {
            let is_literal = self.is_literal_argument(arg);
            // An argument for a parameter that the body does not read is
            // left out, so it is never compiled: an error in it is not
            // reported, and an aggregate in it does not make the calling
            // query an aggregate query, as both happen when the function is
            // called. A literal or a parameter of the calling statement has
            // neither.
            if uses[position] == 0 && !is_literal {
                return Err(LimboError::NotSupported(format!(
                    "an argument of function {name} that is not a literal for parameter {}, \
                     which its body does not read is not supported",
                    position + 1
                )));
            }
            if uses[position] <= 1 {
                substitutes.push(Cow::Borrowed(&**arg));
                continue;
            }
            // The body computes the argument once for each time it reads
            // the parameter, where a call of the function would compute it
            // once. That is the same value unless the argument is volatile,
            // so a call with such an argument is not inlined.
            let argument = copy(arg, added)?;
            if self.can_give_another_value(&argument)? {
                return Err(LimboError::NotSupported(format!(
                    "function {name} reads parameter {} more than once, and an argument \
                     for it that can give a different value each time it is computed is \
                     not supported",
                    position + 1
                )));
            }
            // The statement has the argument once. The copies are counted
            // before they are made, so that a call that is refused makes
            // none.
            count_added_expressions(
                added,
                (uses[position] - 1).saturating_mul(expression_count(&argument)?),
                called,
            )?;
            substitutes.push(argument);
        }
        Ok(substitutes)
    }

    /// Whether `arg`, an argument of a call of an SQL function, is a literal
    /// or a parameter of the calling statement.
    fn is_literal_argument(&self, arg: &ast::Expr) -> bool {
        match arg {
            ast::Expr::Literal(_) | ast::Expr::Parameter(_) => true,
            ast::Expr::Unary(
                ast::UnaryOperator::Negative | ast::UnaryOperator::Positive,
                operand,
            ) if matches!(**operand, ast::Expr::Literal(ast::Literal::Numeric(_))) => true,
            // A dialect can write a literal of its SQL as another
            // expression, such as a cast.
            _ => self.dialect.is_constant_that_cannot_fail(arg),
        }
    }

    /// Whether computing `expr` twice in one statement can give two values:
    /// it has a subquery, which is not looked into, or calls a function that
    /// changes within a statement.
    fn can_give_another_value(&self, expr: &ast::Expr) -> Result<bool> {
        use crate::translate::expr::{expr_contains_function, is_volatile_function};

        Ok(expr_contains_subquery(expr)
            || crate::translate::expr::expr_references_any_subquery(expr)
            || expr_contains_function(
                expr,
                self,
                |func| is_volatile_function(func, self.dialect.as_ref()),
                |_| unreachable!("a statement with a typer inlines its calls at the bind"),
            )?)
    }

    /// Fails when a call of `name` with `argument_count` arguments calls an
    /// SQL function, for `place`, such as "an index", which keeps the values
    /// that the call computes. They would be computed with the function as
    /// it is defined now, and would not match a later definition of it.
    pub(crate) fn refuse_sql_function_call(
        &self,
        name: &str,
        argument_count: usize,
        place: &str,
    ) -> Result<()> {
        if self.resolve_sql_function(name, argument_count)?.is_none() {
            return Ok(());
        }
        Err(LimboError::NotSupported(format!(
            "function {name} is not supported in {place}"
        )))
    }

    /// The SQL function that a call of `name` with `argument_count`
    /// arguments calls, or None when the call is of a built-in function, an
    /// extension function, or no function at all.
    pub(crate) fn resolve_sql_function(
        &self,
        name: &str,
        argument_count: usize,
    ) -> Result<Option<crate::dialect::SqlFunction>> {
        self.resolve_sql_function_as(name, argument_count, None)
    }

    /// [`CatalogContext::resolve_sql_function`] for a call that needs USAGE
    /// of `usage_role` on the namespace that qualifies `name`.
    pub(crate) fn resolve_sql_function_as(
        &self,
        name: &str,
        argument_count: usize,
        usage_role: Option<RoleId>,
    ) -> Result<Option<crate::dialect::SqlFunction>> {
        // FIXME(pg-catalog): The types of the arguments are not known here,
        // so a call that they choose the function of is refused. Each caller
        // is to choose the function as bind_names does, after it has bound
        // the arguments ([CatalogContext::choose_sql_function]).
        match self.look_up_sql_function(name, argument_count, None, usage_role)? {
            SqlFunctionLookup::None => Ok(None),
            SqlFunctionLookup::Found(function) => Ok(Some(function)),
            SqlFunctionLookup::NeedsArgumentTypes(refusal) => Err(refusal),
        }
    }

    /// What a call of `name` with `argument_count` arguments finds, before
    /// the types of the arguments are known. `written` says who wrote the
    /// call.
    pub(crate) fn find_sql_function(
        &self,
        name: &str,
        argument_count: usize,
        written: WrittenCall,
    ) -> Result<SqlFunctionLookup> {
        let usage_role = match written {
            WrittenCall::ByStatement => self.lookup_usage_role(),
            WrittenCall::InDefinition => None,
        };
        self.look_up_sql_function(name, argument_count, None, usage_role)
    }

    /// The expression that the engine compiles in place of a call of the
    /// SQL function `name` with the bound arguments `args`, whose types
    /// `argument_types` gives. None when the call is not of an SQL function.
    /// `bind_body` binds the body of the function before the arguments take
    /// the place of its parameters, so each argument is bound only once.
    /// `added` counts the expressions that the body adds, and comes with the
    /// expressions that the bodies of the calls in `args` added.
    pub(crate) fn choose_sql_function(
        &self,
        name: &str,
        args: &[Box<ast::Expr>],
        clauses: AggregateClauses,
        argument_types: &dyn Fn() -> Vec<crate::dialect::OperandType>,
        added: &mut usize,
        bind_body: &mut dyn FnMut(&mut ast::Expr) -> Result<()>,
    ) -> Result<Option<ast::Expr>> {
        let usage_role = self.lookup_usage_role();
        let function =
            match self.look_up_sql_function(name, args.len(), Some(argument_types), usage_role)? {
                SqlFunctionLookup::None => return Ok(None),
                SqlFunctionLookup::Found(function) => function,
                SqlFunctionLookup::NeedsArgumentTypes(refusal) => return Err(refusal),
            };
        clauses.check_scalar_function(name)?;
        check_sql_function_body(name, &function.body, &*self.dialect, self.symbol_table)?;
        let mut body = function.body;
        count_added_expressions(added, expression_count(&body)?, name)?;
        self.inline_function_calls_in(&mut body, name, 1, added)?;
        let uses = parameter_uses(&body, args.len())?;
        bind_body(&mut body)?;
        // The calls of SQL functions in an argument are chosen before the call
        // that takes the argument, so an argument is copied as it is.
        let substitutes =
            self.arguments_for_parameters(name, args, &uses, name, added, &mut |arg, _| {
                Ok(Cow::Borrowed(arg))
            })?;
        substitute_arguments(&mut body, &substitutes)?;
        Ok(Some(body))
    }

    fn look_up_sql_function(
        &self,
        name: &str,
        argument_count: usize,
        argument_types: Option<&dyn Fn() -> Vec<crate::dialect::OperandType>>,
        usage_role: Option<RoleId>,
    ) -> Result<SqlFunctionLookup> {
        // A name with the wrong number of arguments for a built-in function
        // is still that function's name.
        if !matches!(
            self.dialect.resolve_function(name, argument_count),
            Ok(None)
        ) {
            return Ok(SqlFunctionLookup::None);
        }
        let lookup = self.dialect.resolve_sql_function(
            &self.function_scope(usage_role),
            name,
            argument_count,
            argument_types,
        )?;
        if let SqlFunctionLookup::Found(function) = &lookup {
            crate::turso_assert!(
                !expr_contains_subquery(&function.body),
                "the body of an SQL function has a subquery"
            );
        }
        Ok(lookup)
    }

    /// What the dialect looks its own functions up in, for a call that needs
    /// USAGE of `usage_role` on the namespace that qualifies its name.
    fn function_scope(&self, usage_role: Option<RoleId>) -> crate::dialect::FunctionScope<'_> {
        crate::dialect::FunctionScope {
            schema: self.schema,
            qualifiers: self.qualifiers,
            search_order: &self.search_order,
            usage_role,
        }
    }

    pub fn resolve_collation(&self, name: &str) -> Result<TextCollation> {
        if let Some(collation) = self.symbol_table.resolve_collation(name) {
            return Ok(collation);
        }
        TextCollation::new(name)
    }

    /// Access schema for a database using a closure pattern to avoid cloning
    pub(crate) fn with_schema<T>(&self, database_id: usize, f: impl FnOnce(&Schema) -> T) -> T {
        match database_id {
            crate::MAIN_DB_ID => f(self.schema),
            _ => {
                let schema = self.cached_non_main_schema(database_id);
                f(&schema)
            }
        }
    }

    fn cached_non_main_schema(&self, database_id: usize) -> Arc<Schema> {
        crate::turso_assert_ne!(database_id, crate::MAIN_DB_ID);

        if let Some(schema) = self
            .non_main_schema_cache
            .borrow()
            .get(&database_id)
            .cloned()
        {
            return schema;
        }

        // TEMP uses `temp_db.db.schema` as its single source of truth; skip
        // `database_schemas` which is never populated for TEMP.
        if database_id != crate::TEMP_DB_ID {
            if let Some(schema) = self.database_schemas.read().get(&database_id).cloned() {
                self.non_main_schema_cache
                    .borrow_mut()
                    .insert(database_id, schema.clone());
                return schema;
            }
        }

        let loaded_schema = match database_id {
            crate::TEMP_DB_ID => self
                .temp_database
                .read()
                .as_ref()
                .map(|temp_db| temp_db.db.schema.lock().clone())
                .unwrap_or_else(|| {
                    // new_schema only fails if built-in type SQL is malformed (programmer bug).
                    let mut schema = self
                        .dialect
                        .new_schema(self.enable_custom_types)
                        .expect("built-in type definitions are malformed");
                    schema.copy_table_valued_functions(self.schema);
                    Arc::new(schema)
                }),
            _ => {
                let attached_dbs = self.attached_databases.read();
                let entry = attached_dbs
                    .index_to_data
                    .get(&database_id)
                    .expect("Database ID should be valid after resolve_namespace");
                let schema = entry.db.schema.lock().clone();
                schema
            }
        };

        self.non_main_schema_cache
            .borrow_mut()
            .insert(database_id, loaded_schema.clone());
        loaded_schema
    }

    pub(crate) fn attached_database_ids_in_search_order(&self) -> Result<BitSet> {
        Ok(self
            .attached_databases
            .read()
            .index_to_data
            .keys()
            .copied()
            .try_collect()?)
    }

    pub(crate) fn resolve_unqualified_existing<F>(
        &self,
        object_name: &str,
        namespace_has_object: F,
    ) -> Result<NamespaceRef>
    where
        F: Fn(&Schema, NamespaceId, &str) -> bool,
    {
        self.find_unqualified_existing(object_name, namespace_has_object)
            .ok_or_else(|| LimboError::ParseError(format!("no such object: {object_name}")))
    }

    /// The namespace of an object named without a qualifier: temp when it
    /// has the object, else the first namespace of the search order that
    /// has it. When none has it, the first namespace of the search order,
    /// where the caller reports the object missing or does nothing for IF
    /// EXISTS. None only when the search order is empty.
    fn find_unqualified_existing<F>(
        &self,
        object_name: &str,
        namespace_has_object: F,
    ) -> Option<NamespaceRef>
    where
        F: Fn(&Schema, NamespaceId, &str) -> bool,
    {
        // Only check the temp schema when a temp database actually exists.
        // This avoids expensive schema construction/lookup on every table
        // resolution when no temp objects have been created.
        if self.has_temp_schema
            && self.with_schema(crate::TEMP_DB_ID, |schema| {
                namespace_has_object(schema, NamespaceId::ROOT, object_name)
            })
        {
            return Some(NamespaceRef::root_of(crate::TEMP_DB_ID));
        }

        self.search_order
            .iter()
            .copied()
            .find(|namespace| {
                self.with_schema(namespace.database_id, |schema| {
                    namespace_has_object(schema, namespace.id, object_name)
                })
            })
            .or_else(|| self.search_order.first().copied())
    }

    /// The namespace of the table, view or materialized view named
    /// `qualified_name`.
    pub(crate) fn resolve_existing_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.find_existing_table(qualified_name)?.ok_or_else(|| {
            LimboError::ParseError(format!("no such object: {}", qualified_name.name.as_str()))
        })
    }

    /// Like `resolve_existing_table`, for a table that a statement reads or
    /// writes. A table in a database that does not exist is a missing table
    /// here, as in SQLite's sqlite3LocateTable.
    pub(crate) fn resolve_queried_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        if let Some(db_name) = &qualified_name.namespace {
            if self
                .namespace_database_id(&normalize_ident(
                    self.schema().ident_rules(),
                    db_name.as_str(),
                ))
                .is_none()
            {
                return Err(LimboError::ParseError(format!(
                    "no such table: {}",
                    crate::util::table_name_for_error(qualified_name)
                )));
            }
        }
        self.resolve_existing_table(qualified_name)
    }

    pub(crate) fn resolve_existing_table_named(&self, table_name: &str) -> Result<NamespaceRef> {
        self.find_existing_table_named(table_name)
            .ok_or_else(|| LimboError::ParseError(format!("no such object: {table_name}")))
    }

    pub(crate) fn find_existing_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<Option<NamespaceRef>> {
        if qualified_name.namespace.is_some() {
            return self.resolve_namespace(qualified_name).map(Some);
        }
        Ok(self.find_existing_table_named(qualified_name.name.as_str()))
    }

    fn find_existing_table_named(&self, table_name: &str) -> Option<NamespaceRef> {
        // A TEMP view or trigger carries a scope (so explicit `aux.table`
        // references still see its own database below), but the scope does
        // not restrict unqualified names: SQLite's schema fixer skips TEMP
        // objects entirely (`bTemp` in sqlite3FixInit, attach.c:547, checked
        // by fixSelectCb at attach.c:495), so a TEMP view resolves names the
        // same way a top-level query does, sqlite_schema included.
        if let Some(ctx) = self.database_scope.borrow().as_ref() {
            if ctx.restricts_db_references() {
                // The virtual tables of main are found from the namespaces of
                // main only: an attached database's view or trigger sees its
                // own database, as SQLite's fixer binds it there.
                if ctx.namespace.database_id == crate::MAIN_DB_ID
                    && !self.with_schema(ctx.namespace.database_id, |schema| {
                        Self::namespace_has_table_like_object(schema, ctx.namespace.id, table_name)
                    })
                {
                    if let Some(root) = self.root_virtual_table(table_name) {
                        return Some(root);
                    }
                }
                return Some(ctx.namespace);
            }
        }

        if let Some(namespace) = Self::namespace_of_schema_table(table_name) {
            return Some(namespace);
        }

        let found =
            self.find_unqualified_existing(table_name, Self::namespace_has_table_like_object);
        match found {
            Some(namespace)
                if self.with_schema(namespace.database_id, |schema| {
                    Self::namespace_has_table_like_object(schema, namespace.id, table_name)
                }) =>
            {
                Some(namespace)
            }
            other => self.root_virtual_table(table_name).or(other),
        }
    }

    /// The root namespace of the main database when it has a virtual table
    /// called `table_name`. The engine's virtual tables, such as table-valued
    /// functions and a frontend's catalog tables, exist only there and are
    /// found from every namespace, the way PostgreSQL's `pg_catalog` is on
    /// every search path.
    fn root_virtual_table(&self, table_name: &str) -> Option<NamespaceRef> {
        self.with_schema(crate::MAIN_DB_ID, |schema| {
            matches!(
                schema.get_table(NamespaceId::ROOT, table_name).as_deref(),
                Some(crate::schema::Table::Virtual(_))
            )
        })
        .then(|| NamespaceRef::root_of(crate::MAIN_DB_ID))
    }

    fn namespace_of_schema_table(table_name: &str) -> Option<NamespaceRef> {
        if table_name.eq_ignore_ascii_case(crate::schema::TEMP_SCHEMA_TABLE_NAME)
            || table_name.eq_ignore_ascii_case(crate::schema::TEMP_SCHEMA_TABLE_NAME_ALT)
        {
            return Some(NamespaceRef::root_of(crate::TEMP_DB_ID));
        }

        if table_name.eq_ignore_ascii_case(crate::schema::SCHEMA_TABLE_NAME)
            || table_name.eq_ignore_ascii_case(crate::schema::SCHEMA_TABLE_NAME_ALT)
        {
            return Some(NamespaceRef::root_of(crate::MAIN_DB_ID));
        }

        None
    }

    pub(super) fn namespace_has_table_like_object(
        schema: &Schema,
        namespace: NamespaceId,
        table_name: &str,
    ) -> bool {
        schema.get_table(namespace, table_name).is_some()
            || schema.get_view(namespace, table_name).is_some()
            || schema
                .get_materialized_view(namespace, table_name)
                .is_some()
            || schema.get_sequence(namespace, table_name).is_some()
    }

    pub(crate) fn resolve_existing_index(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.find_existing_index(qualified_name)?.ok_or_else(|| {
            LimboError::ParseError(format!(
                "no such object: {}",
                normalize_ident(self.schema().ident_rules(), qualified_name.name.as_str())
            ))
        })
    }

    pub(crate) fn find_existing_index(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<Option<NamespaceRef>> {
        if qualified_name.namespace.is_some() {
            return self.resolve_namespace(qualified_name).map(Some);
        }

        Ok(self.find_unqualified_existing(qualified_name.name.as_str(), Self::namespace_has_index))
    }

    fn namespace_has_index(schema: &Schema, namespace: NamespaceId, index_name: &str) -> bool {
        schema.get_index_by_name(namespace, index_name).is_some()
    }

    pub(crate) fn resolve_existing_trigger(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        if qualified_name.namespace.is_some() {
            return self.resolve_namespace(qualified_name);
        }

        let trigger_name = qualified_name.name.as_str();
        self.resolve_unqualified_existing(trigger_name, Self::namespace_has_trigger)
    }

    fn namespace_has_trigger(schema: &Schema, namespace: NamespaceId, trigger_name: &str) -> bool {
        schema.get_trigger(namespace, trigger_name).is_some()
    }

    pub(crate) fn find_existing_sequence(&self, seq_name: &str) -> Option<NamespaceRef> {
        self.find_unqualified_existing(seq_name, |schema, namespace, seq_name| {
            schema.get_sequence(namespace, seq_name).is_some()
        })
    }

    /// The namespace and bare name of the sequence whose mangled name is
    /// `mangled`. A column default read from the stored text of a table of
    /// a namespace names its serial sequence so, since that text names the
    /// table by its mangled name too.
    pub(crate) fn sequence_of_mangled_name(&self, mangled: &str) -> Option<(NamespaceRef, String)> {
        self.with_schema(crate::MAIN_DB_ID, |schema| {
            let (id, name) = schema.demangle_name(mangled);
            (!id.is_root() && schema.has_sequence(id, name)).then(|| {
                (
                    NamespaceRef {
                        database_id: crate::MAIN_DB_ID,
                        id,
                    },
                    name.to_string(),
                )
            })
        })
    }

    /// `seq_name` qualified with the namespace it resolved to, for the
    /// opcodes that look a sequence up again by its name when the statement
    /// runs.
    pub(crate) fn runtime_sequence_name(&self, namespace: NamespaceRef, seq_name: &str) -> String {
        let namespace_name = self
            .name_of_namespace(namespace)
            .expect("the namespace of a sequence has a name");
        self.schema
            .ident_rules()
            .text_of_names(&[namespace_name.as_str(), seq_name])
    }

    /// The namespace that the qualifier of `qualified_name` refers to, or
    /// the one an unqualified name is in: the scope's own namespace inside
    /// the body of a trigger or a view, else the root of main.
    pub(crate) fn resolve_namespace(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        let resolved = self.resolve_namespace_without_usage(qualified_name)?;
        if let Some(name) = &qualified_name.namespace {
            let name = normalize_ident(self.schema().ident_rules(), name.as_str());
            self.check_namespace_usage(resolved, &name)?;
        }
        Ok(resolved)
    }

    /// [`CatalogContext::resolve_namespace`] for a statement that creates an
    /// object, which needs CREATE on the namespace and not USAGE.
    fn resolve_namespace_without_usage(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        let resolved = if let Some(db_name) = &qualified_name.namespace {
            let db_name_normalized = normalize_ident(self.schema().ident_rules(), db_name.as_str());
            self.namespace_named(&db_name_normalized).ok_or_else(|| {
                LimboError::InvalidArgument(format!("no such database: {db_name_normalized}"))
            })
        } else if let Some(ctx) = self.database_scope.borrow().as_ref() {
            if ctx.restricts_db_references() {
                Ok(ctx.namespace)
            } else {
                Ok(NamespaceRef::root_of(crate::MAIN_DB_ID))
            }
        } else {
            Ok(NamespaceRef::root_of(crate::MAIN_DB_ID))
        }?;

        // A trigger or view can only reference tables in its own database.
        // This only fires for explicitly qualified names (e.g. "aux.table")
        // since unqualified names already resolve to the object's own
        // database above.
        if let Some(ctx) = self.database_scope.borrow().as_ref() {
            if !ctx.restricts_db_references() {
                return Ok(resolved);
            }
            if resolved.database_id != ctx.namespace.database_id {
                let db_name = qualified_name
                    .namespace
                    .as_ref()
                    .map(|n| n.as_str())
                    .unwrap_or("main");
                return Err(LimboError::ParseError(format!(
                    "{} {} cannot reference objects in database {}",
                    ctx.kind, ctx.object_name, db_name
                )));
            }
        }

        Ok(resolved)
    }

    /// Resolve the namespace that CREATE puts an object named
    /// `qualified_name` in.
    pub(crate) fn resolve_namespace_for_create(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        if qualified_name.namespace.is_some() {
            return self.resolve_namespace_without_usage(qualified_name);
        }
        self.search_order.first().copied().ok_or_else(|| {
            LimboError::ParseError("no schema has been selected to create in".to_string())
        })
    }

    /// The database that namespace `name` refers to. `name` is normalized.
    pub(crate) fn namespace_database_id(&self, name: &str) -> Option<usize> {
        self.qualifiers.database_id(name)
    }

    /// The namespace called `name`, whatever the statement is being
    /// compiled for. `name` is normalized.
    pub(crate) fn namespace_named(&self, name: &str) -> Option<NamespaceRef> {
        self.qualifiers.get(name).map(|namespace| namespace.target)
    }

    /// Get the database name for a given database index.
    /// Returns "main" for index 0, "temp" for index 1, and the alias for attached databases.
    pub(crate) fn namespace_name(&self, index: usize) -> Option<String> {
        self.qualifiers
            .of_database(index)
            .map(|namespace| namespace.name)
    }

    /// The name of `namespace`: the database's name for a root namespace,
    /// else the name the namespace was added under.
    pub(crate) fn name_of_namespace(&self, namespace: NamespaceRef) -> Option<String> {
        self.qualifiers.name_of(namespace)
    }
}

impl AggregateClauses {
    /// The clauses of a function call with these parts.
    pub(crate) fn new(
        distinctness: &Option<ast::Distinctness>,
        order_by: &[ast::SortedColumn],
        within_group: &[ast::SortedColumn],
        filter_over: &ast::FunctionTail,
    ) -> Self {
        Self {
            distinct: distinctness.is_some(),
            order_by: !order_by.is_empty(),
            within_group: within_group.len(),
            filter: filter_over.filter_clause.is_some(),
            over: filter_over.over_clause.is_some(),
        }
    }

    /// Whether the call has one of the clauses.
    fn any(self) -> bool {
        self.distinct || self.order_by || self.within_group > 0 || self.filter || self.over
    }

    /// Fails when the call of scalar function `name` has one of the clauses.
    /// ORDER BY, OVER and FILTER are reported as on a call of a built-in
    /// scalar function.
    fn check_scalar_function(self, name: &str) -> Result<()> {
        let clause = if self.distinct {
            Some(AggregateClause::Distinct)
        } else if self.within_group > 0 {
            Some(AggregateClause::WithinGroup)
        } else {
            super::expr::refused_clause(true, self.filter, self.over, self.order_by)
        };
        clause.map_or(Ok(()), |clause| {
            Err(LimboError::InvalidFunctionType {
                name: name.to_string(),
                clause,
            })
        })
    }
}

/// Fails when `expr`, in which the calls of SQL functions are inlined, is
/// more than [MAX_INLINE_DEPTH] levels deep. `expr` is the top of an
/// expression. A subquery in it is compiled on its own, so its depth is
/// not counted.
pub(crate) fn check_inlined_depth(expr: &ast::Expr) -> Result<()> {
    if is_deeper_than(expr, MAX_INLINE_DEPTH)? {
        return Err(LimboError::NotSupported(format!(
            "an expression that is nested more than {MAX_INLINE_DEPTH} levels deep after the \
             calls of SQL functions in it are inlined is not supported"
        )));
    }
    Ok(())
}

/// Whether `expr` is more than `levels` levels deep. It calls itself for
/// at most `levels` levels.
pub(super) fn is_deeper_than(expr: &ast::Expr, levels: usize) -> Result<bool> {
    use crate::translate::expr::{walk_expr, WalkControl};

    if levels == 0 {
        return Ok(true);
    }
    // The walk gives `expr` first and then each expression that `expr`
    // holds.
    let mut is_expr_itself = true;
    let mut is_deeper = false;
    walk_expr(expr, &mut |inner| {
        if std::mem::take(&mut is_expr_itself) {
            return Ok(WalkControl::Continue);
        }
        is_deeper = is_deeper || is_deeper_than(inner, levels - 1)?;
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(is_deeper)
}

/// Fails when `body`, the body of SQL function `name`, calls an aggregate
/// or window function: a function that is one, or any function with a
/// clause that only such a function takes. The engine compiles the body in
/// place of a call of a scalar function. An aggregate in it would compute
/// one value for the rows of the query that has the call. `dialect` and
/// `symbol_table` find the functions, as for a statement.
pub(crate) fn check_sql_function_body(
    name: &str,
    body: &ast::Expr,
    dialect: &dyn crate::dialect::Dialect,
    symbol_table: &SymbolTable,
) -> Result<()> {
    use crate::translate::expr::{walk_expr, WalkControl};

    let mut calls_aggregate = false;
    walk_expr(body, &mut |expr| {
        // Only an aggregate takes `*` in place of its arguments.
        if matches!(expr, ast::Expr::FunctionCallStar { .. }) {
            calls_aggregate = true;
        }
        if let ast::Expr::FunctionCall {
            name,
            args,
            distinctness,
            order_by,
            within_group,
            filter_over,
            ..
        } = expr
        {
            let has_clause =
                AggregateClauses::new(distinctness, order_by, within_group, filter_over).any();
            // A name that is not found is an error of the statement that
            // calls the function.
            let is_aggregate = resolve_function(dialect, symbol_table, name.as_str(), args.len())
                .is_ok_and(|func| {
                    func.is_some_and(|func| func.is_aggregate() || matches!(func, Func::Window(_)))
                });
            if has_clause || is_aggregate {
                calls_aggregate = true;
            }
        }
        Ok(WalkControl::Continue)
    })?;
    if calls_aggregate {
        return Err(LimboError::NotSupported(format!(
            "an aggregate or window function in the body of function {name} is not supported"
        )));
    }
    Ok(())
}

/// The function that a statement names `name` and calls with `arg_count`
/// arguments. The dialect owns the function name surface of user SQL;
/// extension functions resolve after it.
fn resolve_function(
    dialect: &dyn crate::dialect::Dialect,
    symbol_table: &SymbolTable,
    name: &str,
    arg_count: usize,
) -> Result<Option<Func>, LimboError> {
    match dialect.resolve_function(name, arg_count)? {
        Some(func) => Ok(Some(func)),
        None => Ok(symbol_table
            .resolve_function(name, arg_count)
            .map(Func::External)),
    }
}

/// Adds `count` to `added`, the expressions that inlining has added for a
/// call of function `called`, and fails when they are too many.
pub(super) fn count_added_expressions(added: &mut usize, count: usize, called: &str) -> Result<()> {
    *added = added.saturating_add(count);
    if *added > MAX_INLINED_EXPRESSIONS {
        return Err(LimboError::NotSupported(format!(
            "function {called} stands for more than {MAX_INLINED_EXPRESSIONS} expressions \
             with the bodies of its functions in place of the calls, which is not supported"
        )));
    }
    Ok(())
}

/// How many expressions `expr` is: itself and the expressions that it holds.
fn expression_count(expr: &ast::Expr) -> Result<usize> {
    use crate::translate::expr::{walk_expr, WalkControl};

    let mut count = 0usize;
    walk_expr(expr, &mut |_: &ast::Expr| {
        count += 1;
        Ok(WalkControl::Continue)
    })?;
    Ok(count)
}

/// How many times `body`, the body of an SQL function with
/// `parameter_count` parameters, reads each parameter.
fn parameter_uses(body: &ast::Expr, parameter_count: usize) -> Result<Vec<usize>> {
    use crate::translate::expr::{walk_expr, WalkControl};

    let mut uses = vec![0usize; parameter_count];
    walk_expr(body, &mut |expr: &ast::Expr| {
        if let ast::Expr::Parameter(parameter) = expr {
            let position = parameter.index.get() as usize - 1;
            crate::turso_assert!(
                position < parameter_count,
                "the body of an SQL function reads a parameter that the function does not have"
            );
            uses[position] += 1;
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(uses)
}

/// Replaces each parameter in `body`, the body of an SQL function, by its
/// argument of `args`.
fn substitute_arguments(body: &mut ast::Expr, args: &[Cow<'_, ast::Expr>]) -> Result<()> {
    use crate::translate::expr::{walk_expr_mut, WalkControl};

    walk_expr_mut(body, &mut |expr| {
        let ast::Expr::Parameter(parameter) = expr else {
            return Ok(WalkControl::Continue);
        };
        *expr = args[parameter.index.get() as usize - 1]
            .clone()
            .into_owned();
        // A variable inside the argument is a parameter of the calling
        // statement, not of the function.
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(())
}

/// Who wrote a call of an SQL function, which decides whether the call
/// needs USAGE on the namespace that qualifies the name of the function.
#[derive(Clone, Copy)]
pub(crate) enum WrittenCall {
    /// The statement wrote the call, so it needs USAGE, as PostgreSQL's
    /// LookupExplicitNamespace decides when it analyzes the statement.
    ByStatement,
    /// A definition that is stored, such as a column default, has the call.
    /// PostgreSQL keeps the function it found when the definition was
    /// created, so the call needs no USAGE.
    InDefinition,
}

/// The `permission denied for schema` error of a role that lacks USAGE on
/// the namespace that a qualifier `name` names.
pub(crate) fn namespace_usage_denied(name: &str) -> LimboError {
    LimboError::PermissionDenied(Box::new(PermissionDenied::privilege(
        Action::Read,
        Object::Schema(name.to_string()),
    )))
}

/// Whether `role` may look objects up in `namespace`. A namespace of an
/// attached database and the root namespace need no USAGE; any other
/// namespace needs it, as the dialect decides.
pub(crate) fn role_may_use_namespace(
    dialect: &dyn crate::dialect::Dialect,
    schema: &Schema,
    namespace: NamespaceRef,
    role: RoleId,
) -> bool {
    namespace.database_id != crate::MAIN_DB_ID
        || namespace.id.is_root()
        || dialect.role_has_namespace_privilege(schema, namespace.id, role, ast::Privilege::Usage)
}
