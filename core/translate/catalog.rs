use std::borrow::Cow;
use std::cell::RefCell;

use crate::ast;
use rustc_hash::FxHashMap as HashMap;

use crate::alloc::TursoIteratorExt;
use crate::function::Func;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::Schema;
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
    search_order: Vec<NamespaceRef>,
}

/// How deep the expression that takes the place of a call may be, counted in
/// expressions that hold one another, from the call down. The code that
/// compiles an expression calls itself for each level, so a deeper
/// expression would run out of stack: a debug build with a 2 MiB stack does
/// at a depth between 360 and 400. A function whose body calls the
/// function again would otherwise be inlined forever.
const MAX_INLINE_DEPTH: usize = 128;

/// How many calls of SQL functions are inlined in place of one call of a
/// statement. Each call that a body makes more than once multiplies the
/// size of the expression, so a short chain of functions could make an
/// expression too large to compile.
const MAX_INLINED_CALLS: usize = 1000;

/// The clauses of a function call that only an aggregate or a window
/// function takes.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AggregateClauses {
    pub distinct: bool,
    pub order_by: bool,
    pub within_group: bool,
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
            search_order: qualifiers
                .search_order(search_path)
                .into_iter()
                .map(|namespace| namespace.target)
                .collect(),
        }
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
        }
    }

    pub fn schema(&self) -> &Schema {
        self.schema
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

    /// The function of the dialect or of an extension that a call of `name`
    /// with `arg_count` arguments calls.
    pub fn resolve_function(
        &self,
        name: &ast::FunctionName,
        arg_count: usize,
    ) -> Result<Option<Func>, LimboError> {
        match name.unqualified() {
            Some(name) => self.resolve_unqualified_function(name, arg_count),
            // A function of a namespace is not one of the dialect's own
            // functions, which have names without a namespace.
            None => Ok(self
                .symbol_table
                .resolve_call(name, arg_count)
                .map(Func::External)),
        }
    }

    /// [CatalogContext::resolve_function] for a call that names function
    /// `func_name` and no namespace.
    pub fn resolve_unqualified_function(
        &self,
        func_name: &str,
        arg_count: usize,
    ) -> Result<Option<Func>, LimboError> {
        // The dialect owns the function name surface of user SQL; extension
        // functions resolve after it.
        match self.dialect.resolve_function(func_name, arg_count)? {
            Some(func) => Ok(Some(func)),
            None => Ok(self
                .symbol_table
                .resolve_function(func_name, arg_count)
                .map(Func::External)),
        }
    }

    /// The expression that the engine compiles in place of a call of
    /// function `name` with `args`, or None when the call is not of an SQL
    /// function: it is of a built-in function, an extension function, or no
    /// function at all. A function of the dialect's own comes first, then an
    /// SQL function, then an extension function, so callers ask for the
    /// expression before they look the name up. The calls of SQL functions
    /// inside the expression are inlined too, but not the ones inside the
    /// subqueries of `args`, which are compiled on their own.
    pub(crate) fn inline_function_call(
        &self,
        name: &ast::FunctionName,
        args: &[Box<ast::Expr>],
        clauses: AggregateClauses,
    ) -> Result<Option<ast::Expr>> {
        let mut inlined_calls = 1;
        let Some(mut inlined) =
            self.inline_one_function_call(name, args, clauses, name, 0, &mut inlined_calls)?
        else {
            return Ok(None);
        };
        self.inline_function_calls_in(&mut inlined, name, 1, &mut inlined_calls)?;
        Ok(Some(inlined))
    }

    /// Inlines the calls of SQL functions in `expr`. `expr` is a part of
    /// the expression that takes the place of a call of function
    /// `called`, `depth` levels below that call, and `inlined_calls` counts
    /// the calls inlined for it.
    fn inline_function_calls_in(
        &self,
        expr: &mut ast::Expr,
        called: &ast::FunctionName,
        depth: usize,
        inlined_calls: &mut usize,
    ) -> Result<()> {
        use crate::translate::expr::{walk_expr_mut, WalkControl};

        if depth > MAX_INLINE_DEPTH {
            return Err(LimboError::NotSupported(format!(
                "function {called} stands for an expression that is nested more than \
                 {MAX_INLINE_DEPTH} levels deep, which is not supported"
            )));
        }
        if let ast::Expr::FunctionCall { name, args, .. } = &*expr {
            let clauses = AggregateClauses::of(expr);
            if let Some(inlined) =
                self.inline_one_function_call(name, args, clauses, called, depth, inlined_calls)?
            {
                count_inlined_calls(inlined_calls, 1, called)?;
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
            self.inline_function_calls_in(inner, called, depth + 1, inlined_calls)?;
            Ok(WalkControl::SkipChildren)
        })?;
        Ok(())
    }

    /// The body of the SQL function that a call of `name` with `args`
    /// calls, with `args` in place of the parameters and the calls inside it
    /// as the dialect wrote them. None when the call is not of an SQL
    /// function. The call is a part of the expression that takes the place
    /// of a call of function `called`, `depth` levels below that call, and
    /// `inlined_calls` counts the calls inlined for it.
    fn inline_one_function_call(
        &self,
        name: &ast::FunctionName,
        args: &[Box<ast::Expr>],
        clauses: AggregateClauses,
        called: &ast::FunctionName,
        depth: usize,
        inlined_calls: &mut usize,
    ) -> Result<Option<ast::Expr>> {
        let Some(function) = self.resolve_sql_function(name, args.len())? else {
            return Ok(None);
        };
        clauses.check_scalar_function(name)?;
        let mut body = function.body;
        let uses = parameter_uses(&body, args.len())?;
        // The argument that takes the place of each parameter. One that the
        // body reads more than once is a copy with its calls inlined.
        let mut substitutes: Vec<Cow<'_, ast::Expr>> = Vec::with_capacity(args.len());
        for (position, arg) in args.iter().enumerate() {
            let is_literal = match &**arg {
                ast::Expr::Literal(_) | ast::Expr::Parameter(_) => true,
                ast::Expr::Unary(ast::UnaryOperator::Negative, operand) => {
                    matches!(**operand, ast::Expr::Literal(ast::Literal::Numeric(_)))
                }
                _ => false,
            };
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
            // so a call with such an argument is not inlined. The calls of
            // SQL functions in the argument are inlined first, so what such
            // a function computes decides and not how it is declared. The
            // limits on inlining then also end the look at functions that
            // call each other.
            let calls_before = *inlined_calls;
            let mut inlined = (**arg).clone();
            self.inline_function_calls_in(&mut inlined, called, depth + 1, inlined_calls)?;
            if self.can_give_another_value(&inlined)? {
                return Err(LimboError::NotSupported(format!(
                    "function {name} reads parameter {} more than once, and an argument \
                     for it that can give a different value each time it is computed is \
                     not supported",
                    position + 1
                )));
            }
            // Each further copy of the argument has the same calls.
            let calls_in_argument = *inlined_calls - calls_before;
            count_inlined_calls(
                inlined_calls,
                (uses[position] - 1).saturating_mul(calls_in_argument),
                called,
            )?;
            substitutes.push(Cow::Owned(inlined));
        }
        substitute_arguments(&mut body, &substitutes)?;
        Ok(Some(body))
    }

    /// Whether computing `expr` twice in one statement can give two values:
    /// it has a subquery, which is not looked into, or calls a function that
    /// changes within a statement.
    fn can_give_another_value(&self, expr: &ast::Expr) -> Result<bool> {
        use crate::translate::expr::{expr_contains_function, is_volatile_function};

        Ok(expr_contains_subquery(expr)
            || expr_contains_function(expr, self, |func| {
                is_volatile_function(func, self.dialect.as_ref())
            })?)
    }

    /// Fails when a call of `name` with `argument_count` arguments calls an
    /// SQL function, for `place`, such as "an index", which keeps the values
    /// that the call computes. They would be computed with the function as
    /// it is defined now, and would not match a later definition of it.
    pub(crate) fn refuse_sql_function_call(
        &self,
        name: &ast::FunctionName,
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

    /// [`crate::Dialect::stored_function_namespace`] for a call of function
    /// `name` with `argument_count` arguments.
    pub(crate) fn stored_function_namespace(
        &self,
        name: &ast::FunctionName,
        argument_count: usize,
    ) -> Result<Option<ast::Name>> {
        // A call that names a namespace is stored as written.
        let Some(name) = name.unqualified() else {
            return Ok(None);
        };
        // A name of a function of the dialect's own names no SQL function.
        if !matches!(
            self.dialect.resolve_function(name, argument_count),
            Ok(None)
        ) {
            return Ok(None);
        }
        self.dialect
            .stored_function_namespace(&self.function_scope(), name, argument_count)
    }

    /// The SQL function that a call of `name` with `argument_count`
    /// arguments calls, or None when the call is of a built-in function, an
    /// extension function, or no function at all.
    fn resolve_sql_function(
        &self,
        name: &ast::FunctionName,
        argument_count: usize,
    ) -> Result<Option<crate::dialect::SqlFunction>> {
        // A name with the wrong number of arguments for a built-in function
        // is still that function's name.
        if name.unqualified().is_some_and(|name| {
            !matches!(
                self.dialect.resolve_function(name, argument_count),
                Ok(None)
            )
        }) {
            return Ok(None);
        }
        let function =
            self.dialect
                .resolve_sql_function(&self.function_scope(), name, argument_count)?;
        if let Some(function) = &function {
            crate::turso_assert!(
                !expr_contains_subquery(&function.body),
                "the body of an SQL function has a subquery"
            );
        }
        Ok(function)
    }

    /// What the dialect looks its own functions up in.
    fn function_scope(&self) -> crate::dialect::FunctionScope<'_> {
        crate::dialect::FunctionScope {
            schema: self.schema,
            qualifiers: self.qualifiers,
            search_order: &self.search_order,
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

    fn namespace_has_table_like_object(
        schema: &Schema,
        namespace: NamespaceId,
        table_name: &str,
    ) -> bool {
        schema.get_table(namespace, table_name).is_some()
            || schema.get_view(namespace, table_name).is_some()
            || schema
                .get_materialized_view(namespace, table_name)
                .is_some()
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

        let index_name = normalize_ident(self.schema().ident_rules(), qualified_name.name.as_str());
        Ok(self.find_unqualified_existing(&index_name, Self::namespace_has_index))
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
            return self.resolve_namespace(qualified_name);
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
    /// The clauses of `call`, which is a function call.
    pub(crate) fn of(call: &ast::Expr) -> Self {
        let ast::Expr::FunctionCall {
            distinctness,
            order_by,
            within_group,
            filter_over,
            ..
        } = call
        else {
            panic!("AggregateClauses::of expects a function call, got {call:?}");
        };
        Self::new(distinctness, order_by, within_group, filter_over)
    }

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
            within_group: !within_group.is_empty(),
            filter: filter_over.filter_clause.is_some(),
            over: filter_over.over_clause.is_some(),
        }
    }

    /// Fails when the call of scalar function `name` has one of the clauses.
    /// ORDER BY, OVER and FILTER are reported as on a call of a built-in
    /// scalar function.
    fn check_scalar_function(self, name: &ast::FunctionName) -> Result<()> {
        let clause = if self.distinct {
            Some(AggregateClause::Distinct)
        } else if self.within_group {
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

/// Adds `calls` to `inlined_calls`, the calls of SQL functions inlined for
/// a call of function `called`, and fails when they are too many.
fn count_inlined_calls(
    inlined_calls: &mut usize,
    calls: usize,
    called: &ast::FunctionName,
) -> Result<()> {
    *inlined_calls = inlined_calls.saturating_add(calls);
    if *inlined_calls > MAX_INLINED_CALLS {
        return Err(LimboError::NotSupported(format!(
            "function {called} stands for an expression with more than \
             {MAX_INLINED_CALLS} calls of functions that are inlined, \
             which is not supported"
        )));
    }
    Ok(())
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
