use std::cell::RefCell;

use crate::ast;
use rustc_hash::FxHashMap as HashMap;

use crate::alloc::TursoIteratorExt;
use crate::dialect::RelationScope;
use crate::function::Func;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{Relation, RelationKind, RelationKinds, RelationObject, Schema, Table};
use crate::security::permission::{Action, Object, PermissionDenied};
use crate::security::roles::{RoleId, UsageRole, UsageState};
use crate::sync::Arc;
use crate::util::normalize_ident;
use crate::{DatabaseCatalog, LimboError, Result, RwLock, SymbolTable};

use super::collate::TextCollation;
use super::plan::BitSet;

pub(crate) struct CatalogContext<'a> {
    schema: &'a Schema,
    database_schemas: &'a RwLock<HashMap<usize, Arc<Schema>>>,
    temp_database: &'a RwLock<Option<Box<crate::connection::TempDatabase>>>,
    attached_databases: &'a RwLock<DatabaseCatalog>,
    qualifiers: &'a crate::Qualifiers,
    non_main_schema_cache: RefCell<HashMap<usize, Arc<Schema>>>,
    pub(super) symbol_table: &'a SymbolTable,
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
    search_order_without_catalog: crate::namespace::SearchOrder,
    /// `search_order_without_catalog`, and the root namespace of main, which holds the dialect's
    /// catalog, at the catalog's place. The typer looks up unqualified names in this order.
    search_order: crate::namespace::SearchOrder,
    /// The role that needs USAGE on a schema to look up an object in it, as in `app.t`.
    /// None for an internal statement or a superuser. The typer shares it.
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

/// Context for restricting table resolution while compiling the body of a
/// database object (a trigger or a view). Mirrors SQLite's view/trigger
/// schema fixer (`sqlite3FixSelect`/`DbFixer` in `src/fix.c`): unqualified
/// table names inside the object's body resolve within the database the
/// object itself lives in, not through the normal temp-first search.
#[derive(Debug, Clone)]
pub(super) struct DatabaseScopeContext {
    /// The namespace the object belongs to.
    pub(super) namespace: NamespaceRef,
    /// "trigger" or "view" (for error messages).
    pub kind: &'static str,
    /// The object's own name (for error messages).
    pub(super) object_name: String,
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
        temp_database: &'a RwLock<Option<Box<crate::connection::TempDatabase>>>,
        attached_databases: &'a RwLock<DatabaseCatalog>,
        qualifiers: &'a crate::Qualifiers,
        symbol_table: &'a SymbolTable,
        dialect: Arc<dyn crate::dialect::Dialect>,
        search_path: Option<&[String]>,
    ) -> Self {
        let has_temp_schema = temp_database.read().is_some();
        let search_order_without_catalog = qualifiers.search_order_targets(search_path);
        let search_order = qualifiers
            .search_order_with_catalog(search_path, dialect.facts().schema.catalog_namespace_name);
        Self {
            schema,
            database_schemas,
            temp_database,
            attached_databases,
            qualifiers,
            non_main_schema_cache: RefCell::new(HashMap::default()),
            symbol_table,
            dialect,
            database_scope: RefCell::new(None),
            has_temp_schema,
            search_order_without_catalog,
            search_order,
            usage_role: UsageRole::none(),
        }
    }

    /// Makes the lookups of the statement need USAGE of `role` on the
    /// namespaces of the main database, as in PostgreSQL: a name without a
    /// qualifier is not looked up in a namespace without it, so the search
    /// order leaves those out, and a name qualified with one fails with
    /// `permission denied` (see [`CatalogContext::check_namespace_usage`]).
    /// The catalog gets a new usage role, which its earlier forks and the
    /// typer do not share. Thus call it before the first fork, and start the
    /// typer again after it.
    pub(super) fn require_usage_for(&mut self, role: RoleId) {
        let (schema, dialect) = (self.schema, self.dialect.clone());
        for order in [
            &mut self.search_order_without_catalog,
            &mut self.search_order,
        ] {
            order.retain(|namespace| role_may_use_namespace(&*dialect, schema, *namespace, role));
        }
        self.usage_role = UsageRole::of_statement(role);
    }

    /// Where the statement looks up a type, function, operator or catalog table that is written
    /// without a schema, in order. The dialect's catalog is the root namespace of main.
    pub(super) fn search_order(&self) -> &[NamespaceRef] {
        &self.search_order
    }

    /// Runs `f` with no USAGE checks, for an expression of a definition that
    /// is stored. PostgreSQL keeps the objects that such a definition names,
    /// so using it needs no USAGE on their namespaces.
    pub(super) fn without_usage_checks<T>(&self, f: impl FnOnce() -> T) -> T {
        let role = self.usage_role.replace(None);
        let result = f();
        self.usage_role.replace(role);
        result
    }

    /// Runs `f` with the statement role's USAGE checks, for an SQL function body. PostgreSQL
    /// binds the body as the caller, and tursopg refuses SECURITY DEFINER.
    pub(super) fn as_caller_of_function_body<T>(&self, f: impl FnOnce() -> T) -> T {
        let role = self.usage_role.replace(self.usage_role.statement_role());
        let result = f();
        self.usage_role.replace(role);
        result
    }

    /// Sets the roles that need USAGE for a lookup and returns the old ones.
    /// [UsageState::NONE] while the statement compiles something as the superuser.
    pub(super) fn replace_usage_state(&self, state: UsageState) -> UsageState {
        self.usage_role.replace_state(state)
    }

    /// The role that needs USAGE for a lookup, shared with the typer.
    pub(super) fn usage_role(&self) -> &UsageRole {
        &self.usage_role
    }

    /// The role whose USAGE on a namespace a name that the statement writes
    /// needs, or None when no role needs it. As in PostgreSQL, a definition
    /// that is stored, such as the body of a view, needs none: it was checked
    /// when it was created, and PostgreSQL keeps the objects it names rather
    /// than their names.
    pub(super) fn lookup_usage_role(&self) -> Option<RoleId> {
        self.usage_role
            .get()
            .filter(|_| self.database_scope.borrow().is_none())
    }

    /// Fails with `permission denied for schema` when the statement looks an
    /// object up in `namespace`, which a qualifier `name` names, and its role
    /// lacks USAGE on it.
    pub(super) fn check_namespace_usage(&self, namespace: NamespaceRef, name: &str) -> Result<()> {
        let Some(role) = self.lookup_usage_role() else {
            return Ok(());
        };
        if role_may_use_namespace(&*self.dialect, self.schema, namespace, role) {
            return Ok(());
        }
        Err(namespace_usage_denied(name))
    }

    pub(super) fn fork(&self) -> Self {
        Self {
            schema: self.schema,
            database_schemas: self.database_schemas,
            temp_database: self.temp_database,
            attached_databases: self.attached_databases,
            qualifiers: self.qualifiers,
            non_main_schema_cache: RefCell::new(HashMap::default()),
            symbol_table: self.symbol_table,
            dialect: self.dialect.clone(),
            database_scope: RefCell::new(self.database_scope.borrow().clone()),
            has_temp_schema: self.has_temp_schema,
            search_order_without_catalog: self.search_order_without_catalog.clone(),
            search_order: self.search_order.clone(),
            usage_role: self.usage_role.clone(),
        }
    }

    pub fn schema(&self) -> &Schema {
        self.schema
    }

    /// The context for an internal statement about SQLite tables that core writes while
    /// it compiles this statement. No search path and no USAGE checks.
    pub(super) fn for_internal_statement(&self) -> Self {
        Self::new(
            self.schema,
            self.database_schemas,
            self.temp_database,
            self.attached_databases,
            self.qualifiers,
            self.symbol_table,
            self.dialect.get_internal_dialect(),
            None,
        )
    }

    /// The typer for the statement's schema. For code that holds a typed node or column,
    /// which only a typed dialect makes.
    #[track_caller]
    pub(super) fn typer(&self) -> &dyn crate::dialect::DialectTyper {
        self.typer_if_any()
            .expect("only a typed dialect has typed nodes and typed columns")
    }

    /// [Self::typer] for code that holds nothing typed but passes the typer on.
    /// None without a typer.
    pub(super) fn typer_if_any(&self) -> Option<&dyn crate::dialect::DialectTyper> {
        self.dialect.typer(Some(self.schema))
    }

    pub(super) fn has_temp_database(&self) -> bool {
        self.has_temp_schema
    }

    fn with_database_scope<T>(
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
        // A stored definition's lookups need no USAGE. The typer reads the shared role,
        // so clear it too.
        let role = self.usage_role.replace(None);
        let result = f();
        self.usage_role.replace(role);
        *self.database_scope.borrow_mut() = previous;
        result
    }

    pub(super) fn with_view_scope<T>(
        &self,
        namespace: NamespaceRef,
        view_name: String,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.with_database_scope(namespace, "view", view_name, f)
    }

    /// The view whose query is being planned, innermost first, or None
    /// outside any view.
    pub(super) fn enclosing_view(&self) -> Option<(NamespaceRef, String)> {
        let scope = self.database_scope.borrow();
        let scope = scope.as_ref()?;
        (scope.kind == "view").then(|| (scope.namespace, scope.object_name.clone()))
    }

    pub(super) fn resolve_function(
        &self,
        func_name: &str,
        arg_count: usize,
    ) -> Result<Option<Func>, LimboError> {
        resolve_function(&*self.dialect, self.symbol_table, func_name, arg_count)
    }

    pub(super) fn resolve_collation(&self, name: &str) -> Result<TextCollation> {
        if let Some(collation) = self.symbol_table.resolve_collation(name) {
            return Ok(collation);
        }
        TextCollation::new(name)
    }

    /// Access schema for a database using a closure pattern to avoid cloning
    pub(super) fn with_schema<T>(&self, database_id: usize, f: impl FnOnce(&Schema) -> T) -> T {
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
                        .new_schema()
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

    pub(super) fn attached_database_ids_in_search_order(&self) -> Result<BitSet> {
        Ok(self
            .attached_databases
            .read()
            .index_to_data
            .keys()
            .copied()
            .try_collect()?)
    }

    pub(super) fn resolve_unqualified_existing<F>(
        &self,
        object_name: &str,
        namespace_has_object: F,
    ) -> Result<NamespaceRef>
    where
        F: Fn(&Schema, NamespaceId, &str) -> bool,
    {
        self.find_unqualified_existing(
            object_name,
            &self.search_order_without_catalog,
            namespace_has_object,
        )
        .ok_or_else(|| LimboError::UndefinedTable(format!("no such object: {object_name}")))
    }

    /// The namespace of an object named without a qualifier: temp when it
    /// has the object, else the first namespace of `search_order` that
    /// has it. When none has it, the first namespace of `search_order`,
    /// where the caller reports the object missing or does nothing for IF
    /// EXISTS. None only when the search order is empty.
    fn find_unqualified_existing<F>(
        &self,
        object_name: &str,
        search_order: &[NamespaceRef],
        namespace_has_object: F,
    ) -> Option<NamespaceRef>
    where
        F: Fn(&Schema, NamespaceId, &str) -> bool,
    {
        self.lookup_order(search_order)
            .find(|namespace| {
                self.with_schema(namespace.database_id, |schema| {
                    namespace_has_object(schema, namespace.id, object_name)
                })
            })
            .or_else(|| search_order.first().copied())
    }

    /// The namespace of the table, view or materialized view named
    /// `qualified_name`.
    pub(super) fn resolve_existing_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.find_existing_table(qualified_name)?.ok_or_else(|| {
            LimboError::UndefinedTable(format!("no such object: {}", qualified_name.name.as_str()))
        })
    }

    /// [Self::relation] for a relation that a statement reads or writes. A
    /// relation in a database that does not exist is a missing table here, as
    /// in SQLite's sqlite3LocateTable.
    pub(super) fn queried_relation(
        &self,
        qualified_name: &ast::QualifiedName,
        kinds: RelationKinds,
    ) -> Result<RelationLookup> {
        if let Some(db_name) = &qualified_name.namespace {
            if self
                .namespace_database_id(&normalize_ident(
                    self.schema().ident_rules(),
                    db_name.as_str(),
                ))
                .is_none()
            {
                return Err(LimboError::UndefinedTable(format!(
                    "no such table: {}",
                    crate::util::table_name_for_error(qualified_name)
                )));
            }
        }
        self.relation(qualified_name, kinds)
    }

    pub(super) fn resolve_existing_table_named(&self, table_name: &str) -> Result<NamespaceRef> {
        let name = ast::QualifiedName::single(ast::Name::exact(table_name.to_string()));
        self.find_existing_table(&name)?
            .ok_or_else(|| LimboError::UndefinedTable(format!("no such object: {table_name}")))
    }

    pub(super) fn find_existing_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<Option<NamespaceRef>> {
        let lookup = self.relation(qualified_name, RelationKinds::TABLE_LIKE)?;
        Ok(lookup.namespace())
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

    pub(super) fn resolve_existing_index(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.find_existing_index(qualified_name)?.ok_or_else(|| {
            LimboError::UndefinedTable(format!(
                "no such object: {}",
                normalize_ident(self.schema().ident_rules(), qualified_name.name.as_str())
            ))
        })
    }

    pub(super) fn find_existing_index(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<Option<NamespaceRef>> {
        let lookup = self.relation(qualified_name, RelationKinds::INDEX)?;
        Ok(lookup.namespace())
    }

    pub(super) fn resolve_existing_trigger(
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

    pub(super) fn find_existing_sequence(&self, seq_name: &str) -> Result<Option<NamespaceRef>> {
        let name = ast::QualifiedName::single(ast::Name::exact(seq_name.to_string()));
        let lookup = self.relation(&name, RelationKinds::SEQUENCE)?;
        Ok(lookup.namespace())
    }

    /// Looks up the relation that `name` means for a statement that accepts a relation of
    /// one of `kinds`. The dialect says which relation that is
    /// ([crate::dialect::Dialect::resolve_relation]).
    pub(super) fn relation(
        &self,
        name: &ast::QualifiedName,
        kinds: RelationKinds,
    ) -> Result<RelationLookup> {
        let relation_name = name.name.as_str();
        // A statement that accepts only a sequence or an index looks the name up in the
        // search order, with none of the rules of a table name below.
        let names_table = kinds.intersects(RelationKinds::TABLES_AND_VIEWS);
        let lookup = if name.namespace.is_some() {
            let namespace = self.resolve_namespace(name)?;
            self.lookup_relation_in(namespace, relation_name, kinds)?
        } else if names_table {
            self.lookup_unqualified_table(relation_name, kinds)?
        } else {
            let search_order = &self.search_order_without_catalog;
            self.lookup_relation_in_order(search_order, relation_name, kinds)?
        };
        if names_table {
            if let Some(namespace) = lookup.namespace() {
                let written_namespace = name.namespace.as_ref().map(ast::Name::as_str);
                self.check_names_engine_table(namespace, written_namespace, relation_name)?;
            }
        }
        Ok(lookup)
    }

    /// Looks up a name without a qualifier for a statement that accepts a table, a view or
    /// a materialized view.
    fn lookup_unqualified_table(
        &self,
        table_name: &str,
        kinds: RelationKinds,
    ) -> Result<RelationLookup> {
        // A TEMP view or trigger carries a scope (so explicit `aux.table`
        // references still see its own database below), but the scope does
        // not restrict unqualified names: SQLite's schema fixer skips TEMP
        // objects entirely (`bTemp` in sqlite3FixInit, attach.c:547, checked
        // by fixSelectCb at attach.c:495), so a TEMP view resolves names the
        // same way a top-level query does, sqlite_schema included.
        let own_namespace = self
            .database_scope
            .borrow()
            .as_ref()
            .filter(|ctx| ctx.restricts_db_references())
            .map(|ctx| ctx.namespace);
        if let Some(own_namespace) = own_namespace {
            let lookup = self.lookup_relation_in(own_namespace, table_name, kinds)?;
            // The virtual tables of main are found from the namespaces of
            // main only: an attached database's view or trigger sees its
            // own database, as SQLite's fixer binds it there.
            if own_namespace.database_id != crate::MAIN_DB_ID {
                return Ok(lookup);
            }
            return Ok(lookup.or_else(|| self.root_virtual_table(table_name, kinds)));
        }

        if let Some(namespace) = Self::namespace_of_schema_table(table_name) {
            return self.lookup_relation_in(namespace, table_name, kinds);
        }

        let search_order = if self.dialect.is_catalog_relation(table_name) {
            &self.search_order
        } else {
            &self.search_order_without_catalog
        };
        let lookup = self.lookup_relation_in_order(search_order, table_name, kinds)?;
        Ok(lookup.or_else(|| self.root_virtual_table(table_name, kinds)))
    }

    /// Looks up `name` in temp and then in `search_order`.
    fn lookup_relation_in_order(
        &self,
        search_order: &[NamespaceRef],
        name: &str,
        kinds: RelationKinds,
    ) -> Result<RelationLookup> {
        let relation = self.resolve_relation(self.lookup_order(search_order), name, kinds)?;
        Ok(relation.map_or(
            RelationLookup::Missing(search_order.first().copied()),
            RelationLookup::Found,
        ))
    }

    /// Looks up `name` in `namespace` only.
    fn lookup_relation_in(
        &self,
        namespace: NamespaceRef,
        name: &str,
        kinds: RelationKinds,
    ) -> Result<RelationLookup> {
        let relation = self.resolve_relation(std::iter::once(namespace), name, kinds)?;
        Ok(relation.map_or(
            RelationLookup::Missing(Some(namespace)),
            RelationLookup::Found,
        ))
    }

    /// The relation that `name` means in `namespaces`, as the dialect says
    /// ([crate::dialect::Dialect::resolve_relation]).
    #[turso_macros::spec(ensures: |out| {
        // The dialect gives a relation that the statement accepts, or it fails.
        !matches!(out, Ok(Some(relation)) if !kinds.accepts(relation.kind))
    })]
    fn resolve_relation(
        &self,
        namespaces: impl Iterator<Item = NamespaceRef> + Clone,
        name: &str,
        kinds: RelationKinds,
    ) -> Result<Option<Relation>> {
        let visit = |found: &mut dyn FnMut(NamespaceRef, &Schema) -> bool| {
            for namespace in namespaces.clone() {
                if self.with_schema(namespace.database_id, |schema| found(namespace, schema)) {
                    break;
                }
            }
        };
        self.dialect
            .resolve_relation(&RelationScope::new(&visit), name, kinds)
    }

    /// The namespaces that a name without a qualifier is looked up in, in order: temp, when
    /// the connection has a temp database, and then `search_order`.
    fn lookup_order<'s>(
        &self,
        search_order: &'s [NamespaceRef],
    ) -> impl Iterator<Item = NamespaceRef> + Clone + 's {
        // Only look in the temp schema when a temp database actually exists.
        // This avoids expensive schema construction/lookup on every table
        // resolution when no temp objects have been created.
        self.has_temp_schema
            .then(|| NamespaceRef::root_of(crate::TEMP_DB_ID))
            .into_iter()
            .chain(search_order.iter().copied())
    }

    /// Calls the dialect's check of a table that core can own: a schema table, or a root
    /// namespace table of the main database. Example: PostgreSQL fails
    /// `SELECT * FROM sqlite_schema` with 42P01. Internal statements use the internal dialect.
    fn check_names_engine_table(
        &self,
        namespace: NamespaceRef,
        written_namespace: Option<&str>,
        table_name: &str,
    ) -> Result<()> {
        let is_stored_root_table = || {
            if !namespace.id.is_root() {
                return false;
            }
            if Self::namespace_of_schema_table(table_name) == Some(namespace) {
                return true;
            }
            namespace.database_id == crate::MAIN_DB_ID
                && self
                    .schema
                    .get_btree_table(namespace.id, table_name)
                    .is_some()
                && !self
                    .symbol_table
                    .table_overlays
                    .contains_key(&*self.schema.ident_rules().key(table_name))
        };
        self.dialect.checks().check_names_stored_root_table(
            written_namespace,
            table_name,
            &is_stored_root_table,
        )
    }

    /// The virtual table called `table_name` of the root namespace of the main
    /// database, when `kinds` has a table. The engine's virtual tables, such as
    /// table-valued functions and a frontend's catalog tables, exist only there
    /// and are found from every namespace, the way PostgreSQL's `pg_catalog` is
    /// on every search path.
    fn root_virtual_table(&self, table_name: &str, kinds: RelationKinds) -> Option<Relation> {
        if !kinds.accepts(RelationKind::Table) {
            return None;
        }
        let namespace = NamespaceRef::root_of(crate::MAIN_DB_ID);
        let table = self.with_schema(namespace.database_id, |schema| {
            schema.get_table(namespace.id, table_name)
        })?;
        matches!(*table, Table::Virtual(_)).then_some(Relation {
            namespace,
            kind: RelationKind::Table,
            object: RelationObject::Table(table),
        })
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

    /// The namespace and bare name of the sequence whose mangled name is
    /// `mangled`. A column default read from the stored text of a table of
    /// a namespace names its serial sequence so, since that text names the
    /// table by its mangled name too.
    pub(super) fn sequence_of_mangled_name(&self, mangled: &str) -> Option<(NamespaceRef, String)> {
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
    pub(super) fn runtime_sequence_name(&self, namespace: NamespaceRef, seq_name: &str) -> String {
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
    pub(super) fn resolve_namespace(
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
            self.namespace_named(&db_name_normalized)
                .ok_or(LimboError::UndefinedDatabase {
                    name: db_name_normalized,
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
    pub(super) fn resolve_namespace_for_create(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        if qualified_name.namespace.is_some() {
            return self.resolve_namespace_without_usage(qualified_name);
        }
        self.search_order_without_catalog
            .first()
            .copied()
            .ok_or(LimboError::NoSchemaToCreateIn)
    }

    /// The database that namespace `name` refers to. `name` is normalized.
    pub(crate) fn namespace_database_id(&self, name: &str) -> Option<usize> {
        self.qualifiers.database_id(name)
    }

    /// The namespace called `name`, whatever the statement is being
    /// compiled for. `name` is normalized.
    pub(super) fn namespace_named(&self, name: &str) -> Option<NamespaceRef> {
        self.qualifiers.get(name).map(|namespace| namespace.target)
    }

    /// Get the database name for a given database index.
    /// Returns "main" for index 0, "temp" for index 1, and the alias for attached databases.
    pub(super) fn namespace_name(&self, index: usize) -> Option<String> {
        self.qualifiers
            .of_database(index)
            .map(|namespace| namespace.name)
    }

    /// The name of `namespace`: the database's name for a root namespace,
    /// else the name the namespace was added under.
    pub(super) fn name_of_namespace(&self, namespace: NamespaceRef) -> Option<String> {
        self.qualifiers.name_of(namespace)
    }
}

/// What the lookup of a relation name gives.
pub(super) enum RelationLookup {
    /// The name means this relation.
    Found(Relation),
    /// The name means no relation. A statement reports the name missing in this
    /// namespace, or does nothing there for IF EXISTS: the namespace that the name is
    /// written with, or else the first one of the lookup order. None when the lookup
    /// order is empty.
    Missing(Option<NamespaceRef>),
}

impl RelationLookup {
    /// The relation that the name means.
    pub(super) fn found(self) -> Option<Relation> {
        match self {
            Self::Found(relation) => Some(relation),
            Self::Missing(_) => None,
        }
    }

    /// The namespace of the relation, or the one in which `name` is missing. Fails when
    /// the lookup order is empty, so that no namespace has the name or can have it.
    pub(super) fn namespace_for(&self, name: &str) -> Result<NamespaceRef> {
        self.namespace()
            .ok_or_else(|| LimboError::UndefinedTable(format!("no such object: {name}")))
    }

    /// The namespace of the relation, or the one in which the name is missing.
    fn namespace(&self) -> Option<NamespaceRef> {
        match self {
            Self::Found(relation) => Some(relation.namespace),
            Self::Missing(namespace) => *namespace,
        }
    }

    /// This lookup, or `relation` as the relation that the name means when this lookup
    /// found none.
    fn or_else(self, relation: impl FnOnce() -> Option<Relation>) -> Self {
        match self {
            Self::Found(_) => self,
            Self::Missing(_) => relation().map_or(self, Self::Found),
        }
    }
}

/// Fails when `expr`, in which the calls of SQL functions are inlined, is
/// more than [MAX_INLINE_DEPTH] levels deep. `expr` is the top of an
/// expression. A subquery in it is compiled on its own, so its depth is
/// not counted.
pub(super) fn check_inlined_depth(expr: &ast::Expr) -> Result<()> {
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
