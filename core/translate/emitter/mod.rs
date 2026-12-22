// This module contains code for emitting bytecode instructions for SQL query execution.
// It handles translating high-level SQL operations into low-level bytecode that can be executed by the virtual machine.
use super::{
    catalog::{CatalogContext, DatabaseScopeContext},
    collate::{CollationSeq, TextCollation},
    compound_select::emit_program_for_compound_select,
    emitter::{
        delete::emit_program_for_delete, select::emit_program_for_select,
        update::emit_program_for_update,
    },
    expr::{
        bound_to_table, emit_constraint_values_output, emit_schema_condition_flag,
        emit_stored_column, emit_table_column, translate_check_constraint_jumps,
        translate_expr_no_constant_opt, walk_expr, NoConstantOptReason, WalkControl,
    },
    group_by::GroupByMetadata,
    main_loop::{LeftJoinMetadata, LoopLabels, RightJoinMetadata, SemiAntiJoinMetadata},
    order_by::SortMetadata,
    plan::{
        BitSet, HashJoinType, JoinedTable, NonFromClauseSubquery, Plan, ResultSetColumn,
        TableReferences,
    },
    planner::TableMask,
    trigger_exec::has_triggers_including_temp,
    window::WindowMetadata,
};
use crate::alloc::{TryClone, TursoIteratorExt};
use crate::ast::{
    self, Expr, Literal, RefAct, ResolveType, SubqueryType, TableInternalId, TriggerTime,
};
use crate::dialect::LimitOffsetEvaluation;
use crate::instrument;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{
    BTreeTable, CheckConstraint, Column, ColumnLayout, ForeignKey, Index, IndexColumn, Schema,
    Table,
};
use crate::security::permission::RequiredPermissions;
use crate::security::roles::RoleId;
use crate::statement::StatementOrigin;
use crate::translate::expr::expr_type::{column_type, BuiltinType, ExprType};
use crate::translate::fkeys::FkActionCompileStack;
use crate::translate::plan::{ColumnMask, QueryDestination};
use crate::translate::trigger_exec::{TriggerBodies, TriggerFactory};
use crate::vdbe::{
    affinity::Affinity,
    builder::{
        CursorKey, CursorType, DmlColumnContext, DmlRowForm, ProgramBuilder, SelfTableContext,
    },
    insn::{
        to_u32, CmpInsFlags, ConstraintInfo, DeferredFkCounter, FkCounterKind, InsertFlags, Insn,
    },
    BranchOffset, CursorID,
};
use crate::{
    error::SQLITE_CONSTRAINT_CHECK,
    function::Func,
    sync::Arc,
    util::{exprs_are_equivalent, parse_numeric_literal},
    CaptureDataChangesExt, Connection, DatabaseCatalog, LimboError, Result, RwLock, SymbolTable,
};
use compact_str::CompactString;
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::borrow::Cow;
use std::cell::{Cell, OnceCell, RefCell};
use std::rc::Rc;
use turso_macros::turso_assert;

pub(super) mod delete;
pub(super) mod gencol;
pub(super) mod new_values;
pub(super) mod select;
pub(super) mod update;

/// Initialize EXISTS subquery result registers to 0, but only for subqueries that haven't
/// been evaluated yet (i.e., correlated subqueries that will be evaluated in the loop).
/// Non-correlated EXISTS subqueries are evaluated before the loop and their result_reg
/// is already properly initialized and populated by emit_non_from_clause_subquery.
fn init_exists_result_regs(
    program: &mut ProgramBuilder,
    expr: &ast::Expr,
    non_from_clause_subqueries: &[NonFromClauseSubquery],
) {
    let _ = walk_expr(expr, &mut |e| {
        if let ast::Expr::SubqueryResult {
            subquery_id,
            query_type: SubqueryType::Exists { result_reg },
            ..
        } = e
        {
            // Only initialize if the subquery hasn't been evaluated yet.
            // Non-correlated EXISTS subqueries are evaluated before the loop and their
            // result_reg is already set correctly. Initializing them here would overwrite
            // the correct result with 0.
            let already_evaluated = non_from_clause_subqueries
                .iter()
                .find(|s| s.internal_id == *subquery_id)
                .is_some_and(|s| s.has_been_evaluated());
            if !already_evaluated {
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: *result_reg,
                });
            }
        }
        Ok(WalkControl::Continue)
    });
}

// Would make more sense to not have RwLock for the attached databases and get all the schemas on prepare,
// because there could be some data race where at 1 point you check the attached db, it has a table,
// but after some write it could not be there anymore. However, leaving it as it is to avoid more complicated logic on something that is experimental
#[derive(Debug, Clone)]
pub struct CachedExprReg<'a> {
    pub expr: Cow<'a, ast::Expr>,
    reg: usize,
    /// The [Resolver::query_level] of the query that computes the aggregate
    /// call `expr` into `reg`, or None if `expr` is not such a call.
    aggregate_of_query_level: Option<usize>,
}

/// Whether SQLite's DQS (double-quoted strings) misfeature is enabled for DML.
/// When `Enabled`, unresolved double-quoted identifiers fall back to string literals;
/// when `Disabled`, they raise "no such column" errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DoubleQuotedDml {
    Enabled,
    Disabled,
}

impl DoubleQuotedDml {
    pub(super) fn is_enabled(self) -> bool {
        matches!(self, DoubleQuotedDml::Enabled)
    }
}

impl From<bool> for DoubleQuotedDml {
    fn from(value: bool) -> Self {
        if value {
            DoubleQuotedDml::Enabled
        } else {
            DoubleQuotedDml::Disabled
        }
    }
}

pub struct Resolver<'a> {
    pub(crate) catalog: CatalogContext<'a>,
    pub(super) expr_to_reg_cache_enabled: bool,
    /// Cache entries for previously translated expressions.
    pub(super) expr_to_reg_cache: Vec<CachedExprReg<'a>>,
    /// The number of queries that the code being made is nested in.
    query_level: usize,
    /// The column each register stands for, where column references were
    /// rewritten to Expr::Register: index expressions and partial index WHERE
    /// clauses during INSERT and UPDATE, UPSERT DO UPDATE, and NEW./OLD. in
    /// triggers. Comparisons of such a register still use the column's
    /// affinity and collation. Analogous to SQLite's iSelfTab mechanism, but
    /// operates as a side-channel since limbo rewrites the AST rather than
    /// redirecting column reads at codegen time.
    pub(super) register_columns: HashMap<usize, RegisterColumn>,
    /// The planned subqueries that give one row, and the types of the result
    /// columns of the planned IN subqueries.
    pub(super) subqueries: PlannedSubqueries,
    /// Context and metadata for resolving Expr::Column values that use
    /// [TableInternalId::SELF_TABLE] as a placeholder. It is boxed because
    /// few expressions set it, for example the keys of expression indexes
    /// and generated columns, and inline it makes each resolver 120 bytes
    /// larger.
    self_table_scope: RefCell<Option<Box<SelfTableScope>>>,
    /// Controls whether unresolved double-quoted identifiers fall back to string
    /// literals (SQLite's DQS misfeature) in DML statements.
    pub(super) dqs_dml: DoubleQuotedDml,
    pub(super) automatic_index: bool,
    /// Whether `PRAGMA defer_foreign_keys` is on for the connection.
    pub(super) defer_foreign_keys: bool,
    #[cfg(feature = "simulator")]
    subquery_unnesting_mode: crate::SubqueryUnnestingMode,
    /// The state that the resolver shares with its forks.
    pub(super) fork_shared: Rc<ForkShared>,
    /// The statement is compiled for a role that is not a superuser, which may
    /// not use a sequence or a PRAGMA anywhere, including inside a view.
    pub(super) role_is_not_superuser: bool,
    /// The privileges on relations that the statement needs, which it checks
    /// when it starts to run. Forks share them, because they compile parts
    /// of the same statement.
    pub(super) required_permissions: RequiredPermissions,
    /// The role whose access row-level security limits in the statement being
    /// compiled. Every caller of [`Resolver::new`] says which role it is, so
    /// that compiling a statement as the superuser is a visible choice: the
    /// engine makes it for the statements it runs on its own behalf and
    /// inside [`Resolver::as_superuser`].
    pub(super) row_security_role: RoleId,
    /// Who prepared the statement being compiled: the connection's user or
    /// the engine. Every caller of [`Resolver::new`] says which.
    origin: StatementOrigin,
    /// The statement's typer. Forks share it, because they compile parts of the same statement.
    pub(super) typing: crate::translate::typing::TyperHandle,
}

/// The state that a resolver shares with its forks, which compile parts of
/// the same statement. It is in one `Rc`, so that each statement makes one
/// allocation for it.
#[derive(Default)]
pub(super) struct ForkShared {
    /// The foreign-key action programs that are being compiled. Forks share
    /// them because `translate_inner` can fork the resolver while compiling
    /// generated foreign-key action SQL. Without shared state, a
    /// self-referential `ON DELETE CASCADE` could fail to see that its own
    /// action program is already being built.
    pub(super) fk_action_compile_stack: FkActionCompileStack,
    /// The trigger bodies that the statement compiles. Forks share them,
    /// because they compile parts of the same statement.
    pub(super) trigger_bodies: TriggerBodies,
    /// Number of active SELECT scopes, including the outermost query.
    query_nesting_depth: Cell<usize>,
}

/// The column a register stands for in [Resolver::register_columns].
#[derive(Debug, Clone)]
pub struct RegisterColumn {
    pub(super) affinity: Affinity,
    /// None for the rowid, which has no collation.
    pub collation: Option<TextCollation>,
    /// The column's declared type, such as `integer[]` or `numeric(10, 2)`.
    pub(super) column_type: ExprType,
}

impl RegisterColumn {
    /// A column of the table being written, with its affinity, collation and
    /// type.
    pub(super) fn table_column(column: &Column, is_strict: bool, schema: &Schema) -> Self {
        Self {
            affinity: column.affinity(),
            collation: crate::translate::collate::column_collation(column),
            column_type: column_type(column, is_strict, schema),
        }
    }

    /// NEW.x or OLD.x in a trigger. It has the collation and type of column x
    /// but, as in SQLite, no affinity unless x is the rowid alias.
    /// See https://www.sqlite.org/forum/forumpost/819f2d6627
    pub(super) fn trigger_row_column(column: &Column, is_strict: bool, schema: &Schema) -> Self {
        Self {
            affinity: if column.is_rowid_alias() {
                Affinity::Integer
            } else {
                Affinity::None
            },
            collation: crate::translate::collate::column_collation(column),
            column_type: column_type(column, is_strict, schema),
        }
    }

    pub fn rowid() -> Self {
        Self {
            affinity: Affinity::Integer,
            collation: None,
            column_type: ExprType::Builtin(BuiltinType::Integer),
        }
    }
}

/// The planned subqueries of a resolver: the ones that give one row, and the
/// types of the result columns of the ones on the right of IN, each keyed by
/// its internal ID. A forked resolver starts a new, empty layer on top of its
/// parent's layer instead of copying it: deeply nested subqueries fork
/// thousands of times, and copying every entry on each fork made planning
/// them quadratic. What a fork adds stays out of its parent, because a fork
/// can compile a separate program (a trigger or a foreign key action) whose
/// internal IDs repeat the parent's. A fork forks both kinds, so one layer
/// holds both.
///
/// The layer of a resolver is made at its first entry, or when a fork needs
/// it as its parent. Thus a resolver that plans no subquery and is not
/// forked, as the resolver of most INSERTs, allocates no layer.
#[derive(Default)]
pub(super) struct PlannedSubqueries {
    /// The layer of the resolver that this resolver is a fork of.
    parent: Option<Rc<SubqueryLayer>>,
    /// The layer of this resolver, once it is made.
    layer: OnceCell<Rc<SubqueryLayer>>,
}

/// One layer of [PlannedSubqueries].
#[derive(Default)]
struct SubqueryLayer {
    parent: Option<Rc<SubqueryLayer>>,
    row_values: RefCell<HashMap<TableInternalId, Rc<RowValueSubquery>>>,
    in_column_types: RefCell<HashMap<TableInternalId, Rc<Vec<ExprType>>>>,
}

impl PlannedSubqueries {
    pub(super) fn insert_row_value(
        &self,
        subquery_id: TableInternalId,
        subquery: RowValueSubquery,
    ) {
        self.layer()
            .row_values
            .borrow_mut()
            .insert(subquery_id, Rc::new(subquery));
    }

    /// The subquery `subquery_id` that gives one row.
    pub(super) fn row_value(&self, subquery_id: TableInternalId) -> Option<Rc<RowValueSubquery>> {
        self.find(|layer| &layer.row_values, subquery_id)
    }

    pub(super) fn insert_in_column_types(
        &self,
        subquery_id: TableInternalId,
        types: Vec<ExprType>,
    ) {
        self.layer()
            .in_column_types
            .borrow_mut()
            .insert(subquery_id, Rc::new(types));
    }

    /// The types of the result columns of the IN subquery `subquery_id`.
    pub(super) fn in_column_types(
        &self,
        subquery_id: TableInternalId,
    ) -> Option<Rc<Vec<ExprType>>> {
        self.find(|layer| &layer.in_column_types, subquery_id)
    }

    /// The subqueries of a fork of the resolver. The layer of the fork is
    /// made at its first entry. Its parent is the layer of this resolver,
    /// which is made now, so that the fork also finds what this resolver
    /// adds later.
    fn fork(&self) -> Self {
        Self {
            parent: Some(Rc::clone(self.layer())),
            layer: OnceCell::new(),
        }
    }

    /// The layer of this resolver. Makes it if it is not made.
    fn layer(&self) -> &Rc<SubqueryLayer> {
        self.layer.get_or_init(|| {
            Rc::new(SubqueryLayer {
                parent: self.parent.clone(),
                ..SubqueryLayer::default()
            })
        })
    }

    /// The entry `subquery_id` of the map that `map` selects, from the layer
    /// of this resolver or the nearest parent layer that has it.
    fn find<T>(
        &self,
        map: impl Fn(&SubqueryLayer) -> &RefCell<HashMap<TableInternalId, Rc<T>>>,
        subquery_id: TableInternalId,
    ) -> Option<Rc<T>> {
        let mut layer = match self.layer.get() {
            Some(layer) => layer.as_ref(),
            None => self.parent.as_deref()?,
        };
        loop {
            if let Some(entry) = map(layer).borrow().get(&subquery_id) {
                return Some(entry.clone());
            }
            layer = layer.parent.as_deref()?;
        }
    }
}

/// What the outer query knows about the result columns of a subquery that
/// gives one row, such as `(SELECT e FROM u)` or `(SELECT x, y FROM v)`.
pub(super) struct RowValueSubquery {
    pub(super) columns: Vec<RowValueSubqueryColumn>,
}

#[derive(Clone)]
pub(super) struct RowValueSubqueryColumn {
    /// Lets comparisons follow SQLite's affinity rules, as in
    /// `(SELECT text_col FROM ...) > some_numeric_expr`.
    pub(super) affinity: Affinity,
    /// The column's type, which decides custom-type operators: in
    /// `d - (SELECT e FROM u)` with `e` a date, the result is a number of days.
    pub(super) expr_type: ExprType,
}

impl RowValueSubquery {
    /// The result column at `index`.
    pub(super) fn column(&self, index: usize) -> Option<&RowValueSubqueryColumn> {
        self.columns.get(index)
    }
}

#[derive(Clone)]
struct SelfTableScope {
    context: SelfTableContext,
    affinities: Option<Arc<[Affinity]>>,
}

impl SelfTableScope {
    fn new(context: SelfTableContext) -> Self {
        let affinities = match &context {
            SelfTableContext::ForDML { table, .. } => Some(
                table
                    .columns()
                    .iter()
                    .map(|c| c.comparison_affinity())
                    .collect(),
            ),
            SelfTableContext::ForSelect {
                table_ref_id,
                referenced_tables,
            } => referenced_tables
                .find_table_by_internal_id(*table_ref_id)
                .and_then(|(_, table_ref)| table_ref.btree())
                .map(|btree| {
                    btree
                        .columns()
                        .iter()
                        .map(|c| c.comparison_affinity())
                        .collect()
                }),
        };

        Self {
            context,
            affinities,
        }
    }

    fn affinity(&self, column: usize) -> Option<Affinity> {
        self.affinities
            .as_ref()
            .and_then(|affinities| affinities.get(column).copied())
    }

    fn column_type_str(&self, column: usize) -> Option<String> {
        match &self.context {
            SelfTableContext::ForDML { table, .. } => {
                table.columns().get(column).map(|c| c.ty_str.clone())
            }
            SelfTableContext::ForSelect {
                table_ref_id,
                referenced_tables,
            } => referenced_tables
                .find_table_by_internal_id(*table_ref_id)
                .and_then(|(_, table_ref)| table_ref.columns().get(column))
                .map(|c| c.ty_str.clone()),
        }
    }
}

#[cfg(test)]
impl Resolver<'static> {
    /// A resolver over an empty main schema with a dialect that cannot parse.
    /// Its state is leaked so that unit tests can create one in a single call.
    pub(super) fn empty_for_tests() -> Self {
        Self::new(
            Box::leak(Box::new(Schema::default())),
            Box::leak(Box::new(RwLock::new(HashMap::default()))),
            Box::leak(Box::new(RwLock::new(None))),
            Box::leak(Box::new(RwLock::new(DatabaseCatalog::new()))),
            Box::leak(Box::new(crate::Qualifiers::default())),
            Box::leak(Box::new(SymbolTable::new())),
            true,
            DoubleQuotedDml::Enabled,
            Arc::new(crate::dialect::cannot_parse::DialectThatCannotParse),
            None,
            RoleId::SUPERUSER,
            StatementOrigin::InternalHelper,
        )
    }
}

impl<'a> Resolver<'a> {
    /// Compiles `f` as for the superuser, so neither privileges nor
    /// row-level security limit anything, and then restores the role.
    pub(super) fn as_superuser<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let role = std::mem::replace(&mut self.row_security_role, RoleId::SUPERUSER);
        let role_is_not_superuser = std::mem::replace(&mut self.role_is_not_superuser, false);
        let usage = self
            .catalog
            .replace_usage_state(crate::security::roles::UsageState::NONE);
        let result = f(self);
        self.row_security_role = role;
        self.role_is_not_superuser = role_is_not_superuser;
        self.catalog.replace_usage_state(usage);
        result
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        schema: &'a Schema,
        database_schemas: &'a RwLock<HashMap<usize, Arc<Schema>>>,
        temp_database: &'a RwLock<Option<Box<crate::connection::TempDatabase>>>,
        attached_databases: &'a RwLock<DatabaseCatalog>,
        qualifiers: &'a crate::Qualifiers,
        symbol_table: &'a SymbolTable,
        enable_custom_types: bool,
        dqs_dml: DoubleQuotedDml,
        dialect: Arc<dyn crate::dialect::Dialect>,
        search_path: Option<&[String]>,
        row_security_role: RoleId,
        origin: StatementOrigin,
    ) -> Self {
        let catalog = CatalogContext::new(
            schema,
            database_schemas,
            temp_database,
            attached_databases,
            qualifiers,
            symbol_table,
            enable_custom_types,
            dialect,
            search_path,
        );
        let typing = crate::translate::typing::TyperHandle::start(&catalog);
        Self {
            catalog,
            expr_to_reg_cache_enabled: false,
            expr_to_reg_cache: Vec::new(),
            query_level: 0,
            register_columns: HashMap::default(),
            subqueries: PlannedSubqueries::default(),
            self_table_scope: RefCell::new(None),
            dqs_dml,
            automatic_index: true,
            defer_foreign_keys: false,
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: crate::SubqueryUnnestingMode::Auto,
            fork_shared: Rc::default(),
            role_is_not_superuser: false,
            required_permissions: RequiredPermissions::default(),
            row_security_role,
            origin,
            typing,
        }
    }

    /// Makes the statement's schema lookups need USAGE of `role`. Restarts the typer so that
    /// its lookups check the same role. Nothing is typed yet.
    pub(super) fn require_usage_for(&mut self, role: RoleId) {
        self.catalog.require_usage_for(role);
        self.typing = crate::translate::typing::TyperHandle::start(&self.catalog);
    }

    pub fn schema(&self) -> &Schema {
        self.catalog.schema()
    }

    #[cfg(feature = "simulator")]
    pub(super) fn set_subquery_unnesting_mode(&mut self, mode: crate::SubqueryUnnestingMode) {
        self.subquery_unnesting_mode = mode;
    }

    #[cfg(feature = "simulator")]
    pub(super) fn subquery_unnesting_mode(&self) -> crate::SubqueryUnnestingMode {
        self.subquery_unnesting_mode
    }

    /// The counter that counts the violations of `fk`. A key that does not
    /// count in the statement counter is checked at COMMIT instead of at the
    /// end of the statement.
    pub(super) fn fk_counter(&self, fk: &ForeignKey) -> FkCounterKind {
        if fk.deferred {
            FkCounterKind::Transaction(DeferredFkCounter::DeferredKeys)
        } else if self.defer_foreign_keys {
            FkCounterKind::Transaction(DeferredFkCounter::ImmediateKeys)
        } else {
            FkCounterKind::Statement
        }
    }

    /// Whether `action` makes a foreign key violation fail at once. Like
    /// SQLite, `PRAGMA defer_foreign_keys` defers RESTRICT actions too.
    pub(super) fn fk_action_is_restrict(&self, action: RefAct) -> bool {
        action == RefAct::Restrict && !self.defer_foreign_keys
    }

    pub(super) fn has_temp_database(&self) -> bool {
        self.catalog.has_temp_database()
    }

    /// The register map, to add registers to it. A resolver whose map has no
    /// room takes the spare map of this thread first. A resolver takes the
    /// spare map only here, so that it is free for a fork when the resolver
    /// adds no registers, as the resolver of an UPDATE does.
    pub(super) fn register_columns_mut(&mut self) -> &mut HashMap<usize, RegisterColumn> {
        if self.register_columns.capacity() == 0 {
            // The spare map of this thread, if it has one, is empty.
            self.register_columns = SPARE_REGISTER_COLUMNS.with(Cell::take);
        }
        &mut self.register_columns
    }

    /// Empties the register map and keeps it as the spare map of this thread,
    /// as the drop of a resolver does, so that the next map that this thread
    /// fills, for example the map of a trigger firing, takes it.
    pub(super) fn release_register_columns(&mut self) {
        keep_spare_register_columns(std::mem::take(&mut self.register_columns));
    }

    pub(super) fn fork(&self) -> Resolver<'a> {
        Resolver {
            catalog: self.catalog.fork(),
            expr_to_reg_cache_enabled: false,
            expr_to_reg_cache: Vec::new(),
            query_level: self.query_level,
            register_columns: HashMap::default(),
            subqueries: self.subqueries.fork(),
            self_table_scope: RefCell::new(self.self_table_scope.borrow().clone()),
            dqs_dml: self.dqs_dml,
            automatic_index: self.automatic_index,
            defer_foreign_keys: self.defer_foreign_keys,
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: self.subquery_unnesting_mode,
            fork_shared: Rc::clone(&self.fork_shared),
            role_is_not_superuser: self.role_is_not_superuser,
            required_permissions: self.required_permissions.clone(),
            row_security_role: self.row_security_role,
            origin: self.origin,
            typing: self.typing.clone(),
        }
    }

    pub(super) fn fork_with_expr_cache(&self) -> Resolver<'a> {
        Resolver {
            catalog: self.catalog.fork(),
            expr_to_reg_cache_enabled: self.expr_to_reg_cache_enabled,
            expr_to_reg_cache: self.expr_to_reg_cache.clone(),
            query_level: self.query_level,
            register_columns: self.register_columns.clone(),
            subqueries: self.subqueries.fork(),
            self_table_scope: RefCell::new(self.self_table_scope.borrow().clone()),
            dqs_dml: self.dqs_dml,
            automatic_index: self.automatic_index,
            defer_foreign_keys: self.defer_foreign_keys,
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: self.subquery_unnesting_mode,
            fork_shared: Rc::clone(&self.fork_shared),
            role_is_not_superuser: self.role_is_not_superuser,
            required_permissions: self.required_permissions.clone(),
            row_security_role: self.row_security_role,
            origin: self.origin,
            typing: self.typing.clone(),
        }
    }

    /// Forks the resolver to make the code of a subquery, one query level
    /// deeper.
    pub(super) fn fork_for_subquery(&self) -> Resolver<'a> {
        let mut fork = self.fork_with_expr_cache();
        fork.query_level = self.query_level + 1;
        fork
    }

    /// Counts a SELECT until the binder leaves its scope.
    pub(super) fn enter_nested_query(&self) -> Result<NestedQueryGuard<'_>> {
        let depth = self.fork_shared.query_nesting_depth.get();
        if self.remaining_query_depth() == 0 {
            return Err(query_nested_too_deeply_error());
        }
        self.fork_shared.query_nesting_depth.set(depth + 1);
        self.required_permissions.enter_query();
        Ok(NestedQueryGuard {
            depth: &self.fork_shared.query_nesting_depth,
            required_permissions: &self.required_permissions,
        })
    }

    /// Forks the resolver for an internal statement about SQLite tables, such as the
    /// `UPDATE sqlite_schema` of an `ALTER TABLE`. The fork has no typer.
    pub(super) fn fork_for_internal_statement(&self) -> Resolver<'a> {
        let catalog = self.catalog.for_internal_statement();
        let typing = crate::translate::typing::TyperHandle::start(&catalog);
        let mut fork = self.fork();
        fork.catalog = catalog;
        fork.role_is_not_superuser = false;
        fork.row_security_role = RoleId::SUPERUSER;
        fork.origin = StatementOrigin::InternalHelper;
        fork.typing = typing;
        fork
    }

    /// The outermost SELECT opens a scope but does not count as nesting.
    pub(super) fn remaining_query_depth(&self) -> usize {
        ast::MAX_QUERY_DEPTH + 1 - self.fork_shared.query_nesting_depth.get()
    }

    pub(super) fn require_custom_types(&self, feature: &str) -> crate::Result<()> {
        self.catalog.require_custom_types(feature)
    }

    pub(super) fn with_self_table_context<T>(
        &self,
        program: &mut ProgramBuilder,
        ctx: Option<&SelfTableContext>,
        f: impl FnOnce(&mut ProgramBuilder, Option<&SelfTableContext>) -> Result<T>,
    ) -> Result<T> {
        match ctx {
            Some(ctx) => self.with_self_table(ctx, || f(program, Some(ctx))),
            None => f(program, None),
        }
    }

    /// Runs `f` with `SELF_TABLE` column references referring to `ctx`.
    fn with_self_table<T>(&self, ctx: &SelfTableContext, f: impl FnOnce() -> T) -> T {
        let scope = Box::new(SelfTableScope::new(ctx.clone()));
        let prev = self.self_table_scope.borrow_mut().replace(scope);
        let result = f();
        *self.self_table_scope.borrow_mut() = prev;
        result
    }

    pub(super) fn with_existing_self_table_context<T>(
        &self,
        f: impl FnOnce(Option<&SelfTableContext>) -> Result<T>,
    ) -> Result<T> {
        let ctx = self
            .self_table_scope
            .borrow()
            .as_ref()
            .map(|scope| scope.context.clone());
        f(ctx.as_ref())
    }

    pub(super) fn self_table_affinity(&self, column: usize) -> Option<Affinity> {
        self.self_table_scope
            .borrow()
            .as_ref()
            .and_then(|scope| scope.affinity(column))
    }

    /// The table that `SELF_TABLE` column references refer to.
    pub(super) fn self_table(&self) -> Option<Arc<BTreeTable>> {
        match &self.self_table_scope.borrow().as_ref()?.context {
            SelfTableContext::ForDML { table, .. } => Some(Arc::clone(table)),
            SelfTableContext::ForSelect {
                table_ref_id,
                referenced_tables,
            } => referenced_tables
                .find_table_by_internal_id(*table_ref_id)?
                .1
                .btree(),
        }
    }

    pub(super) fn self_table_column_type_str(&self, column: usize) -> Option<String> {
        self.self_table_scope
            .borrow()
            .as_ref()
            .and_then(|scope| scope.column_type_str(column))
    }

    /// A new trigger factory for the statement that this resolver compiles.
    /// A body compiles with a fork of this resolver (see
    /// [Self::fork_for_trigger_body]), so the statements of the body get their
    /// factories from the fork. The factories of a top-level statement share
    /// the bodies that they compile, because the resolver and its forks share
    /// them (see [TriggerBodies]).
    pub(super) fn triggers(&self) -> TriggerFactory<'_> {
        TriggerFactory::new(self)
    }

    /// A fork that compiles the body of the trigger `trigger_name`. It
    /// restricts table resolution to the trigger's own database, in
    /// `namespace`, as long as it lives.
    pub(super) fn fork_for_trigger_body(
        &self,
        namespace: NamespaceRef,
        trigger_name: String,
    ) -> Resolver<'a> {
        let fork = self.fork();
        *fork.catalog.database_scope.borrow_mut() = Some(DatabaseScopeContext {
            namespace,
            kind: "trigger",
            object_name: trigger_name,
        });
        fork
    }

    /// Restrict table resolution to the view's own database while `f` runs,
    /// the same way `fork_for_trigger_body` does for triggers: a persistent
    /// view's unqualified table names resolve within the database the view
    /// lives in, never through a TEMP table that happens to share a source
    /// table's name, matching SQLite's view schema fixer.
    pub(crate) fn with_view_scope<T>(
        &self,
        namespace: NamespaceRef,
        view_name: String,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.catalog.with_view_scope(namespace, view_name, f)
    }

    pub(super) fn resolve_function(
        &self,
        func_name: &str,
        arg_count: usize,
    ) -> Result<Option<Func>, LimboError> {
        self.catalog.resolve_function(func_name, arg_count)
    }

    pub(super) fn resolve_function_id(
        &self,
        function: ast::FunctionId,
        arg_count: usize,
    ) -> Result<Func, LimboError> {
        self.catalog.resolve_function_id(function, arg_count)
    }

    pub(crate) fn enable_expr_to_reg_cache(&mut self) {
        self.expr_to_reg_cache_enabled = true;
    }

    pub(crate) fn cache_expr_reg(&mut self, expr: Cow<'a, ast::Expr>, reg: usize) {
        self.expr_to_reg_cache.push(CachedExprReg {
            expr,
            reg,
            aggregate_of_query_level: None,
        });
    }

    /// Caches `reg` as the register of the aggregate call `expr`, which this
    /// query computes.
    pub(super) fn cache_aggregate_reg(&mut self, expr: Cow<'a, ast::Expr>, reg: usize) {
        self.expr_to_reg_cache.push(CachedExprReg {
            expr,
            reg,
            aggregate_of_query_level: Some(self.query_level),
        });
    }

    /// Returns the register of the aggregate `call` that the query
    /// `queries_out` queries out computes. Like SQLite's AggInfo of a
    /// TK_AGG_FUNCTION, an equal aggregate of another query does not count.
    pub(super) fn resolve_aggregate_of_query_reg(
        &self,
        call: &ast::Expr,
        queries_out: usize,
    ) -> Option<usize> {
        let level = self.query_level.checked_sub(queries_out)?;
        self.expr_to_reg_cache
            .iter()
            .rev()
            .filter(|entry| entry.aggregate_of_query_level == Some(level))
            .find(|entry| exprs_are_equivalent(call, &entry.expr))
            .map(|entry| entry.reg)
    }

    pub(super) fn resolve_collation(&self, name: &str) -> Result<TextCollation> {
        self.catalog.resolve_collation(name)
    }

    /// Returns the register of a previously translated expression.
    ///
    /// We scan from newest to oldest so later translations win when equivalent
    /// expressions are seen multiple times in the same translation pass.
    pub(super) fn resolve_cached_expr_reg(&self, expr: &ast::Expr) -> Option<usize> {
        if self.expr_to_reg_cache_enabled {
            self.expr_to_reg_cache
                .iter()
                .rev()
                .find(|entry| exprs_are_equivalent(expr, &entry.expr))
                .map(|entry| entry.reg)
        } else {
            None
        }
    }

    /// Access schema for a database using a closure pattern to avoid cloning
    pub(crate) fn with_schema<T>(&self, database_id: usize, f: impl FnOnce(&Schema) -> T) -> T {
        self.catalog.with_schema(database_id, f)
    }

    pub(super) fn attached_database_ids_in_search_order(&self) -> Result<BitSet> {
        self.catalog.attached_database_ids_in_search_order()
    }

    pub(super) fn resolve_unqualified_existing<F>(
        &self,
        object_name: &str,
        namespace_has_object: F,
    ) -> Result<NamespaceRef>
    where
        F: Fn(&Schema, NamespaceId, &str) -> bool,
    {
        self.catalog
            .resolve_unqualified_existing(object_name, namespace_has_object)
    }

    /// The namespace of the table, view or materialized view named
    /// `qualified_name`.
    pub(super) fn resolve_existing_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.catalog.resolve_existing_table(qualified_name)
    }

    /// Like `resolve_existing_table`, for a table that a statement reads or
    /// writes. A table in a database that does not exist is a missing table
    /// here, as in SQLite's sqlite3LocateTable.
    pub(super) fn resolve_queried_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.catalog.resolve_queried_table(qualified_name)
    }

    /// The overlay that a statement reads where it names `table_name` of
    /// `namespace` (see [`crate::OpenOptions::table_overlay`]). None when
    /// the statement is a statement of the engine, which reads and writes
    /// the stored table, or when the name is not that of a stored table with
    /// an overlay.
    pub(super) fn table_overlay(
        &self,
        namespace: NamespaceRef,
        table_name: &str,
    ) -> Option<Arc<crate::vtab::VirtualTable>> {
        if self.origin.is_engine()
            || namespace.database_id != crate::MAIN_DB_ID
            || !namespace.id.is_root()
        {
            return None;
        }
        let overlay = self
            .catalog
            .symbol_table
            .table_overlays
            .get(&*self.schema().ident_rules().key(table_name))?;
        self.with_schema(namespace.database_id, |schema| {
            schema.get_btree_table(namespace.id, table_name)
        })?;
        Some(overlay.clone())
    }

    pub(super) fn resolve_existing_table_named(&self, table_name: &str) -> Result<NamespaceRef> {
        self.catalog.resolve_existing_table_named(table_name)
    }

    pub(super) fn find_existing_table(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<Option<NamespaceRef>> {
        self.catalog.find_existing_table(qualified_name)
    }

    pub(super) fn resolve_existing_index(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.catalog.resolve_existing_index(qualified_name)
    }

    pub(super) fn find_existing_index(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<Option<NamespaceRef>> {
        self.catalog.find_existing_index(qualified_name)
    }

    pub(super) fn resolve_existing_trigger(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.catalog.resolve_existing_trigger(qualified_name)
    }

    /// The namespace and bare name of the sequence whose mangled name is
    /// `mangled`.
    pub(super) fn sequence_of_mangled_name(&self, mangled: &str) -> Option<(NamespaceRef, String)> {
        self.catalog.sequence_of_mangled_name(mangled)
    }

    pub(super) fn find_existing_sequence(&self, seq_name: &str) -> Option<NamespaceRef> {
        self.catalog.find_existing_sequence(seq_name)
    }

    /// `seq_name` qualified with the namespace it resolved to, for the
    /// opcodes that look a sequence up again by its name when the statement
    /// runs.
    pub(super) fn runtime_sequence_name(&self, namespace: NamespaceRef, seq_name: &str) -> String {
        self.catalog.runtime_sequence_name(namespace, seq_name)
    }

    /// The name that object `name` of `namespace` is stored under in the
    /// schema rows and the SQL text of its database.
    pub(super) fn mangle_name(&self, namespace: NamespaceRef, name: &str) -> String {
        crate::namespace::mangle_name(namespace.id, name)
    }

    /// The name to write into SQL text for the object `written` of
    /// `namespace`: the name as written for a root namespace, else the
    /// mangled name.
    pub(super) fn name_in_sql(&self, namespace: NamespaceRef, written: &ast::Name) -> ast::Name {
        if namespace.id.is_root() {
            return written.clone();
        }
        ast::Name::exact(self.mangle_name(namespace, written.as_str()))
    }

    /// The namespace that the qualifier of `qualified_name` refers to, or
    /// the one an unqualified name is in: the scope's own namespace inside
    /// the body of a trigger or a view, else the root of main.
    pub(super) fn resolve_namespace(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.catalog.resolve_namespace(qualified_name)
    }

    /// Resolve the namespace that CREATE puts an object named
    /// `qualified_name` in.
    pub(super) fn resolve_namespace_for_create(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<NamespaceRef> {
        self.catalog.resolve_namespace_for_create(qualified_name)
    }

    /// The namespace called `name`, whatever the statement is being
    /// compiled for. `name` is normalized.
    pub(super) fn namespace_named(&self, name: &str) -> Option<NamespaceRef> {
        self.catalog.namespace_named(name)
    }

    /// Get the database name for a given database index.
    /// Returns "main" for index 0, "temp" for index 1, and the alias for attached databases.
    pub(super) fn namespace_name(&self, index: usize) -> Option<String> {
        self.catalog.namespace_name(index)
    }

    /// The name of `namespace`: the database's name for a root namespace,
    /// else the namespace's name.
    pub(super) fn name_of_namespace(&self, namespace: NamespaceRef) -> Option<String> {
        self.catalog.name_of_namespace(namespace)
    }
}

impl Drop for Resolver<'_> {
    /// Keeps the register map, emptied, as the spare map of this thread, for
    /// the next resolver.
    fn drop(&mut self) {
        keep_spare_register_columns(std::mem::take(&mut self.register_columns));
    }
}

/// The largest spare register map that a thread keeps: a map with room for
/// 64 registers.
const MAX_SPARE_REGISTER_COLUMNS: usize = 64;

crate::thread::thread_local! {
    /// The emptied register map of the last resolver or trigger firing of this
    /// thread that had one, for the next one. Each INSERT, UPDATE and trigger
    /// firing fills a register map, so without the spare map each of them
    /// allocated one.
    static SPARE_REGISTER_COLUMNS: Cell<HashMap<usize, RegisterColumn>> =
        const { Cell::new(HashMap::with_hasher(rustc_hash::FxBuildHasher)) };
}

/// Keeps `map`, emptied, as the spare map of this thread, unless the thread
/// keeps a map with as much room, or `map` has room for more than
/// [MAX_SPARE_REGISTER_COLUMNS] registers.
fn keep_spare_register_columns(mut map: HashMap<usize, RegisterColumn>) {
    map.clear();
    crate::vdbe::builder::keep_spare(map, MAX_SPARE_REGISTER_COLUMNS, |map| {
        SPARE_REGISTER_COLUMNS.with(|spare| {
            let current = spare.take();
            spare.set(if current.capacity() >= map.capacity() {
                current
            } else {
                map
            });
        });
    });
}

/// Decrements the depth that [Resolver::enter_nested_query] counted, when the
/// binder leaves the nested query.
pub(super) struct NestedQueryGuard<'r> {
    depth: &'r Cell<usize>,
    required_permissions: &'r RequiredPermissions,
}

impl Drop for NestedQueryGuard<'_> {
    fn drop(&mut self) {
        self.depth.set(self.depth.get() - 1);
        self.required_permissions.leave_query();
    }
}

#[cold]
#[inline(never)]
pub(super) fn query_nested_too_deeply_error() -> LimboError {
    LimboError::ParseError(ast::query_nested_too_deeply_message())
}

#[derive(Debug, Clone, Copy)]
pub struct LimitCtx {
    /// Register holding the LIMIT value (e.g. LIMIT 5)
    pub(super) reg_limit: usize,
    /// Whether to initialize the LIMIT counter to the LIMIT value;
    /// There are cases like compound SELECTs where all the sub-selects
    /// utilize the same limit register, but it is initialized only once.
    initialize_counter: bool,
}

/// Identifies a value stored in a materialized hash-build input.
///
/// These references are used to map payload registers back to the original
/// table expressions during hash-probe evaluation. They are deliberately
/// table-qualified so payloads can span multiple tables when the build input
/// is derived from a join prefix.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum MaterializedColumnRef {
    /// A concrete column from a specific table, including rowid alias metadata.
    Column {
        table_id: TableInternalId,
        column_idx: usize,
        is_rowid_alias: bool,
    },
    /// The implicit rowid (or integer primary key) of a specific table.
    RowId { table_id: TableInternalId },
}

/// Describes how a hash-join build input was materialized.
///
/// Rowid-only materialization preserves prior join constraints while keeping
/// the hash table payload small, but requires `SeekRowid` into the build table
/// during probing. Key+payload materialization stores the join keys and needed
/// payload columns directly so the hash build can operate without seeking.
#[derive(Debug, Clone)]
pub(super) enum MaterializedBuildInputMode {
    /// Ephemeral table contains only build-side rowids.
    RowidOnly,
    /// Ephemeral table contains join keys followed by the payload values, then
    /// the saved payload subtypes, in the layout of [HashPayload].
    KeyPayload {
        /// Number of join keys stored at the start of each row.
        num_keys: usize,
        /// Payload stored after the keys.
        payload: HashPayload,
    },
}

/// Metadata for a materialized build input keyed by build table index.
///
/// The cursor refers to the ephemeral table containing the materialized rows.
/// `prefix_tables` tracks which join-prefix tables were captured so we can
/// prune redundant scans from downstream join orders.
#[derive(Debug, Clone)]
pub(super) struct MaterializedBuildInput {
    /// Cursor id for the ephemeral table holding the materialized rows.
    pub(super) cursor_id: CursorID,
    /// Encoding mode for the materialized rows.
    pub(super) mode: MaterializedBuildInputMode,
    /// Join-prefix table indices folded into this materialization.
    pub(super) prefix_tables: TableMask,
}

impl MaterializedBuildInput {
    pub(super) fn requires_build_table(&self) -> bool {
        matches!(self.mode, MaterializedBuildInputMode::RowidOnly)
    }
}

impl LimitCtx {
    pub fn new(program: &mut ProgramBuilder) -> Self {
        Self {
            reg_limit: program.alloc_register(),
            initialize_counter: true,
        }
    }

    pub(super) fn new_shared(reg_limit: usize) -> Self {
        Self {
            reg_limit,
            initialize_counter: false,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HashLabels {
    /// Label for hash join match processing (points to just after HashProbe instruction)
    /// Used by HashNext to jump back to process additional matches without re-probing
    pub(super) match_found: BranchOffset,
    /// Label for advancing to the next hash match (points to HashNext instruction).
    /// When conditions fail within a hash join, they should jump here to try the next
    /// hash match, rather than jumping to the outer loop's next label.
    pub next: BranchOffset,
    /// Jump target for unmatched probe rows (outer joins only).
    pub(super) check_outer: Option<BranchOffset>,
    /// Entry label for the inner-loop subroutine.
    pub(super) inner_loop_gosub: Option<BranchOffset>,
    /// Return label for the inner-loop subroutine.
    pub(super) inner_loop_return: Option<BranchOffset>,
    /// Label that skips past the subroutine body (resolved after Return).
    pub(super) inner_loop_skip: Option<BranchOffset>,
    /// Label for the grace loop's own HashNext (resolved during grace loop emission).
    pub(super) grace_hash_next: Option<BranchOffset>,
}

impl HashLabels {
    pub fn new(match_found: BranchOffset, next: BranchOffset) -> Self {
        Self {
            match_found,
            next,
            check_outer: None,
            inner_loop_gosub: None,
            inner_loop_return: None,
            inner_loop_skip: None,
            grace_hash_next: None,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct HashCtx {
    pub(super) match_reg: usize,
    pub(super) hash_table_reg: usize,
    pub(super) labels: HashLabels,
    /// Starting register where payload columns are stored after HashProbe/HashNext.
    /// None if payload optimization is not used for this hash join.
    pub(super) payload_start_reg: Option<usize>,
    /// Payload stored in the hash table, in register order from `payload_start_reg`.
    pub(super) payload: HashPayload,
    pub(super) build_table_cursor_id: Option<CursorID>,
    pub(super) join_type: HashJoinType,
    /// Gosub register for the inner-loop subroutine wrapping subsequent tables.
    /// Outer hash joins wrap inner loops so unmatched-row paths can re-enter via Gosub.
    pub(super) inner_loop_gosub_reg: Option<usize>,
    /// Probe-side rowid register for grace hash join (from RowId before HashProbe).
    pub(super) probe_rowid_reg: Option<usize>,
    /// Starting register for probe key values.
    pub(super) key_start_reg: usize,
    /// Number of join keys.
    pub(super) num_keys: usize,
    /// Register: 0 during main probe loop, 1 during grace loop.
    /// Used by IfPos dispatch before HashNext to route to the grace loop's HashNext.
    pub(super) grace_flag_reg: Option<usize>,
}

/// The values a hash table row carries besides its keys.
///
/// The payload registers hold the value of each entry of `columns`, then one
/// saved subtype for each entry of `subtype_columns`, in that order. The hash
/// build, the probe and a materialized build input all use this layout, so it
/// is kept in one place.
#[derive(Debug, Clone, Default)]
pub(super) struct HashPayload {
    /// Column references stored in the payload, in order. These references
    /// may point at multiple tables when a build input was materialized from
    /// a join prefix.
    pub(super) columns: Vec<MaterializedColumnRef>,
    /// Indexes into `columns` of the values whose text subtype the hash table
    /// stores. See [payload_subtype_indexes].
    pub(super) subtype_columns: Vec<usize>,
}

impl HashPayload {
    /// Number of payload registers: the values, then the saved subtypes.
    pub(super) fn num_regs(&self) -> usize {
        self.columns.len() + self.subtype_columns.len()
    }
}

/// Indexes into `payload_columns` of the virtual generated columns.
///
/// A hash table row and a materialized build input row store the payload
/// values as a record, and a record has no place for a text subtype. A stored
/// column has no subtype to lose, because it is read from a record too. A
/// virtual generated column is computed when it is read, and can give JSON
/// text (`b AS (json_array(a))`). The probe side must still see JSON there, as
/// it does when it reads the column from the table.
pub(super) fn payload_subtype_indexes(
    payload_columns: &[MaterializedColumnRef],
    table_references: &TableReferences,
) -> Result<Vec<usize>> {
    Ok(payload_columns
        .iter()
        .enumerate()
        .filter(|(_, payload)| {
            let MaterializedColumnRef::Column {
                table_id,
                column_idx,
                ..
            } = payload
            else {
                return false;
            };
            matches!(
                table_references
                    .find_joined_table_by_internal_id(*table_id)
                    .and_then(|table| table.columns().get(*column_idx))
                    .map(|column| column.generated_type()),
                Some(crate::schema::GeneratedType::Virtual { .. })
            )
        })
        .map(|(i, _)| i)
        .try_collect()?)
}

/// The TranslateCtx struct holds various information and labels used during bytecode generation.
/// It is used for maintaining state and control flow during the bytecode
/// generation process.
pub struct TranslateCtx<'a> {
    // A typical query plan is a nested loop. Each loop has its own LoopLabels (see the definition of LoopLabels for more details)
    // The lists with an entry for each table of the loop keep one entry
    // inline, because most statements read one table: then these lists
    // allocate nothing.
    pub(super) labels_main_loop: SmallVec<[LoopLabels; 1]>,
    // label for the instruction that jumps to the next phase of the query after the main loop
    // we don't know ahead of time what that is (GROUP BY, ORDER BY, etc.)
    pub(super) label_main_loop_end: Option<BranchOffset>,
    // First register of the aggregation results
    pub(super) reg_agg_start: Option<usize>,
    // In non-group-by statements with aggregations (e.g. SELECT foo, bar, sum(baz) FROM t),
    // we want to emit the non-aggregate columns (foo and bar) only once.
    // This register is a flag that tracks whether we have already done that.
    pub(super) reg_nonagg_emit_once_flag: Option<usize>,
    /// In an aggregate query without GROUP BY, the columns that are read after
    /// the loop, each with the register that holds its value from the row
    /// chosen by `BareColumnRowCheck`, or NULL when no row reached the
    /// aggregates.
    pub(super) ungrouped_agg_bare_columns: Vec<(Expr, usize)>,
    // First register of the result columns of the query
    pub(super) reg_result_cols_start: Option<usize>,
    pub(super) limit_ctx: Option<LimitCtx>,
    // The register holding the offset value, if any.
    pub(super) reg_offset: Option<usize>,
    // The register holding the limit+offset value, if any.
    pub(super) reg_limit_offset_sum: Option<usize>,
    // metadata for the group by operator. It is boxed because most queries
    // have no GROUP BY, and inline it makes each context 168 bytes larger.
    pub(super) meta_group_by: Option<Box<GroupByMetadata>>,
    // metadata for the order by operator
    pub(super) meta_sort: Option<SortMetadata>,
    /// Match state for each JOIN that keeps unmatched left rows.
    ///
    /// Left-row and right-row match state are separate because a FULL JOIN needs both.
    /// This matches SQLite's `WhereLevel.iLeftJoin` and `WhereLevel.pRJ` fields.
    pub(super) meta_left_joins: SmallVec<[Option<LeftJoinMetadata>; 1]>,
    /// Match state for each JOIN that keeps unmatched right rows.
    pub(super) meta_right_joins: SmallVec<[Option<RightJoinMetadata>; 1]>,
    /// mapping between table loop index and associated metadata (for semi/anti joins)
    pub(super) meta_semi_anti_joins: SmallVec<[Option<SemiAntiJoinMetadata>; 1]>,
    pub(super) resolver: Resolver<'a>,
    /// Hash table contexts for hash joins, keyed by build table index.
    pub(super) hash_table_contexts: HashMap<usize, HashCtx>,
    /// Materialized build inputs for hash joins, keyed by build table index.
    /// These entries are reused during nested materialization so we avoid
    /// re-scanning prefix tables and preserve prior join constraints.
    pub(super) materialized_build_inputs: HashMap<usize, MaterializedBuildInput>,
    /// A list of expressions that are not aggregates, along with a flag indicating
    /// whether the expression should be included in the output for each group.
    ///
    /// Each entry is a tuple:
    /// - `&'ast Expr`: the expression itself
    /// - `bool`: `true` if the expression should be included in the output for each group, `false` otherwise.
    ///
    /// The order of expressions is **significant**:
    /// - First: all `GROUP BY` expressions, in the order they appear in the `GROUP BY` clause.
    /// - Then: remaining non-aggregate expressions that are not part of `GROUP BY`.
    pub(super) non_aggregate_expressions: Vec<(&'a Expr, bool)>,
    /// Unique leaf column expressions extracted from aggregate function arguments.
    /// Only populated when GROUP BY uses a sorter, enabling deferred expression
    /// evaluation: the sorter stores raw columns instead of pre-computed expressions,
    /// and full expressions are re-evaluated from the pseudo cursor during aggregation.
    /// An expression that the selected index stores is kept whole.
    pub(super) agg_leaf_columns: Vec<Expr>,
    /// Cursor id for cdc table (if capture_data_changes PRAGMA is set and query can modify the data)
    pub(super) cdc_cursor_id: Option<usize>,
    /// Boxed because only queries with window functions have this metadata,
    /// and each `TranslateCtx` that a statement makes would hold its 392 bytes.
    pub(super) meta_window: Option<Box<WindowMetadata<'a>>>,
    /// Metadata stored during `open_loop` for `Search::InSeek`, consumed by `close_loop`.
    pub(super) meta_in_seeks: SmallVec<[Option<InSeekMetadata>; 1]>,
    pub(super) unsafe_testing: bool,
}

/// Metadata for the two-level loop emitted by `Search::InSeek`.
#[derive(Debug)]
pub(super) struct InSeekMetadata {
    pub(super) ephemeral_cursor_id: CursorID,
    pub(super) outer_loop_start: BranchOffset,
    pub(super) next_val_label: BranchOffset,
}

impl<'a> TranslateCtx<'a> {
    pub fn new(
        program: &mut ProgramBuilder,
        resolver: Resolver<'a>,
        table_count: usize,
        unsafe_testing: bool,
    ) -> Self {
        TranslateCtx {
            labels_main_loop: (0..table_count).map(|_| LoopLabels::new(program)).collect(),
            label_main_loop_end: None,
            reg_agg_start: None,
            reg_nonagg_emit_once_flag: None,
            ungrouped_agg_bare_columns: Vec::new(),
            limit_ctx: None,
            reg_offset: None,
            reg_limit_offset_sum: None,
            reg_result_cols_start: None,
            meta_group_by: None,
            meta_left_joins: (0..table_count).map(|_| None).collect(),
            meta_right_joins: (0..table_count).map(|_| None).collect(),
            meta_semi_anti_joins: (0..table_count).map(|_| None).collect(),
            meta_sort: None,
            hash_table_contexts: HashMap::default(),
            materialized_build_inputs: HashMap::default(),
            resolver,
            non_aggregate_expressions: Vec::new(),
            agg_leaf_columns: Vec::new(),
            cdc_cursor_id: None,
            meta_window: None,
            meta_in_seeks: (0..table_count).map(|_| None).collect(),
            unsafe_testing,
        }
    }

    /// Makes a context in a [Box].
    ///
    /// The emitter makes a context for each level of nested queries, and its
    /// functions are on the stack one time for each level. This function is not
    /// inlined, so that the large context is made in this frame, and not in the
    /// frame of the caller.
    #[inline(never)]
    pub(super) fn new_boxed(
        program: &mut ProgramBuilder,
        resolver: Resolver<'a>,
        table_count: usize,
        unsafe_testing: bool,
    ) -> Box<Self> {
        Box::new(Self::new(program, resolver, table_count, unsafe_testing))
    }
}

#[derive(Debug, Clone)]
/// Update row source for UPDATE statements
/// `Normal` is the default mode, it will iterate either the table itself or an index on the table.
/// `PrebuiltEphemeralTable` is used when an ephemeral table containing the target rowids to update has
/// been built and it is being used for iteration.
pub(super) enum UpdateRowSource {
    /// Iterate over the table itself or an index on the table
    Normal,
    /// Iterate over an ephemeral table containing the target rowids to update
    PrebuiltEphemeralTable {
        /// The cursor id of the ephemeral table that is being used to iterate the target rowids to update.
        ephemeral_table_cursor_id: usize,
        /// The table that is being updated.
        target_table: Arc<JoinedTable>,
    },
}

/// Used to distinguish database operations
#[allow(clippy::upper_case_acronyms, dead_code)]
#[derive(Debug, Clone)]
pub(super) enum OperationMode {
    SELECT,
    INSERT,
    UPDATE(UpdateRowSource),
    DELETE,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Sqlite always considers Read transactions implicit
pub enum TransactionMode {
    None,
    Read,
    Write,
    Concurrent,
}

/// Main entry point for emitting bytecode for a SQL query
/// Takes a query plan and generates the corresponding bytecode program
#[instrument(skip_all, level = tracing::Level::DEBUG)]
#[turso_macros::trace_stack]
pub(super) fn emit_program(
    connection: &Arc<Connection>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    plan: Plan,
) -> Result<()> {
    // This function is on the recursive path of nested programs (see
    // translate_inner), so the arms give the plans to the emitters in their
    // boxes.
    match plan {
        Plan::Select(plan) => emit_boxed_select(program, resolver, plan),
        Plan::Delete(plan) => emit_program_for_delete(connection, resolver, program, plan),
        Plan::Update(plan) => emit_program_for_update(connection, resolver, program, plan),
        mut plan @ Plan::CompoundSelect { .. } => {
            emit_program_for_compound_select(program, resolver, &mut plan).map(|_| ())
        }
        Plan::RecursiveCte(mut recursive_cte) => {
            super::recursive_cte::emit_recursive_cte(program, resolver, &mut recursive_cte)
                .map(|_| ())
        }
    }
}

/// Emits a SELECT plan for [emit_program]. The plan leaves its [Box] here. This
/// function is not inlined, so that the plan is in the stack frame of this
/// function, and not in the frame of [emit_program].
#[inline(never)]
fn emit_boxed_select(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: Box<super::plan::SelectPlan>,
) -> Result<()> {
    emit_program_for_select(program, resolver, *plan)
}

/// Returns the single-column schema used by rowid-only hash build inputs.
fn build_rowid_column() -> Column {
    Column::new_default_integer("build_rowid".to_string(), "INTEGER".to_string(), None)
}

pub(super) fn prepare_cdc_if_necessary(
    program: &mut ProgramBuilder,
    schema: &Schema,
    database_id: usize,
    changed_table_name: Option<&str>,
) -> Result<Option<(usize, Arc<BTreeTable>)>> {
    let mode = program.capture_data_changes_info();
    let cdc_table = mode.table();
    let Some(cdc_table) = cdc_table else {
        return Ok(None);
    };
    if database_id == crate::TEMP_DB_ID {
        return Ok(None);
    }
    // Self-exclusion: never capture changes to CDC's own bookkeeping tables. `None` means the
    // caller has no associated table (e.g. a transaction-boundary COMMIT record) and always
    // gets the cursor.
    if let Some(changed_table_name) = changed_table_name {
        if changed_table_name == cdc_table
            || changed_table_name == crate::cdc::TURSO_CDC_VERSION_TABLE_NAME
        {
            return Ok(None);
        }
    }
    let Some(turso_cdc_table) = schema.get_table(NamespaceId::ROOT, cdc_table) else {
        crate::bail_error!(UndefinedTable, "no such table: {}", cdc_table);
    };
    let Some(cdc_btree) = turso_cdc_table.btree() else {
        crate::bail_error!(UndefinedTable, "no such table: {}", cdc_table);
    };
    // A change to a table of an attached database writes its CDC row to the
    // main database too, so the statement needs a write transaction there. A
    // change to a table of the main database has recorded that write already,
    // and a COMMIT record joins the open transaction.
    if database_id != crate::MAIN_DB_ID {
        program.begin_write_operation()?;
    }
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(cdc_btree.clone()));
    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page: cdc_btree.root_page.into(),
        db: crate::MAIN_DB_ID, // CDC table always lives in the main database
    });
    Ok(Some((cursor_id, cdc_btree)))
}

/// Builds the after image of a written row for the CDC table, and returns its
/// register, or `None` when the CDC mode does not capture after images.
/// `record_reg` holds the record that was written to the table. That record
/// has NULL in the rowid alias column, so the after image is a new record with
/// the rowid copied into that column.
pub(super) fn emit_cdc_patch_record(
    program: &mut ProgramBuilder,
    table: &Table,
    columns_reg: usize,
    record_reg: usize,
    rowid_reg: usize,
    layout: &ColumnLayout,
) -> Option<usize> {
    if !program.capture_data_changes_info().has_after() {
        return None;
    }
    let columns = table.columns();
    let Some(rowid_alias_position) = columns.iter().position(|x| x.is_rowid_alias()) else {
        return Some(record_reg);
    };
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::Copy {
        src_reg: rowid_reg,
        dst_reg: layout.to_register(columns_reg, rowid_alias_position),
        extra_amount: 0,
    });
    emit_make_record(program, columns, columns_reg, record_reg);
    Some(record_reg)
}

pub(super) fn emit_make_record<'a>(
    program: &mut ProgramBuilder,
    cols: impl IntoIterator<Item = &'a Column>,
    start_reg: usize,
    dest_reg: usize,
) {
    let mut storable_count = 0;
    let affinity_str: CompactString = cols
        .into_iter()
        .filter(|c| !c.is_virtual_generated())
        .map(|c| {
            storable_count += 1;
            c.affinity().aff_mask()
        })
        .collect();

    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(start_reg),
        count: to_u32(storable_count),
        dest_reg: to_u32(dest_reg),
        index_name: None,
        affinity_str: Some(affinity_str),
    });
}

/// Reads the row at `rowid_reg` from `table_cursor_id` into a record for the
/// before image of the CDC table, and returns its register, or `None` when the
/// CDC mode does not capture before images.
pub(super) fn emit_cdc_full_record(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    columns: &[Column],
    table_cursor_id: usize,
    rowid_reg: usize,
) -> Result<Option<usize>> {
    if !program.capture_data_changes_info().has_before() {
        return Ok(None);
    }
    let storable_count = columns.iter().filter(|c| !c.is_virtual_generated()).count();
    let columns_reg = program.alloc_registers(storable_count + 1);
    let mut slot = 0;
    for (i, column) in columns.iter().enumerate() {
        if column.is_virtual_generated() {
            continue;
        }
        if column.is_rowid_alias() {
            program.emit_insn(Insn::Copy {
                src_reg: rowid_reg,
                dst_reg: columns_reg + 1 + slot,
                extra_amount: 0,
            });
        } else {
            emit_stored_column(
                program,
                table_cursor_id,
                i,
                columns_reg + 1 + slot,
                resolver,
            )?;
        }
        slot += 1;
    }
    emit_make_record(program, columns, columns_reg + 1, columns_reg);
    Ok(Some(columns_reg))
}

/// Allocate the rowid for a CDC row into `dest_reg`. The CDC table's `change_id`
/// column is `INTEGER PRIMARY KEY`, so the rowid IS the change id.
///
/// In MVCC journal mode the id is drawn from the CDC table's implicit
/// AUTOINCREMENT sequence. This makes change ids monotonic and never reused after
/// CDC rows are pruned, and registers each in-flight allocation with the MVCC
/// store so the sync push loop can call `sequence_watermark_experimental` to
/// avoid advancing the push watermark past a change id that a concurrent
/// transaction commits out of change-id order under snapshot isolation. In WAL
/// mode we keep the cheaper `NewRowid` (max rowid + 1) assignment; the WAL push
/// loop does not depend on the sequence watermark, so its insert path is
/// unchanged and pays no per-row sequence cost.
fn emit_cdc_change_id(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    cdc_cursor_id: usize,
    dest_reg: usize,
) -> Result<()> {
    if !program.is_mvcc_enabled() {
        program.emit_insn(Insn::NewRowid {
            cursor: cdc_cursor_id,
            rowid_reg: dest_reg,
            prev_largest_reg: 0,
        });
        return Ok(());
    }
    let Some(cdc_table) = program
        .capture_data_changes_info()
        .as_ref()
        .map(|info| info.table.clone())
    else {
        return Err(crate::LimboError::InternalError(
            "CDC change-id allocation requested without an active CDC config".to_string(),
        ));
    };
    let seq_name = crate::schema::autoincrement_sequence_name(&cdc_table);
    let seq = resolver
        .with_schema(crate::MAIN_DB_ID, |s| {
            s.get_sequence(NamespaceId::ROOT, &seq_name).cloned()
        })
        .ok_or_else(|| {
            crate::LimboError::InternalError(format!(
                "missing implicit AUTOINCREMENT sequence for CDC table \"{cdc_table}\""
            ))
        })?;
    crate::translate::sequence::emit_disk_read_nextval(
        program,
        resolver,
        NamespaceRef::root_of(crate::MAIN_DB_ID),
        &seq_name,
        &seq,
        dest_reg,
    )
}

/// Writes the CDC row of a deleted row. The row must still be in the table at
/// `table_cursor_id`, because the before image is read from it.
pub(super) fn emit_cdc_delete(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    cdc_cursor_id: usize,
    columns: &[Column],
    table_cursor_id: usize,
    rowid_reg: usize,
    table_name: &str,
) -> Result<()> {
    let before_record_reg =
        emit_cdc_full_record(program, resolver, columns, table_cursor_id, rowid_reg)?;
    emit_cdc_insns(
        program,
        resolver,
        OperationMode::DELETE,
        cdc_cursor_id,
        rowid_reg,
        before_record_reg,
        None,
        None,
        table_name,
    )
}

/// Writes one CDC row. Each CDC version has its own columns:
/// - v1: (change_id, change_time, change_type, table_name, id, before, after, updates)
/// - v2: (change_id, change_time, change_txn_id, change_type, table_name, id, before, after, updates)
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_cdc_insns(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    operation_mode: OperationMode,
    cdc_cursor_id: usize,
    rowid_reg: usize,
    before_record_reg: Option<usize>,
    after_record_reg: Option<usize>,
    updates_record_reg: Option<usize>,
    table_name: &str,
) -> Result<()> {
    turso_assert!(
        !matches!(operation_mode, OperationMode::INSERT) || before_record_reg.is_none(),
        "a CDC INSERT record has no before image"
    );
    turso_assert!(
        !matches!(operation_mode, OperationMode::DELETE) || after_record_reg.is_none(),
        "a CDC DELETE record has no after image"
    );
    let has_txn_id = match program
        .capture_data_changes_info()
        .as_ref()
        .map(|info| info.cdc_version())
    {
        Some(crate::CdcVersion::V1) => false,
        Some(crate::CdcVersion::V2) => true,
        None => {
            return Err(crate::LimboError::InternalError(
                "cdc info not set".to_string(),
            ))
        }
    };
    let column_count = if has_txn_id { 9 } else { 8 };
    let turso_cdc_registers = program.alloc_registers(column_count);
    program.emit_insn(Insn::Null {
        dest: turso_cdc_registers,
        dest_end: None,
    });
    program.mark_last_insn_constant();

    // change_time = unixepoch()
    let unixepoch_fn_ctx =
        crate::function::FuncCtx::new(Func::Scalar(crate::function::ScalarFunc::UnixEpoch), 0);
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: 0,
        dest: crate::vdbe::insn::to_u32(turso_cdc_registers + 1),
        func: unixepoch_fn_ctx,
    });

    // change_txn_id = conn_txn_id(change_id)
    // First allocate the change id (the CDC rowid), then pass it to conn_txn_id
    // for get-or-set. In MVCC mode this draws from the CDC AUTOINCREMENT sequence
    // (see `emit_cdc_change_id`); in WAL mode it is a plain NewRowid.
    let mut change_id_reg = None;
    if has_txn_id {
        let candidate_reg = program.alloc_register();
        emit_cdc_change_id(program, resolver, cdc_cursor_id, candidate_reg)?;
        let conn_txn_id_fn_ctx =
            crate::function::FuncCtx::new(Func::Scalar(crate::function::ScalarFunc::ConnTxnId), 1);
        program.emit_insn(Insn::Function {
            constant_mask: 0,
            start_reg: crate::vdbe::insn::to_u32(candidate_reg),
            dest: crate::vdbe::insn::to_u32(turso_cdc_registers + 2),
            func: conn_txn_id_fn_ctx,
        });
        change_id_reg = Some(candidate_reg);
    }
    let change_type_reg = turso_cdc_registers + if has_txn_id { 3 } else { 2 };

    // change_type
    let change_type = match operation_mode {
        OperationMode::INSERT => 1,
        OperationMode::UPDATE { .. } | OperationMode::SELECT => 0,
        OperationMode::DELETE => -1,
    };
    program.emit_int(change_type, change_type_reg);
    program.mark_last_insn_constant();

    // table_name
    program.emit_string8(table_name.to_string(), change_type_reg + 1);
    program.mark_last_insn_constant();

    // id
    program.emit_insn(Insn::Copy {
        src_reg: rowid_reg,
        dst_reg: change_type_reg + 2,
        extra_amount: 0,
    });

    // before, after, updates
    for (i, src_reg) in [before_record_reg, after_record_reg, updates_record_reg]
        .into_iter()
        .enumerate()
    {
        let dst_reg = change_type_reg + 3 + i;
        if let Some(src_reg) = src_reg {
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg,
                extra_amount: 0,
            });
        } else {
            program.emit_null(dst_reg, None);
            program.mark_last_insn_constant();
        }
    }

    // v1 has no change_txn_id column, so it allocates the change id last, with
    // NewRowid in WAL and MVCC mode alike.
    let change_id_reg = match change_id_reg {
        Some(change_id_reg) => change_id_reg,
        None => {
            let rowid_reg = program.alloc_register();
            program.emit_insn(Insn::NewRowid {
                cursor: cdc_cursor_id,
                rowid_reg,
                prev_largest_reg: 0, // todo(sivukhin): properly set value here from sqlite_sequence table when AUTOINCREMENT will be properly implemented in Turso
            });
            rowid_reg
        }
    };

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(turso_cdc_registers),
        count: to_u32(column_count),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    program.emit_insn(Insn::Insert {
        cursor: cdc_cursor_id,
        key_reg: change_id_reg,
        record_reg,
        flag: InsertFlags::new().skip_statement_change_count(),
        table_name: CompactString::default(),
    });
    Ok(())
}

/// Emit a COMMIT record into the CDC table (v2 only).
/// change_type=2, all other data fields NULL.
fn emit_cdc_commit_insns(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    cdc_cursor_id: usize,
) -> Result<()> {
    // v2 COMMIT record: (NULL, unixepoch(), conn_txn_id(-1), 2, NULL, NULL, NULL, NULL, NULL)
    let regs = program.alloc_registers(9);
    // reg+0: NULL (change_id, autoincrement)
    program.emit_insn(Insn::Null {
        dest: regs,
        dest_end: None,
    });
    program.mark_last_insn_constant();

    // reg+1: change_time = unixepoch()
    let unixepoch_fn_ctx =
        crate::function::FuncCtx::new(Func::Scalar(crate::function::ScalarFunc::UnixEpoch), 0);
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: 0,
        dest: crate::vdbe::insn::to_u32(regs + 1),
        func: unixepoch_fn_ctx,
    });

    // reg+2: change_txn_id = conn_txn_id(-1)
    // Pass -1 as candidate: if a txn_id exists, return it; if not, -1 is stored (and will be reset).
    let minus_one_reg = program.alloc_register();
    program.emit_int(-1, minus_one_reg);
    let conn_txn_id_fn_ctx =
        crate::function::FuncCtx::new(Func::Scalar(crate::function::ScalarFunc::ConnTxnId), 1);
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: crate::vdbe::insn::to_u32(minus_one_reg),
        dest: crate::vdbe::insn::to_u32(regs + 2),
        func: conn_txn_id_fn_ctx,
    });

    // reg+3: change_type = 2 (COMMIT)
    program.emit_int(2, regs + 3);
    program.mark_last_insn_constant();

    // reg+4..8: NULL (table_name, id, before, after, updates)
    program.emit_insn(Insn::Null {
        dest: regs + 4,
        dest_end: Some(regs + 8),
    });
    program.mark_last_insn_constant();

    // Allocate the COMMIT record's change id from the same source as row records
    // (the CDC AUTOINCREMENT sequence in MVCC mode) so COMMIT and row change ids
    // stay in one monotonic, never-reused stream.
    let rowid_reg = program.alloc_register();
    emit_cdc_change_id(program, resolver, cdc_cursor_id, rowid_reg)?;

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(regs),
        count: to_u32(9),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    program.emit_insn(Insn::Insert {
        cursor: cdc_cursor_id,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new().skip_statement_change_count(),
        table_name: CompactString::default(),
    });
    Ok(())
}

/// Emit the CDC COMMIT record at the end of a statement, once, when in autocommit mode (v2 only).
/// Only the root statement writes it; a trigger or FK action subprogram never does.
pub(super) fn emit_cdc_autocommit_commit(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    cdc_cursor_id: Option<usize>,
) -> Result<()> {
    if program.flags.is_subprogram() {
        return Ok(());
    }
    let cdc_info = program.capture_data_changes_info().as_ref();
    if !cdc_info.is_some_and(|info| info.cdc_version().has_commit_record()) {
        return Ok(());
    }
    if cdc_cursor_id.is_none() && !program.has_emitted_program_call() {
        // Our own target table was not captured (e.g. a TEMP table), and no trigger or FK
        // action ran during this statement that could have captured a row elsewhere.
        return Ok(());
    }

    // Check if we're in autocommit mode; if so, emit a COMMIT record.
    let is_autocommit_fn_ctx =
        crate::function::FuncCtx::new(Func::Scalar(crate::function::ScalarFunc::IsAutocommit), 0);
    let autocommit_reg = program.alloc_register();
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: 0,
        dest: crate::vdbe::insn::to_u32(autocommit_reg),
        func: is_autocommit_fn_ctx,
    });

    // IfNot jumps when reg == 0 (not autocommit). Skip the COMMIT in that case.
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg: autocommit_reg,
        target_pc: skip_label,
        jump_if_null: true,
    });

    let cdc_cursor_id = match cdc_cursor_id {
        Some(cdc_cursor_id) => cdc_cursor_id,
        None => {
            // A trigger or FK action fired during this statement may have captured a row
            // elsewhere. Only write the COMMIT record when something was actually captured.
            let minus_one_reg = program.alloc_register();
            program.emit_int(-1, minus_one_reg);
            let txn_id_reg = program.alloc_register();
            program.emit_insn(Insn::Function {
                constant_mask: 0,
                start_reg: crate::vdbe::insn::to_u32(minus_one_reg),
                dest: crate::vdbe::insn::to_u32(txn_id_reg),
                func: crate::function::FuncCtx::new(
                    Func::Scalar(crate::function::ScalarFunc::ConnTxnId),
                    1,
                ),
            });
            program.emit_insn(Insn::Eq {
                lhs: txn_id_reg,
                rhs: minus_one_reg,
                target_pc: skip_label,
                flags: crate::vdbe::insn::CmpInsFlags::default(),
                collation: CollationSeq::BINARY,
            });
            let (cursor_id, _) =
                prepare_cdc_if_necessary(program, resolver.schema(), crate::MAIN_DB_ID, None)?
                    .expect("CDC is active, so prepare_cdc_if_necessary must return a cursor");
            cursor_id
        }
    };

    emit_cdc_commit_insns(program, resolver, cdc_cursor_id)?;

    program.preassign_label_to_next_insn(skip_label);

    Ok(())
}

/// Emit the CDC COMMIT record for an explicit `COMMIT` statement, gated on the transaction
/// having actually captured a change.
///
/// Data-modifying statements always establish a write transaction before reaching their CDC
/// emission, but an explicit `COMMIT` does not: for an empty or read-only transaction the
/// connection's `tx_state` is still `None`/`Read`. Emitting the record unconditionally would
/// then dirty the CDC table page without a write transaction; the commit path neither flushes
/// nor clears that page, so it leaks into the next transaction and trips the "dirty pages
/// should be empty for read txn" assertion on a later ROLLBACK
/// (https://github.com/tursodatabase/turso/issues/7677).
///
/// `conn_txn_id(-1)` returns the active CDC transaction id, or -1 when nothing was captured.
/// When it is set, the transaction already performed a write (the data-change statement
/// established the write transaction), so inserting the commit record is safe. When it is -1
/// the transaction made no changes and we skip the record entirely, leaving the transaction
/// read-only.
pub(super) fn emit_cdc_explicit_commit_insns(
    program: &mut ProgramBuilder,
    schema: &Schema,
    resolver: &Resolver,
) -> Result<()> {
    let minus_one_reg = program.alloc_register();
    program.emit_int(-1, minus_one_reg);
    let txn_id_reg = program.alloc_register();
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: crate::vdbe::insn::to_u32(minus_one_reg),
        dest: crate::vdbe::insn::to_u32(txn_id_reg),
        func: crate::function::FuncCtx::new(
            Func::Scalar(crate::function::ScalarFunc::ConnTxnId),
            1,
        ),
    });

    // Skip the whole record (including the CDC OpenWrite) when no change was captured.
    // `emit_cdc_commit_insns` recomputes `conn_txn_id(-1)` for the record itself; because the
    // opcode is an idempotent get-or-set, the second call returns the same value we gated on.
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::Eq {
        lhs: txn_id_reg,
        rhs: minus_one_reg,
        target_pc: skip_label,
        flags: crate::vdbe::insn::CmpInsFlags::default(),
        collation: CollationSeq::BINARY,
    });

    // The CDC record write needs a transaction; joins the open one (keeping its mode) if any.
    program.emit_insn(Insn::Transaction {
        db: crate::MAIN_DB_ID,
        tx_mode: TransactionMode::Write,
        schema_cookie: schema.schema_version,
    });

    // A COMMIT record has no associated table, so pass `None` (no self-exclusion check).
    if let Some((cdc_cursor_id, _)) =
        prepare_cdc_if_necessary(program, schema, crate::MAIN_DB_ID, None)?
    {
        emit_cdc_commit_insns(program, resolver, cdc_cursor_id)?;
    }

    program.preassign_label_to_next_insn(skip_label);
    Ok(())
}

/// Emits a jump to `target_pc` when the text in `name_reg` is `spelling`.
/// Emits nothing when `spelling` is the same as `other_spelling`, which the
/// caller compares.
///
/// A row of `sqlite_sequence` or `sqlite_stat1` names a table or an index
/// in one of two spellings: the name as the CREATE statement wrote it, which
/// SQLite and Turso write, or the normalized name, which older Turso
/// versions wrote. A row with a third spelling names no object, as in SQLite.
pub(super) fn emit_jump_if_other_spelling(
    program: &mut ProgramBuilder,
    name_reg: usize,
    spelling: &str,
    other_spelling: &str,
    target_pc: BranchOffset,
) {
    if spelling == other_spelling {
        return;
    }
    let spelling_reg = program.emit_string8_new_reg(spelling.to_string());
    program.mark_last_insn_constant();
    program.emit_insn(Insn::Eq {
        lhs: name_reg,
        rhs: spelling_reg,
        target_pc,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
}

/// Initialize the limit/offset counters and registers.
/// In case of compound SELECTs, the limit counter is initialized only once,
/// hence [LimitCtx::initialize_counter] being false in those cases.
pub(super) fn init_limit(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    destination: &QueryDestination,
    end_label: BranchOffset,
) -> Result<()> {
    if t_ctx.limit_ctx.is_none() && limit.is_some() {
        t_ctx.limit_ctx = Some(LimitCtx::new(program));
    }
    let Some(limit_ctx) = &t_ctx.limit_ctx else {
        return Ok(());
    };

    match t_ctx.resolver.catalog.dialect.limit_offset_evaluation() {
        LimitOffsetEvaluation::ByDialect => {
            if let (true, Some(limit)) = (limit_ctx.initialize_counter, limit) {
                let counters = emit_typed_counters(
                    program,
                    limit,
                    limit_ctx.reg_limit,
                    offset.as_deref(),
                    destination,
                    &t_ctx.resolver,
                )?;
                if let Some(OffsetCounter { offset, sum }) = counters {
                    t_ctx.reg_offset = Some(offset);
                    t_ctx.reg_limit_offset_sum = Some(sum);
                }
            }
        }
        LimitOffsetEvaluation::MustBeInteger => {
            if let (true, Some(expr)) = (limit_ctx.initialize_counter, limit) {
                emit_limit_counter(program, expr, limit_ctx.reg_limit, &t_ctx.resolver)?;
            }
            if let (None, Some(expr)) = (t_ctx.reg_offset, offset) {
                let offset_reg = program.alloc_register();
                t_ctx.reg_offset = Some(offset_reg);
                t_ctx.reg_limit_offset_sum = Some(emit_offset_counter(
                    program,
                    expr,
                    offset_reg,
                    limit_ctx.reg_limit,
                    &t_ctx.resolver,
                )?);
            }
        }
    }

    // exit early if LIMIT 0
    program.emit_insn(Insn::IfNot {
        reg: limit_ctx.reg_limit,
        target_pc: end_label,
        jump_if_null: false,
    });

    Ok(())
}

/// Emits the bytecode that sets the LIMIT counter `reg_limit` to the value of
/// `limit`. The bytecode evaluates the expression each time it runs, because
/// the counter changes after the bytecode sets it.
pub(super) fn emit_limit_counter(
    program: &mut ProgramBuilder,
    limit: &Expr,
    reg_limit: usize,
    resolver: &Resolver,
) -> Result<()> {
    match limit {
        Expr::Literal(Literal::Numeric(n))
        | Expr::TypedConst {
            value: Literal::Numeric(n),
            ..
        } => match parse_numeric_literal(n)? {
            crate::types::Value::Numeric(crate::Numeric::Integer(value)) => {
                program.add_comment(program.offset(), "LIMIT counter");
                program.emit_insn(Insn::Integer {
                    value,
                    dest: reg_limit,
                });
            }
            crate::types::Value::Numeric(crate::Numeric::Float(value)) => {
                program.emit_insn(Insn::Real {
                    value: value.into(),
                    dest: reg_limit,
                });
                program.add_comment(program.offset(), "LIMIT counter");
                program.emit_insn(Insn::MustBeInt {
                    reg: reg_limit,
                    target_pc: None,
                });
            }
            _ => unreachable!("parse_numeric_literal only returns Integer or Float"),
        },
        _ => {
            _ = translate_expr_no_constant_opt(
                program,
                None,
                limit,
                reg_limit,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
            program.emit_insn(Insn::MustBeInt {
                reg: reg_limit,
                target_pc: None,
            });
        }
    }
    Ok(())
}

/// Emits the bytecode that sets the OFFSET counter `reg_offset` to the value
/// of `offset`, and a new register to the sum of the OFFSET and the LIMIT
/// counter `reg_limit`. Returns the new register. The bytecode evaluates the
/// expression each time it runs, because the counter changes after the
/// bytecode sets it.
pub(super) fn emit_offset_counter(
    program: &mut ProgramBuilder,
    offset: &Expr,
    reg_offset: usize,
    reg_limit: usize,
    resolver: &Resolver,
) -> Result<usize> {
    match offset {
        Expr::Literal(Literal::Numeric(n))
        | Expr::TypedConst {
            value: Literal::Numeric(n),
            ..
        } => match parse_numeric_literal(n)? {
            crate::types::Value::Numeric(crate::Numeric::Integer(value)) => {
                program.emit_insn(Insn::Integer {
                    value,
                    dest: reg_offset,
                });
            }
            crate::types::Value::Numeric(crate::Numeric::Float(value)) => {
                program.emit_insn(Insn::Real {
                    value: value.into(),
                    dest: reg_offset,
                });
                program.emit_insn(Insn::MustBeInt {
                    reg: reg_offset,
                    target_pc: None,
                });
            }
            _ => unreachable!("parse_numeric_literal only returns Integer or Float"),
        },
        _ => {
            _ = translate_expr_no_constant_opt(
                program,
                None,
                offset,
                reg_offset,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
        }
    }
    program.add_comment(program.offset(), "OFFSET counter");
    program.emit_insn(Insn::MustBeInt {
        reg: reg_offset,
        target_pc: None,
    });

    Ok(emit_limit_offset_sum(program, reg_limit, reg_offset))
}

/// Emits the sum of the LIMIT and OFFSET counters, and returns its register.
fn emit_limit_offset_sum(
    program: &mut ProgramBuilder,
    reg_limit: usize,
    reg_offset: usize,
) -> usize {
    let combined_reg = program.alloc_register();
    program.add_comment(program.offset(), "OFFSET + LIMIT");
    program.emit_insn(Insn::OffsetLimit {
        limit_reg: reg_limit,
        offset_reg: reg_offset,
        combined_reg,
    });
    combined_reg
}

/// The registers of an OFFSET: its counter, and the sum of OFFSET and LIMIT.
pub(crate) struct OffsetCounter {
    pub(crate) offset: usize,
    pub(crate) sum: usize,
}

/// [emit_limit_counter] and [emit_offset_counter] when a dialect function checks each count
/// ([LimitOffsetEvaluation::ByDialect]). Computes OFFSET before LIMIT.
pub(super) fn emit_typed_counters(
    program: &mut ProgramBuilder,
    limit: &Expr,
    reg_limit: usize,
    offset: Option<&Expr>,
    destination: &QueryDestination,
    resolver: &Resolver,
) -> Result<Option<OffsetCounter>> {
    let reg_offset = match offset {
        Some(offset) => {
            let reg_offset = program.alloc_register();
            program.add_comment(program.offset(), "OFFSET counter");
            crate::translate::expr::translate_row_count(
                program, offset, "OFFSET", reg_offset, resolver,
            )?;
            emit_default_for_null_count(program, reg_offset, 0);
            Some(reg_offset)
        }
        None => None,
    };
    if matches!(limit, Expr::Literal(_)) {
        // Core wrote this count, for a scalar subquery with no LIMIT.
        emit_limit_counter(program, limit, reg_limit, resolver)?;
    } else {
        program.add_comment(program.offset(), "LIMIT counter");
        crate::translate::expr::translate_row_count(program, limit, "LIMIT", reg_limit, resolver)?;
        match destination {
            // A scalar subquery stops after its first row, or after the second
            // when a second row is an error.
            QueryDestination::RowValueSubqueryResult { row_count_reg, .. } => {
                let most = if row_count_reg.is_some() { 2 } else { 1 };
                emit_default_for_null_count(program, reg_limit, most);
                emit_clamp_max(program, reg_limit, most);
            }
            _ => emit_default_for_null_count(program, reg_limit, -1),
        }
    }
    Ok(reg_offset.map(|offset| OffsetCounter {
        offset,
        sum: emit_limit_offset_sum(program, reg_limit, offset),
    }))
}

/// Sets the integer in `reg` to `most` when it is more than `most`.
fn emit_clamp_max(program: &mut ProgramBuilder, reg: usize, most: i64) {
    let most_reg = program.alloc_register();
    program.emit_int(most, most_reg);
    let done = program.allocate_label();
    program.emit_insn(Insn::Le {
        lhs: reg,
        rhs: most_reg,
        target_pc: done,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_int(most, reg);
    program.preassign_label_to_next_insn(done);
}

/// Sets the row count in `reg` to `count` when it is NULL. NULL means no LIMIT (a negative
/// counter) and no OFFSET (0).
fn emit_default_for_null_count(program: &mut ProgramBuilder, reg: usize, count: i64) {
    let has_count = program.allocate_label();
    program.emit_insn(Insn::NotNull {
        reg,
        target_pc: has_count,
    });
    program.emit_insn(Insn::Integer {
        value: count,
        dest: reg,
    });
    program.preassign_label_to_next_insn(has_count);
}

/// Emits `target_columns`, plus the columns needed by `target_columns`, into a
/// DML row context. This takes into account stored columns, and any columns
/// required by virtual columns in `target_columns`.
///
/// Non-rowid target columns are allocated in target order, once per distinct column.
/// Rowid-alias columns resolve to `rowid_reg`, so callers that need an unpacked contiguous key or record must
/// materialize one from `DmlColumnContext::to_column_reg`.
// DML code reads table columns only here or through emit_stored_column. A raw
// read returns the stored bytes: it is wrong for a VIRTUAL generated column, and
// it skips the ENCODE of a default for a row written before ADD COLUMN (PR 11087).
#[turso_macros::funnel(
    id = "table-column-read",
    bans = ["Insn::Column { $$$ }", "$P.emit_column_or_rowid($$$)"],
    scope = [
        "core/translate/emitter/**/*.rs",
        "core/translate/insert.rs",
        "core/translate/update.rs",
        "core/translate/delete.rs",
        "core/translate/upsert.rs",
        "core/translate/fkeys.rs",
        "core/translate/alter.rs",
    ],
)]
pub(super) fn emit_columns_and_dependencies(
    program: &mut ProgramBuilder,
    table: &BTreeTable,
    cursor_id: usize,
    rowid_reg: usize,
    target_columns: impl IntoIterator<Item = usize>,
    resolver: &Resolver,
) -> Result<DmlColumnContext> {
    // A foreign key may name the same column twice, e.g. FOREIGN KEY(a,a).
    let mut targets: Vec<usize> = Vec::new();
    for idx in target_columns {
        if !targets.contains(&idx) {
            targets.push(idx);
        }
    }
    let target_mask: ColumnMask = targets.iter().copied().try_collect()?;
    let non_rowid_targets: Vec<usize> = targets
        .iter()
        .copied()
        .filter(|&idx| !table.columns()[idx].is_rowid_alias())
        .collect();
    let mut non_rowid_target_positions = vec![None; table.columns().len()];
    for (pos, idx) in non_rowid_targets.iter().copied().enumerate() {
        non_rowid_target_positions[idx] = Some(pos);
    }
    let needed_columns = table.columns_with_dependencies(targets.iter().copied())?;

    let target_base = if non_rowid_targets.is_empty() {
        0
    } else {
        program.alloc_registers(non_rowid_targets.len())
    };
    let extra_base = {
        let mut dependencies_not_in_targets: ColumnMask = needed_columns.try_clone()?;
        dependencies_not_in_targets -= &target_mask;

        let extra_count = table
            .columns()
            .iter()
            .enumerate()
            .filter(|(idx, col)| dependencies_not_in_targets.get(*idx) && !col.is_rowid_alias())
            .count();

        if extra_count > 0 {
            program.alloc_registers(extra_count)
        } else {
            0
        }
    };

    let mut extra_idx = 0;
    let mut pairs = Vec::with_capacity(table.columns().len());
    for (idx, col) in table.columns().iter().enumerate() {
        let reg = if let Some(pos) = non_rowid_target_positions[idx] {
            let reg = target_base + pos;
            if !col.is_virtual_generated() {
                emit_stored_column(program, cursor_id, idx, reg, resolver)?;
            }
            reg
        } else if col.is_rowid_alias() {
            rowid_reg
        } else if needed_columns.get(idx) {
            let reg = extra_base + extra_idx;
            if !col.is_virtual_generated() {
                emit_stored_column(program, cursor_id, idx, reg, resolver)?;
            }
            extra_idx += 1;
            reg
        } else {
            0
        };
        pairs.push((col, reg));
    }
    let dml_ctx =
        DmlColumnContext::from_column_reg_mapping(pairs.into_iter(), None, DmlRowForm::Stored);
    if targets
        .iter()
        .all(|&idx| !table.columns()[idx].is_rowid_alias())
    {
        debug_assert!(targets
            .windows(2)
            .all(|w| { dml_ctx.to_column_reg(w[1]) == dml_ctx.to_column_reg(w[0]) + 1 }));
    }

    let table_arc = Arc::new(table.clone());
    gencol::compute_virtual_columns(
        program,
        &table.columns_topo_sort()?.retain_columns(&needed_columns),
        &dml_ctx,
        resolver,
        &table_arc,
    )?;

    Ok(dml_ctx)
}

/// Emit code to load the value of an IndexColumn from the OLD image of the row being updated.
/// Handling expression indexes and regular columns
#[expect(clippy::too_many_arguments)]
fn emit_index_column_value_old_image(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table_references: &TableReferences,
    table_cursor_id: usize,
    table_internal_id: TableInternalId,
    index: &Index,
    pos: usize,
    dest_reg: usize,
) -> Result<()> {
    let idx_col = &index.columns[pos];
    if let Some(expr) = index.bound_key_expr(pos) {
        let expr = bound_to_table(expr, table_internal_id);
        let self_table_context = SelfTableContext::ForSelect {
            table_ref_id: table_internal_id,
            referenced_tables: table_references.clone(),
        };
        resolver.with_self_table_context(program, Some(&self_table_context), |program, _| {
            translate_expr_no_constant_opt(
                program,
                Some(table_references),
                &expr,
                dest_reg,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
            Ok(())
        })?;
    } else if let Some(generated_column) = generated_column(program, table_cursor_id, idx_col) {
        emit_table_column(
            program,
            table_cursor_id,
            table_internal_id,
            table_references,
            &generated_column,
            idx_col.pos_in_table,
            dest_reg,
            resolver,
        )?;
    } else {
        emit_stored_column(
            program,
            table_cursor_id,
            idx_col.pos_in_table,
            dest_reg,
            resolver,
        )?;
    }
    Ok(())
}

/// Emit code that evaluates a partial index's WHERE for the row under the table
/// cursor, and return the register that holds 1 when the row is in the index,
/// and 0 when the WHERE is false or NULL. Return None for an index without a
/// WHERE. The columns are read from the table cursor because it can be on a
/// different row than a scan cursor, e.g. the row that REPLACE deletes.
fn emit_partial_index_where_old_image(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table_references: &TableReferences,
    table_cursor_id: usize,
    table_internal_id: TableInternalId,
    index: &Index,
) -> Result<Option<usize>> {
    let Some(where_clause) = index.bound_where_clause() else {
        return Ok(None);
    };
    let where_clause = bound_to_table(where_clause, table_internal_id);
    let result_reg = program.alloc_register();
    let table_cursor = [(CursorKey::table(table_internal_id), table_cursor_id)];
    program.with_cursor_overrides(&table_cursor, |program| {
        emit_schema_condition_flag(
            program,
            table_references,
            &where_clause,
            result_reg,
            resolver,
        )
    })?;
    Ok(Some(result_reg))
}

fn generated_column(
    program: &mut ProgramBuilder,
    table_cursor_id: usize,
    idx_col: &IndexColumn,
) -> Option<Column> {
    program
        .btree_table_from_cursor(table_cursor_id)
        .iter()
        .cloned()
        .flat_map(|table| {
            table
                .columns()
                .get(idx_col.pos_in_table)
                .filter(|col| col.is_virtual_generated())
                .cloned()
        })
        .next()
}

/// Emit code to load the value of an IndexColumn from the NEW image of the row being updated.
/// Handling expression indexes and regular columns. A virtual column is copied from its
/// register, because UPDATE computes the virtual columns of the NEW image before the index keys.
#[expect(clippy::too_many_arguments)]
fn emit_index_column_value_new_image(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    columns: &[Column],
    columns_start_reg: usize,
    rowid_reg: usize,
    index: &Index,
    pos: usize,
    dest_reg: usize,
    layout: &ColumnLayout,
    table: &Arc<BTreeTable>,
) -> Result<()> {
    let idx_col = &index.columns[pos];
    if let Some(expr) = index.bound_key_expr(pos) {
        crate::translate::expr::emit_dml_expr_index_value(
            program,
            resolver,
            expr,
            layout.row_registers(columns, columns_start_reg, rowid_reg),
            rowid_reg,
            table,
            dest_reg,
        )?;
    } else {
        let col_in_table = columns
            .get(idx_col.pos_in_table)
            .expect("column index out of bounds");
        program.emit_insn(Insn::Copy {
            src_reg: layout.column_register(
                columns_start_reg,
                rowid_reg,
                idx_col.pos_in_table,
                col_in_table,
            ),
            dst_reg: dest_reg,
            extra_amount: 0,
        });
    }
    Ok(())
}

/// Emit bytecode for evaluating CHECK constraints, each with its expression
/// bound to the first table of `referenced_tables`.
/// Assumes the resolver cache is already populated with column-to-register mappings.
#[expect(clippy::too_many_arguments)]
fn emit_check_constraint_bytecode(
    program: &mut ProgramBuilder,
    check_constraints: &[(&CheckConstraint, ast::Expr)],
    resolver: &mut Resolver,
    or_conflict: ResolveType,
    skip_row_label: BranchOffset,
    referenced_tables: &TableReferences,
    table_name: &str,
    column_mappings: &[(&str, usize)],
) -> Result<()> {
    for (check_constraint, bound_expr) in check_constraints {
        let constraint_passed_label = program.allocate_label();
        translate_check_constraint_jumps(
            program,
            referenced_tables,
            bound_expr,
            constraint_passed_label,
            resolver,
        )?;

        // SQLite reports a failed CHECK by its constraint name, or by the
        // expression's source text exactly as the user wrote it.
        let constraint_name = match (&check_constraint.name, &check_constraint.source) {
            (Some(name), _) => name.clone(),
            (None, Some(source)) => crate::util::dequote(source),
            (None, None) => format!("{}", check_constraint.expr),
        };

        match or_conflict {
            ResolveType::Ignore => {
                program.emit_insn(Insn::Goto {
                    target_pc: skip_row_label,
                });
            }
            // In SQLite, REPLACE does not apply to CHECK constraints — it aborts,
            // same as Abort/Fail/Rollback.
            ResolveType::Abort
            | ResolveType::Fail
            | ResolveType::Rollback
            | ResolveType::Replace => {
                let mut constraint_info = ConstraintInfo::check(
                    table_name,
                    check_constraint.name.clone(),
                    column_mappings.iter().map(|(_, r)| *r),
                );
                // Only an error that shows its values reads the names.
                if let Some(table) = referenced_tables.joined_tables()[0].table.btree() {
                    if resolver.catalog.dialect.constraint_errors_show_values() {
                        let row_names: Vec<&str> =
                            column_mappings.iter().map(|(name, _)| *name).collect();
                        emit_constraint_values_output(
                            program,
                            resolver,
                            &table,
                            &mut constraint_info,
                            &row_names,
                        )?;
                    }
                }
                program.emit_insn(Insn::Halt {
                    constraint_info: Some(Box::new(constraint_info)),
                    err_code: SQLITE_CONSTRAINT_CHECK,
                    description: constraint_name.into(),
                    on_error: crate::vdbe::insn::HaltAction::Error(
                        crate::error::ErrorAction::from_resolve_type(or_conflict),
                    ),
                    description_reg: None,
                });
            }
        }

        program.preassign_label_to_next_insn(constraint_passed_label);
    }
    Ok(())
}

/// Emit CHECK constraint evaluation with resolver cache setup and teardown.
/// `stored_columns` gives each column's register, holding the row's stored
/// value, after ENCODE.
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_check_constraints<'a>(
    program: &mut ProgramBuilder,
    check_constraints: &[CheckConstraint],
    resolver: &mut Resolver,
    table: &BTreeTable,
    rowid_reg: usize,
    stored_columns: impl Iterator<Item = (&'a Column, usize)>,
    connection: &Arc<Connection>,
    or_conflict: ResolveType,
    skip_row_label: BranchOffset,
    referenced_tables: &TableReferences,
) -> Result<()> {
    if connection.check_constraints_ignored() || check_constraints.is_empty() {
        return Ok(());
    }
    let target = &referenced_tables.joined_tables()[0];
    let mut bound_checks = Vec::with_capacity(check_constraints.len());
    for check in check_constraints {
        let expr = bound_to_table(check.bound_expr(), target.internal_id);
        bound_checks.push((check, expr));
    }
    with_columns_in_registers(
        program,
        resolver,
        rowid_reg,
        stored_columns,
        target,
        |program, resolver, stored_column_mappings| {
            emit_check_constraint_bytecode(
                program,
                &bound_checks,
                resolver,
                or_conflict,
                skip_row_label,
                referenced_tables,
                &table.name.key(),
                stored_column_mappings,
            )
        },
    )
}

/// Runs `emit` with the resolver reading the columns of a row of a table,
/// which `target` scans, from registers instead of a cursor: the rowid from
/// `rowid_reg`, and each column from the register `stored_columns` gives,
/// which holds its stored value, after ENCODE. `stored_columns` gives every
/// column of the table, in order. `emit` gets each column's name and stored
/// register.
pub(super) fn with_columns_in_registers<'a>(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    rowid_reg: usize,
    stored_columns: impl Iterator<Item = (&'a Column, usize)>,
    target: &JoinedTable,
    emit: impl FnOnce(&mut ProgramBuilder, &mut Resolver, &[(&'a str, usize)]) -> Result<()>,
) -> Result<()> {
    let mut stored_column_mappings = Vec::new();
    let mut column_mappings = Vec::new();
    for (idx, (column, stored_reg)) in stored_columns.enumerate() {
        turso_assert!(column.name == target.columns()[idx].name);
        stored_column_mappings.push((column.name.as_str(), stored_reg));
        column_mappings.push((idx, column.is_rowid_alias(), stored_reg));
    }
    let initial_cache_size = resolver.expr_to_reg_cache.len();
    resolver.cache_expr_reg(
        Cow::Owned(ast::Expr::RowId {
            database: None,
            table: target.internal_id,
        }),
        rowid_reg,
    );
    for (column, is_rowid_alias, register) in column_mappings {
        resolver.cache_expr_reg(
            Cow::Owned(ast::Expr::Column {
                database: None,
                table: target.internal_id,
                column,
                is_rowid_alias,
            }),
            register,
        );
    }

    resolver.enable_expr_to_reg_cache();

    let result = emit(program, resolver, &stored_column_mappings);

    // Always restore resolver state, even on error.
    resolver.expr_to_reg_cache.truncate(initial_cache_size);
    resolver.expr_to_reg_cache_enabled = false;

    result
}
