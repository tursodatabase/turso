//! The triggers that a statement fires.
//!
//! A statement asks [TriggerFactory::of] for the triggers that it fires at
//! one time, BEFORE or AFTER. The factory compiles the body of each trigger
//! with a [TriggerBodyBuilder]. The statement compiles the WHEN condition of
//! each trigger itself, and calls the body with [emit_trigger_call]. When a
//! body does not compile, the statement gets the error of the body where it
//! calls the body, as in SQLite (see [FiringBody::Failed]).

use crate::ast::{self, Expr, TriggerEvent, TriggerTime};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{ident::IdentRules, BTreeTable, Column, Trigger};
use crate::sync::Arc;
use crate::translate::emitter::RegisterColumn;
use crate::translate::expr::WalkControl;
use crate::translate::plan::ColumnMask;
use crate::translate::subprogram::emit_subprogram_call;
use crate::translate::subquery::{
    emit_non_from_clause_subquery, plan_subqueries_in_expr_without_from_clause,
};
use crate::translate::{
    emitter::Resolver,
    expr::{
        expr_type::column_custom_type_names, sanitize_string, translate_expr, walk_expr_mut,
        BindScope,
    },
    planner::ROWID_STRS,
    ProgramBuilder,
};
use crate::turso_assert;
use crate::util::{rewrite_select_expressions, single_value_of};
use crate::vdbe::insn::Insn;
use crate::vdbe::BranchOffset;
use crate::{bail_parse_error, CaptureDataChangesInfo, Connection, Dialect, Result};
use std::cell::RefCell;
use std::rc::Rc;

mod builder;
use builder::{CompiledTriggerBody, TriggerBodyBuilder};

/// A statement that fires triggers.
pub(crate) struct FiringStatement<'a> {
    pub(super) table: &'a Arc<BTreeTable>,
    /// The namespace of `table`.
    pub(super) namespace: NamespaceRef,
    pub(crate) event: FiringEvent<'a>,
    /// The conflict resolution that the statements of the bodies take, if any.
    pub(super) conflict_override: Option<ast::ResolveType>,
}

/// The change that a statement makes to the rows of its table.
pub(crate) enum FiringEvent<'a> {
    Insert,
    /// `set_columns` selects the `UPDATE OF` triggers.
    Update {
        set_columns: UpdatedColumns<'a>,
    },
    Delete,
}

impl FiringStatement<'_> {
    /// The event of the triggers that the statement fires, and the columns
    /// that it sets.
    fn trigger_event(&self) -> (TriggerEvent, Option<UpdatedColumns<'_>>) {
        match self.event {
            FiringEvent::Insert => (TriggerEvent::Insert, None),
            FiringEvent::Update { set_columns } => (TriggerEvent::Update, Some(set_columns)),
            FiringEvent::Delete => (TriggerEvent::Delete, None),
        }
    }

    /// Whether the triggers of the statement have the row `row`.
    fn has_row(&self, row: TriggerRow) -> bool {
        match self.event {
            FiringEvent::Insert => row == TriggerRow::New,
            FiringEvent::Update { set_columns: _ } => true,
            FiringEvent::Delete => row == TriggerRow::Old,
        }
    }
}

/// A row for which a statement fires triggers: the registers of its NEW and
/// OLD rows, and the place where the code continues after RAISE(IGNORE).
#[derive(Debug)]
pub(crate) struct FiringRow {
    /// The registers of the NEW row, if the statement has one: one register
    /// for each column of the table, and then one for the rowid.
    new: Option<Vec<usize>>,
    /// The registers of the OLD row, in the same order.
    old: Option<Vec<usize>>,
    /// Where the code continues when a body raises IGNORE.
    ignore_jump_target: BranchOffset,
}

impl FiringRow {
    pub(crate) fn new(
        new: Option<Vec<usize>>,
        old: Option<Vec<usize>>,
        ignore_jump_target: BranchOffset,
    ) -> Self {
        Self {
            new,
            old,
            ignore_jump_target,
        }
    }

    /// The registers of the NEW or OLD row: one per column, then the rowid.
    fn registers(&self, row: TriggerRow) -> Option<&[usize]> {
        match row {
            TriggerRow::New => self.new.as_deref(),
            TriggerRow::Old => self.old.as_deref(),
        }
    }
}

/// The NEW or OLD row of a trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriggerRow {
    New,
    Old,
}

impl TriggerRow {
    /// The row that the qualifier `new` or `old` names, in any case of its
    /// ASCII letters.
    fn from_qualifier(qualifier: &str) -> Option<Self> {
        if qualifier.eq_ignore_ascii_case("new") {
            Some(Self::New)
        } else if qualifier.eq_ignore_ascii_case("old") {
            Some(Self::Old)
        } else {
            None
        }
    }

    /// The error for a reference to this row in a trigger that does not have it.
    fn not_available_error(self) -> crate::LimboError {
        crate::LimboError::ParseError(
            match self {
                Self::New => "NEW references are only valid in INSERT and UPDATE triggers",
                Self::Old => "OLD references are only valid in UPDATE and DELETE triggers",
            }
            .to_string(),
        )
    }
}

/// Makes the firing triggers of a statement. It is the only code that
/// compiles a trigger body.
pub(super) struct TriggerFactory<'r> {
    /// Compiles the bodies.
    resolver: &'r Resolver<'r>,
}

impl<'r> TriggerFactory<'r> {
    pub(super) fn new(resolver: &'r Resolver<'r>) -> Self {
        Self { resolver }
    }

    /// The triggers of `statement` that fire at `time`, each with its
    /// compiled body, or with the error of a body that does not compile. The
    /// list ends at the first body that does not compile.
    pub(super) fn of(
        &self,
        statement: &FiringStatement<'_>,
        time: TriggerTime,
    ) -> Result<FiringTriggers> {
        let (event, set_columns) = statement.trigger_event();
        let connection = self
            .resolver
            .fork_shared
            .trigger_bodies
            .settings()
            .connection
            .clone();
        let triggers = get_triggers_including_temp(
            self.resolver,
            statement.namespace,
            event,
            time,
            set_columns,
            statement.table,
            &connection,
        );
        let mut firing = FiringTriggers::default();
        for trigger in triggers {
            let body = self
                .body_of(&trigger, statement, &connection)
                .unwrap_or_else(FiringBody::Failed);
            let failed = matches!(body, FiringBody::Failed(_));
            firing.push(FiringTrigger { trigger, body })?;
            // The statement calls the triggers in this order, and fails where
            // it calls this body. So it calls no trigger after this one, and
            // their bodies do not compile. In a tree of triggers, they would
            // otherwise compile again at each level, as many as 2^depth times.
            if failed {
                break;
            }
        }
        Ok(firing)
    }

    /// The body of `trigger`, which `statement` fires on `connection`.
    fn body_of(
        &self,
        trigger: &Arc<Trigger>,
        statement: &FiringStatement<'_>,
        connection: &Arc<Connection>,
    ) -> Result<FiringBody> {
        struct TriggerCompilationGuard {
            connection: Arc<Connection>,
        }

        impl Drop for TriggerCompilationGuard {
            fn drop(&mut self) {
                self.connection.compiling_triggers.pop();
            }
        }

        if connection.compiling_triggers.contains(trigger) {
            tracing::debug!("Trigger is already compiling: {}", trigger.name);
            return Ok(FiringBody::BeingCompiled);
        }
        let depth = self.resolver.fork_shared.trigger_bodies.nested_depth()?;
        connection.compiling_triggers.push(trigger.clone());
        let _trigger_compilation_guard = TriggerCompilationGuard {
            connection: connection.clone(),
        };
        let body = compile_body(self.resolver, trigger, statement, depth)?;
        Ok(FiringBody::Compiled(Arc::new(body)))
    }
}

/// Compiles the body of `trigger`, which `statement` fires, at the nesting
/// level `depth`.
#[turso_macros::trace_stack(detail = trigger_event_kind(&trigger.event))]
fn compile_body(
    resolver: &Resolver,
    trigger: &Arc<Trigger>,
    statement: &FiringStatement<'_>,
    depth: usize,
) -> Result<CompiledTriggerBody> {
    let settings = resolver.fork_shared.trigger_bodies.settings();
    let mut builder = TriggerBodyBuilder::new(resolver, &settings, trigger, statement, depth)?;
    compile_trigger_commands(trigger, &mut builder, resolver.catalog.dialect.as_ref())?;
    builder.build()
}

/// Writes the commands of `trigger` into `builder`, in their order. A
/// command that is the assignment marker of `dialect` assigns to NEW (see
/// [trigger_assignment]). Each other command is a statement of the body.
fn compile_trigger_commands(
    trigger: &Trigger,
    builder: &mut TriggerBodyBuilder,
    dialect: &dyn Dialect,
) -> Result<()> {
    for command in &trigger.commands {
        if let Some((column, value)) = trigger_assignment(command, dialect) {
            builder.append_new_row_assignment(&column, value.clone())?;
            continue;
        }
        let statement = trigger_cmd_to_stmt(
            command,
            builder.conflict_override(),
            builder.trigger_database(),
        );
        builder.append_statement(statement)?;
    }
    Ok(())
}

/// Converts a command of a trigger body to the statement that the body runs.
/// The statement takes `conflict_override` in place of its own conflict
/// resolution, if it is set, and an unqualified table is in `database`, the
/// attached database of the trigger. NEW and OLD stay as they are:
/// [TriggerBodyBuilder::append_statement] rewrites them.
///
/// It returns the statement in a [Box] and it is not inlined, so that the frames
/// on the recursive path of nested programs keep only the [Box] (see
/// [crate::translate::translate_inner]).
#[turso_macros::trace_stack(detail = trigger_command_kind(cmd))]
#[inline(never)]
fn trigger_cmd_to_stmt(
    cmd: &ast::TriggerCmd,
    conflict_override: Option<ast::ResolveType>,
    database: Option<&ast::Name>,
) -> Box<ast::Stmt> {
    use ast::{InsertBody, QualifiedName};

    let tbl_name = |name: &ast::Name| QualifiedName {
        namespace: database.cloned(),
        name: name.clone(),
        alias: None,
    };
    match cmd {
        ast::TriggerCmd::Insert {
            or_conflict,
            tbl_name: name,
            col_names,
            select,
            upsert,
            returning,
        } => Box::new(ast::Stmt::Insert {
            overriding_system_value: false,
            default_columns: vec![],
            with: None,
            or_conflict: conflict_override.or(*or_conflict),
            tbl_name: tbl_name(name),
            columns: col_names.clone(),
            body: InsertBody::Select(select.clone(), upsert.clone()),
            returning: returning.clone(),
        }),
        ast::TriggerCmd::Update {
            or_conflict,
            tbl_name: name,
            sets,
            from,
            where_clause,
        } => Box::new(ast::Stmt::Update(ast::Update {
            with: None,
            or_conflict: conflict_override.or(*or_conflict),
            tbl_name: tbl_name(name),
            indexed: None,
            sets: sets.clone(),
            from: from.clone(),
            where_clause: where_clause.clone(),
            returning: vec![],
        })),
        ast::TriggerCmd::Delete {
            tbl_name: name,
            where_clause,
        } => Box::new(ast::Stmt::Delete {
            tbl_name: tbl_name(name),
            where_clause: where_clause.clone(),
            returning: vec![],
            indexed: None,
            with: None,
            truncate: false,
        }),
        ast::TriggerCmd::Select(select) => Box::new(ast::Stmt::Select(select.clone())),
    }
}

/// The columns of `table` that the commands of `triggers` assign to NEW.
pub(crate) fn columns_modified_by_triggers(
    triggers: &[Arc<Trigger>],
    table: &BTreeTable,
    dialect: &dyn Dialect,
) -> Result<ColumnMask> {
    let mut columns = ColumnMask::default();
    for command in triggers.iter().flat_map(|trigger| &trigger.commands) {
        let Some((column, _)) = trigger_assignment(command, dialect) else {
            continue;
        };
        let (index, _) = assigned_column(table, &column)?;
        columns.set(index)?;
    }
    Ok(columns)
}

/// The column and the value of a trigger command that assigns to NEW: the
/// command `SELECT f('column', value)` with no other clause, where `f` is the
/// assignment function of `dialect` (see [Dialect::trigger_assign_function]).
/// None for any other command.
pub(crate) fn trigger_assignment<'a>(
    command: &'a ast::TriggerCmd,
    dialect: &dyn Dialect,
) -> Option<(ast::Name, &'a Expr)> {
    let function = dialect.trigger_assign_function()?;
    let ast::TriggerCmd::Select(select) = command else {
        return None;
    };
    let Expr::FunctionCall {
        name,
        distinctness: None,
        args,
        order_by,
        within_group,
        filter_over,
        ..
    } = single_value_of(select)?
    else {
        return None;
    };
    if !name.as_str().eq_ignore_ascii_case(function)
        || !order_by.is_empty()
        || !within_group.is_empty()
        || filter_over.filter_clause.is_some()
        || filter_over.over_clause.is_some()
    {
        return None;
    }
    let [column, value] = args.as_slice() else {
        return None;
    };
    let Expr::Literal(ast::Literal::String(column)) = column.as_ref() else {
        return None;
    };
    Some((ast::Name::exact(sanitize_string(column)), value))
}

/// The index of the column of `table` that an assignment to NEW.`column`
/// sets, in a trigger that fires on `event`, BEFORE the event if
/// `is_before`. Refuses the assignments that a trigger cannot make: in a
/// trigger that is not BEFORE INSERT or BEFORE UPDATE, and to the rowid.
pub(super) fn new_row_column(
    is_before: bool,
    event: &TriggerEvent,
    table: &BTreeTable,
    column: &ast::Name,
) -> Result<usize> {
    let has_new = matches!(
        event,
        TriggerEvent::Insert | TriggerEvent::Update | TriggerEvent::UpdateOf(_)
    );
    if !is_before || !has_new {
        bail_parse_error!(
            "only a BEFORE INSERT or UPDATE trigger can set NEW.{}",
            column.as_str()
        );
    }
    let (index, table_column) = assigned_column(table, column)?;
    if table_column.is_rowid_alias() {
        bail_parse_error!("a trigger cannot set the rowid NEW.{}", column.as_str());
    }
    Ok(index)
}

/// The index and the definition of the column of `table` that an
/// assignment to NEW sets.
pub(crate) fn assigned_column<'a>(
    table: &'a BTreeTable,
    column: &ast::Name,
) -> Result<(usize, &'a Column)> {
    let Some(found) = table.get_column(column.as_str()) else {
        bail_parse_error!("no such column: NEW.{}", column.as_str());
    };
    Ok(found)
}

/// The settings and the nesting level with which the resolver of one
/// top-level statement compiles trigger bodies. The resolver keeps them in the
/// state that its forks share (see [crate::translate::emitter::ForkShared]),
/// because they compile parts of the same statement.
#[derive(Default)]
pub(super) struct TriggerBodies(RefCell<TriggerBodiesState>);

#[derive(Default)]
struct TriggerBodiesState {
    /// What a body takes from the program of the statement. None for a
    /// resolver that does not compile a statement, which fires no trigger.
    settings: Option<Rc<BodySettings>>,
    /// The nesting level of the program whose statement the resolver
    /// compiles now: 0 for the program of the top-level statement.
    program_depth: usize,
}

/// What a trigger body takes from the program of the statement that fires
/// it, as a nested program of the statement.
struct BodySettings {
    connection: Arc<Connection>,
    ident_rules: &'static dyn IdentRules,
    capture_data_changes_info: Option<CaptureDataChangesInfo>,
    mvcc_enabled: bool,
}

impl TriggerBodies {
    /// Gives the bodies that the resolver compiles the settings of
    /// `program`, the program of the top-level statement, which runs on
    /// `connection`. Each nested program of the statement has these settings.
    pub(super) fn compile_for(&self, connection: &Arc<Connection>, program: &ProgramBuilder) {
        self.0.borrow_mut().settings = Some(Rc::new(BodySettings {
            connection: connection.clone(),
            ident_rules: program.ident_rules(),
            capture_data_changes_info: program.capture_data_changes_info().clone(),
            mvcc_enabled: program.is_mvcc_enabled(),
        }));
    }

    /// Runs `compile`, which compiles a statement of a program at the nesting
    /// level `depth`, and gives its result. While `compile` runs, a body that
    /// the statement fires is a program one level deeper. Then the level is
    /// the level before the call again, also when `compile` fails.
    ///
    /// The compilation of nested triggers recurses through this function, so
    /// it is always inlined, as `compile` is at its call, and adds no frame.
    #[inline(always)]
    pub(super) fn with_program_depth<T>(&self, depth: usize, compile: impl FnOnce() -> T) -> T {
        let callers_depth = std::mem::replace(&mut self.0.borrow_mut().program_depth, depth);
        let result = compile();
        self.0.borrow_mut().program_depth = callers_depth;
        result
    }

    fn settings(&self) -> Rc<BodySettings> {
        self.0
            .borrow()
            .settings
            .clone()
            .expect("a statement that fires a trigger has the settings of its program")
    }

    /// The nesting level of a body that the program of the statement that the
    /// resolver compiles fires. Fails past the trigger depth limit.
    fn nested_depth(&self) -> Result<usize> {
        crate::vdbe::nested_program_depth(self.program_depth())
    }

    /// The nesting level of the program whose statement the resolver
    /// compiles now.
    fn program_depth(&self) -> usize {
        self.0.borrow().program_depth
    }
}

/// The columns that an UPDATE assigns, by the names that its SET list
/// wrote. UPDATE OF triggers match these names.
#[derive(Clone, Copy)]
pub(crate) enum UpdatedColumns<'a> {
    /// The names in a list, as the DO UPDATE of an UPSERT has them.
    Names(&'a [ast::Name]),
    /// The names of these SET clauses. The planner reads them in place, so
    /// that each trigger lookup does not copy the names into a list.
    SetClauses(&'a [crate::translate::plan::UpdateSetClause]),
}

/// The triggers that a statement fires at one time, BEFORE or AFTER, in the
/// order in which they fire, each with its compiled body.
#[derive(Default)]
pub(crate) struct FiringTriggers {
    triggers: Vec<FiringTrigger>,
    /// The columns of NEW that the triggers can assign.
    assigned_new_columns: ColumnMask,
}

impl FiringTriggers {
    /// The columns of NEW that these triggers can assign. The statement takes
    /// them as changed, like the columns of its SET clause.
    pub(super) fn assigned_new_columns(&self) -> &ColumnMask {
        &self.assigned_new_columns
    }

    /// The triggers, in the order in which they fire.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &FiringTrigger> {
        self.triggers.iter()
    }

    /// Whether the statement fires no trigger at this time.
    pub(crate) fn is_empty(&self) -> bool {
        self.triggers.is_empty()
    }

    fn push(&mut self, trigger: FiringTrigger) -> Result<()> {
        // Only a compiled body assigns columns. The statement does not call a
        // body that is being compiled, and it fails where it calls a body
        // that does not compile.
        if let FiringBody::Compiled(body) = &trigger.body {
            self.assigned_new_columns
                .union_with(body.assigned_new_columns())?;
        }
        self.triggers.push(trigger);
        Ok(())
    }
}

/// A trigger that a statement fires, with its compiled body. Only
/// [TriggerFactory] makes one.
#[derive(Clone)]
pub(crate) struct FiringTrigger {
    trigger: Arc<Trigger>,
    body: FiringBody,
}

impl FiringTrigger {
    /// The WHEN condition, which the firing statement compiles itself.
    fn when(&self) -> Option<&ast::Expr> {
        self.trigger.when_clause.as_ref()
    }
}

/// The body of a trigger that a statement fires.
#[derive(Clone)]
enum FiringBody {
    Compiled(Arc<CompiledTriggerBody>),
    /// The body of a trigger that a statement of the body fires, directly or
    /// through other triggers, while the body is compiled. As in SQLite
    /// without PRAGMA recursive_triggers, a trigger does not fire while it
    /// runs, so the statement does not call this body.
    BeingCompiled,
    /// The error of a body that does not compile, also of a body past the
    /// trigger depth limit. SQLite compiles a body at the place where the
    /// statement calls it (codeRowTrigger in trigger.c). Thus an error that
    /// the statement finds before this place comes before the error of the
    /// body, and the statement gets the error of the body when it emits the
    /// call (see [emit_trigger_call]).
    Failed(crate::LimboError),
}

/// Check if there are any triggers for a given event (regardless of time).
/// This is used during plan preparation to determine if materialization is needed.
fn has_relevant_triggers_type_only(
    schema: &crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    updated_column_names: Option<UpdatedColumns<'_>>,
    table: &BTreeTable,
) -> bool {
    let mut triggers = schema.get_triggers_for_table(namespace, table.name.as_str());
    triggers.any(|trigger| {
        trigger_fires_on_event(table.name.rules(), trigger, &event, updated_column_names)
    })
}

/// Check if there are any triggers for a given event (regardless of time).
/// This is used during plan preparation to determine if materialization is needed.
fn get_relevant_triggers_type_and_time<'a>(
    schema: &'a crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<UpdatedColumns<'a>>,
    table: &'a BTreeTable,
) -> impl Iterator<Item = Arc<Trigger>> + 'a + Clone {
    let triggers = schema.get_triggers_for_table(namespace, table.name.as_str());
    let rules = table.name.rules();

    // Filter triggers by event
    triggers
        .filter(move |trigger| {
            trigger_fires_on_event(rules, trigger, &event, updated_column_names)
                && trigger.time == time
        })
        .cloned()
}

/// Like SQLite, compares the names as written, so `SET rowid = ...` fires
/// `UPDATE OF rowid` but not `UPDATE OF oid` or `UPDATE OF <INTEGER PRIMARY KEY column>`.
/// Unrecognized column names in UPDATE OF therefore never match.
fn any_trigger_column_updated(
    rules: &dyn crate::schema::ident::IdentRules,
    trigger_cols: &[ast::Name],
    updated_cols: UpdatedColumns<'_>,
) -> bool {
    trigger_cols.iter().any(|trigger_col| {
        updated_cols.any(|set_col| {
            crate::schema::ident::same(rules, set_col.as_str(), trigger_col.as_str())
        })
    })
}

impl UpdatedColumns<'_> {
    /// Whether `f` is true for one of the names.
    fn any(self, f: impl FnMut(&ast::Name) -> bool) -> bool {
        match self {
            Self::Names(names) => names.iter().any(f),
            Self::SetClauses(set_clauses) => set_clauses
                .iter()
                .flat_map(|set_clause| set_clause.column_names.iter())
                .any(f),
        }
    }
}

/// Like [`get_relevant_triggers_type_and_time`], but also searches the temp
/// schema when the table is not in the temp database. Temp triggers on a
/// non-temp table are stored in the temp schema, so both schemas must be
/// consulted for DML on any table. Returns a combined, de-duplicated list.
pub(super) fn get_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<UpdatedColumns<'_>>,
    table: &BTreeTable,
    connection: &crate::Connection,
) -> Vec<Arc<Trigger>> {
    let database_id = namespace.database_id;
    // Non-TEMP triggers are dropped entirely when triggers are off, same as
    // SQLite's SQLITE_DBCONFIG_ENABLE_TRIGGER=0 (trigger.c, triggersReallyExist).
    // Triggers that live in the TEMP schema (database_id == TEMP_DB_ID) always
    // fire; they are collected below, separately from this table's own schema.
    let mut triggers: Vec<Arc<Trigger>> =
        if database_id != crate::TEMP_DB_ID && !connection.triggers_enabled() {
            Vec::new()
        } else {
            resolver.with_schema(database_id, |s| {
                get_relevant_triggers_type_and_time(
                    s,
                    namespace.id,
                    event.clone(),
                    time,
                    updated_column_names,
                    table,
                )
                .filter(|trigger| {
                    // In the temp schema, triggers may target a different database.
                    // Only include triggers whose target matches this database.
                    match trigger.target_database_id {
                        Some(target_db) => target_db == database_id,
                        None => true, // unqualified → targets this schema's own table
                    }
                })
                .collect()
            })
        };
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        let temp_triggers: Vec<Arc<Trigger>> = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            get_relevant_triggers_type_and_time(
                s,
                NamespaceId::ROOT,
                event,
                time,
                updated_column_names,
                table,
            )
            .filter(|trigger| match trigger.target_database_id {
                // Explicit qualifier: include if it matches this database.
                Some(target_db) => target_db == database_id,
                // Unqualified: the trigger targets the temp schema's table if one
                // exists, otherwise it targets main/attached. Include it only when
                // no temp table with that name shadows it.
                None => s
                    .get_table(NamespaceId::ROOT, &trigger.table_name)
                    .is_none(),
            })
            .collect()
        });
        // TEMP triggers fire before the table's own triggers, and among
        // themselves in creation order. SQLite builds its trigger list by
        // walking the temp schema's trigger hash — which iterates newest
        // first — and prepending each hit onto the table's own list
        // (sqlite3TriggerList in trigger.c), so the temp group nets out
        // oldest-first at the front. Mirror that exactly: push each temp
        // trigger onto the front in the same newest-first walk. The order is
        // observable whenever one trigger's changes feed another.
        let mut list: std::collections::VecDeque<Arc<Trigger>> = triggers.into();
        for trigger in temp_triggers {
            list.push_front(trigger);
        }
        triggers = list.into();
    }
    if resolver.catalog.dialect.fires_triggers_in_name_order() {
        triggers.sort_by(|a, b| a.name.cmp(&b.name));
    }
    triggers
}

/// Like [`has_relevant_triggers_type_only`], but also checks the temp schema.
/// Gated on `connection.triggers_enabled()` the same way as
/// [`get_triggers_including_temp`], so the two agree on whether a table has
/// triggers that will actually fire.
pub(super) fn has_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    updated_column_names: Option<UpdatedColumns<'_>>,
    table: &BTreeTable,
    connection: &crate::Connection,
) -> bool {
    let database_id = namespace.database_id;
    let found = if database_id != crate::TEMP_DB_ID && !connection.triggers_enabled() {
        false
    } else {
        resolver.with_schema(database_id, |s| {
            has_relevant_triggers_type_only(
                s,
                namespace.id,
                event.clone(),
                updated_column_names,
                table,
            )
        })
    };
    if found {
        return true;
    }
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        // Check temp schema for triggers that target this database.
        let has_temp = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            s.get_triggers_for_table(NamespaceId::ROOT, table.name.as_str())
                .filter(|trigger| {
                    trigger_fires_on_event(
                        table.name.rules(),
                        trigger,
                        &event,
                        updated_column_names,
                    )
                })
                .any(|trigger| match trigger.target_database_id {
                    Some(target_db) => target_db == database_id,
                    None => s
                        .get_table(NamespaceId::ROOT, &trigger.table_name)
                        .is_none(),
                })
        });
        if has_temp {
            return true;
        }
    }
    false
}

/// Returns true when `trigger` fires for a statement of kind `event` that
/// assigns the columns `updated_column_names`.
fn trigger_fires_on_event(
    rules: &dyn crate::schema::ident::IdentRules,
    trigger: &Trigger,
    event: &TriggerEvent,
    updated_column_names: Option<UpdatedColumns<'_>>,
) -> bool {
    match (&trigger.event, event) {
        (TriggerEvent::Delete, TriggerEvent::Delete) => true,
        (TriggerEvent::Insert, TriggerEvent::Insert) => true,
        (TriggerEvent::Update, TriggerEvent::Update) => true,
        (TriggerEvent::UpdateOf(trigger_cols), TriggerEvent::Update) => {
            // For UPDATE OF, we need to check if any of the specified columns
            // are in the UPDATE SET clause
            let updated_cols =
                updated_column_names.expect("UPDATE should contain some updated columns");
            any_trigger_column_updated(rules, trigger_cols, updated_cols)
        }
        _ => false,
    }
}

/// Fires each of `triggers`, which `statement` fires for `row`.
pub(super) fn fire_triggers(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    statement: &FiringStatement<'_>,
    triggers: &FiringTriggers,
    row: &FiringRow,
) -> Result<()> {
    for trigger in triggers.iter() {
        fire_trigger(program, resolver, statement, trigger, row)?;
    }
    Ok(())
}

/// Fires `trigger`, which `statement` fires for `row`: the code computes the
/// WHEN condition of the trigger, and calls the body when the condition is
/// true.
#[turso_macros::trace_stack(detail = trigger_event_kind(&trigger.trigger.event))]
fn fire_trigger(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    statement: &FiringStatement<'_>,
    trigger: &FiringTrigger,
    row: &FiringRow,
) -> Result<()> {
    let saved_register_columns = std::mem::take(&mut resolver.register_columns);
    populate_trigger_register_columns(resolver, statement.table, row);
    let result = (|| -> Result<()> {
        // A trigger body is inlined and re-executed once per affected row. Any
        // run-once block inside it (an uncorrelated subquery, a hash or
        // ephemeral-index build) is guarded by Insn::Once, whose "already ran"
        // state otherwise persists across firings and would reuse a value
        // cached during an earlier firing. Clear that state at the start of
        // each firing so every firing re-evaluates from the current table
        // state, the same fresh start SQLite gets from a per-invocation trigger
        // sub-program.
        let firing_end = program.allocate_label();
        program.emit_insn(Insn::ResetOnce {
            region_end: firing_end,
        });

        // Evaluate WHEN clause if present. The code jumps over the trigger
        // commands when it is false or NULL.
        let skip_label = match trigger.when() {
            Some(when_clause) => Some(emit_trigger_when_clause(
                program,
                resolver,
                statement.table,
                row,
                when_clause,
            )?),
            None => None,
        };

        emit_trigger_call(program, resolver, trigger, row)?;

        if let Some(skip_label) = skip_label {
            program.preassign_label_to_next_insn(skip_label);
        }

        // Marks the end of this firing's instruction range for ResetOnce above.
        program.preassign_label_to_next_insn(firing_end);
        Ok(())
    })();
    resolver.register_columns = saved_register_columns;
    result
}

/// Emits the call that fires `trigger` for `row`. This is the only way to
/// fire a trigger. [emit_subprogram_call] adds the needs of the body to
/// `program`. Fails with the error of the body when the body does not
/// compile.
///
/// This function is not inlined, so that its values are not in the stack
/// frame of the code on the recursive path of nested programs (see
/// [crate::translate::translate_inner]).
#[inline(never)]
fn emit_trigger_call(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    trigger: &FiringTrigger,
    row: &FiringRow,
) -> Result<()> {
    // The factory compiles a body without the program, so the resolver keeps
    // a copy of the depth of the program.
    turso_assert!(
        resolver.fork_shared.trigger_bodies.program_depth() == program.subprogram_depth(),
        "the resolver keeps the depth of the program that it compiles"
    );
    let body = match &trigger.body {
        FiringBody::Compiled(body) => body,
        // A statement of the body of the trigger makes this call, so the
        // trigger runs when the call runs (see FiringBody::BeingCompiled).
        FiringBody::BeingCompiled => return Ok(()),
        FiringBody::Failed(error) => return Err(error.clone()),
    };
    // Each parameter reads the register of its column in the row.
    let param_registers = body
        .reads()
        .iter()
        .map(|column| {
            row.registers(column.row)
                .expect("a trigger body reads only a row that the statement has")[column.slot]
        })
        .collect();
    emit_subprogram_call(
        program,
        resolver,
        body.subprogram(),
        param_registers,
        row.ignore_jump_target,
    )
}

/// Emits the WHEN clause of a trigger for [fire_trigger], and a jump to the
/// returned label when the clause is false or NULL. The caller assigns the
/// label after the trigger commands.
///
/// This function is not inlined, so that the values of the WHEN clause are not
/// in the stack frame of [fire_trigger], which is on the recursive path of nested
/// programs (see [crate::translate::translate_inner]).
#[inline(never)]
fn emit_trigger_when_clause(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    table: &BTreeTable,
    rows: &FiringRow,
    when_clause: &ast::Expr,
) -> Result<BranchOffset> {
    crate::stack::trace_stack!("when_clause");
    let mut when_expr = when_clause.clone();
    // Rewrite NEW/OLD references in WHEN clause to use registers
    // NEW and OLD registers hold decoded values, so they say which
    // custom type they hold.
    let column_types =
        column_custom_type_names(table.columns(), table.is_strict, resolver.schema());
    rewrite_trigger_expr_for_when_clause(&mut when_expr, table, rows, &column_types)?;

    // Plan and emit any subqueries in the WHEN clause (e.g. IN (SELECT ...), EXISTS, scalar subqueries).
    // This transforms InSelect/Exists/Subquery nodes into SubqueryResult nodes that translate_expr can handle.
    let mut subqueries = Vec::new();
    // The statement that fires the trigger runs on the connection of the
    // bodies, which the factory also reads (see TriggerFactory::of).
    let connection = resolver
        .fork_shared
        .trigger_bodies
        .settings()
        .connection
        .clone();
    plan_subqueries_in_expr_without_from_clause(
        program,
        &mut subqueries,
        &mut when_expr,
        &BindScope::default(),
        resolver,
        &connection,
    )?;
    // Emit the planned subqueries so their results are available when we evaluate the WHEN expression.
    // Always treat these as correlated (no `Once` caching) because the WHEN clause is evaluated
    // per-row, and trigger bodies may modify the tables referenced by the subquery between evaluations.
    for subquery in &mut subqueries {
        let plan = subquery.consume_plan(crate::translate::plan::EvalAt::BeforeLoop);
        emit_non_from_clause_subquery(
            program,
            resolver,
            *plan,
            &subquery.query_type,
            true, // always re-evaluate: trigger WHEN is checked per-row
        )?;
    }

    let when_reg = program.alloc_register();
    translate_expr(program, None, &when_expr, when_reg, resolver)?;

    let skip_label = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg: when_reg,
        jump_if_null: true,
        target_pc: skip_label,
    });
    Ok(skip_label)
}

fn trigger_event_kind(event: &TriggerEvent) -> &'static str {
    match event {
        TriggerEvent::Delete => "delete",
        TriggerEvent::Insert => "insert",
        TriggerEvent::Update => "update",
        TriggerEvent::UpdateOf(_) => "update_of",
    }
}

fn trigger_command_kind(command: &ast::TriggerCmd) -> &'static str {
    match command {
        ast::TriggerCmd::Insert { .. } => "insert",
        ast::TriggerCmd::Update { .. } => "update",
        ast::TriggerCmd::Delete { .. } => "delete",
        ast::TriggerCmd::Select(_) => "select",
    }
}

fn populate_trigger_register_columns(
    resolver: &mut Resolver,
    table: &BTreeTable,
    rows: &FiringRow,
) {
    populate_trigger_row_register_columns(resolver, table, rows.registers(TriggerRow::New));
    populate_trigger_row_register_columns(resolver, table, rows.registers(TriggerRow::Old));
}

/// NEW/OLD registers hold one register per table column followed by the rowid.
fn populate_trigger_row_register_columns(
    resolver: &mut Resolver,
    table: &BTreeTable,
    row_registers: Option<&[usize]>,
) {
    let Some(registers) = row_registers else {
        return;
    };
    let columns = table.columns();
    turso_assert!(
        registers.len() == columns.len() + 1,
        "a trigger row has one register per column and one for the rowid"
    );
    resolver.register_columns.reserve(registers.len());
    for (column, &register) in columns.iter().zip(registers) {
        let register_column =
            RegisterColumn::trigger_row_column(column, table.is_strict, resolver.schema());
        resolver.register_columns.insert(register, register_column);
    }
    let rowid_register = *registers
        .last()
        .expect("a trigger row has a rowid register");
    resolver
        .register_columns
        .insert(rowid_register, RegisterColumn::rowid());
}

/// Rewrite NEW/OLD references in WHEN clause expressions (uses Register expressions, not parameters)
#[turso_macros::trace_stack]
fn rewrite_trigger_expr_for_when_clause(
    expr: &mut ast::Expr,
    table: &BTreeTable,
    rows: &FiringRow,
    column_types: &[Option<Box<ast::Type>>],
) -> Result<()> {
    walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        rewrite_trigger_expr_single_for_when_clause(e, table, rows, column_types, false)?;
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Rewrite NEW/OLD references in all expressions within a SELECT statement for trigger WHEN clauses.
fn rewrite_expressions_in_select_for_when_clause(
    select: &mut ast::Select,
    table: &BTreeTable,
    rows: &FiringRow,
    column_types: &[Option<Box<ast::Type>>],
) -> Result<()> {
    rewrite_select_expressions(select, &mut |e: &mut ast::Expr| {
        rewrite_trigger_expr_single_for_when_clause(e, table, rows, column_types, true)
    })
}

fn rewrite_trigger_expr_single_for_when_clause(
    expr: &mut ast::Expr,
    table: &BTreeTable,
    rows: &FiringRow,
    column_types: &[Option<Box<ast::Type>>],
    allow_non_trigger_qualified: bool,
) -> Result<()> {
    let decoded_column = |register: usize, column: usize| Expr::Register {
        register,
        custom_type: column_types[column].clone(),
    };
    match expr {
        // Bare column references are not valid in trigger WHEN clauses.
        // Per SQLite docs, columns must be qualified with NEW or OLD.
        Expr::Id(name) if !allow_non_trigger_qualified => {
            let name = name.as_str();
            if table.get_column(name).is_some()
                || ROWID_STRS
                    .iter()
                    .any(|s| crate::schema::ident::same(table.name.rules(), s, name))
            {
                crate::bail_parse_error!("no such column: {}", name);
            }
            return Ok(());
        }
        Expr::Exists(select) | Expr::Subquery(select) => {
            rewrite_expressions_in_select_for_when_clause(select, table, rows, column_types)?;
            return Ok(());
        }
        Expr::InSelect {
            rhs,
            lhs: _lhs,
            not: _not,
        } => {
            rewrite_expressions_in_select_for_when_clause(rhs, table, rows, column_types)?;
            return Ok(());
        }
        Expr::Qualified(ns, col) | Expr::DoublyQualified(_, ns, col) => {
            let reference =
                resolve_row_reference(table, ns, col, |row| rows.registers(row).is_some())?;
            if let Some((row, column)) = reference {
                let registers = rows
                    .registers(row)
                    .expect("resolve_row_reference refuses a row that the trigger does not have");
                let rowid_register = *registers
                    .last()
                    .expect("a trigger row has a rowid register");
                *expr = match column {
                    // NEW of a rowid alias column reads the rowid register.
                    Some((_, col_def)) if row == TriggerRow::New && col_def.is_rowid_alias() => {
                        Expr::register(rowid_register)
                    }
                    Some((idx, _)) => decoded_column(registers[idx], idx),
                    None => Expr::register(rowid_register),
                };
                return Ok(());
            }
            if !allow_non_trigger_qualified {
                bail_parse_error!("no such column: {}.{}", ns.as_str(), col.as_str());
            }
        }
        _ => {}
    }

    Ok(())
}

/// Resolves the reference `ns.col` in a trigger on `table`, for the body and
/// the WHEN clause of the trigger. None if `ns` is not NEW or OLD: then the
/// reference names a table of the statement. Otherwise the row, and the
/// index and the definition of the column that `col` names, or None in place
/// of the column for a name of the rowid that is not a column of the table.
/// Fails if `has_row` says that the trigger does not have the row, or if
/// `col` names neither. The lookups compare the names by the rules of the
/// dialect, and an error names them as the statement writes them, as in
/// SQLite.
fn resolve_row_reference<'a>(
    table: &'a BTreeTable,
    ns: &ast::Name,
    col: &ast::Name,
    has_row: impl FnOnce(TriggerRow) -> bool,
) -> Result<Option<RowReference<'a>>> {
    let (ns, col) = (ns.as_str(), col.as_str());
    let Some(row) = TriggerRow::from_qualifier(ns) else {
        return Ok(None);
    };
    if !has_row(row) {
        return Err(row.not_available_error());
    }
    if let Some(column) = table.get_column(col) {
        return Ok(Some((row, Some(column))));
    }
    if ROWID_STRS
        .iter()
        .any(|s| crate::schema::ident::same(table.name.rules(), s, col))
    {
        return Ok(Some((row, None)));
    }
    bail_parse_error!("no such column: {ns}.{col}");
}

/// A reference to NEW or OLD, as [resolve_row_reference] resolves it: the
/// row, and the index and the definition of the column that the reference
/// names, or None in place of the column for a name of the rowid.
type RowReference<'a> = (TriggerRow, Option<(usize, &'a Column)>);
