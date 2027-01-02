//! The triggers that a statement fires.
//!
//! A statement asks [TriggerFactory::of] for the triggers that it fires at
//! one time, BEFORE or AFTER. The factory compiles the body of each trigger
//! the first time that the statement needs it, with a [TriggerBodyBuilder],
//! and gives back the same body after that. The dialect of the database
//! writes the commands of the trigger with the builder (see
//! [crate::Dialect::compile_trigger_body]). The statement compiles the WHEN
//! condition of each trigger itself, and calls the body with
//! [emit_trigger_call]. When a body does not compile, the statement gets the
//! error of the body where it calls the body, as in SQLite (see
//! [FiringBody::Failed]).

use crate::ast::{self, Expr, TriggerEvent, TriggerTime};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{ident::IdentRules, BTreeTable, Column, Trigger};
use crate::security::roles::RoleId;
use crate::sync::{Arc, OnceLock, Weak};
use crate::translate::emitter::RegisterColumn;
use crate::translate::expr::WalkControl;
use crate::translate::plan::ColumnMask;
use crate::translate::subprogram::emit_subprogram_call;
use crate::translate::subquery::{
    emit_non_from_clause_subquery, plan_subqueries_in_expr_without_from_clause,
};
use crate::translate::{
    emitter::Resolver,
    expr::{translate_jump_if_not_true, walk_expr_mut, BindScope, ConditionKind},
    planner::ROWID_STRS,
    ProgramBuilder,
};
use crate::turso_assert;
use crate::util::rewrite_select_expressions;
use crate::vdbe::insn::{Insn, Subprogram};
use crate::vdbe::{BranchOffset, PreparedProgram};
use crate::{bail_error, CaptureDataChangesInfo, Connection, Result};
use std::cell::RefCell;
use std::collections::BTreeSet;

mod builder;
use builder::CompiledTriggerBody;
pub use builder::TriggerBodyBuilder;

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

    /// Whether a trigger on `event` has this row: an INSERT trigger has NEW,
    /// a DELETE trigger has OLD, and an UPDATE trigger has both.
    fn exists_for(self, event: &TriggerEvent) -> bool {
        match event {
            TriggerEvent::Insert => self == Self::New,
            TriggerEvent::Update | TriggerEvent::UpdateOf(_) => true,
            TriggerEvent::Delete => self == Self::Old,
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
/// compiles a trigger body. It compiles each body the first time that the
/// top-level statement needs it, and gives back the same body after that.
/// The bodies are keyed by the trigger, the database that the trigger came
/// from, the conflict override, the namespace of the table and the role that
/// the resolver compiles for.
pub(super) struct TriggerFactory<'r> {
    /// Keeps the bodies, and compiles them.
    resolver: &'r Resolver<'r>,
}

impl<'r> TriggerFactory<'r> {
    pub(super) fn new(resolver: &'r Resolver<'r>) -> Self {
        Self { resolver }
    }

    /// The triggers of `statement` that fire at `time`, each with its
    /// compiled body, or with the error of a body that does not compile. The
    /// list ends at the first body that does not compile. A body that a
    /// statement of the body fires while it is compiled gets a call that does
    /// not run (see [FiringBody::BeingCompiled]).
    pub(super) fn of(
        &self,
        statement: &FiringStatement<'_>,
        time: TriggerTime,
    ) -> Result<FiringTriggers> {
        let (event, set_columns) = statement.trigger_event();
        let connection = self.resolver.fork_shared.trigger_bodies.connection();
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
        for (database_id, trigger) in triggers {
            let body = self
                .body_of(&trigger, database_id, statement)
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

    /// The body of `trigger`, which came from the schema of the database
    /// `database_id`, and which `statement` fires. Compiles the body if the
    /// statement has no body for it yet.
    fn body_of(
        &self,
        trigger: &Arc<Trigger>,
        database_id: usize,
        statement: &FiringStatement<'_>,
    ) -> Result<FiringBody> {
        let bodies = &self.resolver.fork_shared.trigger_bodies;
        let key = BodyKey {
            trigger: trigger.clone(),
            database_id,
            conflict_override: statement.conflict_override,
            namespace: statement.namespace,
            role: self.resolver.row_security_role,
        };
        if let Some(body) = bodies.find(&key) {
            return Ok(body);
        }
        // The statement does not keep a body past the trigger depth limit,
        // so that a call at a lower level can compile the body.
        let depth = bodies.nested_depth()?;
        bodies.start(key.clone());
        let compiled = compile_body(self.resolver, &key, statement.table, depth);
        Ok(bodies.finish(compiled))
    }
}

/// Compiles the body of `key`, the trigger on `table` that a statement fires,
/// at the nesting level `depth`. The dialect writes the commands of the
/// trigger into it. The statement uses the body again for each call with the
/// same key, so the body depends only on the key and on the table of the
/// trigger.
#[turso_macros::trace_stack(detail = trigger_event_kind(&key.trigger.event))]
fn compile_body(
    resolver: &Resolver,
    key: &BodyKey,
    table: &Arc<BTreeTable>,
    depth: usize,
) -> Result<CompiledTriggerBody> {
    let settings = resolver.fork_shared.trigger_bodies.settings();
    let mut builder = TriggerBodyBuilder::new(resolver, &settings, key, table, depth)?;
    resolver.with_schema(key.database_id, |schema| {
        resolver
            .catalog
            .dialect
            .compile_trigger_body(schema, &key.trigger, &mut builder)
    })?;
    builder.build()
}

/// The index and the definition of the column of `table` that an
/// assignment to NEW sets.
fn assigned_column<'a>(table: &'a BTreeTable, column: &ast::Name) -> Result<(usize, &'a Column)> {
    let Some(found) = table.get_column(column.as_str()) else {
        bail_error!(UndefinedColumn, "no such column: NEW.{}", column.as_str());
    };
    Ok(found)
}

/// The trigger bodies that one top-level statement compiles, with the
/// settings and the nesting level with which its resolver compiles them. The
/// resolver keeps them in the state that its forks share (see
/// [crate::translate::emitter::ForkShared]), because they compile parts of
/// the same statement.
#[derive(Default)]
pub(super) struct TriggerBodies(RefCell<TriggerBodiesState>);

#[derive(Default)]
struct TriggerBodiesState {
    /// What a body takes from the program of the statement. None for a
    /// resolver that does not compile a statement, which fires no trigger.
    /// The settings are inline, so that a statement that fires no trigger,
    /// as most statements, makes no allocation for them.
    settings: Option<BodySettings>,
    /// The nesting level of the program whose statement the resolver
    /// compiles now: 0 for the program of the top-level statement.
    program_depth: usize,
    /// The compiled bodies that the statement can use again, in the order of
    /// their compilation.
    compiled: Vec<CompiledBody>,
    /// The bodies that are being compiled, the innermost last.
    being_compiled: Vec<BodyBeingCompiled>,
    /// The number of foreign key actions that the statement compiles now,
    /// one inside the other.
    fk_actions: usize,
}

/// What a trigger body takes from the program of the statement that fires
/// it, as a nested program of the statement.
#[derive(Clone)]
struct BodySettings {
    connection: Arc<Connection>,
    ident_rules: &'static dyn IdentRules,
    capture_data_changes_info: Option<CaptureDataChangesInfo>,
    mvcc_enabled: bool,
}

/// What a body depends on: the trigger, the database that the trigger came
/// from, the conflict resolution that its statements take, the namespace of
/// the table of the trigger, and the role that the resolver compiles for.
#[derive(Clone)]
struct BodyKey {
    trigger: Arc<Trigger>,
    /// The database whose schema has the trigger: the database of the table,
    /// or temp. The dialect compiles the body with this schema.
    database_id: usize,
    conflict_override: Option<ast::ResolveType>,
    namespace: NamespaceRef,
    /// The role whose privileges and row-level security the statements of
    /// the body take. A foreign key action compiles as the superuser
    /// ([Resolver::as_superuser]), so a trigger that the action fires reads
    /// all rows. The same trigger that the statement fires reads only the
    /// rows of the role of the statement.
    role: RoleId,
}

impl BodyKey {
    fn is(&self, other: &BodyKey) -> bool {
        // The pattern names each field, so that a new field of the key does
        // not compile before this comparison uses it.
        let BodyKey {
            trigger,
            database_id,
            conflict_override,
            namespace,
            role,
        } = self;
        Arc::ptr_eq(trigger, &other.trigger)
            && *database_id == other.database_id
            && *conflict_override == other.conflict_override
            && *namespace == other.namespace
            && *role == other.role
    }
}

struct CompiledBody {
    key: BodyKey,
    /// The body, or the error of a body that does not compile.
    body: Result<Arc<CompiledTriggerBody>>,
    /// The bodies that are being compiled whose call this body holds before
    /// their program exists (see FiringBody::BeingCompiled), directly or
    /// through the bodies that it calls, as their indexes in
    /// `being_compiled`. The statement uses this body only while all of them
    /// are being compiled.
    pending_calls: BTreeSet<usize>,
    /// The number of foreign key actions that the statement compiled when it
    /// compiled this body. The statement uses this body only while these
    /// actions are being compiled (see [TriggerBodies::end_fk_action]).
    fk_actions: usize,
}

struct BodyBeingCompiled {
    key: BodyKey,
    /// The program of the body, once it is compiled. A call of the body that
    /// is compiled before the body ends finds the program here.
    program: Arc<OnceLock<Weak<PreparedProgram>>>,
    /// The other bodies that are being compiled whose call this body holds
    /// before their program exists, as for [CompiledBody::pending_calls].
    pending_calls: BTreeSet<usize>,
}

impl TriggerBodies {
    /// Gives the bodies that the resolver compiles the settings of
    /// `program`, the program of the top-level statement, which runs on
    /// `connection`. Each nested program of the statement has these settings.
    pub(super) fn compile_for(&self, connection: &Arc<Connection>, program: &ProgramBuilder) {
        self.0.borrow_mut().settings = Some(BodySettings {
            connection: connection.clone(),
            ident_rules: program.ident_rules(),
            capture_data_changes_info: program.capture_data_changes_info().clone(),
            mvcc_enabled: program.is_mvcc_enabled(),
        });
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

    /// A copy of the settings, for the compilation of a body.
    fn settings(&self) -> BodySettings {
        self.0
            .borrow()
            .settings
            .clone()
            .expect("a statement that fires a trigger has the settings of its program")
    }

    /// The connection of the settings, on which the statement runs.
    fn connection(&self) -> Arc<Connection> {
        self.0
            .borrow()
            .settings
            .as_ref()
            .expect("a statement that fires a trigger has the settings of its program")
            .connection
            .clone()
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

    /// The body of `key`, if the statement compiled it, or the body of its
    /// trigger, if the statement compiles this body now. For a body that does
    /// not compile, the error of the body.
    fn find(&self, key: &BodyKey) -> Option<FiringBody> {
        let mut state = self.0.borrow_mut();
        let TriggerBodiesState {
            compiled,
            being_compiled,
            ..
        } = &mut *state;
        // A call of a trigger in the body of the same trigger does not run
        // (see FiringBody::BeingCompiled), whatever its conflict resolution,
        // namespace and role are. So the call uses the body that is being
        // compiled, also for another key, and the statement does not compile
        // the trigger again one level deeper. SQLite compiles the body again
        // for each conflict resolution (getRowTrigger in trigger.c), but it
        // keeps all bodies until the statement ends. This statement drops the
        // bodies that a foreign key action compiles when the action ends. So
        // for a chain of triggers that each fire an action that fires the
        // first trigger again, it would compile the chain again in each
        // action.
        if let Some(index) = being_compiled
            .iter()
            .position(|being_compiled| Arc::ptr_eq(&being_compiled.key.trigger, &key.trigger))
        {
            let body = FiringBody::BeingCompiled(being_compiled[index].program.clone());
            hold_pending_calls(being_compiled, [index]);
            return Some(body);
        }
        let compiled = compiled.iter().find(|compiled| compiled.key.is(key))?;
        hold_pending_calls(being_compiled, compiled.pending_calls.iter().copied());
        Some(compiled.firing_body())
    }

    /// Records that the compilation of the body of `key` starts.
    fn start(&self, key: BodyKey) {
        let mut state = self.0.borrow_mut();
        state.being_compiled.push(BodyBeingCompiled {
            key,
            program: Arc::new(OnceLock::new()),
            pending_calls: BTreeSet::new(),
        });
    }

    /// Ends the compilation of the innermost body that is being compiled,
    /// which gave `compiled`, and keeps the body for the next calls. As in
    /// SQLite (getRowTrigger in trigger.c), the statement also keeps the
    /// error of a body that does not compile, and does not compile the body
    /// again.
    fn finish(&self, compiled: Result<CompiledTriggerBody>) -> FiringBody {
        let mut state = self.0.borrow_mut();
        let being_compiled = state
            .being_compiled
            .pop()
            .expect("the compilation of a body ends after it starts");
        let body = compiled.map(Arc::new);
        if let Ok(body) = &body {
            being_compiled
                .program
                .set(Arc::downgrade(body.subprogram().program()))
                .expect("the program of a body is set when its compilation ends");
        }
        // A body that the statement compiled while it compiled this body can
        // hold a call of this body that does not run (see
        // FiringBody::BeingCompiled). Such a call reads no column of NEW and
        // OLD, and starts no transaction, because the facts of this body were
        // not known. The call is correct only inside this trigger, where
        // op_program skips it. In another place it could run, so the
        // statement does not keep the bodies that hold such a call, directly
        // or through the bodies that they call, and compiles them again when
        // it needs them. It keeps the other bodies, so that triggers that
        // fire themselves do not compile the bodies below them again at each
        // level. When this body does not compile, such a call also has no
        // program. A later change can let the statement keep every body: a
        // body can read NEW and OLD from its caller at run time, as SQLite
        // does with OP_Param, and find its transactions at run time.
        let index = state.being_compiled.len();
        state
            .compiled
            .retain(|compiled| !compiled.pending_calls.contains(&index));
        // A body that does not compile has no program, so it calls no body.
        let pending_calls = if body.is_ok() {
            being_compiled.pending_calls
        } else {
            BTreeSet::new()
        };
        // The body that fired this body calls it, so it also holds the calls
        // of this body.
        hold_pending_calls(&mut state.being_compiled, pending_calls.iter().copied());
        let compiled = CompiledBody {
            key: being_compiled.key,
            body,
            pending_calls,
            fk_actions: state.fk_actions,
        };
        let body = compiled.firing_body();
        state.compiled.push(compiled);
        body
    }

    /// Records that the statement starts to compile a foreign key action.
    pub(super) fn start_fk_action(&self) {
        self.0.borrow_mut().fk_actions += 1;
    }

    /// Records that the compilation of the innermost foreign key action ends,
    /// and drops the bodies that the statement compiled for it. A trigger that
    /// the action fires can run the same action again, before the program of
    /// the action exists (FkActionCompileStack). Such a call is correct only
    /// inside the action, as for the bodies of triggers (see [Self::finish]).
    /// The statement compiles an action again at each place where it needs
    /// the action, so it also compiles these bodies again there.
    pub(super) fn end_fk_action(&self) {
        let mut state = self.0.borrow_mut();
        let fk_actions = state.fk_actions;
        state
            .compiled
            .retain(|compiled| compiled.fk_actions < fk_actions);
        state.fk_actions = fk_actions
            .checked_sub(1)
            .expect("the compilation of a foreign key action ends after it starts");
    }
}

/// Records that the innermost body in `being_compiled` holds the calls of the
/// bodies at `pending_calls` in `being_compiled`, before their programs
/// exist. A body that calls itself needs no record: the call is always inside
/// the body, where op_program skips it.
fn hold_pending_calls(
    being_compiled: &mut [BodyBeingCompiled],
    pending_calls: impl IntoIterator<Item = usize>,
) {
    for pending_call in pending_calls {
        let innermost_index = being_compiled
            .len()
            .checked_sub(1)
            .expect("only a body that is being compiled calls a body before its program exists");
        turso_assert!(
            pending_call <= innermost_index,
            "the statement keeps no body that calls a body whose compilation ended"
        );
        if pending_call < innermost_index {
            being_compiled[innermost_index]
                .pending_calls
                .insert(pending_call);
        }
    }
}

impl CompiledBody {
    /// The body that the calls of this entry use.
    fn firing_body(&self) -> FiringBody {
        match &self.body {
            Ok(body) => FiringBody::Compiled(body.clone()),
            Err(error) => FiringBody::Failed(error.clone()),
        }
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
        // Only a compiled body assigns columns. The call of a body that is
        // being compiled does not run, and the statement fails where it calls
        // a body that does not compile.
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
    /// through other triggers, while the body is compiled, also with another
    /// conflict resolution, namespace or role. The call uses this body, and
    /// reads its program when the compilation ends. The call runs only inside
    /// the trigger, and, as in SQLite without PRAGMA recursive_triggers, a
    /// trigger does not fire while it runs, so op_program skips the call.
    /// Thus the call assigns no column of NEW, and it cannot abort.
    BeingCompiled(Arc<OnceLock<Weak<PreparedProgram>>>),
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
    dialect: &dyn crate::Dialect,
    schema: &crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    updated_column_names: Option<UpdatedColumns<'_>>,
    table: &BTreeTable,
) -> bool {
    let triggers = dialect.table_triggers(schema, namespace, table.name.as_str());
    triggers.iter().any(|trigger| {
        trigger_fires_on_event(table.name.rules(), trigger, &event, updated_column_names)
    })
}

/// Check if there are any triggers for a given event (regardless of time).
/// This is used during plan preparation to determine if materialization is needed.
fn get_relevant_triggers_type_and_time<'a>(
    dialect: &dyn crate::Dialect,
    schema: &crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<UpdatedColumns<'a>>,
    table: &'a BTreeTable,
) -> impl Iterator<Item = Arc<Trigger>> + 'a + Clone {
    let triggers = dialect.table_triggers(schema, namespace, table.name.as_str());
    let rules = table.name.rules();

    // Filter triggers by event
    triggers.into_iter().filter(move |trigger| {
        trigger_fires_on_event(rules, trigger, &event, updated_column_names) && trigger.time == time
    })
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
/// Each trigger comes with the database whose schema has it.
fn get_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<UpdatedColumns<'_>>,
    table: &BTreeTable,
    connection: &crate::Connection,
) -> Vec<(usize, Arc<Trigger>)> {
    let database_id = namespace.database_id;
    // Non-TEMP triggers are dropped entirely when triggers are off, same as
    // SQLite's SQLITE_DBCONFIG_ENABLE_TRIGGER=0 (trigger.c, triggersReallyExist).
    // Triggers that live in the TEMP schema (database_id == TEMP_DB_ID) always
    // fire; they are collected below, separately from this table's own schema.
    let mut triggers: Vec<(usize, Arc<Trigger>)> =
        if database_id != crate::TEMP_DB_ID && !connection.triggers_enabled() {
            Vec::new()
        } else {
            resolver.with_schema(database_id, |s| {
                get_relevant_triggers_type_and_time(
                    resolver.catalog.dialect.as_ref(),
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
                .map(|trigger| (database_id, trigger))
                .collect()
            })
        };
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        let temp_triggers: Vec<Arc<Trigger>> = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            get_relevant_triggers_type_and_time(
                resolver.catalog.dialect.as_ref(),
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
        let mut list: std::collections::VecDeque<(usize, Arc<Trigger>)> = triggers.into();
        for trigger in temp_triggers {
            list.push_front((crate::TEMP_DB_ID, trigger));
        }
        triggers = list.into();
    }
    if resolver.facts().writes.fires_triggers_in_name_order {
        triggers.sort_by(|(_, a), (_, b)| a.name.cmp(&b.name));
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
                resolver.catalog.dialect.as_ref(),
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
            resolver
                .catalog
                .dialect
                .table_triggers(s, NamespaceId::ROOT, table.name.as_str())
                .iter()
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
                &trigger.trigger,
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
    resolver.release_register_columns();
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
        // The call does not run (see FiringBody::BeingCompiled), so it gives
        // no parameter, starts no transaction, and adds no needs.
        FiringBody::BeingCompiled(being_compiled) => {
            program.emit_insn(Insn::Program {
                param_registers: Vec::new().into(),
                program: Subprogram::Pending(being_compiled.clone()),
                ignore_jump_target: row.ignore_jump_target,
            });
            return Ok(());
        }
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
    trigger: &Arc<Trigger>,
    when_clause: &ast::Expr,
) -> Result<BranchOffset> {
    crate::stack::trace_stack!("when_clause");
    let mut when_expr = when_clause.clone();
    // Rewrite NEW/OLD references in WHEN clause to use registers
    rewrite_trigger_expr_for_when_clause(&mut when_expr, table, rows)?;

    // Plan and emit any subqueries in the WHEN clause (e.g. IN (SELECT ...), EXISTS, scalar subqueries).
    // This transforms InSelect/Exists/Subquery nodes into SubqueryResult nodes that translate_expr can handle.
    let mut subqueries = Vec::new();
    // The statement that fires the trigger runs on the connection of the
    // bodies, which the factory also reads (see TriggerFactory::of).
    let connection = resolver.fork_shared.trigger_bodies.connection();
    // The firing statement compiles the WHEN clause, but its queries have the
    // limits of a query in the trigger: see
    // [crate::translate::subquery::plan_from_clause_subqueries].
    let firing_program_trigger = program.trigger.replace(trigger.clone());
    let planned = plan_subqueries_in_expr_without_from_clause(
        program,
        &mut subqueries,
        &mut when_expr,
        &BindScope::default(),
        resolver,
        &connection,
    );
    program.trigger = firing_program_trigger;
    planned?;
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

    let skip_label = program.allocate_label();
    translate_jump_if_not_true(
        program,
        None,
        &when_expr,
        ConditionKind::Operand,
        skip_label,
        resolver,
    )?;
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
    resolver.register_columns_mut().reserve(registers.len());
    for (column, &register) in columns.iter().zip(registers) {
        let register_column = RegisterColumn::trigger_row_column(column);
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
) -> Result<()> {
    walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        rewrite_trigger_expr_single_for_when_clause(e, table, rows, false)?;
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Rewrite NEW/OLD references in all expressions within a SELECT statement for trigger WHEN clauses.
fn rewrite_expressions_in_select_for_when_clause(
    select: &mut ast::Select,
    table: &BTreeTable,
    rows: &FiringRow,
) -> Result<()> {
    rewrite_select_expressions(select, &mut |e: &mut ast::Expr| {
        rewrite_trigger_expr_single_for_when_clause(e, table, rows, true)
    })
}

fn rewrite_trigger_expr_single_for_when_clause(
    expr: &mut ast::Expr,
    table: &BTreeTable,
    rows: &FiringRow,
    allow_non_trigger_qualified: bool,
) -> Result<()> {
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
                bail_error!(UndefinedColumn, "no such column: {}", name);
            }
            return Ok(());
        }
        Expr::Exists(select) | Expr::Subquery(select) => {
            rewrite_expressions_in_select_for_when_clause(select, table, rows)?;
            return Ok(());
        }
        Expr::InSelect {
            rhs,
            lhs: _lhs,
            not: _not,
        } => {
            rewrite_expressions_in_select_for_when_clause(rhs, table, rows)?;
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
                    Some((idx, col_def)) => {
                        // NEW of a rowid alias column reads the rowid register.
                        let register = if row == TriggerRow::New && col_def.is_rowid_alias() {
                            rowid_register
                        } else {
                            registers[idx]
                        };
                        match col_def.value_type() {
                            // The typer reads the column's type from the node.
                            Some(value_type) => Expr::Typed(Box::new(ast::Typed::ExecParam {
                                register,
                                ty: value_type.ty,
                                collation: value_type.collation,
                            })),
                            None => Expr::register(register),
                        }
                    }
                    None => Expr::register(rowid_register),
                };
                return Ok(());
            }
            if !allow_non_trigger_qualified {
                bail_error!(
                    UndefinedColumn,
                    "no such column: {}.{}",
                    ns.as_str(),
                    col.as_str()
                );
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
    bail_error!(UndefinedColumn, "no such column: {ns}.{col}");
}

/// A reference to NEW or OLD, as [resolve_row_reference] resolves it: the
/// row, and the index and the definition of the column that the reference
/// names, or None in place of the column for a name of the rowid.
type RowReference<'a> = (TriggerRow, Option<(usize, &'a Column)>);
