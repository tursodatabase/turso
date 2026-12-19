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
use crate::sync::{Arc, OnceLock};
use crate::translate::emitter::RegisterColumn;
use crate::translate::expr::WalkControl;
use crate::translate::plan::ColumnMask;
use crate::translate::subprogram::emit_subprogram_call;
use crate::translate::subquery::{
    emit_non_from_clause_subquery, plan_subqueries_in_expr_without_from_clause,
};
use crate::translate::{
    emitter::Resolver,
    expr::{expr_type::column_custom_type_names, translate_expr, walk_expr_mut, BindScope},
    planner::ROWID_STRS,
    ProgramBuilder,
};
use crate::turso_assert;
use crate::util::rewrite_select_expressions;
use crate::vdbe::insn::{Insn, PendingTriggerBody, Subprogram};
use crate::vdbe::BranchOffset;
use crate::{bail_parse_error, CaptureDataChangesInfo, Connection, Result};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

mod builder;
pub(super) mod row_lookup;
use builder::CompiledTriggerBody;
pub use builder::TriggerBodyBuilder;
use row_lookup::{RowItemTables, TriggerPart};
use rustc_hash::FxHashSet;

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
pub(super) enum TriggerRow {
    New,
    Old,
}

impl TriggerRow {
    /// The row that the qualifier `new` or `old` names, in any case of its
    /// ASCII letters.
    pub(super) fn from_qualifier(qualifier: &str) -> Option<Self> {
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
/// The bodies are keyed by the trigger, the conflict override, the
/// namespace of the table and the role that the resolver compiles for.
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
    /// statement of the body fires while it is compiled gets a call of the
    /// body that is being compiled (see [FiringBody::BeingCompiled]).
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
                .body_of(&trigger, statement)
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

    /// The body of `trigger`, which `statement` fires. Compiles the body if
    /// the statement has no body for it yet.
    fn body_of(
        &self,
        trigger: &Arc<Trigger>,
        statement: &FiringStatement<'_>,
    ) -> Result<FiringBody> {
        let bodies = &self.resolver.fork_shared.trigger_bodies;
        let key = BodyKey {
            trigger: trigger.clone(),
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
        Ok(bodies.finish(compiled, statement.table.columns().len() + 1))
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
    resolver
        .catalog
        .dialect
        .compile_trigger_body(&key.trigger, &mut builder)?;
    builder.build()
}

/// The index and the definition of the column of `table` that an
/// assignment to NEW sets.
fn assigned_column<'a>(table: &'a BTreeTable, column: &ast::Name) -> Result<(usize, &'a Column)> {
    let Some(found) = table.get_column(column.as_str()) else {
        bail_parse_error!("no such column: NEW.{}", column.as_str());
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
    settings: Option<Rc<BodySettings>>,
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
struct BodySettings {
    connection: Arc<Connection>,
    ident_rules: &'static dyn IdentRules,
    capture_data_changes_info: Option<CaptureDataChangesInfo>,
    mvcc_enabled: bool,
    /// PRAGMA recursive_triggers when the statement is prepared: whether a
    /// trigger fires again while it runs. SQLite also reads the flag when it
    /// compiles the call (P5 of OP_Program in trigger.c), and a change of
    /// the flag makes the statement prepare again.
    recursive: bool,
}

/// What a body depends on: the trigger, the conflict resolution that its
/// statements take, the namespace of the table of the trigger, and the role
/// that the resolver compiles for.
#[derive(Clone)]
struct BodyKey {
    trigger: Arc<Trigger>,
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
            conflict_override,
            namespace,
            role,
        } = self;
        Arc::ptr_eq(trigger, &other.trigger)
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
    program: Arc<OnceLock<PendingTriggerBody>>,
    /// The other bodies that are being compiled whose call this body holds
    /// before their program exists, as for [CompiledBody::pending_calls].
    pending_calls: BTreeSet<usize>,
    /// Whether the statement compiled a call of this body that runs, before
    /// the body ends (PRAGMA recursive_triggers is ON).
    has_running_calls: bool,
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
            recursive: connection.recursive_triggers_enabled(),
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

    /// PRAGMA recursive_triggers when the statement is prepared (see
    /// [BodySettings::recursive]).
    pub(super) fn recursive(&self) -> bool {
        self.settings().recursive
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

    /// The body of `key`, if the statement compiled it, or the body of its
    /// trigger, if the statement compiles this body now. For a body that does
    /// not compile, the error of the body.
    fn find(&self, key: &BodyKey) -> Option<FiringBody> {
        let mut state = self.0.borrow_mut();
        let TriggerBodiesState {
            settings,
            compiled,
            being_compiled,
            ..
        } = &mut *state;
        let recursive = settings
            .as_ref()
            .expect("a statement that fires a trigger has the settings of its program")
            .recursive;
        // Without PRAGMA recursive_triggers, a call of a trigger in the body
        // of the same trigger does not run (see FiringBody::BeingCompiled),
        // whatever its conflict resolution, namespace and role are. So the
        // call uses the body that is being compiled, also for another key,
        // and the statement does not compile the trigger again one level
        // deeper. SQLite compiles the body again for each conflict resolution
        // (getRowTrigger in trigger.c), but it keeps all bodies until the
        // statement ends. This statement drops the bodies that a foreign key
        // action compiles when the action ends. So for a chain of triggers
        // that each fire an action that fires the first trigger again, it
        // would compile the chain again in each action.
        //
        // With the pragma, the call runs, so it needs a body with its own
        // key. As in SQLite, the statement compiles the trigger again for a
        // key that is not being compiled, and only one time for each key.
        let is_body_of_call = |being_compiled: &BodyBeingCompiled| {
            if recursive {
                being_compiled.key.is(key)
            } else {
                Arc::ptr_eq(&being_compiled.key.trigger, &key.trigger)
            }
        };
        if let Some(index) = being_compiled.iter().position(is_body_of_call) {
            being_compiled[index].has_running_calls |= recursive;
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
            has_running_calls: false,
        });
    }

    /// Ends the compilation of the innermost body that is being compiled,
    /// which gave `compiled`, and keeps the body for the next calls. Each row
    /// of the table of the trigger has `row_len` registers: one for each
    /// column, and one for the rowid. As in SQLite (getRowTrigger in
    /// trigger.c), the statement also keeps the error of a body that does
    /// not compile, and does not compile the body again.
    fn finish(&self, compiled: Result<CompiledTriggerBody>, row_len: usize) -> FiringBody {
        let mut state = self.0.borrow_mut();
        let being_compiled = state
            .being_compiled
            .pop()
            .expect("the compilation of a body ends after it starts");
        let event = &being_compiled.key.trigger.event;
        let body = compiled
            .and_then(|body| {
                // A call that the statement compiled before the body ended
                // takes no column of NEW as changed (see
                // FiringTriggers::push). The statement of such a call could
                // then keep an index entry of the old value of a column that
                // the body sets.
                if being_compiled.has_running_calls && !body.assigned_new_columns().is_empty() {
                    return Err(crate::LimboError::NotSupported(
                        "a trigger that sets NEW cannot fire itself".to_string(),
                    ));
                }
                Ok(body)
            })
            .map(Arc::new);
        if let Ok(body) = &body {
            let row_positions = body
                .reads()
                .iter()
                .map(|column| {
                    let rows_before = rows_of_event(event)
                        .take_while(|row| *row != column.row)
                        .count();
                    rows_before * row_len + column.slot
                })
                .collect();
            let program = Arc::downgrade(body.subprogram().program());
            being_compiled
                .program
                .set(PendingTriggerBody {
                    program,
                    row_positions,
                })
                .expect("the program of a body is set when its compilation ends");
        }
        // A body that the statement compiled while it compiled this body can
        // hold a call of this body (see FiringBody::BeingCompiled). Such a
        // call starts no transaction, because the facts of this body were not
        // known. The call is correct only inside this trigger, which started
        // the transactions, and where op_program skips the call without PRAGMA
        // recursive_triggers. In another place it could run without its
        // transactions, so the statement does not keep the bodies that hold
        // such a call, directly or through the bodies that they call, and
        // compiles them again when it needs them. It keeps the other bodies,
        // so that triggers that fire themselves do not compile the bodies
        // below them again at each level. When this body does not compile,
        // such a call also has no program. A later change can let the
        // statement keep every body: a body can find its transactions at run
        // time.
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
        // Only a compiled body assigns columns. A body that is being compiled
        // fails to compile if it assigns a column and its call runs (see
        // TriggerBodies::finish), and the statement fails where it calls a
        // body that does not compile.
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
    /// through other triggers, while the body is compiled. The call uses this
    /// body, and reads its program when the compilation ends. The call runs
    /// only inside the trigger. Without PRAGMA recursive_triggers, as in
    /// SQLite, a trigger does not fire while it runs, so op_program skips the
    /// call, and the call uses this body also with another conflict
    /// resolution, namespace or role. With the pragma, the call runs, and
    /// its key is the key of the body. The trigger that runs already made the
    /// statement take the facts of the body: its transactions, and whether it
    /// can abort.
    BeingCompiled(Arc<OnceLock<PendingTriggerBody>>),
    /// The error of a body that does not compile, also of a body past the
    /// trigger depth limit. SQLite compiles a body at the place where the
    /// statement calls it (codeRowTrigger in trigger.c). Thus an error that
    /// the statement finds before this place comes before the error of the
    /// body, and the statement gets the error of the body when it emits the
    /// call (see [emit_trigger_call]).
    Failed(crate::LimboError),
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

/// The triggers for `event` and `time` that a statement that assigns
/// `updated_column_names` fires on `table` of `namespace`, in the order that
/// they fire: the triggers of its database and the TEMP triggers on it (see
/// [triggers_on_object]).
fn get_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<UpdatedColumns<'_>>,
    table: &BTreeTable,
    connection: &crate::Connection,
) -> Vec<Arc<Trigger>> {
    let rules = table.name.rules();
    let mut own_triggers = Vec::new();
    let mut temp_triggers = std::collections::VecDeque::new();
    let own_database = own_triggers_fire(namespace, connection);
    for TriggerOnObject {
        database_id,
        trigger,
        ..
    } in triggers_on_object(resolver, namespace, table.name.as_str(), own_database)
    {
        if trigger.time != time
            || !trigger_fires_on_event(rules, &trigger, &event, updated_column_names)
        {
            continue;
        }
        // TEMP triggers fire before the table's own triggers, and among
        // themselves in creation order. SQLite builds its trigger list by
        // walking the temp schema's trigger hash — which iterates newest
        // first — and prepending each hit onto the table's own list
        // (sqlite3TriggerList in trigger.c), so the temp group nets out
        // oldest-first at the front. Mirror that exactly: push each temp
        // trigger onto the front in the same newest-first walk. The order is
        // observable whenever one trigger's changes feed another.
        if database_id == namespace.database_id {
            own_triggers.push(trigger);
        } else {
            temp_triggers.push_front(trigger);
        }
    }
    temp_triggers.extend(own_triggers);
    let mut triggers: Vec<Arc<Trigger>> = temp_triggers.into();
    if resolver.catalog.dialect.fires_triggers_in_name_order() {
        triggers.sort_by(|a, b| a.name.cmp(&b.name));
    }
    triggers
}

/// Whether a trigger for `event` that assigns `updated_column_names` is on
/// `table` of `namespace`, a trigger of its database or a TEMP trigger.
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
    has_trigger_including_temp(
        resolver,
        namespace,
        table.name.as_str(),
        connection,
        |trigger| trigger_fires_on_event(table.name.rules(), trigger, &event, updated_column_names),
    )
}

/// Whether a trigger of any event and any time is on the table or view
/// `table_name` of `namespace`, as SQLite's sqlite3TriggerList finds them:
/// the triggers of its database when triggers are on, and the TEMP triggers
/// on it.
pub(super) fn has_any_trigger_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
    connection: &crate::Connection,
) -> bool {
    has_trigger_including_temp(resolver, namespace, table_name, connection, |_| true)
}

/// Whether a trigger for which `fires` is true is on the table or view
/// `table_name` of `namespace`: a trigger of its database when triggers are
/// on, or a TEMP trigger on it.
fn has_trigger_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
    connection: &crate::Connection,
    fires: impl Fn(&Trigger) -> bool,
) -> bool {
    let own_database = own_triggers_fire(namespace, connection);
    triggers_on_object(resolver, namespace, table_name, own_database)
        .iter()
        .any(|trigger_on_object| fires(&trigger_on_object.trigger))
}

/// Whether the triggers of the database of `namespace` fire. As with SQLite's
/// SQLITE_DBCONFIG_ENABLE_TRIGGER=0 (triggersReallyExist in trigger.c), they
/// do not fire when triggers are off. The triggers of the temp database
/// always fire.
fn own_triggers_fire(namespace: NamespaceRef, connection: &crate::Connection) -> bool {
    namespace.database_id == crate::TEMP_DB_ID || connection.triggers_enabled()
}

/// A trigger on a table or view, with the database and the namespace of the
/// schema that has it: the database of the object, or the temp database.
pub(super) struct TriggerOnObject {
    pub(super) database_id: usize,
    pub(super) namespace: NamespaceId,
    pub(super) trigger: Arc<Trigger>,
}

/// The triggers on the table or view `name` of `namespace`, as SQLite's
/// sqlite3TriggerList (trigger.c) finds them: the triggers of the database of
/// the object when `own_database` is true, and then the TEMP triggers on the
/// object. Each group comes in the order of its schema. A TEMP trigger on an
/// object with the same name in another database is not on this object (see
/// [temp_trigger_is_on]).
pub(super) fn triggers_on_object(
    resolver: &Resolver,
    namespace: NamespaceRef,
    name: &str,
    own_database: bool,
) -> Vec<TriggerOnObject> {
    let database_id = namespace.database_id;
    let mut triggers: Vec<TriggerOnObject> = if own_database {
        resolver.with_schema(database_id, |schema| {
            schema
                .get_triggers_for_table(namespace.id, name)
                .filter(|trigger| {
                    // A trigger of the temp schema can be on an object of
                    // another database.
                    database_id != crate::TEMP_DB_ID
                        || temp_trigger_is_on(resolver, trigger, namespace)
                })
                .map(|trigger| TriggerOnObject {
                    database_id,
                    namespace: namespace.id,
                    trigger: trigger.clone(),
                })
                .collect()
        })
    } else {
        Vec::new()
    };
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        let temp_triggers: Vec<TriggerOnObject> = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            s.get_triggers_for_table(NamespaceId::ROOT, name)
                .filter(|trigger| temp_trigger_is_on(resolver, trigger, namespace))
                .map(|trigger| TriggerOnObject {
                    database_id: crate::TEMP_DB_ID,
                    namespace: NamespaceId::ROOT,
                    trigger: trigger.clone(),
                })
                .collect()
        });
        triggers.extend(temp_triggers);
    }
    triggers
}

/// Whether the TEMP trigger `trigger` is on the table or view of `namespace`
/// that has the table name of the trigger, as SQLite's sqlite3TriggerList
/// finds it. A trigger whose ON clause names a database, or whose CREATE
/// found the database of its table, is on the table of that database.
/// Another trigger is on the table or view that its unqualified table name
/// finds: the object of the temp schema if it has one, else the object of
/// the first database in the search order that has the name.
pub(super) fn temp_trigger_is_on(
    resolver: &Resolver,
    trigger: &Trigger,
    namespace: NamespaceRef,
) -> bool {
    match trigger.target_database_id {
        Some(target_db) => target_db == namespace.database_id,
        None => resolver.catalog.find_unqualified_table(&trigger.table_name) == Some(namespace),
    }
}

/// The namespace where a trigger of the database `trigger_database_id`
/// finds the table `table_name`, which `explicit_db_name` qualifies if the
/// trigger writes a database, as SQLite finds it when ALTER TABLE reads the
/// trigger again. A trigger of a database finds its tables there. A TEMP
/// trigger finds an unqualified name as a statement does, in the search
/// order with the temp schema first, the rule of
/// [temp_trigger_is_on] for a trigger whose database is
/// not known. A qualified name is found by the name of its database, so a
/// database that was detached and attached again is found.
pub(super) fn trigger_table_namespace(
    resolver: &Resolver,
    trigger_database_id: usize,
    table_name: &str,
    explicit_db_name: Option<&str>,
) -> Option<NamespaceRef> {
    if let Some(db_name) = explicit_db_name {
        resolver
            .resolve_namespace(&ast::QualifiedName::fullname(
                ast::Name::exact(db_name.to_string()),
                ast::Name::exact(table_name.to_string()),
            ))
            .ok()
    } else if trigger_database_id == crate::TEMP_DB_ID {
        resolver.catalog.find_unqualified_table(table_name)
    } else {
        Some(NamespaceRef::root_of(trigger_database_id))
    }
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

        // Evaluate WHEN clause if present. The call does nothing when it is
        // false or NULL.
        let when = match trigger.when() {
            Some(when_clause) => Some(emit_trigger_when_clause(
                program,
                resolver,
                statement,
                &trigger.trigger,
                row,
                when_clause,
            )?),
            None => None,
        };

        emit_trigger_call(program, resolver, trigger, row, when)?;

        // Marks the end of this firing's instruction range for ResetOnce above.
        program.preassign_label_to_next_insn(firing_end);
        Ok(())
    })();
    resolver.release_register_columns();
    resolver.register_columns = saved_register_columns;
    result
}

/// Emits the call that fires `trigger` for `row`, which runs the body only if
/// the register `when` holds a true value, when the trigger has a WHEN
/// clause. This is the only way to fire a trigger. [emit_subprogram_call]
/// adds the needs of the body to `program`. Fails with the error of the body
/// when the body does not compile.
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
    when: Option<usize>,
) -> Result<()> {
    let when = when.map(|register| {
        u32::try_from(register).expect("a register index of a program fits in 32 bits")
    });
    // The factory compiles a body without the program, so the resolver keeps
    // a copy of the depth of the program.
    turso_assert!(
        resolver.fork_shared.trigger_bodies.program_depth() == program.subprogram_depth(),
        "the resolver keeps the depth of the program that it compiles"
    );
    let skips_running_trigger = !resolver.fork_shared.trigger_bodies.settings().recursive;
    let body = match &trigger.body {
        FiringBody::Compiled(body) => body,
        // The call starts no transaction and adds no needs (see
        // FiringBody::BeingCompiled). The body does not know yet which
        // columns of NEW and OLD it reads, so the call gives all of them.
        FiringBody::BeingCompiled(being_compiled) => {
            let param_registers = rows_of_event(&trigger.trigger.event)
                .flat_map(|trigger_row| {
                    row.registers(trigger_row)
                        .expect("a statement has the rows of the triggers that it fires")
                        .iter()
                        .copied()
                })
                .collect();
            program.emit_insn(Insn::Program {
                param_registers,
                program: Subprogram::PendingTrigger(being_compiled.clone()),
                ignore_jump_target: row.ignore_jump_target,
                skips_running_trigger,
                when,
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
        skips_running_trigger,
        when,
    )
}

/// The rows of a trigger on `event`: NEW, then OLD. A call of a body that is
/// being compiled gives the registers of these rows in this order (see
/// [PendingTriggerBody]).
fn rows_of_event(event: &TriggerEvent) -> impl Iterator<Item = TriggerRow> + '_ {
    [TriggerRow::New, TriggerRow::Old]
        .into_iter()
        .filter(move |row| row.exists_for(event))
}

/// Emits the WHEN clause of `trigger` for [fire_trigger], and returns the
/// register that holds its value. The clause finds its tables in the
/// database of the trigger, as the body does (see TriggerBodyBuilder::new),
/// and not as `statement` finds them: SQLite fixes the names of the clause to
/// that database (sqlite3FixExpr in sqlite3FinishTrigger).
///
/// This function is not inlined, so that the values of the WHEN clause are not
/// in the stack frame of [fire_trigger], which is on the recursive path of nested
/// programs (see [crate::translate::translate_inner]).
#[inline(never)]
fn emit_trigger_when_clause(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    statement: &FiringStatement<'_>,
    trigger: &Trigger,
    rows: &FiringRow,
    when_clause: &ast::Expr,
) -> Result<usize> {
    crate::stack::trace_stack!("when_clause");
    // A TEMP trigger is in the temp database, whatever the database of its
    // table.
    let trigger_namespace = if trigger.temporary {
        NamespaceRef::root_of(crate::TEMP_DB_ID)
    } else {
        statement.namespace
    };
    // The clause finds its tables in the database of the trigger, as the
    // body does (see Resolver::fork_for_trigger_body).
    let previous =
        resolver
            .catalog
            .enter_database_scope(trigger_namespace, "trigger", trigger.name.clone());
    let when = emit_when_condition(
        program,
        resolver,
        statement.table,
        rows,
        &trigger.event,
        trigger_namespace.database_id,
        when_clause,
    );
    resolver.catalog.leave_database_scope(previous);
    when
}

/// Emits the WHEN clause of [emit_trigger_when_clause], with the names of the
/// clause in the database of the trigger, `trigger_database_id`. The trigger
/// fires for `event`.
fn emit_when_condition(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    table: &BTreeTable,
    rows: &FiringRow,
    event: &TriggerEvent,
    trigger_database_id: usize,
    when_clause: &ast::Expr,
) -> Result<usize> {
    let mut when_expr = when_clause.clone();
    // A name such as new.x in a subquery of the clause can name a FROM item,
    // which the binding of the subquery finds.
    let tables = RowItemTables {
        resolver,
        trigger_database_id,
        schemas: &[],
    };
    let from_items = tables.references_to_from_items(
        table.columns(),
        event,
        TriggerPart::Expression(&when_expr),
    )?;
    // Rewrite NEW/OLD references in WHEN clause to use registers
    // NEW and OLD registers hold decoded values, so they say which
    // custom type they hold.
    let column_types =
        column_custom_type_names(table.columns(), table.is_strict, resolver.schema());
    rewrite_trigger_expr_for_when_clause(&mut when_expr, table, rows, &column_types, &from_items)?;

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
    Ok(when_reg)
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

/// Rewrite NEW/OLD references in WHEN clause expressions (uses Register
/// expressions, not parameters). The references of `from_items` name a FROM
/// item of a subquery, and stay.
#[turso_macros::trace_stack]
fn rewrite_trigger_expr_for_when_clause(
    expr: &mut ast::Expr,
    table: &BTreeTable,
    rows: &FiringRow,
    column_types: &[Option<Box<ast::Type>>],
    from_items: &FxHashSet<*const ast::Expr>,
) -> Result<()> {
    walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        rewrite_trigger_expr_single_for_when_clause(
            e,
            table,
            rows,
            column_types,
            false,
            from_items,
        )?;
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
    from_items: &FxHashSet<*const ast::Expr>,
) -> Result<()> {
    rewrite_select_expressions(select, &mut |e: &mut ast::Expr| {
        rewrite_trigger_expr_single_for_when_clause(e, table, rows, column_types, true, from_items)
    })
}

fn rewrite_trigger_expr_single_for_when_clause(
    expr: &mut ast::Expr,
    table: &BTreeTable,
    rows: &FiringRow,
    column_types: &[Option<Box<ast::Type>>],
    allow_non_trigger_qualified: bool,
    from_items: &FxHashSet<*const ast::Expr>,
) -> Result<()> {
    let address = std::ptr::from_ref::<ast::Expr>(expr);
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
            rewrite_expressions_in_select_for_when_clause(
                select,
                table,
                rows,
                column_types,
                from_items,
            )?;
            return Ok(());
        }
        Expr::InSelect {
            rhs,
            lhs: _lhs,
            not: _not,
        } => {
            rewrite_expressions_in_select_for_when_clause(
                rhs,
                table,
                rows,
                column_types,
                from_items,
            )?;
            return Ok(());
        }
        // A FROM item of the subquery has the column, and the binding of the
        // subquery finds it.
        Expr::Qualified(..) if from_items.contains(&address) => {}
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
    // The row of a table without rowid, such as a view, has no rowid.
    if table.has_rowid
        && ROWID_STRS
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
