use crate::alloc::StatementAllocationSite;
use crate::ast::{self, Expr, TriggerEvent, TriggerTime};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{BTreeTable, Column, Trigger};
use crate::security::roles::RoleId;
use crate::sync::Arc;
use crate::translate::collate::column_collation;
use crate::translate::emitter::new_values::emit_converted_value;
use crate::translate::emitter::{OtherProgram, RegisterColumn};
use crate::translate::expr::WalkControl;
use crate::translate::plan::{ColumnMask, QueryDestination};
use crate::translate::select::translate_select;
use crate::translate::subprogram_cache::{ByAddress, ProgramCall, ProgramCompilation, ProgramKey};
use crate::translate::subquery::{
    emit_non_from_clause_subquery, plan_subqueries_in_expr_without_from_clause,
};
use crate::translate::{
    emitter::Resolver,
    expr::{
        expr_type::column_custom_type_names, sanitize_string, translate_expr, walk_expr_mut,
        BindScope,
    },
    new_program_builder,
    planner::ROWID_STRS,
    translate_inner, ProgramBuilder, ProgramBuilderOpts,
};
use crate::turso_assert;
use crate::util::{
    normalize_ident, rewrite_from_clause_expressions, rewrite_select_expressions, single_value_of,
};
use crate::vdbe::insn::Insn;
use crate::vdbe::BranchOffset;
use crate::{bail_parse_error, Dialect, QueryMode, Result};
use std::cell::RefCell;
use std::num::NonZero;
use std::rc::Rc;

/// Context for trigger execution
#[derive(Debug)]
pub struct TriggerContext {
    /// Table the trigger is attached to
    pub table: Arc<BTreeTable>,
    /// NEW row registers (for INSERT/UPDATE). The last element is always the rowid.
    pub new_registers: Option<Vec<usize>>,
    /// OLD row registers (for UPDATE/DELETE). The last element is always the rowid.
    pub old_registers: Option<Vec<usize>>,
    /// Override conflict resolution for statements within this trigger.
    /// When set, all INSERT/UPDATE statements in the trigger will use this
    /// conflict resolution instead of their specified OR clause.
    /// This is needed for UPSERT DO UPDATE triggers where SQLite requires
    /// that nested OR IGNORE/REPLACE clauses do not suppress errors.
    pub override_conflict: Option<ast::ResolveType>,
}

impl TriggerContext {
    pub fn new(
        table: Arc<BTreeTable>,
        new_registers: Option<Vec<usize>>,
        old_registers: Option<Vec<usize>>,
    ) -> Self {
        Self {
            table,
            new_registers,
            old_registers,
            override_conflict: None,
        }
    }

    /// The same context with a conflict resolution override. Used for UPSERT
    /// DO UPDATE triggers where nested OR IGNORE/REPLACE clauses should not
    /// suppress errors.
    pub fn with_override_conflict(self, override_conflict: ast::ResolveType) -> Self {
        Self {
            override_conflict: Some(override_conflict),
            ..self
        }
    }

    /// The registers of the NEW or OLD row: one per column, then the rowid.
    fn row_registers(&self, row: TriggerRow) -> Option<&[usize]> {
        match row {
            TriggerRow::New => self.new_registers.as_deref(),
            TriggerRow::Old => self.old_registers.as_deref(),
        }
    }

    /// The registers that a firing with this context gives to the trigger
    /// program.
    fn call(&self, ignore_jump_target: BranchOffset) -> ProgramCall<'_> {
        ProgramCall {
            new: self.new_registers.as_deref(),
            old: self.old_registers.as_deref(),
            ignore_jump_target: Some(ignore_jump_target),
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
    /// The row that a normalized qualifier `new` or `old` names.
    fn from_qualifier(qualifier: &str) -> Option<Self> {
        if qualifier.eq_ignore_ascii_case("new") {
            Some(Self::New)
        } else if qualifier.eq_ignore_ascii_case("old") {
            Some(Self::Old)
        } else {
            None
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::New => "NEW",
            Self::Old => "OLD",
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

/// The value of the NEW or OLD row that a parameter of a trigger program or
/// a foreign key action program reads (see [ProgramCall]).
#[derive(Debug, Clone, Copy)]
pub(super) struct TriggerParam {
    row: TriggerRow,
    /// The position of the value in the row: the column, or the number of
    /// columns for the rowid. For a foreign key action, the column of the
    /// parent key.
    slot: usize,
}

impl TriggerParam {
    pub(super) const fn new(row: TriggerRow, slot: usize) -> Self {
        Self { row, slot }
    }

    /// The register that holds the value of the parameter at `call`.
    pub(super) fn register(self, call: &ProgramCall) -> usize {
        call.row(self.row)
            .expect("the key of a program says which rows its calls have")[self.slot]
    }
}

/// Allocates parameter indices on demand for NEW/OLD column references.
/// Only columns actually referenced in the trigger body get assigned a parameter,
/// so `Insn::Program` maps K caller registers (referenced columns), not N (all
/// columns).
#[derive(Debug)]
struct ParamAllocator {
    /// For each value of the NEW row (one per column, then the rowid), the
    /// assigned 1-based parameter index, or None if unreferenced. None when
    /// the trigger has no NEW row.
    new: Option<Vec<Option<NonZero<usize>>>>,
    /// The same for the OLD row.
    old: Option<Vec<Option<NonZero<usize>>>>,
    /// The value that each parameter reads, in parameter order.
    params: Vec<TriggerParam>,
}

impl ParamAllocator {
    fn new(ctx: &TriggerContext) -> Self {
        let row_params =
            |registers: Option<&[usize]>| registers.map(|registers| vec![None; registers.len()]);
        Self {
            new: row_params(ctx.row_registers(TriggerRow::New)),
            old: row_params(ctx.row_registers(TriggerRow::Old)),
            params: Vec::new(),
        }
    }

    fn has_row(&self, row: TriggerRow) -> bool {
        match row {
            TriggerRow::New => self.new.is_some(),
            TriggerRow::Old => self.old.is_some(),
        }
    }

    /// The parameter for a column of `row`, or for its rowid when `column` is
    /// None. Allocates the parameter on the first reference.
    fn param(&mut self, row: TriggerRow, column: Option<usize>) -> NonZero<usize> {
        let row_params = match row {
            TriggerRow::New => self.new.as_mut(),
            TriggerRow::Old => self.old.as_mut(),
        }
        .expect("trigger row parameters must be provided");
        let slot = column.unwrap_or(row_params.len() - 1);
        *row_params[slot].get_or_insert_with(|| {
            self.params.push(TriggerParam { row, slot });
            NonZero::new(self.params.len()).unwrap()
        })
    }
}

/// Context for compiling trigger subprograms - maps NEW/OLD to parameter indices
#[derive(Debug)]
struct TriggerSubprogramContext {
    /// Sparse parameter allocator (allocates on demand during AST rewrite)
    param_alloc: RefCell<ParamAllocator>,
    table: Arc<BTreeTable>,
    /// The custom type of each column. NEW and OLD parameters hold decoded
    /// values, so they say which custom type they hold.
    column_types: Vec<Option<Box<ast::Type>>>,
    /// Override conflict resolution for statements within this trigger.
    override_conflict: Option<ast::ResolveType>,
    /// Database name for the trigger's database (used to qualify unqualified table names in body)
    db_name: Option<ast::Name>,
}

/// The parameter that stands for NEW.x or OLD.x. It carries the custom type
/// and the collation of column x, and marks the rowid and its INTEGER PRIMARY
/// KEY alias, which have INTEGER affinity as in SQLite. None for the rowid.
fn parameter_from_index(
    index: NonZero<usize>,
    column: Option<(&Column, Option<&ast::Type>)>,
) -> Expr {
    let nz = u32::try_from(index.get())
        .ok()
        .and_then(std::num::NonZeroU32::new)
        .expect("trigger parameter index must fit into NonZeroU32");
    match column {
        Some((column, custom_type)) => {
            let collation = column_collation(column).map(|collation| collation.name());
            Expr::Parameter(ast::Parameter::for_column(
                nz,
                custom_type.cloned(),
                collation.as_deref(),
                column.is_rowid_alias(),
            ))
        }
        None => Expr::Parameter(ast::Parameter::for_column(nz, None, None, true)),
    }
}

/// Rewrite NEW and OLD references in trigger expressions to use parameters
fn rewrite_trigger_expr_for_subprogram(
    expr: &mut ast::Expr,
    ctx: &TriggerSubprogramContext,
) -> Result<()> {
    walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        rewrite_trigger_expr_single_for_subprogram(e, ctx)?;
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Rewrite NEW/OLD references in all expressions within an Upsert clause for subprogram
fn rewrite_upsert_exprs_for_subprogram(
    upsert: &mut Option<Box<ast::Upsert>>,
    ctx: &TriggerSubprogramContext,
) -> Result<()> {
    let mut current = upsert.as_mut();
    while let Some(u) = current {
        if let ast::UpsertDo::Set {
            ref mut sets,
            ref mut where_clause,
        } = u.do_clause
        {
            for set in sets.iter_mut() {
                rewrite_trigger_expr_for_subprogram(&mut set.expr, ctx)?;
            }
            if let Some(ref mut wc) = where_clause {
                rewrite_trigger_expr_for_subprogram(wc, ctx)?;
            }
        }
        if let Some(ref mut idx) = u.index {
            if let Some(ref mut wc) = idx.where_clause {
                rewrite_trigger_expr_for_subprogram(wc, ctx)?;
            }
        }
        current = u.next.as_mut();
    }
    Ok(())
}

/// Convert TriggerCmd to Stmt, rewriting NEW/OLD to parameters (for subprogram compilation)
///
/// It returns the statement in a [Box] and it is not inlined, so that the frames
/// on the recursive path of nested programs keep only the [Box] (see
/// [crate::translate::translate_inner]).
#[turso_macros::trace_stack(detail = trigger_command_kind(cmd))]
#[inline(never)]
fn trigger_cmd_to_stmt_for_subprogram(
    cmd: &ast::TriggerCmd,
    subprogram_ctx: &TriggerSubprogramContext,
) -> Result<Box<ast::Stmt>> {
    use ast::{InsertBody, QualifiedName};

    match cmd {
        ast::TriggerCmd::Insert {
            or_conflict,
            tbl_name,
            col_names,
            select,
            upsert,
            returning,
        } => {
            // Rewrite NEW/OLD references in the SELECT
            let mut select_clone = select.clone();
            rewrite_expressions_in_select_for_subprogram(&mut select_clone, subprogram_ctx)?;

            // Rewrite NEW/OLD references in the UPSERT clause (if present)
            let mut upsert_clone = upsert.clone();
            rewrite_upsert_exprs_for_subprogram(&mut upsert_clone, subprogram_ctx)?;

            let body = InsertBody::Select(select_clone, upsert_clone);
            // If override_conflict is set (e.g., in UPSERT DO UPDATE context),
            // use it instead of the command's or_conflict to ensure errors propagate.
            let effective_or_conflict = subprogram_ctx.override_conflict.or(*or_conflict);
            Ok(Box::new(ast::Stmt::Insert {
                overriding_system_value: false,
                with: None,
                or_conflict: effective_or_conflict,
                tbl_name: QualifiedName {
                    namespace: subprogram_ctx.db_name.clone(),
                    name: tbl_name.clone(),
                    alias: None,
                },
                columns: col_names.clone(),
                body,
                returning: returning.clone(),
            }))
        }
        ast::TriggerCmd::Update {
            or_conflict,
            tbl_name,
            sets,
            from,
            where_clause,
        } => {
            // Rewrite NEW/OLD references anywhere an UPDATE trigger body can
            // legally read them: SET, FROM-derived sources, and WHERE.
            let mut sets_clone = sets.clone();
            for set in &mut sets_clone {
                rewrite_trigger_expr_for_subprogram(&mut set.expr, subprogram_ctx)?;
            }

            let mut from_clone = from.clone();
            if let Some(ref mut from_clause) = from_clone {
                rewrite_from_clause_expressions(from_clause, &mut |e: &mut ast::Expr| {
                    rewrite_trigger_expr_single_for_subprogram(e, subprogram_ctx)
                })?;
            }

            let mut where_clause_clone = where_clause.clone();
            if let Some(ref mut where_expr) = where_clause_clone {
                rewrite_trigger_expr_for_subprogram(where_expr, subprogram_ctx)?;
            }

            // If override_conflict is set (e.g., in UPSERT DO UPDATE context),
            // use it instead of the command's or_conflict to ensure errors propagate.
            let effective_or_conflict = subprogram_ctx.override_conflict.or(*or_conflict);
            Ok(Box::new(ast::Stmt::Update(ast::Update {
                with: None,
                or_conflict: effective_or_conflict,
                tbl_name: QualifiedName {
                    namespace: subprogram_ctx.db_name.clone(),
                    name: tbl_name.clone(),
                    alias: None,
                },
                indexed: None,
                sets: sets_clone,
                from: from_clone,
                where_clause: where_clause_clone,
                returning: vec![],
            })))
        }
        ast::TriggerCmd::Delete {
            tbl_name,
            where_clause,
        } => {
            // Rewrite NEW/OLD references in WHERE clause
            let mut where_clause_clone = where_clause.clone();
            if let Some(ref mut where_expr) = where_clause_clone {
                rewrite_trigger_expr_for_subprogram(where_expr, subprogram_ctx)?;
            }

            Ok(Box::new(ast::Stmt::Delete {
                tbl_name: QualifiedName {
                    namespace: subprogram_ctx.db_name.clone(),
                    name: tbl_name.clone(),
                    alias: None,
                },
                where_clause: where_clause_clone,
                returning: vec![],
                indexed: None,
                with: None,
                truncate: false,
            }))
        }
        ast::TriggerCmd::Select(select) => {
            // Rewrite NEW/OLD references in the SELECT
            let mut select_clone = select.clone();
            rewrite_expressions_in_select_for_subprogram(&mut select_clone, subprogram_ctx)?;
            Ok(Box::new(ast::Stmt::Select(select_clone)))
        }
    }
}

/// Rewrite NEW/OLD references in all expressions within a SELECT statement for subprogram
fn rewrite_expressions_in_select_for_subprogram(
    select: &mut ast::Select,
    ctx: &TriggerSubprogramContext,
) -> Result<()> {
    rewrite_select_expressions(select, &mut |e: &mut ast::Expr| {
        rewrite_trigger_expr_single_for_subprogram(e, ctx)
    })
}

/// Rewrite a single NEW/OLD reference for subprogram (called from walk_expr_mut)
fn rewrite_trigger_expr_single_for_subprogram(
    e: &mut ast::Expr,
    ctx: &TriggerSubprogramContext,
) -> Result<()> {
    match e {
        Expr::Exists(select) | Expr::Subquery(select) => {
            rewrite_expressions_in_select_for_subprogram(select, ctx)?;
            return Ok(());
        }
        Expr::InSelect {
            rhs,
            lhs: _lhs,
            not: _not,
        } => {
            rewrite_expressions_in_select_for_subprogram(rhs, ctx)?;
            return Ok(());
        }
        Expr::Qualified(ns, col) | Expr::DoublyQualified(_, ns, col) => {
            let ns = normalize_ident(ctx.table.name.rules(), ns.as_str());
            let col = normalize_ident(ctx.table.name.rules(), col.as_str());

            if let Some(row) = TriggerRow::from_qualifier(&ns) {
                let mut param_alloc = ctx.param_alloc.borrow_mut();
                if !param_alloc.has_row(row) {
                    return Err(row.not_available_error());
                }
                if let Some((idx, col_def)) = ctx.table.get_column(&col) {
                    // A rowid alias column reads the rowid parameter.
                    let column = (!col_def.is_rowid_alias()).then_some(idx);
                    *e = parameter_from_index(
                        param_alloc.param(row, column),
                        Some((col_def, ctx.column_types[idx].as_deref())),
                    );
                    return Ok(());
                }
                if ROWID_STRS
                    .iter()
                    .any(|s| crate::schema::ident::same(ctx.table.name.rules(), s, &col))
                {
                    *e = parameter_from_index(param_alloc.param(row, None), None);
                    return Ok(());
                }
                bail_parse_error!("no such column: {}.{}", ns, col);
            }

            // If the namespace is neither NEW nor OLD, this can be a regular
            // table-qualified reference inside the SELECT statement of the
            // trigger subprogram. Leave it untouched so the normal SELECT
            // binding/resolution phase can handle it.
            return Ok(());
        }
        _ => {}
    }
    Ok(())
}

/// What decides the program of a trigger firing. Firings with equal keys in
/// one statement call the same program (see
/// [crate::translate::subprogram_cache]). SQLite uses the trigger and the
/// conflict resolution as the key. The other fields are also inputs of the
/// compilation in Turso.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct TriggerProgramKey {
    trigger: ByAddress<Trigger>,
    /// The table of the trigger, and the namespace of the table.
    table: ByAddress<BTreeTable>,
    namespace: NamespaceRef,
    /// The conflict resolution that replaces the conflict resolution of each
    /// statement of the body. See [TriggerContext::override_conflict].
    override_conflict: Option<ast::ResolveType>,
    /// Whether the firing has a NEW row and an OLD row.
    has_new: bool,
    has_old: bool,
    /// The role that row-level security limits, which a foreign key action
    /// replaces with the superuser (see [Resolver::enter_other_program]).
    row_security_role: RoleId,
    role_is_not_superuser: bool,
}

/// Emits the call of the trigger program for one firing. The first firing of
/// the statement with a key compiles the program, and the next firings with
/// that key call the same program. At the trigger depth limit, the firing has
/// the error of the limit in place of the call (see
/// [SubprogramCache::call_or_depth](crate::translate::subprogram_cache::SubprogramCache::call_or_depth)).
///
/// The compilation of nested triggers recurses through this function and
/// [translate_inner] one time for each level. Thus this function keeps only
/// the loop over the commands. The work before and after the loop is in
/// functions that are not inlined, so that their values are not in the stack
/// frame of this function, and the program in compilation is in a [Box].
#[turso_macros::trace_stack(detail = trigger_event_kind(&trigger.event))]
fn execute_trigger_commands(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    trigger: &Arc<Trigger>,
    ctx: &TriggerContext,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    ignore_jump_target: BranchOffset,
) -> Result<()> {
    let Some(mut compilation) = call_or_start_trigger_program(
        program,
        resolver,
        trigger,
        ctx,
        connection,
        namespace,
        ignore_jump_target,
    )?
    else {
        return Ok(());
    };
    {
        // The state of the caller comes back at the end of the block, also
        // after an error.
        let mut resolver = resolver.enter_other_program(OtherProgram::Trigger {
            namespace: compilation.namespace,
            name: trigger.name.clone(),
        });
        for command in trigger.commands.iter() {
            if let Some(stmt) = compilation.next_statement(command, &resolver, connection)? {
                translate_inner(
                    stmt,
                    &mut resolver,
                    &mut compilation.program.builder,
                    connection,
                    compilation.program.description,
                    &BindScope::default(),
                )?;
            }
            compilation.end_command(command);
        }
    }
    compilation
        .program
        .finish(program, resolver, connection, &ctx.call(ignore_jump_target))
}

/// A trigger program in compilation, for [execute_trigger_commands].
struct TriggerCompilation {
    /// The NEW and OLD parameters of the commands. The first rewrite of the
    /// commands allocated all of them (see [call_or_start_trigger_program]).
    subprogram_ctx: TriggerSubprogramContext,
    /// The number of parameters that the first rewrite allocated.
    param_count: usize,
    /// The database that the table names of the commands resolve in. A TEMP
    /// trigger is in the TEMP database, whatever the database of its table.
    namespace: NamespaceRef,
    program: Box<ProgramCompilation>,
}

impl TriggerCompilation {
    /// Rewrites `command` for the program, just before it compiles. Thus only
    /// one rewritten command of each trigger is in memory while a command
    /// compiles the programs of nested triggers. For a statement, it returns
    /// the statement, which [execute_trigger_commands] compiles. For an
    /// assignment to NEW, it emits the assignment and returns None.
    #[inline(never)]
    fn next_statement(
        &mut self,
        command: &ast::TriggerCmd,
        resolver: &Resolver,
        connection: &Arc<crate::Connection>,
    ) -> Result<Option<Box<ast::Stmt>>> {
        let rewritten = rewrite_trigger_command(
            command,
            &self.subprogram_ctx,
            resolver.catalog.dialect.as_ref(),
        )?;
        turso_assert!(
            self.subprogram_ctx.param_alloc.borrow().params.len() == self.param_count,
            "the first rewrite of the trigger commands allocates all parameters"
        );
        let builder = &mut self.program.builder;
        match rewritten {
            SubprogramCommand::Statement(stmt) => {
                // The translation of an INSERT, UPDATE or DELETE sets the flag
                // from its own analysis, or keeps this conservative value. A
                // SELECT does not set it: it may abort only through the
                // function calls and RAISE(ABORT) expressions that the builder
                // records itself.
                builder.set_may_abort(!matches!(command, ast::TriggerCmd::Select(_)));
                Ok(Some(stmt))
            }
            SubprogramCommand::Assignment(assignment) => {
                // As for a SELECT, the builder records the function calls and
                // RAISE(ABORT) expressions of the value that may abort.
                builder.set_may_abort(false);
                emit_trigger_assignment(
                    assignment,
                    &self.subprogram_ctx.table,
                    resolver,
                    builder,
                    connection,
                )?;
                Ok(None)
            }
        }
    }

    /// Ends `command` in the program, after it compiled.
    #[inline(never)]
    fn end_command(&mut self, command: &ast::TriggerCmd) {
        let builder = &mut self.program.builder;
        // SQLite codes a trigger body with the firing statement as its
        // top-level parse, so the sqlite3MayAbort() calls made for the body
        // set the mayAbort flag of the firing statement (codeRowTrigger() in
        // trigger.c). A trigger whose body cannot abort does not make the
        // firing statement use a statement journal.
        if builder.may_abort() {
            builder.mark_may_abort();
        }
        if matches!(
            command,
            ast::TriggerCmd::Insert { .. }
                | ast::TriggerCmd::Update { .. }
                | ast::TriggerCmd::Delete { .. }
        ) {
            builder.emit_insn(Insn::ResetCount);
        }
    }
}

/// Emits the call of the trigger program for a firing with `ctx` and returns
/// None, if the statement has the program. At the trigger depth limit, it
/// emits the error of the limit and returns None. Otherwise it starts the
/// compilation of the program, for [execute_trigger_commands].
#[inline(never)]
fn call_or_start_trigger_program(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    trigger: &Arc<Trigger>,
    ctx: &TriggerContext,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    ignore_jump_target: BranchOffset,
) -> Result<Option<Box<TriggerCompilation>>> {
    // The pattern names each field of the context, with no `..`. Thus a new
    // field does not compile until the key contains it or the pattern
    // ignores it. The key has only the presence of the registers, because
    // each firing gives its own registers for the parameters of the program.
    let TriggerContext {
        table,
        new_registers,
        old_registers,
        override_conflict,
    } = ctx;
    let key = ProgramKey::Trigger(TriggerProgramKey {
        trigger: ByAddress(trigger.clone()),
        table: ByAddress(table.clone()),
        namespace,
        override_conflict: *override_conflict,
        has_new: new_registers.is_some(),
        has_old: old_registers.is_some(),
        row_security_role: resolver.row_security_role,
        role_is_not_superuser: resolver.role_is_not_superuser,
    });
    // At run time, op_program skips a call to a trigger that is in a frame
    // of the statement. Otherwise the call executes the program, because the
    // program that has the call can also run from other places.
    let Some(depth) =
        resolver
            .subprograms
            .call_or_depth(program, &key, &ctx.call(ignore_jump_target))
    else {
        return Ok(None);
    };
    // Ordinary non-main triggers need unqualified DML targets rewritten into the
    // trigger's schema. Temp-backed triggers intentionally keep unqualified names
    // unresolved so they can follow SQLite's normal temp/main lookup rules.
    let db_name = if namespace == NamespaceRef::root_of(crate::MAIN_DB_ID)
        || namespace == NamespaceRef::root_of(crate::TEMP_DB_ID)
    {
        None
    } else {
        resolver.name_of_namespace(namespace).map(ast::Name::exact)
    };
    // Parameter indices are allocated on demand during the AST rewrite.
    // Only columns actually referenced in the trigger body get a parameter.
    let subprogram_ctx = TriggerSubprogramContext {
        param_alloc: RefCell::new(ParamAllocator::new(ctx)),
        table: ctx.table.clone(),
        column_types: column_custom_type_names(
            ctx.table.columns(),
            ctx.table.is_strict,
            resolver.schema(),
        ),
        override_conflict: ctx.override_conflict,
        db_name,
    };
    // Rewrite every command, to allocate its parameters, before the first
    // command compiles. Then the parameters are known when a command fires
    // the trigger again, and that firing calls the program in compilation.
    // Each command is rewritten again just before it compiles (see
    // TriggerCompilation::next_statement), and that rewrite allocates the
    // same parameters. After an error, the commands that come after it do
    // not compile, so they need no parameters. The second rewrite returns
    // the error at the turn of the command, so the errors come in the order
    // of the commands.
    for command in trigger.commands.iter() {
        if rewrite_trigger_command(command, &subprogram_ctx, resolver.catalog.dialect.as_ref())
            .is_err()
        {
            break;
        }
    }
    let params: Rc<[TriggerParam]> = subprogram_ctx.param_alloc.borrow().params.as_slice().into();
    // new_program_builder makes the large builder in its own stack frame, and
    // not in the frame of this function.
    let mut builder = new_program_builder(
        connection,
        StatementAllocationSite::TriggerProgramBuilder,
        || {
            ProgramBuilder::new_for_trigger(
                QueryMode::Normal,
                program.ident_rules(),
                program.capture_data_changes_info().clone(),
                ProgramBuilderOpts::new(1, 32, 2),
                trigger.clone(),
                program.is_mvcc_enabled(),
                depth,
                program.statement_transactions(),
            )
        },
    )?;
    // If we have an override_conflict (e.g. from UPSERT DO UPDATE context),
    // propagate it to the subprogram so that nested trigger firing will also use it.
    if let Some(override_conflict) = ctx.override_conflict {
        builder.set_trigger_conflict_override(override_conflict);
    }
    Ok(Some(Box::new(TriggerCompilation {
        param_count: params.len(),
        program: resolver
            .subprograms
            .start(key, params, builder, "trigger subprogram"),
        subprogram_ctx,
        namespace: if trigger.temporary {
            NamespaceRef::root_of(crate::TEMP_DB_ID)
        } else {
            namespace
        },
    })))
}

/// Rewrites `command` of a trigger body for the trigger program of `ctx`. It
/// allocates the parameters that the command reads.
fn rewrite_trigger_command(
    command: &ast::TriggerCmd,
    ctx: &TriggerSubprogramContext,
    dialect: &dyn Dialect,
) -> Result<SubprogramCommand> {
    match trigger_assignment(command, dialect) {
        Some((column, value)) => trigger_assignment_for_subprogram(&column, value, ctx)
            .map(SubprogramCommand::Assignment),
        None => trigger_cmd_to_stmt_for_subprogram(command, ctx).map(SubprogramCommand::Statement),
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

/// A command of a trigger body, rewritten for the trigger program.
enum SubprogramCommand {
    /// An INSERT, UPDATE, DELETE or SELECT statement.
    Statement(Box<ast::Stmt>),
    /// An assignment to a column of NEW (see [trigger_assignment]).
    Assignment(NewAssignment),
}

/// `NEW.column := value` of a trigger body, rewritten for the trigger
/// program.
struct NewAssignment {
    /// The index of the column in the table of the trigger.
    column: usize,
    /// The parameter of the trigger program that holds the column.
    parameter: NonZero<usize>,
    /// `SELECT value`, which reads NEW and OLD through parameters.
    select: Box<ast::Select>,
}

/// Rewrites `NEW.column := value` of a trigger body for the trigger program
/// of `ctx`. It allocates the parameter of the column, and the parameters
/// that `value` reads.
fn trigger_assignment_for_subprogram(
    column: &ast::Name,
    value: &Expr,
    ctx: &TriggerSubprogramContext,
) -> Result<NewAssignment> {
    let (index, _) = assigned_column(&ctx.table, column)?;
    let parameter = {
        let mut param_alloc = ctx.param_alloc.borrow_mut();
        if !param_alloc.has_row(TriggerRow::New) {
            return Err(TriggerRow::New.not_available_error());
        }
        param_alloc.param(TriggerRow::New, Some(index))
    };
    let mut select = Box::new(ast::Select {
        with: None,
        body: ast::SelectBody {
            select: ast::OneSelect::Select {
                distinctness: None,
                columns: vec![ast::ResultColumn::Expr(Box::new(value.clone()), None)],
                from: None,
                where_clause: None,
                group_by: None,
                window_clause: vec![],
            },
            compounds: vec![],
        },
        order_by: vec![],
        limit: None,
    });
    rewrite_expressions_in_select_for_subprogram(&mut select, ctx)?;
    Ok(NewAssignment {
        column: index,
        parameter,
        select,
    })
}

/// Emits an assignment to NEW of a trigger body, for
/// [TriggerCompilation::next_statement]. It computes the value into a
/// register of the program, as a SELECT computes a scalar subquery, so the
/// value can have subqueries, and converts it to the type of the column of
/// `table`. Then it copies the value into the register of the caller that
/// holds the column. A later read of the column in the program reads that
/// register, so it sees the new value.
fn emit_trigger_assignment(
    assignment: NewAssignment,
    table: &Arc<BTreeTable>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    let NewAssignment {
        column,
        parameter,
        select,
    } = assignment;
    // The statement converts the row that NEW reads to the column types
    // before the triggers run. PostgreSQL converts an assigned value at the
    // assignment, so NEW keeps values of the column types.
    let value_reg = emit_converted_value(program, resolver, table, column, |program, reg| {
        translate_select(
            *select,
            resolver,
            program,
            QueryDestination::RowValueSubqueryResult {
                result_reg_start: reg,
                num_regs: 1,
                row_count_reg: None,
            },
            connection,
            &BindScope::default(),
        )
        .map(|_| ())
    })?;
    // A read of NEW is a parameter, and the compiler takes a parameter as a
    // constant. A later read sees the new value only because this program
    // does not give the register of a constant to an equal constant, and
    // does not move its constants to an init section (see
    // ProgramBuilder::emit_constant_insns).
    program.emit_insn(Insn::SetParam {
        index: parameter,
        src: value_reg,
    });
    Ok(())
}

/// The index and the definition of the column of `table` that an
/// assignment to NEW sets.
pub(crate) fn assigned_column<'a>(
    table: &'a BTreeTable,
    column: &ast::Name,
) -> Result<(usize, &'a Column)> {
    let Some(found) = table.get_column(&normalize_ident(table.name.rules(), column.as_str()))
    else {
        bail_parse_error!("no such column: NEW.{}", column.as_str());
    };
    Ok(found)
}

/// Check if there are any triggers for a given event (regardless of time).
/// This is used during plan preparation to determine if materialization is needed.
pub fn has_relevant_triggers_type_only(
    schema: &crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    updated_column_names: Option<&[ast::Name]>,
    table: &BTreeTable,
) -> bool {
    let mut triggers = schema.get_triggers_for_table(namespace, table.name.as_str());
    triggers.any(|trigger| {
        trigger_fires_on_event(table.name.rules(), trigger, &event, updated_column_names)
    })
}

/// Check if there are any triggers for a given event (regardless of time).
/// This is used during plan preparation to determine if materialization is needed.
pub fn get_relevant_triggers_type_and_time<'a>(
    schema: &'a crate::schema::Schema,
    namespace: NamespaceId,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<&'a [ast::Name]>,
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
    updated_cols: &[ast::Name],
) -> bool {
    trigger_cols.iter().any(|trigger_col| {
        updated_cols.iter().any(|set_col| {
            crate::schema::ident::same(rules, set_col.as_str(), trigger_col.as_str())
        })
    })
}

/// Like [`get_relevant_triggers_type_and_time`], but also searches the temp
/// schema when the table is not in the temp database. Temp triggers on a
/// non-temp table are stored in the temp schema, so both schemas must be
/// consulted for DML on any table. Returns a combined, de-duplicated list.
pub fn get_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    time: TriggerTime,
    updated_column_names: Option<&[ast::Name]>,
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
pub fn has_triggers_including_temp(
    resolver: &Resolver,
    namespace: NamespaceRef,
    event: TriggerEvent,
    updated_column_names: Option<&[ast::Name]>,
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
    updated_column_names: Option<&[ast::Name]>,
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

#[turso_macros::trace_stack(detail = trigger_event_kind(&trigger.event))]
pub fn fire_trigger(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    trigger: Arc<Trigger>,
    ctx: &TriggerContext,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    ignore_jump_target: BranchOffset,
) -> Result<()> {
    // The program of a trigger executes only in a frame of that trigger, and
    // op_program skips a call to a trigger that is in a frame of the
    // statement. Thus a trigger that fires itself gets no code here, as when
    // SQLite skips the call. A longer cycle, such as A -> B -> A, gets a call,
    // because the program of B can also execute outside of a frame of A.
    if program
        .trigger
        .as_ref()
        .is_some_and(|compiling| Arc::ptr_eq(compiling, &trigger))
    {
        return Ok(());
    }
    let saved_register_columns = std::mem::take(&mut resolver.register_columns);
    populate_trigger_register_columns(resolver, ctx);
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
        let skip_label = match &trigger.when_clause {
            Some(when_clause) => Some(emit_trigger_when_clause(
                program,
                resolver,
                ctx,
                connection,
                when_clause,
            )?),
            None => None,
        };

        execute_trigger_commands(
            program,
            resolver,
            &trigger,
            ctx,
            connection,
            namespace,
            ignore_jump_target,
        )?;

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
    ctx: &TriggerContext,
    connection: &Arc<crate::Connection>,
    when_clause: &ast::Expr,
) -> Result<BranchOffset> {
    crate::stack::trace_stack!("when_clause");
    let mut when_expr = when_clause.clone();
    // Rewrite NEW/OLD references in WHEN clause to use registers
    // NEW and OLD registers hold decoded values, so they say which
    // custom type they hold.
    let column_types =
        column_custom_type_names(ctx.table.columns(), ctx.table.is_strict, resolver.schema());
    rewrite_trigger_expr_for_when_clause(&mut when_expr, ctx, &column_types)?;

    // Plan and emit any subqueries in the WHEN clause (e.g. IN (SELECT ...), EXISTS, scalar subqueries).
    // This transforms InSelect/Exists/Subquery nodes into SubqueryResult nodes that translate_expr can handle.
    let mut subqueries = Vec::new();
    plan_subqueries_in_expr_without_from_clause(
        program,
        &mut subqueries,
        &mut when_expr,
        &BindScope::default(),
        resolver,
        connection,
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

fn populate_trigger_register_columns(resolver: &mut Resolver, ctx: &TriggerContext) {
    populate_trigger_row_register_columns(resolver, &ctx.table, ctx.new_registers.as_deref());
    populate_trigger_row_register_columns(resolver, &ctx.table, ctx.old_registers.as_deref());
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
    ctx: &TriggerContext,
    column_types: &[Option<Box<ast::Type>>],
) -> Result<()> {
    walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        rewrite_trigger_expr_single_for_when_clause(e, ctx, column_types, false)?;
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Rewrite NEW/OLD references in all expressions within a SELECT statement for trigger WHEN clauses.
fn rewrite_expressions_in_select_for_when_clause(
    select: &mut ast::Select,
    ctx: &TriggerContext,
    column_types: &[Option<Box<ast::Type>>],
) -> Result<()> {
    rewrite_select_expressions(select, &mut |e: &mut ast::Expr| {
        rewrite_trigger_expr_single_for_when_clause(e, ctx, column_types, true)
    })
}

fn rewrite_trigger_expr_single_for_when_clause(
    expr: &mut ast::Expr,
    ctx: &TriggerContext,
    column_types: &[Option<Box<ast::Type>>],
    allow_non_trigger_qualified: bool,
) -> Result<()> {
    let table = &ctx.table;
    let decoded_column = |register: usize, column: usize| Expr::Register {
        register,
        custom_type: column_types[column].clone(),
    };
    match expr {
        // Bare column references are not valid in trigger WHEN clauses.
        // Per SQLite docs, columns must be qualified with NEW or OLD.
        Expr::Id(name) if !allow_non_trigger_qualified => {
            let ident = normalize_ident(ctx.table.name.rules(), name.as_str());
            if table.get_column(&ident).is_some()
                || ROWID_STRS
                    .iter()
                    .any(|s| crate::schema::ident::same(ctx.table.name.rules(), s, &ident))
            {
                crate::bail_parse_error!("no such column: {}", ident);
            }
            return Ok(());
        }
        Expr::Exists(select) | Expr::Subquery(select) => {
            rewrite_expressions_in_select_for_when_clause(select, ctx, column_types)?;
            return Ok(());
        }
        Expr::InSelect {
            rhs,
            lhs: _lhs,
            not: _not,
        } => {
            rewrite_expressions_in_select_for_when_clause(rhs, ctx, column_types)?;
            return Ok(());
        }
        Expr::Qualified(ns, col) | Expr::DoublyQualified(_, ns, col) => {
            let ns = normalize_ident(ctx.table.name.rules(), ns.as_str());
            let col = normalize_ident(ctx.table.name.rules(), col.as_str());

            if let Some(row) = TriggerRow::from_qualifier(&ns) {
                let Some(registers) = ctx.row_registers(row) else {
                    return Err(row.not_available_error());
                };
                let rowid_register = *registers
                    .last()
                    .expect("a trigger row has a rowid register");
                if let Some((idx, col_def)) = table.get_column(&col) {
                    // NEW of a rowid alias column reads the rowid register.
                    *expr = if row == TriggerRow::New && col_def.is_rowid_alias() {
                        Expr::register(rowid_register)
                    } else {
                        decoded_column(registers[idx], idx)
                    };
                    return Ok(());
                }
                if ROWID_STRS
                    .iter()
                    .any(|s| crate::schema::ident::same(ctx.table.name.rules(), s, &col))
                {
                    *expr = Expr::register(rowid_register);
                    return Ok(());
                }
                bail_parse_error!("no such column in {}: {}", row.name(), col);
            }

            if !allow_non_trigger_qualified {
                bail_parse_error!("no such column: {ns}.{col}");
            }
        }
        _ => {}
    }

    Ok(())
}
