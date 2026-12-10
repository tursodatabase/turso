//! The builder that writes the body of a trigger subprogram.
//!
//! Core runs each trigger that fires as a subprogram of the statement that
//! fires it. The subprogram gets the columns of the NEW and OLD rows that it
//! reads as parameters, and it can write a column of NEW back into the
//! statement. [TriggerBody] writes the body of this subprogram. Core keeps
//! everything around the body: the selection of the triggers that fire,
//! their order, the WHEN condition, the parameters and the call.
//!
//! Each operation of [TriggerBody] does one thing to the program. Its name and
//! its comment describe that effect, not the statement of a trigger language
//! that uses it. An operation comes only with the change that needs it,
//! together with a sqltest that reaches it.

use crate::ast;
use crate::sync::Arc;
use crate::translate::emitter::new_values::emit_converted_value;
use crate::translate::emitter::Resolver;
use crate::translate::expr::BindScope;
use crate::translate::plan::{ColumnMask, QueryDestination};
use crate::translate::select::translate_select;
use crate::translate::{translate_inner, ProgramBuilder};
use crate::util::rewrite_from_clause_expressions;
use crate::vdbe::insn::Insn;
use crate::{turso_assert, Result};

use super::{
    assigned_column, rewrite_expressions_in_select_for_subprogram,
    rewrite_trigger_expr_for_subprogram, rewrite_trigger_expr_single_for_subprogram,
    rewrite_upsert_exprs_for_subprogram, TriggerRow, TriggerSubprogramContext,
};

/// A column of the table of the trigger. Only a [TriggerBody] makes one.
#[derive(Debug, Clone, Copy)]
pub struct Column(usize);

/// Writes the body of one trigger subprogram. The body ends where the last
/// operation ends, and the statement then continues with its row.
pub struct TriggerBody<'a, 'c, 'r> {
    program: &'a mut ProgramBuilder,
    resolver: &'a mut Resolver<'r>,
    ctx: &'a TriggerSubprogramContext<'c>,
    connection: &'a Arc<crate::Connection>,
    /// Whether a part of the body can abort the statement. SQLite codes a
    /// trigger body with the firing statement as its top-level parse, so the
    /// sqlite3MayAbort() calls made for the body set the mayAbort flag of the
    /// firing statement (trigger.c codeRowTrigger). A statement whose triggers
    /// cannot abort does not use a statement journal for them.
    may_abort: bool,
    /// The columns of NEW that the dialect says that the body writes (see
    /// [crate::dialect::Dialect::columns_written_by_trigger]). A statement
    /// takes only these columns as changed by its triggers, so a write to any
    /// other column would be lost.
    new_columns: &'a ColumnMask,
}

impl<'a, 'c, 'r> TriggerBody<'a, 'c, 'r> {
    pub(super) fn new(
        program: &'a mut ProgramBuilder,
        resolver: &'a mut Resolver<'r>,
        ctx: &'a TriggerSubprogramContext<'c>,
        connection: &'a Arc<crate::Connection>,
        new_columns: &'a ColumnMask,
    ) -> Self {
        Self {
            program,
            resolver,
            ctx,
            connection,
            may_abort: false,
            new_columns,
        }
    }

    /// Compiles `statement` into the body, so that the body runs it there.
    /// The statement is a SELECT, or an INSERT, UPDATE or DELETE without WITH
    /// and RETURNING. `NEW.c` and `OLD.c` in the statement read the columns
    /// of the rows of the trigger. After an INSERT, UPDATE or DELETE, the body
    /// resets the count of changed rows, so that the statement does not count
    /// the rows that the body changes.
    #[turso_macros::spec(requires: is_body_statement(&statement))]
    pub fn run(&mut self, mut statement: Box<ast::Stmt>) -> Result<()> {
        // The compilation of nested triggers recurses through this function,
        // so the work before and after translate_inner is in helpers that
        // are not inlined, and their values are not in this frame.
        let is_select = self.before_statement(&mut statement)?;
        let translated = translate_inner(
            statement,
            self.resolver,
            self.program,
            self.connection,
            "trigger subprogram",
            &BindScope::default(),
        );
        self.after_statement(translated, is_select)
    }

    /// Rewrites NEW and OLD in `statement`, and prepares the flag that says
    /// whether the statement can abort. Returns whether it is a SELECT.
    #[inline(never)]
    fn before_statement(&mut self, statement: &mut ast::Stmt) -> Result<bool> {
        rewrite_row_references(statement, self.ctx)?;
        let is_select = matches!(statement, ast::Stmt::Select(_));
        // The translation of an INSERT, UPDATE or DELETE sets the flag from
        // its own analysis, or keeps this conservative value. A SELECT does
        // not set it: it can abort only through the function calls and
        // RAISE(ABORT) expressions that the builder records itself.
        self.program.set_may_abort(!is_select);
        Ok(is_select)
    }

    /// Records whether the statement that `translated` compiled can abort,
    /// and resets the count of changed rows after an INSERT, UPDATE or
    /// DELETE.
    #[inline(never)]
    fn after_statement(&mut self, translated: Result<()>, is_select: bool) -> Result<()> {
        translated?;
        self.may_abort |= self.program.may_abort();
        if !is_select {
            self.program.emit_insn(Insn::ResetCount);
        }
        Ok(())
    }

    /// The conflict resolution that the statements of the body take in place
    /// of their own, if any. An UPSERT that updates a row sets it, so that a
    /// statement of a trigger does not ignore an error of that update.
    pub fn conflict_override(&self) -> Option<ast::ResolveType> {
        self.ctx.override_conflict
    }

    /// The attached database of the trigger, or None for a trigger in the
    /// main or the temp database. A table that the body names without a
    /// database is in this database.
    pub fn trigger_database(&self) -> Option<&ast::Name> {
        self.ctx.db_name.as_ref()
    }

    /// The column of the table of the trigger that `name` names.
    pub fn column(&self, name: &ast::Name) -> Result<Column> {
        let (index, _) = assigned_column(&self.ctx.table, name)?;
        Ok(Column(index))
    }

    /// Computes `value` and converts it to the type of `column`. Then it
    /// writes the value into the NEW row of the statement, so that a later
    /// read of the column, in this body or after it, reads the new value.
    #[turso_macros::funnel(
        id = "new-row-write",
        bans = ["Insn::SetParam { $$$ }"],
        scope = ["core/translate/**/*.rs"],
    )]
    pub fn write_new(&mut self, column: Column, value: &ast::Expr) -> Result<()> {
        let Column(index) = column;
        turso_assert!(
            self.new_columns.get(index),
            "a trigger body writes a column of NEW that columns_written_by_trigger does not list"
        );
        let parameter = {
            let mut param_alloc = self.ctx.param_alloc.borrow_mut();
            if !param_alloc.has_row(TriggerRow::New) {
                return Err(TriggerRow::New.not_available_error());
            }
            param_alloc.param(TriggerRow::New, Some(index))
        };
        let mut select = ast::Select {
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
        };
        rewrite_expressions_in_select_for_subprogram(&mut select, self.ctx)?;
        // As for a SELECT, the builder records the function calls and
        // RAISE(ABORT) expressions of the value that can abort.
        self.program.set_may_abort(false);
        // The value is computed as a SELECT computes a scalar subquery, so it
        // can have subqueries. The statement converts the row that NEW reads
        // to the column types before the triggers run. PostgreSQL converts an
        // assigned value at the assignment, so NEW keeps values of the column
        // types.
        let resolver = &*self.resolver;
        let connection = self.connection;
        let value_reg = emit_converted_value(
            self.program,
            resolver,
            &self.ctx.table,
            index,
            |program, reg| {
                translate_select(
                    select,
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
            },
        )?;
        // A read of NEW is a parameter, and the compiler takes a parameter as
        // a constant. A later read sees the new value only because this
        // program does not give the register of a constant to an equal
        // constant, and does not move its constants to an init section (see
        // ProgramBuilder::emit_constant_insns).
        self.program.emit_insn(Insn::SetParam {
            index: parameter,
            src: value_reg,
        });
        self.may_abort |= self.program.may_abort();
        Ok(())
    }

    /// Whether a part of the body can abort the statement.
    pub(super) fn finish(self) -> bool {
        self.may_abort
    }
}

/// Whether [TriggerBody::run] can compile `statement`: a SELECT, or an
/// INSERT, UPDATE or DELETE without WITH and RETURNING.
#[cfg(anodized_panic)]
fn is_body_statement(statement: &ast::Stmt) -> bool {
    match statement {
        ast::Stmt::Insert {
            with,
            returning,
            overriding_system_value: _overriding_system_value,
            or_conflict: _or_conflict,
            tbl_name: _tbl_name,
            columns: _columns,
            body: _body,
        } => with.is_none() && returning.is_empty(),
        ast::Stmt::Update(update) => update.with.is_none() && update.returning.is_empty(),
        ast::Stmt::Delete {
            with,
            returning,
            tbl_name: _tbl_name,
            where_clause: _where_clause,
            indexed: _indexed,
            truncate: _truncate,
        } => with.is_none() && returning.is_empty(),
        ast::Stmt::Select(_) => true,
        _ => false,
    }
}

/// Rewrites the references to NEW and OLD in `statement` into parameters of
/// the subprogram, in the order in which the subprogram first reads them.
fn rewrite_row_references(statement: &mut ast::Stmt, ctx: &TriggerSubprogramContext) -> Result<()> {
    // The parts of a statement that this function does not rewrite cannot
    // read NEW or OLD: the spec of [TriggerBody::run] refuses WITH and
    // RETURNING, and the other parts are names and flags.
    match statement {
        ast::Stmt::Insert {
            overriding_system_value: _overriding_system_value,
            with: _with,
            or_conflict: _or_conflict,
            tbl_name: _tbl_name,
            columns: _columns,
            body,
            returning: _returning,
        } => match body {
            ast::InsertBody::Select(select, upsert) => {
                rewrite_expressions_in_select_for_subprogram(select, ctx)?;
                rewrite_upsert_exprs_for_subprogram(upsert, ctx)
            }
            ast::InsertBody::DefaultValues => Ok(()),
        },
        ast::Stmt::Update(update) => {
            // NEW and OLD can be in SET, in the FROM sources, and in WHERE.
            for set in &mut update.sets {
                rewrite_trigger_expr_for_subprogram(&mut set.expr, ctx)?;
            }
            if let Some(from) = &mut update.from {
                rewrite_from_clause_expressions(from, &mut |expr: &mut ast::Expr| {
                    rewrite_trigger_expr_single_for_subprogram(expr, ctx)
                })?;
            }
            if let Some(where_clause) = &mut update.where_clause {
                rewrite_trigger_expr_for_subprogram(where_clause, ctx)?;
            }
            Ok(())
        }
        ast::Stmt::Delete {
            tbl_name: _tbl_name,
            where_clause,
            returning: _returning,
            indexed: _indexed,
            with: _with,
            truncate: _truncate,
        } => {
            if let Some(where_clause) = where_clause {
                rewrite_trigger_expr_for_subprogram(where_clause, ctx)?;
            }
            Ok(())
        }
        ast::Stmt::Select(select) => rewrite_expressions_in_select_for_subprogram(select, ctx),
        _ => crate::turso_assert_unreachable!(
            "a trigger body runs only INSERT, UPDATE, DELETE and SELECT statements"
        ),
    }
}
