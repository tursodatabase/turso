use crate::dialect::Refusal;
use crate::translate::collate::CollationSeq;
use crate::LimboError;
use compact_str::CompactString;
use rustc_hash::FxHashMap as HashMap;
use std::borrow::Cow;
use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::ast::{self, TriggerTime, Upsert};

use super::emitter::gencol::{
    compute_generated_columns, emit_generated_columns_after_before_triggers,
    emit_generated_columns_before_triggers, emit_row_from_cursor,
};
use super::emitter::new_values::{emit_input_conversion, StatementValues};
use super::insert::column_default_expr;
use crate::alloc::{TryClone, TursoIteratorExt};
use crate::error::{SQLITE_CONSTRAINT_PRIMARYKEY, SQLITE_ERROR};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{BTreeTable, Column, ColumnLayout, ROWID_SENTINEL};
use crate::translate::emitter::{
    emit_check_constraints, emit_make_record, RegisterColumn, UpdateRowSource,
};
use crate::translate::expr::{unwrap_parens, BindScope, QueryBindContext};
use crate::translate::expression_index::expression_index_column_usage;
use crate::translate::fkeys::{
    affected_parent_fks_for_update, emit_fk_update_checks, fire_fk_update_actions,
    has_post_update_fk_steps,
};
use crate::translate::insert::{
    emit_insert_returning_row, emit_remember_written_rowid, format_unique_violation_desc,
    InsertEmitCtx,
};
use crate::translate::plan::{update_changes_key, ColumnMask};
use crate::translate::roles;
use crate::translate::row_security::{emit_row_checks, UpsertRowChecks};
use crate::translate::trigger_exec::{
    fire_triggers, has_triggers_including_temp, FiringEvent, FiringRow, FiringStatement,
    FiringTriggers, UpdatedColumns,
};
use crate::translate::typing::TyperHandle;
use crate::translate::update::{bind_set_expr, rowid_name_column_index, split_update_set_values};
use crate::vdbe::insn::{to_u32, CmpInsFlags, ConstraintInfo};
use crate::Connection;
use crate::{
    error::SQLITE_CONSTRAINT_NOTNULL,
    schema::{Index, Table},
    translate::{
        before_statement::TablesBeforeStatement,
        emitter::{
            emit_cdc_full_record, emit_cdc_insns, emit_cdc_patch_record, OperationMode, Resolver,
        },
        expr::{
            bind_names_and_subqueries, emit_table_column, emit_typed_constraint_values_output,
            translate_expr_no_constant_opt, translate_jump_if_not_true, ConditionKind,
            NoConstantOptReason,
        },
        insert::Insertion,
        plan::{
            ColumnUsedMask, EvalAt, JoinedTable, NonFromClauseSubquery, Operation,
            OuterQueryReference, SubqueryOrigin, TableReferences,
        },
        subquery::{
            bind_returning, emit_non_from_clause_subquery, plan_clause_subqueries, BoundReturning,
        },
    },
    util::{exprs_are_equivalent_as_written, normalize_ident},
    vdbe::{
        builder::{DmlColumnContext, ProgramBuilder},
        insn::{IdxInsertFlags, InsertFlags, Insn},
    },
};
// The following comment is copied directly from SQLite source and should be used as a guiding light
// whenever we encounter compatibility bugs related to conflict clause handling:

/* UNIQUE and PRIMARY KEY constraints should be handled in the following
** order:
**
**   (1)  OE_Update
**   (2)  OE_Abort, OE_Fail, OE_Rollback, OE_Ignore
**   (3)  OE_Replace
**
** OE_Fail and OE_Ignore must happen before any changes are made.
** OE_Update guarantees that only a single row will change, so it
** must happen before OE_Replace.  Technically, OE_Abort and OE_Rollback
** could happen in any order, but they are grouped up front for
** convenience.
**
** 2018-08-14: Ticket https://www.sqlite.org/src/info/908f001483982c43
** The order of constraints used to have OE_Update as (2) and OE_Abort
** and so forth as (1). But apparently PostgreSQL checks the OE_Update
** constraint before any others, so it had to be moved.
**
** Constraint checking code is generated in this order:
**   (A)  The rowid constraint
**   (B)  Unique index constraints that do not have OE_Replace as their
**        default conflict resolution strategy
**   (C)  Unique index that do use OE_Replace by default.
**
** The ordering of (2) and (3) is accomplished by making sure the linked
** list of indexes attached to a table puts all OE_Replace indexes last
** in the list.  See sqlite3CreateIndex() for where that happens.
*/

/// The columns other than the key that `set_pairs` change.
fn collect_changed_cols(table: &Table, set_pairs: &[(usize, Box<ast::Expr>)]) -> ColumnMask {
    let mut cols_changed = ColumnMask::default();
    for (col_idx, _) in set_pairs {
        if let Some(c) = table.columns().get(*col_idx) {
            if !c.is_rowid_alias() {
                cols_changed.set(*col_idx).expect("TODO: alloc error");
            }
        }
    }
    cols_changed
}

/// Whether a DO UPDATE that changes `directly_changed_cols` must update
/// `idx`: it reads a changed column in a key column, a key expression or its
/// WHERE clause.
fn upsert_index_is_affected(
    target: &JoinedTable,
    idx: &Index,
    directly_changed_cols: &ColumnMask,
    rowid_changed: bool,
) -> crate::Result<bool> {
    if rowid_changed {
        return Ok(true);
    }

    let changed_cols = match target.table.btree() {
        Some(btree) => btree.columns_affected_by_update(directly_changed_cols.iter())?,
        None => directly_changed_cols.try_clone()?,
    };
    let mut referenced_cols = ColumnUsedMask::default();
    for pos in 0..idx.columns.len() {
        if let Some(expr) = idx.index_column_expr(pos, target.table.columns()) {
            referenced_cols.union_with(&expression_index_column_usage(expr))?;
        }
    }
    if let Some(expr) = idx.bound_where_clause() {
        referenced_cols.union_with(&expression_index_column_usage(expr))?;
    }
    for ic in idx.columns.iter().filter(|ic| ic.expr.is_none()) {
        referenced_cols.set(ic.pos_in_table)?;
    }
    Ok(referenced_cols.iter().any(|c| changed_cols.get(c)))
}

#[derive(Clone, Debug)]
pub(super) enum ResolvedUpsertTarget {
    // ON CONFLICT DO
    CatchAll,
    // ON CONFLICT(pk) DO
    PrimaryKey,
    // matched this non-partial UNIQUE index
    Index(Arc<Index>),
}

/// The constraint that the conflict target of `upsert` names, as SQLite's
/// upsert.c sqlite3UpsertAnalyzeTarget, or, in a dialect where
/// [crate::dialect::WriteFacts::upsert_target_matches_key_set] holds, as
/// PostgreSQL's infer_arbiter_indexes. The target and its WHERE are bound like
/// the other names of the INSERT, so they see the table by `alias` when the
/// INSERT has one. The keys and the WHERE of each index are bound to the same
/// table, so that the bound expressions can be compared.
#[expect(clippy::too_many_arguments)]
pub(super) fn resolve_upsert_target(
    binder: &mut super::bind::BindContext<'_>,
    connection: &Arc<Connection>,
    resolver: &Resolver,
    scope: &BindScope,
    namespace: NamespaceRef,
    table: &Table,
    alias: Option<&ast::Name>,
    upsert: &Upsert,
) -> crate::Result<ResolvedUpsertTarget> {
    let Some(target) = upsert.index.as_ref() else {
        return Ok(ResolvedUpsertTarget::CatchAll);
    };
    // SQLite rejects explicit NULLS FIRST/LAST in conflict targets
    // (sqlite3UpsertAnalyzeTarget -> sqlite3HasExplicitNulls).
    crate::translate::index::reject_explicit_nulls(&target.targets)?;
    let target_exprs = target
        .targets
        .iter()
        .map(|t| t.expr.as_ref())
        .chain(target.where_clause.as_deref());
    let mut tables = TableReferences::new(
        vec![JoinedTable {
            op: Operation::default_scan_for(table),
            table: table.clone(),
            identifier: resolver
                .schema()
                .ident_rules()
                .key(alias.map_or(table.name(), |alias| alias.as_str()))
                .into(),
            has_alias: alias.is_some(),
            internal_id: ast::TableInternalId::SELF_TABLE,
            unmatched_right_rows_plan: None,
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            namespace,
            indexed: None,
            plan_estimate: None,
            row_filter: None,
            permissions: None,
        }],
        vec![],
    );
    // A subquery is bound only for its errors. No index key or index WHERE
    // has one, so a target with a subquery matches no index.
    let target_query = QueryBindContext::default();
    let key_count = target.targets.len();
    let mut bound = Vec::new();
    for (position, expr) in target_exprs.enumerate() {
        // A target is an index key, and the WHERE is a partial index's WHERE.
        let place = if position < key_count {
            crate::dialect::ExprClauseKind::IndexKey
        } else {
            crate::dialect::ExprClauseKind::Condition { clause: "WHERE" }
        };
        let scope = BindScope {
            query: Some(&target_query),
            completion: crate::translate::expr::FinishMode::Place(place),
            ..*scope
        };
        let mut expr = expr.clone();
        bind_names_and_subqueries(
            &mut expr,
            Some(&mut tables),
            &scope,
            resolver,
            binder,
            connection,
        )?;
        bound.push(expr);
    }
    let target_where = target.where_clause.is_some().then(|| bound.pop()).flatten();

    // Each target without its parentheses, and the collation it names.
    let targets = bound
        .iter()
        .map(|target| -> crate::Result<_> {
            Ok(match unwrap_parens(target)? {
                ast::Expr::Collate(inner, collation) => {
                    (unwrap_parens(inner)?, Some(collation.as_str()))
                }
                target => (target, None),
            })
        })
        .collect::<crate::Result<Vec<_>>>()?;

    // PostgreSQL also asks every target to be a key instead of as many keys
    // as targets, so that a key that repeats a column counts once.
    let match_key_set = resolver.facts().writes.upsert_target_matches_key_set;

    // The rowid, by a name of the rowid or by its INTEGER PRIMARY KEY.
    let is_rowid = |(target, collation): &(&ast::Expr, Option<&str>)| {
        collation.is_none()
            && matches!(
                target,
                ast::Expr::RowId { .. }
                    | ast::Expr::Column {
                        is_rowid_alias: true,
                        ..
                    }
            )
    };
    if (targets.len() == 1 || match_key_set) && targets.iter().all(is_rowid) {
        return Ok(ResolvedUpsertTarget::PrimaryKey);
    }

    // Otherwise a UNIQUE index, also covering non-rowid PRIMARY KEYs, whose
    // every key is a target. A target with no COLLATE matches a key of any
    // collation.
    let indexes: Vec<_> = resolver.with_schema(namespace.database_id, |s| {
        s.get_indices(namespace.id, table.name()).cloned().collect()
    });
    let mut partial_index_has_other_where = false;
    'indexes: for idx in indexes {
        if !idx.unique || (!match_key_set && idx.columns.len() != targets.len()) {
            continue;
        }
        let is_key = |pos: usize, (target, collation): &(&ast::Expr, Option<&str>)| {
            let ic = &idx.columns[pos];
            collation.is_none_or(|c| {
                crate::schema::ident::same(table.ident_rules(), c, ic.collation.to_string())
            }) && match idx.bound_key_expr(pos) {
                Some(key) => exprs_are_equivalent_as_written(target, key),
                None => matches!(
                    target,
                    ast::Expr::Column { column, .. } if *column == ic.pos_in_table
                ),
            }
        };
        for pos in 0..idx.columns.len() {
            if !targets.iter().any(|target| is_key(pos, target)) {
                continue 'indexes;
            }
        }
        if match_key_set
            && !targets
                .iter()
                .all(|target| (0..idx.columns.len()).any(|pos| is_key(pos, target)))
        {
            continue;
        }
        if let Some(index_where) = idx.bound_where_clause() {
            let Some(target_where) = &target_where else {
                continue;
            };
            if !exprs_are_equivalent_as_written(target_where, index_where) {
                partial_index_has_other_where = true;
                continue;
            }
        }
        return Ok(ResolvedUpsertTarget::Index(idx));
    }
    Err(resolver
        .catalog
        .dialect
        .refusal_error(crate::dialect::Refusal::NoConflictTarget {
            partial_index_has_other_where,
        }))
}

/// A DO UPDATE arm whose SET values and WHERE are bound, as SQLite's Upsert
/// with its pUpsertSrc.
pub(super) struct BoundDoUpdate {
    /// The target, named by the INSERT's alias when it has one, and the
    /// `excluded` row.
    tables: TableReferences,
    /// The `excluded` row in `tables`.
    excluded: ast::TableInternalId,
    subqueries: Vec<NonFromClauseSubquery>,
    assignments: Vec<(usize, Box<ast::Expr>)>,
    returning: BoundReturning,
}

impl BoundDoUpdate {
    /// The positions of the columns that SET names.
    pub(super) fn updated_columns(&self) -> impl Iterator<Item = usize> + '_ {
        self.assignments.iter().map(|(column, _)| *column)
    }

    /// Makes the subqueries of the arm read tables as they were before the
    /// statement. `where_clause` is the WHERE of the arm, which this arm bound.
    /// `several_rows` says whether the INSERT can have more than one row.
    pub(super) fn read_copies(
        &mut self,
        before_statement: &mut TablesBeforeStatement,
        where_clause: Option<&ast::Expr>,
        several_rows: bool,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
    ) -> crate::Result<()> {
        before_statement.refuse_old_keys(
            self.assignments
                .iter()
                .map(|(column, value)| (*column, value.as_ref())),
            &self.subqueries,
        )?;
        // FIXME(pg-ri-triggers): every value of DO UPDATE is computed when its row is
        // written, after the foreign key actions of the earlier rows. PostgreSQL runs
        // the actions after the last write, so it reads the old value.
        let target = &self.tables.joined_tables()[0];
        if several_rows
            && (before_statement.sets_columns_from_changed_columns(
                self.assignments
                    .iter()
                    .map(|(column, value)| (*column, value.as_ref())),
                &self.subqueries,
                target,
                &resolver.typing,
            )? || before_statement.changes_columns_read_by(
                where_clause,
                &self.subqueries,
                target,
                &resolver.typing,
            )?)
        {
            return Err(LimboError::NotSupported(
                "ON CONFLICT DO UPDATE of several rows that reads a foreign key column that the \
                 statement changes is not supported"
                    .to_string(),
            ));
        }
        before_statement.read_copies(&mut self.subqueries, program, resolver)?;
        before_statement.read_copies(&mut self.returning.subqueries, program, resolver)
    }

    pub(super) fn plan(
        &mut self,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        insert_tables: &mut TableReferences,
        where_clause: Option<&mut ast::Expr>,
    ) -> crate::Result<()> {
        let bound = std::mem::take(&mut self.subqueries);
        plan_clause_subqueries(
            program,
            &mut self.subqueries,
            &mut self.tables,
            self.assignments
                .iter_mut()
                .map(|(_, value)| value.as_mut())
                .chain(where_clause),
            bound,
            resolver,
        )?;
        self.returning.plan(program, insert_tables, resolver)
    }

    /// The columns of the target table that the arm reads, in the SET values
    /// `sets` and in `where_clause`, which this arm bound. As in PostgreSQL, a
    /// read of a column of `excluded` counts as a read of that column of the
    /// target table.
    pub(super) fn columns_read(
        &self,
        sets: &[ast::Set],
        where_clause: Option<&ast::Expr>,
        typing: &TyperHandle,
    ) -> crate::Result<roles::ColumnsRead> {
        let target = self.tables.joined_tables()[0].internal_id;
        let mut read = roles::ColumnsRead::default();
        for table in [target, self.excluded] {
            let exprs = sets.iter().map(|set| set.expr.as_ref()).chain(where_clause);
            read.add(&roles::columns_read_of(
                typing,
                table,
                exprs,
                &self.subqueries,
            )?)?;
        }
        Ok(read)
    }
}

/// Binds the SET values and the WHERE of a DO UPDATE arm in one frame: the
/// target of `insert_tables`, named by `table_alias` when the INSERT has one,
/// and the `excluded` row. `excluded` is an outer query reference at depth 0,
/// so an unqualified name looks in it too, but only after the target, which
/// has the same columns. So, as in SQLite's resolve.c lookupName
/// (NC_UUpsert), only a qualified name reads `excluded`, and an INSERT alias
/// named `excluded` hides it. `scope` is the root scope of the INSERT.
///
/// Binds `returning`, the RETURNING clause as written, for this arm
/// against `insert_tables`. SQLite codes the RETURNING clause again at each
/// place that writes a row (trigger.c codeReturningTrigger, which
/// sqlite3Update calls for each DO UPDATE arm), with new cursors each time.
#[expect(clippy::too_many_arguments)]
pub(super) fn bind_do_update(
    binder: &mut super::bind::BindContext<'_>,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    insert_tables: &mut TableReferences,
    table_alias: Option<&str>,
    scope: &BindScope,
    sets: &mut [ast::Set],
    where_clause: Option<&mut ast::Expr>,
    mut returning: Vec<ast::ResultColumn>,
) -> crate::Result<BoundDoUpdate> {
    let mut tables = insert_tables.clone();
    let target = &mut tables.joined_tables_mut()[0];
    if let Some(alias) = table_alias {
        target.identifier = resolver.schema().ident_rules().key(alias).into();
        target.has_alias = true;
    }
    let namespace = target.namespace;
    // SQLite reads `excluded.x` as a TK_REGISTER without op2 (resolve.c
    // lookupName, EXCLUDED_TABLE_NUMBER), so its columns have no affinity.
    // with_rows_in_registers gives them no collation.
    let table = match &target.table {
        Table::BTree(btree) => {
            let mut btree = (**btree).clone();
            for column in btree.columns_mut().iter_mut() {
                column.override_affinity(crate::vdbe::affinity::Affinity::None);
            }
            Table::BTree(Arc::new(btree))
        }
        table => table.clone(),
    };
    // `excluded` is a table of the scope around the target's, so the target's
    // columns come first for an unqualified name, a table that a subquery
    // calls `excluded` hides it, and a subquery that reads it is correlated.
    let excluded = binder.table_reference_counter.next();
    tables.add_outer_query_reference(OuterQueryReference {
        identifier: CompactString::const_new("excluded"),
        has_alias: true,
        internal_id: excluded,
        table,
        namespace,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        rowid_referenced: false,
        outer_join_may_null_extend: false,
        scope_depth: 0,
        permissions: None,
    });
    let pseudo_tables = [excluded];
    let query = QueryBindContext::default();
    let set_scope = BindScope {
        clause: SubqueryOrigin::DmlSet,
        query: Some(&query),
        pseudo_tables: &pseudo_tables,
        completion: crate::translate::expr::FinishMode::ByCaller,
        ..*scope
    };
    for set in sets.iter_mut() {
        bind_set_expr(&mut set.expr, &mut |expr| {
            bind_names_and_subqueries(
                expr,
                Some(&mut tables),
                &set_scope,
                resolver,
                binder,
                connection,
            )
        })?;
        resolver
            .typing
            .assign_set_values(set, &tables, &*resolver.catalog.dialect)?;
    }
    // SQLite binds the WHERE after the SET values.
    let where_scope = BindScope {
        completion: crate::translate::expr::FinishMode::Place(
            crate::dialect::ExprClauseKind::Condition { clause: "WHERE" },
        ),
        ..set_scope.in_clause(SubqueryOrigin::DmlWhere)
    };
    if let Some(pred) = where_clause {
        bind_names_and_subqueries(
            pred,
            Some(&mut tables),
            &where_scope,
            resolver,
            binder,
            connection,
        )?;
    }
    let assignments =
        collect_set_clauses_for_upsert(&tables.joined_tables()[0].table, sets, resolver)?;
    let subqueries = query.subqueries.into_inner();
    let returning = bind_returning(
        binder,
        insert_tables,
        &mut returning,
        scope,
        resolver,
        connection,
    )?;
    Ok(BoundDoUpdate {
        assignments,
        tables,
        excluded,
        subqueries,
        returning,
    })
}

/// Emit the bytecode to implement the `DO UPDATE` arm of an UPSERT.
///
/// This routine is entered after the caller has determined that an INSERT
/// would violate a UNIQUE/PRIMARY KEY constraint and that the user requested
/// `ON CONFLICT ... DO UPDATE`.
///
/// The table cursor is on the conflicting row, and `conflict_rowid_reg` holds its rowid.
///
/// High-level flow:
/// 1. Load the current row snapshot into a contiguous set of registers.
/// 2. Take CURRENT as BEFORE* (for index rebuild and CDC), or a copy of it if
///    BEFORE UPDATE triggers can change the row.
/// 3. Copy CURRENT into NEW, then evaluate SET expressions into NEW,
///    with all references to the target table columns rewritten to read from
///    the CURRENT registers (per SQLite semantics).
/// 4. Enforce NOT NULL constraints and (if STRICT) type checks on NEW.
/// 5. Rebuild indexes (delete keys using BEFORE, insert keys using NEW).
/// 6. Rewrite the table row payload at the same rowid with NEW.
/// 7. Emit CDC rows and RETURNING output if requested, with the RETURNING
///    plan of this arm.
/// 8. Jump to `row_done_label`.
///
/// Semantics reference: https://sqlite.org/lang_upsert.html
/// Column references in the DO UPDATE expressions refer to the original
/// (unchanged) row. To refer to would-be inserted values, use `excluded.x`.
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_upsert(
    program: &mut ProgramBuilder,
    table: &Table,
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    set_column_names: &[ast::Name],
    where_clause: Option<&ast::Expr>,
    do_update: &mut BoundDoUpdate,
    resolver: &mut Resolver,
    connection: &Arc<Connection>,
    table_references: &mut TableReferences,
    row_checks: &UpsertRowChecks,
) -> crate::Result<()> {
    // The messages and the instructions below have the lowercase name.
    let table_name = table.legacy_name();

    if let Some(written_rowids_cursor_id) = ctx.written_rowids_cursor_id {
        let row_not_written = program.allocate_label();
        program.emit_insn(Insn::NotExists {
            cursor: written_rowids_cursor_id,
            rowid_reg: ctx.conflict_rowid_reg,
            target_pc: row_not_written,
        });
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: SQLITE_ERROR,
            description: CompactString::const_new(
                "ON CONFLICT DO UPDATE command cannot affect row a second time",
            ),
            on_error: crate::vdbe::insn::HaltAction::ABORT,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(row_not_written);
    }
    let num_cols = ctx.table.columns().len();
    let layout = ctx.table.column_layout()?;

    let table_ref_id = table_references
        .joined_tables()
        .first()
        .expect("upsert must have a target table")
        .internal_id;
    let current_start = program.alloc_registers(num_cols);
    let current_regs: Vec<usize> = (0..num_cols)
        .map(|i| layout.to_register(current_start, i))
        .collect();
    emit_row_from_cursor(program, ctx.table, ctx.cursor_id, &current_regs, resolver)?;

    let upsert_namespace: NamespaceRef = ctx.namespace;
    let table_btree = table.btree();
    let firing = table_btree.as_ref().map(|btree_table| {
        do_update_firing_statement(btree_table, upsert_namespace, set_column_names)
    });
    let before_update_triggers = match &firing {
        Some(firing) => resolver.triggers().of(firing, TriggerTime::Before)?,
        None => FiringTriggers::default(),
    };

    // BEFORE for index maintenance / CDC. A BEFORE UPDATE trigger can change the row on disk.
    // Then BEFORE is read again after the trigger, and CURRENT stays the row that the
    // expressions and the triggers see.
    let before_start = if ctx.cdc_table.is_none() && ctx.idx_cursors.is_empty() {
        None
    } else if before_update_triggers.is_empty() {
        Some(current_start)
    } else {
        let s = program.alloc_registers(num_cols);
        program.emit_insn(Insn::Copy {
            src_reg: current_start,
            dst_reg: s,
            extra_amount: num_cols - 1,
        });
        Some(s)
    };

    // NEW = CURRENT, then apply SET
    let new_start = program.alloc_registers(num_cols);
    program.emit_insn(Insn::Copy {
        src_reg: current_start,
        dst_reg: new_start,
        extra_amount: num_cols - 1,
    });

    let expr_current_start = current_start;

    // The DO UPDATE expressions read the conflicting row and `excluded` from
    // registers.
    let excluded_start = insertion.first_col_register();
    let rows_in_registers = [
        RowInRegisters {
            table: do_update.tables.joined_tables()[0].internal_id,
            columns_start: expr_current_start,
            rowid_reg: ctx.conflict_rowid_reg,
            keeps_collation: true,
        },
        // SQLite reads `excluded.x` from a register with no collation
        // (resolve.c lookupName, EXCLUDED_TABLE_NUMBER).
        RowInRegisters {
            table: do_update.excluded,
            columns_start: excluded_start,
            rowid_reg: insertion.key_register(),
            keeps_collation: false,
        },
    ];

    // The conflicting row must be one the role may update, or the statement
    // fails. The check comes before the WHERE below, as in PostgreSQL 18.7
    // and later, so that the WHERE never reads a row the policies hide.
    emit_row_checks(
        program,
        resolver,
        &row_checks.conflicting_row,
        table_references,
        ctx.conflict_rowid_reg,
        layout.row_registers(table.columns(), current_start, ctx.conflict_rowid_reg),
    )?;

    // WHERE on target row
    if let Some(pred) = where_clause {
        with_rows_in_registers(
            program,
            resolver,
            table,
            &rows_in_registers,
            &layout,
            |program, resolver| {
                emit_do_update_subqueries(
                    program,
                    resolver,
                    &mut do_update.subqueries,
                    SubqueryOrigin::DmlWhere,
                )?;
                translate_jump_if_not_true(
                    program,
                    Some(&do_update.tables),
                    pred,
                    ConditionKind::Operand,
                    ctx.loop_labels.row_done,
                    resolver,
                )?;
                Ok(())
            },
        )?;
    }

    let set_pairs = &do_update.assignments;
    let key_may_be_generated = resolver.facts().writes.generates_integer_primary_keys;
    let upsert_database_id = upsert_namespace.database_id;
    let rowid_changed = update_changes_key(
        table.columns(),
        set_pairs.iter().map(|(col_idx, _)| *col_idx),
        before_update_triggers.assigned_new_columns(),
    );
    let mut new_rowid_reg: Option<usize> = None;
    // The key that SET or a BEFORE trigger gives the rowid alias column, when
    // its checks wait with the other NOT NULL checks.
    let mut key_checked_later: Option<usize> = None;
    with_rows_in_registers(
        program,
        resolver,
        table,
        &rows_in_registers,
        &layout,
        |program, resolver| {
            emit_do_update_subqueries(
                program,
                resolver,
                &mut do_update.subqueries,
                SubqueryOrigin::DmlSet,
            )?;
            for (col_idx, expr) in set_pairs {
                if *col_idx == ROWID_SENTINEL {
                    let r = program.alloc_register();
                    translate_expr_no_constant_opt(
                        program,
                        Some(&do_update.tables),
                        expr,
                        r,
                        resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                    program.emit_insn(Insn::MustBeInt {
                        reg: r,
                        target_pc: None,
                    });
                    new_rowid_reg = Some(r);
                    continue;
                }
                let col = &table.columns()[*col_idx];
                let set_value_reg = layout.to_register(new_start, *col_idx);
                translate_expr_no_constant_opt(
                    program,
                    Some(&do_update.tables),
                    expr,
                    set_value_reg,
                    resolver,
                    NoConstantOptReason::RegisterReuse,
                )?;
                if !col.is_rowid_alias() {
                    continue;
                }
                // The key of the new row.
                let r = program.alloc_register();
                program.emit_insn(Insn::Copy {
                    src_reg: set_value_reg,
                    dst_reg: r,
                    extra_amount: 0,
                });
                new_rowid_reg = Some(r);
                // SQLite checks that the new key is an integer here, before its
                // BEFORE triggers. A dialect that does not make keys checks the
                // key with the NOT NULL checks of the other columns, so a BEFORE
                // trigger runs before a NULL key fails, as in PostgreSQL.
                if key_may_be_generated {
                    emit_do_update_key_checks(program, table, col, r, key_may_be_generated);
                } else {
                    key_checked_later = Some(r);
                }
            }
            Ok(())
        },
    )?;
    // A BEFORE trigger that sets the rowid alias column sets the rowid of NEW,
    // so the key of the new row needs its own register also when SET does not
    // change the key. It starts as the old key.
    if rowid_changed && new_rowid_reg.is_none() {
        let r = program.alloc_register();
        program.emit_insn(Insn::Copy {
            src_reg: ctx.conflict_rowid_reg,
            dst_reg: r,
            extra_amount: 0,
        });
        new_rowid_reg = Some(r);
        key_checked_later = Some(r);
    }

    if let Some(bt) = table.btree() {
        emit_input_conversion(
            program,
            resolver,
            &bt,
            new_start,
            &layout,
            StatementValues::of_insert(program),
        )?;
    }
    // The SET columns, and the columns that the BEFORE triggers set in NEW. The
    // row changes them as it changes the SET columns.
    let mut changed_positions: ColumnMask = set_pairs
        .iter()
        .map(|(col_idx, _)| *col_idx)
        .try_collect()?;
    changed_positions.union_with(before_update_triggers.assigned_new_columns())?;

    // Fire BEFORE UPDATE triggers. They read and change the row before its
    // checks, as in SQLite and PostgreSQL.
    let preserved_old_registers: Option<Vec<usize>> = if let Some(btree_table) = &table_btree {
        // OLD row values are in current_start registers
        let old_registers: Vec<usize> = (0..num_cols)
            .map(|i| layout.to_register(current_start, i))
            .chain(std::iter::once(ctx.conflict_rowid_reg))
            .collect();
        if !before_update_triggers.is_empty() {
            // NEW row values are in new_start registers.
            let new_rowid_for_trigger = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
            let new_ctx = DmlColumnContext::layout(
                ctx.table.columns(),
                new_start,
                new_rowid_for_trigger,
                layout.clone(),
            );
            emit_generated_columns_before_triggers(
                program,
                resolver,
                btree_table,
                &new_ctx,
                new_start,
            )?;
            let new_registers: Vec<usize> = (0..num_cols)
                .map(|i| layout.to_register(new_start, i))
                .chain(std::iter::once(new_rowid_for_trigger))
                .collect();

            let row = FiringRow::new(
                Some(new_registers),
                Some(old_registers.clone()),
                ctx.loop_labels.row_done,
            );
            let firing = firing
                .as_ref()
                .expect("a B-tree table has a firing statement");
            fire_triggers(program, resolver, firing, &before_update_triggers, &row)?;

            // BEFORE UPDATE triggers may have altered the btree, need to re-seek
            program.emit_insn(Insn::NotExists {
                cursor: ctx.cursor_id,
                rowid_reg: ctx.conflict_rowid_reg,
                target_pc: ctx.loop_labels.row_done,
            });

            // The triggers may also have changed this row, so re-read it:
            // index deletion must use the row as it is on disk now, or the
            // trigger's index entries are left behind (#8744).
            if let Some(before) = before_start {
                let before_regs: Vec<usize> = (0..num_cols)
                    .map(|i| layout.to_register(before, i))
                    .collect();
                emit_row_from_cursor(program, ctx.table, ctx.cursor_id, &before_regs, resolver)?;
            }

            // Same for the NEW image: like SQLite, columns not in the SET list
            // must keep the values the triggers wrote, while SET columns keep
            // their values computed from the pre-trigger row. Virtual columns
            // are recomputed from the refreshed base columns, below. A column
            // that a trigger sets keeps the value that the trigger gave it.
            for (i, column) in table.columns().iter().enumerate() {
                if changed_positions.get(i) || column.is_virtual_generated() {
                    continue;
                }
                emit_table_column(
                    program,
                    ctx.cursor_id,
                    table_ref_id,
                    table_references,
                    column,
                    i,
                    layout.to_register(new_start, i),
                    resolver,
                )?;
            }
            emit_generated_columns_after_before_triggers(program, resolver, btree_table, &new_ctx)?;
            let has_relevant_after_triggers = has_triggers_including_temp(
                resolver,
                upsert_namespace,
                &FiringEvent::update(btree_table, UpdatedColumns::Names(set_column_names)),
                btree_table,
                connection,
            );
            if has_relevant_after_triggers {
                // Preserve OLD registers for AFTER triggers
                let preserved: Vec<usize> = old_registers
                    .iter()
                    .map(|old_reg| {
                        let preserved_reg = program.alloc_register();
                        program.emit_insn(Insn::Copy {
                            src_reg: *old_reg,
                            dst_reg: preserved_reg,
                            extra_amount: 0,
                        });
                        preserved_reg
                    })
                    .collect();
                Some(preserved)
            } else {
                None
            }
        } else {
            // Check if we need to preserve for AFTER triggers
            let has_relevant_after_triggers = has_triggers_including_temp(
                resolver,
                upsert_namespace,
                &FiringEvent::update(btree_table, UpdatedColumns::Names(set_column_names)),
                btree_table,
                connection,
            );
            if has_relevant_after_triggers {
                Some(old_registers)
            } else {
                None
            }
        }
    } else {
        None
    };

    // As in SQLite and PostgreSQL, the NOT NULL checks of the new row come after
    // all SET values and the BEFORE UPDATE triggers, and they go through the
    // columns in the order of the table. Thus the error names the first column
    // of the table that is NULL, not the first one in the SET list. In a
    // dialect that makes keys, the SET pass above checks the key.
    for index in changed_positions
        .iter()
        .filter(|&index| index != ROWID_SENTINEL)
    {
        let col = &table.columns()[index];
        if col.is_rowid_alias() {
            if let Some(key_reg) = key_checked_later {
                emit_do_update_key_checks(program, table, col, key_reg, key_may_be_generated);
            }
            continue;
        }
        emit_set_value_notnull_check(
            program,
            table,
            col,
            layout.to_register(new_start, index),
            key_may_be_generated,
        );
    }
    // Until the row is written, the register of the rowid alias column holds
    // the key, as the registers of the other columns hold their values: the
    // keys of the indexes and the CHECK constraints below read it. A BEFORE
    // trigger sets the key in the register of the rowid.
    let rowid_alias_idx = table.columns().iter().position(|c| c.is_rowid_alias());
    let key_set_by_triggers = rowid_alias_idx
        .filter(|&alias_idx| before_update_triggers.assigned_new_columns().get(alias_idx));
    if let Some(alias_idx) = key_set_by_triggers {
        program.emit_insn(Insn::Copy {
            src_reg: new_rowid_reg.expect("a key that a trigger sets has its own register"),
            dst_reg: layout.to_register(new_start, alias_idx),
            extra_amount: 0,
        });
    }

    // Compute the generated columns of the new row from the SET values and from the
    // columns that the BEFORE triggers changed. This must happen before CHECK
    // constraints and index updates.
    compute_new_row_generated_columns(
        program,
        ctx,
        new_start,
        new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
        &layout,
        resolver,
    )?;
    emit_generated_column_notnull_checks(program, ctx, new_start, &layout);

    if let Some(bt) = table.btree() {
        if bt.is_strict {
            program.emit_insn(Insn::TypeCheck {
                start_reg: new_start,
                count: bt.columns().len(),
                check_generated: true,
                table_reference: Arc::clone(&bt),
            });
        }

        // Rows that row-level security does not let the role write fail
        // before the CHECK constraints, as in PostgreSQL.
        let rowid_reg = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
        emit_row_checks(
            program,
            resolver,
            &row_checks.updated_row,
            table_references,
            rowid_reg,
            layout.row_registers(bt.columns(), new_start, rowid_reg),
        )?;

        // Evaluate CHECK constraints on the new values
        emit_check_constraints(
            program,
            &bt.check_constraints,
            resolver,
            &bt,
            new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
            bt.columns()
                .iter()
                .enumerate()
                .map(|(idx, col)| (col, layout.to_register(new_start, idx))),
            connection,
            ast::ResolveType::Abort,
            ctx.loop_labels.row_done,
            table_references,
        )?;
    }

    let mut directly_changed_cols = collect_changed_cols(table, set_pairs);
    directly_changed_cols.union_with(before_update_triggers.assigned_new_columns())?;

    let affected_parent_fks = match (connection.foreign_keys_enabled(), table_btree.as_deref()) {
        (true, Some(table)) => {
            affected_parent_fks_for_update(resolver, table, &changed_positions, upsert_namespace)?
        }
        _ => crate::alloc::vec![],
    };
    let has_parent_fk_actions = has_post_update_fk_steps(resolver, &affected_parent_fks);
    if let Some(bt) = table.btree() {
        if connection.foreign_keys_enabled() {
            let rowid_new_reg = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
            let rowid_alias_if_changed = rowid_alias_idx.filter(|_| rowid_changed);
            let affected_cols = bt.columns_affected_by_update(
                directly_changed_cols.iter().chain(rowid_alias_if_changed),
            )?;
            emit_fk_update_checks(
                program,
                &bt,
                &affected_parent_fks,
                ctx.cursor_id,
                ctx.conflict_rowid_reg,
                new_start,
                rowid_new_reg,
                &affected_cols,
                upsert_namespace,
                resolver,
                &layout,
            )?;
        }
    }

    // Index maintenance (DELETE old key, INSERT new key), honoring
    // partial-index WHEREs. Mirroring SQLite, every UNIQUE constraint (the
    // rowid first, then each unique index) is verified against the NEW row
    // image before any index entry is touched: a constraint failure must
    // abort the statement without leaving the indexes out of sync with the
    // table (issue #6858).
    let new_rowid = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);

    // If SET changed the rowid, ensure no other row already owns the new one.
    if let Some(rnew) = new_rowid_reg {
        let ok = program.allocate_label();

        // If equal to old rowid, skip uniqueness probe
        program.emit_insn(Insn::Eq {
            lhs: rnew,
            rhs: ctx.conflict_rowid_reg,
            target_pc: ok,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });

        // If another row already has rnew -> constraint
        program.emit_insn(Insn::NotExists {
            cursor: ctx.cursor_id,
            rowid_reg: rnew,
            target_pc: ok,
        });
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
            description: compact_str::format_compact!(
                "{}.{}",
                table.name(),
                table
                    .columns()
                    .iter()
                    .find(|c| c.is_rowid_alias())
                    .map_or("rowid", |c| c.name.as_str())
            ),
            on_error: crate::vdbe::insn::HaltAction::ABORT,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(ok);
    }

    struct PendingIndexRebuild {
        idx_cid: usize,
        idx_meta: Arc<Index>,
        before_pred_reg: Option<usize>,
        new_pred_reg: Option<usize>,
        ins_start: usize,
        record_reg: usize,
    }

    let mut pending_rebuilds: Vec<PendingIndexRebuild> = Vec::new();
    if let Some(before) = before_start {
        // Pass 1: compute the NEW key for every affected index and probe the
        // unique ones for conflicts, without modifying any index yet.
        for (idx_meta, idx_cid) in &ctx.idx_cursors {
            if !upsert_index_is_affected(
                &table_references.joined_tables()[0],
                idx_meta,
                &directly_changed_cols,
                rowid_changed,
            )? {
                continue; // skip untouched index completely
            }
            let k = idx_meta.columns.len();

            let before_pred_reg = eval_partial_pred_for_row_image(
                program,
                table,
                idx_meta,
                before,
                ctx.conflict_rowid_reg,
                resolver,
                &layout,
            )?;
            let new_pred_reg = eval_partial_pred_for_row_image(
                program, table, idx_meta, new_start, new_rowid, resolver, &layout,
            )?;

            // Skip key computation and probe if NEW predicate false/NULL:
            // a key that fails the partial-index predicate is never inserted,
            // so it cannot conflict.
            let maybe_skip_probe = new_pred_reg.map(|r| {
                let lbl = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: r,
                    target_pc: lbl,
                    jump_if_null: true,
                });
                lbl
            });

            // NEW key (use NEW rowid if present)
            let ins = program.alloc_registers(k + 1);
            for (i, ic) in idx_meta.columns.iter().enumerate() {
                if let Some(expr) = idx_meta.bound_key_expr(i) {
                    emit_upsert_expr_index_value(
                        program,
                        resolver,
                        table,
                        expr,
                        new_start,
                        new_rowid,
                        ins + i,
                        &layout,
                    )?;
                } else {
                    let (ci, _) = table.get_column_by_name(&ic.name).unwrap();
                    program.emit_insn(Insn::Copy {
                        src_reg: layout.to_register(new_start, ci),
                        dst_reg: ins + i,
                        extra_amount: 0,
                    });
                }
            }
            program.emit_insn(Insn::Copy {
                src_reg: new_rowid,
                dst_reg: ins + k,
                extra_amount: 0,
            });

            let rec = program.alloc_register();
            program.emit_insn(Insn::MakeRecord {
                start_reg: to_u32(ins),
                count: to_u32(k + 1),
                dest_reg: to_u32(rec),
                index_name: Some(idx_meta.name.as_str().into()),
                affinity_str: None,
            });

            if idx_meta.unique {
                // Affinity on the key columns for the NoConflict probe
                let ok = program.allocate_label();
                let aff: CompactString = idx_meta
                    .columns
                    .iter()
                    .map(|c| {
                        c.expr.as_ref().map_or_else(
                            || {
                                table
                                    .get_column_by_name(&c.name)
                                    .map(|(_, col)| col.affinity().aff_mask())
                                    .unwrap_or('B')
                            },
                            |_| crate::vdbe::affinity::Affinity::Blob.aff_mask(),
                        )
                    })
                    .collect();

                program.emit_insn(Insn::Affinity {
                    start_reg: ins,
                    count: NonZeroUsize::new(k).unwrap(),
                    affinities: aff,
                });
                program.emit_insn(Insn::NoConflict {
                    cursor_id: *idx_cid,
                    target_pc: ok,
                    record_reg: ins,
                    num_regs: k,
                });
                let hit = program.alloc_register();
                program.emit_insn(Insn::IdxRowId {
                    cursor_id: *idx_cid,
                    dest: hit,
                });
                // A hit on the row being updated is not a conflict: its old
                // key is deleted before the new one is inserted below.
                program.emit_insn(Insn::Eq {
                    lhs: ctx.conflict_rowid_reg,
                    rhs: hit,
                    target_pc: ok,
                    flags: CmpInsFlags::default(),
                    collation: CollationSeq::for_internal_values(),
                });
                let bt = table.require_btree()?;
                let description = format_unique_violation_desc(&bt, idx_meta);
                let mut constraint_info =
                    ConstraintInfo::unique_index(ctx.namespace.id, &bt, idx_meta, ins..ins + k);
                emit_typed_constraint_values_output(
                    program,
                    resolver,
                    &bt,
                    &mut constraint_info,
                    &[],
                )?;
                let err_code = constraint_info.kind.sqlite_extended_result_code();
                program.emit_insn(Insn::Halt {
                    constraint_info: Some(Box::new(constraint_info)),
                    err_code,
                    description,
                    on_error: crate::vdbe::insn::HaltAction::ABORT,
                    description_reg: None,
                });
                program.preassign_label_to_next_insn(ok);
            }

            if let Some(lbl) = maybe_skip_probe {
                program.preassign_label_to_next_insn(lbl);
            }

            pending_rebuilds.push(PendingIndexRebuild {
                idx_cid: *idx_cid,
                idx_meta: Arc::clone(idx_meta),
                before_pred_reg,
                new_pred_reg,
                ins_start: ins,
                record_reg: rec,
            });
        }
    }

    // Build NEW table payload. An INTEGER PRIMARY KEY is stored only as the
    // rowid, with NULL in its record slot, as UPDATE writes it. From here on
    // the new rowid is read from `new_rowid`, not from this register. A row
    // that is too large gives an error, so this comes before the first write.
    if let Some(alias_idx) = rowid_alias_idx {
        program.emit_null(layout.to_register(new_start, alias_idx), None);
    }
    let record_reg = program.alloc_register();
    emit_make_record(program, table.columns().iter(), new_start, record_reg);

    if let Some(before) = before_start {
        // Pass 2: every UNIQUE constraint holds, so the index mutations can
        // no longer be interrupted by a constraint failure.
        for pending in pending_rebuilds {
            let k = pending.idx_meta.columns.len();

            // Skip delete if BEFORE predicate false/NULL
            let maybe_skip_del = pending.before_pred_reg.map(|r| {
                let lbl = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: r,
                    target_pc: lbl,
                    jump_if_null: true,
                });
                lbl
            });

            // DELETE old key
            let del = program.alloc_registers(k + 1);
            for (i, ic) in pending.idx_meta.columns.iter().enumerate() {
                if let Some(expr) = pending.idx_meta.bound_key_expr(i) {
                    emit_upsert_expr_index_value(
                        program,
                        resolver,
                        table,
                        expr,
                        before,
                        ctx.conflict_rowid_reg,
                        del + i,
                        &layout,
                    )?;
                } else {
                    let (ci, _) = table.get_column_by_name(&ic.name).unwrap();
                    program.emit_insn(Insn::Copy {
                        src_reg: layout.to_register(before, ci),
                        dst_reg: del + i,
                        extra_amount: 0,
                    });
                }
            }
            program.emit_insn(Insn::Copy {
                src_reg: ctx.conflict_rowid_reg,
                dst_reg: del + k,
                extra_amount: 0,
            });
            program.emit_insn(Insn::IdxDelete {
                start_reg: del,
                num_regs: k + 1,
                cursor_id: pending.idx_cid,
                raise_error_if_no_matching_entry: true,
            });
            if let Some(label) = maybe_skip_del {
                program.preassign_label_to_next_insn(label);
            }

            // Skip insert if NEW predicate false/NULL
            let maybe_skip_ins = pending.new_pred_reg.map(|r| {
                let lbl = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: r,
                    target_pc: lbl,
                    jump_if_null: true,
                });
                lbl
            });

            program.emit_insn(Insn::IdxInsert {
                cursor_id: pending.idx_cid,
                record_reg: pending.record_reg,
                unpacked_start: Some(pending.ins_start),
                unpacked_count: Some((k + 1) as u32),
                flags: IdxInsertFlags::new().nchange(true),
            });

            if let Some(lbl) = maybe_skip_ins {
                program.preassign_label_to_next_insn(lbl);
            }
        }
    }

    // If rowid changed, delete+insert (uniqueness of the new rowid was
    // already verified before index maintenance above)
    let cdc_before_rec = if let Some(rnew) = new_rowid_reg {
        // important: the cursor was repositioned in the earlier rowid uniqueness
        // probe via NotExists, so we need to re-seek to the row under update.
        program.emit_insn(Insn::SeekRowid {
            cursor_id: ctx.cursor_id,
            src_reg: ctx.conflict_rowid_reg,
            target_pc: ctx.loop_labels.row_done,
        });

        // Read the before image before the delete below removes it; reading
        // it after the write would return the new row instead of the old one.
        let cdc_before_rec = if ctx.cdc_table.is_some() {
            emit_cdc_full_record(
                program,
                table.columns(),
                ctx.cursor_id,
                ctx.conflict_rowid_reg,
            )?
        } else {
            None
        };

        // Now replace the row
        program.emit_insn(Insn::Delete {
            cursor_id: ctx.cursor_id,
            table_name: table_name.as_str().into(),
            is_part_of_update: true,
        });
        program.emit_insn(Insn::Insert {
            cursor: ctx.cursor_id,
            key_reg: rnew,
            record_reg,
            flag: InsertFlags::new().require_seek().update_rowid_change(),
            table_name: table_name.as_str().into(),
        });

        // MVCC AUTOINCREMENT: an ON CONFLICT DO UPDATE that moves the rowid
        // forward must advance the implicit sequence past the new rowid, just
        // like an explicit-rowid INSERT or a plain UPDATE does. The MVCC
        // allocator trusts the backing-table watermark ONLY (it never consults
        // MAX(rowid)), so without this a later AUTOINCREMENT INSERT would emit
        // a value at or below the manually-set rowid and eventually collide.
        // WAL mode is unaffected: its NewRowid path already takes the max of
        // sqlite_sequence.seq and MAX(rowid), so it skips past the new rowid
        // automatically. Mirrors the UPDATE path in emitter/update.rs.
        if table.btree().is_some_and(|bt| bt.has_autoincrement)
            && connection.mv_store_for_db(upsert_database_id).is_some()
        {
            let seq_name = crate::schema::autoincrement_sequence_name(
                &resolver.mangle_name(upsert_namespace, &table_name),
            );
            let seq = resolver
                .with_schema(upsert_database_id, |s| {
                    s.get_sequence(NamespaceId::ROOT, &seq_name).cloned()
                })
                .ok_or_else(|| {
                    crate::LimboError::InternalError(format!(
                        "missing implicit sequence for AUTOINCREMENT table \"{table_name}\""
                    ))
                })?;
            crate::translate::sequence::emit_disk_advance_past(
                program,
                resolver,
                NamespaceRef::root_of(upsert_database_id),
                &seq_name,
                &seq,
                rnew,
            )?;
        }

        cdc_before_rec
    } else {
        // Read the before image before the insert below overwrites it in place.
        let cdc_before_rec = if ctx.cdc_table.is_some() {
            emit_cdc_full_record(
                program,
                table.columns(),
                ctx.cursor_id,
                ctx.conflict_rowid_reg,
            )?
        } else {
            None
        };
        program.emit_insn(Insn::Insert {
            cursor: ctx.cursor_id,
            key_reg: ctx.conflict_rowid_reg,
            record_reg,
            flag: InsertFlags::new(),
            table_name: table_name.as_str().into(),
        });
        cdc_before_rec
    };
    emit_remember_written_rowid(
        program,
        ctx,
        new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
    );

    // CDC must capture the row right after the write above, before any FK action or AFTER
    // trigger this UPSERT fires can write further CDC rows of their own.
    if let Some((cdc_id, _)) = ctx.cdc_table {
        let new_rowid = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
        if new_rowid_reg.is_some() {
            // DELETE (before)
            emit_cdc_insns(
                program,
                resolver,
                OperationMode::DELETE,
                cdc_id,
                ctx.conflict_rowid_reg,
                cdc_before_rec,
                None,
                None,
                &table_name,
            )?;

            // INSERT (after)
            let after_rec =
                emit_cdc_patch_record(program, table, new_start, record_reg, new_rowid, &layout);
            emit_cdc_insns(
                program,
                resolver,
                OperationMode::INSERT,
                cdc_id,
                new_rowid,
                None,
                after_rec,
                None,
                &table_name,
            )?;
        } else {
            let after_rec = emit_cdc_patch_record(
                program,
                table,
                new_start,
                record_reg,
                ctx.conflict_rowid_reg,
                &layout,
            );
            emit_cdc_insns(
                program,
                resolver,
                OperationMode::UPDATE(UpdateRowSource::Normal),
                cdc_id,
                ctx.conflict_rowid_reg,
                cdc_before_rec,
                after_rec,
                None,
                &table_name,
            )?;
        }
    }

    // Fire FK actions (CASCADE, SET NULL, SET DEFAULT) and per-turn RESTRICT checks
    // for parent-side updates. This must be done after the update is complete but before AFTER triggers.
    if let Some(bt) = table.btree() {
        if has_parent_fk_actions {
            fire_fk_update_actions(
                program,
                resolver,
                bt.name.as_str(),
                ctx.conflict_rowid_reg, // old_rowid_reg
                current_start,          // old_values_start
                &layout,
                new_start,                                       // new_values_start
                new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg), // new_rowid_reg
                connection,
                upsert_namespace,
                &affected_parent_fks,
            )?;
        }
    }

    // RETURNING from NEW image + final rowid. It reads the row before the
    // AFTER triggers run, as in SQLite, so a subquery in it does not see what
    // a trigger writes.
    if !do_update.returning.columns.is_empty() {
        let final_rowid_reg = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
        emit_insert_returning_row(
            program,
            resolver,
            table_references,
            &do_update.returning.columns,
            &mut do_update.returning.subqueries,
            new_start,
            final_rowid_reg,
            ctx.returning_buffer.as_ref(),
            &layout,
        )?;
    }

    // Fire AFTER UPDATE triggers
    if let (Some(firing), Some(old_regs)) = (&firing, preserved_old_registers) {
        let after_triggers = resolver.triggers().of(firing, TriggerTime::After)?;
        if !after_triggers.is_empty() {
            let new_rowid_for_trigger = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
            let new_registers_after: Vec<usize> = (0..num_cols)
                .map(|i| layout.to_register(new_start, i))
                .chain(std::iter::once(new_rowid_for_trigger))
                .collect();
            // RAISE(IGNORE) in an AFTER trigger should only abort the trigger body.
            let after_trigger_done = program.allocate_label();
            let row_after = FiringRow::new(
                Some(new_registers_after),
                Some(old_regs),
                after_trigger_done,
            );
            fire_triggers(program, resolver, firing, &after_triggers, &row_after)?;
            program.preassign_label_to_next_insn(after_trigger_done);
        }
    }

    program.emit_insn(Insn::Goto {
        target_pc: ctx.loop_labels.row_done,
    });
    Ok(())
}

/// The DO UPDATE of an UPSERT as the statement that fires the UPDATE triggers
/// of `table`, which is in `namespace`. The statements of the triggers take
/// ABORT in place of their conflict resolution: in the DO UPDATE of an
/// UPSERT, OR IGNORE and OR REPLACE of a statement of a trigger do not
/// suppress errors.
fn do_update_firing_statement<'a>(
    table: &'a Arc<BTreeTable>,
    namespace: NamespaceRef,
    set_columns: &'a [ast::Name],
) -> FiringStatement<'a> {
    FiringStatement {
        table,
        namespace,
        event: FiringEvent::update(table, UpdatedColumns::Names(set_columns)),
        conflict_override: Some(ast::ResolveType::Abort),
    }
}

/// A row of `table` that the resolver reads from registers.
struct RowInRegisters {
    table: ast::TableInternalId,
    /// The register of the first column.
    columns_start: usize,
    rowid_reg: usize,
    /// Whether the columns keep their collation.
    keeps_collation: bool,
}

/// Runs `emit` with a fork of the resolver that reads the columns and the
/// rowid of each of `rows` from registers. A rowid alias column reads the
/// rowid register.
fn with_rows_in_registers(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Table,
    rows: &[RowInRegisters],
    layout: &ColumnLayout,
    emit: impl FnOnce(&mut ProgramBuilder, &mut Resolver) -> crate::Result<()>,
) -> crate::Result<()> {
    let mut resolver = resolver.fork_with_expr_cache();
    resolver.enable_expr_to_reg_cache();
    for &RowInRegisters {
        table: table_id,
        columns_start,
        rowid_reg,
        keeps_collation,
    } in rows
    {
        resolver.cache_expr_reg(
            Cow::Owned(ast::Expr::RowId {
                database: None,
                table: table_id,
            }),
            rowid_reg,
        );
        for (i, (column, reg)) in layout
            .row_registers(table.columns(), columns_start, rowid_reg)
            .enumerate()
        {
            let expr = ast::Expr::Column {
                database: None,
                table: table_id,
                column: i,
                is_rowid_alias: column.is_rowid_alias(),
            };
            resolver.cache_expr_reg(Cow::Owned(expr), reg);
            if !keeps_collation && !column.is_rowid_alias() {
                let mut register_column = RegisterColumn::table_column(column);
                register_column.collation = None;
                resolver.register_columns_mut().insert(reg, register_column);
            }
        }
    }
    emit(program, &mut resolver)
}

/// Emits the subqueries of `origin`, the DO UPDATE SET values or its WHERE. A
/// subquery sees the conflicting row as it was before the update. As in
/// SQLite, a subquery that reads that row or `excluded` runs for every
/// conflicting row, and any other runs once, at the first conflict.
fn emit_do_update_subqueries(
    program: &mut ProgramBuilder,
    resolver: &mut Resolver,
    subqueries: &mut [NonFromClauseSubquery],
    origin: SubqueryOrigin,
) -> crate::Result<()> {
    for subquery in subqueries.iter_mut().filter(|s| s.origin == origin) {
        let plan = subquery.consume_plan(EvalAt::Loop(0));
        emit_non_from_clause_subquery(
            program,
            resolver,
            *plan,
            &subquery.query_type,
            subquery.correlated,
        )?;
    }
    Ok(())
}

/// Checks the key of the new row in `key_reg`, the value that DO UPDATE sets in
/// `key_column`: in a dialect that does not make keys, that it is not NULL, and
/// then that it is an integer.
fn emit_do_update_key_checks(
    program: &mut ProgramBuilder,
    table: &Table,
    key_column: &Column,
    key_reg: usize,
    key_may_be_generated: bool,
) {
    emit_set_value_notnull_check(program, table, key_column, key_reg, key_may_be_generated);
    program.emit_insn(Insn::MustBeInt {
        reg: key_reg,
        target_pc: None,
    });
}

/// SQLite runs the UPDATE of a DO UPDATE with ABORT whatever the statement's
/// OR clause is (`sqlite3UpsertDoUpdate` passes `OE_Abort`), so its constraint
/// Halts carry no action.
fn emit_set_value_notnull_check(
    program: &mut ProgramBuilder,
    table: &Table,
    column: &Column,
    set_value_reg: usize,
    key_may_be_generated: bool,
) {
    if column.notnull() && (!column.is_rowid_alias() || !key_may_be_generated) {
        program.emit_insn(Insn::HaltIfNull {
            constraint_info: Some(Box::new(ConstraintInfo::not_null(
                table.name(),
                column.name.as_str(),
            ))),
            target_reg: set_value_reg,
            err_code: SQLITE_CONSTRAINT_NOTNULL,
            description: compact_str::format_compact!("{}.{}", table.name(), column.name),
            on_error: crate::error::ErrorAction::Abort,
        });
    }
}

fn compute_new_row_generated_columns(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    new_start: usize,
    rowid_reg: usize,
    layout: &ColumnLayout,
    resolver: &Resolver,
) -> crate::Result<()> {
    if !ctx.table.has_generated_columns() {
        return Ok(());
    }
    let dml_ctx =
        DmlColumnContext::layout(ctx.table.columns(), new_start, rowid_reg, layout.clone());
    compute_generated_columns(
        program,
        &ctx.table.columns_topo_sort()?,
        &dml_ctx,
        resolver,
        ctx.table,
    )
}

fn emit_generated_column_notnull_checks(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    new_start: usize,
    layout: &ColumnLayout,
) {
    for (idx, column) in ctx.table.columns().iter().enumerate() {
        if !column.is_generated() || !column.notnull() {
            continue;
        }
        program.emit_insn(Insn::HaltIfNull {
            constraint_info: Some(Box::new(ConstraintInfo::not_null(
                ctx.table.name.as_str(),
                column.name.as_str(),
            ))),
            target_reg: layout.to_register(new_start, idx),
            err_code: SQLITE_CONSTRAINT_NOTNULL,
            description: compact_str::format_compact!(
                "{}.{}",
                ctx.table.name.as_str(),
                column.name.as_str()
            ),
            on_error: crate::error::ErrorAction::Abort,
        });
    }
}

/// Normalize the `SET` clause into `(column_index, Expr)` pairs using table layout.
///
/// Supports multi-target row-value SETs: `SET (a, b) = (expr1, expr2)` and
/// `SET (a, b) = (SELECT ...)`, whose subquery is bound already.
/// Enforces same number of column names and RHS values.
/// If the same column is assigned multiple times, the last assignment wins.
fn collect_set_clauses_for_upsert(
    table: &Table,
    set_items: &[ast::Set],
    resolver: &Resolver,
) -> crate::Result<Vec<(usize, Box<ast::Expr>)>> {
    let rules = resolver.schema().ident_rules();
    let lookup: HashMap<String, usize> = table
        .columns()
        .iter()
        .enumerate()
        .map(|(i, c)| (rules.key(&c.name).into_owned(), i))
        .collect();

    let mut out: Vec<(usize, Box<ast::Expr>)> = vec![];

    for set in set_items {
        let values = split_update_set_values(
            set.expr.clone(),
            set.col_names.len(),
            &*resolver.catalog.dialect,
        )?;
        for (cn, mut e) in set.col_names.iter().zip(values) {
            let ident = normalize_ident(resolver.schema().ident_rules(), cn.as_str());
            let idx = match lookup.get(&ident) {
                Some(idx) => {
                    let col = &table.columns()[*idx];
                    col.ensure_not_generated("UPDATE", cn.as_str())?;
                    col.ensure_update_value_allowed(&e, cn.as_str())?;
                    if matches!(e.as_ref(), ast::Expr::Default) {
                        e = column_default_expr(col, resolver)?;
                    }
                    *idx
                }
                None => match rowid_name_column_index(&*resolver.catalog.dialect, table, &ident) {
                    Some(idx) => idx,
                    None => {
                        return Err(resolver.catalog.dialect.refusal_error(
                            Refusal::MissingUpsertColumn {
                                table,
                                column: cn.as_str(),
                            },
                        ))
                    }
                },
            };
            if let Some(existing) = out.iter_mut().find(|(i, _)| *i == idx) {
                existing.1 = e;
            } else {
                out.push((idx, e));
            }
        }
    }
    Ok(out)
}

fn eval_partial_pred_for_row_image(
    prg: &mut ProgramBuilder,
    table: &Table,
    idx: &Index,
    row_start: usize, // base of CURRENT or NEW image
    rowid_reg: usize, // rowid for that image
    resolver: &Resolver,
    layout: &ColumnLayout,
) -> crate::Result<Option<usize>> {
    let Some(expr) = idx.bound_where_clause() else {
        return Ok(None);
    };
    let bt = table.require_btree()?;
    let r = prg.alloc_register();
    crate::translate::expr::emit_dml_partial_index_where(
        prg,
        resolver,
        expr,
        layout.row_registers(table.columns(), row_start, rowid_reg),
        rowid_reg,
        &bt,
        r,
    )?;
    Ok(Some(r))
}

#[expect(clippy::too_many_arguments)]
fn emit_upsert_expr_index_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Table,
    expr: &ast::Expr,
    row_start: usize,
    rowid_reg: usize,
    dest_reg: usize,
    layout: &ColumnLayout,
) -> crate::Result<()> {
    let bt = table.require_btree()?;
    crate::translate::expr::emit_dml_expr_index_value(
        program,
        resolver,
        expr,
        layout.row_registers(table.columns(), row_start, rowid_reg),
        rowid_reg,
        &bt,
        dest_reg,
    )?;
    Ok(())
}
