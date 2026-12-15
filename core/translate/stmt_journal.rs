//! Statement journal flag analysis (`is_multi_write` / `may_abort`).
//!
//! Inside an explicit transaction (BEGIN...COMMIT), each statement runs within
//! the larger transaction. If a statement partially completes and then aborts
//! (e.g. a UNIQUE constraint violation on the third row of a multi-row INSERT),
//! the partial writes must be rolled back without discarding the entire
//! transaction. SQLite solves this with a "statement journal" (subjournal): a
//! savepoint taken at the start of each statement, rolled back on abort.
//!
//! Statement journals are expensive, so SQLite skips them when provably
//! unnecessary. The condition is: `usesStmtJournal = isMultiWrite && mayAbort`.
//!
//! - **isMultiWrite**: the statement may modify more than one row (or more than
//!   one table, e.g. FK counter + data table). A single-row write is atomic —
//!   either all writes happen or none do — so no partial state to roll back.
//!
//! - **mayAbort**: the statement may fail mid-execution with an ABORT (e.g.
//!   constraint violation, FK violation, RAISE(ABORT) in a trigger). If a
//!   multi-write statement can never abort, partial rollback is moot. The
//!   analysis here covers the statement's own constraints; the program
//!   builder adds function calls, halts that raise an ABORT error (such as
//!   RAISE(ABORT) or a window frame offset check) and trigger bodies that
//!   may abort as it emits them (`ProgramBuilder::abort_behavior`).
//!
//! `is_multi_write` defaults to `true` (conservative). Each DML translate
//! path calls into this module to set it to `false` when safe. A statement
//! can abort unless this module proves that it cannot: the analysis of an
//! INSERT, UPDATE or DELETE returns a [CannotAbortProof] when it finds no
//! case that can abort, and a SELECT gets one because it writes no rows. The
//! translation of each statement returns its proof, and `translate_statement`
//! marks a statement that has none. So a path that skips the analysis costs
//! a statement journal, never the rows that an error leaves behind.

use crate::ast::{ResolveType, TriggerEvent};
use crate::namespace::NamespaceRef;
use crate::translate::emitter::Resolver;
use crate::translate::plan::{ColumnMask, DeletePlan, DmlSafetyReason, UpdatePlan};
use crate::translate::trigger_exec::{has_triggers_including_temp, UpdatedColumns};
use crate::vdbe::builder::ProgramBuilder;
use crate::{sync::Arc, Connection, Result};

/// The proof that this module found that a statement cannot abort by
/// itself. Its field is private, so only this module can make one: a path
/// that skips the analysis cannot claim that its statement cannot abort. The
/// proof does not undo a mark: code of the statement that can abort, such
/// as a function call, still reports it.
pub(crate) struct CannotAbortProof(());

/// The proof for a SELECT: it writes no rows, so an error leaves no rows
/// behind. A function that writes, such as `nextval()`, marks the program
/// itself.
pub(crate) fn select_cannot_abort() -> CannotAbortProof {
    CannotAbortProof(())
}

/// Check whether any DDL-level constraint (IPK or index) uses REPLACE.
pub(crate) fn any_index_or_ipk_has_replace(
    rowid_alias_conflict: Option<ResolveType>,
    mut indexes: impl Iterator<Item = Option<ResolveType>>,
) -> bool {
    rowid_alias_conflict == Some(ResolveType::Replace)
        || indexes.any(|oc| oc == Some(ResolveType::Replace))
}

/// Check whether any constraint's effective resolution is REPLACE.
///
/// When a statement-level override exists, only the statement conflict mode matters.
/// Otherwise, both the PK's DDL mode and each index's DDL mode are checked.
pub(crate) fn any_effective_replace(
    has_statement_conflict: bool,
    statement_conflict: ResolveType,
    rowid_alias_conflict: Option<ResolveType>,
    indexes: impl Iterator<Item = Option<ResolveType>>,
) -> bool {
    if has_statement_conflict {
        matches!(statement_conflict, ResolveType::Replace)
    } else {
        any_index_or_ipk_has_replace(rowid_alias_conflict, indexes)
    }
}

/// Returns true if foreign key constraints are on and the table is the child or
/// the parent of a foreign key (what sqlite3FkRequired returns for a DELETE).
pub(crate) fn table_has_fks(
    connection: &crate::Connection,
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
) -> bool {
    connection.foreign_keys_enabled()
        && resolver.with_schema(namespace.database_id, |s| {
            s.has_foreign_keys(namespace.id, table_name)
        })
}

/// Check whether a table has dependent incremental materialized views.
/// Maintaining them evaluates the view's expressions after the base-table
/// write, so an expression error strikes mid-statement and the statement
/// needs a savepoint, like a trigger body does.
fn table_has_materialized_views(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
) -> bool {
    resolver.with_schema(namespace.database_id, |s| {
        !s.get_dependent_materialized_views(namespace.id, table_name)
            .is_empty()
    })
}

/// Check whether any of the given indexes uses an index method (vector, FTS).
/// A method can reject a value after the statement already removed or wrote
/// other entries for the row, so the statement needs a savepoint to keep the
/// row and its index entries consistent.
fn any_index_method<'a>(mut indexes: impl Iterator<Item = &'a Arc<crate::schema::Index>>) -> bool {
    indexes.any(|index| index.index_method.is_some())
}

/// Determine whether any constraint's effective resolution can trigger an
/// ABORT. Each constraint has an effective resolution mode — either the
/// statement-level override (when present) or its DDL-level mode (defaulting
/// to ABORT). A constraint can cause an ABORT when:
///
/// - Its effective mode is ABORT and it has any checkable constraint
///   (NOT NULL, CHECK, UNIQUE).
/// - Its effective mode is REPLACE and the table has NOT NULL or CHECK
///   constraints, because REPLACE falls back to ABORT for those.
///
/// IGNORE and FAIL never trigger statement-level ABORT.
/// Each index is represented as `(on_conflict, is_unique)`.
pub(crate) fn constraint_may_abort(
    has_statement_conflict: bool,
    statement_conflict: ResolveType,
    rowid_alias_conflict: Option<ResolveType>,
    mut indexes: impl Iterator<Item = (Option<ResolveType>, bool)>,
    has_notnull: bool,
    has_check: bool,
    has_unique: bool,
) -> bool {
    if has_statement_conflict {
        // Statement-level override applies uniformly to all constraints.
        return match statement_conflict {
            ResolveType::Abort => has_notnull || has_check || has_unique,
            ResolveType::Replace => has_notnull || has_check, // UNIQUE conflict gets replaced, not aborted.
            _ => false, // IGNORE, FAIL, ROLLBACK don't need statement journal
        };
    }
    // No statement-level override — each constraint uses its DDL-level mode.
    let pk_mode = rowid_alias_conflict.unwrap_or(ResolveType::Abort);
    let pk_aborts = match pk_mode {
        ResolveType::Abort => has_unique, // PK is a unique constraint
        ResolveType::Replace => false,    // PK REPLACE doesn't fall back for unique
        _ => false,
    };
    let idx_aborts = indexes.any(|(on_conflict, unique)| {
        let mode = on_conflict.unwrap_or(ResolveType::Abort);
        match mode {
            ResolveType::Abort => unique, // only unique indexes can conflict
            ResolveType::Replace => has_notnull || has_check,
            _ => false,
        }
    });
    // Default ABORT applies to NOT NULL and CHECK (they aren't per-index).
    let default_aborts = has_notnull || has_check;
    pk_aborts || idx_aborts || default_aborts
}

/// Sets multi_write for an INSERT, and returns the proof that the INSERT
/// cannot abort, when the analysis finds no case that can abort.
///
/// Constraint analysis (any_replace, constraint_may_abort) is computed internally
/// from the table schema and resolver. The caller provides INSERT-specific flags
/// that come from the emitter's own analysis.
#[expect(clippy::too_many_arguments)]
pub(crate) fn set_insert_stmt_journal_flags(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &crate::schema::BTreeTable,
    has_statement_conflict: bool,
    statement_conflict: ResolveType,
    inserting_multiple_rows: bool,
    has_triggers: bool,
    has_returning: bool,
    has_fks: bool,
    has_upsert: bool,
    has_upsert_do_update: bool,
    has_autoincrement: bool,
    notnull_col_exists: bool,
    has_unique: bool,
) -> Option<CannotAbortProof> {
    let (index_modes, has_index_method): (Vec<(Option<ResolveType>, bool)>, bool) = resolver
        .with_schema(namespace.database_id, |s| {
            (
                s.get_indices(namespace.id, table.name.as_str())
                    .map(|idx| (idx.on_conflict, idx.unique))
                    .collect(),
                s.get_indices(namespace.id, table.name.as_str())
                    .any(|idx| idx.index_method.is_some()),
            )
        });
    let any_replace = any_effective_replace(
        has_statement_conflict,
        statement_conflict,
        table.rowid_alias_conflict_clause,
        index_modes.iter().map(|(oc, _)| *oc),
    );
    let has_materialized_views =
        table_has_materialized_views(resolver, namespace, table.name.as_str());
    let has_check = !table.check_constraints.is_empty();
    // Multi-row AUTOINCREMENT inserts taint `may_abort` even when no
    // constraint clause is declared on the table: `op_sequence_compute_next`
    // returns `LimboError::DatabaseFull` on rowid exhaustion, and a second
    // row that exhausts mid-statement must not leak the first row's
    // table write past the next COMMIT — that breaks SQLite's
    // per-statement atomicity contract. Single-row AUTOINCREMENT
    // inserts do not need this because there is no prior row in the
    // outer-tx write_set to roll back.
    let autoinc_may_abort_multi_row = has_autoincrement && inserting_multiple_rows;
    // A DO UPDATE arm always runs with ABORT semantics, regardless of the
    // statement-level conflict clause (SQLite hardcodes OE_Abort for the
    // UPDATE inside an upsert). The arm re-checks the conflict target's
    // UNIQUE constraint (and any other constraints touched by SET), so it
    // can always fail mid-statement and must be undoable via a statement
    // journal — even when e.g. INSERT OR REPLACE alone would never abort.
    // RETURNING evaluates its expressions after the row is written, so an
    // expression error strikes mid-statement; the statement needs a savepoint
    // to undo the row. SQLite gets the same effect because it implements
    // RETURNING as an internal trigger.
    // A trigger body that may abort marks the builder when it is compiled
    // (see ProgramBuilder::mark_may_abort), so triggers are not listed here.
    let may_abort = has_returning
        || has_materialized_views
        || has_index_method
        || has_fks
        || autoinc_may_abort_multi_row
        || has_upsert_do_update
        || constraint_may_abort(
            has_statement_conflict,
            statement_conflict,
            table.rowid_alias_conflict_clause,
            index_modes.into_iter(),
            notnull_col_exists,
            has_check,
            has_unique,
        );

    // UPSERT is multi-write because DO UPDATE modifies an existing row.
    // AUTOINCREMENT is multi-write because sqlite_sequence is updated before constraint checks.
    if !inserting_multiple_rows
        && !has_triggers
        && !has_returning
        && !has_materialized_views
        && !has_index_method
        && !any_replace
        && !has_upsert
        && !has_autoincrement
    {
        program.set_multi_write(false);
    }
    (!may_abort).then_some(CannotAbortProof(()))
}

/// Sets multi_write for an UPDATE, and returns the proof that the UPDATE
/// cannot abort, when the analysis finds no case that can abort.
pub(crate) fn set_update_stmt_journal_flags(
    program: &mut ProgramBuilder,
    plan: &UpdatePlan,
    resolver: &Resolver,
    connection: &crate::sync::Arc<crate::Connection>,
) -> Result<Option<CannotAbortProof>> {
    use crate::alloc::*;
    let target_table = &plan.target_table;
    let Some(btree_table) = target_table.btree() else {
        // No proof: the module of a virtual table can fail on each row, as
        // SQLite's updateVirtualTable() expects when it calls
        // sqlite3MayAbort().
        return Ok(None);
    };
    let namespace = target_table.namespace;

    let updated_cols: ColumnMask = plan
        .set_clauses
        .iter()
        .map(|set_clause| set_clause.column_index)
        .try_collect()?;
    let has_triggers = has_triggers_including_temp(
        resolver,
        namespace,
        TriggerEvent::Update,
        Some(UpdatedColumns::SetClauses(&plan.set_clauses)),
        &btree_table,
        connection,
    );
    let has_fks = table_has_fks(connection, resolver, namespace, &btree_table.name.key());

    let or_conflict = plan.or_conflict.unwrap_or(ResolveType::Abort);
    let has_statement_conflict = plan.or_conflict.is_some();

    let any_replace = any_effective_replace(
        has_statement_conflict,
        or_conflict,
        btree_table.rowid_alias_conflict_clause,
        plan.indexes_to_update.iter().map(|idx| idx.on_conflict),
    );

    // Ephemeral tables (used for key mutation / Halloween protection) always scan all
    // collected rows, so affects_max_1_row() returns false — multi_write stays true.
    let has_returning = plan.returning.as_ref().is_some_and(|r| !r.is_empty());
    let has_materialized_views =
        table_has_materialized_views(resolver, namespace, btree_table.name.as_str());
    let has_index_method = any_index_method(plan.indexes_to_update.iter());
    let is_single_row = target_table.op.affects_max_1_row();
    if is_single_row
        && !has_triggers
        && !has_returning
        && !has_materialized_views
        && !has_index_method
        && !any_replace
        && !has_fks
    {
        program.set_multi_write(false);
    }

    let affected_cols = btree_table.columns_affected_by_update(&updated_cols)?;
    let has_notnull_cols = affected_cols.iter().any(|column_index| {
        btree_table
            .columns()
            .get(column_index)
            .is_some_and(|c| c.notnull() && !c.is_rowid_alias())
    });
    let has_check = !btree_table.check_constraints.is_empty();
    let updates_rowid = affected_cols.iter().any(|column_index| {
        column_index == crate::schema::ROWID_SENTINEL
            || btree_table
                .columns()
                .get(column_index)
                .is_some_and(|c| c.is_rowid_alias())
    });
    let has_unique = updates_rowid
        || !btree_table.unique_sets.is_empty()
        || plan.indexes_to_update.iter().any(|idx| idx.unique);

    // RETURNING evaluates after the row write, and triggers mark the builder
    // themselves; see set_insert_stmt_journal_flags.
    let may_abort = has_returning
        || has_materialized_views
        || has_index_method
        || has_fks
        || constraint_may_abort(
            has_statement_conflict,
            or_conflict,
            btree_table.rowid_alias_conflict_clause,
            plan.indexes_to_update
                .iter()
                .map(|idx| (idx.on_conflict, idx.unique)),
            has_notnull_cols,
            has_check,
            has_unique,
        );
    Ok((!may_abort).then_some(CannotAbortProof(())))
}

/// Whether an UPDATE checks a foreign key: it assigns a child key column of the table,
/// or it may change a parent key that another table references (sqlite3FkRequired).
pub(crate) fn update_checks_fks(
    connection: &Connection,
    resolver: &Resolver,
    plan: &UpdatePlan,
    btree_table: &crate::schema::BTreeTable,
    updated_cols: &ColumnMask,
) -> Result<bool> {
    if !connection.foreign_keys_enabled() {
        return Ok(false);
    }
    let affected_cols = btree_table.columns_affected_by_update(updated_cols)?;
    if btree_table
        .foreign_keys
        .iter()
        .any(|fk| fk.child_key_assigned(btree_table, &affected_cols))
    {
        return Ok(true);
    }
    let parent_fks = crate::translate::fkeys::affected_parent_fks_for_update(
        resolver,
        btree_table,
        updated_cols,
        plan.target_table.namespace,
    )?;
    Ok(!parent_fks.is_empty())
}

/// Sets multi_write for a DELETE, and returns the proof that the DELETE
/// cannot abort, when the analysis finds no case that can abort.
pub(super) fn set_delete_stmt_journal_flags(
    program: &mut ProgramBuilder,
    plan: &DeletePlan,
    resolver: &Resolver,
) -> Result<Option<CannotAbortProof>> {
    let Some(target_table) = plan.table_references.joined_tables().first() else {
        crate::bail_parse_error!("DELETE should have one target table");
    };
    let Some(btree_table) = target_table.btree() else {
        // No proof: the module of a virtual table can fail on each row, as
        // SQLite's sqlite3DeleteFrom() expects when it calls
        // sqlite3MayAbort().
        return Ok(None);
    };
    let has_triggers = plan.safety.reasons.contains(&DmlSafetyReason::Trigger);
    let has_fks = plan.checks_fks;

    // After rowset rewriting (for triggers/safety), the target table op is reset to a
    // Scan, so affects_max_1_row correctly returns false — no false optimization.
    let has_returning = !plan.result_columns.is_empty();
    let has_materialized_views =
        table_has_materialized_views(resolver, target_table.namespace, btree_table.name.as_str());
    let has_index_method = any_index_method(plan.indexes.iter());
    let is_single_row = target_table.op.affects_max_1_row();
    if is_single_row
        && !has_triggers
        && !has_returning
        && !has_materialized_views
        && !has_index_method
        && !has_fks
    {
        program.set_multi_write(false);
    }

    // DELETE has no ON CONFLICT clause, so NOT NULL/CHECK/UNIQUE don't apply —
    // only FK violations, a RETURNING expression, or materialized-view
    // maintenance (both evaluated after the row is deleted) can abort. A
    // trigger body that may abort marks the builder itself.
    let may_abort = has_returning || has_materialized_views || has_index_method || has_fks;
    Ok((!may_abort).then_some(CannotAbortProof(())))
}
