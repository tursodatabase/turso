use crate::ast::{self, Expr, QualifiedName, RefAct, ResultColumn, With};
use crate::error::SQLITE_ERROR;
use crate::namespace::NamespaceRef;
use crate::schema::{BTreeTable, ResolvedFkRef, Table};
use crate::security::permission::Object;
use crate::security::policy::Command;
use crate::sync::Arc;
use crate::translate::emitter::delete::{delete_fires_triggers, indexes_written_by_delete};
use crate::translate::emitter::{emit_program, Resolver};
use crate::translate::expand::CteScope;
use crate::translate::expr::{BindScope, QueryBindContext};
use crate::translate::fkeys::{emit_fk_restrict_halt, open_read_table};
use crate::translate::optimizer::optimize_plan;
use crate::translate::plan::{
    DeletePlan, DmlSafety, DmlSafetyReason, IterationDirection, JoinOrderMember, NameSource,
    Operation, Plan, QueryDestination, ResultSetColumn, Scan, Search, SelectPlan, SubqueryOrigin,
};
use crate::translate::planner::parse_where;
use crate::translate::stmt_journal::table_has_fks;
use crate::translate::subquery::{bind_returning, plan_select_arm, BoundReturning};
use crate::translate::{roles, row_security};
use crate::util::normalize_ident;
use crate::vdbe::builder::{DroppedTableIndexes, ProgramBuilder, ProgramBuilderOpts};
use crate::vdbe::insn::{DeferredFkCounter, FkCounterKind, Insn};
use crate::Result;
use compact_str::CompactString;

use super::plan::{ColumnUsedMask, JoinedTable, TableReferences};

// validate the delete statment, returning the underlying table if validation passes
fn validate_delete(
    resolver: &Resolver,
    tbl_name: &str,
    qualified_name: &QualifiedName,
    namespace: NamespaceRef,
    in_trigger: bool,
    connection: &Arc<crate::Connection>,
) -> Result<Arc<Table>> {
    // Check if this is a system table that should be protected from direct writes
    if !connection.is_nested_stmt()
        && !connection.is_mvcc_bootstrap_connection()
        && !crate::schema::allow_user_dml(tbl_name)
    {
        crate::bail_parse_error!("table {tbl_name} may not be modified");
    }
    if resolver.table_overlay(namespace, tbl_name).is_some() {
        crate::bail_parse_error!("table {tbl_name} may not be modified");
    }
    let table = match resolver.with_schema(namespace.database_id, |s| {
        s.get_table(namespace.id, tbl_name)
    }) {
        Some(table) => table,
        None => {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::MissingRelation {
                    name: &crate::util::table_name_for_error(qualified_name),
                },
            ))
        }
    };
    if in_trigger && table.virtual_table().is_some() {
        crate::bail_parse_error!("unsafe use of virtual table \"{}\"", tbl_name);
    }
    if table.btree().is_some_and(|bt| !bt.has_rowid) {
        crate::bail_parse_error!("DELETE from WITHOUT ROWID tables is not supported");
    }

    // Check if this is a materialized view. Must look up the schema of the
    // table's own database: a table in an attached database can share a name
    // with a materialized view in a different database.
    if resolver.with_schema(namespace.database_id, |s| {
        s.is_materialized_view(namespace.id, tbl_name)
    }) {
        crate::bail_parse_error!("cannot modify materialized view {}", tbl_name);
    }

    // Check if this table has any incompatible dependent views
    resolver.with_schema(namespace.database_id, |s| s.with_incompatible_dependent_views(namespace.id, tbl_name, |views| {
    if !views.is_empty() {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        crate::bail_parse_error!(
            "Cannot DELETE from table '{tbl_name}' because it has incompatible dependent materialized view(s): {}. \n\
             These views were created with a different DBSP version than the current version ({DBSP_CIRCUIT_VERSION}). \n\
             Please DROP and recreate the view(s) before modifying this table.",
            views.iter().map(|view| view.as_str()).collect::<Vec<_>>().join(", "),
        );
    }
    // Pins the closure's error type: bail_parse_error! is polymorphic over
    // boxed and unboxed LimboError since the InsnResult migration.
    Ok::<(), crate::LimboError>(())
    }))?;
    Ok(table)
}

pub(super) struct BoundDelete {
    pub(super) tables: TableReferences,
    predicates: Vec<super::plan::WhereTerm>,
    where_subqueries: Vec<super::plan::NonFromClauseSubquery>,
    pub(super) returning: BoundReturning,
    command: Command,
    has_where_clause: bool,
}

#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
pub(super) fn bind_delete(
    tbl_name: &QualifiedName,
    resolver: &Resolver,
    where_clause: Option<Box<Expr>>,
    returning: Vec<ResultColumn>,
    indexed: Option<crate::ast::Indexed>,
    with: Option<With>,
    truncate: bool,
    binder: &mut super::bind::BindContext<'_>,
    connection: &Arc<crate::Connection>,
    root: &BindScope,
) -> Result<BoundDelete> {
    let (privilege, command) = if truncate {
        (ast::Privilege::Truncate, Command::Truncate)
    } else {
        (ast::Privilege::Delete, Command::Delete)
    };
    let namespace = resolver.resolve_queried_table(tbl_name)?;

    let normalized_table_name =
        normalize_ident(resolver.schema().ident_rules(), tbl_name.name.as_str());
    let table = validate_delete(
        resolver,
        &normalized_table_name,
        tbl_name,
        namespace,
        binder.in_trigger,
        connection,
    )?;

    let cte_scope = with
        .map(|with| CteScope::new(with, None, &[], resolver, binder))
        .transpose()?;
    let scope = BindScope {
        ctes: cte_scope.as_ref(),
        ..*root
    };
    let mut bound = bind_delete_clauses(
        binder,
        resolver,
        tbl_name,
        table,
        where_clause,
        returning,
        indexed,
        &scope,
        connection,
        namespace,
        command,
    )?;

    let target = &bound.tables.joined_tables()[0];
    let mut reads_target_columns = roles::columns_read_of(
        &resolver.typing,
        target.internal_id,
        bound.predicates.iter().map(|term| &term.expr),
        &bound.where_subqueries,
    )?;
    reads_target_columns.add(&roles::columns_read_of(
        &resolver.typing,
        target.internal_id,
        bound.returning.columns.iter().map(|column| &column.expr),
        &bound.returning.subqueries,
    )?)?;
    let lowercase_name = target.table.legacy_name_ref();
    roles::require_write_privileges(
        resolver,
        target.namespace,
        &lowercase_name,
        target.table.columns(),
        privilege,
        Vec::new,
        &reads_target_columns,
    );

    if truncate {
        // PostgreSQL checks the privilege first, so the refusal of a removal does not tell a role
        // without it which table has a foreign key to this one.
        roles::check_privilege(
            resolver,
            connection,
            target.namespace,
            &lowercase_name,
            ast::Privilege::Truncate,
            || Object::Table(lowercase_name.to_string()),
        )?;
        connection.dialect().checks().check_removal(
            connection,
            target.namespace,
            crate::dialect::Removal::AllRows(&lowercase_name),
        )?;
    }

    let mut commands = vec![command];
    if reads_target_columns.any() {
        commands.push(Command::Select);
    }
    row_security::filter_rows(&commands, &mut bound.tables, resolver)?;
    Ok(bound)
}

pub(super) fn plan_delete(
    bound: BoundDelete,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let target = &bound.tables.joined_tables()[0];
    program.begin_write_on_database(target.namespace.database_id, resolver)?;
    roles::hide_constraint_values_from_role_without_select(
        program,
        resolver,
        connection,
        target.namespace,
        &target.table.legacy_name_ref(),
    );
    let mut delete_plan = prepare_delete_plan(program, resolver, bound, connection)?;
    if let Plan::Delete(delete) = &mut delete_plan {
        // The WHERE subqueries read their policy values before the target
        // does. A policy can observe the order through nextval().
        let (tables, predicates) = if let Some(rowset) = &mut delete.rowset_plan {
            plan_select_arm(program, rowset, resolver)?;
            (&mut rowset.table_references, &mut rowset.where_clause)
        } else {
            (&mut delete.table_references, &mut delete.where_clause)
        };
        row_security::plan_filters(program, tables, predicates, resolver)?;
    }
    optimize_delete_plan(program, &mut delete_plan, resolver, connection)?;
    let Plan::Delete(ref delete) = delete_plan else {
        panic!("delete_plan is not a DeletePlan");
    };

    super::stmt_journal::set_delete_stmt_journal_flags(program, delete, resolver)?;
    let opts = ProgramBuilderOpts::new(1, estimate_num_instructions(delete), 0);
    program.extend(&opts);
    Ok(delete_plan)
}

/// Emits the DELETE of every row of `table` that DROP TABLE runs when foreign
/// keys are on, as SQLite's `sqlite3FkDropTable` does. A dialect that runs no
/// foreign key actions on table removal gets no DELETE
/// ([crate::dialect::ForeignKeyFacts::table_removal_runs_actions]). The
/// statement fails if an immediate violation remains, before DROP TABLE
/// changes the schema.
///
/// The DELETE needs no privilege on the table and no row-level security
/// policy limits it, because the rows go away with the table.
pub(super) fn emit_delete_of_dropped_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    tbl_name: &QualifiedName,
    table: &Arc<Table>,
    namespace: NamespaceRef,
) -> Result<()> {
    if !connection.foreign_keys_enabled()
        || !connection
            .dialect()
            .facts()
            .foreign_keys
            .table_removal_runs_actions
    {
        return Ok(());
    }

    let Some(btree) = table.btree() else {
        return Ok(());
    };

    let is_referenced = resolver.with_schema(namespace.database_id, |s| {
        s.any_resolved_fks_referencing(namespace.id, btree.name.as_str())
    });

    // When no key references the table, its rows matter only for the
    // violations of its own keys, which go away with the rows. Only a key
    // that counts in a counter of the transaction can have violations when a
    // statement starts.
    let has_deferred_key = btree
        .foreign_keys
        .iter()
        .any(|fk| matches!(resolver.fk_counter(fk), FkCounterKind::Transaction(_)));

    if !is_referenced && !has_deferred_key {
        return Ok(());
    }

    if !btree.has_rowid {
        // DELETE does not support WITHOUT ROWID tables, and each write to such
        // a table that has foreign keys fails while foreign keys are on. So no
        // statement counted violations for the keys of this table, and only
        // its rows from a time with foreign keys off stand in the way.
        if is_referenced {
            let cursor_id = open_read_table(program, &btree, namespace.database_id);
            let is_empty = program.allocate_label();
            program.emit_insn(Insn::Rewind {
                cursor_id,
                pc_if_empty: is_empty,
            });
            program.emit_halt_err(
                SQLITE_ERROR,
                CompactString::const_new("foreign keys on WITHOUT ROWID tables are not supported"),
            );
            program.preassign_label_to_next_insn(is_empty);
            program.emit_insn(Insn::Close { cursor_id });
        }

        return Ok(());
    }

    let after_delete = program.allocate_label();
    if !is_referenced {
        // Skip the DELETE when both counters of the transaction are zero.
        let deferred_keys_zero = program.allocate_label();
        let run_delete = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            counter: FkCounterKind::Transaction(DeferredFkCounter::DeferredKeys),
            target_pc: deferred_keys_zero,
        });
        program.emit_insn(Insn::Goto {
            target_pc: run_delete,
        });
        program.preassign_label_to_next_insn(deferred_keys_zero);
        program.emit_insn(Insn::FkIfZero {
            counter: FkCounterKind::Transaction(DeferredFkCounter::ImmediateKeys),
            target_pc: after_delete,
        });
        program.preassign_label_to_next_insn(run_delete);
    }

    let indexes = dropped_table_indexes(resolver, namespace, &btree)?;
    program.with_deletes_rows_of_dropped_table(indexes, |program| {
        let bound = bind_delete_clauses(
            &mut program.binding(),
            resolver,
            tbl_name,
            Arc::clone(table),
            None,
            vec![],
            None,
            &BindScope::default(),
            connection,
            namespace,
            Command::Delete,
        )?;
        let mut plan = prepare_delete_plan(program, resolver, bound, connection)?;
        optimize_delete_plan(program, &mut plan, resolver, connection)?;
        emit_program(connection, resolver, program, plan)
    })?;

    // With PRAGMA defer_foreign_keys, COMMIT checks the violations instead.
    if !resolver.defer_foreign_keys {
        let no_violations = program.allocate_label();
        program.emit_insn(Insn::FkIfZero {
            counter: FkCounterKind::Statement,
            target_pc: no_violations,
        });
        emit_fk_restrict_halt(program, None)?;
        program.preassign_label_to_next_insn(no_violations);
    }

    program.preassign_label_to_next_insn(after_delete);
    // Like a DELETE statement, the DELETE sets `changes()` to the number of
    // rows that it deleted. The rows that DROP TABLE changes in the schema
    // table after this point do not count.
    program.emit_insn(Insn::ResetCount);
    Ok(())
}

/// Whether a program can read the indexes of `table` while the DELETE that
/// DROP TABLE runs deletes its rows. Two things can read the indexes:
///
/// - A key of the table on itself that the DELETE checks. Its checks read the
///   table as the parent and as the child.
/// - An ON DELETE CASCADE, SET NULL or SET DEFAULT action. Its program changes
///   the child rows. That change can fire triggers and key checks, and these
///   can read any table.
///
/// Nothing else reads them: the DELETE fires no trigger of the table, and the
/// check of a NO ACTION or RESTRICT key reads only the child table. When
/// neither case exists, the DELETE need not write the indexes. An index entry
/// of a deleted row can mislead only a program that reads the index, and DROP
/// TABLE destroys the index next.
fn dropped_table_indexes(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &Arc<BTreeTable>,
) -> Result<DroppedTableIndexes> {
    resolver.with_schema(namespace.database_id, |s| {
        let read_as_parent = s
            .resolved_fks_referencing_dropped_table(namespace.id, table.name.as_str())?
            .iter()
            .any(|fk_ref| {
                fk_ref.is_self_referencing()
                    || match fk_ref.fk.on_delete {
                        RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => true,
                        RefAct::NoAction | RefAct::Restrict => false,
                    }
            });
        let read_as_child = s
            .resolved_fks_for_dropped_child(namespace.id, table)?
            .iter()
            .any(|(_, fk_ref)| {
                fk_ref
                    .as_ref()
                    .is_some_and(ResolvedFkRef::is_self_referencing)
            });

        Ok(if read_as_parent || read_as_child {
            DroppedTableIndexes::MayBeRead
        } else {
            DroppedTableIndexes::Unread
        })
    })
}

#[expect(clippy::too_many_arguments)]
#[turso_macros::trace_stack]
fn bind_delete_clauses(
    binder: &mut super::bind::BindContext<'_>,
    resolver: &Resolver,
    qualified_name: &QualifiedName,
    table: Arc<Table>,
    where_clause: Option<Box<Expr>>,
    mut returning: Vec<ResultColumn>,
    indexed: Option<crate::ast::Indexed>,
    scope: &BindScope,
    connection: &Arc<crate::Connection>,
    namespace: NamespaceRef,
    command: Command,
) -> Result<BoundDelete> {
    let table = if let Some(table) = table.virtual_table() {
        // SQLite runs RETURNING on a virtual table as a BEFORE trigger, which it
        // allows only for INSERT (sqlite3TriggersExist).
        if !returning.is_empty() {
            crate::bail_parse_error!("DELETE RETURNING is not available on virtual tables");
        }
        Table::Virtual(table)
    } else if let Some(table) = table.btree() {
        Table::BTree(table)
    } else {
        crate::bail_parse_error!("Table is neither a virtual table nor a btree table");
    };
    let joined_tables = vec![JoinedTable {
        op: Operation::default_scan_for(&table),
        unmatched_right_rows_plan: None,
        table,
        identifier: qualified_name.identifier(),
        has_alias: qualified_name.alias.is_some(),
        internal_id: binder.table_reference_counter.next(),
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace,
        indexed,
        plan_estimate: None,
        row_filter: None,
        permissions: None,
    }];
    let mut table_references = TableReferences::new(joined_tables, vec![]);

    let mut where_predicates = vec![];
    let has_where_clause = where_clause.is_some();
    // The subqueries of WHERE are evaluated by the SELECT that reads the
    // rowids to delete.
    let where_query = QueryBindContext::default();
    parse_where(
        where_clause,
        &mut table_references,
        &BindScope {
            clause: SubqueryOrigin::SelectWhere,
            query: Some(&where_query),
            ..*scope
        },
        &mut where_predicates,
        resolver,
        binder,
        connection,
    )?;

    // As for UPDATE, SQLite resolves RETURNING through the table name, not
    // through the alias of the target, so `RETURNING alias.col` fails.
    // PostgreSQL keeps the alias.
    let uses_table_name = resolver.facts().names.returning_uses_table_name;
    let target = &mut table_references.joined_tables_mut()[0];
    let alias = target.identifier.clone();
    let has_alias = target.has_alias;
    if uses_table_name {
        target.identifier = target.table.name().into();
        target.has_alias = false;
    }
    let bound = bind_returning(
        binder,
        &mut table_references,
        &mut returning,
        scope,
        resolver,
        connection,
    )?;
    let target = &mut table_references.joined_tables_mut()[0];
    target.identifier = alias;
    target.has_alias = has_alias;

    Ok(BoundDelete {
        tables: table_references,
        predicates: where_predicates,
        where_subqueries: where_query.subqueries.into_inner(),
        returning: bound,
        command,
        has_where_clause,
    })
}

fn prepare_delete_plan(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    bound: BoundDelete,
    connection: &Arc<crate::Connection>,
) -> Result<Plan> {
    let BoundDelete {
        tables: mut table_references,
        predicates: where_predicates,
        where_subqueries,
        mut returning,
        command,
        has_where_clause,
    } = bound;
    let target = &table_references.joined_tables()[0];
    let namespace = target.namespace;
    let btree_table_for_triggers = target.table.btree();
    let indexes = indexes_written_by_delete(program, resolver, namespace, target.table.name());
    returning.plan(program, &mut table_references, resolver)?;
    let BoundReturning {
        columns: result_columns,
        subqueries: non_from_clause_subqueries,
    } = returning;

    // Check if there are DELETE triggers. If so, we need to materialize the write set into a RowSet first.
    // This is done in SQLite for all DELETE triggers on the affected table even if the trigger would not have an impact
    // on the target table -- presumably due to lack of static analysis capabilities to determine whether it's safe
    // to skip the rowset materialization.
    // TRUNCATE is a statement of PostgreSQL, which never fires row triggers
    // for it.
    let has_delete_triggers = command != Command::Truncate
        && btree_table_for_triggers
            .as_ref()
            .is_some_and(|bt| delete_fires_triggers(program, resolver, namespace, bt, connection));

    // A TRUNCATE of a dialect that runs no foreign key actions on table
    // removal does no foreign key work for the rows it deletes.
    let runs_fk_actions = match command {
        Command::Truncate => {
            connection
                .dialect()
                .facts()
                .foreign_keys
                .table_removal_runs_actions
        }
        Command::Select | Command::Insert | Command::Update | Command::Delete => true,
    };
    let checks_fks = runs_fk_actions
        && btree_table_for_triggers
            .as_ref()
            .is_some_and(|bt| table_has_fks(connection, resolver, namespace, bt.name.as_str()));
    // SQLite erases the whole table with OP_Clear in this case. It does not
    // call sqlite3WhereBegin() then, so it never checks whether it can use
    // the INDEXED BY index.
    let sqlite_erases_table_without_scan =
        !has_where_clause && result_columns.is_empty() && !has_delete_triggers && !checks_fks;
    let joined_table = &mut table_references.joined_tables_mut()[0];
    if let Some(ast::Indexed::IndexedBy(name)) = &joined_table.indexed {
        let names_partial_index = indexes
            .iter()
            .any(|index| index.where_clause.is_some() && index.name.is(name.as_str()));
        if sqlite_erases_table_without_scan && names_partial_index {
            joined_table.indexed = None;
        }
    }

    let mut safety = DmlSafety::default();
    if has_delete_triggers {
        safety.require(DmlSafetyReason::Trigger);
    }
    if !where_subqueries.is_empty() {
        safety.require(DmlSafetyReason::SubqueryInWhere);
    }

    let mut delete_plan = DeletePlan {
        table_references,
        result_columns,
        where_clause: where_predicates,
        contains_constant_false_condition: false,
        indexes,
        rowset_plan: None,
        rowset_reg: None,
        non_from_clause_subqueries,
        safety,
        checks_fks,
        fires_triggers: has_delete_triggers,
    };

    if delete_plan.safety.requires_stable_write_set() {
        ensure_delete_uses_rowset(program, &mut delete_plan);
        let rowset_plan = delete_plan
            .rowset_plan
            .as_mut()
            .expect("ensure_delete_uses_rowset makes a rowset plan");
        rowset_plan.non_from_clause_subqueries = where_subqueries;
    }

    Ok(Plan::Delete(Box::new(delete_plan)))
}

fn estimate_num_instructions(plan: &DeletePlan) -> usize {
    let base = 20;

    base + plan.table_references.joined_tables().len() * 10
}

/// Optimizes a DELETE plan, and makes it collect the rowids first when it is
/// not safe to delete the rows while it scans them.
fn optimize_delete_plan(
    program: &mut ProgramBuilder,
    delete_plan: &mut Plan,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    optimize_plan(program, delete_plan, resolver, connection)?;
    let Plan::Delete(delete_plan_inner) = delete_plan else {
        panic!("delete_plan is not a DeletePlan");
    };
    // Re-check after optimization: chosen access paths can make "delete while scanning"
    // unsafe, so we may need to collect rowids first.
    record_delete_optimizer_safety(delete_plan_inner, resolver)?;
    if delete_plan_inner.safety.requires_stable_write_set() {
        ensure_delete_uses_rowset(program, delete_plan_inner);
    }

    // Rewrite the Delete plan after optimization whenever a RowSet is used (trigger/subquery
    // safety or optimizer-induced safety), so the joined table is treated as a plain table
    // scan again.
    //
    // RowSets re-seek the base table cursor for every delete, so expressions that reference
    // columns during index maintenance must bind to the table cursor again (not the index we
    // originally used to find the rowids).
    //
    // e.g. DELETE using idx_x gathers rowids, but BEFORE DELETE trigger causes re-seek on
    // table, so expression indexes must read from that table cursor.
    if delete_plan_inner.rowset_plan.is_some() {
        if let Some(joined_table) = delete_plan_inner
            .table_references
            .joined_tables_mut()
            .first_mut()
        {
            if matches!(joined_table.table, Table::BTree(_)) {
                joined_table.op = Operation::Scan(Scan::BTreeTable {
                    iter_dir: IterationDirection::Forwards,
                    index: None,
                });
            }
        }
    }
    Ok(())
}

/// Add post-optimizer reasons that force "collect rowids first, then delete".
fn record_delete_optimizer_safety(plan: &mut DeletePlan, resolver: &Resolver) -> Result<()> {
    let table = plan
        .table_references
        .joined_tables()
        .first()
        .expect("DELETE should have one target table");
    if plan.checks_fks {
        if !table.op.affects_max_1_row() {
            // When foreign key constraints are on and the table is the child or
            // the parent of a foreign key, SQLite collects the rowids first and
            // deletes the rows in rowid order instead of in the order of the
            // scan, unless the WHERE clause finds at most one row
            // (sqlite3FkRequired in fkey.c, bComplex in delete.c). The order
            // decides whether a self-referencing RESTRICT key fails: it fails
            // when a parent row is deleted before a row that references it.
            plan.safety.require(DmlSafetyReason::ForeignKeyChange);
        } else if !matches!(table.op, Operation::Search(Search::RowidEq { .. })) {
            // SQLite deletes in place here, because the WHERE clause finds at
            // most one row. Turso is stricter when a referencing key has an
            // action: the action fires after the row is deleted and can write
            // the target table while the scan is open. A unique index search
            // still steps to a next index entry, so it can then visit a row
            // that the action wrote. A rowid equality search never steps to a
            // next row, so it can delete in place.
            let bt = table
                .btree()
                .expect("checks_fks is only set for a B-tree table");
            let has_fk_actions = resolver
                .with_schema(table.namespace.database_id, |s| {
                    s.resolved_fks_referencing(table.namespace.id, bt.name.as_str())
                })?
                .iter()
                .any(|fk_ref| !matches!(fk_ref.fk.on_delete, RefAct::NoAction | RefAct::Restrict));
            if has_fk_actions {
                plan.safety.require(DmlSafetyReason::FkCascade);
            }
        }
    }
    // SQLite treats RETURNING as a trigger (delete.c), so unless the WHERE clause
    // finds at most one row, it collects the rowids into a RowSet first and then
    // deletes the rows in rowid order instead of in the order of the scan.
    if !plan.result_columns.is_empty() && !table.op.affects_max_1_row() {
        plan.safety.require(DmlSafetyReason::Returning);
    }
    if plan
        .table_references
        .joined_tables()
        .first()
        .is_some_and(|table| matches!(table.op, Operation::MultiIndexScan(_)))
    {
        plan.safety.require(DmlSafetyReason::MultiIndexScan);
    }
    if let Some(Operation::IndexMethodQuery(query)) =
        plan.table_references.joined_tables().first().map(|t| &t.op)
    {
        let attachment = query
            .index
            .index_method
            .as_ref()
            .expect("IndexMethodQuery always has an index_method attachment");
        if !attachment.definition().results_materialized {
            plan.safety
                .require(DmlSafetyReason::IndexMethodNotMaterialized);
        }
    }
    Ok(())
}

/// Convert a DELETE plan into a RowSet-driven delete:
/// 1. execute a SELECT-like rowid producer into RowSet
/// 2. iterate RowSet to perform actual deletes
fn ensure_delete_uses_rowset(program: &mut ProgramBuilder, plan: &mut DeletePlan) {
    if plan.rowset_plan.is_some() {
        return;
    }

    let rowid_internal_id = plan
        .table_references
        .joined_tables()
        .first()
        .expect("DELETE should have one target table")
        .internal_id;
    let rowset_reg = plan.rowset_reg.unwrap_or_else(|| {
        let reg = program.alloc_register();
        plan.rowset_reg = Some(reg);
        reg
    });

    let rowset_plan = SelectPlan {
        table_references: plan.table_references.clone(),
        result_columns: vec![ResultSetColumn {
            expr: Expr::RowId {
                database: None,
                table: rowid_internal_id,
            },
            alias: None,
            implicit_column_name: None,
            written_name: None,
            contains_aggregates: false,
            value_type: None,
            name_source: NameSource::Expression,
        }],
        where_clause: std::mem::take(&mut plan.where_clause),
        group_by: None,
        order_by: vec![],
        aggregates: vec![],
        limit: None,
        query_destination: QueryDestination::RowSet { rowset_reg },
        join_order: plan
            .table_references
            .joined_tables()
            .iter()
            .enumerate()
            .map(|(i, t)| JoinOrderMember {
                table_id: t.internal_id,
                original_idx: i,
                is_outer: false,
            })
            .collect(),
        offset: None,
        contains_constant_false_condition: false,
        distinctness: super::plan::Distinctness::NonDistinct,
        values: vec![],
        window: None,
        constant_frame_offsets: vec![],
        non_from_clause_subqueries: vec![],
        input_cardinality_hint: None,
        estimated_output_rows: None,
        estimated_cost: None,
        simple_aggregate: None,
        codegen_error: None,
        bound_clauses: None,
    };
    plan.rowset_plan = Some(rowset_plan);
}
