//! Statement generation.

use crate::SqlGen;
use crate::ast::{
    AlterTableAction, AlterTableActionKind, AlterTableStmt, BinOp, ColumnDefStmt, ConflictClause,
    CreateIndexStmt, CreateTableStmt, CreateTriggerStmt, DeleteStmt, DropIndexStmt, DropTableStmt,
    DropTriggerStmt, Expr, InsertStmt, Literal, PragmaForeignKeyListStmt, SelectStmt, Stmt,
    TableConstraint, TemporaryKeyword, TriggerBodyStmtKind, TriggerEvent, TriggerEventKind,
    TriggerStmt, TriggerTiming, UpdateStmt,
};
use crate::capabilities::Capabilities;
use crate::context::{Context, TransactionState};
use crate::error::GenError;
use crate::fk_shape::FkShape;
use crate::generate::expr::{generate_condition, generate_expr};
use crate::generate::fk_shapes::{build_shape, choose_missing_shape, shape_database};
use crate::generate::fk_trigger::generate_key_table_trigger;
use crate::generate::foreign_key::{
    NewTable, add_recreated_parent_keys, choose_dropped_parent, generate_column_value,
    generate_foreign_key, generate_key_condition, is_constrained_column,
    is_referenced_by_another_table,
};
use crate::generate::literal::{
    PgValueLimit, generate_integer, generate_literal, generate_pg_literal,
};
use crate::generate::recursive_trigger::{
    generate_pragma_recursive_triggers, generate_recursive_trigger,
};
use crate::generate::select::{generate_select, generate_with_clause};
use crate::generate::typed::{
    PG_TYPES, generate_typed_expr, pg_limited_type_names, pg_type_name, stored_literal_table_key,
    typed_literal_expr,
};
use crate::generate::upsert::generate_upsert;
use crate::generate::view::{
    ViewWrite, generate_create_view, generate_drop_view, maybe_write_view,
};
use crate::generate::view_trigger::{choose_trigger_view, generate_view_trigger};
use crate::known_gap::KnownGap;
use crate::policy::{AlterTableConfig, Dialect, Policy};
use crate::schema::{
    ColumnDef, DataType, FkAction, ForeignKey, Index, Schema, Table, is_identifier_char,
};
use crate::trace::{Origin, StmtKind};
use sql_gen_macros::trace_gen;

/// Generate a statement respecting capability constraints.
pub fn generate_statement<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let candidates = build_stmt_candidates::<C>(generator, ctx)?;

    let kind = generator
        .policy()
        .select_stmt_kind(ctx, &candidates, generator.schema())?;
    ctx.record_stmt(kind);

    let stmt = dispatch_stmt_generation(generator, ctx, kind)?;
    ctx.transaction_mut().apply(&stmt);
    Ok(stmt)
}

/// Build list of allowed statement kinds based on capabilities, policy weights, and schema validity.
fn build_stmt_candidates<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &Context,
) -> Result<Vec<StmtKind>, GenError> {
    let capability_candidates = collect_capability_allowed_stmts::<C>();

    if capability_candidates.is_empty() {
        return Err(GenError::exhausted(
            "statement",
            "no statement types allowed by capabilities",
        ));
    }

    let weighted_candidates = filter_by_policy_weight(generator, capability_candidates);

    let dialect = generator.policy().dialect;
    let valid_candidates: Vec<StmtKind> = filter_by_schema_validity(generator, weighted_candidates)
        .filter(|kind| is_stmt_valid_for_dialect(*kind, dialect))
        .filter(|kind| is_stmt_valid_for_transaction(*kind, ctx.transaction(), dialect))
        .filter(|kind| !shows_avoided_gap(*kind, generator.policy()))
        .collect();

    if valid_candidates.is_empty() {
        return Err(GenError::exhausted(
            "statement",
            "no statement types valid for current schema state",
        ));
    }

    Ok(valid_candidates)
}

/// Whether every statement of `kind` shows a known gap that `policy`
/// avoids: in MVCC runs the change counters differ
/// ([`KnownGap::MvccSwitchCountsAsChange`]).
fn shows_avoided_gap(kind: StmtKind, policy: &Policy) -> bool {
    kind == StmtKind::ChangeCounters && policy.avoids(KnownGap::MvccSwitchCountsAsChange)
}

/// Collect statement kinds allowed by the capability type parameter.
fn collect_capability_allowed_stmts<C: Capabilities>() -> Vec<StmtKind> {
    let mut candidates = Vec::new();

    if C::SELECT {
        candidates.push(StmtKind::Select);
    }
    if C::INSERT {
        candidates.push(StmtKind::Insert);
    }
    if C::UPDATE {
        candidates.push(StmtKind::Update);
    }
    if C::DELETE {
        candidates.push(StmtKind::Delete);
    }
    if C::CREATE_TABLE {
        candidates.push(StmtKind::CreateTable);
    }
    if C::DROP_TABLE {
        candidates.push(StmtKind::DropTable);
    }
    if C::ALTER_TABLE {
        candidates.push(StmtKind::AlterTable);
    }
    if C::CREATE_INDEX {
        candidates.push(StmtKind::CreateIndex);
    }
    if C::DROP_INDEX {
        candidates.push(StmtKind::DropIndex);
    }
    if C::PRAGMA {
        candidates.push(StmtKind::PragmaForeignKeyList);
        candidates.push(StmtKind::PragmaDeferForeignKeys);
        candidates.push(StmtKind::PragmaRecursiveTriggers);
    }
    if C::SELECT {
        candidates.push(StmtKind::ChangeCounters);
    }
    if C::BEGIN {
        candidates.push(StmtKind::Begin);
    }
    if C::COMMIT {
        candidates.push(StmtKind::Commit);
    }
    if C::ROLLBACK {
        candidates.push(StmtKind::Rollback);
    }
    if C::CREATE_TRIGGER {
        candidates.push(StmtKind::CreateTrigger);
    }
    if C::DROP_TRIGGER {
        candidates.push(StmtKind::DropTrigger);
    }
    // Stubs
    if C::CREATE_VIEW {
        candidates.push(StmtKind::CreateView);
    }
    if C::DROP_VIEW {
        candidates.push(StmtKind::DropView);
    }
    if C::VACUUM {
        candidates.push(StmtKind::Vacuum);
    }
    if C::REINDEX {
        candidates.push(StmtKind::Reindex);
    }
    if C::ANALYZE {
        candidates.push(StmtKind::Analyze);
    }
    if C::SAVEPOINT {
        candidates.push(StmtKind::Savepoint);
    }
    if C::RELEASE {
        candidates.push(StmtKind::Release);
    }

    candidates
}

/// Filter candidates to only those with positive policy weight.
fn filter_by_policy_weight<C: Capabilities>(
    generator: &SqlGen<C>,
    candidates: impl IntoIterator<Item = StmtKind>,
) -> impl Iterator<Item = StmtKind> {
    candidates
        .into_iter()
        .filter(|k| generator.policy().stmt_weights.weight_for(*k) > 0)
}

/// Filter candidates to only those valid for the current schema state.
///
/// This prevents attempting to generate statements that will clearly fail,
/// such as INSERT when there are no tables.
fn filter_by_schema_validity<C: Capabilities>(
    generator: &SqlGen<C>,
    candidates: impl Iterator<Item = StmtKind>,
) -> impl Iterator<Item = StmtKind> {
    let schema = generator.schema();
    let has_tables = !schema.tables.is_empty();
    let has_indexes = !schema.indexes.is_empty();
    let has_triggers = !schema.triggers.is_empty();
    candidates
        .filter(move |kind| is_stmt_valid_for_schema(*kind, has_tables, has_indexes, has_triggers))
}

/// Check if a statement kind is valid given the current schema state.
fn is_stmt_valid_for_schema(
    kind: StmtKind,
    has_tables: bool,
    has_indexes: bool,
    has_triggers: bool,
) -> bool {
    match kind {
        // SELECT is always valid (SELECT 1, SELECT ABS(-5), etc.)
        StmtKind::Select => true,
        // INSERT/DELETE/UPDATE require tables
        StmtKind::Insert | StmtKind::Delete | StmtKind::Update | StmtKind::PragmaForeignKeyList => {
            has_tables
        }
        // DDL that operates on existing tables
        StmtKind::DropTable
        | StmtKind::AlterTable
        | StmtKind::CreateIndex
        | StmtKind::CreateTrigger => has_tables,
        // DROP INDEX requires indexes to exist
        StmtKind::DropIndex => has_indexes,
        // DROP TRIGGER requires triggers to exist
        StmtKind::DropTrigger => has_triggers,
        // These are always valid
        StmtKind::CreateTable => true,
        // Transaction statements depend on the transaction state, not the schema.
        StmtKind::Begin
        | StmtKind::Commit
        | StmtKind::Rollback
        | StmtKind::Savepoint
        | StmtKind::Release => true,
        // A connection setting, valid with any schema.
        StmtKind::PragmaDeferForeignKeys | StmtKind::PragmaRecursiveTriggers => true,
        StmtKind::ChangeCounters => true,
        // A view reads a table. DROP VIEW IF EXISTS is valid without a view.
        StmtKind::CreateView => has_tables,
        StmtKind::DropView => true,
        // Stubs — always valid
        StmtKind::Vacuum | StmtKind::Analyze => true,
        StmtKind::Reindex => has_tables || has_indexes,
    }
}

/// Check if a statement kind exists in the dialect. PostgreSQL has no PRAGMA
/// and no SQLite trigger syntax (its triggers call functions), and the
/// PostgreSQL frontend has no views. VACUUM, REINDEX and ANALYZE are not
/// generated in either dialect.
fn is_stmt_valid_for_dialect(kind: StmtKind, dialect: Dialect) -> bool {
    match dialect {
        Dialect::Sqlite => true,
        Dialect::Postgres => match kind {
            StmtKind::Select
            | StmtKind::Insert
            | StmtKind::Update
            | StmtKind::Delete
            | StmtKind::CreateTable
            | StmtKind::DropTable
            | StmtKind::AlterTable
            | StmtKind::CreateIndex
            | StmtKind::DropIndex
            | StmtKind::Begin
            | StmtKind::Commit
            | StmtKind::Rollback
            | StmtKind::Savepoint
            | StmtKind::Release => true,
            StmtKind::PragmaForeignKeyList
            | StmtKind::PragmaDeferForeignKeys
            | StmtKind::PragmaRecursiveTriggers
            | StmtKind::ChangeCounters
            | StmtKind::CreateTrigger
            | StmtKind::DropTrigger
            | StmtKind::CreateView
            | StmtKind::DropView
            | StmtKind::Vacuum
            | StmtKind::Reindex
            | StmtKind::Analyze => false,
        },
    }
}

/// Check if a statement kind can succeed in the current transaction state.
/// SQLite's SAVEPOINT starts a transaction when none is open; PostgreSQL's
/// fails outside a transaction block.
fn is_stmt_valid_for_transaction(
    kind: StmtKind,
    transaction: &TransactionState,
    dialect: Dialect,
) -> bool {
    match kind {
        StmtKind::Begin => !transaction.is_open(),
        StmtKind::Commit | StmtKind::Rollback => transaction.is_open(),
        StmtKind::Release => !transaction.savepoints().is_empty(),
        StmtKind::Savepoint => dialect == Dialect::Sqlite || transaction.is_open(),
        _ => true,
    }
}

/// Dispatch to the appropriate statement generator.
fn dispatch_stmt_generation<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    kind: StmtKind,
) -> Result<Stmt, GenError> {
    match kind {
        StmtKind::Select => generate_select(generator, ctx),
        StmtKind::Insert => generate_insert(generator, ctx),
        StmtKind::Update => generate_update(generator, ctx),
        StmtKind::Delete => generate_delete(generator, ctx),
        StmtKind::CreateTable => generate_create_table(generator, ctx),
        StmtKind::DropTable => generate_drop_table(generator, ctx),
        StmtKind::AlterTable => generate_alter_table(generator, ctx),
        StmtKind::CreateIndex => generate_create_index(generator, ctx),
        StmtKind::DropIndex => generate_drop_index(generator, ctx),
        StmtKind::PragmaForeignKeyList => generate_pragma_foreign_key_list(generator, ctx),
        StmtKind::PragmaDeferForeignKeys => {
            Ok(generate_pragma_defer_foreign_keys(generator.policy(), ctx))
        }
        StmtKind::Begin => Ok(Stmt::Begin),
        StmtKind::Commit => Ok(Stmt::Commit),
        StmtKind::Rollback => Ok(generate_rollback(generator.policy(), ctx)),
        StmtKind::Savepoint => Ok(Stmt::Savepoint(ctx.transaction_mut().new_savepoint_name())),
        StmtKind::Release => generate_release(ctx),
        StmtKind::PragmaRecursiveTriggers => Ok(generate_pragma_recursive_triggers(ctx)),
        StmtKind::ChangeCounters => Ok(generate_change_counters(generator.policy(), ctx)),
        StmtKind::CreateTrigger => generate_create_trigger(generator, ctx),
        StmtKind::DropTrigger => generate_drop_trigger(generator, ctx),
        StmtKind::CreateView => generate_create_view(generator, ctx),
        StmtKind::DropView => generate_drop_view(generator, ctx),
        // Stubs
        StmtKind::Vacuum => todo!("VACUUM generation"),
        StmtKind::Reindex => todo!("REINDEX generation"),
        StmtKind::Analyze => todo!("ANALYZE generation"),
    }
}

/// Generate `SELECT changes(), total_changes(), last_insert_rowid()`.
/// `last_insert_rowid()` is left out while the policy avoids
/// [`KnownGap::MvccAssignsOtherRowids`]: in MVCC mode, Turso chooses other
/// rowids than SQLite.
fn generate_change_counters(policy: &Policy, ctx: &mut Context) -> Stmt {
    let gap = KnownGap::MvccAssignsOtherRowids;
    let last_insert_rowid = !policy.avoids(gap);
    if !last_insert_rowid {
        ctx.record_avoided_gap(gap);
    }
    Stmt::ChangeCounters { last_insert_rowid }
}

/// Generate `ROLLBACK`, or, when a savepoint is open, `ROLLBACK TO` one of the
/// open savepoints half of the time.
fn generate_rollback(policy: &Policy, ctx: &mut Context) -> Stmt {
    let gap = KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite;
    let transaction = ctx.transaction();
    let avoid_deferring = policy.avoids(gap) && !transaction.defers_foreign_keys();
    let savepoints = transaction.savepoints();
    let mut targets: Vec<String> = savepoints
        .iter()
        .filter(|savepoint| !(avoid_deferring && savepoint.started_while_deferring))
        .map(|savepoint| savepoint.name.clone())
        .collect();
    let open_savepoints = savepoints.len();
    if open_savepoints > 0 && ctx.gen_bool() {
        if targets.len() < open_savepoints {
            ctx.record_avoided_gap(gap);
        }
        if !targets.is_empty() {
            let index = ctx.gen_range(targets.len());
            return Stmt::Rollback(Some(targets.swap_remove(index)));
        }
    }
    Stmt::Rollback(None)
}

/// Generate `RELEASE` of one of the open savepoints.
fn generate_release(ctx: &mut Context) -> Result<Stmt, GenError> {
    let open_savepoints = ctx.transaction().savepoints().len();
    if open_savepoints == 0 {
        return Err(GenError::exhausted("release", "no savepoint is open"));
    }
    let index = ctx.gen_range(open_savepoints);
    Ok(Stmt::Release(
        ctx.transaction().savepoints()[index].name.clone(),
    ))
}

/// Generate an INSERT statement.
#[trace_gen(Origin::Insert)]
pub fn generate_insert<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    if let Some(stmt) = maybe_write_view(generator, ctx, ViewWrite::Insert) {
        return stmt;
    }
    let insert_config = &generator.policy().insert_config;

    // --- Optional CTE ---
    let with_clause = if ctx.gen_bool_with_prob(insert_config.cte_probability) {
        let (wc, _cte_tables) = generate_with_clause(generator, ctx)?;
        Some(wc)
    } else {
        None
    };

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    // Generate column list (all columns or subset)
    let columns: Vec<String> = if ctx.gen_bool_with_prob(insert_config.explicit_columns_probability)
    {
        // All columns
        table.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        // Subset (but always include non-nullable columns). A PostgreSQL
        // primary key has no rowid to fill it, so it is always included.
        let postgres = generator.policy().dialect == Dialect::Postgres;
        table
            .columns
            .iter()
            .filter(|c| (postgres && c.primary_key) || !c.nullable || ctx.gen_bool())
            .map(|c| c.name.clone())
            .collect()
    };

    if columns.is_empty() {
        return Err(GenError::exhausted("insert", "no columns to insert"));
    }

    // Generate conflict clause. INSERT applies rows in VALUES order, so OR
    // FAIL's partial result is deterministic and safe to generate.
    let conflict = generate_conflict_clause(
        ctx,
        insert_config.or_replace_probability,
        insert_config.or_ignore_probability,
        true,
    );
    let conflict = without_conflict_gap(
        ctx,
        generator.policy(),
        generator.schema(),
        &table,
        conflict,
        Write::Insert,
    );

    // Generate values (push table into scope for expression generation)
    let values = ctx.with_table_scope([(table.clone(), None)], |ctx| {
        generate_insert_values(generator, ctx, &columns)
    });

    // --- INSERT ... SELECT (not yet implemented) ---
    if ctx.gen_bool_with_prob(insert_config.insert_select_probability) {
        return generate_insert_select(generator, ctx).map(|_| unreachable!());
    }

    // --- Upsert ---
    let upsert = if ctx.gen_bool_with_prob(insert_config.upsert_probability) {
        generate_upsert(generator, ctx, &table, &columns)?
    } else {
        None
    };

    // --- DEFAULT VALUES (not yet implemented) ---
    if ctx.gen_bool_with_prob(insert_config.default_values_probability) {
        return generate_insert_default_values(generator, ctx);
    }

    // --- RETURNING (not yet implemented) ---
    if ctx.gen_bool_with_prob(insert_config.returning_probability) {
        let _ = generate_insert_returning(generator, ctx);
    }

    Ok(Stmt::Insert(InsertStmt {
        with_clause,
        table: table.qualified_name(),
        columns,
        values,
        conflict,
        upsert,
        select: None,
        returning: None,
    }))
}

/// Generate the VALUES clause for an INSERT statement.
///
/// Each cell may be a literal or a full expression, controlled by
/// `InsertConfig::expression_value_probability`. Expressions use `column_ref: 0`
/// since INSERT VALUES has no implicit table scope for bare column refs.
/// In the PostgreSQL dialect, each value has the type of its column and fits
/// the column's declared range or length.
#[trace_gen(Origin::InsertValues)]
fn generate_insert_values<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    columns: &[String],
) -> Vec<Vec<Expr>> {
    let insert_config = &generator.policy().insert_config;
    let expr_prob = insert_config.expression_value_probability;
    let expr_max_depth = insert_config.expression_value_max_depth;
    let num_rows = ctx.gen_range_inclusive(insert_config.min_rows, insert_config.max_rows);
    let mut values = Vec::with_capacity(num_rows);

    // For INSERT expressions, create a generator with column_ref disabled
    // since bare column refs are invalid in VALUES context.
    let insert_expr_gen = if expr_prob > 0.0 {
        let mut policy = generator.policy().clone();
        policy.expr_weights.column_ref = 0;
        policy.max_expr_depth = expr_max_depth;
        Some(SqlGen::<C>::new(generator.schema().clone(), policy))
    } else {
        None
    };

    // Read the table from scope
    let table = ctx.tables_in_scope()[0].table.clone();
    let table_key = stored_literal_table_key(generator.policy(), &table);
    let postgres = generator.policy().dialect == Dialect::Postgres;

    for _ in 0..num_rows {
        let mut row = Vec::with_capacity(columns.len());
        for col_name in columns {
            let col = table.columns.iter().find(|c| &c.name == col_name).unwrap();
            if let Some(expr_gen) = &insert_expr_gen {
                if ctx.gen_bool_with_prob(expr_prob) {
                    let expr = if postgres {
                        // A subquery in VALUES cannot read the target table,
                        // so the expression sees an empty scope.
                        ctx.with_table_scope([], |ctx| {
                            generate_typed_expr(expr_gen, ctx, 0, col.data_type)
                        })
                    } else {
                        generate_expr(expr_gen, ctx, 0)
                    };
                    if let Ok(expr) = expr {
                        row.push(expr);
                        continue;
                    }
                }
            }
            let lit = generate_column_value(generator, ctx, &table, col);
            let lit = with_rowid_value(ctx, generator.policy(), &table, col, lit);
            ctx.remember_stored_literal(&table_key, &col.name, &lit);
            row.push(Expr::literal(ctx, lit));
        }
        values.push(row);
    }

    values
}

/// `lit`, or an integer in place of a NULL for the INTEGER PRIMARY KEY of
/// `table` while the policy avoids [`KnownGap::MvccAssignsOtherRowids`]: a
/// NULL rowid lets the engine choose it. Every INSERT already names the
/// primary key columns, which are NOT NULL in the schema.
pub(super) fn with_rowid_value(
    ctx: &mut Context,
    policy: &Policy,
    table: &Table,
    column: &ColumnDef,
    lit: Literal,
) -> Literal {
    let gap = KnownGap::MvccAssignsOtherRowids;
    let is_rowid = table
        .rowid_alias()
        .is_some_and(|rowid| rowid.name == column.name);
    if !matches!(lit, Literal::Null) || !is_rowid || !policy.avoids(gap) {
        return lit;
    }
    ctx.record_avoided_gap(gap);
    generate_integer(ctx, &policy.literal_config)
}

/// While the policy avoids [`KnownGap::MvccAssignsOtherRowids`], the value
/// that `row` gives the rowid of `table` becomes `coalesce(value, integer)`
/// when `columns` names the rowid. A value of a row, such as `NEW.id`, can
/// be NULL, and a NULL rowid lets the engine choose it.
pub(super) fn with_rowid_never_null(
    ctx: &mut Context,
    policy: &Policy,
    table: &Table,
    columns: &[String],
    row: &mut [Expr],
) {
    let gap = KnownGap::MvccAssignsOtherRowids;
    let Some(rowid) = table.rowid_alias() else {
        return;
    };
    let Some(index) = columns.iter().position(|name| *name == rowid.name) else {
        return;
    };
    if !policy.avoids(gap) {
        return;
    }
    ctx.record_avoided_gap(gap);
    let integer = generate_integer(ctx, &policy.literal_config);
    let integer = Expr::literal(ctx, integer);
    let value = row[index].clone();
    row[index] = Expr::function_call(ctx, "coalesce".to_string(), vec![value, integer]);
}

/// Generate an UPDATE statement.
#[trace_gen(Origin::Update)]
pub fn generate_update<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    if let Some(stmt) = maybe_write_view(generator, ctx, ViewWrite::Update) {
        return stmt;
    }
    let update_config = &generator.policy().update_config;

    // --- Optional CTE ---
    let with_clause = if ctx.gen_bool_with_prob(update_config.cte_probability) {
        let (wc, _cte_tables) = generate_with_clause(generator, ctx)?;
        Some(wc)
    } else {
        None
    };

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    if table.columns.is_empty() {
        return Err(GenError::schema_empty("columns"));
    }

    let from_result = if ctx.gen_bool_with_prob(update_config.from_probability) {
        generate_update_from(generator, ctx, &table)?
    } else {
        None
    };

    // Target table alias (UPDATE t AS x SET x.col = ...) — only when FROM is present
    let target_alias = if from_result.is_some()
        && ctx.gen_bool_with_prob(update_config.target_alias_probability)
    {
        Some(ctx.next_table_alias())
    } else {
        None
    };

    // Build the scope: target table (with optional alias), FROM table, JOIN tables
    let mut scope_tables = vec![(table.clone(), target_alias.clone())];
    let mut from_table_for_scope = None;
    let (from_clause, joins) = if let Some(ref result) = from_result {
        from_table_for_scope = Some(result.from_table.clone());
        scope_tables.push((result.from_table.clone(), result.from_clause.alias.clone()));
        // Add any JOIN tables to scope
        for join in &result.joins {
            if let Some(join_table) = generator
                .schema()
                .tables
                .iter()
                .find(|t| t.qualified_name() == join.table)
            {
                scope_tables.push((join_table.clone(), join.alias.clone()));
            }
        }
        (Some(result.from_clause.clone()), result.joins.clone())
    } else {
        (None, vec![])
    };

    ctx.with_table_scope(scope_tables, |ctx| {
        // Generate conflict clause. OR FAIL is excluded: a multi-row UPDATE
        // that hits it keeps whichever rows were visited first, and that order
        // is not guaranteed to match between engines.
        let conflict = generate_conflict_clause(
            ctx,
            update_config.or_replace_probability,
            update_config.or_ignore_probability,
            false,
        );
        let conflict = without_conflict_gap(
            ctx,
            generator.policy(),
            generator.schema(),
            &table,
            conflict,
            Write::Update,
        );

        // Generate SET clause
        let sets = generate_update_sets(generator, ctx)?;

        // Generate optional WHERE clause
        let where_clause =
            if let (Some(fc), Some(from_table)) = (&from_clause, &from_table_for_scope) {
                // PostgreSQL hides the name of an aliased target table.
                let target_qualifier = match (generator.policy().dialect, &target_alias) {
                    (Dialect::Postgres, Some(alias)) => alias.clone(),
                    (Dialect::Sqlite | Dialect::Postgres, _) => table.name.clone(),
                };
                generate_update_from_where_clause(
                    generator,
                    ctx,
                    &table,
                    target_qualifier,
                    from_table,
                    fc.alias.as_deref(),
                    update_config.where_probability,
                )?
            } else if ctx.gen_bool_with_prob(update_config.where_probability) {
                match generate_key_condition(generator, ctx, &table) {
                    Some(condition) => Some(condition),
                    None => Some(generate_condition(generator, ctx)?),
                }
            } else {
                None
            };

        // --- RETURNING ---
        let returning = if ctx.gen_bool_with_prob(update_config.returning_probability) {
            generate_update_returning(generator, ctx).ok()
        } else {
            None
        };

        Ok(Stmt::Update(UpdateStmt {
            with_clause: with_clause.clone(),
            table: table.qualified_name(),
            alias: target_alias.clone(),
            sets,
            from: from_clause.clone(),
            joins: joins.clone(),
            where_clause,
            conflict,
            returning,
            // An UPDATE ... FROM whose join matches a target row against several
            // source rows uses one of them, chosen by scan order. Force a table
            // scan on the target and sources so SQLite and Turso pick the same
            // one. Plain UPDATEs are order-independent and keep their coverage.
            // PostgreSQL has no NOT INDEXED.
            not_indexed: from_clause.is_some() && generator.policy().dialect == Dialect::Sqlite,
        }))
    })
}

/// Generate the SET clause for an UPDATE statement.
///
/// All columns are eligible. Primary key columns are included with lower
/// probability controlled by `UpdateConfig::primary_key_update_probability`.
/// Each assignment value may be an expression (with column refs enabled, so
/// `SET x = x + 1` is valid) controlled by `UpdateConfig::expression_value_probability`.
///
/// When a FROM clause is active (multiple tables in scope), SET values may
/// reference FROM-side columns (e.g. `SET x = src.y`), controlled by
/// `UpdateConfig::from_set_reference_probability`.
#[trace_gen(Origin::UpdateSet)]
fn generate_update_sets<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Vec<(String, Expr)>, GenError> {
    let update_config = &generator.policy().update_config;
    let pk_prob = update_config.primary_key_update_probability;
    let expr_prob = update_config.expression_value_probability;
    let expr_max_depth = update_config.expression_value_max_depth;
    let from_ref_prob = update_config.from_set_reference_probability;

    // Read the target table from scope
    let table = ctx.tables_in_scope()[0].table.clone();
    let table_columns = table.columns.clone();
    let table_key = stored_literal_table_key(generator.policy(), &table);
    let postgres = generator.policy().dialect == Dialect::Postgres;

    // Collect FROM-side tables for cross-table references
    let from_tables: Vec<_> = if ctx.tables_in_scope().len() > 1 {
        ctx.tables_in_scope()[1..]
            .iter()
            .map(|st| (st.qualifier.clone(), st.table.columns.clone()))
            .collect()
    } else {
        vec![]
    };

    // Build candidate columns: always include non-PK, include PK with probability
    let candidates: Vec<_> = table_columns
        .iter()
        .filter(|c| !c.primary_key || ctx.gen_bool_with_prob(pk_prob))
        .cloned()
        .collect();

    // If all PK columns were filtered out and there are no others, fall back to all columns
    let mut candidates = if candidates.is_empty() {
        table_columns
    } else {
        candidates
    };

    let max_sets = update_config.max_set_clauses.min(candidates.len());
    let min_sets = update_config.min_set_clauses.min(max_sets);
    let num_sets = ctx.gen_range_inclusive(min_sets, max_sets);
    let mut sets = Vec::with_capacity(num_sets);

    // For UPDATE expressions, create a generator with capped depth.
    // Column refs are valid (e.g. SET x = x + 1).
    let update_expr_gen = if expr_prob > 0.0 {
        let mut policy = generator.policy().clone();
        policy.max_expr_depth = expr_max_depth;
        Some(SqlGen::<C>::new(generator.schema().clone(), policy))
    } else {
        None
    };

    for _ in 0..num_sets {
        // PostgreSQL rejects two assignments to one column, so each column
        // is set at most once.
        let col = if postgres {
            candidates.remove(ctx.gen_range(candidates.len()))
        } else {
            ctx.choose(&candidates).unwrap().clone()
        };
        let col = &col;

        // For array columns, 50% chance of read-modify-write expression
        if col.data_type.is_array() && ctx.gen_bool_with_prob(0.5) {
            let col_name = col.name.clone();
            let col_data_type = col.data_type;
            let variant = ctx.gen_range(3);
            let col_ref = Expr::column_ref(ctx, None, col_name.clone());
            let array_expr = match variant {
                0 => {
                    // array_append(col, <literal>)
                    let elem_type = col_data_type
                        .array_element_type()
                        .unwrap_or(DataType::Integer);
                    let lit = generate_literal(ctx, elem_type, generator.policy());
                    let lit_expr = Expr::literal(ctx, lit);
                    Expr::function_call(ctx, "ARRAY_APPEND".to_string(), vec![col_ref, lit_expr])
                }
                1 => {
                    // array_remove(col, <literal>)
                    let elem_type = col_data_type
                        .array_element_type()
                        .unwrap_or(DataType::Integer);
                    let lit = generate_literal(ctx, elem_type, generator.policy());
                    let lit_expr = Expr::literal(ctx, lit);
                    Expr::function_call(ctx, "ARRAY_REMOVE".to_string(), vec![col_ref, lit_expr])
                }
                _ => {
                    // array_cat(col, <array_literal>)
                    let lit = generate_literal(ctx, col_data_type, generator.policy());
                    let lit_expr = Expr::literal(ctx, lit);
                    Expr::function_call(ctx, "ARRAY_CAT".to_string(), vec![col_ref, lit_expr])
                }
            };
            sets.push((col_name, array_expr));
            continue;
        }

        // When FROM is active, try referencing a FROM-side column
        if !from_tables.is_empty() && ctx.gen_bool_with_prob(from_ref_prob) {
            if let Some(expr) = generate_from_column_ref(ctx, col, &from_tables, generator.policy())
            {
                sets.push((col.name.clone(), expr));
                continue;
            }
        }

        if let Some(expr_gen) = &update_expr_gen {
            if ctx.gen_bool_with_prob(expr_prob) {
                let expr = if postgres {
                    generate_typed_expr(expr_gen, ctx, 0, col.data_type)
                } else {
                    generate_expr(expr_gen, ctx, 0)
                };
                if let Ok(expr) = expr {
                    sets.push((col.name.clone(), expr));
                    continue;
                }
            }
        }
        let lit = generate_column_value(generator, ctx, &table, col);
        ctx.remember_stored_literal(&table_key, &col.name, &lit);
        sets.push((col.name.clone(), Expr::literal(ctx, lit)));
    }

    Ok(sets)
}

/// Generate a column reference from a FROM-side table for use in a SET clause.
///
/// Tries to find a type-compatible column from one of the FROM tables. Falls back
/// to any column if no exact type match exists. Returns None if no columns available.
/// PostgreSQL does not convert between type families on assignment, so in
/// that dialect there is no fallback.
fn generate_from_column_ref(
    ctx: &mut Context,
    target_col: &crate::schema::ColumnDef,
    from_tables: &[(String, Vec<crate::schema::ColumnDef>)],
    policy: &crate::policy::Policy,
) -> Option<Expr> {
    // Pick a random FROM table
    let (qualifier, columns) = ctx.choose(from_tables)?;
    if columns.is_empty() {
        return None;
    }

    // Try to find a type-compatible column
    let compatible: Vec<_> = columns
        .iter()
        .filter(|c| c.data_type == target_col.data_type && !c.data_type.is_array())
        .collect();
    let non_array: Vec<_> = columns.iter().filter(|c| !c.data_type.is_array()).collect();
    let source_col = if compatible.is_empty() {
        if policy.dialect == Dialect::Postgres {
            return None;
        }
        // Fall back to any non-array column
        ctx.choose(&non_array)?
    } else {
        ctx.choose(&compatible)?
    };

    // 50% bare ref, 50% expression wrapping the ref (e.g. src.col + 1)
    let col_ref = Expr::column_ref(ctx, Some(qualifier.clone()), source_col.name.clone());
    if ctx.gen_bool_with_prob(0.5) {
        return Some(col_ref);
    }
    if policy.dialect == Dialect::Postgres {
        return Some(pg_from_column_expr(
            ctx,
            col_ref,
            source_col.data_type,
            policy,
        ));
    }
    let lit = generate_literal(ctx, source_col.data_type, policy);
    let lit_expr = Expr::literal(ctx, lit);
    let op = if source_col.data_type == DataType::Text {
        BinOp::Concat
    } else {
        *ctx.choose(&[BinOp::Add, BinOp::Sub, BinOp::Mul]).unwrap()
    };
    Some(Expr::binary_op(ctx, col_ref, op, lit_expr))
}

/// Combine `col_ref`, a column of type `data_type`, with a literal of the same
/// type: `||` for text, `+`, `-` or `*` for numbers, and AND or OR for
/// booleans.
fn pg_from_column_expr(
    ctx: &mut Context,
    col_ref: Expr,
    data_type: DataType,
    policy: &Policy,
) -> Expr {
    let literal = generate_pg_literal(
        ctx,
        data_type,
        PgValueLimit::Unlimited,
        &policy.literal_config,
    );
    let literal = typed_literal_expr(ctx, literal, data_type);
    let operators: &[BinOp] = match data_type {
        DataType::Text => &[BinOp::Concat],
        DataType::Boolean => &[BinOp::And, BinOp::Or],
        DataType::Integer
        | DataType::Numeric
        | DataType::Real
        | DataType::Blob
        | DataType::Null
        | DataType::Any
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => &[BinOp::Add, BinOp::Sub, BinOp::Mul],
    };
    let op = operators[ctx.gen_range(operators.len())];
    Expr::binary_op(ctx, col_ref, op, literal)
}

/// Generate an optional conflict clause (OR ABORT/FAIL/IGNORE/REPLACE/ROLLBACK).
///
/// Uses the existing `or_replace_probability` and `or_ignore_probability` from the config,
/// plus equal weights for Abort, Fail, and Rollback. If neither or_replace nor or_ignore
/// has any probability, no conflict clause is generated.
///
/// `allow_fail` gates OR FAIL. OR FAIL keeps the rows updated before the
/// conflicting one, so for a multi-row UPDATE the surviving rows depend on the
/// order rows are visited — which SQLite and Turso need not share. Callers
/// whose result would then be order-dependent pass `false`.
fn generate_conflict_clause(
    ctx: &mut Context,
    or_replace_prob: f64,
    or_ignore_prob: f64,
    allow_fail: bool,
) -> Option<ConflictClause> {
    // Total probability of getting any conflict clause
    let total_prob = or_replace_prob + or_ignore_prob;
    if total_prob <= 0.0 {
        return None;
    }

    // First decide whether to generate a conflict clause at all
    if !ctx.gen_bool_with_prob(total_prob.min(1.0)) {
        return None;
    }

    // Weighted selection among the five variants.
    // Scale replace/ignore to integer weights, give abort/fail/rollback equal share of the remaining space.
    let replace_w = (or_replace_prob * 100.0) as u32;
    let ignore_w = (or_ignore_prob * 100.0) as u32;
    let other_w = ((replace_w + ignore_w) / 3).max(1);
    let fail_w = if allow_fail { other_w } else { 0 };

    let items = [
        (ConflictClause::Replace, replace_w),
        (ConflictClause::Ignore, ignore_w),
        (ConflictClause::Abort, other_w),
        (ConflictClause::Fail, fail_w),
        (ConflictClause::Rollback, other_w),
    ];

    let weights: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    ctx.weighted_index(&weights).map(|idx| items[idx].0)
}

/// The statement that a conflict clause belongs to.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Write {
    Insert,
    Update,
}

/// `conflict`, or no conflict clause when it would show on `table` a known
/// gap that the policy avoids.
pub(super) fn without_conflict_gap(
    ctx: &mut Context,
    policy: &Policy,
    schema: &Schema,
    table: &Table,
    conflict: Option<ConflictClause>,
    write: Write,
) -> Option<ConflictClause> {
    let gap = match conflict? {
        ConflictClause::Replace if sqlite_may_keep_orphan(schema, table) => {
            KnownGap::ReplaceOrUpsertSkipsCheckInSqlite
        }
        ConflictClause::Replace if replace_may_fail_on_later_unique_index(schema, table, write) => {
            KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite
        }
        ConflictClause::Ignore if table.strict && write == Write::Insert => {
            KnownGap::StrictTypeCheckBeforeRowidConflict
        }
        ConflictClause::Replace
        | ConflictClause::Ignore
        | ConflictClause::Rollback
        | ConflictClause::Abort
        | ConflictClause::Fail => return conflict,
    };
    if !policy.avoids(gap) {
        return conflict;
    }
    ctx.record_avoided_gap(gap);
    None
}

/// Whether SQLite may store an orphan that a REPLACE or an upsert's DO
/// UPDATE writes to `table`
/// ([`KnownGap::ReplaceOrUpsertSkipsCheckInSqlite`]): a foreign key of
/// `table` references a table whose rows the write can change, or `table`
/// has a SET NULL key and a table whose rows the write can change has a
/// trigger, whose writes can fire the action.
pub(super) fn sqlite_may_keep_orphan(schema: &Schema, table: &Table) -> bool {
    let changed = tables_changed_by_write(schema, table);
    let references_changed = table.foreign_keys.iter().any(|fk| {
        schema
            .parent_of(fk)
            .is_some_and(|parent| changed.iter().any(|t| same_table(t, parent)))
    });
    let sets_null = table
        .foreign_keys
        .iter()
        .any(|fk| fk.on_delete == FkAction::SetNull || fk.on_update == FkAction::SetNull);
    references_changed || (sets_null && changed.iter().any(|t| schema.has_trigger(t)))
}

/// Whether a REPLACE write to `table` can show
/// [`KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite`]: the
/// write is an UPDATE of a table that can show the gap, or a table whose
/// rows the write can change has a trigger and some table can show the gap.
/// An UPDATE in the body of a trigger uses the conflict clause of the outer
/// statement, and the schema does not record which tables a trigger writes.
fn replace_may_fail_on_later_unique_index(schema: &Schema, table: &Table, write: Write) -> bool {
    (write == Write::Update && later_unique_index_may_fail(schema, table))
        || (tables_changed_by_write(schema, table)
            .iter()
            .any(|t| schema.has_trigger(t))
            && schema
                .tables
                .iter()
                .any(|t| later_unique_index_may_fail(schema, t)))
}

/// Whether UPDATE OR REPLACE of `table` can show
/// [`KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite`]: the
/// table has two or more UNIQUE indexes, and it has a foreign key or a
/// foreign key references it, whatever the actions. This is broader than
/// the cases that the gap lists, on purpose. An INTEGER PRIMARY KEY is the
/// rowid, not an index, so it does not count.
fn later_unique_index_may_fail(schema: &Schema, table: &Table) -> bool {
    let referenced = schema
        .tables
        .iter()
        .flat_map(|child| &child.foreign_keys)
        .any(|fk| {
            schema
                .parent_of(fk)
                .is_some_and(|parent| same_table(parent, table))
        });
    let rowid = table.rowid_alias();
    let unique_indexes = schema
        .candidate_keys(table)
        .iter()
        .filter(|key| !matches!((key.as_slice(), rowid), ([name], Some(r)) if *name == r.name))
        .count();
    (referenced || !table.foreign_keys.is_empty()) && unique_indexes >= 2
}

/// The tables whose rows a write to `table` can change: `table` itself, and
/// every table with a foreign key whose action changes child rows when a
/// parent row in one of these tables is deleted or updated.
fn tables_changed_by_write<'a>(schema: &'a Schema, table: &'a Table) -> Vec<&'a Table> {
    let mut changed = vec![table];
    let mut grew = true;
    while grew {
        grew = false;
        for child in &schema.tables {
            let acted_on = !changed.iter().any(|t| same_table(t, child))
                && child.foreign_keys.iter().any(|fk| {
                    changes_children(fk)
                        && schema
                            .parent_of(fk)
                            .is_some_and(|parent| changed.iter().any(|t| same_table(t, parent)))
                });
            if acted_on {
                changed.push(child);
                grew = true;
            }
        }
    }
    changed
}

/// Whether the ON DELETE or ON UPDATE action of `fk` changes child rows.
fn changes_children(fk: &ForeignKey) -> bool {
    [fk.on_delete, fk.on_update]
        .into_iter()
        .any(|action| match action {
            FkAction::Cascade | FkAction::SetNull | FkAction::SetDefault => true,
            FkAction::NoAction | FkAction::Restrict => false,
        })
}

/// Whether `a` and `b` are the same table. The generator works on clones of
/// the schema's tables, so the names decide.
fn same_table(a: &Table, b: &Table) -> bool {
    a.name == b.name && a.database == b.database
}

/// Generate a DELETE statement.
#[trace_gen(Origin::Delete)]
pub(crate) fn generate_delete<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    if let Some(stmt) = maybe_write_view(generator, ctx, ViewWrite::Delete) {
        return stmt;
    }
    let delete_config = &generator.policy().delete_config;

    // --- Optional CTE ---
    let with_clause = if ctx.gen_bool_with_prob(delete_config.cte_probability) {
        let (wc, _cte_tables) = generate_with_clause(generator, ctx)?;
        Some(wc)
    } else {
        None
    };

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    ctx.with_table_scope([(table.clone(), None)], |ctx| {
        // Generate optional WHERE clause (almost always have one to avoid deleting everything)
        let where_clause = if ctx.gen_bool_with_prob(delete_config.where_probability) {
            match generate_key_condition(generator, ctx, &table) {
                Some(condition) => Some(condition),
                None => Some(generate_condition(generator, ctx)?),
            }
        } else {
            None
        };

        // --- RETURNING (not yet implemented) ---
        if ctx.gen_bool_with_prob(delete_config.returning_probability) {
            let _ = generate_delete_returning(generator, ctx);
        }

        Ok(Stmt::Delete(DeleteStmt {
            with_clause: with_clause.clone(),
            table: table.qualified_name(),
            where_clause,
            returning: None,
        }))
    })
}

/// Generate a CREATE TABLE statement.
pub fn generate_create_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let create_table_config = &generator.policy().create_table_config;
    let postgres = generator.policy().dialect == Dialect::Postgres;

    // A table that builds a missing foreign key shape goes where the shape
    // needs it.
    let shape = choose_missing_shape(generator, ctx);
    let attached = &generator.schema().attached_databases;
    let target_db = match shape {
        Some(shape) => shape_database(generator, ctx, shape),
        None => {
            let mut choices: Vec<Option<&str>> = vec![None];
            // PostgreSQL has no `temp` schema to name: a TEMP table lives in
            // a schema of the session.
            if !postgres {
                choices.push(Some("temp"));
            }
            for db in attached {
                if db == "temp" {
                    continue;
                }
                choices.push(Some(db.as_str()));
            }
            ctx.choose(&choices).copied().flatten()
        }
    };

    // Generate a unique table name in the target schema, or create again a
    // dropped parent that a foreign key still references. In PostgreSQL, the
    // name is sometimes the name of a table in another schema. A table that
    // builds a shape creates a parent again only for a mutual reference, so
    // that the other builders can change its keys.
    let existing_names = generator.schema().table_names_in_database(target_db);
    let recreated_parent = match shape {
        None => choose_dropped_parent(generator, ctx, target_db, false),
        Some(FkShape::MutualReference) => choose_dropped_parent(generator, ctx, target_db, true),
        Some(_) => None,
    };
    // A trigger body that was written for the dropped table can insert into
    // the new table without its new INTEGER PRIMARY KEY, so that the engine
    // chooses the rowid. A parent that never existed, such as the second
    // table of a mutual reference, has no such body.
    let rowid_gap = KnownGap::MvccAssignsOtherRowids;
    let recreated_parent = match recreated_parent {
        Some(parent)
            if !generator.schema().triggers.is_empty()
                && ctx.trigger_inserts_into(&qualified_table_name(target_db, &parent.name))
                && generator.policy().avoids(rowid_gap) =>
        {
            ctx.record_avoided_gap(rowid_gap);
            None
        }
        recreated_parent => recreated_parent,
    };
    let reused_name = if recreated_parent.is_none()
        && postgres
        && ctx.gen_bool_with_prob(
            generator
                .policy()
                .postgres_config
                .same_name_table_probability,
        ) {
        let mut names: Vec<String> = generator
            .schema()
            .table_names()
            .difference(&existing_names)
            .cloned()
            .collect();
        names.sort();
        ctx.choose(&names).cloned()
    } else {
        None
    };
    let table_name = match (&recreated_parent, reused_name) {
        (Some(parent), _) => parent.name.clone(),
        (None, Some(name)) => name,
        (None, None) => ctx.gen_unique_name("tbl", &existing_names),
    };

    // Generate columns
    let num_cols = ctx.gen_range_inclusive(
        create_table_config.min_columns,
        create_table_config.max_columns,
    );
    let mut columns = Vec::with_capacity(num_cols);
    let mut col_names: std::collections::HashSet<String> = std::collections::HashSet::new();

    // First column is usually the primary key. In PostgreSQL it is a plain
    // integer key, without SQLite's rowid behavior.
    let pk_name = ctx.gen_unique_name("col", &col_names);
    col_names.insert(pk_name.clone());
    let pk_type_name = if postgres {
        choose_pg_type_name(ctx, DataType::Integer, generator.policy())
    } else {
        None
    };
    columns.push(ColumnDefStmt {
        name: pk_name,
        data_type: DataType::Integer,
        type_name: pk_type_name,
        primary_key: true,
        not_null: true,
        unique: false,
        default: None,
        check: None,
        generated: None,
        references: None,
    });

    // Generate additional columns
    for _ in 1..num_cols {
        let data_type = if create_table_config.array_column_probability > 0.0
            && ctx.gen_bool_with_prob(create_table_config.array_column_probability)
        {
            // Pick an array type
            let array_types = [
                DataType::IntegerArray,
                DataType::RealArray,
                DataType::TextArray,
            ];
            *ctx.choose(&array_types).unwrap()
        } else if postgres {
            PG_TYPES[ctx.gen_range(PG_TYPES.len())]
        } else {
            // Pick a non-array type
            let base_types = [
                DataType::Integer,
                DataType::Real,
                DataType::Text,
                DataType::Blob,
                DataType::Numeric,
                DataType::Any,
            ];
            *ctx.choose(&base_types).unwrap()
        };
        let type_name = if postgres {
            choose_pg_type_name(ctx, data_type, generator.policy())
        } else {
            choose_type_name(ctx, data_type)
        };
        let mut not_null = ctx.gen_bool_with_prob(create_table_config.not_null_probability);
        let mut unique = ctx.gen_bool_with_prob(create_table_config.unique_probability);
        let default = if ctx.gen_bool_with_prob(create_table_config.default_probability) {
            let lit = if postgres {
                generate_pg_literal(
                    ctx,
                    data_type,
                    PgValueLimit::of(type_name),
                    &generator.policy().literal_config,
                )
            } else {
                generate_literal(ctx, data_type, generator.policy())
            };
            Some(Expr::literal(ctx, lit))
        } else {
            None
        };
        let name = ctx.gen_unique_name("col", &col_names);
        col_names.insert(name.clone());

        let check = if ctx.gen_bool_with_prob(create_table_config.check_constraint_probability) {
            generate_check_constraint(generator, ctx, &name, data_type)?
        } else {
            None
        };

        // Generated columns cannot have DEFAULT, NOT NULL, or UNIQUE.
        // A generated column without a declared type is not generated: the
        // bundled SQLite 3.50.2 stores an integral REAL that such a column
        // copies from a REAL column as an INTEGER, while Turso and SQLite 3.54
        // keep the REAL.
        let generated = if default.is_none()
            && !matches!(
                data_type,
                DataType::Any
                    | DataType::Blob
                    | DataType::Null
                    | DataType::IntegerArray
                    | DataType::RealArray
                    | DataType::TextArray
            )
            && ctx.gen_bool_with_prob(create_table_config.generated_column_probability)
        {
            generate_gencol_expr(generator, ctx, &columns).ok()
        } else {
            None
        };
        if generated.is_some() {
            not_null = false;
            unique = false;
        }

        columns.push(ColumnDefStmt {
            name,
            data_type,
            type_name,
            primary_key: false,
            not_null,
            unique,
            default,
            check,
            generated,
            references: None,
        });
    }

    // --- CREATE TABLE ... AS SELECT (not yet implemented) ---
    if ctx.gen_bool_with_prob(create_table_config.as_select_probability) {
        return generate_create_table_as_select(generator, ctx);
    }

    let mut table = NewTable {
        database: target_db,
        name: &table_name,
        columns,
        col_names,
        constraints: Vec::new(),
        deferral: None,
    };
    if let Some(parent) = &recreated_parent {
        add_recreated_parent_keys(ctx, &mut table, parent);
    }
    let fk_config = &generator.policy().foreign_key_config;
    if fk_config.composite_unique_probability > 0.0
        && ctx.gen_bool_with_prob(fk_config.composite_unique_probability)
    {
        let eligible: Vec<String> = table
            .columns
            .iter()
            .filter(|c| c.generated.is_none() && !c.data_type.is_array())
            .map(|c| c.name.clone())
            .collect();
        if eligible.len() >= 2 {
            table
                .constraints
                .push(TableConstraint::Unique(ctx.subsequence(&eligible, 2..=2)));
        }
    }

    if let Some(shape) = shape {
        build_shape(
            generator,
            ctx,
            shape,
            &mut table,
            recreated_parent.is_some(),
        );
    }
    if ctx.gen_bool_with_prob(create_table_config.foreign_key_probability) {
        generate_foreign_key(generator, ctx, &mut table);
    }
    let NewTable {
        mut columns,
        constraints,
        ..
    } = table;

    let temporary = match target_db {
        Some("temp") => Some(if ctx.gen_bool() {
            TemporaryKeyword::Temp
        } else {
            TemporaryKeyword::Temporary
        }),
        _ => None,
    };
    let qualified_table_name = match target_db {
        Some("temp") => table_name,
        Some(db) => format!("{db}.{table_name}"),
        None => table_name,
    };
    if postgres {
        for column in &columns {
            if let Some(type_name) = column.type_name {
                ctx.set_column_type_name(&qualified_table_name, &column.name, type_name);
            }
        }
    }

    // Force STRICT when any column has an array type (arrays require STRICT tables).
    let has_array_column = columns.iter().any(|c| c.data_type.is_array());
    let strict = has_array_column || ctx.gen_bool_with_prob(create_table_config.strict_probability);

    // STRICT tables allow only INT, INTEGER, REAL, TEXT, BLOB and ANY:
    // convert the other types to Integer and declare an untyped column ANY.
    // The bundled SQLite does not type-check generated columns in STRICT tables, so drop them.
    if strict {
        for col in &mut columns {
            if matches!(col.data_type, DataType::Null | DataType::Numeric) {
                col.data_type = DataType::Integer;
                col.type_name = None;
            }
            if col.data_type == DataType::Any {
                col.type_name = Some("ANY");
            }
            col.generated = None;
        }
    }

    Ok(Stmt::CreateTable(CreateTableStmt {
        table: qualified_table_name,
        columns,
        constraints,
        if_not_exists: ctx.gen_bool_with_prob(create_table_config.if_not_exists_probability),
        strict,
        temporary,
    }))
}

/// Pick the type name to declare a column of type `data_type` with, when it
/// is not the name of the type itself. A NUMERIC column is declared with one
/// of several type names that SQLite gives NUMERIC affinity.
fn choose_type_name(ctx: &mut Context, data_type: DataType) -> Option<&'static str> {
    const NUMERIC_NAMES: [&str; 5] = [
        "NUMERIC",
        "DECIMAL(10,2)",
        "BOOLEAN",
        "DATETIME",
        "NUMERIC(5)",
    ];
    match data_type {
        DataType::Numeric => Some(NUMERIC_NAMES[ctx.gen_range(NUMERIC_NAMES.len())]),
        _ => None,
    }
}

/// Pick the PostgreSQL type name of a column of type family `data_type`:
/// with `PostgresConfig::limited_type_probability` a type with a range or
/// length limit, otherwise the widest type of the family.
pub(super) fn choose_pg_type_name(
    ctx: &mut Context,
    data_type: DataType,
    policy: &Policy,
) -> Option<&'static str> {
    let widest = pg_type_name(data_type)?;
    let limited = pg_limited_type_names(data_type);
    if !limited.is_empty()
        && ctx.gen_bool_with_prob(policy.postgres_config.limited_type_probability)
    {
        Some(limited[ctx.gen_range(limited.len())])
    } else {
        Some(widest)
    }
}

/// A PostgreSQL type name, as the generator writes it, in the form that
/// PostgreSQL's `format_type` prints it.
pub(super) fn pg_format_type(type_name: &str) -> String {
    match type_name.strip_prefix("varchar") {
        Some(length) => format!("character varying{length}"),
        None => type_name.to_string(),
    }
}

/// Generate a DROP TABLE statement.
///
/// PostgreSQL refuses to drop a table that a foreign key of another table
/// references, and the generator writes no CASCADE, so such a drop keeps
/// the table. A PostgreSQL run that tried such drops kept a larger schema,
/// and the checks after each statement, which read every table, made a
/// seed take about twice as long. So a PostgreSQL drop picks a table that no
/// other table references, unless every table is referenced (a cycle of
/// foreign keys).
pub fn generate_drop_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let policy = generator.policy();
    let schema = generator.schema();
    let mut candidates: Vec<&Table> = match policy.dialect {
        Dialect::Sqlite => Vec::new(),
        Dialect::Postgres => schema
            .tables
            .iter()
            .filter(|table| !is_referenced_by_another_table(schema, table))
            .collect(),
    };
    if candidates.is_empty() {
        candidates = schema.tables.iter().collect();
    }
    if candidates.is_empty() {
        return Err(GenError::schema_empty("tables"));
    }
    let gap = KnownGap::DropTableUndercountsMissingParentInSqlite;
    if policy.avoids(gap) {
        let in_transaction = ctx.transaction().is_open();
        let before = candidates.len();
        candidates
            .retain(|table| !drop_can_undercount_missing_parent(schema, table, in_transaction));
        if candidates.len() < before {
            ctx.record_avoided_gap(gap);
        }
    }
    let Some(table) = ctx.choose(&candidates).copied() else {
        // Every table would show the gap: write DROP TABLE IF EXISTS of a
        // new name, which drops nothing.
        let names = schema.tables.iter().map(|t| t.name.clone()).collect();
        return Ok(Stmt::DropTable(DropTableStmt {
            table: ctx.gen_unique_name("tbl", &names),
            if_exists: true,
        }));
    };

    Ok(Stmt::DropTable(DropTableStmt {
        table: table.qualified_name(),
        if_exists: ctx.gen_bool_with_prob(policy.drop_table_config.if_exists_probability),
    }))
}

/// Whether DROP TABLE of `table` can show
/// [`KnownGap::DropTableUndercountsMissingParentInSqlite`]: a foreign key of
/// `table` has no parent table, and SQLite deletes the rows of `table`
/// before it drops it. SQLite does that when a foreign key references
/// `table`, or when deferred violations are open, which needs an open
/// transaction.
fn drop_can_undercount_missing_parent(
    schema: &Schema,
    table: &Table,
    in_transaction: bool,
) -> bool {
    let has_missing_parent = table
        .foreign_keys
        .iter()
        .any(|fk| schema.parent_of(fk).is_none());
    let is_referenced = || {
        schema
            .tables
            .iter()
            .flat_map(|t| &t.foreign_keys)
            .any(|fk| fk.parent_table == table.name && fk.parent_database == table.database)
    };
    has_missing_parent && (in_transaction || is_referenced())
}

/// Generate an ALTER TABLE statement.
#[trace_gen(Origin::AlterTable)]
pub fn generate_alter_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let alter_config = &generator.policy().alter_table_config;

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    let action = generate_alter_table_action(generator, ctx, &table, alter_config)?;

    Ok(Stmt::AlterTable(AlterTableStmt {
        table: table.qualified_name(),
        action,
    }))
}

/// Generate an ALTER TABLE action.
#[trace_gen(Origin::AlterTableAction)]
fn generate_alter_table_action<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &crate::schema::Table,
    config: &AlterTableConfig,
) -> Result<AlterTableAction, GenError> {
    let weights = &config.action_weights;

    let policy = generator.policy();
    let postgres = policy.dialect == Dialect::Postgres;
    let unkeyed_columns: Vec<_> = table.columns.iter().filter(|c| !c.primary_key).collect();
    let mut droppable_columns = unkeyed_columns.clone();
    if policy.avoids(KnownGap::TursopgRefusesDropConstrainedColumn) {
        droppable_columns.retain(|c| !is_constrained_column(generator.schema(), table, &c.name));
    }
    let drop_column_narrowed = droppable_columns.len() < unkeyed_columns.len();
    let can_drop_column = !droppable_columns.is_empty();
    let can_rename_column = !table.columns.is_empty();

    // Build weights, disabling impossible actions
    let items = [
        (AlterTableActionKind::RenameTo, weights.rename_table),
        (AlterTableActionKind::AddColumn, weights.add_column),
        (
            AlterTableActionKind::DropColumn,
            if can_drop_column {
                weights.drop_column
            } else {
                0
            },
        ),
        (
            AlterTableActionKind::RenameColumn,
            if can_rename_column {
                weights.rename_column
            } else {
                0
            },
        ),
    ];

    let weight_vec: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    let idx = ctx.weighted_index(&weight_vec).ok_or_else(|| {
        GenError::exhausted(
            "alter_table_action",
            "no valid alter table actions available",
        )
    })?;

    let existing_table_names = generator
        .schema()
        .table_names_in_database(table.database.as_deref());
    let existing_col_names: std::collections::HashSet<String> =
        table.columns.iter().map(|c| c.name.clone()).collect();

    match items[idx].0 {
        AlterTableActionKind::RenameTo => {
            let new_name = ctx.gen_unique_name_excluding("tbl", &existing_table_names, &table.name);
            if postgres {
                let renamed = Table {
                    name: new_name.clone(),
                    ..table.clone()
                };
                ctx.rename_table_type_names(&table.qualified_name(), &renamed.qualified_name());
            }
            Ok(AlterTableAction::RenameTo(new_name))
        }
        AlterTableActionKind::AddColumn => {
            let col_name = ctx.gen_unique_name("col", &existing_col_names);

            let (data_type, type_name) = if postgres {
                let data_type = PG_TYPES[ctx.gen_range(PG_TYPES.len())];
                let type_name = choose_pg_type_name(ctx, data_type, generator.policy());
                if let Some(type_name) = type_name {
                    ctx.set_column_type_name(&table.qualified_name(), &col_name, type_name);
                }
                (data_type, type_name)
            } else {
                let types = [
                    DataType::Integer,
                    DataType::Real,
                    DataType::Text,
                    DataType::Blob,
                    DataType::Numeric,
                    DataType::Any,
                ];
                let data_type = *ctx.choose(&types).unwrap();
                let type_name = match data_type {
                    DataType::Any if table.strict => Some("ANY"),
                    DataType::Numeric if table.strict => Some("INTEGER"),
                    _ => choose_type_name(ctx, data_type),
                };
                (data_type, type_name)
            };
            let mut not_null = ctx.gen_bool_with_prob(config.not_null_probability);
            if not_null && policy.avoids(KnownGap::TursopgRefusesAddColumnNotNull) {
                not_null = false;
                ctx.record_avoided_gap(KnownGap::TursopgRefusesAddColumnNotNull);
            }

            Ok(AlterTableAction::AddColumn(Box::new(ColumnDefStmt {
                name: col_name,
                data_type,
                type_name,
                primary_key: false,
                not_null,
                unique: false,
                default: None,
                check: None,
                generated: None,
                references: None,
            })))
        }
        AlterTableActionKind::DropColumn => {
            if drop_column_narrowed {
                ctx.record_avoided_gap(KnownGap::TursopgRefusesDropConstrainedColumn);
            }
            let col = ctx.choose(&droppable_columns).unwrap();
            Ok(AlterTableAction::DropColumn(col.name.clone()))
        }
        AlterTableActionKind::RenameColumn => {
            let col = ctx.choose(&table.columns).unwrap();
            let new_name = ctx.gen_unique_name("col", &existing_col_names);
            if postgres {
                ctx.rename_column_type_name(&table.qualified_name(), &col.name, &new_name);
            }

            Ok(AlterTableAction::RenameColumn {
                old_name: col.name.clone(),
                new_name,
            })
        }
    }
}

/// The longest identifier that PostgreSQL keeps whole, in bytes.
pub const PG_MAX_IDENTIFIER_BYTES: usize = 63;

/// Generate a CREATE INDEX statement.
pub fn generate_create_index<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let create_index_config = &generator.policy().create_index_config;

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    // Generate unique index name.
    //
    // Note: SQLite's grammar does NOT accept TEMP/TEMPORARY on
    // CREATE INDEX. Indexes on temp tables are created via either
    // `CREATE INDEX temp.<name>` or by indexing an unqualified temp
    // table; the index implicitly lives in the temp schema.
    let existing_names = generator
        .schema()
        .index_names_in_database(table.database.as_deref());
    let postgres = generator.policy().dialect == Dialect::Postgres;
    let mut index_name = ctx.gen_unique_name(&format!("idx_{}", table.name), &existing_names);
    // PostgreSQL cuts identifiers at 63 bytes and tursopg does not, so a
    // longer name leaves out the table name.
    if index_name.len() > PG_MAX_IDENTIFIER_BYTES
        && generator
            .policy()
            .avoids(KnownGap::TursopgKeepsLongIdentifiers)
    {
        index_name = ctx.gen_unique_name("idx", &existing_names);
        ctx.record_avoided_gap(KnownGap::TursopgKeepsLongIdentifiers);
    }
    // PostgreSQL creates the index in the schema of its table and accepts no
    // schema on the index name; SQLite takes the schema from the index name.
    let (qualified_index_name, table_name) = match (table.database.as_deref(), postgres) {
        (Some(db), false) => (format!("{db}.{index_name}"), table.name.clone()),
        (None, false) => (index_name, table.name.clone()),
        (_, true) => (index_name, table.qualified_name()),
    };

    // Select columns for the index
    let max_cols = table.columns.len().min(create_index_config.max_columns);
    let num_cols = ctx.gen_range_inclusive(1, max_cols);
    let columns: Vec<String> = (0..num_cols)
        .filter_map(|_| ctx.choose(&table.columns).map(|c| c.name.clone()))
        .collect();

    if columns.is_empty() {
        return Err(GenError::exhausted("create_index", "no columns for index"));
    }

    // --- Partial index (not yet implemented) ---
    if ctx.gen_bool_with_prob(create_index_config.partial_index_probability) {
        let _ = generate_partial_index(generator, ctx);
    }

    // --- Expression index (not yet implemented) ---
    if ctx.gen_bool_with_prob(create_index_config.expression_index_probability) {
        let _ = generate_expression_index(generator, ctx);
    }

    let mut unique = ctx.gen_bool_with_prob(create_index_config.unique_probability);
    let if_not_exists = ctx.gen_bool_with_prob(create_index_config.if_not_exists_probability);
    if unique && let Some(gap) = unique_index_gap(generator, &table, &columns) {
        unique = false;
        ctx.record_avoided_gap(gap);
    }

    Ok(Stmt::CreateIndex(CreateIndexStmt {
        name: qualified_index_name,
        table: table_name,
        columns,
        unique,
        if_not_exists,
    }))
}

/// The avoided gap that a new unique index on `columns` of `table` would
/// show through a foreign key that references `table`, if any.
fn unique_index_gap<C: Capabilities>(
    generator: &SqlGen<C>,
    table: &Table,
    columns: &[String],
) -> Option<KnownGap> {
    let schema = generator.schema();
    let policy = generator.policy();
    let parent_keys: Vec<Vec<String>> = schema
        .tables
        .iter()
        .flat_map(|child| &child.foreign_keys)
        .filter(|fk| fk.parent_table == table.name && fk.parent_database == table.database)
        .filter_map(|fk| schema.referenced_columns(fk))
        .collect();
    let repeats_column = columns
        .iter()
        .enumerate()
        .any(|(i, c)| columns[..i].contains(c));
    // SQLite matches an index to a parent key when every index column is
    // in the key, so an index (c, c) matches the key (c, d).
    let matches_with_repeat = |key: &Vec<String>| {
        repeats_column && key.len() == columns.len() && columns.iter().all(|c| key.contains(c))
    };
    let repeated_gap = KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite;
    if policy.avoids(repeated_gap) && parent_keys.iter().any(matches_with_repeat) {
        return Some(repeated_gap);
    }
    let existing_keys = schema.candidate_keys(table);
    let only_permutation = |key: &Vec<String>| {
        !repeats_column
            && key.as_slice() != columns
            && key.len() == columns.len()
            && columns.iter().all(|c| key.contains(c))
            && !existing_keys.contains(key)
    };
    let permuted_gap = KnownGap::PermutedParentKeyIsMismatch;
    if policy.avoids(permuted_gap) && parent_keys.iter().any(only_permutation) {
        return Some(permuted_gap);
    }
    None
}

/// Generate a DROP INDEX statement.
pub fn generate_drop_index<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let policy = generator.policy();
    let schema = generator.schema();
    let drop_index_config = &policy.drop_index_config;
    let ident_config = &policy.identifier_config;

    let mut indexes: Vec<&Index> = schema.indexes.iter().collect();

    // A drop that leaves a foreign key only a key in another column order
    // shows a different gap in each dialect.
    for gap in [
        KnownGap::PermutedParentKeyIsMismatch,
        KnownGap::TursopgRefusesDropOfLastKeyOrderIndex,
    ] {
        if policy.avoids(gap) {
            let count = indexes.len();
            indexes.retain(|index| !leaves_permuted_parent_key(schema, index));

            if indexes.len() < count {
                ctx.record_avoided_gap(gap);
            }
        }
    }

    // Try to use an existing index, or generate a plausible name
    let index_name = if let Some(index) = ctx.choose(&indexes) {
        index.qualified_name()
    } else {
        format!("idx_{}", ctx.gen_range(ident_config.name_suffix_range))
    };

    Ok(Stmt::DropIndex(DropIndexStmt {
        name: index_name,
        if_exists: ctx.gen_bool_with_prob(drop_index_config.if_exists_probability),
    }))
}

/// Whether dropping `index` leaves a foreign key whose parent key only
/// matches a remaining key in another column order.
fn leaves_permuted_parent_key(schema: &Schema, index: &Index) -> bool {
    if !index.unique {
        return false;
    }
    let Some(parent) = schema.table_in_database(&index.table_name, index.database.as_deref())
    else {
        return false;
    };
    let remaining = schema.candidate_keys_after_drop(parent, &index.name);
    let same_columns =
        |a: &[String], b: &[String]| a.len() == b.len() && a.iter().all(|c| b.contains(c));
    schema
        .tables
        .iter()
        .flat_map(|table| &table.foreign_keys)
        .filter(|fk| fk.parent_table == parent.name && fk.parent_database == parent.database)
        .filter_map(|fk| schema.referenced_columns(fk))
        .any(|key| {
            !remaining.contains(&key) && remaining.iter().any(|other| same_columns(other, &key))
        })
}

/// Generate a PRAGMA foreign_key_list statement.
fn generate_pragma_foreign_key_list<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    Ok(Stmt::PragmaForeignKeyList(PragmaForeignKeyListStmt {
        database: table.database.clone(),
        table: table.unqualified_name().to_string(),
    }))
}

/// Generate `PRAGMA defer_foreign_keys`. Half of the statements set it ON,
/// because ON defers every foreign key until COMMIT. A quarter set it OFF,
/// and a quarter read it, which shows whether both engines reset the flag at
/// the end of a transaction. To avoid
/// [`KnownGap::RemovedForgottenOrphanUndercountsInSqlite`], a statement
/// that would set it OFF in an open transaction reads it instead.
fn generate_pragma_defer_foreign_keys(policy: &Policy, ctx: &mut Context) -> Stmt {
    let value = match ctx.gen_range(4) {
        0 => None,
        1 => Some(false),
        _ => Some(true),
    };
    let gap = KnownGap::RemovedForgottenOrphanUndercountsInSqlite;
    if value == Some(false) && ctx.transaction().is_open() && policy.avoids(gap) {
        ctx.record_avoided_gap(gap);
        return Stmt::PragmaDeferForeignKeys(None);
    }
    Stmt::PragmaDeferForeignKeys(value)
}

/// Generate a CREATE TRIGGER statement. In foreign key runs it is often a
/// trigger on a key table (`generate_key_table_trigger`).
#[trace_gen(Origin::CreateTrigger)]
pub fn generate_create_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    if let Some(trigger) = generate_key_table_trigger(generator, ctx) {
        return Ok(Stmt::CreateTrigger(trigger));
    }
    if let Some(trigger) = generate_recursive_trigger(generator, ctx) {
        return Ok(Stmt::CreateTrigger(trigger));
    }
    let trigger_config = &generator.policy().trigger_config;
    let ident_config = &generator.policy().identifier_config;

    let table = ctx
        .choose(&generator.schema().tables)
        .ok_or_else(|| GenError::schema_empty("tables"))?
        .clone();

    // Generate unique trigger name
    let trigger_name = format!(
        "trg_{}_{}",
        table.name,
        ctx.gen_range(ident_config.name_suffix_range)
    );

    // Select timing (BEFORE, AFTER, INSTEAD OF)
    let mut timing = generate_trigger_timing(ctx, generator)?;

    // An INSTEAD OF trigger is on a view. Without a view, it stays on the
    // table, which both engines refuse. A policy that creates views usually
    // gives the trigger another timing until a view exists.
    let creates_views = generator.policy().stmt_weights.create_view > 0;
    if timing == TriggerTiming::InsteadOf
        && creates_views
        && generator.schema().readable_views().next().is_none()
        && ctx.gen_bool_with_prob(0.8)
    {
        timing = if ctx.gen_bool() {
            TriggerTiming::Before
        } else {
            TriggerTiming::After
        };
    }
    if timing == TriggerTiming::InsteadOf
        && generator.policy().dialect == Dialect::Sqlite
        && let Some(view) = choose_trigger_view(generator.schema(), ctx)
    {
        return Ok(Stmt::CreateTrigger(generate_view_trigger(
            generator, ctx, &view,
        )));
    }

    // Select event (INSERT, UPDATE, DELETE)
    let event = generate_trigger_event(ctx, generator, &table)?;

    // Generate FOR EACH ROW
    let for_each_row = ctx.gen_bool_with_prob(trigger_config.for_each_row_probability);

    // Generate optional WHEN clause
    let when_clause = if ctx.gen_bool_with_prob(trigger_config.when_probability) {
        Some(ctx.with_table_scope([(table.clone(), None)], |ctx| {
            generate_trigger_when(generator, ctx)
        })?)
    } else {
        None
    };

    // Generate trigger body (one or more statements)
    let body = generate_trigger_body(generator, ctx, trigger_config)?;

    // IF NOT EXISTS
    let if_not_exists = ctx.gen_bool_with_prob(trigger_config.if_not_exists_probability);

    // TEMP triggers can target tables in any database; non-temp
    // triggers must target tables in their own schema. Emit
    // `CREATE TEMP TRIGGER` whenever the target lives in the temp
    // schema (required) OR randomly for main-schema tables (so the
    // fuzzer exercises temp-trigger-on-main paths).
    let target_is_temp = matches!(table.database.as_deref(), Some("temp"));
    let event_kind = match &event {
        TriggerEvent::Insert => TriggerEventKind::Insert,
        TriggerEvent::Update(_) => TriggerEventKind::Update,
        TriggerEvent::Delete => TriggerEventKind::Delete,
    };
    let temporary = target_is_temp
        || (ctx.gen_bool_with_prob(0.2)
            && !avoids_second_temp_trigger(generator, ctx, &table.name, timing, event_kind)
            && !avoids_temp_trigger_on_attached_table(
                generator,
                ctx,
                &table,
                when_clause.as_ref(),
                &body,
            ));

    Ok(Stmt::CreateTrigger(CreateTriggerStmt {
        name: trigger_name,
        // SQLite's grammar does not accept a schema qualifier on the
        // target of CREATE TRIGGER (`ON temp.t` is a parse error).
        // The trigger's schema is determined by the `TEMP` keyword and
        // by any qualifier on the trigger NAME, not the target.
        table: table.unqualified_name().to_string(),
        timing,
        event,
        for_each_row,
        when_clause,
        body,
        if_not_exists,
        temporary,
    }))
}

/// Whether the generator must not make a new TEMP trigger on the table or
/// view `name` of another database, because the object has a TEMP trigger
/// for the same `timing` and `event`, and the policy avoids
/// [`KnownGap::TempTriggersFireInHashOrderInSqlite`].
pub(super) fn avoids_second_temp_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    name: &str,
    timing: TriggerTiming,
    event: TriggerEventKind,
) -> bool {
    let gap = KnownGap::TempTriggersFireInHashOrderInSqlite;
    let avoided = generator.policy().avoids(gap)
        && generator.schema().has_temp_trigger_for(name, timing, event);
    if avoided {
        ctx.record_avoided_gap(gap);
    }
    avoided
}

/// Whether the generator must not make a TEMP trigger on `table` with
/// `when_clause` and `body`: `table` is in an attached database, the
/// trigger names a table or view of the temp or the main database, and the
/// policy avoids [`KnownGap::TempTriggerBodyResolvedInOtherDatabase`]. An
/// object counts as named when its name is a word of the SQL of the WHEN
/// clause or of a statement of the body.
fn avoids_temp_trigger_on_attached_table<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    table: &Table,
    when_clause: Option<&Expr>,
    body: &[TriggerStmt],
) -> bool {
    let gap = KnownGap::TempTriggerBodyResolvedInOtherDatabase;
    let attached = !matches!(table.database.as_deref(), None | Some("temp"));
    if !attached || !generator.policy().avoids(gap) {
        return false;
    }
    let schema = generator.schema();
    let in_temp_or_main = |database: Option<&str>| matches!(database, None | Some("temp"));
    let names: Vec<&str> = schema
        .tables
        .iter()
        .filter(|t| in_temp_or_main(t.database.as_deref()))
        .map(|t| t.name.as_str())
        .chain(
            schema
                .views
                .iter()
                .filter(|v| in_temp_or_main(v.database.as_deref()))
                .map(|v| v.name.as_str()),
        )
        .collect();
    let mut texts = when_clause
        .map(ToString::to_string)
        .into_iter()
        .chain(body.iter().map(ToString::to_string));
    let names_other = texts.any(|sql| names.iter().any(|name| names_identifier(&sql, name)));
    if names_other {
        ctx.record_avoided_gap(gap);
    }
    names_other
}

/// Whether `name` is a word of `sql`: an occurrence that is not a part of
/// a longer identifier.
fn names_identifier(sql: &str, name: &str) -> bool {
    sql.match_indices(name).any(|(start, _)| {
        let before = sql[..start].chars().next_back();
        let after = sql[start + name.len()..].chars().next();
        !before.is_some_and(is_identifier_char) && !after.is_some_and(is_identifier_char)
    })
}

/// Generate trigger timing (BEFORE, AFTER, INSTEAD OF).
fn generate_trigger_timing<C: Capabilities>(
    ctx: &mut Context,
    generator: &SqlGen<C>,
) -> Result<TriggerTiming, GenError> {
    let weights = &generator.policy().trigger_config.timing_weights;
    let items = [
        (TriggerTiming::Before, weights.before),
        (TriggerTiming::After, weights.after),
        (TriggerTiming::InsteadOf, weights.instead_of),
    ];

    let weight_vec: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    let idx = ctx
        .weighted_index(&weight_vec)
        .ok_or_else(|| GenError::exhausted("trigger_timing", "no valid trigger timing options"))?;
    Ok(items[idx].0)
}

/// Generate trigger event (INSERT, UPDATE, DELETE).
fn generate_trigger_event<C: Capabilities>(
    ctx: &mut Context,
    generator: &SqlGen<C>,
    table: &crate::schema::Table,
) -> Result<TriggerEvent, GenError> {
    let trigger_config = &generator.policy().trigger_config;
    let weights = &trigger_config.event_weights;
    let items = [
        (TriggerEventKind::Insert, weights.insert),
        (TriggerEventKind::Update, weights.update),
        (TriggerEventKind::Delete, weights.delete),
    ];

    let weight_vec: Vec<u32> = items.iter().map(|(_, w)| *w).collect();
    let idx = ctx
        .weighted_index(&weight_vec)
        .ok_or_else(|| GenError::exhausted("trigger_event", "no valid trigger event options"))?;

    Ok(match items[idx].0 {
        TriggerEventKind::Insert => TriggerEvent::Insert,
        TriggerEventKind::Update => {
            // UPDATE event - optionally with specific columns
            if ctx.gen_bool_with_prob(trigger_config.update_of_columns_probability)
                && !table.columns.is_empty()
            {
                let num_cols = ctx.gen_range_inclusive(
                    1,
                    trigger_config
                        .max_update_of_columns
                        .min(table.columns.len()),
                );
                let columns: Vec<String> = (0..num_cols)
                    .filter_map(|_| ctx.choose(&table.columns).map(|c| c.name.clone()))
                    .collect();
                TriggerEvent::Update(columns)
            } else {
                TriggerEvent::Update(vec![])
            }
        }
        TriggerEventKind::Delete => TriggerEvent::Delete,
    })
}

/// Generate the WHEN clause for a trigger.
#[trace_gen(Origin::TriggerWhen)]
fn generate_trigger_when<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Expr, GenError> {
    // Generate a simple condition using NEW or OLD references
    generate_condition(generator, ctx)
}

/// Generate the body of a trigger.
#[trace_gen(Origin::TriggerBody)]
fn generate_trigger_body<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    config: &crate::policy::TriggerConfig,
) -> Result<Vec<TriggerStmt>, GenError> {
    let num_stmts = ctx.gen_range_inclusive(config.min_body_statements, config.max_body_statements);
    let mut body = Vec::with_capacity(num_stmts);

    for _ in 0..num_stmts {
        let stmt = generate_trigger_body_stmt(generator, ctx)?;
        body.push(stmt);
    }

    Ok(body)
}

/// Generate a single statement for a trigger body.
fn generate_trigger_body_stmt<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<TriggerStmt, GenError> {
    let body_weights = &generator.policy().trigger_config.body_stmt_weights;

    let weights = [
        (TriggerBodyStmtKind::Insert, body_weights.insert),
        (TriggerBodyStmtKind::Update, body_weights.update),
        (TriggerBodyStmtKind::Delete, body_weights.delete),
        (TriggerBodyStmtKind::Select, body_weights.select),
    ];

    let weight_vec: Vec<u32> = weights.iter().map(|(_, w)| *w).collect();
    let idx = ctx.weighted_index(&weight_vec).ok_or_else(|| {
        GenError::exhausted(
            "trigger_body_stmt",
            "no valid trigger body statement options",
        )
    })?;

    let policy = generator.policy();
    match weights[idx].0 {
        TriggerBodyStmtKind::Insert => match generate_insert(generator, ctx)? {
            Stmt::Insert(mut stmt) => {
                stmt.conflict = without_replace_in_trigger_body(ctx, policy, stmt.conflict);
                ctx.remember_trigger_insert_target(stmt.table.clone());
                Ok(TriggerStmt::Insert(stmt))
            }
            _ => unreachable!(),
        },
        TriggerBodyStmtKind::Update => match generate_update(generator, ctx)? {
            Stmt::Update(mut stmt) => {
                stmt.conflict = without_replace_in_trigger_body(ctx, policy, stmt.conflict);
                Ok(TriggerStmt::Update(stmt))
            }
            _ => unreachable!(),
        },
        TriggerBodyStmtKind::Delete => match generate_delete(generator, ctx)? {
            Stmt::Delete(stmt) => Ok(TriggerStmt::Delete(stmt)),
            _ => unreachable!(),
        },
        TriggerBodyStmtKind::Select => match generate_select(generator, ctx)? {
            Stmt::Select(stmt) => Ok(TriggerStmt::Select(Box::new(
                without_clauses_that_sqlite_drops(ctx, policy, stmt),
            ))),
            _ => unreachable!(),
        },
    }
}

/// `stmt`, a SELECT statement of a trigger body, without its ORDER BY and
/// without the DISTINCT of its last SELECT core, while the policy avoids
/// [`KnownGap::TriggerSelectKeepsOrderByAndDistinct`]. SQLite drops these
/// clauses because the trigger does not use the rows.
fn without_clauses_that_sqlite_drops(
    ctx: &mut Context,
    policy: &Policy,
    mut stmt: SelectStmt,
) -> SelectStmt {
    let gap = KnownGap::TriggerSelectKeepsOrderByAndDistinct;
    let distinct = match stmt.compounds.last() {
        Some(arm) => arm.distinct,
        None => stmt.distinct,
    };
    if !policy.avoids(gap) || (stmt.order_by.is_empty() && !distinct) {
        return stmt;
    }
    ctx.record_avoided_gap(gap);
    stmt.order_by.clear();
    match stmt.compounds.last_mut() {
        Some(arm) => arm.distinct = false,
        None => stmt.distinct = false,
    }
    stmt
}

/// `conflict`, or no conflict clause in place of OR REPLACE while the policy
/// avoids [`KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite`].
/// A trigger body runs after later statements change the schema, for
/// example a new foreign key or a new UNIQUE index, so the check of
/// [`without_conflict_gap`] when the generator writes the body is not
/// enough.
pub(super) fn without_replace_in_trigger_body(
    ctx: &mut Context,
    policy: &Policy,
    conflict: Option<ConflictClause>,
) -> Option<ConflictClause> {
    let gap = KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite;
    if matches!(conflict, Some(ConflictClause::Replace)) && policy.avoids(gap) {
        ctx.record_avoided_gap(gap);
        return None;
    }
    conflict
}

/// The qualified name of the table `name` in `database`, as
/// [`Table::qualified_name`] writes it.
fn qualified_table_name(database: Option<&str>, name: &str) -> String {
    match database {
        Some(db) => format!("{db}.{name}"),
        None => name.to_string(),
    }
}

/// Generate a DROP TRIGGER statement.
fn generate_drop_trigger<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Stmt, GenError> {
    let trigger_config = &generator.policy().trigger_config;
    let ident_config = &generator.policy().identifier_config;

    let triggers = &generator.schema().triggers;
    if trigger_config.drop_existing_probability > 0.0
        && !triggers.is_empty()
        && ctx.gen_bool_with_prob(trigger_config.drop_existing_probability)
    {
        let trigger = ctx.choose(triggers).expect("not empty");
        return Ok(Stmt::DropTrigger(DropTriggerStmt {
            name: trigger.qualified_name(),
            if_exists: ctx.gen_bool_with_prob(trigger_config.if_exists_probability),
        }));
    }

    // Generate a plausible trigger name
    let table = ctx.choose(&generator.schema().tables);
    let trigger_name = if let Some(t) = table {
        format!(
            "trg_{}_{}",
            t.name,
            ctx.gen_range(ident_config.name_suffix_range)
        )
    } else {
        format!("trg_{}", ctx.gen_range(ident_config.name_suffix_range))
    };

    Ok(Stmt::DropTrigger(DropTriggerStmt {
        name: trigger_name,
        if_exists: ctx.gen_bool_with_prob(trigger_config.if_exists_probability),
    }))
}

// ---- INSERT features ----

#[trace_gen(Origin::InsertSelect)]
fn generate_insert_select<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Vec<Vec<Expr>>, GenError> {
    todo!("INSERT ... SELECT generation")
}

#[trace_gen(Origin::InsertDefaultValues)]
fn generate_insert_default_values<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Stmt, GenError> {
    todo!("INSERT ... DEFAULT VALUES generation")
}

#[trace_gen(Origin::InsertReturning)]
fn generate_insert_returning<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Vec<Expr>, GenError> {
    todo!("INSERT ... RETURNING generation")
}

// ---- UPDATE features ----

/// Generate the FROM clause for an UPDATE ... FROM statement.
///
/// Supports self-join (target table with mandatory alias), other tables, and
/// optional JOINs after the FROM table. Returns the FromClause, any JoinClauses,
/// and the list of tables to push into scope.
#[trace_gen(Origin::UpdateFrom)]
fn generate_update_from<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    target_table: &crate::schema::Table,
) -> Result<Option<UpdateFromResult>, GenError> {
    let update_config = &generator.policy().update_config;
    let schema_tables = &generator.schema().tables;

    // Decide: self-join (FROM target AS alias) or a different table
    let is_self_join = ctx.gen_bool_with_prob(update_config.self_join_probability);

    let from_table = if is_self_join {
        target_table.clone()
    } else {
        let candidates: Vec<_> = schema_tables
            .iter()
            .filter(|t| t.qualified_name() != target_table.qualified_name())
            .cloned()
            .collect();
        match ctx.choose(&candidates).cloned() {
            Some(t) => t,
            None => return Ok(None),
        }
    };

    // Self-joins and same-name tables require an alias to avoid ambiguity
    let needs_alias = is_self_join
        || from_table.name == target_table.name
        || (generator.policy().identifier_config.generate_table_aliases
            && ctx.gen_bool_with_prob(generator.policy().select_config.table_alias_probability));
    let use_subquery_source = ctx.gen_bool_with_prob(update_config.subquery_from_probability);
    let alias = if needs_alias || use_subquery_source {
        Some(ctx.next_table_alias())
    } else {
        None
    };

    let from_clause = crate::ast::FromClause {
        source: if use_subquery_source {
            crate::ast::FromSource::Derived(Box::new(crate::ast::SelectStmt {
                with_clause: None,
                distinct: false,
                columns: vec![],
                from: Some(crate::ast::FromClause {
                    source: crate::ast::FromSource::Table(from_table.qualified_name()),
                    alias: None,
                }),
                joins: vec![],
                where_clause: None,
                group_by: None,
                compounds: vec![],
                order_by: vec![],
                limit: None,
                offset: None,
            }))
        } else {
            crate::ast::FromSource::Table(from_table.qualified_name())
        },
        alias: alias.clone(),
    };

    // Optionally generate JOINs after the FROM table
    let joins = if ctx.gen_bool_with_prob(update_config.join_in_from_probability) {
        // Push the FROM table into scope so generate_join_clauses can see it as [0]
        let from_scope = vec![(from_table.clone(), alias)];
        ctx.with_table_scope(from_scope, |ctx| {
            super::select::generate_join_clauses(generator, ctx)
        })?
    } else {
        vec![]
    };

    Ok(Some(UpdateFromResult {
        from_clause,
        from_table,
        joins,
    }))
}

/// Result of generating an UPDATE ... FROM clause.
struct UpdateFromResult {
    from_clause: crate::ast::FromClause,
    from_table: crate::schema::Table,
    joins: Vec<crate::ast::JoinClause>,
}

/// Generate the WHERE clause of an UPDATE ... FROM: an equality between a
/// target column, written after `target_qualifier`, and a FROM column of the
/// same type, and sometimes another condition.
fn generate_update_from_where_clause<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    target_table: &crate::schema::Table,
    target_qualifier: String,
    from_table: &crate::schema::Table,
    from_alias: Option<&str>,
    extra_where_probability: f64,
) -> Result<Option<Expr>, GenError> {
    let target_qualifier = Some(target_qualifier);
    let source_qualifier = Some(
        from_alias
            .map(str::to_string)
            .unwrap_or_else(|| from_table.name.clone()),
    );
    let comparable_pairs: Vec<_> = target_table
        .columns
        .iter()
        .filter(|target_col| !target_col.data_type.is_array())
        .flat_map(|target_col| {
            from_table
                .columns
                .iter()
                .filter(move |source_col| {
                    source_col.data_type == target_col.data_type && !source_col.data_type.is_array()
                })
                .map(move |source_col| (target_col, source_col))
        })
        .collect();

    let correlated = ctx
        .choose(&comparable_pairs)
        .map(|(target_col, source_col)| {
            let left = Expr::column_ref(ctx, target_qualifier.clone(), target_col.name.clone());
            let right = Expr::column_ref(ctx, source_qualifier.clone(), source_col.name.clone());
            Expr::binary_op(ctx, left, BinOp::Eq, right)
        });

    let extra = if ctx.gen_bool_with_prob(extra_where_probability) {
        Some(generate_condition(generator, ctx)?)
    } else {
        None
    };

    Ok(match (correlated, extra) {
        (Some(lhs), Some(rhs)) => Some(Expr::binary_op(ctx, lhs, BinOp::And, rhs)),
        (Some(expr), None) | (None, Some(expr)) => Some(expr),
        (None, None) => None,
    })
}

/// Generate a RETURNING clause for an UPDATE statement.
///
/// Produces 1-3 column references from the target table (scope position 0).
/// In PostgreSQL, a FROM table can have a column of the same name, so the
/// columns are qualified when other tables are in scope.
#[trace_gen(Origin::UpdateReturning)]
fn generate_update_returning<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
) -> Result<Vec<Expr>, GenError> {
    let columns = ctx.tables_in_scope()[0].table.columns.clone();
    let qualifier = (generator.policy().dialect == Dialect::Postgres && ctx.has_multiple_tables())
        .then(|| ctx.tables_in_scope()[0].qualifier.clone());

    if columns.is_empty() {
        return Err(GenError::schema_empty("returning columns"));
    }

    let num_cols = ctx.gen_range_inclusive(1, columns.len().min(3));
    let mut exprs = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let col = ctx.choose(&columns).unwrap();
        exprs.push(Expr::column_ref(ctx, qualifier.clone(), col.name.clone()));
    }
    Ok(exprs)
}

// ---- DELETE features ----

#[trace_gen(Origin::DeleteReturning)]
fn generate_delete_returning<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Vec<Expr>, GenError> {
    todo!("DELETE ... RETURNING generation")
}

// ---- CREATE TABLE features ----

/// Generate a CHECK constraint expression for a column, based on its data type.
/// Mirrors the approach from sql_gen_prop: simple, deterministic, type-appropriate constraints.
#[trace_gen(Origin::CheckConstraint)]
fn generate_check_constraint<C: Capabilities>(
    _generator: &SqlGen<C>,
    ctx: &mut Context,
    col_name: &str,
    data_type: DataType,
) -> Result<Option<Expr>, GenError> {
    match data_type {
        DataType::Integer => {
            let variant = ctx.gen_range(5);
            let expr = match variant {
                // col >= 0
                0 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, col, BinOp::Ge, rhs)
                }
                // col > 0
                1 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, col, BinOp::Gt, rhs)
                }
                // col BETWEEN 0 AND 1000
                2 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let low = Expr::literal(ctx, Literal::Integer(0));
                    let high = Expr::literal(ctx, Literal::Integer(1000));
                    Expr::between(ctx, col, low, high, false)
                }
                // col != 0
                3 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, col, BinOp::Ne, rhs)
                }
                // col >= N (random N in 1..100)
                _ => {
                    let n = ctx.gen_range_inclusive(1, 99) as i64;
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Integer(n));
                    Expr::binary_op(ctx, col, BinOp::Ge, rhs)
                }
            };
            Ok(Some(expr))
        }
        DataType::Real => {
            let variant = ctx.gen_range(3);
            let expr = match variant {
                // col >= 0.0
                0 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Real(0.0));
                    Expr::binary_op(ctx, col, BinOp::Ge, rhs)
                }
                // col > 0.0
                1 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Real(0.0));
                    Expr::binary_op(ctx, col, BinOp::Gt, rhs)
                }
                // col BETWEEN 0.0 AND 1000.0
                _ => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let low = Expr::literal(ctx, Literal::Real(0.0));
                    let high = Expr::literal(ctx, Literal::Real(1000.0));
                    Expr::between(ctx, col, low, high, false)
                }
            };
            Ok(Some(expr))
        }
        DataType::Text => {
            let variant = ctx.gen_range(3);
            let expr = match variant {
                // length(col) > 0
                0 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let len = Expr::function_call(ctx, "length".to_string(), vec![col]);
                    let rhs = Expr::literal(ctx, Literal::Integer(0));
                    Expr::binary_op(ctx, len, BinOp::Gt, rhs)
                }
                // length(col) <= 100
                1 => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let len = Expr::function_call(ctx, "length".to_string(), vec![col]);
                    let rhs = Expr::literal(ctx, Literal::Integer(100));
                    Expr::binary_op(ctx, len, BinOp::Le, rhs)
                }
                // col != ''
                _ => {
                    let col = Expr::column_ref(ctx, None, col_name.to_string());
                    let rhs = Expr::literal(ctx, Literal::Text(String::new()));
                    Expr::binary_op(ctx, col, BinOp::Ne, rhs)
                }
            };
            Ok(Some(expr))
        }
        // Blob, Null, Numeric, Any and array types don't have useful check constraints
        DataType::Blob
        | DataType::Null
        | DataType::Numeric
        | DataType::Any
        | DataType::Boolean
        | DataType::IntegerArray
        | DataType::RealArray
        | DataType::TextArray => Ok(None),
    }
}

#[trace_gen(Origin::Autoincrement)]
fn generate_autoincrement<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<(), GenError> {
    todo!("AUTOINCREMENT generation")
}

/// Generates an expression over the columns declared so far, without subqueries or window functions.
fn generate_gencol_expr<C: Capabilities>(
    generator: &SqlGen<C>,
    ctx: &mut Context,
    existing_cols: &[ColumnDefStmt],
) -> Result<Expr, GenError> {
    let scope_cols: Vec<ColumnDef> = existing_cols
        .iter()
        .filter(|c| {
            !matches!(
                c.data_type,
                DataType::Blob | DataType::IntegerArray | DataType::RealArray | DataType::TextArray
            )
        })
        .map(|c| ColumnDef::new(c.name.clone(), c.data_type))
        .collect();

    if scope_cols.is_empty() {
        return Err(GenError::exhausted("gencol", "no referenceable columns"));
    }

    let scope_table = Table::new("self".to_string(), scope_cols);

    let mut policy = generator.policy().clone();
    policy.expr_weights.subquery = 0;
    policy.expr_weights.in_subquery = 0;
    policy.expr_weights.window_function = 0;
    policy.expr_weights.column_ref = 40;
    policy.max_expr_depth = 3;
    let gencol_gen = SqlGen::<C>::new(generator.schema().clone(), policy);

    ctx.with_table_scope([(scope_table, None)], |ctx| {
        generate_expr(&gencol_gen, ctx, 0)
    })
}

#[trace_gen(Origin::GeneratedColumn)]
fn generate_generated_column<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<(), GenError> {
    todo!("generated column generation")
}

#[trace_gen(Origin::CreateTableAsSelect)]
fn generate_create_table_as_select<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Stmt, GenError> {
    todo!("CREATE TABLE ... AS SELECT generation")
}

// ---- Index features ----

#[trace_gen(Origin::PartialIndex)]
fn generate_partial_index<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Expr, GenError> {
    todo!("partial index WHERE generation")
}

#[trace_gen(Origin::ExpressionIndex)]
fn generate_expression_index<C: Capabilities>(
    _generator: &SqlGen<C>,
    _ctx: &mut Context,
) -> Result<Expr, GenError> {
    todo!("expression index generation")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::{Policy, StmtWeights};
    use crate::schema::{ColumnDef, SchemaBuilder, Table};
    use crate::{DmlOnly, Full, SelectOnly};

    fn test_generator() -> SqlGen<Full> {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();

        SqlGen::new(schema, Policy::default())
    }

    #[test]
    fn test_generate_statement() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_statement(&generator, &mut ctx);
        assert!(stmt.is_ok());
    }

    #[test]
    fn empty_schema_never_chooses_a_statement_that_needs_a_table() {
        let generator: SqlGen<Full> = SqlGen::new(SchemaBuilder::new().build(), Policy::default());

        for seed in 0..1000 {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_statement(&generator, &mut ctx);
            assert!(stmt.is_ok(), "generation failed for seed {seed}: {stmt:?}");
        }
    }

    #[test]
    fn test_generate_insert() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_insert(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("INSERT INTO"));
    }

    #[test]
    fn test_generate_update() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_update(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("UPDATE"));
    }

    #[test]
    fn test_generate_delete() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_delete(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("DELETE FROM"));
    }

    #[test]
    fn test_select_only_capability() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![ColumnDef::new("id", DataType::Integer)],
            ))
            .build();

        let generator: SqlGen<SelectOnly> = SqlGen::new(schema, Policy::default());
        let mut ctx = Context::new_with_seed(42);

        // Should only generate SELECT
        for _ in 0..10 {
            let stmt = generate_statement(&generator, &mut ctx).unwrap();
            assert!(matches!(stmt, Stmt::Select(_)));
        }
    }

    #[test]
    fn test_dml_only_capability() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();

        let generator: SqlGen<DmlOnly> = SqlGen::new(schema, Policy::default());
        let mut ctx = Context::new_with_seed(42);

        // Should only generate DML (SELECT, INSERT, UPDATE, DELETE)
        for _ in 0..20 {
            let stmt = generate_statement(&generator, &mut ctx).unwrap();
            assert!(matches!(
                stmt,
                Stmt::Select(_) | Stmt::Insert(_) | Stmt::Update(_) | Stmt::Delete(_)
            ));
        }
    }

    #[test]
    fn test_generate_create_trigger() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_create_trigger(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(
            sql.starts_with("CREATE TRIGGER") || sql.starts_with("CREATE TEMP TRIGGER"),
            "{sql}"
        );
        assert!(sql.contains("ON users"));
        assert!(sql.contains("BEGIN"));
        assert!(sql.contains("END"));
    }

    #[test]
    fn test_generate_drop_trigger() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_drop_trigger(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("DROP TRIGGER"));
    }

    #[test]
    fn postgres_drops_only_tables_that_no_other_table_references() {
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "parent",
                vec![ColumnDef::new("id", DataType::Integer).primary_key()],
            ))
            .table(
                Table::new(
                    "child",
                    vec![ColumnDef::new("parent_id", DataType::Integer)],
                )
                .with_foreign_key(ForeignKey {
                    columns: vec!["parent_id".to_string()],
                    parent_database: None,
                    parent_table: "parent".to_string(),
                    parent_columns: vec!["id".to_string()],
                    on_delete: FkAction::NoAction,
                    on_update: FkAction::NoAction,
                    deferred: false,
                }),
            )
            .build();
        let parent_drops = |dialect| {
            let generator: SqlGen<Full> =
                SqlGen::new(schema.clone(), Policy::default().with_dialect(dialect));

            (0..300)
                .filter(|&seed| {
                    let mut ctx = Context::new_with_seed(seed);
                    let stmt = generate_drop_table(&generator, &mut ctx).unwrap();
                    matches!(stmt, Stmt::DropTable(drop) if drop.table == "parent")
                })
                .count()
        };
        assert_eq!(parent_drops(Dialect::Postgres), 0);
        // SQLite drops a referenced table, so its drops pick any table.
        assert!(parent_drops(Dialect::Sqlite) > 0);
    }

    #[test]
    fn test_trigger_timing_variants() {
        let generator = test_generator();

        // Test multiple seeds to exercise different timing variants
        for seed in [42, 123, 456, 789, 1000] {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_create_trigger(&generator, &mut ctx).unwrap();

            let sql = stmt.to_string();
            // Should contain one of BEFORE, AFTER, or INSTEAD OF
            let has_timing =
                sql.contains("BEFORE ") || sql.contains("AFTER ") || sql.contains("INSTEAD OF ");
            assert!(has_timing, "Trigger should have timing: {sql}");
        }
    }

    #[test]
    fn test_trigger_event_variants() {
        let generator = test_generator();

        // Test multiple seeds to exercise different event variants
        for seed in [42, 123, 456, 789, 1000] {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_create_trigger(&generator, &mut ctx).unwrap();

            let sql = stmt.to_string();
            // Should contain one of INSERT, UPDATE, or DELETE
            let has_event = sql.contains(" INSERT ON")
                || sql.contains(" UPDATE ON")
                || sql.contains(" UPDATE OF ")
                || sql.contains(" DELETE ON");
            assert!(has_event, "Trigger should have event: {sql}");
        }
    }

    #[test]
    fn test_generate_alter_table() {
        let generator = test_generator();
        let mut ctx = Context::new_with_seed(42);

        let stmt = generate_alter_table(&generator, &mut ctx);
        assert!(stmt.is_ok());

        let sql = stmt.unwrap().to_string();
        assert!(sql.starts_with("ALTER TABLE"));
    }

    #[test]
    fn test_alter_table_action_variants() {
        let generator = test_generator();

        // Test multiple seeds to exercise different action variants
        for seed in [42, 123, 456, 789, 1000, 2000, 3000, 4000] {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_alter_table(&generator, &mut ctx).unwrap();

            let sql = stmt.to_string();
            // Should contain one of RENAME TO, ADD COLUMN, DROP COLUMN, or RENAME COLUMN
            let has_action = sql.contains("RENAME TO ")
                || sql.contains("ADD COLUMN ")
                || sql.contains("DROP COLUMN ")
                || sql.contains("RENAME COLUMN ");
            assert!(has_action, "ALTER TABLE should have action: {sql}");
        }
    }

    #[test]
    fn test_insert_with_cte() {
        let policy = Policy::default().with_insert_config(crate::policy::InsertConfig {
            cte_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_insert(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("WITH") && sql.contains("INSERT") {
                    found_cte = true;
                    break;
                }
            }
        }
        assert!(found_cte, "Should generate INSERT with CTE");
    }

    #[test]
    fn test_update_with_cte() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            cte_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("WITH") && sql.contains("UPDATE") {
                    found_cte = true;
                    break;
                }
            }
        }
        assert!(found_cte, "Should generate UPDATE with CTE");
    }

    #[test]
    fn test_update_with_from() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_from = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("UPDATE") && sql.contains(" FROM ") {
                    found_from = true;
                    break;
                }
            }
        }
        assert!(found_from, "Should generate UPDATE with FROM");
    }

    #[test]
    fn test_update_with_from_one_table_can_self_join() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            self_join_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_self_join = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            let stmt = generate_update(&generator, &mut ctx)
                .expect("single-table schemas should still generate UPDATE");
            if let Stmt::Update(update) = stmt {
                if update.from.is_some() {
                    // Self-join: FROM same table with alias
                    assert!(
                        update.from.as_ref().unwrap().alias.is_some(),
                        "Self-join FROM must have an alias"
                    );
                    found_self_join = true;
                }
            }
        }
        assert!(
            found_self_join,
            "Should generate UPDATE FROM with self-join on single-table schema"
        );
    }

    #[test]
    fn test_update_with_from_can_alias_source_table() {
        let policy = Policy::default()
            .with_update_config(crate::policy::UpdateConfig {
                from_probability: 1.0,
                ..Default::default()
            })
            .with_select_config(crate::policy::SelectConfig {
                table_alias_probability: 1.0,
                ..Default::default()
            });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_alias = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.contains(" FROM ") && sql.contains(" AS t") {
                    found_alias = true;
                    break;
                }
            }
        }
        assert!(
            found_alias,
            "Should generate UPDATE FROM with a source alias"
        );
    }

    #[test]
    fn test_update_with_from_generates_correlated_where_clause() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            where_probability: 0.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_correlated_where = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(Stmt::Update(update)) = generate_update(&generator, &mut ctx) {
                if update.from.is_some()
                    && update.where_clause.as_ref().is_some_and(|expr| {
                        let rendered = expr.to_string();
                        rendered.contains("users.") && rendered.contains("posts.")
                    })
                {
                    found_correlated_where = true;
                    break;
                }
            }
        }
        assert!(
            found_correlated_where,
            "Should generate UPDATE FROM with a correlated WHERE clause"
        );
    }

    #[test]
    fn test_update_with_from_can_use_subquery_source() {
        let policy = Policy::default().with_update_config(crate::policy::UpdateConfig {
            from_probability: 1.0,
            subquery_from_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                ],
            ))
            .table(Table::new(
                "posts",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("user_id", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_subquery_source = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_update(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.contains(" FROM (SELECT ") {
                    found_subquery_source = true;
                    break;
                }
            }
        }
        assert!(
            found_subquery_source,
            "Should generate UPDATE FROM with a subquery source when configured"
        );
    }

    #[test]
    fn test_delete_with_cte() {
        let policy = Policy::default().with_delete_config(crate::policy::DeleteConfig {
            cte_probability: 1.0,
            ..Default::default()
        });
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "users",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("name", DataType::Text),
                    ColumnDef::new("age", DataType::Integer),
                ],
            ))
            .build();
        let generator: SqlGen<Full> = SqlGen::new(schema, policy);

        let mut found_cte = false;
        for seed in 0..50 {
            let mut ctx = Context::new_with_seed(seed);
            if let Ok(stmt) = generate_delete(&generator, &mut ctx) {
                let sql = stmt.to_string();
                if sql.starts_with("WITH") && sql.contains("DELETE") {
                    found_cte = true;
                    break;
                }
            }
        }
        assert!(found_cte, "Should generate DELETE with CTE");
    }

    /// Check the generated transaction statements against SQLite's rules,
    /// tracked here independently of `TransactionState`.
    #[test]
    fn transaction_statements_are_well_formed() {
        let weights = StmtWeights {
            select: 2,
            begin: 3,
            commit: 2,
            rollback: 3,
            savepoint: 4,
            release: 3,
            ..StmtWeights::select_only()
        };
        let generator = SqlGen::<Full>::new(
            test_generator().schema().clone(),
            Policy::default().with_stmt_weights(weights),
        );
        let mut ctx = Context::new_with_seed(7);
        let mut open = false;
        let mut opened_by_savepoint = false;
        let mut savepoints: Vec<String> = Vec::new();
        let mut rollbacks_to = 0;
        for _ in 0..2000 {
            let stmt = generate_statement(&generator, &mut ctx).unwrap();
            match &stmt {
                Stmt::Begin => {
                    assert!(!open, "BEGIN inside a transaction");
                    open = true;
                }
                Stmt::Commit | Stmt::Rollback(None) => {
                    assert!(open, "{stmt} without a transaction");
                    open = false;
                    opened_by_savepoint = false;
                    savepoints.clear();
                }
                Stmt::Rollback(Some(name)) => {
                    let position = savepoints.iter().rposition(|s| s == name);
                    assert!(position.is_some(), "{stmt} of an unknown savepoint");
                    savepoints.truncate(position.unwrap() + 1);
                    rollbacks_to += 1;
                }
                Stmt::Savepoint(name) => {
                    if !open {
                        open = true;
                        opened_by_savepoint = true;
                    }
                    savepoints.push(name.clone());
                }
                Stmt::Release(name) => {
                    let position = savepoints.iter().rposition(|s| s == name);
                    assert!(position.is_some(), "{stmt} of an unknown savepoint");
                    savepoints.truncate(position.unwrap());
                    if savepoints.is_empty() && opened_by_savepoint {
                        open = false;
                        opened_by_savepoint = false;
                    }
                }
                _ => {}
            }
        }
        assert!(rollbacks_to > 0, "no ROLLBACK TO was generated");
    }
}
