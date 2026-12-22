use crate::dialect::Refusal;
use crate::dialect::UpdateClause;
use crate::sync::Arc;
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::borrow::Cow;

use crate::alloc::TursoIteratorExt;
use crate::ast::{self, Expr, TriggerTime};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{BTreeTable, ColDef, Column, Type, EXPR_INDEX_SENTINEL, ROWID_SENTINEL};
use crate::security::policy::Command;
use crate::translate::before_statement::{RowChanges, TablesBeforeStatement};
use crate::translate::emitter::Resolver;
use crate::translate::expr::{
    bind_names_and_subqueries, for_each_outer_read, BindScope, QueryBindContext,
};
use crate::translate::expression_index::expression_index_column_usage;
use crate::translate::plan::{ColumnMask, Operation, SubqueryState};
use crate::translate::trigger_exec::UpdatedColumns;
use crate::translate::{roles, row_security};
use crate::{
    bail_error, bail_parse_error,
    schema::{Schema, Table},
    vdbe::builder::{ProgramBuilder, ProgramBuilderOpts},
    CaptureDataChangesExt, Connection,
};
use turso_macros::turso_assert;

use super::emitter::emit_program;
use super::emitter::update::update_firing_statement;
use super::expand::{parse_from, CteScope};
use super::insert::column_default_expr;
use super::optimizer::optimize_plan;
use super::optimizer::write_set_plan;
use super::plan::{
    Aggregate, ColumnUsedMask, DmlSafety, JoinInfo, JoinType, JoinedTable, NameSource,
    NonFromClauseSubquery, Plan, ResultSetColumn, SubqueryOrigin, TableReferences, UpdatePlan,
    UpdateSetClause, WhereTerm, WriteSetPlan,
};
use super::planner::{append_vtab_predicates_to_where_clause, bind_join_conditions, parse_where};
use super::select::first_aggregate_without_over_clause;
use super::subquery::{
    assign_select_subquery_eval_phases, bind_returning, expr_reads_subquery,
    mark_shared_cte_materialization_requirements, plan_clause_subqueries,
    plan_from_clause_subqueries, BoundReturning,
};
/*
* Update is simple. By default we scan the table, and for each row, we check the WHERE
* clause. If it evaluates to true, we build the new record with the updated value and insert.
*
* EXAMPLE:
*
sqlite> explain update t set a = 100 where b = 5;
addr  opcode         p1    p2    p3    p4             p5  comment
----  -------------  ----  ----  ----  -------------  --  -------------
0     Init           0     16    0                    0   Start at 16
1     Null           0     1     2                    0   r[1..2]=NULL
2     Noop           1     0     1                    0
3     OpenWrite      0     2     0     3              0   root=2 iDb=0; t
4     Rewind         0     15    0                    0
5       Column         0     1     6                    0   r[6]= cursor 0 column 1
6       Ne             7     14    6     BINARY-8       81  if r[6]!=r[7] goto 14
7       Rowid          0     2     0                    0   r[2]= rowid of 0
8       IsNull         2     15    0                    0   if r[2]==NULL goto 15
9       Integer        100   3     0                    0   r[3]=100
10      Column         0     1     4                    0   r[4]= cursor 0 column 1
11      Column         0     2     5                    0   r[5]= cursor 0 column 2
12      MakeRecord     3     3     1                    0   r[1]=mkrec(r[3..5])
13      Insert         0     1     2     t              7   intkey=r[2] data=r[1]
14    Next           0     5     0                    1
15    Halt           0     0     0                    0
16    Transaction    0     1     1     0              1   usesStmtJournal=0
17    Integer        5     7     0                    0   r[7]=5
18    Goto           0     1     0                    0
*/
/// Plans and optimizes an UPDATE, up to its emission with
/// [crate::translate::emitter::emit_program].
pub(super) fn plan_update(
    bound: BoundUpdate,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> crate::Result<Plan> {
    let before_trigger_columns = before_trigger_columns(&bound, resolver, program)?;
    let plan = prepare_and_optimize_update_plan(
        program,
        resolver,
        bound,
        connection,
        None,
        before_trigger_columns,
    )?;
    let Plan::Update(ref update_plan) = plan else {
        unreachable!("prepare_and_optimize_update_plan must return Plan::Update");
    };
    super::stmt_journal::set_update_stmt_journal_flags(program, update_plan, resolver, connection)?;

    let opts = ProgramBuilderOpts::new(1, 20, 4);
    program.extend(&opts);
    // Each index to update adds about fifteen instructions: the delete of
    // its old key and the insert of its new key. Make room for them at once,
    // so that the instructions are not copied at each doubling of the Vec.
    program.reserve_insns(15 * update_plan.indexes_to_update.len());
    Ok(plan)
}

/// Normalize a bound UPDATE RHS into the per-column expressions consumed by SET.
///
/// Example:
/// UPDATE t SET (a, b) = (SELECT x, y FROM s)
/// After binding, the right-hand side (SELECT x, y FROM s) becomes a
/// SubqueryResult with 2 columns, and this is split into 2 1-column SubqueryResult expressions
/// i.e. one per each SET assignment.
///
/// Each value keeps the box of its parsed expression, so that a value is not
/// moved out of its box and boxed again. Most SET items assign one column, so
/// the list keeps one value inline.
pub(super) fn split_update_set_values(
    mut expr: Box<Expr>,
    target_count: usize,
    dialect: &dyn crate::dialect::Dialect,
) -> crate::Result<SmallVec<[Box<Expr>; 1]>> {
    while let Expr::Parenthesized(exprs) = expr.as_mut() {
        if exprs.len() != 1 {
            break;
        }
        expr = exprs.pop().expect("single parenthesized expr");
    }
    let subquery_columns = expr
        .row_subquery_columns()
        .map(|columns| columns.map(Box::new).collect());
    let values = match subquery_columns {
        Some(columns) => columns,
        None => match *expr {
            Expr::Parenthesized(vals) => SmallVec::from_vec(vals),
            Expr::Subquery(_) => {
                return Err(crate::LimboError::InternalError(
                    "UPDATE set clause subquery should be bound before normalization".to_string(),
                ))
            }
            _ => smallvec::smallvec![expr],
        },
    };
    if values.len() != target_count {
        return Err(dialect.refusal_error(Refusal::SetValueCount {
            columns: target_count,
            values: values.len(),
        }));
    }
    Ok(values)
}

pub(super) fn translate_update_for_schema_change(
    body: ast::Update,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
    ddl_query: &str,
) -> crate::Result<()> {
    let bound = bind_update(
        &mut program.binding(),
        resolver,
        body,
        connection,
        true,
        &BindScope::default(),
    )?;
    let before_trigger_columns = before_trigger_columns(&bound, resolver, program)?;
    let plan = prepare_and_optimize_update_plan(
        program,
        resolver,
        bound,
        connection,
        Some(ddl_query),
        before_trigger_columns,
    )?;
    let opts = ProgramBuilderOpts::new(1, 20, 4);
    program.extend(&opts);
    emit_program(connection, resolver, program, plan)?;
    Ok(())
}

/// The columns that the BEFORE triggers of the UPDATE `bound` can assign.
/// The UPDATE compiles the bodies of these triggers here, before it plans
/// the statement: the compilation of nested triggers recurses through this
/// function (see [crate::translate::translate_inner]), and the frames of
/// the planner are large. A body that does not compile assigns no column,
/// and the UPDATE gives its error where it calls the body.
#[inline(never)]
fn before_trigger_columns(
    bound: &BoundUpdate,
    resolver: &Resolver,
    program: &ProgramBuilder,
) -> crate::Result<ColumnMask> {
    let target = &bound.read_scope_tables.joined_tables()[0];
    let Some(btree) = target.table.btree() else {
        return Ok(ColumnMask::default());
    };
    // The emitter makes the firing statement with the same function, so it
    // finds the bodies that this compiles.
    let firing = update_firing_statement(
        program,
        &btree,
        target.namespace,
        UpdatedColumns::SetClauses(&bound.set_clauses),
        bound.or_conflict,
    );
    let before_triggers = resolver.triggers().of(&firing, TriggerTime::Before)?;
    Ok(before_triggers.assigned_new_columns().clone())
}

fn prepare_and_optimize_update_plan(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    bound: BoundUpdate,
    connection: &Arc<Connection>,
    ddl_query_for_cdc_update: Option<&str>,
    columns_modified_by_triggers: ColumnMask,
) -> crate::Result<Plan> {
    let mut update_plan = prepare_update_plan(
        program,
        resolver,
        bound,
        connection,
        ddl_query_for_cdc_update.is_some(),
        columns_modified_by_triggers,
    )?;
    if let Some(ddl_query_for_cdc_update) = ddl_query_for_cdc_update {
        if program.capture_data_changes_info().has_updates() {
            update_plan.cdc_update_alter_statement = Some(ddl_query_for_cdc_update.to_string());
        }
    }
    let mut plan = Plan::Update(Box::new(update_plan));
    optimize_plan(program, &mut plan, resolver, connection)?;
    Ok(plan)
}

fn validate_update(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table_name: &str,
    is_internal_schema_change: bool,
    conn: &Arc<Connection>,
) -> crate::Result<()> {
    // Check if this is a system table that should be protected from direct writes
    if !is_internal_schema_change
        && !conn.is_nested_stmt()
        && !conn.is_mvcc_bootstrap_connection()
        && !crate::schema::allow_user_dml(table_name)
    {
        crate::bail_parse_error!("table {} may not be modified", table_name);
    }
    if !is_internal_schema_change && resolver.table_overlay(namespace, table_name).is_some() {
        crate::bail_parse_error!("table {} may not be modified", table_name);
    }
    // Check if this is a materialized view. Must look up the schema of the
    // table's own database: a table in an attached database can share a name
    // with a materialized view in a different database.
    if resolver.with_schema(namespace.database_id, |s| {
        s.is_materialized_view(namespace.id, table_name)
    }) {
        bail_parse_error!("cannot modify materialized view {}", table_name);
    }

    // Check if this table has any incompatible dependent views
    resolver.with_schema(namespace.database_id, |schema| schema.with_incompatible_dependent_views(namespace.id, table_name, |views| {
    if !views.is_empty() {
        use crate::incremental::view::DBSP_CIRCUIT_VERSION;
        crate::bail_parse_error!(
            "Cannot UPDATE table '{table_name}' because it has incompatible dependent materialized view(s): {}. \n\
             These views were created with a different DBSP version than the current version ({DBSP_CIRCUIT_VERSION}). \n\
             Please DROP and recreate the view(s) before modifying this table.",
            views.iter().map(|view| view.as_str()).collect::<Vec<_>>().join(", "),
        );
    }
    Ok(())
    }))
}

pub(super) fn bind_update(
    binder: &mut super::bind::BindContext<'_>,
    resolver: &Resolver,
    mut body: ast::Update,
    connection: &Arc<Connection>,
    is_internal_schema_change: bool,
    root: &BindScope,
) -> crate::Result<BoundUpdate> {
    let cte_scope = body
        .with
        .take()
        .map(|with| CteScope::new(with, None, &[], resolver, binder))
        .transpose()?;
    let scope = BindScope {
        ctes: cte_scope.as_ref(),
        ..*root
    };
    let namespace = resolver.resolve_queried_table(&body.tbl_name)?;
    let database_id = namespace.database_id;
    let target_name = &body.tbl_name.name;
    let table = match resolver.with_schema(database_id, |s| {
        s.get_table(namespace.id, target_name.as_str())
    }) {
        Some(table) => table,
        None => {
            return Err(resolver.catalog.dialect.refusal_error(
                crate::dialect::Refusal::MissingRelation {
                    name: &crate::util::table_name_for_error(&body.tbl_name),
                },
            ))
        }
    };
    if binder.in_trigger && table.virtual_table().is_some() {
        bail_parse_error!(
            "unsafe use of virtual table \"{}\"",
            body.tbl_name.name.as_str()
        );
    }
    // SQLite runs RETURNING on a virtual table as a BEFORE trigger, which it
    // allows only for INSERT (sqlite3TriggersExist).
    if table.virtual_table().is_some() && !body.returning.is_empty() {
        bail_parse_error!("UPDATE RETURNING is not available on virtual tables");
    }
    if table.btree().is_some_and(|bt| !bt.has_rowid) {
        bail_parse_error!("UPDATE of WITHOUT ROWID tables is not supported");
    }
    validate_update(
        resolver,
        namespace,
        target_name.as_str(),
        is_internal_schema_change,
        connection,
    )?;

    // Extract OR conflict clause and INDEXED BY before borrowing body mutably
    let indexed = body.indexed.take();

    let target_table = JoinedTable {
        table: table.as_ref().clone(),
        identifier: body.tbl_name.identifier(),
        has_alias: body.tbl_name.alias.is_some(),
        internal_id: binder.table_reference_counter.next(),
        op: Operation::default_scan_for(&table),
        unmatched_right_rows_plan: None,
        join_info: None,
        col_used_mask: ColumnUsedMask::default(),
        column_use_counts: Vec::new(),
        expression_index_usages: Vec::new(),
        namespace,
        indexed,
        plan_estimate: None,
        row_filter: None,
        permissions: None,
    };
    let mut bound = bind_update_clauses(
        binder,
        resolver,
        &mut body,
        &scope,
        connection,
        target_table,
    )?;
    if !is_internal_schema_change {
        let target = bound.read_scope_tables.joined_tables()[0].internal_id;
        let mut reads = roles::columns_read_of(
            &resolver.typing,
            target,
            bound.where_clause[bound.where_terms_from_on..]
                .iter()
                .map(|term| &term.expr),
            &bound.where_queries,
        )?;
        reads.add(&roles::columns_read_of(
            &resolver.typing,
            target,
            bound.set_clauses.iter().map(|set| set.expr.as_ref()),
            &bound.set_queries,
        )?)?;
        if let Some((_, returning)) = &bound.returning {
            reads.add(&roles::columns_read_of(
                &resolver.typing,
                target,
                returning.columns.iter().map(|column| &column.expr),
                &returning.subqueries,
            )?)?;
        }
        roles::bind_stored_expressions_as_caller(resolver, namespace, &table)?;
        roles::require_write_privileges(
            resolver,
            namespace,
            &table.legacy_name_ref(),
            table.columns(),
            ast::Privilege::Update,
            || {
                bound
                    .set_clauses
                    .iter()
                    .map(|set| set.column_index)
                    .collect()
            },
            &reads,
        );
        bound.row_checks =
            apply_update_policies(&mut bound.read_scope_tables, reads.any(), resolver)?;
    }
    Ok(bound)
}

/// `columns_modified_by_triggers` are the columns that the BEFORE triggers
/// of the statement can assign (see [before_trigger_columns]).
fn prepare_update_plan(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    bound: BoundUpdate,
    connection: &Arc<Connection>,
    is_internal_schema_change: bool,
    columns_modified_by_triggers: ColumnMask,
) -> crate::Result<UpdatePlan> {
    let BoundUpdate {
        or_conflict,
        row_checks,
        mut read_scope_tables,
        set_clauses: mut assignments,
        mut where_clause,
        where_terms_from_on,
        on_queries,
        mut set_queries,
        where_queries,
        set_aggregates,
        mut returning,
    } = bound;
    let target = &read_scope_tables.joined_tables()[0];
    let namespace = target.namespace;
    let table = target.table.clone();
    let table_name = table.legacy_name_ref();
    program.begin_write_on_database(namespace.database_id, resolver)?;
    let is_update_from = read_scope_tables.joined_tables().len() > 1;
    let mut before_statement = if set_queries.is_empty()
        && returning
            .as_ref()
            .is_none_or(|(_, returning)| returning.subqueries.is_empty())
    {
        None
    } else {
        let changes = RowChanges {
            updates: assignments
                .iter()
                .map(|set| set.column_index)
                .try_collect()?,
            ..RowChanges::default()
        };
        TablesBeforeStatement::of_statement(target, changes, resolver, connection)?
    };
    // A SELECT computes the SET values before the first write.
    let mut selects_set_values = is_update_from;
    // FIXME(pg-ri-triggers): UPDATE ... FROM computes all values first, because the row
    // that it writes cannot read the FROM tables. So `SET up = up` undoes a CASCADE that
    // an earlier row of the statement made.
    let mut set_at_the_write = ColumnMask::default();
    let mut queries_at_the_write = vec![];
    if let Some(before_statement) = &before_statement {
        if !is_update_from && before_statement.is_read_by(&set_queries) {
            before_statement.refuse_old_keys(
                assignments
                    .iter()
                    .map(|set| (set.column_index, set.expr.as_ref())),
                &set_queries,
            )?;
            set_at_the_write = before_statement.columns_set_at_the_write().clone();
            let is_read_by = |query: &NonFromClauseSubquery, at_the_write: bool| {
                assignments.iter().any(|set| {
                    set_at_the_write.get(set.column_index) == at_the_write
                        && expr_reads_subquery(&set.expr, &[query.internal_id])
                })
            };
            queries_at_the_write = set_queries
                .extract_if(.., |query| is_read_by(query, true))
                .collect();
            turso_assert!(
                !queries_at_the_write.iter().any(|query| is_read_by(query, false)),
                "two columns read one subquery only in SET (a, b) = (SELECT ..), which the typer refuses"
            );
            selects_set_values = before_statement.is_read_by(&set_queries);
        }
    }
    if selects_set_values {
        for query in &mut set_queries {
            query.origin = SubqueryOrigin::SelectList;
        }
    }
    if let (Some(before_statement), Some((_, returning))) = (&mut before_statement, &mut returning)
    {
        before_statement.read_copies(&mut returning.subqueries, program, resolver)?;
    }
    let mut non_from_clause_subqueries = vec![];
    let mut select_subqueries = vec![];
    if is_update_from {
        // The ON terms were bound without the target. Plan them in that same scope.
        let target = read_scope_tables.joined_tables_mut().remove(0);
        plan_from_clause_subqueries(program, &mut read_scope_tables, resolver)?;
        plan_clause_subqueries(
            program,
            &mut select_subqueries,
            &mut read_scope_tables,
            where_clause[..where_terms_from_on]
                .iter_mut()
                .map(|term| &mut term.expr),
            on_queries,
            resolver,
        )?;
        read_scope_tables.joined_tables_mut().insert(0, target);
    }
    plan_clause_subqueries(
        program,
        if selects_set_values {
            &mut select_subqueries
        } else {
            &mut non_from_clause_subqueries
        },
        &mut read_scope_tables,
        assignments
            .iter_mut()
            .filter(|set| !set_at_the_write.get(set.column_index))
            .map(|set| set.expr.as_mut()),
        set_queries,
        resolver,
    )?;
    if !queries_at_the_write.is_empty() {
        plan_clause_subqueries(
            program,
            &mut non_from_clause_subqueries,
            &mut read_scope_tables,
            assignments
                .iter_mut()
                .filter(|set| set_at_the_write.get(set.column_index))
                .map(|set| set.expr.as_mut()),
            queries_at_the_write,
            resolver,
        )?;
    }

    // Plan every written value before a later assignment can replace it.
    let mut set_clauses: Vec<UpdateSetClause> = Vec::with_capacity(assignments.len());
    for set in assignments {
        match set_clauses
            .iter_mut()
            .find(|other| other.column_index == set.column_index)
        {
            Some(existing) => {
                existing.column_names.extend(set.column_names);
                compose_update_set_clause(existing, set.expr);
            }
            None => set_clauses.push(set),
        }
    }

    let result_columns = if let Some((mut tables, mut returning)) = returning {
        returning.plan(program, &mut tables, resolver)?;
        non_from_clause_subqueries.extend(returning.subqueries);
        returning.columns
    } else {
        vec![]
    };

    let columns = table.columns();
    plan_clause_subqueries(
        program,
        if selects_set_values {
            &mut select_subqueries
        } else {
            &mut non_from_clause_subqueries
        },
        &mut read_scope_tables,
        where_clause[where_terms_from_on..]
            .iter_mut()
            .map(|term| &mut term.expr),
        where_queries,
        resolver,
    )?;

    row_security::plan_filters(program, &mut read_scope_tables, &mut where_clause, resolver)?;
    let indexes_to_update = collect_indexes_to_update(
        &table,
        &table_name,
        namespace,
        columns,
        &set_clauses,
        &columns_modified_by_triggers,
        &mut read_scope_tables,
        resolver,
    )?;

    // The subqueries of the whole statement are in one list until the SELECT
    // of UPDATE ... FROM takes its own.
    let update_subqueries_start = select_subqueries.len();
    select_subqueries.append(&mut non_from_clause_subqueries);
    if !is_internal_schema_change {
        roles::hide_constraint_values_from_role_without_select(
            program,
            resolver,
            connection,
            namespace,
            &table_name,
        );
    }
    mark_shared_cte_materialization_requirements(&mut read_scope_tables, &mut select_subqueries);
    non_from_clause_subqueries = select_subqueries.split_off(update_subqueries_start);

    // read_scope_tables was only used for visibility in SET clause expressions, so reconstruct
    // target_table and from_tables here.
    let target_table = read_scope_tables.joined_tables_mut().remove(0);
    let from_tables = read_scope_tables;

    let write_set_plan = if selects_set_values {
        Some(build_set_values_select(
            program,
            resolver,
            &target_table,
            &from_tables,
            set_clauses
                .iter_mut()
                .filter(|set| !set_at_the_write.get(set.column_index))
                .collect(),
            std::mem::take(&mut where_clause),
            set_aggregates,
            select_subqueries,
        )?)
    } else {
        turso_assert!(
            set_aggregates.is_empty() && select_subqueries.is_empty(),
            "this UPDATE has no SELECT to compute aggregates or run subqueries"
        );
        None
    };

    Ok(UpdatePlan {
        target_table,
        from_tables,
        or_conflict,
        set_clauses,
        where_clause,
        returning: (!result_columns.is_empty()).then_some(result_columns),
        contains_constant_false_condition: false,
        indexes_to_update,
        columns_modified_by_triggers,
        write_set_plan,
        cdc_update_alter_statement: None,
        non_from_clause_subqueries,
        safety: DmlSafety::default(),
        row_checks,
        before_statement,
    })
}

/// The scopes of UPDATE clauses differ. Keep their subqueries separate until
/// the compiler assigns a destination to each result.
pub(super) struct BoundUpdate {
    or_conflict: Option<ast::ResolveType>,
    row_checks: Vec<row_security::RowCheck>,
    read_scope_tables: TableReferences,
    where_clause: Vec<WhereTerm>,
    where_terms_from_on: usize,
    on_queries: Vec<NonFromClauseSubquery>,
    set_clauses: Vec<UpdateSetClause>,
    set_queries: Vec<NonFromClauseSubquery>,
    where_queries: Vec<NonFromClauseSubquery>,
    set_aggregates: Vec<Aggregate>,
    pub(super) returning: Option<(TableReferences, BoundReturning)>,
}

fn bind_update_clauses(
    binder: &mut super::bind::BindContext<'_>,
    resolver: &Resolver,
    body: &mut ast::Update,
    scope: &BindScope,
    connection: &Arc<Connection>,
    target_table: JoinedTable,
) -> crate::Result<BoundUpdate> {
    let namespace = target_table.namespace;
    let mut from_tables = TableReferences::new_empty();
    let mut where_clause = vec![];
    let mut vtab_predicates = vec![];
    parse_from(
        body.from.take(),
        resolver,
        binder,
        scope,
        &mut where_clause,
        &mut vtab_predicates,
        &mut from_tables,
        connection,
    )?;
    let query = QueryBindContext::default();
    let where_scope = BindScope {
        clause: SubqueryOrigin::DmlWhere,
        query: Some(&query),
        ..*scope
    };
    bind_join_conditions(
        &mut where_clause,
        &mut from_tables,
        &[],
        &where_scope,
        resolver,
        binder,
        connection,
    )?;
    row_security::filter_rows(&[Command::Select], &mut from_tables, resolver)?;
    // SQLite rejects UPDATE FROM when a NATURAL JOIN (or explicit USING) introduces
    // a column name that already appears in another FROM-side table without being
    // deduplicated. This proactive check mirrors what SQLite does even when no
    // unqualified column reference appears in the query.
    if !from_tables.joined_tables().is_empty() {
        check_update_from_column_ambiguity(from_tables.joined_tables(), connection.as_ref())?;
    }

    // Reject fairly specific cases like UPDATE t SET x=5 FROM t. Only
    // UPDATE ... FROM has FROM tables, so the names are made only for it.
    let illegal_target_reference = !from_tables.joined_tables().is_empty() && {
        let rules = resolver.schema().ident_rules();
        let target_table_name = body.tbl_name.name.as_str();
        let target_identifier = body
            .tbl_name
            .alias
            .as_ref()
            .map_or(target_table_name, |alias| alias.as_str());
        from_tables.joined_tables().iter().any(|joined| {
            joined.namespace == namespace
                && crate::schema::ident::same(rules, joined.identifier.as_str(), target_identifier)
                && crate::schema::ident::same(rules, joined.table.name(), target_table_name)
        })
    };
    if illegal_target_reference {
        bail_parse_error!(
            "target object/alias may not appear in FROM clause: {}",
            body.tbl_name
                .alias
                .as_ref()
                .map_or(body.tbl_name.name.as_str(), |alias| alias.as_str())
        );
    }

    let on_queries = query.subqueries.take();
    let is_update_from = !from_tables.joined_tables().is_empty();
    let mut read_scope_tables = TableReferences::new(vec![target_table], vec![]);
    read_scope_tables.extend(from_tables);

    // SQLite binds the SET values of UPDATE ... FROM as the result columns of
    // a SELECT over the target and the FROM tables (update.c,
    // updateFromSelect). The write-set SELECT is that SELECT, so its
    // subqueries are planned as result-column subqueries. That SELECT also
    // computes the aggregates of SET, so an aggregate there makes it an
    // aggregate query with one row. A plain UPDATE binds SET with no
    // aggregate context (NC_UUpsert only), so an aggregate that it must
    // compute is a misuse.
    let (set_origin, set_computes_aggregates) = if is_update_from {
        let dialect = &resolver.catalog.dialect;
        (
            SubqueryOrigin::SelectList,
            dialect.facts().writes.update_from_set_computes_aggregates,
        )
    } else {
        (SubqueryOrigin::DmlSet, false)
    };
    let mut set_aggregates = Vec::new();
    let mut set_queries = Vec::new();
    let mut set_clauses = None;
    let mut returning = None;
    let mut where_terms_from_on = where_clause.len();
    let mut where_queries = Vec::new();
    for clause in resolver.facts().writes.update_clause_order {
        match clause {
            UpdateClause::Set => {
                let set_scope = BindScope {
                    allows_aggregates: set_computes_aggregates,
                    computes_aggregates: set_computes_aggregates,
                    completion: crate::translate::expr::FinishMode::ByCaller,
                    ..where_scope.in_clause(set_origin)
                };
                let mut row_subqueries = Vec::new();
                for set in &mut body.sets {
                    bind_set_expr(&mut set.expr, &mut |expr| {
                        bind_names_and_subqueries(
                            expr,
                            Some(&mut read_scope_tables),
                            &set_scope,
                            resolver,
                            binder,
                            connection,
                        )
                    })?;
                    row_subqueries.extend(set_row_subquery(set));
                    resolver.typing.assign_set_values(
                        set,
                        &read_scope_tables,
                        &*resolver.catalog.dialect,
                    )?;
                }
                // UPDATE ... FROM computes all values before it writes the first row.
                if !is_update_from {
                    let subqueries = query.subqueries.borrow();
                    let target = &read_scope_tables.joined_tables()[0];
                    resolver
                        .catalog
                        .dialect
                        .checks()
                        .check_set_row_subquery(&|| {
                            set_row_subqueries_read_changed_rows(
                                subqueries
                                    .iter()
                                    .filter(|s| row_subqueries.contains(&s.internal_id)),
                                target,
                                &body.sets,
                                true,
                                resolver,
                            )
                        })?;
                }
                set_aggregates = query.aggregates.take();
                set_queries = query.subqueries.take();
                let target = &read_scope_tables.joined_tables()[0].table;
                // Nothing reads the SET items after this, so move them into the SET clauses.
                set_clauses = Some(collect_update_set_clauses(
                    std::mem::take(&mut body.sets),
                    target,
                    &target.legacy_name_ref(),
                    resolver,
                )?);
            }
            UpdateClause::Returning => {
                if body.returning.is_empty() {
                    continue;
                }
                let mut returning_target = read_scope_tables.joined_tables()[0].clone();
                // SQLite resolves RETURNING of an aliased target by the table name, so
                // `RETURNING t.col` works and `RETURNING alias.col` fails. PostgreSQL uses
                // the alias.
                if resolver.facts().names.returning_uses_table_name {
                    returning_target.identifier = returning_target.table.name().into();
                    returning_target.has_alias = false;
                }
                let mut returning_table_references = TableReferences::new(
                    vec![returning_target],
                    read_scope_tables.outer_query_refs().to_vec(),
                );
                // Binding can leave the list half bound, so the check below binds a copy
                // as written.
                let written = is_update_from.then(|| body.returning.clone());
                let bound = bind_returning(
                    binder,
                    &mut returning_table_references,
                    &mut body.returning,
                    scope,
                    resolver,
                    connection,
                );
                if let Some(mut written) = written {
                    resolver
                        .catalog
                        .dialect
                        .checks()
                        .check_update_from_returning(bound.is_ok(), &mut || {
                            let mut tables = TableReferences::new(
                                read_scope_tables.joined_tables().to_vec(),
                                read_scope_tables.outer_query_refs().to_vec(),
                            );
                            bind_returning(
                                binder,
                                &mut tables,
                                &mut written,
                                scope,
                                resolver,
                                connection,
                            )
                            .map(|_| ())
                        })?;
                }
                let bound = bound?;
                returning = Some((returning_table_references, bound));
            }
            UpdateClause::Where => {
                // As in SQLite, WHERE cannot name a RETURNING alias.
                where_terms_from_on = where_clause.len();
                parse_where(
                    body.where_clause.take(),
                    &mut read_scope_tables,
                    &where_scope,
                    &mut where_clause,
                    resolver,
                    binder,
                    connection,
                )?;
                append_vtab_predicates_to_where_clause(
                    &mut vtab_predicates,
                    &mut read_scope_tables,
                    &where_scope,
                    &mut where_clause,
                    resolver,
                    binder,
                    connection,
                )?;
                where_queries = query.subqueries.take();
            }
        }
    }
    let set_clauses = set_clauses.expect("the dialect orders the SET clause");
    Ok(BoundUpdate {
        or_conflict: body.or_conflict,
        row_checks: vec![],
        read_scope_tables,
        where_clause,
        where_terms_from_on,
        on_queries,
        set_clauses,
        set_queries,
        where_queries,
        set_aggregates,
        returning,
    })
}

/// Applies the target table's row-level security policies: the UPDATE
/// changes only the rows that the UPDATE policies allow, and the SELECT
/// policies too when `reads_target_columns`. Returns the checks that each
/// new row must pass. The target table is the first of
/// `read_scope_tables`; the FROM tables have their SELECT policies already.
fn apply_update_policies(
    read_scope_tables: &mut TableReferences,
    reads_target_columns: bool,
    resolver: &Resolver,
) -> crate::Result<Vec<row_security::RowCheck>> {
    // Most tables have no row-level security. The UPDATE policies then allow
    // every row, so the target needs no filter and its new rows no checks,
    // and the scope that the policies bind in is not made.
    let target = &read_scope_tables.joined_tables()[0];
    if !row_security::limits_rows(
        resolver,
        target.namespace,
        &target.table.legacy_name_ref(),
        Command::Update,
    ) {
        return Ok(Vec::new());
    }
    let commands: &[Command] = if reads_target_columns {
        &[Command::Update, Command::Select]
    } else {
        &[Command::Update]
    };
    let target_table = read_scope_tables.joined_tables_mut().remove(0);
    let mut row_checks = row_security::new_row_checks(
        resolver,
        target_table.namespace,
        &target_table.table.legacy_name_ref(),
        Command::Update,
        reads_target_columns,
    );
    let mut target_scope = TableReferences::new(vec![target_table], vec![]);
    row_security::filter_rows(commands, &mut target_scope, resolver)?;
    row_security::bind_checks(&mut row_checks, &target_scope.joined_tables()[0], resolver)?;
    let target_table = target_scope.joined_tables_mut().remove(0);
    read_scope_tables
        .joined_tables_mut()
        .insert(0, target_table);
    Ok(row_checks)
}

/// Builds the SELECT that computes the SET values before the first write, as
/// SQLite's updateFromSelect does for `UPDATE ... FROM` (update.c). Its result
/// columns are the SET values and then the rowid of the target. It reads the
/// FROM tables, if any, joined with the target, and it writes each row to a
/// scratch table. Each SET value then reads its column of the scratch table.
#[expect(clippy::too_many_arguments)]
fn build_set_values_select(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    target_table: &JoinedTable,
    from_tables: &TableReferences,
    set_clauses: Vec<&mut UpdateSetClause>,
    where_clause: Vec<WhereTerm>,
    aggregates: Vec<Aggregate>,
    subqueries: Vec<NonFromClauseSubquery>,
) -> crate::Result<WriteSetPlan> {
    let scratch_table_id = program.table_reference_counter.next();
    // The scratch columns have BLOB affinity, so that writing a SET value to
    // the scratch table does not convert it before the affinity of its target
    // column applies.
    let columns = (0..set_clauses.len())
        .map(|idx| {
            Column::new(
                format!("__update_from_{idx}"),
                "BLOB".to_string(),
                None,
                None,
                Type::Blob,
                None,
                ColDef::default(),
            )
        })
        .try_collect()?;
    let mut result_columns = Vec::with_capacity(set_clauses.len() + 1);
    for (idx, set_clause) in set_clauses.into_iter().enumerate() {
        let scratch_column = Box::new(Expr::Column {
            database: None,
            table: scratch_table_id,
            column: idx,
            is_rowid_alias: false,
        });
        let expr = *std::mem::replace(&mut set_clause.expr, scratch_column);
        result_columns.push(ResultSetColumn {
            contains_aggregates: first_aggregate_without_over_clause(&expr, resolver)?.is_some(),
            expr,
            alias: Some(compact_str::format_compact!("__update_from_{idx}")),
            implicit_column_name: None,
            written_name: None,
            value_type: None,
            name_source: NameSource::Expression,
        });
    }

    let mut table_references = from_tables.clone();
    let mut target_table = target_table.clone();
    target_table.join_info = Some(JoinInfo {
        join_type: JoinType::Inner,
        using: vec![],
        no_reorder: false,
        lateral: false,
    });
    let target = target_table.internal_id;
    table_references.add_joined_table(target_table);
    let mut write_set_plan = write_set_plan(
        program,
        scratch_table_id,
        columns,
        table_references,
        result_columns,
        target,
        where_clause,
        aggregates,
        subqueries,
        // Like SQLite's SRT_Upfrom, check every UPDATE ... FROM row.
        true,
    );
    // As for any SELECT: a subquery in the result columns that reads an
    // aggregate of this query runs after the aggregates are computed.
    assign_select_subquery_eval_phases(&mut write_set_plan.select)?;
    Ok(write_set_plan)
}

/// In a typed dialect, casts the values of `set` to the types of their columns in the first
/// table of `tables`. The code after this reports a name that is not a column.
pub(super) fn assign_set_values(
    set: &mut ast::Set,
    tables: &TableReferences,
    typing: &crate::translate::typing::StatementTypingState,
    dialect: &dyn crate::dialect::Dialect,
) -> crate::Result<()> {
    let table = &tables.joined_tables()[0].table;
    let column = |name: &ast::Name| {
        let name = table.ident_rules().key(name.as_str());
        table.get_column_by_name(&name).map(|(_, column)| column)
    };
    let assign = |value: &mut Expr, name: &ast::Name| match (&*value, column(name)) {
        (Expr::Default, _) | (_, None) => Ok(()),
        (_, Some(column)) => typing.assign_to_column(
            value,
            column,
            crate::dialect::AssignKind::Update,
            Some(tables),
        ),
    };
    let names = set.col_names.as_slice();
    if let Expr::Parenthesized(values) = set.expr.as_ref() {
        // A subquery in parentheses is one value of a row, so it has one column.
        // Example: `UPDATE t SET (a, b) = ROW((SELECT 1, 2))` fails in PostgreSQL.
        for value in values {
            if let Expr::SubqueryResult {
                query_type: ast::SubqueryType::RowValue { num_regs, .. },
                ..
            } = value.as_ref()
            {
                if *num_regs != 1 {
                    return Err(dialect.refusal_error(Refusal::ScalarSubqueryColumnCount {
                        columns: *num_regs,
                        in_result_list: false,
                    }));
                }
            }
        }
    } else if let [name] = names {
        return assign(&mut set.expr, name);
    }
    // PostgreSQL casts each column of the subquery's row to its own target column.
    // Example: `UPDATE t SET (a, b) = (SELECT x, y FROM u)` casts `x` to a's type.
    let expr = std::mem::replace(&mut set.expr, Box::new(Expr::Literal(ast::Literal::Null)));
    let mut values = split_update_set_values(expr, names.len(), dialect)?;
    for (value, name) in values.iter_mut().zip(names) {
        assign(value, name)?;
    }
    *set.expr = Expr::Parenthesized(values.into_vec());
    Ok(())
}

/// The subquery of `SET (a, b) = (SELECT ...)`, whose value is bound.
pub(super) fn set_row_subquery(set: &ast::Set) -> Option<ast::TableInternalId> {
    let mut expr = set.expr.as_ref();
    while let Expr::Parenthesized(exprs) = expr {
        let [inner] = exprs.as_slice() else {
            return None;
        };
        expr = inner;
    }
    if let Expr::SubqueryResult { subquery_id, .. } = expr {
        return (set.col_names.len() > 1).then_some(*subquery_id);
    }
    None
}

/// Whether one of `subqueries`, each written as `SET (a, b) = (SELECT ...)` in `sets`, can read
/// rows that the statement has already changed.
/// - `first_run_is_before_first_write`: false for ON CONFLICT DO UPDATE, which runs a subquery at
///   the first conflict, when earlier rows can already be inserted.
///
/// A subquery that reads no column of the updated row runs once. Another one runs for each row.
pub(super) fn set_row_subqueries_read_changed_rows<'a>(
    subqueries: impl Iterator<Item = &'a NonFromClauseSubquery>,
    target: &JoinedTable,
    sets: &[ast::Set],
    first_run_is_before_first_write: bool,
    resolver: &Resolver,
) -> crate::Result<bool> {
    let database_id = target.namespace.database_id;
    let mut cascaded = None;
    for subquery in subqueries {
        let runs_for_each_row = subquery.reads_outer_row();
        if (runs_for_each_row || !first_run_is_before_first_write)
            && subquery.reads_table(target.namespace, target.table.name())
        {
            return Ok(true);
        }
        if !runs_for_each_row {
            continue;
        }
        let cascaded = match &cascaded {
            Some(tables) => tables,
            None => cascaded.insert(resolver.with_schema(database_id, |schema| {
                tables_changed_by_cascades(schema, target, sets)
            })?),
        };
        for (id, table, columns) in cascaded {
            let namespace = NamespaceRef {
                database_id,
                id: *id,
            };
            if subquery.reads_table(namespace, table.name.as_str()) {
                return Ok(true);
            }
            // The key can be in the updated table itself. Then the cascade of an earlier row can
            // change the row that the subquery gets its outer columns from.
            // Example: `up int REFERENCES c ON UPDATE CASCADE` in
            // `UPDATE c SET (id, a) = (SELECT c.id + 10, c.up)`.
            if namespace == target.namespace
                && table.name.as_str() == target.table.name()
                && subquery_reads_columns_of(subquery, target, columns)?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether `subquery` reads one of `columns` in the updated row of `target`, or a generated column,
/// whose value can depend on them.
fn subquery_reads_columns_of(
    subquery: &NonFromClauseSubquery,
    target: &JoinedTable,
    columns: &ColumnMask,
) -> crate::Result<bool> {
    let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state else {
        unreachable!("the subquery of a SET item is bound and not evaluated");
    };
    let mut reads = false;
    for_each_outer_read(plan, &mut |outer| {
        reads |= outer.internal_id == target.internal_id
            && outer.col_used_mask.iter().any(|position| {
                columns.get(position) || target.table.columns()[position].is_generated()
            });
        Ok(())
    })?;
    Ok(reads)
}

/// The tables and columns that the ON UPDATE actions of foreign keys change when the columns of
/// `sets` change in `target`. A changed table can start the actions of the keys that reference it.
fn tables_changed_by_cascades(
    schema: &Schema,
    target: &JoinedTable,
    sets: &[ast::Set],
) -> crate::Result<Vec<(NamespaceId, Arc<BTreeTable>, ColumnMask)>> {
    let Some(table) = target.table.btree() else {
        return Ok(Vec::new());
    };
    let rules = target.table.ident_rules();
    let set_columns: ColumnMask = sets
        .iter()
        .flat_map(|set| set.col_names.iter())
        .filter_map(|name| target.table.get_column_by_name(&rules.key(name.as_str())))
        .map(|(position, _)| position)
        .try_collect()?;
    let mut changed = Vec::new();
    let mut followed_keys = Vec::new();
    let mut pending = vec![(target.namespace.id, table, set_columns)];
    while let Some((namespace, parent, columns)) = pending.pop() {
        for key in schema.resolved_fks_referencing(namespace, parent.name.as_str())? {
            if matches!(
                key.fk.on_update,
                ast::RefAct::NoAction | ast::RefAct::Restrict
            ) || followed_keys.iter().any(|fk| Arc::ptr_eq(fk, &key.fk))
                || !key.parent_key_may_change(&columns, &parent)?
            {
                continue;
            }
            let child_columns: ColumnMask = key
                .columns
                .iter()
                .map(|column| column.child_pos)
                .try_collect()?;
            changed.push((
                key.child_namespace,
                key.child_table.clone(),
                child_columns.clone(),
            ));
            pending.push((key.child_namespace, key.child_table, child_columns));
            followed_keys.push(key.fk);
        }
    }
    Ok(changed)
}

/// Binds a SET value with `bind`, or each value of a `SET (a, b) = (x, y)`.
/// DEFAULT is not an expression to bind.
pub(super) fn bind_set_expr(
    expr: &mut Box<Expr>,
    bind: &mut impl FnMut(&mut Expr) -> crate::Result<()>,
) -> crate::Result<()> {
    match expr.as_mut() {
        Expr::Default => Ok(()),
        // One value keeps its parentheses, because they decide what a subquery in them is.
        // Example: `SET (a, b) = ROW((SELECT 1, 2))` fails in PostgreSQL.
        Expr::Parenthesized(values) if values.len() == 1 => bind(&mut values[0]),
        Expr::Parenthesized(values) => values
            .iter_mut()
            .try_for_each(|value| bind_set_expr(value, bind)),
        expr => bind(expr),
    }
}

fn collect_update_set_clauses(
    sets: Vec<ast::Set>,
    table: &Table,
    table_name: &str,
    resolver: &Resolver,
) -> crate::Result<Vec<UpdateSetClause>> {
    let rules = resolver.schema().ident_rules();
    // A key borrows the name when the name is already in key form, which
    // most names are, so the lookup copies no names.
    let column_lookup: HashMap<Cow<'_, str>, usize> = table
        .columns()
        .iter()
        .enumerate()
        .map(|(i, col)| (rules.key(&col.name), i))
        .collect();
    let mut set_clauses: Vec<UpdateSetClause> = Vec::with_capacity(sets.len());

    for ast::Set { col_names, expr } in sets {
        let values = split_update_set_values(expr, col_names.len(), &*resolver.catalog.dialect)?;

        for (col_name, mut expr) in col_names.into_iter().zip(values) {
            let ident = rules.key(col_name.as_str());

            let col_index = match column_lookup.get(ident.as_ref()) {
                Some(idx) => {
                    let col = &table.columns()[*idx];
                    col.ensure_not_generated("UPDATE", col_name.as_str())?;
                    col.ensure_update_value_allowed(&expr, col_name.as_str())?;
                    if matches!(expr.as_ref(), Expr::Default) {
                        expr = column_default_expr(col, resolver)?;
                    }
                    *idx
                }
                None => match rowid_name_column_index(&*resolver.catalog.dialect, table, &ident) {
                    Some(idx) => idx,
                    None => {
                        return Err(resolver.catalog.dialect.refusal_error(
                            Refusal::MissingUpdateColumn {
                                table,
                                written_table: table_name,
                                column: col_name.as_str(),
                            },
                        ))
                    }
                },
            };

            set_clauses.push(UpdateSetClause::new(col_index, col_name, expr));
        }
    }

    Ok(set_clauses)
}

pub(super) fn rowid_name_column_index(
    dialect: &dyn crate::Dialect,
    table: &Table,
    name: &str,
) -> Option<usize> {
    if !crate::translate::planner::names_row_id(dialect, name) {
        return None;
    }
    Some(
        table
            .columns()
            .iter()
            .position(|c| c.is_rowid_alias())
            .unwrap_or(ROWID_SENTINEL),
    )
}

fn compose_update_set_clause(existing: &mut UpdateSetClause, expr: Box<Expr>) {
    if let Expr::FunctionCall {
        name,
        args: new_args,
        ..
    } = expr.as_ref()
    {
        if name.as_str().eq_ignore_ascii_case("array_set_element") && new_args.len() == 3 {
            let mut composed_args = new_args.clone();
            composed_args[0].clone_from(&existing.expr);
            existing.expr = Box::new(Expr::FunctionCall {
                name: name.clone(),
                distinctness: None,
                args: composed_args,
                order_by: vec![],
                within_group: vec![],
                filter_over: crate::ast::FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
                schema_expr: Default::default(),
            });
            return;
        }
    }

    existing.expr = expr;
}

/// The indexes that an UPDATE must change: the indexes that read a column
/// that the SET clauses or the BEFORE triggers (`columns_modified_by_triggers`)
/// change.
#[expect(clippy::too_many_arguments)]
fn collect_indexes_to_update(
    table: &Table,
    table_name: &str,
    namespace: NamespaceRef,
    columns: &[crate::schema::Column],
    set_clauses: &[UpdateSetClause],
    columns_modified_by_triggers: &ColumnMask,
    read_scope_tables: &mut TableReferences,
    resolver: &Resolver,
) -> crate::Result<Vec<Arc<crate::schema::Index>>> {
    let indexes: crate::alloc::Vec<_> = resolver.with_schema(namespace.database_id, |s| {
        s.get_indices(namespace.id, table_name)
            .cloned()
            .try_collect()
    })?;
    let target_table_ref = read_scope_tables
        .joined_tables()
        .first()
        .expect("UPDATE must have a target table reference");
    let target_table_internal_id = target_table_ref.internal_id;
    let rowid_alias_used = set_clauses.iter().any(|set| {
        set.column_index == ROWID_SENTINEL || columns[set.column_index].is_rowid_alias()
    });
    let updated_cols: Option<ColumnMask> = (!rowid_alias_used)
        .then(|| -> crate::Result<ColumnMask> {
            let mut updated: ColumnMask = set_clauses
                .iter()
                .map(|set| set.column_index)
                .try_collect()?;
            updated.union_with(columns_modified_by_triggers)?;
            Ok(updated)
        })
        .transpose()?;
    let affected_cols = match (table.btree(), updated_cols.as_ref()) {
        (Some(bt), Some(updated)) => Some(bt.columns_affected_by_update(updated)?),
        (None, Some(updated)) => Some(updated.clone()),
        _ => None,
    };
    let mut indexes_to_update = Vec::new();
    let mut columns_to_mark_used = Vec::new();

    for idx in indexes {
        let mut must_update = rowid_alias_used;
        let mut expression_cols_used = ColumnUsedMask::default();

        for (pos, col) in idx.columns.iter().enumerate() {
            if let Some(expr) = idx.index_column_expr(pos, table.columns()) {
                let cols_used = expression_index_column_usage(expr);
                expression_cols_used.union_with(&cols_used)?;

                if !must_update
                    && affected_cols.as_ref().is_some_and(|affected_cols| {
                        cols_used.iter().any(|cidx| affected_cols.get(cidx))
                    })
                {
                    must_update = true;
                }
            } else if !must_update
                && affected_cols
                    .as_ref()
                    .is_some_and(|affected_cols| affected_cols.get(col.pos_in_table))
            {
                must_update = true;
            }
        }

        if !must_update {
            if let Some(where_expr) = idx.bound_where_clause() {
                let cols_used = expression_index_column_usage(where_expr);
                must_update = affected_cols.as_ref().is_some_and(|affected_cols| {
                    cols_used.iter().any(|cidx| affected_cols.get(cidx))
                });
            }
        }

        if must_update {
            columns_to_mark_used.extend(expression_cols_used.iter());
            // mark as used dependencies of virtual columns
            if let Some(btree) = target_table_ref.table.btree() {
                let virtual_cols_in_index = idx
                    .columns
                    .iter()
                    .filter(|c| c.pos_in_table != EXPR_INDEX_SENTINEL)
                    .map(|c| c.pos_in_table)
                    .filter(|&pos| btree.columns()[pos].is_virtual_generated());
                let deps = btree.dependencies_of_columns(virtual_cols_in_index)?;
                columns_to_mark_used.extend(deps.iter());
            }
            indexes_to_update.push(idx);
        }
    }

    for col_idx in columns_to_mark_used {
        read_scope_tables.mark_column_used(target_table_internal_id, col_idx);
    }

    Ok(indexes_to_update)
}

/// Proactive column-ambiguity check for UPDATE FROM.
///
/// SQLite rejects UPDATE FROM when:
/// 1. The same table identifier appears more than once in the FROM clause
///    (duplicate unaliased tables or duplicate aliases).
/// 2. A NATURAL JOIN or USING deduplicates a column, but another table in
///    the FROM graph also exposes that column without deduplication.
///
/// In a regular SELECT these are only caught when an unqualified reference
/// is resolved, but UPDATE FROM checks eagerly regardless of whether the
/// column is actually referenced.
fn check_update_from_column_ambiguity(
    joined_tables: &[JoinedTable],
    connection: &Connection,
) -> crate::Result<()> {
    // Check 1: reject duplicate table identifiers (e.g. FROM t2, t2).
    for (i, table) in joined_tables.iter().enumerate() {
        if joined_tables[..i]
            .iter()
            .any(|preceding| preceding.identifier == table.identifier)
        {
            let db_name = connection
                .namespace_name(table.namespace.database_id)
                .unwrap_or_else(|| "main".to_string());
            bail_error!(
                AmbiguousColumn,
                "ambiguous column name: {db_name}.{}._ROWID_",
                table.identifier
            );
        }
    }

    // Check 2: for each USING/NATURAL-deduplicated column, verify that no
    // other table in the FROM graph (preceding or following) exposes the
    // same column without its own deduplication.
    for (i, table) in joined_tables.iter().enumerate() {
        let using = match &table.join_info {
            Some(info) if !info.using.is_empty() => &info.using,
            _ => continue,
        };
        for using_col in using {
            // Count how many *other* tables expose this column without it
            // being covered by their own USING clause.
            let mut found_count = 0usize;
            for (j, other) in joined_tables.iter().enumerate() {
                if j == i {
                    continue;
                }
                let has_col = other.columns().iter().any(|c| {
                    crate::schema::ident::same(
                        connection.ident_rules(),
                        &c.name,
                        using_col.as_str(),
                    )
                });
                if !has_col {
                    continue;
                }
                // If this table's own USING already covers the column,
                // it was deduplicated by its own NATURAL/USING JOIN — skip.
                let already_deduped = other.join_info.as_ref().is_some_and(|info| {
                    info.using.iter().any(|u| {
                        crate::schema::ident::same(
                            connection.ident_rules(),
                            u.as_str(),
                            using_col.as_str(),
                        )
                    })
                });
                if !already_deduped {
                    found_count += 1;
                }
            }
            if found_count > 1 {
                bail_error!(
                    AmbiguousColumn,
                    "ambiguous column name: {}",
                    using_col.as_str()
                );
            }
        }
    }
    Ok(())
}
