//! Subqueries that read a table as it was before the statement changed it.
//!
//! In PostgreSQL, every subquery of an INSERT, UPDATE or DELETE reads the
//! tables as they were when the statement started. Example, with the rows 1
//! and 2 in `t`:
//! ```sql
//! DELETE FROM t RETURNING id, (SELECT count(*) FROM t);  -- 1|2 and 2|2
//! ```
//! In SQLite, the subquery reads the rows that are left: 1|1 and 2|0.
//!
//! The subqueries of RETURNING and of ON CONFLICT DO UPDATE run between the
//! writes of the statement. If one of them reads the target table,
//! [TargetBeforeStatement] copies the table before the first write, and the
//! subqueries read the copy. The subqueries of WHERE and SET run before the
//! first write, so they read the table itself.
//!
//! No other table changes between the writes, so no other table needs a copy. The
//! foreign key actions run after the last write (see
//! [crate::translate::fkeys::FkStepQueue]), a BEFORE trigger can change only the
//! row that fires it, and the PostgreSQL frontend refuses everything else that
//! could write another table: AFTER triggers, functions that write, and INSERT,
//! UPDATE or DELETE in WITH. To support one of these, copy the tables that it
//! can write too.

use std::sync::Arc;

use crate::{
    alloc::TryClone,
    ast::{Expr, TableInternalId},
    schema::{FromClauseSubquery, Table},
    translate::{
        emitter::{Resolver, TranslateCtx},
        plan::{
            plan_has_outer_scope_dependency, JoinedTable, NameSource, NonFromClauseSubquery,
            Operation, OutputColumnNames, Plan, QueryDestination, ResultSetColumn, SelectPlan,
            SubqueryState, TableReferences,
        },
        subquery::materialize_shared_cte,
    },
    vdbe::builder::ProgramBuilder,
    NamespaceRef, Result,
};

/// The number of rows that the planner assumes a statement writes. The number
/// is not known when the subqueries are planned.
const WRITTEN_ROWS: f64 = 1000.0;

/// The target table of a statement, and the copy of it that the subqueries of
/// the statement read.
#[derive(Debug, Clone)]
pub(super) struct TargetBeforeStatement {
    namespace: NamespaceRef,
    name: String,
    /// None until a subquery reads the copy.
    copy: Option<Arc<FromClauseSubquery>>,
    /// The table references that read the copy.
    readers: Vec<TableInternalId>,
}

impl TargetBeforeStatement {
    /// Returns None in a dialect whose subqueries see the changes of their own
    /// statement.
    pub(super) fn of_statement(target: &JoinedTable, resolver: &Resolver) -> Option<Self> {
        let facts = resolver.facts();
        if !facts.writes.subqueries_read_tables_before_statement {
            return None;
        }
        assert!(
            facts.foreign_keys.runs_actions_after_last_row,
            "an action that runs between the writes changes child tables, which have no copy"
        );
        target.btree().is_some().then(|| Self {
            namespace: target.namespace,
            name: target.table.name().to_string(),
            copy: None,
            readers: vec![],
        })
    }

    /// Whether one of `subqueries` reads the target table.
    pub(super) fn is_read_by(&self, subqueries: &[NonFromClauseSubquery]) -> bool {
        subqueries
            .iter()
            .any(|subquery| subquery.reads_table(self.namespace, &self.name))
    }

    /// Makes the bound `subqueries` read a copy of the target table. The first
    /// reader emits the code that fills the copy, so the call must come before the
    /// code of the first write.
    pub(super) fn read_copy(
        &mut self,
        subqueries: &mut [NonFromClauseSubquery],
        program: &mut ProgramBuilder,
        resolver: &Resolver,
    ) -> Result<()> {
        for subquery in subqueries.iter_mut() {
            if !self.is_read_by(std::slice::from_ref(subquery)) {
                continue;
            }
            let SubqueryState::Unevaluated { plan: Some(plan) } = &mut subquery.state else {
                unreachable!("a bound subquery has a plan");
            };
            // A subquery that reads the written row runs for each row. The
            // copy has no index, so the planner must know that it can be
            // worth the time to make one.
            if plan_has_outer_scope_dependency(plan) {
                for select in plan.selects_mut() {
                    select.input_cardinality_hint = Some(WRITTEN_ROWS);
                }
            }
        }
        self.read_copy_in_subqueries(subqueries, program, resolver)
    }

    fn read_copy_in_subqueries(
        &mut self,
        subqueries: &mut [NonFromClauseSubquery],
        program: &mut ProgramBuilder,
        resolver: &Resolver,
    ) -> Result<()> {
        for subquery in subqueries {
            let SubqueryState::Unevaluated { plan: Some(plan) } = &mut subquery.state else {
                unreachable!("a bound subquery has a plan");
            };
            self.read_copy_in_plan(plan, program, resolver)?;
        }
        Ok(())
    }

    fn read_copy_in_plan(
        &mut self,
        plan: &mut Plan,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
    ) -> Result<()> {
        for select in plan.selects_mut() {
            let tables = &mut select.table_references;
            for outer in tables.outer_query_refs_mut() {
                // A nested query can read a row of a table of an enclosing query.
                if let Some(copy) = &self.copy {
                    if self.readers.contains(&outer.internal_id) {
                        outer.table = Table::FromClauseSubquery(copy.clone());
                    }
                }
            }
            for table in tables.joined_tables_mut() {
                if table.btree().is_some() && table.matches(self.namespace, &self.name) {
                    let copy = match &self.copy {
                        Some(copy) => copy.clone(),
                        None => self.copy.insert(copy_of(table, program, resolver)?).clone(),
                    };
                    let row_id_column = copy.row_id_column;
                    table.table = Table::FromClauseSubquery(copy);
                    table.op = Operation::default_scan_for(&table.table);
                    table.clear_expression_index_usages();
                    // A read of the row id reads this column of the copy.
                    if let Some(column) = row_id_column {
                        table.mark_column_used(column);
                    }
                    self.readers.push(table.internal_id);
                } else if let Table::FromClauseSubquery(subquery) = &mut table.table {
                    let plan = &mut Arc::make_mut(subquery).plan;
                    self.read_copy_in_plan(plan, program, resolver)?;
                }
            }
            self.read_copy_in_subqueries(
                &mut select.non_from_clause_subqueries,
                program,
                resolver,
            )?;
        }
        Ok(())
    }
}

/// Emits the code that fills a copy of `table`, the materialized CTE
/// `SELECT *, <row id> FROM table`. Returns the copy.
fn copy_of(
    table: &JoinedTable,
    program: &mut ProgramBuilder,
    resolver: &Resolver,
) -> Result<Arc<FromClauseSubquery>> {
    let mut binder = program.binding();
    let source_id = binder.table_reference_counter.next();
    let cte_id = binder.alloc_cte_id();
    let mut source = JoinedTable {
        internal_id: source_id,
        join_info: None,
        // The readers check the policies and need the privileges.
        row_filter: None,
        permissions: None,
        ..table.clone()
    };
    for column in 0..table.table.columns().len() {
        source.mark_column_used(column);
    }
    let tables = TableReferences::new(vec![source], vec![]);
    let row_id_column = table
        .btree()
        .filter(|btree| btree.has_rowid)
        .map(|_| table.table.columns().len());
    let result_columns = table
        .table
        .columns()
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let expr = Expr::Column {
                database: None,
                table: source_id,
                column: index,
                is_rowid_alias: column.is_rowid_alias(),
            };
            (expr, column.name.as_str())
        })
        .chain(row_id_column.map(|_| {
            let expr = Expr::RowId {
                database: None,
                table: source_id,
            };
            (expr, "row id")
        }))
        .map(|(expr, name)| ResultSetColumn {
            value_type: resolver.typing.value_type(&expr, Some(&tables)),
            expr,
            alias: Some(name.into()),
            implicit_column_name: None,
            written_name: None,
            contains_aggregates: false,
            name_source: NameSource::Expression,
        })
        .collect();
    let plan = SelectPlan::of_tables(
        tables,
        result_columns,
        QueryDestination::placeholder_for_subquery(),
    );
    let copy = JoinedTable::new_subquery_from_plan(
        table.table.name().to_string(),
        Plan::Select(Box::new(plan)),
        None,
        source_id,
        None,
        OutputColumnNames::AsWritten,
        Some(cte_id),
        true,
        resolver,
    )?
    .table;
    let Table::FromClauseSubquery(mut copy) = copy else {
        unreachable!("new_subquery_from_plan makes a FROM clause subquery");
    };
    let filled = Arc::make_mut(&mut copy);
    filled.row_id_column = row_id_column;
    let mut t_ctx = TranslateCtx::new_boxed(program, resolver.fork(), 0, false);
    materialize_shared_cte(program, &mut filled.try_clone()?, &mut t_ctx)?;
    Ok(copy)
}
