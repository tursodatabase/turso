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
//! writes of the statement. [TablesBeforeStatement] copies the tables that
//! they read and that the statement can change, before the first write, and
//! makes the subqueries read the copies. The subqueries of WHERE and SET run
//! before the first write, so they read the tables themselves.

use std::sync::Arc;

use rustc_hash::FxHashMap as HashMap;

use crate::{
    alloc::TryClone,
    ast::{Expr, RefAct, TableInternalId},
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
    Connection, NamespaceRef, Result,
};

/// The number of rows that the planner assumes a statement writes. The number
/// is not known when the subqueries are planned.
const WRITTEN_ROWS: f64 = 1000.0;

/// The tables that a statement can change, and the copies of them that its
/// subqueries read.
#[derive(Debug, Clone)]
pub(super) struct TablesBeforeStatement {
    /// The target of the statement, and the tables that its foreign key
    /// actions can change.
    changed: Vec<(NamespaceRef, String)>,
    /// Whether a changed table has a trigger. A trigger can change any table.
    has_trigger: bool,
    /// Each copy holds one table of the statement. Its `cte` metadata has the
    /// id that all the readers of the copy share.
    copies: Vec<(NamespaceRef, FromClauseSubquery)>,
}

impl TablesBeforeStatement {
    /// Returns None in a dialect whose subqueries see the changes of their own
    /// statement.
    pub(super) fn of_statement(
        target: &JoinedTable,
        resolver: &Resolver,
        connection: &Connection,
    ) -> Result<Option<Self>> {
        if !resolver
            .catalog
            .dialect
            .subqueries_read_tables_before_statement()
            || target.btree().is_none()
        {
            return Ok(None);
        }
        let mut changed = vec![(target.namespace, target.table.legacy_name())];
        let mut has_trigger = false;
        let mut next = 0;
        while let Some((namespace, name)) = changed.get(next).cloned() {
            next += 1;
            let referencing = resolver.with_schema(namespace.database_id, |schema| {
                has_trigger |= schema
                    .get_triggers_for_table(namespace.id, &name)
                    .next()
                    .is_some();
                connection
                    .foreign_keys_enabled()
                    .then(|| schema.resolved_fks_referencing(namespace.id, &name))
                    .transpose()
            })?;
            for reference in referencing.into_iter().flatten() {
                let has_action = [reference.fk.on_delete, reference.fk.on_update]
                    .iter()
                    .any(|action| !matches!(action, RefAct::NoAction | RefAct::Restrict));
                let child = (
                    NamespaceRef {
                        database_id: namespace.database_id,
                        id: reference.child_namespace,
                    },
                    reference.child_table.name.key().to_string(),
                );
                if has_action && !changed.contains(&child) {
                    changed.push(child);
                }
            }
        }
        Ok(Some(Self {
            changed,
            has_trigger,
            copies: vec![],
        }))
    }

    /// Whether the statement can change a table other than its target.
    pub(super) fn changes_other_tables(&self) -> bool {
        self.has_trigger || self.changed.len() > 1
    }

    /// Whether one of `subqueries` reads a table that the statement can change.
    pub(super) fn is_read_by(&self, subqueries: &[NonFromClauseSubquery]) -> bool {
        subqueries.iter().any(|subquery| {
            self.has_trigger
                || self
                    .changed
                    .iter()
                    .any(|(namespace, name)| subquery.reads_table(*namespace, name))
        })
    }

    /// Makes the bound `subqueries` read copies of the tables that the
    /// statement can change. [Self::emit_copies] fills the copies.
    pub(super) fn read_copies(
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
                match &mut **plan {
                    Plan::Select(select) => select.input_cardinality_hint = Some(WRITTEN_ROWS),
                    Plan::CompoundSelect {
                        left, right_most, ..
                    } => {
                        for (select, _) in left {
                            select.input_cardinality_hint = Some(WRITTEN_ROWS);
                        }
                        right_most.input_cardinality_hint = Some(WRITTEN_ROWS);
                    }
                    _ => unreachable!("a subquery is a SELECT"),
                }
            }
        }
        self.read_copies_in_subqueries(subqueries, &mut HashMap::default(), program, resolver)
    }

    /// `replaced` has the copy that each table reference of an enclosing query
    /// reads now, because a nested query can read a row of that reference.
    fn read_copies_in_subqueries(
        &mut self,
        subqueries: &mut [NonFromClauseSubquery],
        replaced: &mut HashMap<TableInternalId, Table>,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
    ) -> Result<()> {
        for subquery in subqueries {
            let SubqueryState::Unevaluated { plan: Some(plan) } = &mut subquery.state else {
                unreachable!("a bound subquery has a plan");
            };
            self.read_copies_in_plan(plan, replaced, program, resolver)?;
        }
        Ok(())
    }

    fn read_copies_in_plan(
        &mut self,
        plan: &mut Plan,
        replaced: &mut HashMap<TableInternalId, Table>,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
    ) -> Result<()> {
        let selects: Vec<&mut SelectPlan> = match plan {
            Plan::Select(select) => vec![select],
            Plan::CompoundSelect {
                left, right_most, ..
            } => left
                .iter_mut()
                .map(|(select, _)| select)
                .chain(std::iter::once(&mut **right_most))
                .collect(),
            Plan::RecursiveCte(cte) => {
                self.read_copies_in_plan(&mut cte.initial_query, replaced, program, resolver)?;
                return self.read_copies_in_plan(
                    &mut cte.recursive_query,
                    replaced,
                    program,
                    resolver,
                );
            }
            Plan::Delete(_) | Plan::Update(_) => unreachable!("a subquery is a SELECT"),
        };
        for select in selects {
            let tables = &mut select.table_references;
            for outer in tables.outer_query_refs_mut() {
                if let Some(copy) = replaced.get(&outer.internal_id) {
                    outer.table = copy.clone();
                }
            }
            for table in tables.joined_tables_mut() {
                if self.can_change(table) {
                    table.table = self.copy_of(table, program, resolver)?;
                    table.op = Operation::default_scan_for(&table.table);
                    table.clear_expression_index_usages();
                    replaced.insert(table.internal_id, table.table.clone());
                } else if let Table::FromClauseSubquery(subquery) = &mut table.table {
                    let plan = &mut Arc::make_mut(subquery).plan;
                    self.read_copies_in_plan(plan, replaced, program, resolver)?;
                }
            }
            self.read_copies_in_subqueries(
                &mut select.non_from_clause_subqueries,
                replaced,
                program,
                resolver,
            )?;
        }
        Ok(())
    }

    fn can_change(&self, table: &JoinedTable) -> bool {
        table.btree().is_some()
            && (self.has_trigger
                || self
                    .changed
                    .iter()
                    .any(|(namespace, name)| table.matches(*namespace, name)))
    }

    /// The copy of `table`: the materialized CTE `SELECT * FROM table`.
    fn copy_of(
        &mut self,
        table: &JoinedTable,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
    ) -> Result<Table> {
        let name = table.table.legacy_name();
        if let Some((_, copy)) = self
            .copies
            .iter()
            .find(|(namespace, copy)| *namespace == table.namespace && copy.name == name)
        {
            return Ok(Table::FromClauseSubquery(Arc::new(copy.try_clone()?)));
        }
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
                ResultSetColumn {
                    value_type: resolver.typing.value_type(&expr, Some(&tables)),
                    expr,
                    alias: Some(column.name.as_str().into()),
                    implicit_column_name: None,
                    written_name: None,
                    contains_aggregates: false,
                    name_source: NameSource::Expression,
                }
            })
            .collect();
        let plan = SelectPlan::of_tables(
            tables,
            result_columns,
            QueryDestination::placeholder_for_subquery(),
        );
        let copy = JoinedTable::new_subquery_from_plan(
            name,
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
        let Table::FromClauseSubquery(subquery) = &copy else {
            unreachable!("new_subquery_from_plan makes a FROM clause subquery");
        };
        self.copies
            .push((table.namespace, subquery.as_ref().try_clone()?));
        Ok(copy)
    }

    /// Emits the code that fills the copies. It must come before the first
    /// write of the statement.
    pub(super) fn emit_copies(
        self,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        connection: &Connection,
    ) -> Result<()> {
        if self.copies.is_empty() {
            return Ok(());
        }
        let mut t_ctx = TranslateCtx::new_boxed(
            program,
            resolver.fork(),
            0,
            connection.db.opts.unsafe_testing,
        );
        for (_, mut copy) in self.copies {
            materialize_shared_cte(program, &mut copy, &mut t_ctx)?;
        }
        Ok(())
    }
}
