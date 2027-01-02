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
    ast::{self, Expr, RefAct, TableInternalId},
    schema::{FromClauseSubquery, ResolvedFkRef, Table},
    translate::{
        emitter::{Resolver, TranslateCtx},
        expr::for_each_outer_read,
        plan::{
            plan_has_outer_scope_dependency, ColumnMask, JoinedTable, NameSource,
            NonFromClauseSubquery, Operation, OutputColumnNames, Plan, QueryDestination,
            ResultSetColumn, SelectPlan, SubqueryState, TableReferences,
        },
        roles::columns_read_of,
        subquery::{expr_reads_subquery, materialize_shared_cte},
        trigger_exec::{has_triggers_including_temp, FiringEvent, UpdatedColumns},
        typing::TyperHandle,
    },
    vdbe::builder::ProgramBuilder,
    Connection, LimboError, NamespaceRef, Result,
};

/// The number of rows that the planner assumes a statement writes. The number
/// is not known when the subqueries are planned.
const WRITTEN_ROWS: f64 = 1000.0;

/// How a statement or a foreign key action changes the rows that a table has.
/// A new row starts no foreign key action, so the default is right for an INSERT.
#[derive(Debug, Default)]
pub(super) struct RowChanges {
    pub(super) inserts: bool,
    pub(super) deletes: bool,
    /// The positions of the columns that get a new value.
    pub(super) updates: ColumnMask,
}

/// The tables that a statement can change, and the copies of them that its
/// subqueries read.
#[derive(Debug, Clone)]
pub(super) struct TablesBeforeStatement {
    /// The target of the statement, and the tables that its foreign key
    /// actions can change.
    changed: Vec<(NamespaceRef, String)>,
    /// Whether a changed table has a trigger. A trigger can change any table.
    has_trigger: bool,
    /// The columns of the target that its foreign key actions can change, such
    /// as `up` in `id int PRIMARY KEY, up int REFERENCES t (id) ON UPDATE CASCADE`.
    updated_by_actions: ColumnMask,
    /// Each copy holds one table of the statement. Its `cte` metadata has the
    /// id that all the readers of the copy share.
    copies: Vec<(NamespaceRef, FromClauseSubquery)>,
}

impl TablesBeforeStatement {
    /// Returns None in a dialect whose subqueries see the changes of their own
    /// statement. `changes` says how the statement changes the rows that
    /// `target` had before it.
    pub(super) fn of_statement(
        target: &JoinedTable,
        changes: RowChanges,
        resolver: &Resolver,
        connection: &Connection,
    ) -> Result<Option<Self>> {
        if !resolver
            .facts()
            .writes
            .subqueries_read_tables_before_statement
            || target.btree().is_none()
        {
            return Ok(None);
        }
        // A foreign key action can change a child table, and that change can
        // start an action on a table that refers to the child. Example: ON
        // DELETE SET NULL changes a key that another table refers to with ON
        // UPDATE CASCADE. So a table is visited again when it has new changes.
        let mut changed = vec![(target.namespace, target.table.legacy_name(), changes)];
        let mut to_visit = vec![0];
        let mut has_trigger = false;
        let mut updated_by_actions = ColumnMask::default();
        while let Some(index) = to_visit.pop() {
            let (namespace, name, changes) = &changed[index];
            let namespace = *namespace;
            has_trigger |= changes.fire_a_trigger(namespace, name, resolver, connection)?;
            let referencing = resolver.with_schema(namespace.database_id, |schema| {
                connection
                    .foreign_keys_enabled()
                    .then(|| schema.resolved_fks_referencing(namespace.id, name))
                    .transpose()
            })?;
            let mut child_changes = vec![];
            for reference in referencing.into_iter().flatten() {
                child_changes.push((
                    NamespaceRef {
                        database_id: namespace.database_id,
                        id: reference.child_namespace,
                    },
                    reference.child_table.name.key().to_string(),
                    changes.of_child(&reference)?,
                ));
            }
            for (namespace, name, changes) in child_changes {
                if !changes.any() {
                    continue;
                }
                let known = changed
                    .iter()
                    .position(|(other, other_name, _)| *other == namespace && *other_name == name);
                if known == Some(0) {
                    updated_by_actions.union_with(&changes.updates)?;
                }
                match known {
                    Some(index) => {
                        if changed[index].2.add(&changes)? && !to_visit.contains(&index) {
                            to_visit.push(index);
                        }
                    }
                    None => {
                        to_visit.push(changed.len());
                        changed.push((namespace, name, changes));
                    }
                }
            }
        }
        let changed = changed
            .into_iter()
            .map(|(namespace, name, _)| (namespace, name))
            .collect();
        Ok(Some(Self {
            changed,
            has_trigger,
            updated_by_actions,
            copies: vec![],
        }))
    }

    /// The columns whose SET values are computed when their row is written,
    /// also when a SELECT computes the other values before the first write.
    ///
    /// PostgreSQL runs the foreign key actions after the last write. Here, the
    /// action of one row can change a later row before that row is written. A
    /// value that was computed before the action, as in `SET up = up`, would
    /// then undo the change.
    ///
    /// A subquery runs at one of the two times, so the other columns of its
    /// `SET (up, a) = (SELECT ..)` are computed at the write too.
    pub(super) fn columns_set_at_the_write<'a>(
        &self,
        assignments: impl Iterator<Item = (usize, &'a Expr)> + Clone,
        subqueries: &[NonFromClauseSubquery],
        target: &JoinedTable,
    ) -> Result<ColumnMask> {
        let mut columns = self.updated_by_actions.clone();
        let at_the_write: Vec<_> = subqueries
            .iter()
            .filter(|subquery| {
                assignments.clone().any(|(column, value)| {
                    self.updated_by_actions.get(column)
                        && expr_reads_subquery(value, &[subquery.internal_id])
                })
            })
            .collect();
        self.refuse_shared_reads_of_changed_columns(
            assignments.clone(),
            at_the_write.iter().copied(),
            target,
        )?;
        let ids: Vec<_> = at_the_write.iter().map(|query| query.internal_id).collect();
        for (column, value) in assignments {
            if expr_reads_subquery(value, &ids) {
                columns.set(column)?;
            }
        }
        Ok(columns)
    }

    /// Refuses a `SET (a, b) = (SELECT ..)` in `assignments` whose subquery runs
    /// at the write and reads a column of `target` that a foreign key action of
    /// an earlier row can change. PostgreSQL reads the old value. Example, where
    /// `up` refers to `t (id)` with ON UPDATE CASCADE:
    /// `UPDATE t SET id = id + 10, (up, a) = (SELECT t.up, t.up)`.
    ///
    /// FIXME(pg-ri-triggers): a queue of the actions, which runs after the last
    /// write of the statement, replaces this.
    fn refuse_shared_reads_of_changed_columns<'a, 'q>(
        &self,
        assignments: impl Iterator<Item = (usize, &'a Expr)> + Clone,
        subqueries: impl IntoIterator<Item = &'q NonFromClauseSubquery>,
        target: &JoinedTable,
    ) -> Result<()> {
        for subquery in subqueries {
            let readers = assignments
                .clone()
                .filter(|(_, value)| expr_reads_subquery(value, &[subquery.internal_id]))
                .count();
            if readers > 1 && self.changes_outer_columns_of(subquery, target)? {
                return Err(LimboError::NotSupported(
                    "SET of several columns to a subquery that reads a foreign key column that \
                     the statement changes is not supported"
                        .to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Whether one of `assignments` needs the value that a column of the updated
    /// row of `target` had before the statement, and a foreign key action of an
    /// earlier row can change that column. Example, where `up` refers to `t (id)`
    /// with ON UPDATE CASCADE: `UPDATE t SET id = id + 10, a = up`.
    ///
    /// A column that the actions change does not count, as in `SET up = up`: the
    /// action gives it the new key also if the old key is written.
    pub(super) fn sets_columns_from_changed_columns<'a>(
        &self,
        assignments: impl Iterator<Item = (usize, &'a Expr)>,
        subqueries: &[NonFromClauseSubquery],
        target: &JoinedTable,
        typing: &TyperHandle,
    ) -> Result<bool> {
        let values = assignments
            .filter(|(column, _)| !self.updated_by_actions.get(*column))
            .map(|(_, value)| value);
        self.changes_columns_read_by(values, subqueries, target, typing)
    }

    /// Whether `exprs` read a column of the updated row of `target` that a
    /// foreign key action can change, directly or in one of the bound
    /// `subqueries`. A generated column counts, because its value can depend on
    /// such a column.
    pub(super) fn changes_columns_read_by<'a>(
        &self,
        exprs: impl IntoIterator<Item = &'a Expr>,
        subqueries: &[NonFromClauseSubquery],
        target: &JoinedTable,
        typing: &TyperHandle,
    ) -> Result<bool> {
        if self.updated_by_actions.is_empty() {
            return Ok(false);
        }
        let read = columns_read_of(typing, target.internal_id, exprs, subqueries)?;
        let columns = target.table.columns();
        let changes = (0..columns.len()).any(|column| {
            read.reads_column(column)
                && (self.updated_by_actions.get(column) || columns[column].is_generated())
        });
        Ok(changes)
    }

    /// Refuses the SET `assignments` if a subquery can give the old key of a row
    /// to a column that a foreign key action changes.
    ///
    /// FIXME(pg-ri-triggers): PostgreSQL writes that old key, and the action then
    /// changes it to the new key. A queue of the actions, which runs after the
    /// last write of the statement, replaces this and
    /// [Self::columns_set_at_the_write].
    pub(super) fn refuse_old_keys<'a>(
        &self,
        assignments: impl Iterator<Item = (usize, &'a Expr)>,
        subqueries: &[NonFromClauseSubquery],
    ) -> Result<()> {
        let ids: Vec<_> = subqueries
            .iter()
            .filter(|subquery| self.can_give_an_old_key(subquery))
            .map(|subquery| subquery.internal_id)
            .collect();
        for (column, value) in assignments {
            if self.updated_by_actions.get(column) && expr_reads_subquery(value, &ids) {
                return Err(LimboError::NotSupported(
                    "a foreign key column cannot be set to the value of a subquery that reads \
                     the updated row and a table that the statement changes, when the statement \
                     also changes the key that the column refers to"
                        .to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Refuses UPDATE ... FROM if it sets one of `columns` that a foreign key action
    /// of the same statement changes. All its values are computed before the first
    /// write, so a value that is an old key would undo the action of an earlier row.
    /// Example, where `up` refers to `t (id)` with ON UPDATE CASCADE:
    /// `UPDATE t SET id = id + 10, up = up FROM s`.
    ///
    /// FIXME(pg-ri-triggers): a queue of the actions, which runs after the last
    /// write of the statement, replaces this.
    pub(super) fn refuse_keys_set_from_join(
        &self,
        mut columns: impl Iterator<Item = usize>,
    ) -> Result<()> {
        if columns.any(|column| self.updated_by_actions.get(column)) {
            return Err(LimboError::NotSupported(
                "UPDATE ... FROM that sets a foreign key column and also changes the key that \
                 the column refers to is not supported"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Whether the bound `subquery` runs again after the first write and must
    /// still read the old rows. A subquery that reads no column of the written
    /// row runs once, before the first write.
    fn can_give_an_old_key(&self, subquery: &NonFromClauseSubquery) -> bool {
        let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state else {
            unreachable!("a bound subquery has a plan");
        };
        plan_has_outer_scope_dependency(plan) && self.is_read_by(std::slice::from_ref(subquery))
    }

    /// Whether the statement can change a table other than its target.
    pub(super) fn changes_other_tables(&self) -> bool {
        self.has_trigger || self.changed.len() > 1
    }

    /// Whether one of `subqueries` reads a table that the statement can change.
    fn is_read_by(&self, subqueries: &[NonFromClauseSubquery]) -> bool {
        subqueries.iter().any(|subquery| {
            self.has_trigger
                || self
                    .changed
                    .iter()
                    .any(|(namespace, name)| subquery.reads_table(*namespace, name))
        })
    }

    /// Whether one of `subqueries` gives another value when it runs after the
    /// first write: it reads a table that the statement can change, or a column
    /// of the updated row of `target` that a foreign key action can change.
    pub(super) fn changes_reads_of(
        &self,
        subqueries: &[NonFromClauseSubquery],
        target: &JoinedTable,
    ) -> Result<bool> {
        if self.is_read_by(subqueries) {
            return Ok(true);
        }
        for subquery in subqueries {
            if self.changes_outer_columns_of(subquery, target)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the bound `subquery` reads a column of the updated row of
    /// `target` that a foreign key action can change, or a generated column,
    /// whose value can depend on such a column.
    fn changes_outer_columns_of(
        &self,
        subquery: &NonFromClauseSubquery,
        target: &JoinedTable,
    ) -> Result<bool> {
        if self.updated_by_actions.is_empty() {
            return Ok(false);
        }
        let SubqueryState::Unevaluated { plan: Some(plan) } = &subquery.state else {
            unreachable!("a bound subquery has a plan");
        };
        let mut reads = false;
        for_each_outer_read(plan, &mut |outer| {
            reads |= outer.internal_id == target.internal_id
                && outer.col_used_mask.iter().any(|column| {
                    self.updated_by_actions.get(column)
                        || target.table.columns()[column].is_generated()
                });
            Ok(())
        })?;
        Ok(reads)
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
                    if let Table::FromClauseSubquery(copy) = &table.table {
                        // A read of the row id reads this column of the copy.
                        if let Some(column) = copy.row_id_column {
                            table.mark_column_used(column);
                        }
                    }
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

    /// The copy of `table`: the materialized CTE `SELECT *, <row id> FROM table`.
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
        let mut copy = JoinedTable::new_subquery_from_plan(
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
        let Table::FromClauseSubquery(subquery) = &mut copy else {
            unreachable!("new_subquery_from_plan makes a FROM clause subquery");
        };
        Arc::make_mut(subquery).row_id_column = row_id_column;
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

impl RowChanges {
    fn any(&self) -> bool {
        self.deletes || !self.updates.is_empty()
    }

    /// Whether these changes to the table `name` fire a trigger.
    fn fire_a_trigger(
        &self,
        namespace: NamespaceRef,
        name: &str,
        resolver: &Resolver,
        connection: &Connection,
    ) -> Result<bool> {
        let table = resolver
            .with_schema(namespace.database_id, |schema| {
                schema.get_btree_table(namespace.id, name)
            })
            .expect("a changed table is in the schema");
        let set_columns: Vec<ast::Name> = self
            .updates
            .iter()
            .map(|column| ast::Name::exact_str(&table.columns()[column].name))
            .collect();
        let update = FiringEvent::update(&table, UpdatedColumns::Names(&set_columns));
        let events = [
            self.inserts.then_some(FiringEvent::INSERT),
            self.deletes.then_some(FiringEvent::DELETE),
            (!set_columns.is_empty()).then_some(update),
        ];
        let fires = events.into_iter().flatten().any(|event| {
            has_triggers_including_temp(resolver, namespace, &event, &table, connection)
        });
        Ok(fires)
    }

    /// How the actions of the foreign key `reference` change the child table
    /// when the rows of the parent table have these changes.
    fn of_child(&self, reference: &ResolvedFkRef) -> Result<Self> {
        let mut child = Self::default();
        let mut updates_key = false;
        if self.deletes {
            match reference.fk.on_delete {
                RefAct::Cascade => child.deletes = true,
                RefAct::SetNull | RefAct::SetDefault => updates_key = true,
                RefAct::NoAction | RefAct::Restrict => {}
            }
        }
        match reference.fk.on_update {
            RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault => {
                updates_key |= !self.updates.is_empty()
                    && reference.parent_key_may_change(&self.updates, &reference.parent_table)?;
            }
            RefAct::NoAction | RefAct::Restrict => {}
        }
        if updates_key {
            for column in reference.columns.iter() {
                child.updates.set(column.child_pos)?;
            }
        }
        Ok(child)
    }

    /// Adds `other`, and returns whether it has changes that `self` did not have.
    fn add(&mut self, other: &Self) -> Result<bool> {
        let is_new = (other.deletes && !self.deletes)
            || other.updates.iter().any(|column| !self.updates.get(column));
        self.deletes |= other.deletes;
        self.updates.union_with(&other.updates)?;
        Ok(is_new)
    }
}
