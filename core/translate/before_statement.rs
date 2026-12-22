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
//! An UPDATE whose SET values need such a subquery computes all of them before
//! the first write.

use crate::{
    ast::RefAct,
    translate::{
        emitter::Resolver,
        plan::{JoinedTable, NonFromClauseSubquery},
    },
    Connection, NamespaceRef, Result,
};

/// The tables that a statement can change.
pub(super) struct TablesBeforeStatement {
    /// The target of the statement, and the tables that its foreign key
    /// actions can change.
    changed: Vec<(NamespaceRef, String)>,
    /// Whether a changed table has a trigger. A trigger can change any table.
    has_trigger: bool,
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
                if connection.foreign_keys_enabled() {
                    schema.resolved_fks_referencing(namespace.id, &name)
                } else {
                    Ok(vec![])
                }
            })?;
            for reference in referencing {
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
        }))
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
}
