//! The SQLite text of a table: the `CREATE TABLE` statement that the engine
//! prints from a table of its schema, and the text that a dialect stores for
//! the table in its place.

use super::{
    mangle_name, quote_ident, BTreeTable, Column, ConstraintPlacement, ForeignKey, GeneratedType,
    Schema, UniqueSet,
};
use crate::alloc::*;
use crate::ast::{self, Name, RefAct, ResolveType, SortOrder};
use crate::translate::collate::TextCollation;
use crate::{turso_assert, Result};

/// What the dialect of a table stores as the definition of the table, in the
/// place of the text that the engine prints. `ALTER TABLE` changes it. Other
/// code carries the value and cannot read it: only this module can.
// FIXME(pg-stored-text): keep the definition in the frontend's own state (needs the
// FIXME(pg-schema-load) order). Then delete this type, `stored_sql_as`,
// `rewrite_dialect_sql`, `read_dialect_sql` and the `stored_definition` fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDefinition(Option<Arc<str>>);

impl StoredDefinition {
    /// The dialect stores nothing of its own: the engine prints the text of the
    /// table ([`BTreeTable::to_sql_as`]).
    pub fn printed_by_engine() -> Self {
        Self(None)
    }

    /// The dialect wrote the text `sql` for the table, in its own syntax.
    pub fn dialect_text(sql: impl Into<Arc<str>>) -> Self {
        Self(Some(sql.into()))
    }

    /// Says if the dialect wrote the text of the table.
    pub(crate) fn is_dialect_text(&self) -> bool {
        self.0.is_some()
    }
}

impl BTreeTable {
    /// Reconstruct the SQL for the table.
    /// FIXME: this makes us incompatible with SQLite since sqlite stores the user-provided SQL as is in
    /// `sqlite_schema.sql`
    /// For example, if a user creates a table like: `CREATE TABLE t              (x)`, we store it as
    /// `CREATE TABLE t (x)`, whereas sqlite stores it with the original extra whitespace.
    pub fn to_sql(&self) -> String {
        self.to_sql_as(&self.name.key())
    }

    /// The table's stored text: the dialect's text, or else the engine's text under `name`.
    pub(crate) fn stored_sql_as(&self, name: &str) -> String {
        match &self.stored_definition.0 {
            Some(sql) => sql.to_string(),
            None => self.to_sql_as(name),
        }
    }

    /// Applies `change` to [`BTreeTable::stored_definition`] when `dialect` wrote it.
    // FIXME(pg-stored-text): goes with [`StoredDefinition`].
    pub(crate) fn rewrite_dialect_sql(
        &mut self,
        dialect: &dyn crate::dialect::Dialect,
        change: &crate::dialect::TableChange<'_>,
    ) -> Result<()> {
        let Some(sql) = &self.stored_definition.0 else {
            return Ok(());
        };
        match dialect.stored_sql().rewrite_stored_table_sql(sql, change)? {
            crate::dialect::StoredRewrite::Text(sql) => {
                self.stored_definition = StoredDefinition::dialect_text(sql);
            }
            crate::dialect::StoredRewrite::Unchanged => {}
            crate::dialect::StoredRewrite::ByEngine => crate::turso_assert_unreachable!(
                "a table with dialect text was rewritten as engine text"
            ),
        }
        Ok(())
    }

    /// The table as a load of the text that `dialect` wrote reads it. None when the
    /// engine prints the text.
    // FIXME(pg-stored-text): goes with [`StoredDefinition`].
    pub(crate) fn read_dialect_sql(
        &self,
        dialect: &dyn crate::dialect::Dialect,
        schema: &Schema,
    ) -> Result<Option<BTreeTable>> {
        let Some(sql) = &self.stored_definition.0 else {
            return Ok(None);
        };
        dialect
            .stored_sql()
            .parse_table_sql(schema, sql, self.root_page)
            .map(Some)
    }

    /// The `CREATE TABLE` text of the table under `name`: the mangled name
    /// when the text is written into a schema row of a namespace.
    pub fn to_sql_as(&self, name: &str) -> String {
        let mut sql = format!("CREATE TABLE {} (", quote_ident(name));
        let needs_pk_inline = self.primary_key_placement == Some(ConstraintPlacement::Column)
            && self.primary_key_columns.len() == 1
            && self
                .get_column(&self.primary_key_columns[0].0)
                .is_some_and(|(_, col)| col.primary_key())
            && self
                .primary_key_constraint_collation(&self.primary_key_columns[0].0)
                .is_none();
        let mut rendered_column_fks = 0;
        // Add columns
        for (i, column) in self.columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }

            let column_name = column.name.as_str();
            sql.push_str(&quote_ident(column_name));

            let written_ty_str = column.written_ty_str.as_deref().unwrap_or(&column.ty_str);
            if !written_ty_str.is_empty() {
                sql.push(' ');
                sql.push_str(written_ty_str);
                if !column.ty_params.is_empty() {
                    sql.push('(');
                    for (i, param) in column.ty_params.iter().enumerate() {
                        if i > 0 {
                            sql.push_str(", ");
                        }
                        sql.push_str(&param.to_string());
                    }
                    sql.push(')');
                }
                sql.push_str(&"[]".repeat(column.array_dimensions() as usize));
            }

            if column.notnull()
                && (column.explicit_notnull() || !self.primary_key_implies_not_null(column))
            {
                sql.push_str(" NOT NULL");
                push_on_conflict_clause(&mut sql, column.notnull_conflict_clause);
            }

            if column.unique() {
                let unique_set = self.inline_unique_set(column_name);
                // The set of the PRIMARY KEY has the name of the PRIMARY KEY.
                let name = unique_set
                    .filter(|unique_set| !unique_set.is_primary_key)
                    .and_then(|unique_set| unique_set.constraint_name.as_ref());
                if let Some(name) = name {
                    sql.push_str(" CONSTRAINT ");
                    sql.push_str(&quote_ident(name));
                }
                sql.push_str(" UNIQUE");
                push_on_conflict_clause(
                    &mut sql,
                    unique_set.and_then(|unique_set| unique_set.conflict_clause),
                );
            }
            if needs_pk_inline && column.primary_key() {
                if let Some(name) = &self.primary_key_constraint_name {
                    sql.push_str(" CONSTRAINT ");
                    sql.push_str(&quote_ident(name));
                }
                sql.push_str(" PRIMARY KEY");
                if !column.is_rowid_alias() && self.primary_key_columns[0].1 == SortOrder::Desc {
                    sql.push_str(" DESC");
                }
                push_on_conflict_clause(&mut sql, self.primary_key_conflict_clause());
                if self.has_autoincrement && column.is_rowid_alias() {
                    sql.push_str(" AUTOINCREMENT");
                }
            }

            if let Some(default) = &column.default {
                sql.push(' ');
                sql.push_str(&ast::ColumnConstraint::Default(default.clone()).to_string());
            }

            push_collation(&mut sql, column.text_collation());

            push_generated_clause(&mut sql, column);

            for check_constraint in &self.check_constraints {
                if check_constraint.column.as_deref() == Some(column_name) {
                    sql.push(' ');
                    if let Some(name) = &check_constraint.name {
                        sql.push_str("CONSTRAINT ");
                        sql.push_str(&Name::exact(name.clone()).as_ident());
                        sql.push(' ');
                    }
                    sql.push_str(&check_constraint.sql());
                }
            }

            for fk in &self.foreign_keys {
                if fk.placement == ConstraintPlacement::Column
                    && crate::schema::ident::same(
                        self.name.rules(),
                        &fk.child_columns[0],
                        column_name,
                    )
                {
                    if let Some(name) = &fk.constraint_name {
                        sql.push_str(" CONSTRAINT ");
                        sql.push_str(&quote_ident(name));
                    }
                    sql.push_str(" REFERENCES ");
                    push_foreign_key_clause(&mut sql, fk);
                    rendered_column_fks += 1;
                }
            }
        }

        let has_table_pk = !self.primary_key_columns.is_empty();
        let push_table_pk = |sql: &mut String| {
            sql.push_str(", ");
            if let Some(name) = &self.primary_key_constraint_name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&quote_ident(name));
                sql.push(' ');
            }
            sql.push_str("PRIMARY KEY (");
            for (i, col) in self.primary_key_columns.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&quote_ident(&col.0));
                push_collation(sql, self.primary_key_constraint_collation(&col.0));
                if col.1 == SortOrder::Desc {
                    sql.push_str(" DESC");
                }
                if self.has_autoincrement && self.primary_key_columns.len() == 1 {
                    sql.push_str(" AUTOINCREMENT");
                }
            }
            sql.push(')');
            push_on_conflict_clause(sql, self.primary_key_conflict_clause());
        };

        // Emit table-level PRIMARY KEY and UNIQUE constraints in `unique_sets` order so
        // `sqlite_autoindex_<table>_<N>` numbering matches the original schema on reopen.
        let mut emitted_table_pk = false;
        for unique_set in &self.unique_sets {
            if unique_set.is_primary_key {
                if !needs_pk_inline && has_table_pk {
                    push_table_pk(&mut sql);
                    emitted_table_pk = true;
                }
                continue;
            }
            // Skip a UNIQUE column constraint only when its column still carries `UNIQUE`
            // (if an earlier `ALTER COLUMN` cleared `column.unique()` while keeping the
            // `UniqueSet` and its autoindex, emit `UNIQUE (...)` so reopen consumes it).
            if unique_set.placement == ConstraintPlacement::Column
                && unique_set.columns.len() == 1
                && self
                    .get_column(&unique_set.columns[0].name)
                    .is_some_and(|(_, col)| col.unique())
            {
                continue;
            }
            sql.push_str(", ");
            if let Some(name) = &unique_set.constraint_name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&quote_ident(name));
                sql.push(' ');
            }
            sql.push_str("UNIQUE (");
            for (i, unique_column) in unique_set.columns.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&quote_ident(&unique_column.name));
                push_collation(&mut sql, unique_column.collation);
                if unique_column.sort_order == SortOrder::Desc {
                    sql.push_str(" DESC");
                }
            }
            sql.push(')');
            push_on_conflict_clause(&mut sql, unique_set.conflict_clause);
        }

        // Table-level PRIMARY KEYs that did not retain their own UniqueSet entry (e.g. a
        // rowid-alias `PRIMARY KEY(id)` or a duplicate `UNIQUE(a), PRIMARY KEY(a)`).
        if !needs_pk_inline && has_table_pk && !emitted_table_pk {
            push_table_pk(&mut sql);
        }

        turso_assert!(
            rendered_column_fks
                == self
                    .foreign_keys
                    .iter()
                    .filter(|fk| fk.placement == ConstraintPlacement::Column)
                    .count(),
            "every column-level foreign key names a column of its table"
        );
        for fk in &self.foreign_keys {
            if fk.placement == ConstraintPlacement::Column {
                continue;
            }
            sql.push_str(", ");
            if let Some(name) = &fk.constraint_name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&quote_ident(name));
                sql.push(' ');
            }
            sql.push_str("FOREIGN KEY (");
            for (i, col) in fk.child_columns.iter().enumerate() {
                if i > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&quote_ident(col));
            }
            sql.push_str(") REFERENCES ");
            push_foreign_key_clause(&mut sql, fk);
        }

        // Add table-level CHECK constraints (column-level ones were emitted inline above)
        for check_constraint in &self.check_constraints {
            if check_constraint.column.is_some() {
                continue;
            }
            sql.push_str(", ");
            if let Some(name) = &check_constraint.name {
                sql.push_str("CONSTRAINT ");
                sql.push_str(&Name::exact(name.clone()).as_ident());
                sql.push(' ');
            }
            sql.push_str(&check_constraint.sql());
        }

        sql.push(')');

        // Add STRICT keyword if this is a STRICT table
        if self.is_strict {
            sql.push_str(" STRICT");
        }
        if !self.has_rowid {
            if self.is_strict {
                sql.push_str(", WITHOUT ROWID");
            } else {
                sql.push_str(" WITHOUT ROWID");
            }
        }

        sql
    }

    /// The constraint that the UNIQUE of the definition of column
    /// `column_name` stands for: the UNIQUE constraint of this one column. A
    /// table keeps only the first of two constraints with the same columns,
    /// so this can be the PRIMARY KEY.
    fn inline_unique_set(&self, column_name: &str) -> Option<&UniqueSet> {
        let is_single_column_set = |unique_set: &&UniqueSet| {
            unique_set.columns.len() == 1
                && crate::schema::ident::same(
                    self.name.rules(),
                    &unique_set.columns[0].name,
                    column_name,
                )
        };
        self.unique_sets
            .iter()
            .filter(is_single_column_set)
            .find(|unique_set| !unique_set.is_primary_key)
            .or_else(|| self.unique_sets.iter().find(is_single_column_set))
    }

    fn primary_key_conflict_clause(&self) -> Option<ResolveType> {
        self.unique_sets
            .iter()
            .find(|unique_set| unique_set.is_primary_key)
            .map_or(self.rowid_alias_conflict_clause, |unique_set| {
                unique_set.conflict_clause
            })
    }

    fn primary_key_constraint_collation(&self, column_name: &str) -> Option<TextCollation> {
        self.unique_sets
            .iter()
            .find(|unique_set| unique_set.is_primary_key)
            .and_then(|unique_set| {
                unique_set
                    .columns
                    .iter()
                    .find(|column| column.name == column_name)
            })
            .and_then(|column| column.collation)
    }

    fn primary_key_implies_not_null(&self, column: &Column) -> bool {
        column.primary_key()
            && (column.is_rowid_alias()
                || self.is_strict
                || (!self.has_rowid && self.primary_key_columns.len() == 1))
    }
}

/// Appends `parent(cols) [actions]`: the part after `REFERENCES` that a
/// column constraint and a table constraint of a foreign key share.
fn push_foreign_key_clause(sql: &mut String, fk: &ForeignKey) {
    // The foreign key keeps the name of the parent without its namespace,
    // and a load of the SQL finds the namespace in the name again.
    sql.push_str(&quote_ident(&mangle_name(
        fk.parent_namespace,
        fk.parent_table.as_str(),
    )));
    if !fk.parent_columns.is_empty() {
        sql.push('(');
        for (i, col) in fk.parent_columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&quote_ident(col));
        }
        sql.push(')');
    }

    // Add ON DELETE/UPDATE actions, NoAction is default so just make empty in that case
    if fk.on_delete != RefAct::NoAction {
        sql.push_str(" ON DELETE ");
        sql.push_str(match fk.on_delete {
            RefAct::SetNull => "SET NULL",
            RefAct::SetDefault => "SET DEFAULT",
            RefAct::Cascade => "CASCADE",
            RefAct::Restrict => "RESTRICT",
            _ => "",
        });
    }
    if fk.on_update != RefAct::NoAction {
        sql.push_str(" ON UPDATE ");
        sql.push_str(match fk.on_update {
            RefAct::SetNull => "SET NULL",
            RefAct::SetDefault => "SET DEFAULT",
            RefAct::Cascade => "CASCADE",
            RefAct::Restrict => "RESTRICT",
            _ => "",
        });
    }
    if fk.deferred {
        sql.push_str(" DEFERRABLE INITIALLY DEFERRED");
    }
}

pub(super) fn push_on_conflict_clause(sql: &mut String, conflict_clause: Option<ResolveType>) {
    let Some(conflict_clause) = conflict_clause else {
        return;
    };
    sql.push_str(match conflict_clause {
        ResolveType::Rollback => " ON CONFLICT ROLLBACK",
        ResolveType::Abort => " ON CONFLICT ABORT",
        ResolveType::Fail => " ON CONFLICT FAIL",
        ResolveType::Ignore => " ON CONFLICT IGNORE",
        ResolveType::Replace => " ON CONFLICT REPLACE",
    });
}

fn push_collation(sql: &mut String, collation: Option<TextCollation>) {
    let Some(collation) = collation else {
        return;
    };
    match collation {
        TextCollation::Binary => sql.push_str(" COLLATE BINARY"),
        TextCollation::NoCase => sql.push_str(" COLLATE NOCASE"),
        TextCollation::Rtrim => sql.push_str(" COLLATE RTRIM"),
        TextCollation::Locale(_) => {
            sql.push_str(" COLLATE ");
            sql.push_str(&quote_ident(&collation.name()));
        }
        TextCollation::Custom(_) => {
            // Custom collation is not allowed in schema definitions
        }
    };
}

fn push_generated_clause(sql: &mut String, column: &Column) {
    let (expr, stored) = match column.generated_type() {
        GeneratedType::Virtual { expr, .. } => (expr, false),
        GeneratedType::Stored { expr, .. } => (expr, true),
        GeneratedType::NotGenerated => return,
    };
    if column.generated_always {
        sql.push_str(" GENERATED ALWAYS");
    }
    sql.push_str(" AS (");
    sql.push_str(&expr.to_string());
    sql.push(')');
    if stored {
        sql.push_str(" STORED");
    }
}
