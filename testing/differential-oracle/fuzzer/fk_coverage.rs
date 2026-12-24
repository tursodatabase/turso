//! Foreign key coverage of a run: for each foreign key shape
//! (`sql_gen::FkShape`), how many statements wrote to a table that took
//! part in it at the time, and the check that a run reached every shape it
//! must reach. Both the SQLite and the PostgreSQL runner use it.

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use comfy_table::{Cell, Color};
use sql_gen::{Dialect, FkShape, Schema};

/// With `require`, fail when a completed run did not touch a foreign key
/// shape that applies, that is, when no statement wrote to a table of the
/// shape. `coverage` is `None` outside foreign key mode, where nothing can be
/// required.
pub(crate) fn check_required_shapes(coverage: Option<&FkCoverage>, require: bool) -> Result<()> {
    match (coverage, require) {
        (Some(coverage), true) => coverage.check(),
        (None, true) => bail!("requiring foreign key shapes needs foreign key mode"),
        (_, false) => Ok(()),
    }
}

/// The foreign key coverage of one run.
#[derive(Debug, Clone)]
pub struct FkCoverage {
    dialect: Dialect,
    /// For every shape that applies to the dialect, the number of
    /// statements that wrote to one of its tables. A run must reach each
    /// of them.
    touches: BTreeMap<FkShape, usize>,
}

impl FkCoverage {
    /// Coverage with no statement counted yet.
    pub fn new(dialect: Dialect) -> Self {
        Self {
            dialect,
            touches: FkShape::applying_to(dialect)
                .into_iter()
                .map(|shape| (shape, 0))
                .collect(),
        }
    }

    /// Count a statement that writes to `written_table`, the table name as
    /// the statement names it (`sql_gen::Stmt::written_table`). `schema` is
    /// the schema before the statement ran.
    pub(crate) fn record(&mut self, schema: &Schema, written_table: Option<&str>) {
        let Some(written) = written_table
            .and_then(|name| schema.tables.iter().find(|t| t.qualified_name() == name))
        else {
            return;
        };
        for (shape, count) in &mut self.touches {
            let tables = shape.tables(schema, self.dialect);
            if tables.iter().any(|table| std::ptr::eq(*table, written)) {
                *count += 1;
            }
        }
    }

    /// For every shape that applies to the dialect, the number of statements
    /// that wrote to one of its tables.
    pub fn touches(&self) -> &BTreeMap<FkShape, usize> {
        &self.touches
    }

    /// Fail when no statement wrote to a table of a shape that applies to
    /// the dialect.
    fn check(&self) -> Result<()> {
        let untouched: Vec<String> = self
            .touches
            .iter()
            .filter(|(_, count)| **count == 0)
            .map(|(shape, _)| format!("{shape:?}"))
            .collect();
        if !untouched.is_empty() {
            bail!(
                "no statement wrote to a table of these foreign key shapes, which apply to \
                 {:?}: {}",
                self.dialect,
                untouched.join(", ")
            );
        }
        Ok(())
    }

    /// Add a row per shape to the results table: the touch count, red when
    /// the run did not reach the shape.
    pub(crate) fn add_rows(&self, table: &mut comfy_table::Table) {
        for (shape, count) in &self.touches {
            let color = if *count == 0 {
                Color::Red
            } else {
                Color::Green
            };
            table.add_row(vec![
                Cell::new(format!("FK shape {shape:?}")).fg(Color::Cyan),
                Cell::new(count).fg(color),
            ]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sql_gen::{ColumnDef, DataType, FkAction, ForeignKey, SchemaBuilder, Table};

    fn self_referencing_schema() -> Schema {
        let table = Table::new(
            "t",
            vec![
                ColumnDef::new("id", DataType::Integer).primary_key(),
                ColumnDef::new("up", DataType::Integer),
            ],
        )
        .in_database("aux")
        .with_foreign_key(ForeignKey {
            columns: vec!["up".to_string()],
            parent_database: Some("aux".to_string()),
            parent_table: "t".to_string(),
            parent_columns: vec!["id".to_string()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::NoAction,
            deferred: false,
        });
        SchemaBuilder::new()
            .database("aux")
            .table(table)
            .table(Table::new(
                "other",
                vec![ColumnDef::new("id", DataType::Integer)],
            ))
            .build()
    }

    #[test]
    fn writes_to_a_shape_table_count_and_satisfy_the_check_for_that_shape() {
        let schema = self_referencing_schema();
        let mut coverage = FkCoverage::new(Dialect::Sqlite);
        coverage.record(&schema, Some("other"));
        coverage.record(&schema, None);
        let message = coverage.check().unwrap_err().to_string();
        assert!(message.contains("SelfReference"), "{message}");

        coverage.record(&schema, Some("aux.t"));
        assert_eq!(coverage.touches()[&FkShape::SelfReference], 1);
        assert_eq!(coverage.touches()[&FkShape::CascadeChain], 0);
        assert!(!coverage.touches().contains_key(&FkShape::CrossSchema));
        let message = coverage.check().unwrap_err().to_string();
        assert!(!message.contains("SelfReference"), "{message}");
    }

    #[test]
    fn the_check_names_every_untouched_shape() {
        let coverage = FkCoverage::new(Dialect::Sqlite);
        let message = coverage.check().unwrap_err().to_string();
        assert!(message.contains("CascadeChain"), "{message}");
        assert!(message.contains("MutualReference"), "{message}");
    }
}
