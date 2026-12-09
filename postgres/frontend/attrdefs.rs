//! The rows of `pg_attrdef`: one for each column default and each
//! generation expression of a column of a user table.
//!
//! `pg_attrdef` is a catalog of [`crate::catalog_table`]. A statement that
//! gives a column a default inserts a row in its stored table with the next
//! oid of the database, and a statement that drops the column or its table
//! deletes the row. The load of the schema state reads the rows into
//! [`ColumnDefaults`], which gives each default its oid.
//!
//! A column has a row when it has a default or when it is a stored
//! generated column, as in PostgreSQL. An identity column has no row: in
//! PostgreSQL its sequence is not a default.
//!
//! `adnum` is the number of the column, which is its position in the table.
//! A statement that drops a column of a table gives the later columns new
//! numbers in `pg_attribute`, so it also writes the new `adnum` of their
//! defaults. PostgreSQL keeps a dropped column and its number instead.
//!
//! `adbin` is of the type `pg_node_tree` in PostgreSQL: a form that only the
//! server reads, and that `pg_get_expr` prints. The engine keeps the default
//! of a column in the SQL of its table, and changes that SQL when a column
//! that a generation expression uses gets a new name. So the stored form
//! here only names the default: `{"adbin":<oid>}`. `pg_get_expr` reads the
//! form with [`default_reference`] and prints the default that the column
//! has now.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use turso_core::ast;
use turso_core::schema::{BTreeTable, Column, GeneratedType, RelationKind, Schema};
use turso_core::{
    CatalogApply, CmdContext, DropColumn, Insn, LimboError, Numeric, ProgramBuilder, Result, Value,
};
use turso_pg_catalog::{CatalogTable, PgAttrdef};
use turso_pg_parser::sqlstate::SQLSTATE_READ_ONLY_SQL_TRANSACTION;

use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, Duplicates, RowRegs};
use crate::classes::ClassCatalog;
use crate::error::sqlstate_error;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

const ADRELID_COLUMN: usize = 1;
const ADNUM_COLUMN: usize = 2;
const ADBIN_COLUMN: usize = 3;

/// The stored form of `adbin`: the oid of the default.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDefault {
    adbin: i64,
}

/// A row of `pg_attrdef`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ColumnDefault {
    pub(crate) oid: i64,
    pub(crate) table_oid: i64,
    /// The number of the column: its position in the table, from 1.
    pub(crate) column_number: i64,
}

/// The rows of `pg_attrdef`, loaded as a part of the schema state.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnDefaults {
    /// The table and the column number of each default, by its oid.
    by_oid: BTreeMap<i64, (i64, i64)>,
    /// The oid of each default, by its table and its column number.
    by_column: BTreeMap<(i64, i64), i64>,
}

impl ColumnDefaults {
    /// Returns the defaults of `rows`, the rows that [`schema_state_query`]
    /// read. Stored rows are input from disk, so an invalid row is
    /// corruption.
    pub(crate) fn from_rows(rows: &[Vec<Value>]) -> Result<Self> {
        let mut defaults = Self::default();
        for row in rows {
            let corrupt =
                || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgAttrdef::NAME));
            let [Value::Numeric(Numeric::Integer(oid)), Value::Numeric(Numeric::Integer(table_oid)), Value::Numeric(Numeric::Integer(column_number)), Value::Text(adbin)] =
                row.as_slice()
            else {
                return Err(corrupt());
            };
            if *oid <= 0
                || *table_oid <= 0
                || *column_number <= 0
                || default_reference(adbin.as_str()) != Some(*oid)
            {
                return Err(corrupt());
            }
            let default = ColumnDefault {
                oid: *oid,
                table_oid: *table_oid,
                column_number: *column_number,
            };
            if !defaults.add(default) {
                return Err(corrupt());
            }
        }
        Ok(defaults)
    }

    /// Checks that each default is the default of a column of a user table
    /// of `schema`, and that each column with a default of such a table has
    /// a row. Stored rows are input from disk, so a difference is
    /// corruption.
    pub(crate) fn check(&self, schema: &Schema, classes: &ClassCatalog) -> Result<()> {
        for default in self.iter() {
            let column = default_table(schema, classes, default.table_oid).and_then(|table| {
                let position = usize::try_from(default.column_number - 1).ok()?;
                table.columns().get(position).cloned()
            });
            if column.as_ref().and_then(stored_default).is_none() {
                return Err(LimboError::Corrupt(format!(
                    "{} has a row for column {} of the relation {}, which has no default",
                    PgAttrdef::NAME,
                    default.column_number,
                    default.table_oid
                )));
            }
        }
        for class in classes.classes() {
            let Some(table) = default_table(schema, classes, class.oid) else {
                continue;
            };
            for (position, column) in table.columns().iter().enumerate() {
                let column_number = position as i64 + 1;
                if stored_default(column).is_some()
                    && !self.by_column.contains_key(&(class.oid, column_number))
                {
                    return Err(LimboError::Corrupt(format!(
                        "{} has no row for the default of column {column_number} of \"{}\"",
                        PgAttrdef::NAME,
                        class.relname
                    )));
                }
            }
        }
        Ok(())
    }

    /// The defaults, in the order of their oids.
    pub(crate) fn iter(&self) -> impl Iterator<Item = ColumnDefault> + '_ {
        self.by_oid
            .iter()
            .map(|(&oid, &(table_oid, column_number))| ColumnDefault {
                oid,
                table_oid,
                column_number,
            })
    }

    /// The default with the oid `oid`.
    pub(crate) fn get(&self, oid: i64) -> Option<ColumnDefault> {
        let &(table_oid, column_number) = self.by_oid.get(&oid)?;
        Some(ColumnDefault {
            oid,
            table_oid,
            column_number,
        })
    }

    /// The defaults of the table with the oid `table_oid`, in the order of
    /// their columns.
    fn of_table(&self, table_oid: i64) -> impl Iterator<Item = ColumnDefault> + '_ {
        self.by_column
            .range((table_oid, i64::MIN)..=(table_oid, i64::MAX))
            .map(|(&(table_oid, column_number), &oid)| ColumnDefault {
                oid,
                table_oid,
                column_number,
            })
    }

    /// Adds `default`. False when its oid or its column already has one.
    fn add(&mut self, default: ColumnDefault) -> bool {
        let column = (default.table_oid, default.column_number);
        if self.by_oid.contains_key(&default.oid) || self.by_column.contains_key(&column) {
            return false;
        }
        self.by_oid.insert(default.oid, column);
        self.by_column.insert(column, default.oid);
        true
    }

    fn remove(&mut self, oid: i64) {
        if let Some(column) = self.by_oid.remove(&oid) {
            self.by_column.remove(&column);
        }
    }
}

/// The table with the oid `table_oid` when it is a user table of `schema`
/// that can have defaults.
pub(crate) fn default_table(
    schema: &Schema,
    classes: &ClassCatalog,
    table_oid: i64,
) -> Option<Arc<BTreeTable>> {
    let class = classes.get_by_oid(table_oid)?;
    if class.relkind != RelationKind::Table || class.oid < crate::oids::FIRST_NORMAL_OBJECT_ID {
        return None;
    }
    schema.get_btree_table(class.relnamespace, class.engine_name.as_deref()?)
}

/// The expression of `column` that has a row in `pg_attrdef`: its default,
/// or the expression of a stored generated column. None for a column
/// without one, and for an identity column.
pub(crate) fn stored_default(column: &Column) -> Option<&ast::Expr> {
    if column.identity.is_some() {
        return None;
    }
    match (&column.default, column.generated_type()) {
        (Some(default), _) => Some(default),
        (None, GeneratedType::Stored { expr, .. }) => Some(expr),
        (None, _) => None,
    }
}

/// The oid of the default that `stored`, a value of `adbin`, names. None
/// when `stored` is not the stored form of a default.
pub(crate) fn default_reference(stored: &str) -> Option<i64> {
    let stored: StoredDefault = serde_json::from_str(stored).ok()?;
    Some(stored.adbin)
}

/// The query that reads the rows of the stored table of `pg_attrdef`, or
/// None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgAttrdef::NAME)
        .then(|| format!("SELECT oid, adrelid, adnum, adbin FROM {}", PgAttrdef::NAME))
}

/// The defaults of the schema state of `schema`, None when it is not
/// loaded.
pub(crate) fn column_defaults(schema: &Schema) -> Option<&ColumnDefaults> {
    schema_state(schema).map(|state| state.defaults.as_ref())
}

/// Emits the insert of a row for each column of `table` that has a default.
/// `table_oid_reg` holds the oid of the table, which the statement creates.
pub(crate) fn emit_new_table_defaults(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table_oid_reg: usize,
    table: &BTreeTable,
) -> Result<()> {
    let column_numbers: Vec<i64> = table
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, column)| stored_default(column).is_some())
        .map(|(position, _)| position as i64 + 1)
        .collect();
    if column_numbers.is_empty() {
        return Ok(());
    }
    let writer = open_writer(program, ctx.schema)?;
    for column_number in column_numbers {
        emit_new_default(program, ctx, &writer, table_oid_reg, column_number)?;
    }
    Ok(())
}

/// Emits the insert of the row of the default of the last column of
/// `table`, the column that the statement adds, when it has one.
/// `table_oid` is the oid of the table.
pub(crate) fn emit_added_column_default(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table_oid: i64,
    table: &BTreeTable,
) -> Result<()> {
    let columns = table.columns();
    let Some(column) = columns.last() else {
        return Ok(());
    };
    if stored_default(column).is_none() {
        return Ok(());
    }
    let writer = open_writer(program, ctx.schema)?;
    let table_oid_reg = program.alloc_register();
    program.emit_int(table_oid, table_oid_reg);
    emit_new_default(program, ctx, &writer, table_oid_reg, columns.len() as i64)
}

/// Emits the deletion of the rows of the defaults of the table with the
/// oid `table_oid`, which the statement drops.
pub(crate) fn emit_drop_table_defaults(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
) -> Result<()> {
    let defaults: Vec<ColumnDefault> = column_defaults(schema)
        .map(|defaults| defaults.of_table(table_oid).collect())
        .unwrap_or_default();
    if defaults.is_empty() {
        return Ok(());
    }
    let writer = open_writer(program, schema)?;
    for default in defaults {
        let row = seek_default(program, &writer, default.oid);
        writer.delete(program, &row);
    }
    emit_catalog_apply(program, DefaultsChange::TableDropped { table_oid }, vec![]);
    Ok(())
}

/// Emits the changes of the rows of the defaults of the table that the
/// statement of `column` drops a column of: the deletion of the row of that
/// column, and the new `adnum` of the later columns, which come one place
/// nearer to the start.
pub(crate) fn emit_dropped_column_defaults(
    program: &mut ProgramBuilder,
    schema: &Schema,
    column: &DropColumn<'_>,
) -> Result<()> {
    // An engine table has no row and no defaults.
    let Some(table_oid) = crate::classes::class_catalog(schema)
        .and_then(|classes| classes.get_by_name(column.namespace, column.name))
        .map(|class| class.oid)
    else {
        return Ok(());
    };
    let Some(table_before) = schema.get_btree_table(column.namespace, column.name) else {
        return Ok(());
    };
    // The first column whose name differs is the dropped one.
    let remaining = column.table.columns();
    let position = table_before
        .columns()
        .iter()
        .zip(remaining)
        .position(|(before, after)| before.name != after.name)
        .unwrap_or(remaining.len());
    let column_number = position as i64 + 1;
    let defaults: Vec<ColumnDefault> = column_defaults(schema)
        .map(|defaults| {
            defaults
                .of_table(table_oid)
                .filter(|default| default.column_number >= column_number)
                .collect()
        })
        .unwrap_or_default();
    if defaults.is_empty() {
        return Ok(());
    }
    let writer = open_writer(program, schema)?;
    // The defaults are in the order of their columns, so each new adnum is
    // free when the row gets it: the row of the dropped column goes first.
    for default in defaults {
        let row = seek_default(program, &writer, default.oid);
        if default.column_number == column_number {
            writer.delete(program, &row);
            continue;
        }
        writer.update(
            program,
            &row,
            &[ADNUM_COLUMN],
            Duplicates::Refuse,
            |program| {
                program.emit_int(default.column_number - 1, row.column(ADNUM_COLUMN));
            },
        );
    }
    emit_catalog_apply(
        program,
        DefaultsChange::ColumnDropped {
            table_oid,
            column_number,
        },
        vec![],
    );
    Ok(())
}

/// Fails with 0A000 when `ALTER COLUMN` changes the default or the
/// generation expression of column `old_name` of `table` of `namespace`,
/// or the column has one. The statement would have to write the rows of
/// `pg_attrdef`, and no statement of the frontend gets here with such a
/// change.
pub(crate) fn refuse_altered_default(
    schema: &Schema,
    namespace: turso_core::NamespaceId,
    table: &str,
    old_name: &str,
    definition: &ast::ColumnDefinition,
) -> Result<()> {
    let had_default = schema
        .get_btree_table(namespace, table)
        .and_then(|table| table.get_column(old_name).map(|(_, column)| column.clone()))
        .is_some_and(|column| stored_default(&column).is_some());
    let has_default = definition.constraints.iter().any(|constraint| {
        matches!(
            constraint.constraint,
            ast::ColumnConstraint::Default(_) | ast::ColumnConstraint::Generated { .. }
        )
    });
    if had_default || has_default {
        return Err(crate::error::not_supported(
            "ALTER COLUMN of a column with a default",
        ));
    }
    Ok(())
}

/// Emits the insert of the row of the default of column `column_number`
/// of the table whose oid is in `table_oid_reg`, with the next oid of the
/// database.
fn emit_new_default(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    writer: &CatalogWriter,
    table_oid_reg: usize,
    column_number: i64,
) -> Result<()> {
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::Copy {
        src_reg: table_oid_reg,
        dst_reg: row.column(ADRELID_COLUMN),
        extra_amount: 0,
    });
    program.emit_int(column_number, row.column(ADNUM_COLUMN));
    // The text is the JSON of a `StoredDefault` with the oid of the
    // default, which the statement only has in a register.
    let adbin = row.column(ADBIN_COLUMN);
    program.emit_insn(Insn::String8 {
        value: "{\"adbin\":".to_string(),
        dest: adbin,
    });
    program.emit_insn(Insn::Concat {
        lhs: adbin,
        rhs: row.rowid,
        dest: adbin,
    });
    let end_reg = program.emit_string8_new_reg("}".to_string());
    program.emit_insn(Insn::Concat {
        lhs: adbin,
        rhs: end_reg,
        dest: adbin,
    });
    writer.insert(program, &row);
    emit_catalog_apply(
        program,
        DefaultsChange::Created { column_number },
        vec![table_oid_reg, row.rowid],
    );
    Ok(())
}

/// Moves the table cursor of `writer` to the row of the default with the
/// oid `oid`, and reads it.
fn seek_default(program: &mut ProgramBuilder, writer: &CatalogWriter, oid: i64) -> RowRegs {
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    writer.seek_row(
        program,
        oid_reg,
        format!("{} has no row for the default {oid}", PgAttrdef::NAME),
    )
}

/// Opens the stored table of `pg_attrdef` for writing.
fn open_writer(program: &mut ProgramBuilder, schema: &Schema) -> Result<CatalogWriter> {
    CatalogWriter::open(program, schema, catalog::<PgAttrdef>())?.ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_READ_ONLY_SQL_TRANSACTION,
            format!("the database has no {} table", PgAttrdef::NAME),
            None,
        )
    })
}

/// A change of the rows of `pg_attrdef` that a statement wrote, which the
/// schema state follows.
#[derive(Debug)]
enum DefaultsChange {
    /// A new row for column `column_number`. The values are the oid of the
    /// table and the oid of the default.
    Created { column_number: i64 },
    /// The rows of the defaults of a dropped table are gone.
    TableDropped { table_oid: i64 },
    /// The row of the dropped column `column_number` is gone, and the
    /// columns after it have the number before theirs.
    ColumnDropped { table_oid: i64, column_number: i64 },
}

impl DefaultsChange {
    fn apply_to(&self, defaults: &mut ColumnDefaults, values: &[Value]) -> Result<()> {
        match *self {
            Self::Created { column_number } => {
                let [Value::Numeric(Numeric::Integer(table_oid)), Value::Numeric(Numeric::Integer(oid))] =
                    values
                else {
                    return Err(LimboError::InternalError(format!(
                        "a new default carries the oids of its table and itself, not {values:?}"
                    )));
                };
                let added = defaults.add(ColumnDefault {
                    oid: *oid,
                    table_oid: *table_oid,
                    column_number,
                });
                assert!(added, "the default {oid} is new");
            }
            Self::TableDropped { table_oid } => {
                let oids: Vec<i64> = defaults
                    .of_table(table_oid)
                    .map(|default| default.oid)
                    .collect();
                for oid in oids {
                    defaults.remove(oid);
                }
            }
            Self::ColumnDropped {
                table_oid,
                column_number,
            } => {
                let later: Vec<ColumnDefault> = defaults
                    .of_table(table_oid)
                    .filter(|default| default.column_number >= column_number)
                    .collect();
                for default in &later {
                    defaults.remove(default.oid);
                }
                for default in later {
                    if default.column_number > column_number {
                        defaults.add(ColumnDefault {
                            column_number: default.column_number - 1,
                            ..default
                        });
                    }
                }
            }
        }
        Ok(())
    }
}

impl CatalogApply for DefaultsChange {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            self.apply_to(Arc::make_mut(&mut state.defaults), values)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(oid: i64, table_oid: i64, column_number: i64, adbin: &str) -> Vec<Value> {
        vec![
            Value::from_i64(oid),
            Value::from_i64(table_oid),
            Value::from_i64(column_number),
            Value::build_text(adbin.to_string()),
        ]
    }

    #[test]
    fn a_stored_default_names_its_oid() {
        assert_eq!(default_reference(r#"{"adbin":16390}"#), Some(16390));
        for other in [
            "7",
            "{}",
            r#"{"adbin":"x"}"#,
            r#"{"adbin":1,"sql":"x"}"#,
            r#"{"indexprs":16390}"#,
            r#"{"indpred":16390}"#,
            r#"{"expr":"1","sql":"1"}"#,
        ] {
            assert_eq!(default_reference(other), None, "{other}");
        }
    }

    #[test]
    fn rows_read_back_as_the_defaults_of_their_columns() {
        let defaults = ColumnDefaults::from_rows(&[
            row(16392, 16384, 3, r#"{"adbin":16392}"#),
            row(16390, 16384, 1, r#"{"adbin":16390}"#),
        ])
        .unwrap();
        assert_eq!(
            defaults.iter().map(|d| d.oid).collect::<Vec<_>>(),
            [16390, 16392]
        );
        assert_eq!(
            defaults.get(16392),
            Some(ColumnDefault {
                oid: 16392,
                table_oid: 16384,
                column_number: 3
            })
        );
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        for invalid in [
            vec![row(16390, 16384, 1, r#"{"adbin":16391}"#)],
            vec![row(16390, 16384, 0, r#"{"adbin":16390}"#)],
            vec![row(0, 16384, 1, r#"{"adbin":0}"#)],
            vec![row(16390, 16384, 1, "7")],
            vec![
                row(16390, 16384, 1, r#"{"adbin":16390}"#),
                row(16391, 16384, 1, r#"{"adbin":16391}"#),
            ],
            vec![vec![Value::from_i64(16390)]],
        ] {
            assert!(
                matches!(
                    ColumnDefaults::from_rows(&invalid),
                    Err(LimboError::Corrupt(_))
                ),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn a_dropped_column_moves_the_later_defaults() {
        let mut defaults = ColumnDefaults::default();
        for (oid, column_number) in [(16390, 1), (16391, 2), (16392, 4)] {
            assert!(defaults.add(ColumnDefault {
                oid,
                table_oid: 16384,
                column_number,
            }));
        }
        assert!(defaults.add(ColumnDefault {
            oid: 16400,
            table_oid: 16395,
            column_number: 3,
        }));
        DefaultsChange::ColumnDropped {
            table_oid: 16384,
            column_number: 2,
        }
        .apply_to(&mut defaults, &[])
        .unwrap();
        let columns: Vec<(i64, i64, i64)> = defaults
            .iter()
            .map(|d| (d.oid, d.table_oid, d.column_number))
            .collect();
        assert_eq!(
            columns,
            [(16390, 16384, 1), (16392, 16384, 3), (16400, 16395, 3)]
        );
        DefaultsChange::TableDropped { table_oid: 16384 }
            .apply_to(&mut defaults, &[])
            .unwrap();
        assert_eq!(defaults.iter().map(|d| d.oid).collect::<Vec<_>>(), [16400]);
    }
}
