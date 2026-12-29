//! The rows of `pg_attrdef`: one for each column default and each
//! generation expression of a stored generated column of a user table.
//!
//! `pg_attrdef` is a catalog of [`crate::catalog_table`]. A statement that
//! gives a column a default inserts a row in its stored table with the next
//! oid of the database, and a statement that drops the column or its table
//! deletes the row. The load of the schema state reads the rows into
//! [`ColumnDefaults`] and checks them against the tables.
//!
//! A column has a row when it has a default or when it is a stored
//! generated column. An identity column has no row, as in PostgreSQL, where
//! the sequence of an identity column is not a default.
//!
//! `adnum` is the number of the column. It never changes, see
//! [`crate::attributes`].
//!
//! `adbin` holds the default itself. In PostgreSQL its type is
//! `pg_node_tree`: a text that only the server reads, and that `pg_get_expr`
//! prints as SQL. Here it holds the typed tree of the default
//! ([`NodeTree`]). The typed tree is the default after tursopg worked out
//! what each name and each operator in it means.
//!
//! The tree does not hold the name of a column. It holds the number of the
//! column. So when a column gets a new name, or when the table loses another
//! column, the tree stays the same and is still right.
//!
//! When the engine needs the default, it takes this tree
//! (`Catalog::stored_analysis`). The SQL text of the table has a second copy
//! of the default.
// FIXME(pg-stored-text): the SQL text of the table keeps its copy of the
// default for two reasons. First, the engine builds the columns of a table
// from that text. Second, while a statement adds or drops a column, the
// catalog has no tree that fits the table, and the engine then reads the
// default from the text. When the engine builds the columns from the catalog
// rows, remove the default from the SQL text.

use std::collections::BTreeMap;
use std::sync::Arc;

use turso_core::ast;
use turso_core::schema::{BTreeTable, Column, GeneratedType, RelationKind, Schema};
use turso_core::{
    CatalogApply, CmdContext, Insn, LimboError, NamespaceId, Numeric, ProgramBuilder, Result, Value,
};
use turso_pg_catalog::{CatalogTable, PgAttrdef};

use crate::attributes::{AttrNumber, ColumnNumbers};
use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, RowRegs};
use crate::classes::ClassCatalog;
use crate::depends::{self, Dependency, DependencyKind, ObjectAddress, Oid};
use crate::node_tree::NodeTree;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

const ADRELID_COLUMN: usize = 1;
const ADNUM_COLUMN: usize = 2;
const ADBIN_COLUMN: usize = 3;

/// A row of `pg_attrdef`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ColumnDefault {
    pub(crate) oid: i64,
    pub(crate) table_oid: i64,
    /// The number of the column.
    pub(crate) column_number: AttrNumber,
}

/// The rows of `pg_attrdef`, loaded as a part of the schema state.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnDefaults {
    /// The table and the column number of each default, by its oid.
    by_oid: BTreeMap<i64, (i64, AttrNumber)>,
    /// The oid of each default, by its table and its column number.
    by_column: BTreeMap<(i64, AttrNumber), i64>,
    /// The tree of each default. The key is the oid of the default. The tree
    /// comes from `adbin`.
    trees: BTreeMap<i64, Arc<NodeTree>>,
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
            if *oid < FIRST_NORMAL_OBJECT_ID || *table_oid < FIRST_NORMAL_OBJECT_ID {
                return Err(corrupt());
            }
            let tree = NodeTree::decode(adbin.as_str()).ok_or_else(corrupt)?;
            let column_number = AttrNumber::from_stored(*column_number).ok_or_else(corrupt)?;
            let default = ColumnDefault {
                oid: *oid,
                table_oid: *table_oid,
                column_number,
            };
            if !defaults.add(default, Arc::new(tree)) {
                return Err(corrupt());
            }
        }
        Ok(defaults)
    }

    /// Checks that each default is the default of a column of a user table
    /// of `schema`, and that each column of such a table that has a default
    /// has a row. Stored rows are input from disk, so a difference is
    /// corruption.
    pub(crate) fn check(&self, schema: &Schema, classes: &ClassCatalog) -> Result<()> {
        for default in self.iter() {
            let table = default_table(schema, classes, default.table_oid);
            let columns = classes
                .get_by_oid(default.table_oid)
                .map(|class| &class.columns);
            if table
                .as_deref()
                .zip(columns)
                .and_then(|(table, columns)| {
                    default_expression(table, columns, default.column_number)
                })
                .is_none()
            {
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
            for column_number in default_column_numbers(&table, &class.columns) {
                if !self.by_column.contains_key(&(class.oid, column_number)) {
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

    /// The tree of the default that has the oid `oid`.
    pub(crate) fn tree(&self, oid: i64) -> Option<Arc<NodeTree>> {
        self.trees.get(&oid).cloned()
    }

    /// The tree of the default of one column. `table_oid` says which table,
    /// and `column_number` says which column.
    pub(crate) fn tree_of_column(
        &self,
        table_oid: i64,
        column_number: AttrNumber,
    ) -> Option<Arc<NodeTree>> {
        self.tree(*self.by_column.get(&(table_oid, column_number))?)
    }

    /// The defaults of the table with the oid `table_oid`, in the order of
    /// their columns.
    fn of_table(&self, table_oid: i64) -> impl Iterator<Item = ColumnDefault> + '_ {
        self.by_column
            .range((table_oid, AttrNumber::FIRST)..(table_oid + 1, AttrNumber::FIRST))
            .map(|(&(table_oid, column_number), &oid)| ColumnDefault {
                oid,
                table_oid,
                column_number,
            })
    }

    /// Adds `default` and its tree. It adds nothing and returns false when
    /// there is already a default with the same oid or for the same column.
    fn add(&mut self, default: ColumnDefault, tree: Arc<NodeTree>) -> bool {
        let column = (default.table_oid, default.column_number);
        if self.by_oid.contains_key(&default.oid) || self.by_column.contains_key(&column) {
            return false;
        }
        self.by_oid.insert(default.oid, column);
        self.by_column.insert(column, default.oid);
        self.trees.insert(default.oid, tree);
        true
    }

    fn remove(&mut self, oid: i64) {
        if let Some(column) = self.by_oid.remove(&oid) {
            self.by_column.remove(&column);
            self.trees.remove(&oid);
        }
    }
}

/// The columns of `pg_attrdef` that the schema state reads, in the order in
/// which [`ColumnDefaults::from_rows`] gets them.
pub(crate) const LOADED_COLUMNS: [&str; 4] = ["oid", "adrelid", "adnum", "adbin"];

/// The query that reads the rows of the stored table of `pg_attrdef`, or
/// None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgAttrdef::NAME)
        .then(|| {
            format!(
                "SELECT {} FROM {}",
                LOADED_COLUMNS.join(", "),
                PgAttrdef::NAME
            )
        })
}

/// The defaults of the schema state of `schema`, None when it is not
/// loaded.
pub(crate) fn column_defaults(schema: &Schema) -> Option<&ColumnDefaults> {
    schema_state(schema).map(|state| state.defaults.as_ref())
}

/// Emits an insert for each column with a default of the new `table`. `table_oid_reg` holds
/// the table's oid.
pub(crate) fn emit_new_table_defaults(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table_oid_reg: usize,
    namespace: NamespaceId,
    table: &BTreeTable,
    columns: &ColumnNumbers,
) -> Result<()> {
    let mut column_numbers = default_column_numbers(table, columns).peekable();
    if column_numbers.peek().is_none() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgAttrdef>())?;
    for column_number in column_numbers {
        emit_new_default(
            program,
            ctx,
            &writer,
            table_oid_reg,
            namespace,
            (table, columns),
            column_number,
        )?;
    }
    Ok(())
}

/// Emits the insert of the row of the default that the statement gives to the column
/// `column_number` of `table`, when it has one. `table_oid` is the oid of a table of
/// `namespace`.
pub(crate) fn emit_new_column_default(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table_oid: i64,
    namespace: NamespaceId,
    table: &BTreeTable,
    columns: &ColumnNumbers,
    column_number: AttrNumber,
) -> Result<()> {
    if default_expression(table, columns, column_number).is_none() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgAttrdef>())?;
    let table_oid_reg = program.alloc_register();
    program.emit_int(table_oid, table_oid_reg);
    emit_new_default(
        program,
        ctx,
        &writer,
        table_oid_reg,
        namespace,
        (table, columns),
        column_number,
    )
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
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttrdef>())?;
    let oids: Vec<i64> = defaults.iter().map(|default| default.oid).collect();
    for default in defaults {
        let row = seek_default(program, &writer, default.oid);
        writer.delete(program, &row);
    }
    emit_delete_default_dependencies(program, schema, &oids)?;
    emit_catalog_apply(program, DefaultsChange::TableDropped { table_oid }, vec![]);
    Ok(())
}

/// Emits the deletion of the row of the default of the column
/// `column_number` of the table with the oid `table_oid`, which the statement
/// drops.
pub(crate) fn emit_dropped_column_default(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    column_number: AttrNumber,
) -> Result<()> {
    let default = column_defaults(schema).and_then(|defaults| {
        defaults
            .of_table(table_oid)
            .find(|default| default.column_number == column_number)
    });
    let Some(ColumnDefault { oid, .. }) = default else {
        return Ok(());
    };
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttrdef>())?;
    let row = seek_default(program, &writer, oid);
    writer.delete(program, &row);
    emit_delete_default_dependencies(program, schema, &[oid])?;
    emit_catalog_apply(program, DefaultsChange::Dropped { oid }, vec![]);
    Ok(())
}

/// Asserts that `ALTER COLUMN` does not give a new definition to a column
/// that has a row in `pg_attrdef`, and that the new definition does not
/// give the column one. The command does not write the rows of
/// `pg_attrdef`. No statement of the PostgreSQL frontend gets here with
/// such a change: the translator refuses `ALTER COLUMN ... TYPE`, and
/// `SET/DROP DEFAULT` is a [`turso_core::ChangeColumn`].
pub(crate) fn assert_default_is_not_altered(
    schema: &Schema,
    namespace: NamespaceId,
    table: &str,
    old_name: &str,
    definition: &ast::ColumnDefinition,
) {
    let had_default = schema
        .get_btree_table(namespace, table)
        .is_some_and(|table| {
            table
                .get_column(old_name)
                .is_some_and(|(_, column)| stored_default(column).is_some())
        });
    let has_default = definition.constraints.iter().any(|constraint| {
        matches!(
            constraint.constraint,
            ast::ColumnConstraint::Default(_) | ast::ColumnConstraint::Generated { .. }
        )
    });
    turso_core::turso_assert!(
        !had_default && !has_default,
        "the translator refuses ALTER COLUMN of a column with a default"
    );
}

/// The table with the oid `table_oid` when it is a user table of `schema`,
/// which is a table that can have rows in `pg_attrdef`.
pub(crate) fn default_table(
    schema: &Schema,
    classes: &ClassCatalog,
    table_oid: i64,
) -> Option<Arc<BTreeTable>> {
    let class = classes.get_by_oid(table_oid)?;
    if class.relkind != RelationKind::Table || class.oid < FIRST_NORMAL_OBJECT_ID {
        return None;
    }
    schema.get_btree_table(class.relnamespace, class.engine_name.as_deref()?)
}

/// The expression of the column `column_number` of `table` that has a row
/// in `pg_attrdef`. `columns` has the numbers of the columns of `table`. None when `table`
/// has no such column, or the column has no such expression.
pub(crate) fn default_expression<'a>(
    table: &'a BTreeTable,
    columns: &ColumnNumbers,
    column_number: AttrNumber,
) -> Option<&'a ast::Expr> {
    stored_default(&table.columns()[columns.position(column_number)?])
}

/// The numbers of the columns of `table` that have a row in `pg_attrdef`,
/// in order. `columns` has the numbers of the columns of `table`.
fn default_column_numbers<'a>(
    table: &'a BTreeTable,
    columns: &'a ColumnNumbers,
) -> impl Iterator<Item = AttrNumber> + 'a {
    table
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, column)| stored_default(column).is_some())
        .map(|(position, _)| columns.number(position))
}

/// The expression of `column` that has a row in `pg_attrdef`: its default,
/// or the expression of a stored generated column. None for a column
/// without one, and for an identity column.
fn stored_default(column: &Column) -> Option<&ast::Expr> {
    if column.identity.is_some() {
        return None;
    }
    match (&column.default, column.generated_type()) {
        (Some(default), _) => Some(default),
        (None, GeneratedType::Stored { expr, .. }) => Some(expr),
        (None, _) => None,
    }
}

/// Emits the deletion of the rows of pg_depend of the defaults with the
/// oids `oids`.
fn emit_delete_default_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oids: &[i64],
) -> Result<()> {
    depends::emit_delete_dependencies_of(program, schema, i64::from(PgAttrdef::OID), oids)
}

/// Emits the insert of the row of the default of column `column_number`
/// of `table`, whose oid is in `table_oid_reg`, with the next oid of the
/// database, and of the rows of the default in pg_depend: the default
/// depends on its column and on each relation that it names.
fn emit_new_default(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    writer: &CatalogWriter,
    table_oid_reg: usize,
    namespace: NamespaceId,
    (table, columns): (&BTreeTable, &ColumnNumbers),
    column_number: AttrNumber,
) -> Result<()> {
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::Copy {
        src_reg: table_oid_reg,
        dst_reg: row.column(ADRELID_COLUMN),
        extra_amount: 0,
    });
    program.emit_int(column_number.stored(), row.column(ADNUM_COLUMN));
    let tree = Arc::new(crate::catalog::default_tree(
        ctx,
        namespace,
        table,
        columns,
        column_number,
    )?);
    program.emit_insn(Insn::String8 {
        value: tree.encode()?,
        dest: row.column(ADBIN_COLUMN),
    });
    writer.insert(program, &row);
    let address = ObjectAddress::column_default(Oid::Register(row.rowid));
    let table_oid = Oid::Register(table_oid_reg);
    // The expression of a generated column is a part of its column.
    let position = columns
        .position(column_number)
        .expect("the column of a new default exists");
    let generated = table.columns()[position].default.is_none();
    let of_column = Dependency {
        dependent: address,
        referenced: ObjectAddress::column(table_oid, column_number),
        kind: if generated {
            DependencyKind::Internal
        } else {
            DependencyKind::Auto
        },
    };
    let uses =
        depends::ExpressionUses::of(&tree).dependencies(address, table_oid, DependencyKind::Normal);
    depends::emit_dependencies(program, ctx.schema, std::iter::once(of_column).chain(uses))?;
    emit_catalog_apply(
        program,
        DefaultsChange::Created {
            column_number,
            tree,
        },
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

/// A change of the rows of `pg_attrdef` that a statement wrote, which the
/// schema state follows.
#[derive(Debug)]
enum DefaultsChange {
    /// A statement wrote a new row: the column `column_number` has the
    /// default `tree`. The two values of the change are the oid of the table
    /// and the oid of the default.
    Created {
        column_number: AttrNumber,
        tree: Arc<NodeTree>,
    },
    /// The rows of the defaults of a dropped table are gone.
    TableDropped { table_oid: i64 },
    /// The row of the default `oid` is gone.
    Dropped { oid: i64 },
}

impl DefaultsChange {
    fn apply_to(&self, defaults: &mut ColumnDefaults, values: &[Value]) -> Result<()> {
        match self {
            Self::Created {
                column_number,
                tree,
            } => {
                let [Value::Numeric(Numeric::Integer(table_oid)), Value::Numeric(Numeric::Integer(oid))] =
                    values
                else {
                    return Err(LimboError::InternalError(format!(
                        "a new default carries the oids of its table and itself, not {values:?}"
                    )));
                };
                let default = ColumnDefault {
                    oid: *oid,
                    table_oid: *table_oid,
                    column_number: *column_number,
                };
                let added = defaults.add(default, tree.clone());
                assert!(added, "the default {oid} is new");
            }
            Self::TableDropped { table_oid } => {
                let oids: Vec<i64> = defaults
                    .of_table(*table_oid)
                    .map(|default| default.oid)
                    .collect();
                for oid in oids {
                    defaults.remove(oid);
                }
            }
            Self::Dropped { oid } => defaults.remove(*oid),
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

    fn number(stored: i64) -> AttrNumber {
        AttrNumber::from_stored(stored).unwrap()
    }

    /// A small tree for the tests. It reads no column.
    fn tree() -> Arc<NodeTree> {
        let analyzed = ast::Expr::Parenthesized(vec![]);
        Arc::new(NodeTree::of_analyzed(analyzed, &[], &ColumnNumbers::default()).unwrap())
    }

    /// The text that `adbin` holds for [tree].
    fn adbin() -> String {
        tree().encode().unwrap()
    }

    fn row(oid: i64, table_oid: i64, column_number: i64, adbin: &str) -> Vec<Value> {
        vec![
            Value::from_i64(oid),
            Value::from_i64(table_oid),
            Value::from_i64(column_number),
            Value::build_text(adbin.to_string()),
        ]
    }

    #[test]
    fn rows_read_back_as_the_defaults_of_their_columns() {
        let defaults = ColumnDefaults::from_rows(&[
            row(16392, 16384, 3, &adbin()),
            row(16390, 16384, 1, &adbin()),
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
                column_number: number(3)
            })
        );
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        for invalid in [
            // An old `adbin` held only the oid of the default. That is not a tree.
            vec![row(16390, 16384, 1, r#"{"adbin":16390}"#)],
            vec![row(16390, 16384, 0, &adbin())],
            vec![row(0, 16384, 1, &adbin())],
            // An oid below the first oid of a user object.
            vec![row(100, 16384, 1, &adbin())],
            vec![row(16390, 2604, 1, &adbin())],
            vec![row(16390, 16384, 1, "7")],
            vec![
                row(16390, 16384, 1, &adbin()),
                row(16391, 16384, 1, &adbin()),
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
    fn a_created_default_has_the_oids_it_reads_back() {
        let mut defaults = ColumnDefaults::default();
        let created = DefaultsChange::Created {
            column_number: number(2),
            tree: tree(),
        };
        created
            .apply_to(
                &mut defaults,
                &[Value::from_i64(16384), Value::from_i64(16390)],
            )
            .unwrap();
        assert_eq!(
            defaults.of_table(16384).collect::<Vec<_>>(),
            [ColumnDefault {
                oid: 16390,
                table_oid: 16384,
                column_number: number(2)
            }]
        );
        assert!(matches!(
            created.apply_to(&mut defaults, &[Value::from_i64(16384)]),
            Err(LimboError::InternalError(_))
        ));
    }

    #[test]
    fn a_dropped_column_keeps_the_numbers_of_the_later_defaults() {
        let mut defaults = ColumnDefaults::default();
        for (oid, column_number) in [(16390, 1), (16391, 2), (16392, 4)] {
            let default = ColumnDefault {
                oid,
                table_oid: 16384,
                column_number: number(column_number),
            };
            assert!(defaults.add(default, tree()));
        }
        let default = ColumnDefault {
            oid: 16400,
            table_oid: 16395,
            column_number: number(3),
        };
        assert!(defaults.add(default, tree()));
        DefaultsChange::Dropped { oid: 16391 }
            .apply_to(&mut defaults, &[])
            .unwrap();
        let columns: Vec<(i64, i64, i64)> = defaults
            .iter()
            .map(|d| (d.oid, d.table_oid, d.column_number.stored()))
            .collect();
        assert_eq!(
            columns,
            [(16390, 16384, 1), (16392, 16384, 4), (16400, 16395, 3)]
        );
        DefaultsChange::TableDropped { table_oid: 16384 }
            .apply_to(&mut defaults, &[])
            .unwrap();
        assert_eq!(defaults.iter().map(|d| d.oid).collect::<Vec<_>>(), [16400]);
    }
}
