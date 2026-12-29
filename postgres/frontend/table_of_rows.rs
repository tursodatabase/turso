//! Makes a table of the engine from the rows of the catalog.
//!
//! A table of a user has two descriptions in a database file:
//!
//! - The SQL text of its CREATE TABLE statement, in `sqlite_schema`.
//! - The rows of the catalog: `pg_class` for the table, `pg_attribute` for
//!   its columns, `pg_attrdef` for the defaults, and `pg_constraint` for the
//!   constraints.
//!
//! The engine builds the table from the text. This module builds the same
//! table from the rows ([`CatalogRows::table`]), as PostgreSQL does. It makes
//! the syntax tree of a CREATE TABLE statement from the rows, and gives it
//! to the code of the engine that makes a table from such a tree. So the
//! rules of the engine for a table are in one place.
// FIXME(pg-stored-text): the engine does not use the table of the rows yet.
// The load of the schema state only compares it with the table of the text
// ([`CatalogRows::check_tables`]), in a debug build. The comparison shows
// what the rows do not say yet.
// [`BTreeTable::differences_from_table_of_text`] lists those parts. When the
// rows say all of it, build the tables from the rows and remove the text.

use std::collections::BTreeMap;

use turso_core::ast;
use turso_core::schema::{BTreeTable, ColumnTyping, Schema};
use turso_core::{LimboError, Result};
use turso_pg_catalog::{CatalogTable, PgClass};

use crate::attrdefs::ColumnDefaults;
use crate::attributes::{AttrNumber, ColumnValue, StoredColumns};
use turso_core::schema::RelationKind;

use crate::classes::{ClassCatalog, RelationClass};
use crate::constraints::ConstraintCatalog;
use crate::typer::PgTyper;

/// The rows of the catalog that describe the tables of a database.
pub(crate) struct CatalogRows<'a> {
    pub(crate) classes: &'a ClassCatalog,
    /// The rows of the columns of each relation, by the oid of the
    /// relation.
    pub(crate) columns: &'a BTreeMap<i64, StoredColumns>,
    pub(crate) defaults: &'a ColumnDefaults,
    pub(crate) constraints: &'a ConstraintCatalog,
}

impl CatalogRows<'_> {
    /// The table `class`, made from its rows. `root_page` is the root page
    /// of its B-tree, which only `sqlite_schema` has. `schema` gives the
    /// names of the schemas, and `typer` the types.
    fn table(
        &self,
        schema: &Schema,
        typer: &PgTyper,
        class: &RelationClass,
        root_page: i64,
    ) -> Result<BTreeTable> {
        let corrupt = |what: &str| {
            LimboError::Corrupt(format!(
                "the rows of the table \"{}\" do not make a table: {what}",
                class.relname
            ))
        };
        let no_columns = StoredColumns::default();
        let stored = self.columns.get(&class.oid).unwrap_or(&no_columns);
        let mut columns = Vec::new();
        for (attribute, number) in stored.attributes().iter().zip(stored.numbers.numbers()) {
            let tree = || {
                self.defaults
                    .tree_of_column(class.oid, number)
                    .and_then(|tree| tree.analyzed(&stored.numbers))
                    .ok_or_else(|| corrupt("a column has no default in pg_attrdef"))
            };
            let value = if attribute.generated {
                ColumnValue::Generated(tree()?)
            } else if attribute.identity.is_some() {
                // The sequence of an identity column is not a default in
                // PostgreSQL, so pg_attrdef has no row for it. The engine
                // gets the next value as it does for a serial column.
                let sequence = self
                    .classes
                    .identity_sequence_of_column(class.oid, number)
                    .ok_or_else(|| corrupt("an identity column has no sequence"))?;
                ColumnValue::Default(turso_pg_parser::translator::nextval_of_sequence(
                    crate::catalog::schema_name_of(schema, sequence.relnamespace),
                    &sequence.relname,
                ))
            } else if attribute.has_default() {
                ColumnValue::Default(tree()?)
            } else {
                ColumnValue::None
            };
            columns.push(attribute.column_definition(typer.typer(), value)?);
        }
        let column_name = |table_oid: i64, number: AttrNumber| {
            let stored = self.columns.get(&table_oid)?;
            let position = stored.numbers.position(number)?;
            Some(stored.attributes()[position].name.clone())
        };
        let constraints = self
            .constraints
            .table_constraints(class, self.classes, &column_name)?;
        // The rows have the id of the type of each column, so the engine looks
        // up no type name.
        let types: Vec<ast::ValueType> = stored
            .attributes()
            .iter()
            .map(|attribute| attribute.ty)
            .collect();
        let body = ast::CreateTableBody::ColumnsAndConstraints {
            columns,
            constraints,
            options: ast::TableOptions::empty(),
        };
        let name = ast::QualifiedName {
            namespace: None,
            name: ast::Name::exact(class.relname.clone()),
            alias: None,
        };
        BTreeTable::from_create_table_ast(
            &name,
            &body,
            root_page,
            true,
            crate::identifiers::PostgresIdentRules::get(),
            ColumnTyping {
                typer: Some(typer),
                search_order: &[],
                usage_role: &turso_core::UsageRole::none(),
                column_types: Some(&types),
            },
        )
    }

    /// Fails when a table of `schema`, which the engine made from the text,
    /// is not the table that its rows make. The text and the rows are two
    /// copies of a table, so a difference is corruption.
    pub(crate) fn check_tables(&self, schema: &Schema, typer: &PgTyper) -> Result<()> {
        for class in self.classes.classes() {
            // A catalog of PostgreSQL has no rows in the file: the binary
            // has them.
            if class.relkind != RelationKind::Table
                || class.oid < crate::oids::FIRST_NORMAL_OBJECT_ID
            {
                continue;
            }
            let Some(of_text) = schema.get_btree_table(class.relnamespace, &class.relname) else {
                continue;
            };
            let of_rows = self.table(schema, typer, class, of_text.root_page)?;
            let differences = of_rows.differences_from_table_of_text(&of_text);
            if !differences.is_empty() {
                return Err(LimboError::Corrupt(format!(
                    "the rows of {} and of the other catalogs do not make the table \"{}\" \
                     that its text makes: {}",
                    PgClass::NAME,
                    class.relname,
                    differences.join("; ")
                )));
            }
        }
        Ok(())
    }
}
