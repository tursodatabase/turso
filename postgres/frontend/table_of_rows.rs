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
//!
//! A load of the schema reads the rows of these catalogs before it builds
//! the tables of the users ([`RowsOfTables::of_state_rows`]). Then the catalog
//! of PostgreSQL makes each table of a user from its rows, and takes only
//! the root page of the table from `sqlite_schema`.
// FIXME(pg-stored-text): two paths still make a table from its text, because
// they do not have all rows of the catalogs in memory:
//
// - The statement that makes or changes a table. It writes the rows with
//   its bytecode, and the engine reads the row of `sqlite_schema` again.
//   ALTER TABLE also changes the text and reads it again.
// - The recovery of the logical log of MVCC, which gets only the rows that
//   a transaction changed.
//
// So a table keeps its text ([`BTreeTable::dialect_sql`]). In a debug build,
// the load compares the table of the rows with the table of the text
// ([`RowsOfTables::check_tables`]). When the two paths make their tables from
// the rows, remove the text.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use turso_core::ast;
use turso_core::dialect::SchemaStateRow;
use turso_core::schema::{BTreeTable, ColumnTyping, RelationKind, Schema};
use turso_core::{LimboError, NamespaceId, Result, Value};
use turso_pg_catalog::{
    column_position, CatalogTable, PgAttrdef, PgAttribute, PgClass, PgConstraint, PgDepend,
};

use crate::attrdefs::ColumnDefaults;
use crate::attributes::{AttrNumber, ColumnValue, StoredColumns};
use crate::constraints::ConstraintCatalog;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::typer::PgTyper;

/// The catalogs whose rows describe the tables of the users. A load reads
/// them before it builds those tables.
const TABLES: [&str; 5] = [
    PgClass::NAME,
    PgAttribute::NAME,
    PgAttrdef::NAME,
    PgConstraint::NAME,
    PgDepend::NAME,
];

/// What the row of a relation in `pg_class` says, as far as a table needs
/// it.
#[derive(Debug)]
struct Relation {
    name: String,
    namespace: NamespaceId,
    kind: RelationKind,
    /// For the index of a PRIMARY KEY or UNIQUE constraint: the number of
    /// its automatic index in the schema. 0 for any other relation. It is
    /// `relfilenode` of the row.
    automatic_index_number: u32,
}

/// The rows of the catalog that describe the tables of a database.
#[derive(Debug, Default)]
pub(crate) struct RowsOfTables {
    /// The rows of the catalogs of [`TABLES`] as the file has them, by the
    /// catalog and the rowid. The other fields are made from them. They
    /// stay here so that the changes of a transaction of the logical log
    /// can be applied ([`RowsOfTables::with_changed_rows`]).
    stored: BTreeMap<(&'static str, i64), Arc<Vec<Value>>>,
    /// The relations, by oid: `pg_class`.
    relations: BTreeMap<i64, Relation>,
    oids_by_name: HashMap<(NamespaceId, String), i64>,
    /// The rows of the columns of each relation, by the oid of the
    /// relation: `pg_attribute`.
    columns: BTreeMap<i64, StoredColumns>,
    /// `pg_attrdef`.
    defaults: ColumnDefaults,
    /// `pg_constraint`.
    constraints: ConstraintCatalog,
    /// The oid of the sequence of an identity column, by the oid of the
    /// table and the number of the column: `pg_depend`.
    identity_sequences: HashMap<(i64, AttrNumber), i64>,
}

impl RowsOfTables {
    /// These rows after the changes of `rows`: a row with values replaces
    /// the row with its rowid, and a row without values deletes it. A
    /// transaction of the logical log gives the rows that it changed, and a
    /// new schema gives all rows.
    pub(crate) fn with_changed_rows(&self, rows: &[SchemaStateRow]) -> Result<Self> {
        let mut stored = self.stored.clone();
        for row in rows.iter().filter(|row| TABLES.contains(&row.table)) {
            match &row.values {
                Some(values) => stored.insert((row.table, row.rowid), Arc::new(values.clone())),
                None => stored.remove(&(row.table, row.rowid)),
            };
        }
        Self::of_stored_rows(stored)
    }

    /// The description of the tables that the rows `stored` give.
    fn of_stored_rows(stored: BTreeMap<(&'static str, i64), Arc<Vec<Value>>>) -> Result<Self> {
        let rows = &stored;
        let mut relations = BTreeMap::new();
        let mut oids_by_name = HashMap::new();
        for row in loaded(
            rows,
            PgClass::NAME,
            PgClass::COLUMNS,
            &["oid", "relname", "relnamespace", "relkind", "relfilenode"],
        ) {
            let corrupt =
                || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgClass::NAME));
            let [oid, Value::Text(name), namespace, Value::Text(kind), index_number] = &row[..]
            else {
                return Err(corrupt());
            };
            let oid = oid.as_int().ok_or_else(corrupt)?;
            let namespace = namespace
                .as_int()
                .and_then(crate::classes::stored_namespace)
                .ok_or_else(corrupt)?;
            let kind =
                crate::classes::relation_kind_of_letter(kind.as_str()).ok_or_else(corrupt)?;
            let automatic_index_number = index_number
                .as_int()
                .and_then(|number| u32::try_from(number).ok())
                .ok_or_else(corrupt)?;
            oids_by_name.insert((namespace, name.as_str().to_string()), oid);
            relations.insert(
                oid,
                Relation {
                    name: name.as_str().to_string(),
                    namespace,
                    kind,
                    automatic_index_number,
                },
            );
        }
        let mut attributes = loaded(
            rows,
            PgAttribute::NAME,
            PgAttribute::COLUMNS,
            &crate::attributes::LOADED_COLUMNS,
        );
        // The order of the key of the table: the relation, then the number.
        attributes.sort_by_key(|row| (row[0].as_int(), row[1].as_int()));
        let columns = crate::attributes::columns_of_relations(&attributes, None)?;
        let defaults = ColumnDefaults::from_rows(&loaded(
            rows,
            PgAttrdef::NAME,
            PgAttrdef::COLUMNS,
            &crate::attrdefs::LOADED_COLUMNS,
        ))?;
        let type_oid = column_position(PgConstraint::COLUMNS, "contypid");
        // A constraint of a domain has the oid of the domain here, and is not
        // a constraint of a table.
        let of_tables: BTreeMap<(&'static str, i64), Arc<Vec<Value>>> = rows
            .iter()
            .filter(|((table, _), values)| {
                *table == PgConstraint::NAME
                    && values.get(type_oid).and_then(Value::as_int) == Some(0)
            })
            .map(|(key, values)| (*key, values.clone()))
            .collect();
        let constraints = ConstraintCatalog::from_rows(&loaded(
            &of_tables,
            PgConstraint::NAME,
            PgConstraint::COLUMNS,
            &crate::constraints::LOADED_COLUMNS,
        ))?;

        let mut identity_sequences = HashMap::new();
        let class = crate::depends::PG_CLASS_OID;
        for row in loaded(
            rows,
            PgDepend::NAME,
            PgDepend::COLUMNS,
            &[
                "classid",
                "refclassid",
                "objid",
                "objsubid",
                "refobjid",
                "refobjsubid",
                "deptype",
            ],
        ) {
            // The rows that say that a relation depends on a column of a
            // table, as [`crate::depends::schema_state_query`] reads them.
            if row[0].as_int() != Some(class)
                || row[1].as_int() != Some(class)
                || row[5].as_int().is_none_or(|column| column <= 0)
            {
                continue;
            }
            let (relation, owner) = crate::depends::relation_and_owner(&row[2..])?;
            let is_sequence = relations
                .get(&relation)
                .is_some_and(|relation| relation.kind == RelationKind::Sequence);
            // A column can own more sequences, from `ALTER SEQUENCE ...
            // OWNED BY`. Only the sequence of the identity has an internal
            // dependency on the column.
            if is_sequence && owner.kind == crate::depends::DependencyKind::Internal {
                identity_sequences.insert((owner.table_oid, owner.column_number), relation);
            }
        }
        Ok(Self {
            stored,
            relations,
            oids_by_name,
            columns,
            defaults,
            constraints,
            identity_sequences,
        })
    }

    /// The oid of the table of a user with the name `name` in `namespace`.
    /// None for another relation, and for a catalog of PostgreSQL, which has
    /// no rows in the file.
    pub(crate) fn table_oid(&self, namespace: NamespaceId, name: &str) -> Option<i64> {
        let oid = *self.oids_by_name.get(&(namespace, name.to_string()))?;
        let is_table = self.relations.get(&oid)?.kind == RelationKind::Table;
        (is_table && oid >= FIRST_NORMAL_OBJECT_ID).then_some(oid)
    }

    /// The table with the oid `oid`, made from its rows. `stored_name` is
    /// the name that `sqlite_schema` has for it, and `root_page` is the
    /// root page of its B-tree, which only `sqlite_schema` has. `typer` has
    /// the types, and `schema_name` gives the name of a schema.
    pub(crate) fn table(
        &self,
        typer: &PgTyper,
        schema_name: &dyn Fn(NamespaceId) -> Option<String>,
        oid: i64,
        stored_name: &str,
        root_page: i64,
    ) -> Result<BTreeTable> {
        let corrupt = |what: &str| {
            LimboError::Corrupt(format!(
                "the rows of the table \"{stored_name}\" do not make a table: {what}"
            ))
        };
        let no_columns = StoredColumns::default();
        let stored = self.columns.get(&oid).unwrap_or(&no_columns);
        let mut columns = Vec::new();
        for (attribute, number) in stored.attributes().iter().zip(stored.numbers.numbers()) {
            let tree = || {
                self.defaults
                    .tree_of_column(oid, number)
                    .and_then(|tree| tree.analyzed(&stored.numbers))
                    .ok_or_else(|| {
                        LimboError::Corrupt(format!(
                            "{} has no row for the default of column {number} of \"{}\"",
                            PgAttrdef::NAME,
                            turso_core::namespace::demangle_name(true, stored_name).1
                        ))
                    })
            };
            let value = if attribute.generated {
                ColumnValue::Generated(tree()?)
            } else if attribute.identity.is_some() {
                // The sequence of an identity column is not a default in
                // PostgreSQL, so pg_attrdef has no row for it. The engine
                // gets the next value as it does for a serial column.
                let sequence = self
                    .identity_sequences
                    .get(&(oid, number))
                    .and_then(|sequence| self.relations.get(sequence))
                    .ok_or_else(|| corrupt("an identity column has no sequence"))?;
                let schema = schema_name(sequence.namespace)
                    .ok_or_else(|| corrupt("the schema of a sequence has no name"))?;
                ColumnValue::Default(turso_pg_parser::translator::nextval_of_sequence(
                    &schema,
                    &sequence.name,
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
        let stored_name_of = |table_oid: i64| {
            let relation = self.relations.get(&table_oid)?;
            Some(turso_core::namespace::mangle_name(
                relation.namespace,
                &relation.name,
            ))
        };
        let constraints = self.constraints.table_constraints(
            oid,
            &stored.numbers,
            &column_name,
            &stored_name_of,
            &|index_oid| {
                let index = self.relations.get(&index_oid)?;
                Some(index.automatic_index_number)
            },
        )?;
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
            name: ast::Name::exact(stored_name.to_string()),
            alias: None,
        };
        let mut table = BTreeTable::from_create_table_ast(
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
        )?;
        // DROP COLUMN drops a CHECK with the column that it uses. A CHECK
        // belongs to a column when `conkey` has only that column.
        for check in &mut table.check_constraints {
            let name = check.name.as_deref().unwrap_or_default();
            check.column = match self.constraints.check_columns(oid, name) {
                Some([only]) => column_name(oid, *only),
                _ => None,
            };
        }
        Ok(table)
    }

    /// Fails when a table of `schema` is not the table that its text makes.
    /// The text and the rows are two copies of a table, so a difference is
    /// corruption. `read_text` makes a table from its text.
    pub(crate) fn check_tables(
        &self,
        schema: &Schema,
        typer: &PgTyper,
        schema_name: &dyn Fn(NamespaceId) -> Option<String>,
        read_text: &dyn Fn(&str, i64) -> Result<BTreeTable>,
    ) -> Result<()> {
        for (oid, relation) in &self.relations {
            if self.table_oid(relation.namespace, &relation.name) != Some(*oid) {
                continue;
            }
            let Some(in_schema) = schema.get_btree_table(relation.namespace, &relation.name) else {
                continue;
            };
            let Some(text) = in_schema.dialect_sql.as_deref() else {
                continue;
            };
            let stored_name =
                turso_core::namespace::mangle_name(relation.namespace, &relation.name);
            let of_rows =
                self.table(typer, schema_name, *oid, &stored_name, in_schema.root_page)?;
            let of_text = read_text(text, in_schema.root_page)?;
            let differences = of_rows.differences_from_table_of_text(&of_text);
            if !differences.is_empty() {
                return Err(LimboError::Corrupt(format!(
                    "the rows of {} and of the other catalogs do not make the table \"{}\" \
                     that its text makes: {}",
                    PgClass::NAME,
                    relation.name,
                    differences.join("; ")
                )));
            }
        }
        Ok(())
    }
}

/// The rows of the catalog `table` in `rows`, each with only the columns
/// `names`, in that order. `columns` has the columns of the catalog. The
/// value of the column `oid` is the rowid of the row, because the row has
/// NULL in the place of the column that is its rowid.
fn loaded(
    rows: &BTreeMap<(&'static str, i64), Arc<Vec<Value>>>,
    table: &'static str,
    columns: &[(&str, &str)],
    names: &[&str],
) -> Vec<Vec<Value>> {
    let positions: Vec<usize> = names
        .iter()
        .map(|name| column_position(columns, name))
        .collect();
    rows.range((table, i64::MIN)..=(table, i64::MAX))
        .map(|((_, rowid), values)| {
            names
                .iter()
                .zip(&positions)
                .map(|(name, position)| match values.get(*position) {
                    Some(Value::Null) | None if *name == "oid" => Value::from_i64(*rowid),
                    Some(value) => value.clone(),
                    None => Value::Null,
                })
                .collect()
        })
        .collect()
}
