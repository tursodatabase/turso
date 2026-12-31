//! Port of the checks of `ATAddForeignKeyConstraint`: the relation that a new foreign key references
//! is a table, one of its unique keys has the columns, the role may reference them, and their types
//! can be compared with the types of the referencing columns.

use std::collections::BTreeSet;

use turso_core::dialect::DialectTyper;
use turso_core::schema::{BTreeTable, Column, ForeignKey, RelationKind, Schema};
use turso_core::{NamespaceId, Result};
use turso_pg_parser::errcodes::{
    ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INVALID_FOREIGN_KEY, ERRCODE_UNDEFINED_COLUMN,
    ERRCODE_UNDEFINED_OBJECT, ERRCODE_UNDEFINED_TABLE, ERRCODE_WRONG_OBJECT_TYPE,
};

use crate::catalog::{is_catalog_relation_name, is_catalog_view_name};
use crate::error::{not_supported, sqlstate_error};

/// [turso_core::DialectChecks::check_new_foreign_key].
pub(crate) fn check_new_foreign_key(
    typer: &dyn DialectTyper,
    schema: &Schema,
    fk: &ForeignKey,
    table: &BTreeTable,
    table_is_new: bool,
    namespace: NamespaceId,
    check_privilege: &dyn Fn(&[&str]) -> Result<()>,
) -> Result<()> {
    let name = fk.parent_table.as_str();
    let references_itself =
        table_is_new && fk.parent_namespace == namespace && fk.parent_table.is(table.name.as_str());
    let existing;
    let parent = if references_itself {
        table
    } else {
        existing = referenced_table(schema, fk.parent_namespace, name)?;
        existing.as_ref()
    };
    // The referenced columns as positions in the parent table, in the order of the foreign key.
    let columns: Vec<usize> = if fk.parent_columns.is_empty() {
        if parent.primary_key_columns.is_empty() {
            return Err(sqlstate_error(
                ERRCODE_UNDEFINED_OBJECT,
                format!("there is no primary key for referenced table \"{name}\""),
                None,
            ));
        }
        let key = parent.primary_key_columns.iter().map(|(name, _)| name);
        match column_positions(parent, key) {
            Some(columns) => columns,
            // The new table names a key column that it does not have. A later check reports it.
            None => return Ok(()),
        }
    } else {
        fk.parent_columns
            .iter()
            .map(|column| match parent.get_column(column) {
                Some((position, _)) => Ok(position),
                None => Err(sqlstate_error(
                    ERRCODE_UNDEFINED_COLUMN,
                    format!(
                        "column \"{column}\" referenced in foreign key constraint does not exist"
                    ),
                    None,
                )),
            })
            .collect::<Result<_>>()?
    };
    let column_set: BTreeSet<usize> = columns.iter().copied().collect();
    // Only a column list that the foreign key writes is checked for repeats.
    if !fk.parent_columns.is_empty() && column_set.len() < columns.len() {
        return Err(sqlstate_error(
            ERRCODE_INVALID_FOREIGN_KEY,
            "foreign key referenced-columns list must not contain duplicates",
            None,
        ));
    }
    // The length check keeps a key that repeats a column, such as (a, a), from matching (a).
    let mut keys = unique_keys(parent, references_itself, schema, fk.parent_namespace);
    keys.retain(|key| {
        key.len() == columns.len() && key.iter().copied().collect::<BTreeSet<_>>() == column_set
    });
    if keys.is_empty() {
        return Err(sqlstate_error(
            ERRCODE_INVALID_FOREIGN_KEY,
            format!(
                "there is no unique constraint matching given keys for referenced table \"{name}\""
            ),
            None,
        ));
    }
    // The role owns the new table.
    if !references_itself {
        let names: Vec<&str> = columns
            .iter()
            .map(|column| parent.columns()[*column].name.as_str())
            .collect();
        check_privilege(&names)?;
    }
    if columns.len() != fk.child_columns.len() {
        return Err(sqlstate_error(
            ERRCODE_INVALID_FOREIGN_KEY,
            "number of referencing and referenced columns for foreign key disagree",
            None,
        ));
    }
    if !keys.contains(&columns) {
        return Err(not_supported(format!(
            "a foreign key that references the columns of a unique constraint of table \"{name}\" in another order than the constraint"
        )));
    }
    for (child_column, parent_column) in fk.child_columns.iter().zip(columns) {
        // A later check reports a missing column of the new table.
        let Some((_, child_column)) = table.get_column(child_column) else {
            continue;
        };
        let parent_column = &parent.columns()[parent_column];
        let value_type = |column: &Column| {
            column
                .value_type()
                .expect("every column of a typed table has a type")
        };
        // Fails when the types cannot be compared.
        typer.foreign_key_comparison(
            fk,
            table.name.as_str(),
            &child_column.name,
            value_type(child_column),
            &parent_column.name,
            value_type(parent_column),
        )?;
    }
    Ok(())
}

/// The table `name` of `namespace`, or the error of PostgreSQL when it is not a table of a user.
fn referenced_table(
    schema: &Schema,
    namespace: NamespaceId,
    name: &str,
) -> Result<std::sync::Arc<BTreeTable>> {
    let not_a_table = || {
        sqlstate_error(
            ERRCODE_WRONG_OBJECT_TYPE,
            format!("referenced relation \"{name}\" is not a table"),
            None,
        )
    };
    match schema.relation_kind(namespace, name) {
        // FIXME(pg-catalog): PostgreSQL refuses a foreign key to a table of pg_catalog with 42501,
        // because it is a system catalog, and to a view of pg_catalog with 42809, because it
        // checks the relation kind first (ATAddForeignKeyConstraint). This code tells the two
        // apart by name. A lookup of the relkind of the referenced relation in pg_class would
        // replace it.
        Some(RelationKind::Table) if namespace.is_root() => {
            if is_catalog_relation_name(name) && !is_catalog_view_name(name) {
                Err(sqlstate_error(
                    ERRCODE_INSUFFICIENT_PRIVILEGE,
                    format!("permission denied: \"{name}\" is a system catalog"),
                    None,
                ))
            } else {
                Err(not_a_table())
            }
        }
        // A virtual table has no B-tree to find the referenced rows in.
        Some(RelationKind::Table) => schema
            .get_btree_table(namespace, name)
            .ok_or_else(not_a_table),
        Some(RelationKind::View | RelationKind::MaterializedView | RelationKind::Sequence) => {
            Err(not_a_table())
        }
        // PostgreSQL fails to open an index as a table before it checks the relation kind.
        Some(RelationKind::Index) => Err(sqlstate_error(
            ERRCODE_WRONG_OBJECT_TYPE,
            format!("cannot open relation \"{name}\""),
            Some("This operation is not supported for indexes.".to_owned()),
        )),
        None => Err(sqlstate_error(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{name}\" does not exist"),
            None,
        )),
    }
}

/// The unique keys of `table` that a foreign key can reference, each as the positions of its
/// columns: the primary key and the unique constraints, and for a table that exists already, the
/// unique indexes. A partial index or an index on an expression is not one. A key that names a
/// column that the table does not have is left out, because a later check reports it.
fn unique_keys(
    table: &BTreeTable,
    table_is_new: bool,
    schema: &Schema,
    namespace: NamespaceId,
) -> Vec<Vec<usize>> {
    let mut keys = Vec::new();
    if !table.primary_key_columns.is_empty() {
        let names = table.primary_key_columns.iter().map(|(name, _)| name);
        keys.extend(column_positions(table, names));
    }
    if table_is_new {
        keys.extend(table.unique_sets.iter().filter_map(|set| {
            column_positions(table, set.columns.iter().map(|column| &column.name))
        }));
    } else {
        keys.extend(
            schema
                .get_indices(namespace, table.name.as_str())
                .filter(|index| index.unique && index.where_clause.is_none())
                .filter(|index| index.columns.iter().all(|c| c.expression().is_none()))
                .map(|index| index.columns.iter().map(|c| c.pos_in_table).collect()),
        );
    }
    keys
}

/// The positions of the columns `names` of `table`, or None when `table` has no column of one of
/// the names.
fn column_positions<'a>(
    table: &BTreeTable,
    names: impl Iterator<Item = &'a String>,
) -> Option<Vec<usize>> {
    names
        .map(|name| table.get_column(name).map(|(position, _)| position))
        .collect()
}
