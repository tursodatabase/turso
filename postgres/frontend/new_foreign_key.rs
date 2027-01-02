//! Port of the checks of `ATAddForeignKeyConstraint`: the relation that a new foreign key references
//! is a table, one of its unique keys has the columns, the role may reference them, and their types
//! can be compared with the types of the referencing columns.

use std::collections::BTreeSet;
use std::sync::Arc;

use turso_core::ast::RefAct;
use turso_core::dialect::DialectTyper;
use turso_core::schema::{BTreeTable, Column, ForeignKey, RelationKind, Schema};
use turso_core::{LimboError, NamespaceId, Result};
use turso_pg_parser::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INVALID_FOREIGN_KEY,
    ERRCODE_SYNTAX_ERROR, ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_OBJECT,
    ERRCODE_UNDEFINED_TABLE, ERRCODE_WRONG_OBJECT_TYPE,
};
use turso_pg_parser::translator::is_system_column;

use crate::catalog::{
    catalog_indexes_of, is_catalog_relation_name, is_catalog_view_name, referenced_columns,
    stored_relation_oid,
};
use crate::error::{not_supported, sqlstate_error};

/// [turso_core::DialectChecks::check_new_foreign_key].
pub(crate) fn check_new_foreign_key(
    typer: &dyn DialectTyper,
    schema: &Schema,
    fk: &ForeignKey,
    table: &BTreeTable,
    references_new_table: bool,
    check_privilege: &dyn Fn(&[&str]) -> Result<()>,
) -> Result<()> {
    let name = fk.parent_table.as_str();
    let existing;
    let (parent, mut keys) = if references_new_table {
        (table, keys_of_new_table(table))
    } else {
        existing = referenced_table(schema, fk.parent_namespace, name)?;
        let keys = keys_of_existing_table(schema, fk.parent_namespace, &existing);
        (existing.as_ref(), keys)
    };
    let child_columns = referencing_columns(table, fk)?;
    let columns = referenced_positions(parent, fk)?;
    let sorted = |key: &[usize]| {
        let mut key = key.to_vec();
        key.sort_unstable();
        key
    };
    keys.retain(|key| sorted(key) == sorted(&columns));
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
    if !references_new_table {
        let names: Vec<&str> = columns
            .iter()
            .map(|column| parent.columns()[*column].name.as_str())
            .collect();
        check_privilege(&names)?;
    }
    if child_columns.iter().any(|column| column.is_generated()) {
        refuse_actions_that_write_columns(fk)?;
    }
    if columns.len() != child_columns.len() {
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
    for (child_column, parent_column) in child_columns.into_iter().zip(columns) {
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
) -> Result<Arc<BTreeTable>> {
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

/// The columns of `table` that `fk` has, in the order of the foreign key.
fn referencing_columns<'a>(table: &'a BTreeTable, fk: &ForeignKey) -> Result<Vec<&'a Column>> {
    fk.child_columns
        .iter()
        .map(|name| match table.get_column(name) {
            Some((_, column)) => Ok(column),
            None => Err(missing_key_column(name)),
        })
        .collect()
}

/// The error for `name`, which is not a column of a user in the table.
fn missing_key_column(name: &str) -> LimboError {
    if is_system_column(name) {
        return sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "system columns cannot be used in foreign keys",
            None,
        );
    }
    sqlstate_error(
        ERRCODE_UNDEFINED_COLUMN,
        format!("column \"{name}\" referenced in foreign key constraint does not exist"),
        None,
    )
}

/// Refuses the actions of `fk` that write its columns, because one of them is generated.
fn refuse_actions_that_write_columns(fk: &ForeignKey) -> Result<()> {
    let event = match (fk.on_update, fk.on_delete) {
        (RefAct::Cascade | RefAct::SetNull | RefAct::SetDefault, _) => "ON UPDATE",
        (_, RefAct::SetNull | RefAct::SetDefault) => "ON DELETE",
        _ => return Ok(()),
    };
    Err(sqlstate_error(
        ERRCODE_SYNTAX_ERROR,
        format!("invalid {event} action for foreign key constraint containing generated column"),
        None,
    ))
}

/// The columns that `fk` references, as positions in `parent`, in the order of the foreign key:
/// the columns that it names, or the primary key of `parent`.
fn referenced_positions(parent: &BTreeTable, fk: &ForeignKey) -> Result<Vec<usize>> {
    let names = referenced_columns(fk, Some(parent));
    if names.is_empty() {
        return Err(sqlstate_error(
            ERRCODE_UNDEFINED_OBJECT,
            format!(
                "there is no primary key for referenced table \"{}\"",
                fk.parent_table.as_str()
            ),
            None,
        ));
    }
    let positions = names
        .into_iter()
        .map(|name| match parent.get_column(name) {
            Some((position, _)) => Ok(position),
            None => Err(missing_key_column(name)),
        })
        .collect::<Result<Vec<_>>>()?;
    if positions.iter().collect::<BTreeSet<_>>().len() < positions.len() {
        return Err(sqlstate_error(
            ERRCODE_INVALID_FOREIGN_KEY,
            "foreign key referenced-columns list must not contain duplicates",
            None,
        ));
    }
    Ok(positions)
}

/// The keys of `table`, which CREATE TABLE makes, that a foreign key can reference: the primary key
/// and the unique constraints, each as the positions of its columns.
fn keys_of_new_table(table: &BTreeTable) -> Vec<Vec<usize>> {
    let mut keys = Vec::new();
    if !table.primary_key_columns.is_empty() {
        let names = table.primary_key_columns.iter().map(|(name, _)| name);
        keys.push(key_positions(table, names));
    }
    keys.extend(
        table
            .unique_sets
            .iter()
            .map(|set| key_positions(table, set.columns.iter().map(|column| &column.name))),
    );
    keys
}

/// The positions of the columns `names` of a key of `table`.
fn key_positions<'a>(table: &BTreeTable, names: impl Iterator<Item = &'a String>) -> Vec<usize> {
    names
        .map(|name| {
            let (position, _) = table
                .get_column(name)
                .expect("core checks the columns of the keys before the foreign keys");
            position
        })
        .collect()
}

/// The keys of `table` that a foreign key can reference: its unique indexes, each as the positions
/// of its columns.
fn keys_of_existing_table(
    schema: &Schema,
    namespace: NamespaceId,
    table: &Arc<BTreeTable>,
) -> Vec<Vec<usize>> {
    let oid = stored_relation_oid(schema, namespace, table.name.as_str())
        .expect("a table of a user has a class row");
    catalog_indexes_of(schema, namespace, table, oid)
        .iter()
        .filter_map(|index| index.plain_unique_key())
        .collect()
}
