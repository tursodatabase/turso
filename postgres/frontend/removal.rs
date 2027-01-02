//! What stops a DROP or a TRUNCATE: an object that needs what the statement removes, and that the
//! statement does not remove too.

use turso_core::dialect::Removal;
use turso_core::schema::{Index, Schema};
use turso_core::{Connection, LimboError, NamespaceId, RemovalScope, Result};
use turso_pg_catalog::{CatalogTable, PgClass, PgConstraint};
use turso_pg_parser::errcodes::{
    ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, ERRCODE_FEATURE_NOT_SUPPORTED,
};

use crate::attributes::AttrNumber;
use crate::catalog::class_name;
use crate::classes::RelationClass;
use crate::constraints::Constraint;
use crate::depends::{
    ignore_objects_of_removal_scope, object_description, object_relation,
    refuse_drop_with_dependents, Address,
};
use crate::error::{dialect_error, sqlstate_error};
use crate::schema_state::{schema_state, SchemaState};

/// [turso_core::DialectChecks::check_removal].
pub(crate) fn check_removal(
    conn: &Connection,
    namespace: NamespaceId,
    removal: Removal<'_>,
) -> Result<()> {
    let schema = conn.current_schema();
    let state = schema_state(&schema).expect("a database with a relation has a schema state");
    let relation = match removal {
        Removal::Sequence { name, .. }
        | Removal::Table(name)
        | Removal::View(name)
        | Removal::AllRows(name) => name,
        Removal::Index(index) => index.name.as_str(),
        Removal::Column { table, .. } => table,
    };
    let Some(class) = state.classes.get_by_name(namespace, relation) else {
        // Nothing can depend on a table that stores a catalog or on a view of information_schema.
        // A later check refuses the statement.
        assert!(
            namespace.is_root() || schema.get_btree_table(namespace, relation).is_none(),
            "a table of a user has a class row"
        );
        return Ok(());
    };
    let whole = Address::whole(i64::from(PgClass::OID), class.oid);

    match removal {
        Removal::Sequence { .. } | Removal::Table(_) | Removal::View(_) => {
            refuse_drop_of_used_object(conn, state, whole)
        }
        Removal::Index(index) => {
            refuse_drop_of_used_object(conn, state, whole)?;
            refuse_only_index_that_checks_a_key(conn, &schema, state, class, index)
        }
        Removal::Column { column, .. } => {
            let (position, _) = schema
                .get_btree_table(namespace, relation)
                .expect("a table whose column is dropped exists")
                .get_column(column)
                .expect("a dropped column exists");
            let number = class.columns.number(position);
            let target = Address {
                column_number: Some(number),
                ..whole
            };
            refuse_drop_of_used_object(conn, state, target)?;
            refuse_column_on_both_sides_of_a_key(conn, state, class, number, column)
        }
        Removal::AllRows(_) => refuse_truncate_of_referenced_table(conn, state, class),
    }
}

/// Fails as PostgreSQL's `findDependentObjects` does when `target` is an internal part of another
/// object, such as the sequence of an identity column, and as its `reportDependentObjects` does for
/// a DROP without CASCADE, when pg_depend has a dependent that the statement does not remove too.
fn refuse_drop_of_used_object(
    conn: &Connection,
    state: &SchemaState,
    target: Address,
) -> Result<()> {
    if let Some(owner) = state.depends.owner_of_internal_part(target) {
        if !object_relation(state, owner).is_some_and(|class| is_removed_too(conn, class)) {
            let target = object_description(conn, state, target)?;
            let owner = object_description(conn, state, owner)?;
            return Err(dialect_error(
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
                format!("cannot drop {target} because {owner} requires it"),
                None,
                Some(format!("You can drop {owner} instead.")),
            ));
        }
    }
    let mut dependents = state.depends.dependents(&[target]);
    ignore_objects_of_removal_scope(conn, state, &mut dependents)?;
    if dependents.normal.is_empty() {
        return Ok(());
    }
    // The error of a DROP of several relations lists the dependents of all of them. Search for them
    // only here: this check runs for each relation, so a DROP of many relations would be slow.
    if let Some(RemovalScope::Relations(relations)) = conn.removal_scope() {
        let mut targets: Vec<Address> = relations
            .iter()
            .filter_map(|(namespace, name)| {
                let class = state.classes.get_by_name(*namespace, name.as_str())?;
                Some(Address::whole(i64::from(PgClass::OID), class.oid))
            })
            .collect();
        if !targets.contains(&target) {
            targets.push(target);
        }
        dependents = state.depends.dependents(&targets);
        ignore_objects_of_removal_scope(conn, state, &mut dependents)?;
    }
    // A DROP of several relations turns this error into its own.
    refuse_drop_with_dependents(conn, state, &[target], &dependents)
}

/// Port of `heap_truncate_check_FKs`, which names the referencing table with the lowest oid. A key
/// of the table on itself does not stop the statement.
fn refuse_truncate_of_referenced_table(
    conn: &Connection,
    state: &SchemaState,
    table: &RelationClass,
) -> Result<()> {
    let referencing = state
        .constraints
        .foreign_keys_referencing(table.oid)
        .map(|key| {
            state
                .classes
                .get_by_oid(key.table_oid)
                .expect("the table of a constraint has a class row")
        })
        .filter(|child| child.oid != table.oid && !is_removed_too(conn, child))
        .min_by_key(|child| child.oid);
    let Some(child) = referencing else {
        return Ok(());
    };
    let (child, table) = (&child.relname, &table.relname);
    Err(dialect_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "cannot truncate a table referenced in a foreign key constraint".to_string(),
        Some(format!("Table \"{child}\" references \"{table}\".")),
        Some(format!(
            "Truncate table \"{child}\" at the same time, or use TRUNCATE ... CASCADE."
        )),
    ))
}

/// Whether the running statement also removes the table or view of `class`.
fn is_removed_too(conn: &Connection, class: &RelationClass) -> bool {
    conn.removal_scope()
        .is_some_and(|scope| scope.removes(class.relnamespace, &class.relname))
}

/// Refuses `DROP INDEX` of the only index with which Turso can check a foreign key.
///
/// The key depends on another index, which has the same columns in another order. PostgreSQL
/// checks the key with that index. Turso needs a unique index with the columns in the order of the
/// key (`Schema::resolve_child_fk`). Without one, each later write to the child table fails with
/// "foreign key mismatch".
fn refuse_only_index_that_checks_a_key(
    conn: &Connection,
    schema: &Schema,
    state: &SchemaState,
    class: &RelationClass,
    index: &Index,
) -> Result<()> {
    let mut checked_keys = Vec::new();
    for key in state
        .constraints
        .foreign_keys_referencing(class.relindrelid)
    {
        let (child_namespace, child, fk) = key.engine_foreign_key(schema);
        let resolved = match schema.resolve_child_fk(child_namespace, &fk, &child) {
            Ok(Some(resolved)) if !resolved.parent_uses_rowid => resolved,
            // No index checks a key on the rowid, or a key whose parent key has no index in key
            // order.
            Ok(_) | Err(LimboError::ForeignKeyConstraint(_)) => continue,
            Err(error) => return Err(error),
        };
        let mut checking = schema
            .get_indices(fk.parent_namespace, &index.table_name)
            .filter(|candidate| {
                schema.index_enforces_parent_key(
                    candidate,
                    &resolved.parent_cols,
                    &resolved.columns,
                )
            });
        if checking.all(|candidate| candidate.name.as_str() == index.name.as_str()) {
            checked_keys.push(key);
        }
    }
    let index = class_name(conn, schema, class);
    refuse_for_keys(
        conn,
        state,
        &checked_keys,
        "DROP INDEX of the only index that has the referenced columns of a foreign key in the order of the key is not supported",
        &format!("is checked with index {index}"),
    )
}

/// Refuses `DROP COLUMN` of `column`, the column `number` of `table`, when a foreign key of the
/// table on itself has the column on both sides. PostgreSQL drops such a key together with the
/// column. Turso cannot drop a key.
fn refuse_column_on_both_sides_of_a_key(
    conn: &Connection,
    state: &SchemaState,
    table: &RelationClass,
    number: AttrNumber,
    column: &str,
) -> Result<()> {
    // A key that has the column only on the referenced side is a normal dependent of the column,
    // so the DROP failed before.
    let keys: Vec<&Constraint> = state
        .constraints
        .foreign_keys_referencing(table.oid)
        .filter(|key| key.references_column(number))
        .collect();
    refuse_for_keys(
        conn,
        state,
        &keys,
        "DROP COLUMN of a column on both sides of a foreign key of a table on itself is not supported",
        &format!("depends on column {column}"),
    )
}

/// Fails with 0A000 and `message` when `keys` has a foreign key. The DETAIL has a line for each:
/// the key, and `reason`.
fn refuse_for_keys(
    conn: &Connection,
    state: &SchemaState,
    keys: &[&Constraint],
    message: &'static str,
    reason: &str,
) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let lines = keys
        .iter()
        .map(|key| {
            let key = Address::whole(i64::from(PgConstraint::OID), key.oid);
            Ok(format!(
                "{} {reason}",
                object_description(conn, state, key)?
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Err(sqlstate_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        message,
        Some(lines.join("\n")),
    ))
}
