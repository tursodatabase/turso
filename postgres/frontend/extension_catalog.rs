//! The extensions that a database has installed.
//!
//! An installed extension is one row of the stored `pg_extension` table. Each function that it
//! made is a row of the stored `pg_proc` table with the language `c`, and a `pg_depend` row of
//! type `e` names the extension. The list of extensions of this build says what an extension
//! makes; a stored row is what it made, and stays when a later build has another registry.

use std::collections::BTreeMap;
use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{Connection, LimboError, Value};
use turso_pg_catalog::{CatalogTable as _, PgExtension, StoredRow as _};
use turso_pg_parser::errcodes::ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST;

use crate::catalog::role_id_from_oid;
use crate::catalog_columns::stored_values;
use crate::error::dialect_error;
use crate::function_catalog::NativeFunction;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::schema_state::schema_state;
use crate::sql_functions::{check_owner, function_signature};

/// An extension that a database has installed.
#[derive(Debug)]
pub(crate) struct InstalledExtension {
    oid: i64,
    pub(crate) name: String,
}

/// The extensions that a database has installed.
#[derive(Debug, Clone, Default)]
pub(crate) struct ExtensionCatalog {
    by_oid: BTreeMap<i64, Arc<InstalledExtension>>,
}

/// The query that reads the extensions for the frontend's schema state, or None when the
/// database has no stored `pg_extension` table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .get_btree_table(NamespaceId::ROOT, PgExtension::NAME)
        .is_some()
        .then(|| {
            "SELECT oid, extname, extowner, extnamespace, extrelocatable, extversion, extconfig, \
             extcondition FROM pg_extension"
                .to_string()
        })
}

impl ExtensionCatalog {
    /// The catalog of the rows read with [`schema_state_query`].
    pub(crate) fn new(rows: &[Vec<Value>]) -> turso_core::Result<Self> {
        let mut catalog = Self::default();
        for row in rows {
            catalog.add(extension_from_row(row)?)?;
        }
        Ok(catalog)
    }

    fn get(&self, name: &str) -> Option<&Arc<InstalledExtension>> {
        self.by_oid
            .values()
            .find(|extension| extension.name == name)
    }

    fn by_oid(&self, oid: i64) -> Option<&Arc<InstalledExtension>> {
        self.by_oid.get(&oid)
    }

    fn add(&mut self, extension: InstalledExtension) -> turso_core::Result<()> {
        if self.by_oid.contains_key(&extension.oid) || self.get(&extension.name).is_some() {
            return Err(LimboError::Corrupt(format!(
                "{} has a duplicate extension: {extension:?}",
                PgExtension::NAME
            )));
        }
        self.by_oid.insert(extension.oid, Arc::new(extension));
        Ok(())
    }
}

fn extension_from_row(row: &[Value]) -> turso_core::Result<InstalledExtension> {
    let corrupt =
        || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgExtension::NAME));
    let values = stored_values(row).ok_or_else(corrupt)?;
    let stored = PgExtension::<String>::from_values(&values).ok_or_else(corrupt)?;
    if i64::from(stored.oid) < FIRST_NORMAL_OBJECT_ID
        || stored.extversion.is_empty()
        || role_id_from_oid(i64::from(stored.extowner)).is_none()
    {
        return Err(corrupt());
    }
    Ok(InstalledExtension {
        oid: i64::from(stored.oid),
        name: stored.extname,
    })
}

/// The error of a DROP FUNCTION that names a function of an extension. As in PostgreSQL, the
/// owner of the function comes before the dependency.
pub(crate) fn drop_of_member_error(
    conn: &Connection,
    schema: &Schema,
    member: &NativeFunction,
) -> LimboError {
    check_owner(conn, schema, member.owner, &member.name)
        .and_then(|()| member_is_required(conn, schema, member))
        .unwrap_or_else(|error| error)
}

fn member_is_required(
    conn: &Connection,
    schema: &Schema,
    member: &NativeFunction,
) -> turso_core::Result<LimboError> {
    let state = schema_state(schema).expect("a schema with functions has a schema state");
    let extension = state
        .depends
        .extension_of_function(member.oid)
        .and_then(|oid| state.extensions.by_oid(oid))
        .ok_or_else(|| {
            LimboError::InternalError(format!("the function {} has no extension", member.name))
        })?;
    let signature = function_signature(
        conn,
        schema,
        member.oid,
        member.namespace,
        &member.name,
        &member.row.proargtypes,
    )?;
    Ok(dialect_error(
        ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
        format!(
            "cannot drop function {signature} because extension {} requires it",
            extension.name
        ),
        None,
        Some(format!(
            "You can drop extension {} instead.",
            extension.name
        )),
    ))
}
