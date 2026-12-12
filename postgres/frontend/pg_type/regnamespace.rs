//! PostgreSQL's regnamespace type: the oid of a schema.

use super::regclass::{dash_or_oid, single_name};
use crate::catalog::builtin_schemas;
use crate::namespace::acl::{schema_named, schema_of_oid};
use crate::namespace::namespace_oid;
use std::sync::Arc;
use turso_core::{Connection, Result};
use turso_pg_parser::quote_identifier;

/// The oid that the text of a regnamespace names: `-` is 0, digits are an
/// oid, and anything else is the name of a schema, which must exist.
pub(crate) fn regnamespace_oid_of_text(conn: &Arc<Connection>, text: &str) -> Result<i64> {
    if let Some(oid) = dash_or_oid(text)? {
        return Ok(oid);
    }
    let name = single_name(text)?;
    schema_named(conn, &name).map(namespace_oid)
}

/// The text of the regnamespace value `oid`: the name of the schema, the
/// number when no schema has that oid, and `-` for 0.
pub(crate) fn regnamespace_text(conn: &Connection, oid: i64) -> String {
    if oid == 0 {
        return "-".to_string();
    }
    let name = builtin_schemas()
        .find(|(builtin, _)| i64::from(*builtin) == oid)
        .map(|(_, name)| name.to_string())
        .or_else(|| {
            let namespace = schema_of_oid(conn, oid)?;
            conn.current_schema()
                .namespace_name(namespace)
                .map(str::to_string)
        });
    match name {
        Some(name) => quote_identifier(&name),
        None => oid.to_string(),
    }
}
