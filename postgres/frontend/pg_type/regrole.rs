//! PostgreSQL's regrole type: the oid of a role.

use super::regclass::{dash_or_oid, single_name};
use crate::catalog::{role_name_by_oid, role_oid_by_name};
use crate::error::sqlstate_error;
use crate::roles::connection_roles;
use std::sync::Arc;
use turso_core::{Connection, Result};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::sqlstate::SQLSTATE_UNDEFINED_OBJECT;

/// The oid that the text of a regrole names: `-` is 0, digits are an oid,
/// and anything else is the name of a role, which must exist.
pub(crate) fn regrole_oid_of_text(conn: &Arc<Connection>, text: &str) -> Result<i64> {
    if let Some(oid) = dash_or_oid(text)? {
        return Ok(oid);
    }
    let name = single_name(text)?;
    role_oid_by_name(&connection_roles(conn), &name).ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("role \"{name}\" does not exist"),
            None,
        )
    })
}

/// The text of the regrole value `oid`: the name of the role, the number
/// when no role has that oid, and `-` for 0.
pub(crate) fn regrole_text(conn: &Connection, oid: i64) -> String {
    if oid == 0 {
        return "-".to_string();
    }
    match role_name_by_oid(&connection_roles(conn), oid) {
        Some(name) => quote_identifier(&name),
        None => oid.to_string(),
    }
}
