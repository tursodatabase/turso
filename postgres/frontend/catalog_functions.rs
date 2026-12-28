//! Catalog lookups that statements and catalog tables share: names of roles,
//! types and relations.

use crate::functions::FixedSession;
use crate::typing::Oid;
use turso_core::security::roles::RoleId;
use turso_core::{Connection, Numeric, Result, Value};
use turso_pg_catalog::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_NAME, ERRCODE_SYNTAX_ERROR,
    ERRCODE_UNDEFINED_OBJECT,
};

use crate::catalog::{postgres_roles, role_oid};
use crate::environment::input_function_call;
use crate::error::sqlstate_error;
use crate::roles::RoleCatalog;

const OIDIN: Oid = 1798;
const REGCLASSIN: Oid = 2218;
const REGTYPEIN: Oid = 2220;

/// Fails when another connection dropped the role.
pub(crate) fn role_name_in(roles: &RoleCatalog, role: RoleId) -> Result<String> {
    match postgres_roles(roles).find(|found| found.id == role) {
        Some(role) => Ok(role.name),
        None => Err(sqlstate_error(
            ERRCODE_UNDEFINED_OBJECT,
            format!("invalid role OID: {}", role_oid(role)),
            None,
        )),
    }
}

/// `pg_table_is_visible`. None when no relation has this oid.
pub(crate) fn table_is_visible(conn: &Connection, oid: i64) -> Option<bool> {
    let schema = conn.current_schema();
    let catalog = crate::classes::class_catalog(&schema)?;
    let relation = catalog.get_by_oid(oid)?;
    for name in crate::session::current_schemas(conn, true) {
        let namespace = if name == "pg_catalog" {
            turso_core::namespace::NamespaceId::ROOT
        } else {
            let Some(qualifier) = conn.qualifier(&name) else {
                continue;
            };
            qualifier.target.id
        };
        if namespace == relation.relnamespace {
            return Some(true);
        }
        // An earlier relation of the same name hides this one, even of another kind.
        if catalog.name_is_taken(namespace, &relation.relname) {
            return Some(false);
        }
    }
    Some(false)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RegClassInput {
    Oid(i64),
    Name {
        schema: Option<String>,
        name: String,
    },
}

/// Port of `regclassin`: digits are an oid, anything else is a possibly
/// qualified relation name.
pub(crate) fn parse_regclass(text: &str) -> Result<RegClassInput> {
    if text == "-" {
        return Ok(RegClassInput::Oid(0));
    }
    if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        return match input_function_call(&FixedSession::default(), OIDIN, Some(text), 0, -1)? {
            Value::Numeric(Numeric::Integer(oid)) => Ok(RegClassInput::Oid(oid)),
            other => unreachable!("oidin gives an integer, not {other:?}"),
        };
    }
    let mut parts = match turso_pg_parser::split_identifier_string(text, '.') {
        Some(names) if !names.is_empty() => names,
        _ => {
            return Err(sqlstate_error(
                ERRCODE_INVALID_NAME,
                "invalid name syntax",
                None,
            ))
        }
    };
    match parts.len() {
        1 => Ok(RegClassInput::Name {
            schema: None,
            name: parts.remove(0),
        }),
        2 => {
            let name = parts.remove(1);
            Ok(RegClassInput::Name {
                schema: Some(parts.remove(0)),
                name,
            })
        }
        3 => Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("cross-database references are not implemented: \"{text}\""),
            None,
        )),
        _ => Err(sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            format!("improper relation name (too many dotted names): {text}"),
            None,
        )),
    }
}

/// `regclassin` for a regclass constant, with the session's search_path and USAGE checks.
pub(crate) fn regclass_oid_of_text(conn: &Connection, text: &str) -> Result<i64> {
    let session = crate::runtime::ConnectionSession::of(conn)?;
    let oid = input_function_call(&session, REGCLASSIN, Some(text), 0, -1)?;
    Ok(oid.as_int().expect("regclassin gives an oid"))
}

/// `regtypein` for a regtype constant, with the session's search_path and USAGE checks.
pub(crate) fn regtype_oid_of_text(conn: &Connection, text: &str) -> Result<i64> {
    let session = crate::runtime::ConnectionSession::of(conn)?;
    let oid = input_function_call(&session, REGTYPEIN, Some(text), 0, -1)?;
    Ok(oid.as_int().expect("regtypein gives an oid"))
}
