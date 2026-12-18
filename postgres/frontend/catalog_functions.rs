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
use turso_pg_parser::role_keyword::RoleKeyword;

use crate::catalog::{postgres_roles, role_oid};
use crate::environment::input_function_call;
use crate::error::sqlstate_error;
use crate::roles::{connection_roles, RoleCatalog};

const OIDIN: Oid = 1798;
const REGCLASSIN: Oid = 2218;

/// CURRENT_USER, CURRENT_ROLE and USER are the same role in PostgreSQL.
pub(crate) fn role_keyword_name(conn: &Connection, keyword: RoleKeyword) -> Result<String> {
    let role = match keyword {
        RoleKeyword::CurrentUser | RoleKeyword::CurrentRole | RoleKeyword::User => {
            conn.current_role()
        }
        RoleKeyword::SessionUser => conn.session_role(),
    };
    role_name_in(&connection_roles(conn), role)
}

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
        return match input_function_call(&FixedSession::default(), OIDIN, text, 0, -1)? {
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
    let oid = input_function_call(&session, REGCLASSIN, text, 0, -1)?;
    Ok(oid.as_int().expect("regclassin gives an oid"))
}

/// Digits are an oid. Anything else is a type name, as in a cast.
pub(crate) fn regtype_oid_of_text(conn: &Connection, text: &str) -> Result<i64> {
    let trimmed = text.trim();
    if !trimmed.is_empty() && trimmed.bytes().all(|byte| byte.is_ascii_digit()) {
        let oid = input_function_call(&FixedSession::default(), OIDIN, trimmed, 0, -1)?;
        return Ok(oid.as_int().expect("oidin gives an integer"));
    }
    // Like `parseTypeString`, parse the name as a cast's type.
    let statement = format!("SELECT NULL::{text}");
    let parsed = turso_pg_parser::parse(&statement).map_err(crate::error::sql_parse_error)?;
    let statement = turso_pg_parser::translator::PostgreSQLTranslator::new()
        .translate(&parsed)
        .map_err(crate::error::sql_parse_error)?;
    let written = match &statement {
        turso_core::ast::Stmt::Select(select) => match &select.body.select {
            turso_core::ast::OneSelect::Select { columns, .. } => match columns.as_slice() {
                [turso_core::ast::ResultColumn::Expr(expr, _)] => match expr.as_ref() {
                    turso_core::ast::Expr::Cast {
                        type_name: Some(ty),
                        ..
                    } => Some(ty.clone()),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        },
        _ => None,
    };
    let ty = written.ok_or_else(|| {
        sqlstate_error(
            ERRCODE_SYNTAX_ERROR,
            format!("invalid type name \"{text}\""),
            None,
        )
    })?;
    // The name can be a user type, which only the schema state has.
    let schema = conn.current_schema();
    let ty = crate::sql_functions::schema_typer(&schema)
        .typer()
        .searching(crate::typer::session_search_path(conn))
        .column_type(&ty, None)
        .map_err(crate::environment::engine_error)?;
    Ok(i64::from(ty.ty.id.0))
}
