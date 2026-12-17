//! Finding the type that a name in a statement means.

use super::pg_catalog_has_type;
use crate::catalog::{builtin_schemas, namespace_exists};
use crate::namespace::acl::has_schema_usage;
use crate::procs::PG_CATALOG;
use crate::session::{current_schema, current_schemas};
use std::sync::Arc;
use turso_core::namespace::has_mangled_prefix;
use turso_core::schema::type_key::TypeKey;
use turso_core::schema::{RelationKind, TypeDef};
use turso_core::{Connection, MAIN_DB_ID};
use turso_pg_parser::sqlstate::{
    SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INVALID_SCHEMA_NAME,
    SQLSTATE_UNDEFINED_OBJECT,
};
use turso_pg_parser::translator::TypeResolution;
use turso_pg_parser::ParseError;

/// What a name means.
pub(crate) enum ResolvedType {
    /// A type of pg_catalog.
    BuiltIn(Arc<TypeDef>),
    /// A type of a built-in schema in PostgreSQL that tursopg does not have, with
    /// the oid of that schema.
    OnlyInPostgres(turso_pg_catalog::Oid),
    /// A type made by CREATE TYPE or CREATE DOMAIN.
    User(Arc<TypeDef>),
    /// The row type of a table, a view or a sequence.
    RowOfRelation,
}

/// The type that `schema.name` means. A name without a schema is looked up in
/// the schemas of the search path in order, where pg_catalog comes first unless
/// the search path lists it.
pub(crate) fn resolve_type(
    conn: &Connection,
    schema: Option<&str>,
    name: &str,
) -> Option<ResolvedType> {
    let schemas = match schema {
        Some(schema) => vec![schema.to_string()],
        None => current_schemas(conn, true),
    };
    schemas
        .iter()
        .find_map(|schema| resolve_in_schema(conn, schema, name))
}

fn resolve_in_schema(conn: &Connection, schema: &str, name: &str) -> Option<ResolvedType> {
    if let Some((namespace, _)) = builtin_schemas().find(|(_, builtin)| *builtin == schema) {
        if !pg_catalog_has_type(namespace, name) {
            return None;
        }
        if namespace == PG_CATALOG {
            let built_in =
                conn.with_schema(MAIN_DB_ID, |s| s.type_registry().builtin_get(name).cloned());
            if let Some(type_def) = built_in {
                return Some(ResolvedType::BuiltIn(type_def));
            }
        }
        return Some(ResolvedType::OnlyInPostgres(namespace));
    }
    // A schema of the search path without USAGE is not in current_schemas,
    // so only a schema that the name gives gets here without USAGE.
    // missing_type then reports that the role lacks USAGE.
    if !has_schema_usage(conn, schema) {
        return None;
    }
    let namespace = conn.qualifier(schema)?;
    conn.with_schema(namespace.database_id(), |s| {
        if namespace.database_id() == MAIN_DB_ID {
            if let Some(type_def) = s.type_by_key(&TypeKey::new(namespace.target.id, name)) {
                return Some(ResolvedType::User(Arc::clone(type_def)));
            }
        }
        s.relation_kind(namespace.target.id, name)
            .filter(|kind| *kind != RelationKind::Index)
            .map(|_| ResolvedType::RowOfRelation)
    })
}

pub(crate) fn type_exists(conn: &Connection, schema: Option<&str>, name: &str) -> bool {
    resolve_type(conn, schema, name).is_some()
}

/// Whether the type has an array type. A pseudo-type has none.
pub(crate) fn type_has_array(conn: &Connection, schema: Option<&str>, name: &str) -> bool {
    match resolve_type(conn, schema, name) {
        Some(ResolvedType::BuiltIn(type_def)) => !type_def.is_pseudo,
        Some(ResolvedType::OnlyInPostgres(namespace)) => {
            pg_catalog_has_type(namespace, &format!("_{name}"))
        }
        Some(ResolvedType::User(_) | ResolvedType::RowOfRelation) => true,
        None => false,
    }
}

/// The key of the user type that a statement means by `schema.name`, for the
/// translator. None leaves the name as written.
pub(crate) fn resolve_user_type(
    conn: &Arc<Connection>,
    schema: Option<&str>,
    name: &str,
    resolution: TypeResolution,
) -> Result<Option<String>, ParseError> {
    if has_mangled_prefix(name) {
        return Err(ParseError::sqlstate(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("type \"{name}\" does not exist"),
        ));
    }
    if let Some(schema) = schema {
        turso_pg_parser::schema_qualifier(schema)?;
    }
    match resolution {
        TypeResolution::Existing => Ok(match resolve_type(conn, schema, name) {
            Some(ResolvedType::User(type_def)) => Some(type_def.stored_name().to_string()),
            _ => None,
        }),
        TypeResolution::Dropped => {
            // As in PostgreSQL, a role without USAGE on the schema learns
            // that, not whether the schema has the type.
            if let Some(schema) = schema {
                if namespace_exists(conn, schema) && !has_schema_usage(conn, schema) {
                    return Err(ParseError::sqlstate(
                        SQLSTATE_INSUFFICIENT_PRIVILEGE,
                        format!("permission denied for schema {schema}"),
                    ));
                }
            }
            match resolve_type(conn, schema, name) {
                Some(ResolvedType::User(type_def)) => Ok(Some(type_def.stored_name().to_string())),
                Some(_) => Ok(None),
                None => Ok(missing_type_key(conn, schema, name)),
            }
        }
        TypeResolution::Created => created_type_key(conn, schema, name).map(Some),
        TypeResolution::CastTarget { dimensions } => {
            cast_target_key(conn, schema, name, dimensions)
        }
    }
}

/// The key of the user type that a cast to `schema.name` names, or None for a
/// type of pg_catalog. Fails for a name that no type has, and for a type that
/// tursopg cannot cast to.
fn cast_target_key(
    conn: &Connection,
    schema: Option<&str>,
    name: &str,
    dimensions: usize,
) -> Result<Option<String>, ParseError> {
    let written_name = match schema {
        Some(schema) => format!("{schema}.{name}"),
        None => name.to_string(),
    };
    let resolved = if is_array_of_array(conn, schema, name, dimensions) {
        None
    } else {
        resolve_type(conn, schema, name)
    };
    match resolved {
        Some(ResolvedType::User(type_def)) => Ok(Some(type_def.stored_name().to_string())),
        Some(ResolvedType::OnlyInPostgres(ns)) if ns != PG_CATALOG => {
            Err(unsupported_cast_target(name))
        }
        Some(ResolvedType::BuiltIn(_) | ResolvedType::OnlyInPostgres(_)) => Ok(None),
        Some(ResolvedType::RowOfRelation) => Err(unsupported_cast_target(&written_name)),
        None if dimensions == 0 && array_element_type(conn, schema, name).is_some() => {
            Err(unsupported_cast_target(&written_name))
        }
        None => {
            let written_name = format!("{written_name}{}", "[]".repeat(dimensions));
            let (sqlstate, message) = missing_type(conn, schema, &written_name);
            Err(ParseError::sqlstate(sqlstate, message))
        }
    }
}

/// Whether a name written with `dimensions` array brackets is the name of an
/// array type with brackets added, such as `_mood[]`. No type has that name.
pub(crate) fn is_array_of_array(
    conn: &Connection,
    schema: Option<&str>,
    name: &str,
    dimensions: usize,
) -> bool {
    if dimensions == 0 {
        return false;
    }
    match resolve_type(conn, schema, name) {
        Some(ResolvedType::BuiltIn(_) | ResolvedType::OnlyInPostgres(_)) => name.starts_with('_'),
        Some(ResolvedType::User(_) | ResolvedType::RowOfRelation) => false,
        None => array_element_type(conn, schema, name).is_some(),
    }
}

fn unsupported_cast_target(written_name: &str) -> ParseError {
    ParseError::sqlstate(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("casts of type {written_name} are not supported"),
    )
}

/// The user type or relation whose array type `schema.name` is.
pub(crate) fn array_element_type(
    conn: &Connection,
    schema: Option<&str>,
    name: &str,
) -> Option<ResolvedType> {
    // FIXME(pg-catalog): PostgreSQL names the array type of `x` `_x`, and keeps the name in pg_type.typarray. pg_type rows for user types and relations replace this.
    let element = name.strip_prefix('_')?;
    resolve_type(conn, schema, element).filter(|resolved| {
        matches!(
            resolved,
            ResolvedType::User(_) | ResolvedType::RowOfRelation
        )
    })
}

/// The SQLSTATE and the message for `written_name`, a name that no type has.
pub(crate) fn missing_type(
    conn: &Connection,
    schema: Option<&str>,
    written_name: &str,
) -> (&'static str, String) {
    match schema {
        Some(schema) if !namespace_exists(conn, schema) => (
            SQLSTATE_INVALID_SCHEMA_NAME,
            format!("schema \"{schema}\" does not exist"),
        ),
        Some(schema) if !has_schema_usage(conn, schema) => (
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied for schema {schema}"),
        ),
        _ => (
            SQLSTATE_UNDEFINED_OBJECT,
            format!("type \"{written_name}\" does not exist"),
        ),
    }
}

/// The key that a type of that name would have, for a name with a schema that exists.
fn missing_type_key(conn: &Connection, schema: Option<&str>, name: &str) -> Option<String> {
    let namespace = conn.qualifier(schema?)?;
    (namespace.database_id() == MAIN_DB_ID)
        .then(|| TypeKey::new(namespace.target.id, name).to_string())
}

/// The key of a type that a statement makes.
fn created_type_key(
    conn: &Arc<Connection>,
    schema: Option<&str>,
    name: &str,
) -> Result<String, ParseError> {
    let schema_name = match schema {
        Some(schema) => schema.to_string(),
        None => current_schema(conn).ok_or_else(|| {
            ParseError::sqlstate(
                SQLSTATE_INVALID_SCHEMA_NAME,
                "no schema has been selected to create in",
            )
        })?,
    };
    // FIXME(pg-namespace): pg_catalog and information_schema are refused by name. The privileges of their pg_namespace rows replace this.
    if matches!(schema_name.as_str(), "pg_catalog" | "information_schema") {
        return Err(ParseError::sqlstate(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied to create \"{schema_name}.{name}\""),
        ));
    }
    let namespace = conn.qualifier(&schema_name).ok_or_else(|| {
        ParseError::sqlstate(
            SQLSTATE_INVALID_SCHEMA_NAME,
            format!("schema \"{schema_name}\" does not exist"),
        )
    })?;
    if namespace.database_id() != MAIN_DB_ID {
        return Err(ParseError::sqlstate(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("a type in schema \"{schema_name}\" is not supported"),
        ));
    }
    Ok(TypeKey::new(namespace.target.id, name).to_string())
}
