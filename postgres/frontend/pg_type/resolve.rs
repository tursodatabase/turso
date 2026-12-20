//! Finding the type that a name in a statement means.

use crate::catalog::{builtin_schemas, namespace_exists};
use crate::namespace::acl::has_schema_usage;
use crate::session::{current_schema, current_schemas};
use crate::type_catalog;
use std::sync::Arc;
use turso_core::namespace::has_mangled_prefix;
use turso_core::schema::type_key::TypeKey;
use turso_core::schema::RelationKind;
use turso_core::{Connection, MAIN_DB_ID};
use turso_pg_catalog::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INVALID_SCHEMA_NAME,
    ERRCODE_UNDEFINED_OBJECT,
};
use turso_pg_parser::translator::{ResolvedTypeName, TypeResolution};
use turso_pg_parser::ParseError;

/// What a name means.
pub(crate) enum ResolvedType {
    /// A generated pg_type row, independent of support for reading values.
    BuiltIn(&'static turso_pg_catalog::PgType),
    /// A type made by CREATE TYPE or CREATE DOMAIN.
    User(TypeKey),
    /// A generated array, identified by the key of its element.
    UserArray(TypeKey),
    /// The implicit array of a relation that has no stored type row yet.
    RowArray,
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
        let row = turso_pg_catalog::PgType::by_name(namespace, name)?;
        return Some(ResolvedType::BuiltIn(row));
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
            let key = TypeKey::new(namespace.target.id, name);
            if let Some(row) = type_catalog::by_key(s, &key) {
                if row.typelem == 0 {
                    return Some(ResolvedType::User(key));
                }
                let element = type_catalog::by_oid(s, i64::from(row.typelem))
                    .expect("a stored array links to its element");
                return Some(ResolvedType::UserArray(type_catalog::key(&element)));
            }
        }
        // FIXME(pg-catalog): Relation row types and their arrays have no
        // pg_type rows yet. Check both before moving to the next schema.
        let relation = |name: &str| {
            s.relation_kind(namespace.target.id, name)
                .is_some_and(|kind| kind != RelationKind::Index)
        };
        if relation(name) {
            return Some(ResolvedType::RowOfRelation);
        }
        name.strip_prefix('_')
            .filter(|element| relation(element))
            .map(|_| ResolvedType::RowArray)
    })
}

pub(crate) fn type_exists(conn: &Connection, schema: Option<&str>, name: &str) -> bool {
    resolve_type(conn, schema, name).is_some()
}

/// Whether the type has an array type. A pseudo-type has none.
pub(crate) fn type_has_array(conn: &Connection, schema: Option<&str>, name: &str) -> bool {
    match resolve_type(conn, schema, name) {
        Some(ResolvedType::BuiltIn(row)) => row.typarray != 0,
        Some(ResolvedType::User(_) | ResolvedType::RowOfRelation) => true,
        Some(ResolvedType::UserArray(_) | ResolvedType::RowArray) | None => false,
    }
}

/// The key of the user type that a statement means by `schema.name`, for the
/// translator. None leaves the name as written.
pub(crate) fn resolve_user_type(
    conn: &Arc<Connection>,
    schema: Option<&str>,
    name: &str,
    resolution: TypeResolution,
) -> Result<Option<ResolvedTypeName>, ParseError> {
    if has_mangled_prefix(name) {
        return Err(ParseError::sqlstate(
            ERRCODE_UNDEFINED_OBJECT,
            format!("type \"{name}\" does not exist"),
        ));
    }
    if let Some(schema) = schema {
        turso_pg_parser::schema_qualifier(schema)?;
    }
    let key = match resolution {
        TypeResolution::Existing => Ok(match resolve_type(conn, schema, name) {
            Some(ResolvedType::User(type_def)) => Some(type_def.to_string()),
            Some(ResolvedType::UserArray(element)) => {
                return Ok(Some(ResolvedTypeName::Array(element.to_string())))
            }
            _ => None,
        }),
        TypeResolution::Dropped => {
            // As in PostgreSQL, a role without USAGE on the schema learns
            // that, not whether the schema has the type.
            if let Some(schema) = schema {
                if namespace_exists(conn, schema) && !has_schema_usage(conn, schema) {
                    return Err(ParseError::sqlstate(
                        ERRCODE_INSUFFICIENT_PRIVILEGE,
                        format!("permission denied for schema {schema}"),
                    ));
                }
            }
            match resolve_type(conn, schema, name) {
                Some(ResolvedType::User(type_def)) => Ok(Some(type_def.to_string())),
                Some(_) => Ok(None),
                None => Ok(missing_type_key(conn, schema, name)),
            }
        }
        TypeResolution::Created => created_type_key(conn, schema, name).map(Some),
        TypeResolution::CastTarget { dimensions } => {
            cast_target_key(conn, schema, name, dimensions)
        }
    }?;
    Ok(key.map(ResolvedTypeName::Scalar))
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
        Some(ResolvedType::User(type_def)) => Ok(Some(type_def.to_string())),
        Some(ResolvedType::BuiltIn(_)) => Ok(None),
        Some(ResolvedType::RowOfRelation) => Err(unsupported_cast_target(&written_name)),
        Some(ResolvedType::UserArray(_) | ResolvedType::RowArray) => {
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
        Some(ResolvedType::BuiltIn(row)) => super::array_element(row).is_some(),
        Some(ResolvedType::User(_) | ResolvedType::RowOfRelation) => false,
        Some(ResolvedType::UserArray(_) | ResolvedType::RowArray) => true,
        None => false,
    }
}

fn unsupported_cast_target(written_name: &str) -> ParseError {
    ParseError::sqlstate(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("casts of type {written_name} are not supported"),
    )
}

/// The SQLSTATE and the message for `written_name`, a name that no type has.
pub(crate) fn missing_type(
    conn: &Connection,
    schema: Option<&str>,
    written_name: &str,
) -> (&'static str, String) {
    match schema {
        Some(schema) if !namespace_exists(conn, schema) => (
            ERRCODE_INVALID_SCHEMA_NAME,
            format!("schema \"{schema}\" does not exist"),
        ),
        Some(schema) if !has_schema_usage(conn, schema) => (
            ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied for schema {schema}"),
        ),
        _ => (
            ERRCODE_UNDEFINED_OBJECT,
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
                ERRCODE_INVALID_SCHEMA_NAME,
                "no schema has been selected to create in",
            )
        })?,
    };
    // FIXME(pg-namespace): pg_catalog and information_schema are refused by name. The privileges of their pg_namespace rows replace this.
    if matches!(schema_name.as_str(), "pg_catalog" | "information_schema") {
        return Err(ParseError::sqlstate(
            ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied to create \"{schema_name}.{name}\""),
        ));
    }
    let namespace = conn.qualifier(&schema_name).ok_or_else(|| {
        ParseError::sqlstate(
            ERRCODE_INVALID_SCHEMA_NAME,
            format!("schema \"{schema_name}\" does not exist"),
        )
    })?;
    if namespace.database_id() != MAIN_DB_ID {
        return Err(ParseError::sqlstate(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("a type in schema \"{schema_name}\" is not supported"),
        ));
    }
    Ok(TypeKey::new(namespace.target.id, name).to_string())
}
