//! Reading object names and schema names from libpg_query nodes. A qualified
//! name such as `public.t` is a list of string nodes, one for each part.

use crate::pg_query;
use crate::ParseError;
use turso_pg_catalog::errcodes::ERRCODE_INVALID_SCHEMA_NAME;

pub(crate) fn extract_key_columns(
    keys: &[pg_query::protobuf::Node],
) -> Result<Vec<String>, ParseError> {
    use pg_query::protobuf::node::Node;

    let mut cols = Vec::new();
    for key_node in keys {
        let Some(Node::String(s)) = &key_node.node else {
            return Err(ParseError::sqlstate(
                turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                "expected a name",
            ));
        };
        cols.push(s.sval.clone());
    }
    Ok(cols)
}

/// What the name of an object of a namespace starts with in stored text.
const MANGLED_NAME_PREFIX: &str = "__turso_ns";

pub(crate) fn is_mangled_name(name: &str) -> bool {
    name.starts_with(MANGLED_NAME_PREFIX)
}

pub(crate) fn strip_mangled_prefix(name: &str) -> Option<&str> {
    name.strip_prefix(MANGLED_NAME_PREFIX)
}

pub(crate) fn is_pg_catalog(schema: &str) -> bool {
    schema == "pg_catalog"
}

/// The schema that a qualifier written in a statement names. PostgreSQL has
/// no schema called main or temp: those name databases of the engine, and
/// an object stored under them would be in no schema the catalogs show.
pub fn schema_qualifier(schema: &str) -> Result<&str, ParseError> {
    if schema == "main" || schema == "temp" {
        return Err(ParseError::sqlstate(
            ERRCODE_INVALID_SCHEMA_NAME,
            format!("schema \"{schema}\" does not exist"),
        ));
    }
    Ok(map_schema_name(schema))
}

/// Maps a PostgreSQL schema name to the Turso schema that holds its tables.
fn map_schema_name(schema: &str) -> &str {
    match schema {
        "pg_catalog" | "information_schema" => "main",
        _ => schema,
    }
}
