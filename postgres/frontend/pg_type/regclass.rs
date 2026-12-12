//! PostgreSQL's regclass type: the oid of a relation.

use super::oid::oid_input;
use crate::error::sqlstate_error;
use turso_core::{LimboError, Numeric, Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_NAME, SQLSTATE_SYNTAX_ERROR,
};

/// What the text of a regclass says.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RegClassInput {
    Oid(i64),
    Name {
        schema: Option<String>,
        name: String,
    },
}

/// Reads `text` as PostgreSQL's regclass input does: digits only are an oid,
/// and anything else is a relation name with an optional schema, where an
/// unquoted part is lowercase and a quoted part keeps its case.
pub(crate) fn parse_regclass(text: &str) -> Result<RegClassInput> {
    if let Some(oid) = dash_or_oid(text)? {
        return Ok(RegClassInput::Oid(oid));
    }
    let mut parts = qualified_names(text)?;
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
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("cross-database references are not implemented: \"{text}\""),
            None,
        )),
        _ => Err(sqlstate_error(
            SQLSTATE_SYNTAX_ERROR,
            format!("improper relation name (too many dotted names): {text}"),
            None,
        )),
    }
}

/// The oid that `text` gives with no lookup: `-` is 0 and digits only are an
/// oid. Other text is the name of an object.
pub(super) fn dash_or_oid(text: &str) -> Result<Option<i64>> {
    if text == "-" {
        return Ok(Some(0));
    }
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }
    match oid_input(text)? {
        Value::Numeric(Numeric::Integer(oid)) => Ok(Some(oid)),
        other => unreachable!("oid input gives an integer, not {other:?}"),
    }
}

/// The name that `text` gives when it is one identifier with no qualifier.
pub(super) fn single_name(text: &str) -> Result<String> {
    <[String; 1]>::try_from(qualified_names(text)?)
        .map(|[name]| name)
        .map_err(|_| invalid_name_syntax())
}

/// The identifiers of a dotted name, as PostgreSQL's SplitIdentifierString
/// reads them.
fn qualified_names(text: &str) -> Result<Vec<String>> {
    match turso_pg_parser::split_identifier_string(text, '.') {
        Some(names) if !names.is_empty() => Ok(names),
        _ => Err(invalid_name_syntax()),
    }
}

fn invalid_name_syntax() -> LimboError {
    sqlstate_error(SQLSTATE_INVALID_NAME, "invalid name syntax", None)
}
