//! PostgreSQL's json type.

use super::{FormatName, RegisteredType};
use crate::error::sqlstate_error;
use crate::functions::{invalid_json, jsonb_text, skip_json_whitespace};
use turso_core::ast;
use turso_core::types::{Conversion, Order, TextInput, Type};
use turso_core::{LimboError, Result, Value};
use turso_pg_parser::sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE};

/// PostgreSQL's json: JSON text, stored exactly as it is written, with its
/// spaces, the order of its fields and fields with the same name. Only the
/// syntax is checked. The json of core keeps the compact form that SQLite's
/// json() gives instead.
#[derive(Debug)]
pub(super) struct Json;

impl Type for Json {
    fn name(&self) -> &str {
        "json"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("text".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| json_input(text))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(json_encode))
    }

    fn order(&self) -> Order {
        Order::Unordered
    }
}

impl RegisteredType for Json {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("json")
    }
}

/// The json value that `text` is, as PostgreSQL's json_in reads it: the text
/// itself, when it is JSON.
fn json_input(text: &str) -> Result<Value> {
    check_json_syntax(text)?;
    Ok(Value::build_text(text.to_string()))
}

/// Stores a json value as its text. Text must be JSON. Another value, such
/// as the result of a function that returns json, is stored as its text.
fn json_encode(value: &Value, _params: &[Value]) -> Result<Value> {
    match value {
        Value::Text(text) => json_input(text.as_str()),
        Value::Null => Ok(Value::Null),
        other => json_input(&other.to_string()),
    }
}

/// Fails with 22P02 when `text` is not JSON. As in PostgreSQL, the escapes of
/// strings are not checked further: `"\ud800"` and `"\u0000"` are json.
fn check_json_syntax(text: &str) -> Result<()> {
    serde_json::from_str::<serde::de::IgnoredAny>(text)
        .map(|_| ())
        .map_err(|_| invalid_json())
}

/// PostgreSQL's jsonb: a JSON value stored in the form jsonb_out writes it,
/// as text such as `{"a": 1, "b": [1, 2]}`. An object keeps one field of each
/// name, the last one, and its fields are ordered by the length of their
/// names and then by their bytes. A number is written as numeric writes it,
/// with the decimal places of its text, so `1` and `1.0` are stored apart.
///
// FIXME(pg-jsonb-order): PostgreSQL compares jsonb values by the jsonb order
// of its btree operator class (compareJsonbContainers): `1` equals `1.0`, and
// `[10]` sorts after `[9]`. The engine compares the stored text, so `=`,
// UNIQUE and DISTINCT tell `1` and `1.0` apart, and ORDER BY a jsonb column
// fails because the type has no `<`. An order of the type, as core's
// TypeOrdering gives numeric and arrays one, replaces this.
///
/// Older versions stored a jsonb value in the binary form of SQLite's
/// jsonb(), as the jsonb of core does. The frontend does not convert that
/// form: writing such a value fails with 0A000, and reading a stored one gives
/// its bytes. That is a choice. jsonb columns are custom types, which are an
/// experimental feature, so a file that has them need not open in a newer
/// version.
#[derive(Debug)]
pub(super) struct Jsonb;

impl Type for Jsonb {
    fn name(&self) -> &str {
        "jsonb"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("text".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "text"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| jsonb_input(text))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(jsonb_encode))
    }

    fn casts_to_numbers_and_booleans(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Unordered
    }
}

impl RegisteredType for Jsonb {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("jsonb")
    }
}

/// The jsonb value that `text` is, as PostgreSQL's jsonb_in reads it.
fn jsonb_input(text: &str) -> Result<Value> {
    Ok(Value::build_text(jsonb_text(text)?))
}

/// Stores a jsonb value in the form jsonb_out writes it.
fn jsonb_encode(value: &Value, _params: &[Value]) -> Result<Value> {
    match value {
        Value::Text(text) => jsonb_input(text.as_str()),
        Value::Null => Ok(Value::Null),
        Value::Blob(_) => Err(binary_jsonb()),
        other => jsonb_input(&other.to_string()),
    }
}

/// PostgreSQL's `json_array_length(json)` and `jsonb_array_length(jsonb)`: the
/// number of elements at the top level of an array. As in PostgreSQL, the
/// strings of the document are not decoded, so `["\u0000"]` has one element.
pub(crate) fn json_array_length(args: &[Value]) -> Result<Value> {
    let json = match &args[0] {
        Value::Text(text) => text.as_str(),
        Value::Blob(_) => return Err(binary_jsonb()),
        other => {
            return Err(LimboError::InternalError(format!(
                "{other} is not a json value"
            )))
        }
    };
    let mut start = 0;
    skip_json_whitespace(json.as_bytes(), &mut start);
    let not_an_array = |kind: &str| {
        sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("cannot get array length of a {kind}"),
            None,
        )
    };
    match json.as_bytes().get(start) {
        Some(b'[') => {
            let elements: Vec<serde::de::IgnoredAny> =
                serde_json::from_str(json).map_err(|_| invalid_json())?;
            Ok(Value::from_i64(elements.len() as i64))
        }
        Some(b'{') => Err(not_an_array("non-array")),
        _ => Err(not_an_array("scalar")),
    }
}

/// The error for a value in the binary form of SQLite's jsonb(), which an
/// older version stored in a jsonb column.
fn binary_jsonb() -> LimboError {
    sqlstate_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "a jsonb value in the binary form of an older version is not supported",
        None,
    )
}
