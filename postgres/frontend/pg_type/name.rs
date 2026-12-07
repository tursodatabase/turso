//! PostgreSQL's name type.

use super::{FormatName, RegisteredType};
use turso_core::ast;
use turso_core::types::{Conversion, Order, StrictType, Subscript, TextInput, Type};
use turso_core::{Result, Value};
use turso_pg_parser::translator::clip_to_identifier_length;

/// The highest subscript of a name: its longest length in bytes.
const MAX_NAME_SUBSCRIPT: i64 = 63;

/// PostgreSQL's name: the type of the names of the objects in the catalogs.
/// It holds at most 63 bytes of text, and a longer text is cut.
#[derive(Debug)]
pub(super) struct Name;

impl Type for Name {
    fn name(&self) -> &str {
        "name"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("text".to_string()),
        }]
    }

    fn stored_as(&self) -> StrictType {
        StrictType::TEXT
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| name_input(text))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(name_encode))
    }

    fn subscript(&self) -> Option<Subscript> {
        Some(name_subscript)
    }

    fn accepts_collate(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

/// The name that `text` is, as `namein` reads it: the text cut before the
/// first character that does not end within 63 bytes.
pub(crate) fn name_input(text: &str) -> Result<Value> {
    Ok(Value::build_text(
        clip_to_identifier_length(text).to_string(),
    ))
}

/// The byte of `name` at `subscript`, as PostgreSQL's raw array subscripts
/// of a name give it: from 0 to 63, empty past the end of the name. A byte
/// that is not ASCII is not text, so it gives NULL.
fn name_subscript(name: &str, subscript: i64) -> Option<String> {
    if !(0..=MAX_NAME_SUBSCRIPT).contains(&subscript) {
        return None;
    }
    match name.as_bytes().get(subscript as usize) {
        None => Some(String::new()),
        Some(byte) if byte.is_ascii() => Some(char::from(*byte).to_string()),
        Some(_) => None,
    }
}

/// A text that is stored in a column, or compared with one, is cut as the
/// INPUT cuts it.
fn name_encode(value: &Value, _params: &[Value]) -> Result<Value> {
    match value {
        Value::Text(text) => name_input(text.as_str()),
        other => Ok(other.clone()),
    }
}

impl RegisteredType for Name {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("name")
    }
}
