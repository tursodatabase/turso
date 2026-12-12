//! The PostgreSQL text of a value: what the pgwire server sends for a value
//! in text format, and what `COPY ... TO STDOUT` writes before its escaping.

mod pgwire_text;

use crate::catalog::regclass_text;
use crate::pg_type::{regtype_text, vector_text};
pub(crate) use pgwire_text::encode_bytea;
use std::borrow::Cow;
use std::sync::Arc;
use turso_core::types::TextOutput;
use turso_core::{ColumnTypeKind, Connection, Numeric, Value};

/// How the values of a column are written as PostgreSQL text. turso_pg stores
/// a boolean as an integer and a timestamptz as text without its offset, so
/// for these columns the stored value is not the text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextType {
    /// The stored value as it is.
    Plain,
    /// The value prints as the OUTPUT of its type.
    Output(TextOutput),
    /// Text without an offset gets `+00`.
    TimestampTz,
    /// An integer prints as the name of the relation that has it as oid.
    RegClass,
    /// An integer prints as the name of the type that has it as oid.
    RegType,
    /// An integer prints as the name of the schema that has it as oid.
    RegNamespace,
    /// An integer prints as the name of the role that has it as oid.
    RegRole,
    /// An int2vector or an oidvector prints as its elements, separated by spaces.
    Vector,
}

impl TextType {
    /// The text type of result column `index` of `stmt`.
    pub fn of_column(stmt: &crate::Statement, index: usize) -> Self {
        let info = stmt
            .get_column_type_info(index)
            .expect("the PostgreSQL dialect enables custom types");
        let Some(info) = info else {
            return TextType::Plain;
        };
        if matches!(info.kind, ColumnTypeKind::Struct | ColumnTypeKind::Union) {
            return TextType::Plain;
        }
        if let (0, Some(output)) = (info.array_dimensions, info.output) {
            return TextType::Output(output);
        }
        std::iter::once(info.declared_name.as_str())
            .chain(info.base_type.as_deref())
            .find_map(|name| match info.array_dimensions {
                0 => Self::of_special_name(name),
                _ => None,
            })
            .unwrap_or(TextType::Plain)
    }

    fn of_special_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "TIMESTAMPTZ" => Some(TextType::TimestampTz),
            "REGCLASS" => Some(TextType::RegClass),
            "REGTYPE" => Some(TextType::RegType),
            "REGNAMESPACE" => Some(TextType::RegNamespace),
            "REGROLE" => Some(TextType::RegRole),
            "INT2VECTOR" | "OIDVECTOR" => Some(TextType::Vector),
            _ => None,
        }
    }
}

/// Writes `value`, a value of the type named `type_name` such as `float8` or
/// `mood[]`, as the output function of that type does. None for NULL.
pub(crate) fn output_function_call(
    connection: &Arc<Connection>,
    value: &Value,
    type_name: &str,
) -> turso_core::Result<Option<String>> {
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    let element_type = type_name.trim_end_matches("[]");
    let is_array = element_type.len() != type_name.len();
    let output = connection.current_schema().type_output(element_type, true);
    if is_array {
        let written = turso_core::array_text(value, connection.dialect().as_ref(), output.clone());
        if let Some(text) = written {
            return text.map(Some);
        }
    }
    let text_type = match output {
        Some(output) => TextType::Output(output),
        None => TextType::of_special_name(element_type).unwrap_or(TextType::Plain),
    };
    Ok(value_text(value, &text_type, connection).map(Cow::into_owned))
}

/// The PostgreSQL text of `value` in a column of type `text_type`, or `None`
/// for NULL.
pub fn value_text<'a>(
    value: &'a Value,
    text_type: &TextType,
    connection: &Arc<Connection>,
) -> Option<Cow<'a, str>> {
    if let (TextType::Output(output), false) = (text_type, matches!(value, Value::Null)) {
        if let Ok(text) = output.write(value) {
            return Some(Cow::Owned(text));
        }
    }
    let text = match value {
        Value::Null => return None,
        Value::Numeric(Numeric::Integer(i)) if *text_type == TextType::RegClass => {
            Cow::Owned(regclass_text(connection, *i))
        }
        Value::Numeric(Numeric::Integer(i)) if *text_type == TextType::RegType => {
            Cow::Owned(regtype_text(connection, *i))
        }
        Value::Numeric(Numeric::Integer(i)) if *text_type == TextType::RegNamespace => {
            Cow::Owned(crate::pg_type::regnamespace_text(connection, *i))
        }
        Value::Numeric(Numeric::Integer(i)) if *text_type == TextType::RegRole => {
            Cow::Owned(crate::pg_type::regrole_text(connection, *i))
        }
        Value::Numeric(Numeric::Integer(i)) => Cow::Owned(pgwire_text::encode_integer(*i)),
        Value::Numeric(Numeric::Float(f)) => {
            Cow::Owned(crate::functions::float8_text(f64::from(*f)))
        }
        Value::Text(text) => {
            let text = text.as_str();
            // A timestamptz stored without an offset is in UTC. The `+00`
            // makes clients read it as UTC, not as local time.
            if *text_type == TextType::TimestampTz
                && !text.contains('+')
                && !text.contains('Z')
                && !text.ends_with("-00")
            {
                Cow::Owned(format!("{text}+00"))
            } else {
                Cow::Borrowed(text)
            }
        }
        Value::Blob(bytes) if *text_type == TextType::Vector => match vector_text(bytes) {
            Some(text) => Cow::Owned(text),
            None => Cow::Owned(pgwire_text::encode_bytea(bytes, false)),
        },
        Value::Blob(bytes) => Cow::Owned(pgwire_text::encode_bytea(bytes, false)),
    };
    Some(text)
}
