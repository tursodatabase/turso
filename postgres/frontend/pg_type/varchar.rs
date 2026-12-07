//! PostgreSQL's varchar.

use super::{type_param, FormatName, RegisteredType};
use turso_core::ast;
use turso_core::types::{Order, StrictType, TextInput, Type};
use turso_core::Value;

/// Text of at most `maxlen` characters. A column declared `varchar`, without
/// a length, has no limit.
#[derive(Debug, Clone, Copy)]
pub struct Varchar;

impl RegisteredType for Varchar {
    fn format_name(&self) -> FormatName {
        FormatName::Length("character varying")
    }

    fn type_modifier(&self, modifiers: &[i64]) -> Option<i64> {
        match modifiers {
            [length] => Some(length + super::VARHDRSZ),
            _ => None,
        }
    }
}

impl Type for Varchar {
    fn name(&self) -> &str {
        "varchar"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![type_param("value", "text"), type_param("maxlen", "integer")]
    }

    fn stored_as(&self) -> StrictType {
        StrictType::TEXT
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| Ok(Value::build_text(text.to_string())))
    }

    fn params_optional(&self) -> bool {
        true
    }

    fn accepts_collate(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}
