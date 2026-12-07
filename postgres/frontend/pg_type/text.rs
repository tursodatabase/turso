//! PostgreSQL's text.

use super::{type_param, FormatName, RegisteredType};
use turso_core::ast;
use turso_core::types::{Order, StrictType, TextInput, Type};
use turso_core::Value;

/// Text of any length.
#[derive(Debug, Clone, Copy)]
pub struct Text;

impl RegisteredType for Text {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("text")
    }
}

impl Type for Text {
    fn name(&self) -> &str {
        "text"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![type_param("value", "text")]
    }

    fn stored_as(&self) -> StrictType {
        StrictType::TEXT
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| Ok(Value::build_text(text.to_string())))
    }

    fn accepts_collate(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}
