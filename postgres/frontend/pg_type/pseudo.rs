//! The pseudo-types of PostgreSQL, such as void, record and anyelement: the
//! types of expressions and of function results, which no column or domain
//! has.

use super::{FormatName, RegisteredType};
use turso_core::ast;
use turso_core::types::{Order, TextInput, Type};

#[derive(Debug)]
pub(super) struct Pseudo(pub(super) &'static str);

impl Type for Pseudo {
    fn name(&self) -> &str {
        self.0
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
        // record_in needs a row descriptor. SQL cannot supply one for
        // an anonymous record, even when the literal looks like a row.
        match self.0 {
            "record" => Some(|_, _| {
                Err(super::sqlstate_error(
                    super::SQLSTATE_FEATURE_NOT_SUPPORTED,
                    "input of anonymous composite types is not implemented",
                    None,
                ))
            }),
            _ => None,
        }
    }

    fn is_pseudo(&self) -> bool {
        true
    }

    fn accepts_collate(&self) -> bool {
        true
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

impl RegisteredType for Pseudo {
    fn format_name(&self) -> FormatName {
        FormatName::Plain(self.0)
    }
}
