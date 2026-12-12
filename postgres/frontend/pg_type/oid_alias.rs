//! The types that are the oid of an object of the catalog: regclass, the oid
//! of a relation, regtype, the oid of a type, regnamespace, the oid of a
//! schema, and regrole, the oid of a role.

use super::oid::oid_coerce;
use super::regnamespace::regnamespace_oid_of_text;
use super::regrole::regrole_oid_of_text;
use super::regtype::regtype_oid_of_text;
use super::{FormatName, RegisteredType};
use std::sync::Arc;
use turso_core::ast;
use turso_core::types::{Conversion, Order, TextInput, Type};
use turso_core::{Connection, LimboError, Result, Value};

/// An oid alias value is the oid of the object, stored as that integer.
#[derive(Debug, Clone, Copy)]
pub(super) enum OidAlias {
    Class,
    Type,
    Namespace,
    Role,
}

impl OidAlias {
    /// The oid of the object that `text` names. The input of an oid alias
    /// looks the object up, so it needs a connection.
    fn read(self, connection: Option<&Arc<Connection>>, text: &str) -> Result<Value> {
        let connection = connection.ok_or_else(|| {
            LimboError::InternalError(format!("the input of {} needs a connection", self.name()))
        })?;
        let oid = match self {
            OidAlias::Class => crate::catalog::regclass_oid_of_text(connection, text)?,
            OidAlias::Type => regtype_oid_of_text(connection, text)?,
            OidAlias::Namespace => regnamespace_oid_of_text(connection, text)?,
            OidAlias::Role => regrole_oid_of_text(connection, text)?,
        };
        Ok(Value::from_i64(oid))
    }

    fn name(self) -> &'static str {
        match self {
            OidAlias::Class => "regclass",
            OidAlias::Type => "regtype",
            OidAlias::Namespace => "regnamespace",
            OidAlias::Role => "regrole",
        }
    }
}

impl Type for OidAlias {
    fn name(&self) -> &str {
        OidAlias::name(*self)
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("any".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn input(&self) -> Option<TextInput> {
        Some(match self {
            OidAlias::Class => |connection, text| OidAlias::Class.read(connection, text),
            OidAlias::Type => |connection, text| OidAlias::Type.read(connection, text),
            OidAlias::Namespace => |connection, text| OidAlias::Namespace.read(connection, text),
            OidAlias::Role => |connection, text| OidAlias::Role.read(connection, text),
        })
    }

    fn coerce(&self) -> Option<Conversion> {
        Some(Conversion::Function(oid_coerce))
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

impl RegisteredType for OidAlias {
    fn format_name(&self) -> FormatName {
        FormatName::Plain(OidAlias::name(*self))
    }
}
