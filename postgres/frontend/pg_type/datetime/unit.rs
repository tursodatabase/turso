//! The unit that a function of dates takes as a name, and the errors of a unit
//! that a type does not have.

use crate::error::sqlstate_error;
use turso_core::{LimboError, Result};
use turso_pg_parser::datetime_unit::DatetimeUnit;
use turso_pg_parser::sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE};
use turso_pg_parser::translator::clip_to_identifier_length;

/// The unit of a truncation, and its name as PostgreSQL writes it in an error.
pub(super) fn truncation_unit(field: &str, type_name: &str) -> Result<(DatetimeUnit, String)> {
    let name = lower_identifier(field);
    match DatetimeUnit::parse(&name) {
        Some(unit) => Ok((unit, name)),
        None => Err(not_recognized(&name, type_name)),
    }
}

/// `downcase_truncate_identifier`.
pub(super) fn lower_identifier(units: &str) -> String {
    clip_to_identifier_length(&units.to_ascii_lowercase()).to_string()
}

pub(super) fn not_recognized(name: &str, type_name: &str) -> LimboError {
    sqlstate_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("unit \"{name}\" not recognized for type {type_name}"),
        None,
    )
}

pub(super) fn not_supported(name: &str, type_name: &str, detail: Option<String>) -> LimboError {
    sqlstate_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("unit \"{name}\" not supported for type {type_name}"),
        detail,
    )
}
