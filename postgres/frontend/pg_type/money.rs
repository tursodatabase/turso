//! The functions of PostgreSQL's cash.c, translated to Rust. A value of money is
//! the number of cents.
//!
//! FIXME(pg-locale): PostgreSQL reads and writes money by the `lc_monetary`
//! setting. tursopg has no locale settings, so every function here uses the
//! values of the C locale: two fraction digits, `.` before them, `,` between
//! groups of three digits, `$` before the amount and `-` before the symbol.
//! The `localeconv()` of the session replaces these constants.

pub(crate) mod arithmetic;
pub(crate) mod conversion;
pub(crate) mod input_output;
pub(crate) mod proc_functions;
pub(crate) mod words;

use super::{FormatName, RegisteredType};
use crate::error::sqlstate_error;
use input_output::{cash_in, cash_out, FRACTION_DIGITS};
use turso_core::ast;
use turso_core::function::ReturnType;
use turso_core::native_ext::ScalarReturn;
use turso_core::types::{Conversion, Order, TextInput, TextOutput, Type};
use turso_core::{LimboError, Numeric, Result, Value};
use turso_pg_parser::sqlstate::{SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE};

/// The `Cash` of PostgreSQL: an amount of money in cents.
pub(crate) type Cash = i64;

/// The number of cents in a unit of money.
const SCALE: i64 = 10_i64.pow(FRACTION_DIGITS as u32);

fn money_out_of_range() -> LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "money out of range",
        None,
    )
}

/// The type money, whose values are stored as the number of cents.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Money;

impl Type for Money {
    fn name(&self) -> &str {
        "money"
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
        Some(|_, text| cash_in(text).map(Value::from_i64))
    }

    fn output(&self) -> Option<TextOutput> {
        Some(TextOutput::from_fn(money_output))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(encode_money))
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

impl RegisteredType for Money {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("money")
    }
}

fn encode_money(value: &Value, _params: &[Value]) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Text(text) => cash_in(text.as_str()).map(Value::from_i64),
        Value::Numeric(Numeric::Integer(_)) => Ok(value.clone()),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not of type money"),
            None,
        )),
    }
}

fn money_output(value: &Value) -> Result<String> {
    Ok(cash_out(stored_cash(value)?))
}

/// The number of cents that a stored money value holds.
pub(crate) fn stored_cash(value: &Value) -> Result<Cash> {
    match value {
        Value::Numeric(Numeric::Integer(cents)) => Ok(*cents),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not of type money"),
            None,
        )),
    }
}

/// An amount of money in its stored form. Returning one gives a function the
/// type `money`.
pub(crate) struct StoredMoney(pub(crate) Cash);

impl ScalarReturn for StoredMoney {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("money"));

    fn into_value(self) -> Value {
        Value::from_i64(self.0)
    }
}
