//! PostgreSQL's interval type. A value is stored as a blob of 16 bytes: the
//! microseconds, the days and the months, in the order and with the widths of
//! PostgreSQL's `Interval`, each in little-endian byte order. `infinity` and
//! `-infinity` have every field at its largest or its smallest value.

mod aggregate;
mod arithmetic;
mod input;
mod operators;
mod output;

use super::super::{FormatName, RegisteredType};
use crate::error::sqlstate_error;
pub(crate) use aggregate::{register_interval_aggregates, INTERVAL_AVG, INTERVAL_SUM};
pub(crate) use arithmetic::{
    date_minus_interval, date_plus_interval, date_plus_time, interval_difference, interval_divide,
    interval_justify_days, interval_justify_hours, interval_justify_interval, interval_minus,
    interval_multiply, interval_negate, interval_out_of_range, interval_plus, interval_to_time,
    interval_truncate, make_interval, time_difference, time_minus_interval, time_plus_interval,
    time_to_interval, timestamp_age, timestamp_minus_interval, timestamp_plus_interval_of,
};
use input::interval_input;
pub(crate) use operators::{
    register_interval_operator_functions, IntervalOperator, StoredInterval,
};
use output::interval_output;
pub(crate) use output::{interval_text, Fields};
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use turso_core::ast;
use turso_core::type_ordering::{OrderingDef, TypeOrdering};
use turso_core::types::{Conversion, Order, TextInput, TextOutput, Type, ValueRef};
use turso_core::{Result, Value};
use turso_pg_parser::sqlstate::SQLSTATE_DATATYPE_MISMATCH;

const STORED_LEN: usize = 16;

/// An interval as PostgreSQL keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Interval {
    pub(crate) month: i32,
    pub(crate) day: i32,
    pub(crate) time: i64,
}

impl Interval {
    pub(crate) const NOBEGIN: Self = Self {
        month: i32::MIN,
        day: i32::MIN,
        time: i64::MIN,
    };
    pub(crate) const NOEND: Self = Self {
        month: i32::MAX,
        day: i32::MAX,
        time: i64::MAX,
    };

    pub(crate) fn is_nobegin(self) -> bool {
        self == Self::NOBEGIN
    }

    pub(crate) fn is_noend(self) -> bool {
        self == Self::NOEND
    }

    pub(crate) fn is_finite(self) -> bool {
        !self.is_nobegin() && !self.is_noend()
    }

    pub(crate) fn to_value(self) -> Value {
        let mut bytes = [0u8; STORED_LEN];
        bytes[..8].copy_from_slice(&self.time.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.day.to_le_bytes());
        bytes[12..].copy_from_slice(&self.month.to_le_bytes());
        Value::from_slice(&bytes).expect("16 bytes fit in memory")
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let bytes: &[u8; STORED_LEN] = bytes.try_into().ok()?;
        Some(Self {
            time: i64::from_le_bytes(bytes[..8].try_into().ok()?),
            day: i32::from_le_bytes(bytes[8..12].try_into().ok()?),
            month: i32::from_le_bytes(bytes[12..].try_into().ok()?),
        })
    }

    pub(crate) fn from_value(value: &Value) -> Result<Self> {
        match value {
            Value::Blob(bytes) => Self::from_bytes(bytes),
            _ => None,
        }
        .ok_or_else(|| {
            sqlstate_error(
                SQLSTATE_DATATYPE_MISMATCH,
                format!("the value {value} is not a stored interval"),
                None,
            )
        })
    }

    /// `interval_cmp_value`: the interval in microseconds, with a month of 30
    /// days and a day of 24 hours.
    pub(crate) fn span(self) -> i128 {
        let days = i64::from(self.month) * 30 + i64::from(self.day);
        i128::from(self.time) + i128::from(days) * i128::from(super::calendar::USECS_PER_DAY)
    }

    pub(crate) fn sign(self) -> Ordering {
        self.span().cmp(&0)
    }
}

/// The type interval, without the fields and the precision that
/// `interval day to second(3)` gives.
#[derive(Debug, Clone, Copy)]
pub(crate) struct IntervalType;

impl Type for IntervalType {
    fn name(&self) -> &str {
        "interval"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("any".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "blob"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| interval_input(text))
    }

    fn output(&self) -> Option<TextOutput> {
        Some(TextOutput::from_fn(interval_output))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(encode_interval))
    }

    fn order(&self) -> Order {
        Order::Own(TypeOrdering::new(&INTERVAL_ORDERING))
    }
}

impl RegisteredType for IntervalType {
    fn format_name(&self) -> FormatName {
        FormatName::Plain("interval")
    }
}

/// Text is read with the INPUT, and a blob is the stored form.
fn encode_interval(value: &Value, _params: &[Value]) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Text(text) => interval_input(text.as_str()),
        Value::Blob(_) => Interval::from_value(value).map(|_| value.clone()),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not of type interval"),
            None,
        )),
    }
}

static INTERVAL_ORDERING: OrderingDef = OrderingDef {
    name: "interval",
    compare: compare_values,
    compare_operands: None,
    reads_text_operands: false,
    hash: hash_value,
};

fn stored(value: ValueRef) -> Option<Interval> {
    match value {
        ValueRef::Blob(bytes) => Interval::from_bytes(bytes),
        _ => None,
    }
}

fn rank(value: ValueRef) -> u8 {
    match value {
        ValueRef::Null => 0,
        _ if stored(value).is_some() => 1,
        _ => 2,
    }
}

/// NULL first, then intervals by their span, then any other value in SQLite's
/// order.
fn compare_values(left: ValueRef, right: ValueRef) -> Ordering {
    match (stored(left), stored(right)) {
        (Some(left), Some(right)) => left.span().cmp(&right.span()),
        _ => rank(left)
            .cmp(&rank(right))
            .then_with(|| match (left, right) {
                (ValueRef::Null, _) | (_, ValueRef::Null) => Ordering::Equal,
                _ => left.cmp(&right),
            }),
    }
}

fn hash_value(value: ValueRef, mut state: &mut dyn Hasher) {
    match (value, stored(value)) {
        (_, Some(interval)) => {
            1u8.hash(&mut state);
            interval.span().hash(&mut state);
        }
        (ValueRef::Null, _) => 0u8.hash(&mut state),
        (ValueRef::Numeric(turso_core::Numeric::Integer(integer)), _) => {
            2u8.hash(&mut state);
            integer.hash(&mut state);
        }
        (ValueRef::Numeric(turso_core::Numeric::Float(float)), _) => {
            2u8.hash(&mut state);
            f64::from(float).to_bits().hash(&mut state);
        }
        (ValueRef::Text(text), _) => {
            3u8.hash(&mut state);
            text.as_str().hash(&mut state);
        }
        (ValueRef::Blob(bytes), _) => {
            4u8.hash(&mut state);
            bytes.hash(&mut state);
        }
    }
}
