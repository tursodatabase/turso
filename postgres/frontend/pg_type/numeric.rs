//! PostgreSQL's numeric.

use super::{type_param, FormatName, RegisteredType};
use turso_core::ast;
use turso_core::schema::{OperatorArg, OperatorSignature, RangeOffsets};
use turso_core::type_ordering::TypeOrdering;
use turso_core::types::{Order, TextInput, TextOutput, Type};
use turso_core::{
    fit_stored_numeric, format_numeric_text, numeric_typmod_error, stored_numeric_from_text,
    stored_numeric_text, LimboError, Numeric, Result, Value,
};

/// An exact decimal number. `numeric(precision, scale)` limits the digits; a
/// column declared `numeric` has no limits. A value is stored as a blob that
/// sorts in the order of the numbers, and takes `NaN` and the infinities.
#[derive(Debug, Clone, Copy)]
pub struct NumericType;

impl RegisteredType for NumericType {
    fn format_name(&self) -> FormatName {
        FormatName::Numeric
    }

    fn type_modifier(&self, modifiers: &[i64]) -> Result<Option<i64>, super::InvalidModifier> {
        const SCALE_MASK: i64 = 0x7ff;
        let (precision, scale) = match modifiers {
            [precision] => (*precision, 0),
            [precision, scale] => (*precision, *scale),
            _ => {
                return Err(super::InvalidModifier(
                    "invalid NUMERIC type modifier".to_string(),
                ))
            }
        };
        if let Some(message) = numeric_typmod_error(precision, scale) {
            return Err(super::InvalidModifier(message));
        }
        Ok(Some(
            ((precision << 16) | (scale & SCALE_MASK)) + super::VARHDRSZ,
        ))
    }
}

impl Type for NumericType {
    fn name(&self) -> &str {
        "numeric"
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![
            type_param("value", "any"),
            type_param("precision", "integer"),
            type_param("scale", "integer"),
        ]
    }

    fn base(&self) -> &str {
        "blob"
    }

    fn input(&self) -> Option<TextInput> {
        Some(|_, text| stored_numeric_from_text(text))
    }

    fn output(&self) -> Option<TextOutput> {
        Some(TextOutput::from_fn(numeric_output))
    }

    fn params_optional(&self) -> bool {
        true
    }

    fn range_offsets(&self) -> RangeOffsets {
        RangeOffsets::Numeric
    }

    fn order(&self) -> Order {
        Order::Own(TypeOrdering::numeric())
    }

    /// FIXME(pg-catalog): `numeric op x` and `x op numeric` for `+ - * / %`, and `-numeric`, compute exactly and give a numeric, as the rows of `pg_operator` for numeric say. With a REAL value `+ - * /` run SQLite's operator and give a REAL, as PostgreSQL gives a float8; `%` with a REAL value does not exist, and a numeric has no other operators. The rows of `pg_operator` and the implicit casts of `pg_cast` replace this.
    fn operator_signatures(&self) -> Vec<OperatorSignature> {
        use OperatorArg::{Exact, Real, Value};
        let mut signatures = Vec::new();
        for (op, func) in [
            ("+", "pg_numeric_add"),
            ("-", "pg_numeric_sub"),
            ("*", "pg_numeric_mul"),
            ("/", "pg_numeric_div"),
            ("%", "pg_numeric_mod"),
        ] {
            for args in [[Value, Value], [Value, Exact], [Exact, Value]] {
                signatures.push(call(op, &args, func));
            }
            if op != "%" {
                for args in [[Value, Real], [Real, Value]] {
                    signatures.push(OperatorSignature {
                        op,
                        args: args.to_vec(),
                        func: None,
                        result: None,
                    });
                }
            }
        }
        signatures.push(call("-", &[Value], "pg_numeric_neg"));
        signatures
    }
}

/// `numeric(numeric, int4)` (numeric.c): `value` as a numeric with the
/// precision and the scale that the type modifier `typmod` holds. A type
/// modifier of -1 has none.
pub(crate) fn numeric_modifier_coercion(value: &Value, typmod: i64) -> Result<Value> {
    if typmod < super::VARHDRSZ {
        return Ok(value.clone());
    }
    let [precision, scale] = numeric_modifiers(typmod - super::VARHDRSZ);
    fit_stored_numeric(value, &Value::from_i64(precision), &Value::from_i64(scale))
}

/// The low 11 bits of a numeric modifier hold a signed scale.
pub(super) fn numeric_modifiers(modifier: i64) -> [i64; 2] {
    let precision = (modifier >> 16) & 0xffff;
    let scale = ((modifier & 0x7ff) ^ 0x400) - 0x400;
    [precision, scale]
}

/// The text of a numeric as it is read. An element of an array can still hold
/// the integer or the REAL that was written.
fn numeric_output(value: &Value) -> Result<String> {
    match value {
        Value::Text(text) => Ok(text.as_str().to_string()),
        Value::Blob(stored) => stored_numeric_text(stored),
        Value::Numeric(Numeric::Integer(integer)) => Ok(integer.to_string()),
        Value::Numeric(Numeric::Float(float)) => {
            format_numeric_text(&f64::from(*float).to_string())
        }
        other => Err(LimboError::InternalError(format!(
            "a numeric reads as text, got {}",
            other.value_type()
        ))),
    }
}

/// The signature of an operator that runs the SQL function `func`, which
/// returns a numeric.
fn call(op: &'static str, args: &[OperatorArg], func: &str) -> OperatorSignature {
    OperatorSignature {
        op,
        args: args.to_vec(),
        func: Some(func.to_string()),
        result: Some("numeric"),
    }
}
