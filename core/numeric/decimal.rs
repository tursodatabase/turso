//! The `numeric` type: an exact decimal number that behaves as PostgreSQL's
//! numeric does.

mod arithmetic;
mod functions;
mod order;
mod typmod;
mod value;

pub use functions::{numeric_function, NumericFunction};
pub use order::{numeric_check_stored, numeric_compare, numeric_compare_operands, numeric_hash};
pub use typmod::numeric_typmod_error;
pub use value::Decimal;

/// The text of the numeric that `text` reads as, such as `0.002` for `2e-3`.
pub fn format_numeric_text(text: &str) -> crate::Result<String> {
    text.parse::<Decimal>().map(|value| value.to_string())
}

/// The text of the stored numeric `blob`.
pub fn stored_numeric_text(blob: &[u8]) -> crate::Result<String> {
    Decimal::from_blob(blob).map(|value| value.to_string())
}

/// The stored form of the number that `text` reads as. The text may be `NaN`
/// or an infinity.
pub fn stored_numeric_from_text(text: &str) -> crate::Result<crate::Value> {
    Ok(crate::Value::from_blob(
        Decimal::parse(text, true)?.to_blob(),
    ))
}

/// The stored numeric `value` rounded to `scale`, or an error when it has
/// more digits than `precision` allows.
pub fn fit_stored_numeric(
    value: &crate::Value,
    precision: &crate::Value,
    scale: &crate::Value,
) -> crate::Result<crate::Value> {
    crate::functions::builtin::exec_numeric_fit(value, precision, scale)
}

/// An arithmetic operator on numerics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Negate,
}

/// `left op right` as the numeric of PostgreSQL computes it, in the stored
/// form. An operand is an integer, a REAL, text, or a stored numeric, and NaN
/// and the infinities are numbers. `right` is `None` for `Negate`.
pub fn numeric_arithmetic(
    operator: NumericOperator,
    left: &crate::Value,
    right: Option<&crate::Value>,
) -> crate::Result<crate::Value> {
    use crate::Value;
    let operands = [Some(left), right];
    if operands
        .iter()
        .flatten()
        .any(|value| matches!(value, Value::Null))
    {
        return Ok(Value::Null);
    }
    let left = Decimal::from_value_with(left, true)?;
    let result = match (operator, right) {
        (NumericOperator::Negate, None) => left.neg(),
        (operator, Some(right)) => {
            let right = Decimal::from_value_with(right, true)?;
            match operator {
                NumericOperator::Add => left.add(&right)?,
                NumericOperator::Subtract => left.sub(&right)?,
                NumericOperator::Multiply => left.mul(&right)?,
                NumericOperator::Divide => left.div(&right)?,
                NumericOperator::Remainder => left.rem(&right)?,
                NumericOperator::Negate => unreachable!("negation has one operand"),
            }
        }
        (_, None) => unreachable!("a binary operator has two operands"),
    };
    Ok(Value::from_blob(result.to_blob()))
}
