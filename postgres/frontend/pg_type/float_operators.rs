//! The functions that run PostgreSQL's operators on float4 and float8, such
//! as `float4pl` for `real + real` and `float48mul` for
//! `real * double precision`.

use super::operator_function::{
    evaluate, operator_arity, register_functions, register_functions_by_oid, Step,
};
use crate::error::{division_by_zero, sqlstate_error};
use crate::operators::float_type;
use std::sync::Arc;
use turso_core::{LimboError, Numeric, OpenOptions, Result, Value};
use turso_pg_parser::sqlstate::SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FloatType {
    Float4,
    Float8,
}

impl FloatType {
    /// The number in the type's name in pg_type: 4 or 8.
    fn digits(self) -> u8 {
        match self {
            FloatType::Float4 => 4,
            FloatType::Float8 => 8,
        }
    }

    /// The name of the registered type.
    pub(crate) fn name(self) -> &'static str {
        match self {
            FloatType::Float4 => "float4",
            FloatType::Float8 => "float8",
        }
    }
}

/// An operator on floats, and the types of its operands and of its result.
/// A prefix operator has only a right operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FloatOperator {
    kind: Kind,
    left: Option<FloatType>,
    right: FloatType,
    result: FloatType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Add,
    Subtract,
    Multiply,
    Divide,
    Negate,
    Plus,
}

const TYPES: [FloatType; 2] = [FloatType::Float4, FloatType::Float8];

impl FloatOperator {
    /// FIXME(pg-catalog): This hand-codes `oprcode` of the pg_operator rows of the float types, and which pairs of them have a row. The function a row names, once pg_proc has PostgreSQL's function oids, replaces this.
    /// FIXME(pg-catalog): Only a row that takes exactly the types of the operands is found here. When an operand is an integer or a number that has no registered type next to a registered float, `implicit_cast_choice` casts it to the type of the row that PostgreSQL picks, and then this finds the row. Two operands that have no registered float, such as `1.5 + 2`, run in the engine. The implicit casts of pg_cast, applied to the operands of the chosen row for every type, replace this.
    /// The operator `op` for operands of exactly these types, `None` when
    /// PostgreSQL has no such row.
    pub(crate) fn find(
        op: &str,
        left: Option<FloatType>,
        right: FloatType,
    ) -> Option<FloatOperator> {
        Self::all().into_iter().find(|operator| {
            operator.kind.symbol() == op && operator.left == left && operator.right == right
        })
    }

    fn all() -> Vec<FloatOperator> {
        let mut operators = Vec::new();
        for left in TYPES {
            for right in TYPES {
                for kind in [Kind::Add, Kind::Subtract, Kind::Multiply, Kind::Divide] {
                    operators.push(FloatOperator {
                        kind,
                        left: Some(left),
                        right,
                        result: if left == right {
                            left
                        } else {
                            FloatType::Float8
                        },
                    });
                }
            }
            for kind in [Kind::Negate, Kind::Plus] {
                operators.push(FloatOperator {
                    kind,
                    left: None,
                    right: left,
                    result: left,
                });
            }
        }
        operators
    }

    /// The name PostgreSQL gives the function in pg_proc.
    pub(crate) fn function_name(&self) -> String {
        let types = match self.left {
            Some(left) if left != self.right => {
                format!("{}{}", left.digits(), self.right.digits())
            }
            _ => self.right.digits().to_string(),
        };
        format!("float{types}{}", self.kind.suffix())
    }

    /// The implemented operators that have a pg_operator row, with the oid of
    /// the row's function (oprcode).
    fn by_function_oid() -> impl Iterator<Item = (u32, FloatOperator)> {
        turso_pg_catalog::PG_OPERATOR.iter().filter_map(|row| {
            let left = match row.oprleft {
                0 => None,
                oid => Some(float_type(i64::from(oid))?),
            };
            let right = float_type(i64::from(row.oprright))?;
            let operator = FloatOperator::find(row.oprname, left, right)?;
            Some((row.oprcode, operator))
        })
    }

    fn step(self) -> Step<Option<f64>> {
        Arc::new(move |args| {
            evaluate(
                &self.function_name(),
                args,
                "a float",
                |value| match value {
                    Value::Numeric(Numeric::Float(float)) => Some(f64::from(*float)),
                    _ => None,
                },
                |left, right| self.run(left, right),
            )
        })
    }

    pub(crate) fn result(&self) -> FloatType {
        self.result
    }

    /// The functions of src/backend/utils/adt/float.c: an operator on two
    /// float4 computes in single precision, and every other pair in double
    /// precision.
    fn run(&self, left: Option<f64>, right: f64) -> Result<f64> {
        let Some(left) = left else {
            return Ok(match self.kind {
                Kind::Negate => -right,
                Kind::Plus => right,
                _ => unreachable!("a binary operator has a left operand"),
            });
        };
        if self.result == FloatType::Float4 {
            let (left, right) = (left as f32, right as f32);
            return Ok(f64::from(match self.kind {
                Kind::Add => float4_pl(left, right)?,
                Kind::Subtract => float4_mi(left, right)?,
                Kind::Multiply => float4_mul(left, right)?,
                Kind::Divide => float4_div(left, right)?,
                Kind::Negate | Kind::Plus => {
                    unreachable!("a prefix operator has no left operand")
                }
            }));
        }
        match self.kind {
            Kind::Add => float8_pl(left, right),
            Kind::Subtract => float8_mi(left, right),
            Kind::Multiply => float8_mul(left, right),
            Kind::Divide => float8_div(left, right),
            Kind::Negate | Kind::Plus => {
                unreachable!("a prefix operator has no left operand")
            }
        }
    }
}

impl Kind {
    fn symbol(self) -> &'static str {
        match self {
            Kind::Add | Kind::Plus => "+",
            Kind::Subtract | Kind::Negate => "-",
            Kind::Multiply => "*",
            Kind::Divide => "/",
        }
    }

    fn suffix(self) -> &'static str {
        match self {
            Kind::Add => "pl",
            Kind::Subtract => "mi",
            Kind::Multiply => "mul",
            Kind::Divide => "div",
            Kind::Negate => "um",
            Kind::Plus => "up",
        }
    }
}

/// `float4_pl`, `float4_mi`, `float4_mul` and `float4_div` of PostgreSQL
/// (src/include/utils/float.h), and the same for float8.
macro_rules! float_arithmetic {
    ($float:ty, $pl:ident, $mi:ident, $mul:ident, $div:ident) => {
        pub(super) fn $pl(val1: $float, val2: $float) -> Result<$float> {
            let result = val1 + val2;
            if result.is_infinite() && !val1.is_infinite() && !val2.is_infinite() {
                return Err(float_overflow_error());
            }
            Ok(result)
        }

        pub(super) fn $mi(val1: $float, val2: $float) -> Result<$float> {
            let result = val1 - val2;
            if result.is_infinite() && !val1.is_infinite() && !val2.is_infinite() {
                return Err(float_overflow_error());
            }
            Ok(result)
        }

        pub(super) fn $mul(val1: $float, val2: $float) -> Result<$float> {
            let result = val1 * val2;
            if result.is_infinite() && !val1.is_infinite() && !val2.is_infinite() {
                return Err(float_overflow_error());
            }
            if result == 0.0 && val1 != 0.0 && val2 != 0.0 {
                return Err(float_underflow_error());
            }
            Ok(result)
        }

        pub(super) fn $div(val1: $float, val2: $float) -> Result<$float> {
            if val2 == 0.0 && !val1.is_nan() {
                return Err(division_by_zero());
            }
            let result = val1 / val2;
            if result.is_infinite() && !val1.is_infinite() {
                return Err(float_overflow_error());
            }
            if result == 0.0 && val1 != 0.0 && !val2.is_infinite() {
                return Err(float_underflow_error());
            }
            Ok(result)
        }
    };
}

float_arithmetic!(f32, float4_pl, float4_mi, float4_mul, float4_div);
float_arithmetic!(f64, float8_pl, float8_mi, float8_mul, float8_div);

fn float_overflow_error() -> LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "value out of range: overflow",
        None,
    )
}

fn float_underflow_error() -> LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        "value out of range: underflow",
        None,
    )
}

/// FIXME(pg-catalog): The functions are registered in the engine by name only. They are not rows of pg_proc with PostgreSQL's oids, argument types and return types, so `oprcode` of their pg_operator rows is 0 and a direct call such as `float8pl(1, 2)` returns an untyped REAL. pg_proc rows under PostgreSQL's oids replace this.
pub(crate) fn register_float_operator_functions(options: OpenOptions) -> OpenOptions {
    let options = register_functions(
        options,
        FloatOperator::all().into_iter().map(|operator| {
            (
                operator.function_name(),
                operator_arity(operator.left.is_some()),
                operator.step(),
            )
        }),
    );
    register_functions_by_oid(
        options,
        FloatOperator::by_function_oid().map(|(oid, operator)| {
            (
                oid,
                operator.function_name(),
                operator_arity(operator.left.is_some()),
                operator.step(),
            )
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::{FloatOperator, FloatType};
    use FloatType::{Float4, Float8};

    fn run(op: &str, left: (FloatType, f64), right: (FloatType, f64)) -> Result<f64, String> {
        FloatOperator::find(op, Some(left.0), right.0)
            .unwrap()
            .run(Some(left.1), right.1)
            .map_err(|error| error.to_string())
    }

    #[test]
    fn functions_have_the_names_of_pg_proc() {
        let name = |op, left, right| {
            FloatOperator::find(op, left, right)
                .unwrap()
                .function_name()
        };
        assert_eq!(name("+", Some(Float4), Float4), "float4pl");
        assert_eq!(name("-", Some(Float8), Float8), "float8mi");
        assert_eq!(name("*", Some(Float4), Float8), "float48mul");
        assert_eq!(name("/", Some(Float8), Float4), "float84div");
        assert_eq!(name("-", None, Float4), "float4um");
        assert_eq!(name("-", None, Float8), "float8um");
        assert_eq!(name("+", None, Float4), "float4up");
        assert!(FloatOperator::find("%", Some(Float8), Float8).is_none());
    }

    #[test]
    fn two_float4_compute_in_single_precision() {
        let tenth = f64::from(0.1_f32);
        let fifth = f64::from(0.2_f32);
        assert_eq!(
            run("+", (Float4, tenth), (Float4, fifth)),
            Ok(f64::from(0.1_f32 + 0.2_f32))
        );
        assert_eq!(
            run("+", (Float4, tenth), (Float8, fifth)),
            Ok(tenth + fifth)
        );
    }

    #[test]
    fn an_overflow_an_underflow_and_a_division_by_zero_fail() {
        let overflow = "value out of range: overflow";
        let underflow = "value out of range: underflow";
        assert!(run("*", (Float8, 1e308), (Float8, 10.0))
            .unwrap_err()
            .contains(overflow));
        assert!(run("+", (Float4, 3e38), (Float4, 3e38))
            .unwrap_err()
            .contains(overflow));
        assert_eq!(run("+", (Float4, 3e38), (Float8, 3e38)), Ok(6e38));
        assert!(run("*", (Float8, 1e-300), (Float8, 1e-300))
            .unwrap_err()
            .contains(underflow));
        assert!(run("/", (Float8, 1e-300), (Float8, 1e300))
            .unwrap_err()
            .contains(underflow));
        assert!(run("/", (Float8, 1.0), (Float8, 0.0))
            .unwrap_err()
            .contains("division by zero"));
    }

    #[test]
    fn nan_and_the_infinities_pass_through() {
        let infinity = f64::INFINITY;
        assert_eq!(run("*", (Float8, infinity), (Float8, 2.0)), Ok(infinity));
        assert!(run("-", (Float8, infinity), (Float8, infinity))
            .unwrap()
            .is_nan());
        assert!(run("/", (Float8, f64::NAN), (Float8, 0.0))
            .unwrap()
            .is_nan());
        assert_eq!(run("/", (Float8, 1.0), (Float8, infinity)), Ok(0.0));
    }
}
