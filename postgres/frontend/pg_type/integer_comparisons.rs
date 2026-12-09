//! The functions of PostgreSQL's comparison operators on smallint, integer
//! and bigint, such as `int4eq` for `integer = integer` and `int48lt` for
//! `integer < bigint`.

use super::operator_function::{register_functions_by_oid, Step};
use crate::operators::integer_type;
use std::cmp::Ordering;
use std::sync::Arc;
use turso_core::native_ext::FunctionArity;
use turso_core::{LimboError, Numeric, OpenOptions, Value};
use turso_pg_catalog::{PgProc, PG_OPERATOR};

/// Registers the function of each comparison operator between two integer
/// types under its pg_proc oid, for the typed calls of these operators.
pub(crate) fn register_integer_comparison_functions(options: OpenOptions) -> OpenOptions {
    register_functions_by_oid(
        options,
        integer_comparisons().map(|(oid, name, holds)| {
            let function = name.clone();
            let step: Step<Option<bool>> = Arc::new(move |args| {
                let [left, right] = args else {
                    unreachable!("a comparison has two arguments");
                };
                let read = |value: &Value| match value {
                    Value::Null => Ok(None),
                    Value::Numeric(Numeric::Integer(integer)) => Ok(Some(*integer)),
                    value => Err(LimboError::InternalError(format!(
                        "{function} got {value}, which is not an integer"
                    ))),
                };
                let (Some(left), Some(right)) = (read(left.get_value())?, read(right.get_value())?)
                else {
                    return Ok(None);
                };
                Ok(Some(holds(left.cmp(&right))))
            });
            (oid, name, FunctionArity::Exact(2), step)
        }),
    )
}

/// The comparison operators of pg_operator between two integer types: the
/// oid and the name of the function of each (oprcode), and whether the
/// comparison holds for an order of its operands.
fn integer_comparisons() -> impl Iterator<Item = (u32, String, fn(Ordering) -> bool)> {
    PG_OPERATOR.iter().filter_map(|row| {
        integer_type(i64::from(row.oprleft))?;
        integer_type(i64::from(row.oprright))?;
        let holds: fn(Ordering) -> bool = match row.oprname {
            "=" => Ordering::is_eq,
            "<>" => Ordering::is_ne,
            "<" => Ordering::is_lt,
            "<=" => Ordering::is_le,
            ">" => Ordering::is_gt,
            ">=" => Ordering::is_ge,
            _ => return None,
        };
        let name = PgProc::by_oid(row.oprcode)
            .expect("the function of a pg_operator row is a pg_proc row")
            .proname
            .to_string();
        Some((row.oprcode, name, holds))
    })
}

#[cfg(test)]
mod tests {
    use super::integer_comparisons;

    /// Each comparison of two of the three integer types has a function.
    #[test]
    fn each_pair_of_integer_types_has_six_comparisons() {
        let names: Vec<String> = integer_comparisons().map(|(_, name, _)| name).collect();
        assert_eq!(names.len(), 3 * 3 * 6, "{names:?}");
        for name in [
            "int4eq", "int48lt", "int82ge", "int2ne", "int24le", "int84gt",
        ] {
            assert!(names.iter().any(|n| n == name), "{name}: {names:?}");
        }
    }
}
