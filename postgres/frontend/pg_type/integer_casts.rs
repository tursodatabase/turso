//! The functions of PostgreSQL's casts between smallint, integer and bigint,
//! such as `int48` for a cast of an integer to a bigint.

use super::operator_function::{evaluate, register_functions_by_oid, Step};
use super::IntegerType;
use crate::operators::integer_type;
use std::sync::Arc;
use turso_core::native_ext::FunctionArity;
use turso_core::{Numeric, OpenOptions, Result, Value};
use turso_pg_catalog::{PgProc, PG_CAST};

/// Registers the function of each cast between two integer types under its
/// pg_proc oid, for the typed calls that convert a value to another integer
/// type.
pub(crate) fn register_integer_cast_functions(options: OpenOptions) -> OpenOptions {
    register_functions_by_oid(
        options,
        IntegerCast::all().map(|cast| {
            let step: Step<Option<i64>> = Arc::new(move |args| {
                evaluate(
                    cast.function,
                    args,
                    "an integer",
                    |value| match value {
                        Value::Numeric(Numeric::Integer(integer)) => Some(*integer),
                        _ => None,
                    },
                    |_, value| cast.run(value),
                )
            });
            (
                cast.proc,
                cast.function.to_string(),
                FunctionArity::Exact(1),
                step,
            )
        }),
    )
}

/// A pg_cast row between two integer types that runs a function
/// (castmethod f).
#[derive(Debug, Clone, Copy)]
struct IntegerCast {
    target: IntegerType,
    /// The oid of the function's pg_proc row.
    proc: u32,
    /// `prosrc` of the function's pg_proc row, the name EXPLAIN shows.
    function: &'static str,
}

impl IntegerCast {
    fn all() -> impl Iterator<Item = IntegerCast> {
        PG_CAST.iter().filter_map(|row| {
            integer_type(i64::from(row.castsource))?;
            let target = integer_type(i64::from(row.casttarget))?;
            if row.castmethod != 'f' {
                return None;
            }
            let function = PgProc::by_oid(row.castfunc)
                .expect("the function of a pg_cast row is in pg_proc")
                .prosrc;
            Some(IntegerCast {
                target,
                proc: row.castfunc,
                function,
            })
        })
    }

    fn run(&self, value: i64) -> Result<i64> {
        if self.target.contains(value) {
            return Ok(value);
        }
        Err(self.target.out_of_range())
    }
}

#[cfg(test)]
mod tests {
    use super::IntegerCast;

    #[test]
    fn casts_have_the_prosrc_of_their_function() {
        let mut names: Vec<&str> = IntegerCast::all().map(|cast| cast.function).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            ["i2toi4", "i4toi2", "int28", "int48", "int82", "int84"]
        );
        let int48 = IntegerCast::all().find(|cast| cast.proc == 481).unwrap();
        assert_eq!(int48.function, "int48");
    }

    #[test]
    fn a_value_outside_the_target_type_is_out_of_range() {
        let cast = |name| {
            IntegerCast::all()
                .find(|cast| cast.function == name)
                .unwrap()
        };
        assert_eq!(cast("int84").run(2147483647).unwrap(), 2147483647);
        assert_eq!(
            cast("int84").run(2147483648).unwrap_err().to_string(),
            "integer out of range"
        );
        assert_eq!(
            cast("i4toi2").run(32768).unwrap_err().to_string(),
            "smallint out of range"
        );
    }
}
