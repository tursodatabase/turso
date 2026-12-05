//! The functions that run PostgreSQL's operators on dates: `date_pli` for
//! `date + integer`, `integer_pl_date` for `integer + date`, `date_mii` for
//! `date - integer` and `date_mi` for `date - date`.

use super::arithmetic::{date_difference, date_minus_days, date_plus_days};
use crate::error::sqlstate_error;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ScalarCall, ScalarFunction};
use turso_core::types::IOResultOr;
use turso_core::{
    ExternalFunc, IOResult, LimboError, Numeric, OpenOptions, Register, Result, Value,
};
use turso_pg_parser::sqlstate::SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE;

/// An operator on dates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DateOperator {
    DatePlusInteger,
    IntegerPlusDate,
    DateMinusInteger,
    DateMinusDate,
}

const ALL: [DateOperator; 4] = [
    DateOperator::DatePlusInteger,
    DateOperator::IntegerPlusDate,
    DateOperator::DateMinusInteger,
    DateOperator::DateMinusDate,
];

impl DateOperator {
    /// Whether `name` is the function of one of the operators.
    pub(crate) fn is_function(name: &str) -> bool {
        ALL.iter().any(|operator| operator.function_name() == name)
    }

    pub(crate) fn function_name(self) -> &'static str {
        match self {
            Self::DatePlusInteger => "date_pli",
            Self::IntegerPlusDate => "integer_pl_date",
            Self::DateMinusInteger => "date_mii",
            Self::DateMinusDate => "date_mi",
        }
    }

    fn run(self, left: i64, right: i64) -> Result<i64> {
        let date = |value: i64| {
            i32::try_from(value).map_err(|_| {
                sqlstate_error(
                    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                    format!("the value {value} is not a stored date"),
                    None,
                )
            })
        };
        let days = |value: i64| {
            i32::try_from(value).map_err(|_| {
                sqlstate_error(
                    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                    "integer out of range",
                    None,
                )
            })
        };
        let result = match self {
            Self::DatePlusInteger => date_plus_days(date(left)?, days(right)?)?,
            Self::IntegerPlusDate => date_plus_days(date(right)?, days(left)?)?,
            Self::DateMinusInteger => date_minus_days(date(left)?, days(right)?)?,
            Self::DateMinusDate => date_difference(date(left)?, date(right)?)?,
        };
        Ok(i64::from(result))
    }
}

impl ScalarFunction for DateOperator {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for DateOperator {
    type Output = Option<i64>;

    fn step(
        &mut self,
        _context: &ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<Option<i64>> {
        let mut integers = [0i64; 2];
        for (slot, arg) in integers.iter_mut().zip(args) {
            match arg.get_value() {
                Value::Null => return Ok(IOResult::Done(None)),
                Value::Numeric(Numeric::Integer(integer)) => *slot = *integer,
                other => {
                    return Err(Box::new(LimboError::InternalError(format!(
                        "{} got {other}, which is not an integer",
                        self.function_name()
                    ))));
                }
            }
        }
        Ok(IOResult::Done(Some(self.run(integers[0], integers[1])?)))
    }
}

/// FIXME(pg-catalog): The functions are registered in the engine by name only, as those of the integer operators are. pg_proc rows under PostgreSQL's oids replace this.
pub(crate) fn register_date_operator_functions(mut options: OpenOptions) -> OpenOptions {
    for operator in ALL {
        let function = ExternalFunc::new_native_scalar(
            operator.function_name().to_string(),
            FunctionArity::Exact(2),
            true,
            operator,
        )
        .expect("an operator function takes two arguments");
        options = options.extension_function(function);
    }
    options
}
