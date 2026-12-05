//! The functions that run PostgreSQL's operators on intervals, named as the
//! `oprcode` of their `pg_operator` rows: `interval_pl`, `interval_mul`,
//! `timestamp_pl_interval`, `date_mi_interval`, `timestamp_mi` and the others.

use super::super::arithmetic::date_out_of_range;
use super::{
    date_minus_interval, date_plus_interval, date_plus_time, interval_difference, interval_divide,
    interval_justify_days, interval_justify_hours, interval_justify_interval, interval_minus,
    interval_multiply, interval_negate, interval_plus, make_interval, time_difference,
    time_minus_interval, time_plus_interval, timestamp_minus_interval, timestamp_plus_interval_of,
    Interval,
};
use crate::error::sqlstate_error;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ReturnType, ScalarCall, ScalarFunction, ScalarReturn};
use turso_core::types::IOResultOr;
use turso_core::{
    ExternalFunc, IOResult, LimboError, Numeric, OpenOptions, Register, Result, Value,
};
use turso_pg_parser::sqlstate::SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE;

/// A function on intervals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntervalOperator {
    IntervalPlus,
    IntervalMinus,
    IntervalNegate,
    IntervalTimesFloat,
    FloatTimesInterval,
    IntervalDividedByFloat,
    TimestampPlusInterval,
    TimestampMinusInterval,
    IntervalPlusTimestamp,
    TimestamptzPlusInterval,
    TimestamptzMinusInterval,
    IntervalPlusTimestamptz,
    DatePlusInterval,
    DateMinusInterval,
    IntervalPlusDate,
    TimePlusInterval,
    TimeMinusInterval,
    IntervalPlusTime,
    TimeMinusTime,
    DatePlusTime,
    TimePlusDate,
    TimestampMinusTimestamp,
    TimestamptzMinusTimestamptz,
    JustifyDays,
    JustifyHours,
    JustifyInterval,
    MakeInterval,
}

const OPERATORS: [IntervalOperator; 23] = [
    IntervalOperator::IntervalPlus,
    IntervalOperator::IntervalMinus,
    IntervalOperator::IntervalNegate,
    IntervalOperator::IntervalTimesFloat,
    IntervalOperator::FloatTimesInterval,
    IntervalOperator::IntervalDividedByFloat,
    IntervalOperator::TimestampPlusInterval,
    IntervalOperator::TimestampMinusInterval,
    IntervalOperator::IntervalPlusTimestamp,
    IntervalOperator::TimestamptzPlusInterval,
    IntervalOperator::TimestamptzMinusInterval,
    IntervalOperator::IntervalPlusTimestamptz,
    IntervalOperator::DatePlusInterval,
    IntervalOperator::DateMinusInterval,
    IntervalOperator::IntervalPlusDate,
    IntervalOperator::TimePlusInterval,
    IntervalOperator::TimeMinusInterval,
    IntervalOperator::IntervalPlusTime,
    IntervalOperator::TimeMinusTime,
    IntervalOperator::DatePlusTime,
    IntervalOperator::TimePlusDate,
    IntervalOperator::TimestampMinusTimestamp,
    IntervalOperator::TimestamptzMinusTimestamptz,
];

/// The functions that a statement calls by name, which give an interval.
const FUNCTIONS: [IntervalOperator; 4] = [
    IntervalOperator::JustifyDays,
    IntervalOperator::JustifyHours,
    IntervalOperator::JustifyInterval,
    IntervalOperator::MakeInterval,
];

impl IntervalOperator {
    /// Whether `name` is the function of one of the operators.
    pub(crate) fn is_operator_function(name: &str) -> bool {
        OPERATORS
            .iter()
            .any(|operator| operator.function_name() == name)
    }

    pub(crate) fn function_name(self) -> &'static str {
        use IntervalOperator::*;
        match self {
            IntervalPlus => "interval_pl",
            IntervalMinus => "interval_mi",
            IntervalNegate => "interval_um",
            IntervalTimesFloat => "interval_mul",
            FloatTimesInterval => "mul_d_interval",
            IntervalDividedByFloat => "interval_div",
            TimestampPlusInterval => "timestamp_pl_interval",
            TimestampMinusInterval => "timestamp_mi_interval",
            IntervalPlusTimestamp => "interval_pl_timestamp",
            TimestamptzPlusInterval => "timestamptz_pl_interval",
            TimestamptzMinusInterval => "timestamptz_mi_interval",
            IntervalPlusTimestamptz => "interval_pl_timestamptz",
            DatePlusInterval => "date_pl_interval",
            DateMinusInterval => "date_mi_interval",
            IntervalPlusDate => "interval_pl_date",
            TimePlusInterval => "time_pl_interval",
            TimeMinusInterval => "time_mi_interval",
            IntervalPlusTime => "interval_pl_time",
            TimeMinusTime => "time_mi_time",
            DatePlusTime => "datetime_pl",
            TimePlusDate => "timedate_pl",
            TimestampMinusTimestamp => "timestamp_mi",
            TimestamptzMinusTimestamptz => "timestamptz_mi",
            JustifyDays => "justify_days",
            JustifyHours => "justify_hours",
            JustifyInterval => "justify_interval",
            MakeInterval => "make_interval",
        }
    }

    fn arity(self) -> FunctionArity {
        use IntervalOperator::*;
        match self {
            IntervalNegate | JustifyDays | JustifyHours | JustifyInterval => {
                FunctionArity::Exact(1)
            }
            MakeInterval => FunctionArity::OneOf(&[0, 1, 2, 3, 4, 5, 6, 7]),
            _ => FunctionArity::Exact(2),
        }
    }

    /// The value of the function for these arguments: NULL when one is NULL.
    fn call(self, args: &[Register]) -> Result<Value> {
        let values: Vec<Value> = args.iter().map(|arg| arg.get_value().clone()).collect();
        if values.iter().any(|value| matches!(value, Value::Null)) {
            return Ok(Value::Null);
        }
        self.run(&values)
    }

    fn run(self, args: &[Value]) -> Result<Value> {
        use IntervalOperator::*;
        let interval = |index: usize| Interval::from_value(&args[index]);
        let integer = |index: usize| stored_integer(&args[index]);
        let float = |index: usize| stored_float(&args[index]);
        let stored = |value: Result<i64>| value.map(Value::from_i64);
        match self {
            IntervalPlus => interval_plus(interval(0)?, interval(1)?).map(Interval::to_value),
            IntervalMinus => interval_minus(interval(0)?, interval(1)?).map(Interval::to_value),
            IntervalNegate => interval_negate(interval(0)?).map(Interval::to_value),
            IntervalTimesFloat => {
                interval_multiply(interval(0)?, float(1)?).map(Interval::to_value)
            }
            FloatTimesInterval => {
                interval_multiply(interval(1)?, float(0)?).map(Interval::to_value)
            }
            IntervalDividedByFloat => {
                interval_divide(interval(0)?, float(1)?).map(Interval::to_value)
            }
            TimestampPlusInterval | TimestamptzPlusInterval => {
                stored(timestamp_plus_interval_of(integer(0)?, interval(1)?))
            }
            IntervalPlusTimestamp | IntervalPlusTimestamptz => {
                stored(timestamp_plus_interval_of(integer(1)?, interval(0)?))
            }
            TimestampMinusInterval | TimestamptzMinusInterval => {
                stored(timestamp_minus_interval(integer(0)?, interval(1)?))
            }
            DatePlusInterval => stored(date_plus_interval(date(integer(0)?)?, interval(1)?)),
            IntervalPlusDate => stored(date_plus_interval(date(integer(1)?)?, interval(0)?)),
            DateMinusInterval => stored(date_minus_interval(date(integer(0)?)?, interval(1)?)),
            TimestampMinusTimestamp | TimestamptzMinusTimestamptz => {
                interval_difference(integer(0)?, integer(1)?).map(Interval::to_value)
            }
            TimePlusInterval => stored(time_plus_interval(integer(0)?, interval(1)?)),
            IntervalPlusTime => stored(time_plus_interval(integer(1)?, interval(0)?)),
            TimeMinusInterval => stored(time_minus_interval(integer(0)?, interval(1)?)),
            TimeMinusTime => time_difference(integer(0)?, integer(1)?).map(Interval::to_value),
            DatePlusTime => stored(date_plus_time(date(integer(0)?)?, integer(1)?)),
            TimePlusDate => stored(date_plus_time(date(integer(1)?)?, integer(0)?)),
            JustifyDays => interval_justify_days(interval(0)?).map(Interval::to_value),
            JustifyHours => interval_justify_hours(interval(0)?).map(Interval::to_value),
            JustifyInterval => interval_justify_interval(interval(0)?).map(Interval::to_value),
            MakeInterval => {
                let part = |index: usize| match args.get(index) {
                    Some(_) => int4(integer(index)?),
                    None => Ok(0),
                };
                let secs = match args.get(6) {
                    Some(_) => float(6)?,
                    None => 0.0,
                };
                make_interval(
                    part(0)?,
                    part(1)?,
                    part(2)?,
                    part(3)?,
                    part(4)?,
                    part(5)?,
                    secs,
                )
                .map(Interval::to_value)
            }
        }
    }
}

fn date(stored: i64) -> Result<i32> {
    i32::try_from(stored).map_err(|_| date_out_of_range())
}

fn int4(value: i64) -> Result<i32> {
    i32::try_from(value).map_err(|_| {
        sqlstate_error(
            SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
            None,
        )
    })
}

fn stored_integer(value: &Value) -> Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(integer)) => Ok(*integer),
        other => Err(LimboError::InternalError(format!(
            "{other} is not an integer"
        ))),
    }
}

fn stored_float(value: &Value) -> Result<f64> {
    match value {
        Value::Numeric(Numeric::Float(float)) => Ok(f64::from(*float)),
        Value::Numeric(Numeric::Integer(integer)) => Ok(*integer as f64),
        other => Err(LimboError::InternalError(format!("{other} is not a float"))),
    }
}

impl ScalarFunction for IntervalOperator {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for IntervalOperator {
    type Output = Value;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        Ok(IOResult::Done(self.call(args)?))
    }
}

/// A function of `FUNCTIONS`: it gives the type interval.
#[derive(Debug, Clone, Copy)]
struct IntervalFunction(IntervalOperator);

/// An interval in its stored form. Returning one gives the function the type
/// `interval`.
pub(crate) struct StoredInterval(pub(crate) Value);

impl ScalarReturn for StoredInterval {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("interval"));

    fn into_value(self) -> Value {
        self.0
    }
}

impl ScalarFunction for IntervalFunction {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for IntervalFunction {
    type Output = StoredInterval;

    fn step(
        &mut self,
        _context: &ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<StoredInterval> {
        Ok(IOResult::Done(StoredInterval(self.0.call(args)?)))
    }
}

/// FIXME(pg-catalog): The functions are registered in the engine by name only, as those of the date operators are. pg_proc rows under PostgreSQL's oids replace this.
pub(crate) fn register_interval_operator_functions(mut options: OpenOptions) -> OpenOptions {
    for operator in OPERATORS {
        let function = ExternalFunc::new_native_scalar(
            operator.function_name().to_string(),
            operator.arity(),
            true,
            operator,
        )
        .expect("an operator function has a fixed number of arguments");
        options = options.extension_function(function);
    }
    for function in FUNCTIONS {
        let registered = ExternalFunc::new_native_scalar(
            function.function_name().to_string(),
            function.arity(),
            true,
            IntervalFunction(function),
        )
        .expect("an interval function has a fixed number of arguments");
        options = options.extension_function(registered);
    }
    options
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_translator_refuses_every_operator_function_by_name() {
        for operator in OPERATORS {
            assert!(
                turso_pg_parser::functions::is_operator_function_of_time(operator.function_name()),
                "{} can be called by name",
                operator.function_name()
            );
        }
    }

    #[test]
    fn the_functions_that_a_statement_may_call_are_not_refused() {
        for function in FUNCTIONS {
            assert!(!turso_pg_parser::functions::is_operator_function_of_time(
                function.function_name()
            ));
        }
    }
}
