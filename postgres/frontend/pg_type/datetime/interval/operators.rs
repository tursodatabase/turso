//! The functions that run PostgreSQL's operators on intervals, named as the
//! `oprcode` of their `pg_operator` rows: `interval_pl`, `interval_mul`,
//! `timestamp_pl_interval`, `date_mi_interval`, `timestamp_mi` and the others.

use super::super::arithmetic::date_out_of_range;
use super::super::stored_integer;
use super::{
    date_minus_interval, date_plus_interval, date_plus_time, interval_difference, interval_divide,
    interval_justify_days, interval_justify_hours, interval_justify_interval, interval_minus,
    interval_multiply, interval_negate, interval_plus, make_interval, time_difference,
    time_minus_interval, time_plus_interval, timestamp_minus_interval, timestamp_plus_interval_of,
    Interval,
};
use crate::error::sqlstate_error;
use crate::functions::{Timestamp, Timestamptz};
use std::marker::PhantomData;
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

/// The type of the value that an operator function returns.
enum OperatorResult {
    Interval,
    Timestamp,
    Timestamptz,
    Other,
}

impl IntervalOperator {
    fn result(self) -> OperatorResult {
        use IntervalOperator::*;
        match self {
            IntervalPlus
            | IntervalMinus
            | IntervalNegate
            | IntervalTimesFloat
            | FloatTimesInterval
            | IntervalDividedByFloat
            | TimestampMinusTimestamp
            | TimestamptzMinusTimestamptz => OperatorResult::Interval,
            TimestampPlusInterval
            | TimestampMinusInterval
            | IntervalPlusTimestamp
            | DatePlusInterval
            | DateMinusInterval
            | IntervalPlusDate => OperatorResult::Timestamp,
            TimestamptzPlusInterval | TimestamptzMinusInterval | IntervalPlusTimestamptz => {
                OperatorResult::Timestamptz
            }
            TimePlusInterval | TimeMinusInterval | IntervalPlusTime | TimeMinusTime
            | DatePlusTime | TimePlusDate | JustifyDays | JustifyHours | JustifyInterval
            | MakeInterval => OperatorResult::Other,
        }
    }
}

/// An operator function that gives its result the type `O`.
struct TypedOperator<O>(IntervalOperator, PhantomData<fn() -> O>);

impl<O> Clone for TypedOperator<O> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<O> Copy for TypedOperator<O> {}

impl<O> std::fmt::Debug for TypedOperator<O> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// A stored result of a type that a function of `FUNCTIONS` or an operator gives.
trait StoredResult: ScalarReturn + Sized {
    fn of(value: Value) -> Result<Self>;
}

impl StoredResult for StoredInterval {
    fn of(value: Value) -> Result<Self> {
        Ok(StoredInterval(value))
    }
}

impl StoredResult for Timestamp {
    fn of(value: Value) -> Result<Self> {
        stored_integer(&value).map(Timestamp)
    }
}

impl StoredResult for Timestamptz {
    fn of(value: Value) -> Result<Self> {
        stored_integer(&value).map(Timestamptz)
    }
}

impl<O: StoredResult + 'static> ScalarFunction for TypedOperator<O> {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl<O: StoredResult + 'static> ScalarCall for TypedOperator<O> {
    type Output = Option<O>;

    fn step(
        &mut self,
        _context: &ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<Option<O>> {
        Ok(IOResult::Done(match self.0.call(args)? {
            Value::Null => None,
            value => Some(O::of(value)?),
        }))
    }
}

/// An interval in its stored form. Returning one gives the function the type
/// `interval`.
pub(crate) struct StoredInterval(pub(crate) Value);

impl ScalarReturn for StoredInterval {
    const TYPE: Option<ReturnType> = Some(ReturnType::Custom("interval"));

    fn into_value(self) -> Value {
        self.0
    }
}

/// FIXME(pg-catalog): The functions are registered in the engine by name only, as those of the date operators are. pg_proc rows under PostgreSQL's oids replace this.
pub(crate) fn register_interval_operator_functions(mut options: OpenOptions) -> OpenOptions {
    for operator in OPERATORS {
        let (name, arity) = (operator.function_name().to_string(), operator.arity());
        let function = match operator.result() {
            OperatorResult::Interval => ExternalFunc::new_native_scalar(
                name,
                arity,
                true,
                typed::<StoredInterval>(operator),
            ),
            OperatorResult::Timestamp => {
                ExternalFunc::new_native_scalar(name, arity, true, typed::<Timestamp>(operator))
            }
            OperatorResult::Timestamptz => {
                ExternalFunc::new_native_scalar(name, arity, true, typed::<Timestamptz>(operator))
            }
            OperatorResult::Other => ExternalFunc::new_native_scalar(name, arity, true, operator),
        }
        .expect("an operator function has a fixed number of arguments");
        options = options.extension_function(function);
    }
    for function in FUNCTIONS {
        let registered = ExternalFunc::new_native_scalar(
            function.function_name().to_string(),
            function.arity(),
            true,
            typed::<StoredInterval>(function),
        )
        .expect("an interval function has a fixed number of arguments");
        options = options.extension_function(registered);
    }
    options
}

fn typed<O>(operator: IntervalOperator) -> TypedOperator<O> {
    TypedOperator(operator, PhantomData)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_translator_refuses_the_operator_functions_of_time_by_name() {
        let of_time = [
            "time_pl_interval",
            "time_mi_interval",
            "interval_pl_time",
            "time_mi_time",
            "datetime_pl",
            "timedate_pl",
        ];
        for operator in OPERATORS {
            let name = operator.function_name();
            assert_eq!(
                turso_pg_parser::functions::is_operator_function_of_time(name),
                of_time.contains(&name),
                "{name} is refused by name only for time"
            );
        }
    }

    #[test]
    fn a_typed_function_returns_the_type_that_pg_proc_declares() {
        for operator in OPERATORS.into_iter().chain(FUNCTIONS) {
            let expected = match operator.result() {
                OperatorResult::Interval => 1186,
                OperatorResult::Timestamp => 1114,
                OperatorResult::Timestamptz => 1184,
                OperatorResult::Other => continue,
            };
            let name = operator.function_name();
            let declared: Vec<_> = turso_pg_catalog::PG_PROC
                .iter()
                .filter(|row| row.pronamespace == turso_pg_catalog::PG_CATALOG_NAMESPACE)
                .filter(|row| row.proname == name)
                .collect();
            assert!(!declared.is_empty(), "{name} has a row in pg_proc");
            for row in declared {
                assert_eq!(row.prorettype, expected, "{name} (oid {})", row.oid);
            }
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
