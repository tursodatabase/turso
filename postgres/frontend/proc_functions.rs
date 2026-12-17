//! The functions of PostgreSQL that the frontend implements, found by the
//! `prosrc` of their rows in `pg_proc`, as PostgreSQL finds the C function of
//! a row in its table of built-in functions.
//!
//! `pg_cast` names the function of a cast by its oid (`castfunc`), and
//! `pg_operator` names the function of an operator by its oid (`oprcode`). Both
//! reach the implementation here.

use crate::functions::StoredNumeric;
use crate::procs::{Proc, PROCS};
use std::fmt;
use std::marker::PhantomData;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ScalarCall, ScalarFunction, ScalarReturn};
use turso_core::types::{IOResultOr, ValueBlob};
use turso_core::{ExternalFunc, IOResult, Numeric, OpenOptions, Register, Result, Value};

use crate::operators::{BOOL, BYTEA, FLOAT8, INT4, NUMERIC, TEXT};

/// A function of PostgreSQL called with its arguments, none of which is NULL.
pub(crate) type ProcFunction = fn(&[Value]) -> Result<Value>;

/// The implementation of the function whose row of `pg_proc` has this `prosrc`.
pub(crate) fn proc_function(prosrc: &str) -> Option<ProcFunction> {
    match prosrc {
        "date_finite" => Some(crate::pg_type::date_finite),
        "timestamp_finite" => Some(crate::pg_type::timestamp_finite),
        "interval_finite" => Some(crate::pg_type::interval_finite),
        "json_array_length" | "jsonb_array_length" => Some(crate::pg_type::json_array_length),
        _ => None,
    }
}

/// The type of the result of a built-in function, which the engine reads from
/// the type that the function returns.
pub(crate) trait Output: ScalarReturn + 'static {
    fn of(value: Value) -> Self;
}

impl Output for bool {
    fn of(value: Value) -> Self {
        matches!(value, Value::Numeric(Numeric::Integer(number)) if number != 0)
    }
}

impl Output for i64 {
    fn of(value: Value) -> Self {
        match value {
            Value::Numeric(Numeric::Integer(number)) => number,
            other => unreachable!("an integer result, got {other}"),
        }
    }
}

impl Output for f64 {
    fn of(value: Value) -> Self {
        match value {
            Value::Numeric(Numeric::Float(number)) => f64::from(number),
            other => unreachable!("a float result, got {other}"),
        }
    }
}

impl Output for String {
    fn of(value: Value) -> Self {
        match value {
            Value::Text(text) => text.as_str().to_string(),
            other => unreachable!("a text result, got {other}"),
        }
    }
}

impl Output for ValueBlob {
    fn of(value: Value) -> Self {
        match value {
            Value::Blob(blob) => blob,
            other => unreachable!("a bytea result, got {other}"),
        }
    }
}

impl Output for StoredNumeric {
    fn of(value: Value) -> Self {
        StoredNumeric(value)
    }
}

/// A row of `pg_proc` that the frontend implements: it runs the function of
/// its `prosrc`. A strict function gives NULL for a NULL argument.
struct ProcCall<O> {
    name: &'static str,
    function: ProcFunction,
    strict: bool,
    output: PhantomData<fn() -> O>,
}

impl<O> Clone for ProcCall<O> {
    fn clone(&self) -> Self {
        Self {
            name: self.name,
            function: self.function,
            strict: self.strict,
            output: PhantomData,
        }
    }
}

impl<O> fmt::Debug for ProcCall<O> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "ProcCall({})", self.name)
    }
}

impl<O: Output> ScalarFunction for ProcCall<O> {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(self.clone())
    }
}

impl<O: Output> ScalarCall for ProcCall<O> {
    type Output = Option<O>;

    fn step(
        &mut self,
        _context: &ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<Option<O>> {
        let values: Vec<Value> = args.iter().map(|arg| arg.get_value().clone()).collect();
        if self.strict && values.iter().any(|value| matches!(value, Value::Null)) {
            return Ok(IOResult::Done(None));
        }
        Ok(IOResult::Done(Some(O::of((self.function)(&values)?))))
    }
}

fn proc_call<O: Output>(row: &Proc, function: ProcFunction) -> ExternalFunc {
    ExternalFunc::new_native_scalar(
        row.source.to_string(),
        FunctionArity::Exact(row.arg_types.len()),
        row.volatility == "i",
        ProcCall::<O> {
            name: row.source,
            function,
            strict: row.strict,
            output: PhantomData,
        },
    )
    .expect("a built-in function has a fixed number of arguments")
}

/// Registers each function of `pg_proc` whose `prosrc` is implemented here,
/// under its `prosrc`.
pub(crate) fn register_proc_functions(mut options: OpenOptions) -> OpenOptions {
    for row in PROCS.iter().filter(|row| row.kind == "f") {
        let Some(function) = proc_function(row.source) else {
            continue;
        };
        let registered = match row.result {
            BOOL => proc_call::<bool>(row, function),
            INT4 => proc_call::<i64>(row, function),
            FLOAT8 => proc_call::<f64>(row, function),
            TEXT => proc_call::<String>(row, function),
            BYTEA => proc_call::<ValueBlob>(row, function),
            NUMERIC => proc_call::<StoredNumeric>(row, function),
            other => unreachable!(
                "{} returns the type with the oid {other}, which no built-in function returns yet",
                row.source
            ),
        };
        options = options.extension_function(registered);
    }
    options
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn rows_with_a_function() -> impl Iterator<Item = &'static Proc> {
        PROCS
            .iter()
            .filter(|row| row.kind == "f" && proc_function(row.source).is_some())
    }

    #[test]
    fn a_function_of_the_table_has_a_strict_row() {
        for row in rows_with_a_function() {
            assert!(row.strict, "{} is not strict", row.source);
        }
    }

    #[test]
    fn rows_that_share_a_prosrc_agree() {
        let mut first = HashMap::new();
        for row in rows_with_a_function() {
            let shape = (row.arg_types.len(), row.result, row.strict, row.volatility);
            assert_eq!(
                *first.entry(row.source).or_insert(shape),
                shape,
                "the rows of {} differ",
                row.source
            );
        }
    }
}
