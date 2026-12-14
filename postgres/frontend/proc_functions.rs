//! The functions of PostgreSQL that the frontend implements, found by the
//! `prosrc` of their rows in `pg_proc`, as PostgreSQL finds the C function of
//! a row in its table of built-in functions.
//!
//! `pg_cast` names the function of a cast by its oid (`castfunc`), and
//! `pg_operator` names the function of an operator by its oid (`oprcode`). Both
//! reach the implementation here.

use crate::casts::{convert, CastType};
use crate::functions::StoredNumeric;
use crate::pg_type::StoredMoney;
use crate::procs::{Proc, PROCS};
use std::fmt;
use std::marker::PhantomData;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{
    Aggregate, AggregateFunction, FunctionArity, ScalarCall, ScalarFunction, ScalarReturn,
};
use turso_core::types::{IOResultOr, ValueBlob};
use turso_core::{ExternalFunc, IOResult, Numeric, OpenOptions, Register, Result, Value};

use crate::operators::{BOOL, BYTEA, FLOAT8, INT4, MONEY, NUMERIC, TEXT};

/// A function of PostgreSQL called with its arguments, none of which is NULL.
pub(crate) type ProcFunction = fn(&[Value]) -> Result<Value>;

/// The implementation of the function whose row of `pg_proc` has this `prosrc`.
pub(crate) fn proc_function(prosrc: &str) -> Option<ProcFunction> {
    match prosrc {
        "date_finite" => Some(crate::pg_type::date_finite),
        "timestamp_finite" => Some(crate::pg_type::timestamp_finite),
        "interval_finite" => Some(crate::pg_type::interval_finite),
        other => crate::pg_type::money_proc_function(other),
    }
}

/// The type of the result of a function of `pg_proc`, which the engine reads from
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

impl Output for StoredMoney {
    fn of(value: Value) -> Self {
        match value {
            Value::Numeric(Numeric::Integer(cents)) => StoredMoney(cents),
            other => unreachable!("a money result, got {other}"),
        }
    }
}

impl Output for StoredNumeric {
    fn of(value: Value) -> Self {
        StoredNumeric(value)
    }
}

/// What a `ProcCall` runs: a `ProcFunction`, or
/// the conversion of the cast whose `castfunc` the row is.
#[derive(Clone, Copy)]
pub(crate) enum Implementation {
    ProcFunction(ProcFunction),
    Cast { source: CastType, target: CastType },
}

/// A row of `pg_proc` that the frontend implements. A strict function gives NULL
/// for a NULL argument.
struct ProcCall<O> {
    name: &'static str,
    implementation: Implementation,
    strict: bool,
    output: PhantomData<fn() -> O>,
}

impl<O> Clone for ProcCall<O> {
    fn clone(&self) -> Self {
        Self {
            name: self.name,
            implementation: self.implementation,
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
        context: &ScalarFuncContext<'_>,
        args: &[Register],
    ) -> IOResultOr<Option<O>> {
        let values: Vec<Value> = args.iter().map(|arg| arg.get_value().clone()).collect();
        if self.strict && values.iter().any(|value| matches!(value, Value::Null)) {
            return Ok(IOResult::Done(None));
        }
        let result = match self.implementation {
            Implementation::ProcFunction(function) => function(&values)?,
            Implementation::Cast { source, target } => {
                convert(context.connection, &values[0], source, target)?
            }
        };
        Ok(IOResult::Done(Some(O::of(result))))
    }
}

fn proc_call<O: Output>(row: &Proc, implementation: Implementation) -> ExternalFunc {
    ExternalFunc::new_native_scalar(
        row.source.to_string(),
        FunctionArity::Exact(row.arg_types.len()),
        row.volatility == "i",
        ProcCall::<O> {
            name: row.source,
            implementation,
            strict: row.strict,
            output: PhantomData,
        },
    )
    .expect("a native function has a fixed number of arguments")
}

/// The function of the engine that runs the row `row` of `pg_proc`, which gives
/// the type of the result as the row declares it.
pub(crate) fn register_function(
    options: OpenOptions,
    row: &Proc,
    implementation: Implementation,
) -> OpenOptions {
    options.extension_function(external_function(row, implementation))
}

/// The function of `row` registered under its `pg_proc` oid, for the typed
/// calls of the typer.
fn register_function_by_oid(
    options: OpenOptions,
    row: &Proc,
    implementation: Implementation,
) -> OpenOptions {
    options.extension_function_by_id(
        turso_core::ast::FunctionId(
            u32::try_from(row.oid).expect("the oid of a pg_proc row fits in 32 bits"),
        ),
        external_function(row, implementation),
    )
}

fn external_function(row: &Proc, implementation: Implementation) -> ExternalFunc {
    match row.result {
        BOOL => proc_call::<bool>(row, implementation),
        INT4 => proc_call::<i64>(row, implementation),
        FLOAT8 => proc_call::<f64>(row, implementation),
        TEXT => proc_call::<String>(row, implementation),
        BYTEA => proc_call::<ValueBlob>(row, implementation),
        MONEY => proc_call::<StoredMoney>(row, implementation),
        NUMERIC => proc_call::<StoredNumeric>(row, implementation),
        other => unreachable!(
            "{} returns the type with the oid {other}, which no native function returns yet",
            row.source
        ),
    }
}

/// Registers each function of `pg_proc` whose `prosrc` is implemented here,
/// under its `prosrc`.
pub(crate) fn register_proc_functions(mut options: OpenOptions) -> OpenOptions {
    for row in PROCS.iter().filter(|row| row.kind == "f") {
        if let Some(function) = proc_function(row.source) {
            options = register_function(options, row, Implementation::ProcFunction(function));
            options =
                register_function_by_oid(options, row, Implementation::ProcFunction(function));
        }
    }
    options
}

/// An aggregate of `pg_aggregate` that the frontend runs: the transition
/// function is implemented here, and there is no final function. The name is the
/// one of the aggregate in the engine.
pub(crate) struct ProcAggregate {
    pub(crate) name: String,
    pub(crate) transition: ProcFunction,
    pub(crate) result: i64,
}

fn aggregate_name(oid: i64) -> String {
    format!("{AGGREGATE_PREFIX}{oid}")
}

const AGGREGATE_PREFIX: &str = "pg_aggregate_";

fn proc_aggregates() -> impl Iterator<Item = ProcAggregate> {
    turso_pg_catalog::PG_AGGREGATE.iter().filter_map(|row| {
        let aggregate = turso_pg_catalog::PgProc::by_oid(row.aggfnoid)?;
        let transition = turso_pg_catalog::PgProc::by_oid(row.aggtransfn)?;
        let takes_its_state =
            aggregate.proargtypes == [row.aggtranstype] && aggregate.prorettype == row.aggtranstype;
        (row.aggfinalfn == 0
            && row.aggnumdirectargs == 0
            && row.agginitval.is_none()
            && takes_its_state)
            .then_some(())?;
        Some(ProcAggregate {
            name: aggregate_name(i64::from(row.aggfnoid)),
            transition: proc_function(transition.prosrc)?,
            result: i64::from(aggregate.prorettype),
        })
    })
}

/// The aggregate with the oid `oid` in `pg_proc`, when the frontend runs it.
pub(crate) fn proc_aggregate(oid: i64) -> Option<ProcAggregate> {
    let name = aggregate_name(oid);
    proc_aggregates().find(|aggregate| aggregate.name == name)
}

/// The aggregate that the engine knows by `name`, when there is one.
pub(crate) fn proc_aggregate_named(name: &str) -> Option<ProcAggregate> {
    name.starts_with(AGGREGATE_PREFIX)
        .then(|| proc_aggregates().find(|aggregate| aggregate.name == name))
        .flatten()
}

/// The state of an aggregate whose transition function is strict and that has
/// no initial value: the first value that is not NULL is the state, and each
/// later one goes through the transition function.
#[derive(Debug, Clone, Copy)]
struct TransitionAggregate {
    transition: ProcFunction,
}

struct Transitions {
    transition: ProcFunction,
    state: Option<Value>,
}

impl fmt::Debug for Transitions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Transitions").finish()
    }
}

impl AggregateFunction for TransitionAggregate {
    type Accumulator = Transitions;

    fn create_accumulator(&self) -> Result<Transitions> {
        Ok(Transitions {
            transition: self.transition,
            state: None,
        })
    }
}

impl Aggregate for Transitions {
    fn step(&mut self, args: &[Value]) -> IOResultOr<()> {
        let [value] = args else {
            unreachable!("a built-in aggregate takes one argument");
        };
        if matches!(value, Value::Null) {
            return Ok(IOResult::Done(()));
        }
        self.state = Some(match self.state.take() {
            None => value.clone(),
            Some(state) => (self.transition)(&[state, value.clone()])?,
        });
        Ok(IOResult::Done(()))
    }

    fn finalize(&mut self) -> IOResultOr<Value> {
        Ok(IOResult::Done(self.state.take().unwrap_or(Value::Null)))
    }
}

/// Registers each aggregate of `pg_aggregate` that `proc_aggregates` finds.
pub(crate) fn register_proc_aggregates(mut options: OpenOptions) -> OpenOptions {
    for aggregate in proc_aggregates() {
        let function = ExternalFunc::new_native_aggregate(
            aggregate.name.clone(),
            1,
            TransitionAggregate {
                transition: aggregate.transition,
            },
        )
        .expect("a built-in aggregate takes one argument");
        options = options.extension_function(function);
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
