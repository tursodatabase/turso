//! What the functions of the operators of integers, floats and numerics, and
//! the key conversions of foreign keys, have in common: a native function
//! that runs a closure, the registration of a list of them, and the reading
//! of the operands of an operator.

use std::fmt;
use std::sync::Arc;
use turso_core::ast::FunctionId;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::{FunctionArity, ScalarCall, ScalarFunction, ScalarReturn};
use turso_core::types::IOResultOr;
use turso_core::{
    ExternalFunc, IOResult, LimboError, Numeric, OpenOptions, Register, Result, Value,
};

pub(super) type Step<O> = Arc<dyn Fn(&[Register]) -> Result<O> + Send + Sync>;

/// A function of the frontend: `step` computes its result from its arguments.
pub(super) struct OperatorFunction<O> {
    name: String,
    step: Step<O>,
}

impl<O> Clone for OperatorFunction<O> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            step: Arc::clone(&self.step),
        }
    }
}

impl<O> fmt::Debug for OperatorFunction<O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("OperatorFunction").field(&self.name).finish()
    }
}

impl<O: ScalarReturn + 'static> ScalarFunction for OperatorFunction<O> {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(self.clone())
    }
}

impl<O: ScalarReturn + 'static> ScalarCall for OperatorFunction<O> {
    type Output = O;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<O> {
        Ok(IOResult::Done((self.step)(args)?))
    }
}

/// Registers a deterministic function with the name and the argument count
/// that each entry gives.
pub(super) fn register_functions<O: ScalarReturn + 'static>(
    mut options: OpenOptions,
    functions: impl IntoIterator<Item = (String, FunctionArity, Step<O>)>,
) -> OpenOptions {
    for (name, arity, step) in functions {
        options = options.extension_function(native_function(name, arity, true, step));
    }
    options
}

/// Registers a function under the pg_proc oid that each entry gives, for the
/// typed calls of that oid. SQL can't call it by its name, which only EXPLAIN
/// shows. The function is deterministic when its pg_proc row is IMMUTABLE
/// (provolatile).
pub(super) fn register_functions_by_oid<O: ScalarReturn + 'static>(
    mut options: OpenOptions,
    functions: impl IntoIterator<Item = (u32, String, FunctionArity, Step<O>)>,
) -> OpenOptions {
    for (oid, name, arity, step) in functions {
        let immutable = turso_pg_catalog::PgProc::by_oid(oid)
            .expect("a function registered by oid is a pg_proc row")
            .provolatile
            == 'i';
        options = options.extension_function_by_id(
            FunctionId(oid),
            native_function(name, arity, immutable, step),
        );
    }
    options
}

/// A native function that runs `step`. Register it to let SQL call it by
/// `name`. Otherwise `name` is only the name that EXPLAIN shows.
pub(super) fn native_function<O: ScalarReturn + 'static>(
    name: String,
    arity: FunctionArity,
    deterministic: bool,
    step: Step<O>,
) -> ExternalFunc {
    let function = OperatorFunction {
        name: name.clone(),
        step,
    };
    ExternalFunc::new_native_scalar(name, arity, deterministic, function)
        .expect("an operator function takes one or two arguments")
}

/// The arity of an operator that has a left operand or only a right one.
pub(super) fn operator_arity(has_left: bool) -> FunctionArity {
    FunctionArity::Exact(if has_left { 2 } else { 1 })
}

/// The integer that `value` holds, or None for a value of another kind. It
/// reads the operands of the functions of the integer types.
pub(super) fn integer_value(value: &Value) -> Option<i64> {
    match value {
        Value::Numeric(Numeric::Integer(integer)) => Some(*integer),
        _ => None,
    }
}

/// Runs an operator on its operands, which `read` takes from the arguments
/// (`None` for a value that is not of the type `expected`, such as "an
/// integer"). A NULL operand gives NULL. `run` gets the left operand, which a
/// prefix operator does not have, and the right one, and gives the result.
pub(super) fn evaluate<T: Copy, R>(
    name: &str,
    args: &[Register],
    expected: &str,
    read: impl Fn(&Value) -> Option<T>,
    run: impl FnOnce(Option<T>, T) -> Result<R>,
) -> Result<Option<R>> {
    let mut operands = Vec::with_capacity(args.len());
    for arg in args {
        match arg.get_value() {
            Value::Null => return Ok(None),
            value => match read(value) {
                Some(operand) => operands.push(operand),
                None => {
                    return Err(LimboError::InternalError(format!(
                        "{name} got {value}, which is not {expected}"
                    )))
                }
            },
        }
    }
    match operands[..] {
        [right] => run(None, right).map(Some),
        [left, right] => run(Some(left), right).map(Some),
        _ => unreachable!("an operator has one or two operands"),
    }
}
