//! The functions of cash.c that the frontend runs, found by the `prosrc` of
//! their rows in `pg_proc`.

use super::conversion::{cash_numeric, int4_cash, int8_cash, numeric_cash};
use super::stored_cash;
use crate::proc_functions::ProcFunction;
use turso_core::{LimboError, Numeric, Result, Value};

pub(crate) fn proc_function(prosrc: &str) -> Option<ProcFunction> {
    Some(match prosrc {
        "int4_cash" => |args| int4_cash(int4(&args[0])?).map(Value::from_i64),
        "int8_cash" => |args| int8_cash(int8(&args[0])?).map(Value::from_i64),
        "numeric_cash" => |args| numeric_cash(&args[0]).map(Value::from_i64),
        "cash_numeric" => |args| cash_numeric(stored_cash(&args[0])?),
        _ => return None,
    })
}

fn integer(value: &Value) -> Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(number)) => Ok(*number),
        other => Err(LimboError::InternalError(format!(
            "{other} is not an integer"
        ))),
    }
}

fn int4(value: &Value) -> Result<i32> {
    i32::try_from(integer(value)?)
        .map_err(|_| LimboError::InternalError("an int4 does not fit in 32 bits".to_string()))
}

fn int8(value: &Value) -> Result<i64> {
    integer(value)
}
