//! The functions of cash.c that the frontend runs, found by the `prosrc` of
//! their rows in `pg_proc`. Each reads its arguments as the stored form of
//! their types and gives the stored form of its result.

use super::arithmetic::cash_cmp;
use super::arithmetic::{
    cash_div_cash, cash_div_flt4, cash_div_flt8, cash_div_int2, cash_div_int4, cash_div_int8,
    cash_eq, cash_ge, cash_gt, cash_le, cash_lt, cash_mi, cash_mul_flt4, cash_mul_flt8,
    cash_mul_int2, cash_mul_int4, cash_mul_int8, cash_ne, cash_pl, cashlarger, cashsmaller,
    flt4_mul_cash, flt8_mul_cash, int2_mul_cash, int4_mul_cash, int8_mul_cash,
};
use super::conversion::{cash_numeric, int4_cash, int8_cash, numeric_cash};
use super::input_output::cash_send;
use super::words::cash_words;
use super::{stored_cash, Cash};
use crate::proc_functions::ProcFunction;
use turso_core::{LimboError, Numeric, Result, Value};

pub(crate) fn proc_function(prosrc: &str) -> Option<ProcFunction> {
    Some(match prosrc {
        "cash_eq" => |a| Ok(boolean(cash_eq(cash(&a[0])?, cash(&a[1])?))),
        "cash_ne" => |a| Ok(boolean(cash_ne(cash(&a[0])?, cash(&a[1])?))),
        "cash_lt" => |a| Ok(boolean(cash_lt(cash(&a[0])?, cash(&a[1])?))),
        "cash_le" => |a| Ok(boolean(cash_le(cash(&a[0])?, cash(&a[1])?))),
        "cash_gt" => |a| Ok(boolean(cash_gt(cash(&a[0])?, cash(&a[1])?))),
        "cash_ge" => |a| Ok(boolean(cash_ge(cash(&a[0])?, cash(&a[1])?))),
        "cash_cmp" => |a| {
            Ok(Value::from_i64(i64::from(cash_cmp(
                cash(&a[0])?,
                cash(&a[1])?,
            ))))
        },
        "cash_pl" => |a| money(cash_pl(cash(&a[0])?, cash(&a[1])?)),
        "cash_mi" => |a| money(cash_mi(cash(&a[0])?, cash(&a[1])?)),
        "cash_div_cash" => |a| Ok(Value::from_f64(cash_div_cash(cash(&a[0])?, cash(&a[1])?)?)),
        "cash_mul_flt8" => |a| money(cash_mul_flt8(cash(&a[0])?, float(&a[1])?)),
        "flt8_mul_cash" => |a| money(flt8_mul_cash(float(&a[0])?, cash(&a[1])?)),
        "cash_div_flt8" => |a| money(cash_div_flt8(cash(&a[0])?, float(&a[1])?)),
        "cash_mul_flt4" => |a| money(cash_mul_flt4(cash(&a[0])?, float(&a[1])? as f32)),
        "flt4_mul_cash" => |a| money(flt4_mul_cash(float(&a[0])? as f32, cash(&a[1])?)),
        "cash_div_flt4" => |a| money(cash_div_flt4(cash(&a[0])?, float(&a[1])? as f32)),
        "cash_mul_int8" => |a| money(cash_mul_int8(cash(&a[0])?, int8(&a[1])?)),
        "int8_mul_cash" => |a| money(int8_mul_cash(int8(&a[0])?, cash(&a[1])?)),
        "cash_div_int8" => |a| money(cash_div_int8(cash(&a[0])?, int8(&a[1])?)),
        "cash_mul_int4" => |a| money(cash_mul_int4(cash(&a[0])?, int4(&a[1])?)),
        "int4_mul_cash" => |a| money(int4_mul_cash(int4(&a[0])?, cash(&a[1])?)),
        "cash_div_int4" => |a| money(cash_div_int4(cash(&a[0])?, int4(&a[1])?)),
        "cash_mul_int2" => |a| money(cash_mul_int2(cash(&a[0])?, int2(&a[1])?)),
        "int2_mul_cash" => |a| money(int2_mul_cash(int2(&a[0])?, cash(&a[1])?)),
        "cash_div_int2" => |a| money(cash_div_int2(cash(&a[0])?, int2(&a[1])?)),
        "cashlarger" => |a| Ok(Value::from_i64(cashlarger(cash(&a[0])?, cash(&a[1])?))),
        "cashsmaller" => |a| Ok(Value::from_i64(cashsmaller(cash(&a[0])?, cash(&a[1])?))),
        "cash_words" => |a| Ok(Value::build_text(cash_words(cash(&a[0])?))),
        "cash_send" => |a| Ok(Value::from_slice(&cash_send(cash(&a[0])?))?),
        "int4_cash" => |a| money(int4_cash(int4(&a[0])?)),
        "int8_cash" => |a| money(int8_cash(int8(&a[0])?)),
        "numeric_cash" => |a| money(numeric_cash(&a[0])),
        "cash_numeric" => |a| cash_numeric(cash(&a[0])?),
        _ => return None,
    })
}

fn money(result: Result<Cash>) -> Result<Value> {
    result.map(Value::from_i64)
}

fn boolean(holds: bool) -> Value {
    Value::from_i64(i64::from(holds))
}

fn cash(value: &Value) -> Result<Cash> {
    stored_cash(value)
}

fn integer(value: &Value) -> Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(number)) => Ok(*number),
        other => Err(LimboError::InternalError(format!(
            "{other} is not an integer"
        ))),
    }
}

fn int2(value: &Value) -> Result<i16> {
    i16::try_from(integer(value)?)
        .map_err(|_| LimboError::InternalError("an int2 does not fit in 16 bits".to_string()))
}

fn int4(value: &Value) -> Result<i32> {
    i32::try_from(integer(value)?)
        .map_err(|_| LimboError::InternalError("an int4 does not fit in 32 bits".to_string()))
}

fn int8(value: &Value) -> Result<i64> {
    integer(value)
}

fn float(value: &Value) -> Result<f64> {
    match value {
        Value::Numeric(Numeric::Float(number)) => Ok(f64::from(*number)),
        Value::Numeric(Numeric::Integer(number)) => Ok(*number as f64),
        other => Err(LimboError::InternalError(format!("{other} is not a float"))),
    }
}
