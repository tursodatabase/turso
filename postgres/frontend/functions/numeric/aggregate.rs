//! The aggregate functions of `numeric.c`: the transition, inverse
//! transition and final functions.
//!
//! A state of the type `internal` is a [NumericAggState] or an
//! [Int128AggState]. PostgreSQL uses integers of 128 bits for the second one
//! on a platform that has them (`HAVE_INT128`). The ports are those paths.
//!
//! The state of `avg(int2)` and `avg(int4)` is an `int8[]` with the count
//! and the sum ([Int8TransTypeData]). It starts as the array `{0,0}`, which
//! is `pg_aggregate.agginitval`.
//!
//! A transition function with a state of the type `internal` returns NULL:
//! the caller keeps the state. An inverse transition function must also
//! say whether it removed the value, which a C function does by its result:
//! NULL when it cannot, so that the aggregate computes the frame again, and
//! the pointer to the state otherwise. An inverse transition function here
//! returns NULL when it cannot remove the value, and [state_pointer]
//! otherwise.

use turso_core::{Result, Value};

use super::accum::{accum_sum_add, accum_sum_final, accum_sum_reset, NumericSumAccum};
use super::var::{
    cmp_var, div_var, int128_to_numericvar, int64_to_numericvar, mul_var, select_div_scale,
    sub_var, NumericVar, Sign, CONST_ONE, CONST_ZERO,
};
use super::{
    get_numeric, int64_to_numeric, make_result, math::sqrt_var, numeric_add_opt_error,
    numeric_div_opt_error, Numeric,
};
use crate::functions::arrayfuncs::{encode, getarg_arraytype, ArrayElement, ArrayType};
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_INTERNAL_ERROR};

/// The state of the aggregates of `numeric` that compute a sum, a count
/// and, when `calc_sum_x2`, a sum of squares.
#[derive(Debug, Default)]
struct NumericAggState {
    calc_sum_x2: bool,
    /// The count of the finite values.
    n: i64,
    sum_x: NumericSumAccum,
    sum_x2: NumericSumAccum,
    /// The largest display scale of a value so far, and the number of
    /// values that have it.
    max_scale: i32,
    max_scale_count: i64,
    // These counts are not in `n`.
    nan_count: i64,
    pinf_count: i64,
    ninf_count: i64,
}

impl NumericAggState {
    /// `makeNumericAggState`.
    fn new(calc_sum_x2: bool) -> Self {
        Self {
            calc_sum_x2,
            ..Self::default()
        }
    }

    /// `NA_TOTAL_COUNT`.
    fn total_count(&self) -> i64 {
        self.n + self.nan_count + self.pinf_count + self.ninf_count
    }
}

/// The state of the aggregates of integers whose sum of values, or of
/// squares, fits in 128 bits: `Int128AggState`, which is `PolyNumAggState`.
#[derive(Debug, Default)]
struct Int128AggState {
    calc_sum_x2: bool,
    n: i64,
    sum_x: i128,
    sum_x2: i128,
}

impl Int128AggState {
    /// `makeInt128AggState`.
    fn new(calc_sum_x2: bool) -> Self {
        Self {
            calc_sum_x2,
            ..Self::default()
        }
    }
}

/// The state of `avg(int2)` and `avg(int4)`, and of `sum` of the same types
/// as a moving aggregate: the two elements of an `int8[]` value.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Int8TransTypeData {
    count: i64,
    sum: i64,
}

/// The transition function of the aggregates of `numeric` that need the sum
/// of squares.
pub(super) fn numeric_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(|| NumericAggState::new(true));
    if !call.is_null(1) {
        do_numeric_accum(&mut state, get_numeric(call.datum(1)));
    }
    Ok(Value::Null)
}

/// The transition function of the aggregates of `numeric` that do not need
/// the sum of squares.
pub(super) fn numeric_avg_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(|| NumericAggState::new(false));
    if !call.is_null(1) {
        do_numeric_accum(&mut state, get_numeric(call.datum(1)));
    }
    Ok(Value::Null)
}

/// The inverse transition function of the aggregates of `numeric`.
pub(super) fn numeric_accum_inv(call: &Call<'_>) -> Result<Value> {
    let mut state = call
        .internal::<NumericAggState>()
        .expect("numeric_accum_inv called with NULL state");
    if !call.is_null(1) && !do_numeric_discard(&mut state, get_numeric(call.datum(1))) {
        // The aggregate must compute the frame again.
        return Ok(Value::Null);
    }
    Ok(state_pointer())
}

pub(super) fn int2_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(|| Int128AggState::new(true));
    if !call.is_null(1) {
        do_int128_accum(&mut state, i128::from(call.int16(1)));
    }
    Ok(Value::Null)
}

pub(super) fn int4_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(|| Int128AggState::new(true));
    if !call.is_null(1) {
        do_int128_accum(&mut state, i128::from(call.int32(1)));
    }
    Ok(Value::Null)
}

pub(super) fn int8_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(|| NumericAggState::new(true));
    if !call.is_null(1) {
        let newval = int64_to_numeric(call.int64(1));
        do_numeric_accum(&mut state, get_numeric(&newval));
    }
    Ok(Value::Null)
}

/// The transition function for `int8` values when the sum of squares is
/// not needed.
pub(super) fn int8_avg_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(|| Int128AggState::new(false));
    if !call.is_null(1) {
        do_int128_accum(&mut state, i128::from(call.int64(1)));
    }
    Ok(Value::Null)
}

pub(super) fn int2_accum_inv(call: &Call<'_>) -> Result<Value> {
    let mut state = call
        .internal::<Int128AggState>()
        .expect("int2_accum_inv called with NULL state");
    if !call.is_null(1) {
        do_int128_discard(&mut state, i128::from(call.int16(1)));
    }
    Ok(state_pointer())
}

pub(super) fn int4_accum_inv(call: &Call<'_>) -> Result<Value> {
    let mut state = call
        .internal::<Int128AggState>()
        .expect("int4_accum_inv called with NULL state");
    if !call.is_null(1) {
        do_int128_discard(&mut state, i128::from(call.int32(1)));
    }
    Ok(state_pointer())
}

pub(super) fn int8_accum_inv(call: &Call<'_>) -> Result<Value> {
    let mut state = call
        .internal::<NumericAggState>()
        .expect("int8_accum_inv called with NULL state");
    if !call.is_null(1) {
        let newval = int64_to_numeric(call.int64(1));
        // All the values have the display scale 0, so this does not fail.
        let discarded = do_numeric_discard(&mut state, get_numeric(&newval));
        assert!(discarded, "do_numeric_discard failed unexpectedly");
    }
    Ok(state_pointer())
}

pub(super) fn int8_avg_accum_inv(call: &Call<'_>) -> Result<Value> {
    let mut state = call
        .internal::<Int128AggState>()
        .expect("int8_avg_accum_inv called with NULL state");
    if !call.is_null(1) {
        do_int128_discard(&mut state, i128::from(call.int64(1)));
    }
    Ok(state_pointer())
}

pub(super) fn numeric_poly_sum(call: &Call<'_>) -> Result<Value> {
    // NULL when no value was not NULL.
    let Some(state) = call
        .internal::<Int128AggState>()
        .filter(|state| state.n != 0)
    else {
        return Ok(Value::Null);
    };
    make_result(&int128_to_numericvar(state.sum_x))
}

pub(super) fn numeric_poly_avg(call: &Call<'_>) -> Result<Value> {
    let Some(state) = call
        .internal::<Int128AggState>()
        .filter(|state| state.n != 0)
    else {
        return Ok(Value::Null);
    };
    let countd = int64_to_numeric(state.n);
    let sumd = make_result(&int128_to_numericvar(state.sum_x))?;
    numeric_div_opt_error(get_numeric(&sumd), get_numeric(&countd))
}

pub(super) fn numeric_avg(call: &Call<'_>) -> Result<Value> {
    let Some(mut state) = call
        .internal::<NumericAggState>()
        .filter(|state| state.total_count() != 0)
    else {
        return Ok(Value::Null);
    };
    if let Some(special) = special_sum(&state) {
        return make_result(&special);
    }
    let n_datum = int64_to_numeric(state.n);
    let sum_x_datum = make_result(&accum_sum_final(&mut state.sum_x))?;
    numeric_div_opt_error(get_numeric(&sum_x_datum), get_numeric(&n_datum))
}

pub(super) fn numeric_sum(call: &Call<'_>) -> Result<Value> {
    let Some(mut state) = call
        .internal::<NumericAggState>()
        .filter(|state| state.total_count() != 0)
    else {
        return Ok(Value::Null);
    };
    if let Some(special) = special_sum(&state) {
        return make_result(&special);
    }
    make_result(&accum_sum_final(&mut state.sum_x))
}

pub(super) fn numeric_var_samp(call: &Call<'_>) -> Result<Value> {
    numeric_stddev(call, true, true)
}

pub(super) fn numeric_stddev_samp(call: &Call<'_>) -> Result<Value> {
    numeric_stddev(call, false, true)
}

pub(super) fn numeric_var_pop(call: &Call<'_>) -> Result<Value> {
    numeric_stddev(call, true, false)
}

pub(super) fn numeric_stddev_pop(call: &Call<'_>) -> Result<Value> {
    numeric_stddev(call, false, false)
}

pub(super) fn numeric_poly_var_samp(call: &Call<'_>) -> Result<Value> {
    numeric_poly_stddev(call, true, true)
}

pub(super) fn numeric_poly_stddev_samp(call: &Call<'_>) -> Result<Value> {
    numeric_poly_stddev(call, false, true)
}

pub(super) fn numeric_poly_var_pop(call: &Call<'_>) -> Result<Value> {
    numeric_poly_stddev(call, true, false)
}

pub(super) fn numeric_poly_stddev_pop(call: &Call<'_>) -> Result<Value> {
    numeric_poly_stddev(call, false, false)
}

/// The transition function of `sum(int2)`: the state is an `int8`, and NULL
/// before the first value that is not NULL. The function is not strict
/// because the first value is not of the type of the state.
pub(super) fn int2_sum(call: &Call<'_>) -> Result<Value> {
    int_sum(call, |call| i64::from(call.int16(1)))
}

pub(super) fn int4_sum(call: &Call<'_>) -> Result<Value> {
    int_sum(call, |call| i64::from(call.int32(1)))
}

/// A transition function for `sum(int8)` with a state of the type
/// `numeric`. No aggregate of PostgreSQL uses it now.
pub(super) fn int8_sum(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        // No value that is not NULL so far.
        if call.is_null(1) {
            return Ok(Value::Null);
        }
        return Ok(int64_to_numeric(call.int64(1)));
    }
    // A NULL value leaves the sum as it is.
    if call.is_null(1) {
        return Ok(call.datum(0).clone());
    }
    let newval = int64_to_numeric(call.int64(1));
    numeric_add_opt_error(get_numeric(call.datum(0)), get_numeric(&newval))
}

/// The transition function of `avg(int2)`, and of `sum(int2)` as a moving
/// aggregate.
pub(super) fn int2_avg_accum(call: &Call<'_>) -> Result<Value> {
    int_avg_accum(call, i64::from(call.int16(1)))
}

pub(super) fn int4_avg_accum(call: &Call<'_>) -> Result<Value> {
    int_avg_accum(call, i64::from(call.int32(1)))
}

pub(super) fn int2_avg_accum_inv(call: &Call<'_>) -> Result<Value> {
    int_avg_accum_inv(call, i64::from(call.int16(1)))
}

pub(super) fn int4_avg_accum_inv(call: &Call<'_>) -> Result<Value> {
    int_avg_accum_inv(call, i64::from(call.int32(1)))
}

/// The final function of `avg(int2)` and of `avg(int4)`.
pub(super) fn int8_avg(call: &Call<'_>) -> Result<Value> {
    let (_, transdata) = int8_trans_type_data(call)?;
    // SQL defines the average of no values to be NULL.
    if transdata.count == 0 {
        return Ok(Value::Null);
    }
    let countd = int64_to_numeric(transdata.count);
    let sumd = int64_to_numeric(transdata.sum);
    numeric_div_opt_error(get_numeric(&sumd), get_numeric(&countd))
}

/// The final function of `sum(int2)` and of `sum(int4)` as moving
/// aggregates.
pub(super) fn int2int4_sum(call: &Call<'_>) -> Result<Value> {
    let (_, transdata) = int8_trans_type_data(call)?;
    // SQL defines the sum of no values to be NULL.
    if transdata.count == 0 {
        return Ok(Value::Null);
    }
    Ok(datum::int64(transdata.sum))
}

/// The body of `int2_avg_accum` and of `int4_avg_accum`.
fn int_avg_accum(call: &Call<'_>, newval: i64) -> Result<Value> {
    let (transarray, mut transdata) = int8_trans_type_data(call)?;
    // PostgreSQL compiles with `-fwrapv`: a count or a sum out of range
    // wraps.
    transdata.count = transdata.count.wrapping_add(1);
    transdata.sum = transdata.sum.wrapping_add(newval);
    transdata.into_array(transarray)
}

/// The body of `int2_avg_accum_inv` and of `int4_avg_accum_inv`.
fn int_avg_accum_inv(call: &Call<'_>, newval: i64) -> Result<Value> {
    let (transarray, mut transdata) = int8_trans_type_data(call)?;
    transdata.count = transdata.count.wrapping_sub(1);
    transdata.sum = transdata.sum.wrapping_sub(newval);
    transdata.into_array(transarray)
}

/// The `int8[]` state in argument 0 of `call`, and its two elements. A
/// user can call a function of the aggregate with another array, and gets
/// the error of C.
///
/// C compares the size in bytes of the array with the size of an array of
/// one dimension and two elements. An array of two dimensions and one
/// element, such as `{{5}}`, has that size too, and C then reads and writes
/// eight bytes after the array. This port refuses that array.
fn int8_trans_type_data<'a>(call: &Call<'a>) -> Result<(ArrayType<'a>, Int8TransTypeData)> {
    let transarray = getarg_arraytype(call, 0);
    if transarray.hasnull() || transarray.dims() != [2] {
        // elog(ERROR) in C.
        return Err(ereport(
            ERRCODE_INTERNAL_ERROR,
            "expected 2-element int8 array",
        ));
    }
    let transdata = Int8TransTypeData {
        count: transarray.get(0).integer(),
        sum: transarray.get(1).integer(),
    };
    Ok((transarray, transdata))
}

impl Int8TransTypeData {
    /// The state `transarray` with these two elements. C changes the
    /// elements of the array in place, so every other part of the array
    /// stays.
    fn into_array(self, transarray: ArrayType<'_>) -> Result<Value> {
        let elements = [
            ArrayElement::Integer(self.count),
            ArrayElement::Integer(self.sum),
        ];
        encode(
            transarray.elemtype(),
            transarray.dims(),
            transarray.lbound(),
            false,
            elements.into_iter(),
        )
    }
}

/// What an inverse transition function returns when it removed the value:
/// a value that is not NULL, in the place of C's pointer to the state.
fn state_pointer() -> Value {
    datum::bool(true)
}

/// `do_numeric_accum`: adds a value to the state.
fn do_numeric_accum(state: &mut NumericAggState, newval: Numeric<'_>) {
    // NaN and the infinities have counts of their own.
    if newval.is_special() {
        if newval.is_pinf() {
            state.pinf_count += 1;
        } else if newval.is_ninf() {
            state.ninf_count += 1;
        } else {
            state.nan_count += 1;
        }
        return;
    }
    let x = newval.to_var();

    // The largest display scale so far is needed to remove a value later
    // (see `do_numeric_discard`).
    if x.dscale > state.max_scale {
        state.max_scale = x.dscale;
        state.max_scale_count = 1;
    } else if x.dscale == state.max_scale {
        state.max_scale_count += 1;
    }

    state.n += 1;
    accum_sum_add(&mut state.sum_x, &x);
    if state.calc_sum_x2 {
        let x2 = mul_var(&x, &x, x.dscale * 2);
        accum_sum_add(&mut state.sum_x2, &x2);
    }
}

/// `do_numeric_discard`: removes a value from the state. Returns false when
/// it cannot.
///
/// After the values 1.01 and 2 the sum is 3.01. Without 1.01 the sum must
/// be 2 and not 2.00, as if only 2 had been added. The state does not know
/// the display scales of the values that are left, so it cannot remove the
/// last value that has the largest display scale.
fn do_numeric_discard(state: &mut NumericAggState, newval: Numeric<'_>) -> bool {
    if newval.is_special() {
        if newval.is_pinf() {
            state.pinf_count -= 1;
        } else if newval.is_ninf() {
            state.ninf_count -= 1;
        } else {
            state.nan_count -= 1;
        }
        return true;
    }
    let mut x = newval.to_var();

    if x.dscale == state.max_scale {
        if state.max_scale_count > 1 || state.max_scale == 0 {
            // Other values have the same display scale, or the scale is 0
            // anyway.
            state.max_scale_count -= 1;
        } else if state.n == 1 {
            // No finite value is left.
            state.max_scale = 0;
            state.max_scale_count = 0;
        } else {
            // The new largest display scale is not known.
            return false;
        }
    }

    let more = state.n > 1;
    state.n -= 1;
    if more {
        // Add the negation of the value.
        let x2 = state.calc_sum_x2.then(|| {
            let mut x2 = mul_var(&x, &x, x.dscale * 2);
            // The square is never negative.
            x2.sign = Sign::Neg;
            x2
        });
        x.sign = if x.sign == Sign::Pos {
            Sign::Neg
        } else {
            Sign::Pos
        };
        accum_sum_add(&mut state.sum_x, &x);
        if let Some(x2) = x2 {
            accum_sum_add(&mut state.sum_x2, &x2);
        }
    } else {
        assert_eq!(state.n, 0);
        accum_sum_reset(&mut state.sum_x);
        if state.calc_sum_x2 {
            accum_sum_reset(&mut state.sum_x2);
        }
    }
    true
}

/// `do_int128_accum`: adds a value to the state.
fn do_int128_accum(state: &mut Int128AggState, newval: i128) {
    // PostgreSQL compiles with `-fwrapv`: a sum out of range wraps.
    if state.calc_sum_x2 {
        state.sum_x2 = state.sum_x2.wrapping_add(newval.wrapping_mul(newval));
    }
    state.sum_x = state.sum_x.wrapping_add(newval);
    state.n += 1;
}

/// `do_int128_discard`: removes a value from the state.
fn do_int128_discard(state: &mut Int128AggState, newval: i128) {
    if state.calc_sum_x2 {
        state.sum_x2 = state.sum_x2.wrapping_sub(newval.wrapping_mul(newval));
    }
    state.sum_x = state.sum_x.wrapping_sub(newval);
    state.n -= 1;
}

/// The result of a sum or of an average that a NaN or an infinity decides,
/// if one does. An infinity and its opposite give NaN.
fn special_sum(state: &NumericAggState) -> Option<NumericVar> {
    if state.nan_count > 0 || (state.pinf_count > 0 && state.ninf_count > 0) {
        Some(NumericVar::special(Sign::NaN))
    } else if state.pinf_count > 0 {
        Some(NumericVar::special(Sign::PInf))
    } else if state.ninf_count > 0 {
        Some(NumericVar::special(Sign::NInf))
    } else {
        None
    }
}

/// The final functions of the variance and of the standard deviation of a
/// [NumericAggState].
fn numeric_stddev(call: &Call<'_>, variance: bool, sample: bool) -> Result<Value> {
    let mut state = call.internal::<NumericAggState>();
    let result = numeric_stddev_internal(state.as_deref_mut(), variance, sample)?;
    Ok(result.unwrap_or(Value::Null))
}

/// The final functions of the variance and of the standard deviation of an
/// [Int128AggState].
fn numeric_poly_stddev(call: &Call<'_>, variance: bool, sample: bool) -> Result<Value> {
    let state = call.internal::<Int128AggState>();
    let result = numeric_poly_stddev_internal(state.as_deref(), variance, sample)?;
    Ok(result.unwrap_or(Value::Null))
}

/// `numeric_poly_stddev_internal`: [numeric_stddev_internal] for the sums
/// of an [Int128AggState].
fn numeric_poly_stddev_internal(
    state: Option<&Int128AggState>,
    variance: bool,
    sample: bool,
) -> Result<Option<Value>> {
    let mut numstate = NumericAggState::default();
    if let Some(state) = state {
        numstate.n = state.n;
        accum_sum_add(&mut numstate.sum_x, &int128_to_numericvar(state.sum_x));
        accum_sum_add(&mut numstate.sum_x2, &int128_to_numericvar(state.sum_x2));
    }
    numeric_stddev_internal(Some(&mut numstate), variance, sample)
}

/// `numeric_stddev_internal`: the variance (`variance`) or the standard
/// deviation of the values of the state, of a sample (`sample`) or of a
/// population. None when the statistic is not defined: the result is NULL.
fn numeric_stddev_internal(
    state: Option<&mut NumericAggState>,
    variance: bool,
    sample: bool,
) -> Result<Option<Value>> {
    // The statistics of a sample are not defined for one value or none,
    // and those of a population for no value. NaN and the infinities count
    // as values here.
    let Some(state) = state else {
        return Ok(None);
    };
    let tot_count = state.total_count();
    if tot_count == 0 || (sample && tot_count <= 1) {
        return Ok(None);
    }

    // An infinity gives NaN, as for the `float8` functions.
    if state.nan_count > 0 || state.pinf_count > 0 || state.ninf_count > 0 {
        return make_result(&NumericVar::special(Sign::NaN)).map(Some);
    }

    let v_n = int64_to_numericvar(state.n);
    let vsum_x = accum_sum_final(&mut state.sum_x);
    let vsum_x2 = accum_sum_final(&mut state.sum_x2);
    let v_nminus1 = sub_var(&v_n, &CONST_ONE);

    // The scale of the products.
    let rscale = vsum_x.dscale * 2;

    // N * sumX2 - sumX * sumX
    let vsum_x = mul_var(&vsum_x, &vsum_x, rscale);
    let vsum_x2 = mul_var(&v_n, &vsum_x2, rscale);
    let vsum_x2 = sub_var(&vsum_x2, &vsum_x);

    if cmp_var(&vsum_x2, &CONST_ZERO) <= 0 {
        // A rounding error can make the numerator negative.
        return make_result(&CONST_ZERO).map(Some);
    }
    let denominator = if sample {
        // N * (N - 1)
        mul_var(&v_n, &v_nminus1, 0)
    } else {
        // N * N
        mul_var(&v_n, &v_n, 0)
    };
    let rscale = select_div_scale(&vsum_x2, &denominator);
    let mut result = div_var(&vsum_x2, &denominator, rscale, true, true)?;
    if !variance {
        result = sqrt_var(&result, rscale)?;
    }
    make_result(&result).map(Some)
}

/// The body of `int2_sum` and of `int4_sum`. `newval` reads argument 1.
fn int_sum(call: &Call<'_>, newval: impl Fn(&Call<'_>) -> i64) -> Result<Value> {
    if call.is_null(0) {
        // No value that is not NULL so far.
        if call.is_null(1) {
            return Ok(Value::Null);
        }
        return Ok(datum::int64(newval(call)));
    }
    let oldsum = call.int64(0);
    // A NULL value leaves the sum as it is.
    if call.is_null(1) {
        return Ok(datum::int64(oldsum));
    }
    // PostgreSQL compiles with `-fwrapv`: a sum out of range wraps.
    Ok(datum::int64(oldsum.wrapping_add(newval(call))))
}

#[cfg(test)]
mod tests {
    use turso_core::LimboError;
    use turso_pg_catalog::{PgAggregate, PgProc, PG_AGGREGATE};

    use super::super::numeric_out_internal;
    use super::*;
    use crate::functions::arrayfuncs::tests::{array, out};
    use crate::functions::lsyscache::{INT2OID, INT4OID, INT8OID};
    use crate::functions::tests::{call, i, run};

    /// `'text'::int8[]`.
    fn state(text: &str) -> Value {
        array(text, INT8OID)
    }

    /// The results are those of `int4_avg_accum('{0,0}', 5)` and the like
    /// on the reference server.
    #[test]
    fn the_functions_of_the_array_state_give_the_results_of_the_server() {
        let accum =
            |symbol: &str, text: &str, newval: i32| out(&run(symbol, &[state(text), i(newval)]));
        assert_eq!(accum("int4_avg_accum", "{0,0}", 5), "{1,5}");
        assert_eq!(accum("int4_avg_accum", "{2,10}", -7), "{3,3}");
        assert_eq!(accum("int2_avg_accum", "{2,10}", 32767), "{3,32777}");
        assert_eq!(
            accum("int4_avg_accum", "{1,9223372036854775807}", 1),
            "{2,-9223372036854775808}"
        );
        // The bounds of the array stay.
        assert_eq!(accum("int4_avg_accum", "[5:6]={2,10}", 3), "[5:6]={3,13}");
        assert_eq!(accum("int2_avg_accum", "{0,0}", -32768), "{1,-32768}");
        assert_eq!(
            accum("int4_avg_accum", "{-3,-4}", 2147483647),
            "{-2,2147483643}"
        );

        assert_eq!(accum("int4_avg_accum_inv", "{2,10}", 7), "{1,3}");
        assert_eq!(accum("int4_avg_accum_inv", "{1,5}", 5), "{0,0}");
        assert_eq!(
            accum("int4_avg_accum_inv", "{1,-9223372036854775808}", 1),
            "{0,9223372036854775807}"
        );
        assert_eq!(accum("int2_avg_accum_inv", "{2,10}", 7), "{1,3}");
        assert_eq!(
            accum("int2_avg_accum_inv", "[0:1]={0,0}", -1),
            "[0:1]={-1,1}"
        );

        let avg = |text: &str| match run("int8_avg", &[state(text)]) {
            Value::Null => "NULL".to_string(),
            value => numeric_out_internal(get_numeric(&value)),
        };
        assert_eq!(avg("{0,0}"), "NULL");
        assert_eq!(avg("{3,10}"), "3.3333333333333333");
        assert_eq!(avg("{2,-7}"), "-3.5000000000000000");
        assert_eq!(avg("{7,9223372036854775807}"), "1317624576693539401");
        assert_eq!(avg("{1,0}"), "0.00000000000000000000");
        assert_eq!(avg("{-1,5}"), "-5.0000000000000000");
        assert_eq!(avg("[7:8]={4,10}"), "2.5000000000000000");

        let sum = |text: &str| run("int2int4_sum", &[state(text)]);
        assert_eq!(sum("{0,0}"), Value::Null);
        assert_eq!(sum("{0,7}"), Value::Null);
        assert_eq!(sum("{3,10}"), datum::int64(10));
        assert_eq!(sum("{1,-9223372036854775808}"), datum::int64(i64::MIN));
        assert_eq!(sum("[0:1]={1,5}"), datum::int64(5));
    }

    /// `select int4_avg_accum('{1,2,3}', 1)` and the like on the reference
    /// server. SQL can call a function of the aggregate with any `int8[]`.
    #[test]
    fn the_functions_of_the_array_state_refuse_another_array() {
        let error = |symbol: &str, args: &[Value]| match call(symbol, args).unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        };
        let expected = ("XX000", "expected 2-element int8 array".to_string());
        for text in [
            "{1,2,3}",
            "{1}",
            "{}",
            "{1,NULL}",
            "{NULL,1}",
            "{{1,2}}",
            "{{1},{2}}",
        ] {
            for symbol in [
                "int2_avg_accum",
                "int4_avg_accum",
                "int2_avg_accum_inv",
                "int4_avg_accum_inv",
            ] {
                assert_eq!(error(symbol, &[state(text), i(1)]), expected, "{text}");
            }
            for symbol in ["int8_avg", "int2int4_sum"] {
                assert_eq!(error(symbol, &[state(text)]), expected, "{text}");
            }
        }
    }

    /// The pg_aggregate row of the aggregate `name` on the type `argtype`.
    fn aggregate_row(name: &str, argtype: u32) -> &'static PgAggregate {
        let proc = turso_pg_catalog::PG_PROC
            .iter()
            .find(|row| row.prokind == 'a' && row.proname == name && row.proargtypes == [argtype])
            .unwrap();
        PG_AGGREGATE
            .iter()
            .find(|row| row.aggfnoid == proc.oid)
            .unwrap()
    }

    /// One call of the function with the pg_proc oid `function`. A strict
    /// function is not called on NULL: the state stays.
    fn step(function: u32, state: Value, value: &Value) -> Value {
        let row = PgProc::by_oid(function).unwrap();
        assert!(row.proisstrict);
        if matches!(value, Value::Null) {
            return state;
        }
        run(row.prosrc, &[state, value.clone()])
    }

    /// `select avg(x) from (values (1), (2), (4)) v(x)` and the like on the
    /// reference server. The state starts as `agginitval`, which `array_in`
    /// reads, as in PostgreSQL.
    #[test]
    fn avg_of_integers_runs_on_an_array_state() {
        let avg = |argtype: u32, values: &[Value]| {
            let row = aggregate_row("avg", argtype);
            let mut state = state(row.agginitval.unwrap());
            for value in values {
                state = step(row.aggtransfn, state, value);
            }
            let finalfn = PgProc::by_oid(row.aggfinalfn).unwrap();
            match run(finalfn.prosrc, &[state]) {
                Value::Null => "NULL".to_string(),
                value => numeric_out_internal(get_numeric(&value)),
            }
        };
        assert_eq!(avg(INT4OID, &[i(1), i(2), i(4)]), "2.3333333333333333");
        assert_eq!(
            avg(INT2OID, &[i(1), i(2), i(-4), Value::Null]),
            "-0.33333333333333333333"
        );
        assert_eq!(avg(INT4OID, &[Value::Null]), "NULL");
    }

    /// `select avg(x) over w, sum(x) over w from (values (1), (2), (4), (8))
    /// v(x) window w as (order by x rows between 1 preceding and current
    /// row)` on the reference server, and `sum` of the same values as
    /// `int2`.
    #[test]
    fn moving_avg_and_sum_of_integers_run_on_an_array_state() {
        let moving = |name: &str, argtype: u32| {
            let row = aggregate_row(name, argtype);
            let values = [i(1), i(2), i(4), i(8)];
            let mut state = state(row.aggminitval.unwrap());
            let mut results = Vec::new();
            for (current, value) in values.iter().enumerate() {
                if current > 1 {
                    state = step(row.aggminvtransfn, state, &values[current - 2]);
                }
                state = step(row.aggmtransfn, state, value);
                let finalfn = PgProc::by_oid(row.aggmfinalfn).unwrap();
                results.push(match run(finalfn.prosrc, &[state.clone()]) {
                    Value::Null => "NULL".to_string(),
                    value if finalfn.prosrc == "int8_avg" => {
                        numeric_out_internal(get_numeric(&value))
                    }
                    value => datum::get_int64(&value).to_string(),
                });
            }
            results
        };
        assert_eq!(
            moving("avg", INT4OID),
            [
                "1.00000000000000000000",
                "1.5000000000000000",
                "3.0000000000000000",
                "6.0000000000000000"
            ]
        );
        assert_eq!(moving("sum", INT4OID), ["1", "3", "6", "12"]);
        assert_eq!(moving("sum", INT2OID), ["1", "3", "6", "12"]);
    }
}
