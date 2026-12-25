//! Ports of `src/backend/utils/adt/orderedsetaggs.c`.
//!
//! Not ported: the hypothetical-set aggregates, such as `rank(3) WITHIN GROUP (ORDER BY x)`.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{
    construct_empty_array, construct_md_array, equality_function, getarg_arraytype,
};
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE};
use crate::functions::float::{fused_multiply_add, percent_g};
use crate::functions::lsyscache::{FLOAT8OID, INTERVALOID};
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![
    ordered_set_transition,
    percentile_disc_final,
    percentile_cont_float8_final,
    percentile_cont_interval_final,
    percentile_disc_multi_final,
    percentile_cont_float8_multi_final,
    percentile_cont_interval_multi_final,
    mode_final,
];

// The pg_proc oids of the interval functions that `interval_lerp` calls.
const F_INTERVAL_PL: Oid = 1169;
const F_INTERVAL_MI: Oid = 1170;
const F_INTERVAL_MUL: Oid = 1618;

/// The state of an ordered-set aggregate for one group (`OSAPerGroupState`).
/// PostgreSQL sorts the values in the final function. Here core sorts the group's rows by the
/// WITHIN GROUP key before the transition function sees them, so `values` is already sorted.
#[derive(Default)]
struct OsaPerGroupState {
    /// The non-NULL values in key order. PostgreSQL's `number_of_rows` is the length.
    ///
    /// FIXME(pg-tuplesort): all values of a group stay in memory. PostgreSQL's tuplesort writes
    /// them to disk above `work_mem`. The final function needs the number of values before it can
    /// pick one, so it cannot take them one at a time from core's sorter. A sorter that the final
    /// function can read again by position would replace this list.
    values: Vec<Value>,
}

/// `ordered_set_transition`: the transition function of the ordered-set aggregates that sort one
/// column, such as `mode()`.
fn ordered_set_transition(call: &Call<'_>) -> Result<Value> {
    assert!(
        call.is_aggregate_call(),
        "ordered-set aggregate called in non-aggregate context"
    );
    // If first call, create the transition state workspace.
    let mut osastate = call.internal_or_insert_with(OsaPerGroupState::default);
    // Load the datum into the state, but only if it's not null.
    if !call.is_null(1) {
        osastate.values.push(call.datum(1).clone());
    }
    Ok(Value::Null)
}

/// `percentile_disc(float8) within group(anyelement)`: the discrete
/// percentile.
fn percentile_disc_final(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());
    // Get and check the percentile argument.
    if call.is_null(1) {
        return Ok(Value::Null);
    }
    let percentile = call.float8(1);
    check_percentile(percentile)?;
    // If there were no regular rows, the result is NULL.
    let Some(osastate) = call.internal::<OsaPerGroupState>() else {
        return Ok(Value::Null);
    };
    // number_of_rows could be zero if we only saw NULL input values.
    if osastate.values.is_empty() {
        return Ok(Value::Null);
    }
    Ok(discrete_percentile(&osastate.values, percentile).clone())
}

/// `percentile_cont(float8) within group(float8)`: the continuous
/// percentile.
fn percentile_cont_float8_final(call: &Call<'_>) -> Result<Value> {
    percentile_cont_final_common(call, float8_lerp)
}

/// `percentile_cont(float8) within group(interval)`: the continuous
/// percentile.
fn percentile_cont_interval_final(call: &Call<'_>) -> Result<Value> {
    percentile_cont_final_common(call, interval_lerp)
}

/// `LerpFunc`: interpolates between `lo` and `hi`. `pct` is between 0 and 1.
type LerpFunc = fn(call: &Call<'_>, lo: &Value, hi: &Value, pct: f64) -> Result<Value>;

/// `percentile_cont_final_common`: the continuous percentile, with `lerpfunc` for the key type.
fn percentile_cont_final_common(call: &Call<'_>, lerpfunc: LerpFunc) -> Result<Value> {
    assert!(call.is_aggregate_call());
    // Get and check the percentile argument.
    if call.is_null(1) {
        return Ok(Value::Null);
    }
    let percentile = call.float8(1);
    check_percentile(percentile)?;
    // If there were no regular rows, the result is NULL.
    let Some(osastate) = call.internal::<OsaPerGroupState>() else {
        return Ok(Value::Null);
    };
    // number_of_rows could be zero if we only saw NULL input values.
    let number_of_rows = osastate.values.len();
    if number_of_rows == 0 {
        return Ok(Value::Null);
    }
    let position = percentile * (number_of_rows - 1) as f64;
    let first_row = position.floor() as usize;
    let second_row = position.ceil() as usize;
    assert!(first_row < number_of_rows);
    let first_val = &osastate.values[first_row];
    if first_row == second_row {
        return Ok(first_val.clone());
    }
    let second_val = &osastate.values[second_row];
    // One fused operation: see [fused_multiply_add].
    let proportion =
        fused_multiply_add(percentile, (number_of_rows - 1) as f64, -(first_row as f64));
    lerpfunc(call, first_val, second_val, proportion)
}

/// `percentile_disc(float8[]) within group (anyelement)`: the discrete percentile of each
/// fraction of an array.
fn percentile_disc_multi_final(call: &Call<'_>) -> Result<Value> {
    percentile_multi_final_common(call, call.arg_type(2), |values, percentile| {
        Ok(discrete_percentile(values, percentile).clone())
    })
}

/// `percentile_cont(float8[]) within group (float8)`: the continuous percentile of each fraction
/// of an array.
fn percentile_cont_float8_multi_final(call: &Call<'_>) -> Result<Value> {
    percentile_cont_multi_final_common(call, FLOAT8OID, float8_lerp)
}

/// `percentile_cont(float8[]) within group (interval)`: the continuous percentile of each
/// fraction of an array.
fn percentile_cont_interval_multi_final(call: &Call<'_>) -> Result<Value> {
    percentile_cont_multi_final_common(call, INTERVALOID, interval_lerp)
}

/// `percentile_cont_multi_final_common`: the continuous percentile of each fraction of an array,
/// with `lerpfunc` for the key type `expect_type`.
fn percentile_cont_multi_final_common(
    call: &Call<'_>,
    expect_type: Oid,
    lerpfunc: LerpFunc,
) -> Result<Value> {
    percentile_multi_final_common(call, expect_type, |values, percentile| {
        // Two operations, and not a fused one as in [percentile_cont_final_common], because the
        // reference server rounds the product here. So its `percentile_cont(ARRAY[p])` can
        // differ from its `percentile_cont(p)` in the last digit. See [fused_multiply_add].
        let position = percentile * (values.len() - 1) as f64;
        let first_row = position.floor();
        let first_val = &values[first_row as usize];
        if first_row == position.ceil() {
            return Ok(first_val.clone());
        }
        let second_val = &values[first_row as usize + 1];
        lerpfunc(call, first_val, second_val, position - first_row)
    })
}

/// The part that the final functions for an array of fractions share. The result has the
/// dimensions and the bounds of the array of fractions, and NULL for each NULL fraction.
///
/// `setup_pct_info` sorts the fractions, so that PostgreSQL reads the sorted rows once. Here the
/// values are in memory, so the fractions keep their order.
/// - `key_type`: the type of the WITHIN GROUP key, which is the element type of the result.
/// - `value_at`: the value of one fraction. It gets the values of the group, at least one, and a
///   fraction between 0 and 1.
fn percentile_multi_final_common(
    call: &Call<'_>,
    key_type: Oid,
    value_at: impl Fn(&[Value], f64) -> Result<Value>,
) -> Result<Value> {
    assert!(call.is_aggregate_call());
    // Get the array of fractions.
    if call.is_null(1) {
        return Ok(Value::Null);
    }
    // If there were no regular rows, the result is NULL. As in PostgreSQL, a fraction that is out
    // of range is no error then.
    let Some(osastate) = call.internal::<OsaPerGroupState>() else {
        return Ok(Value::Null);
    };
    // number_of_rows could be zero if we only saw NULL input values.
    if osastate.values.is_empty() {
        return Ok(Value::Null);
    }
    let param = getarg_arraytype(call, 1);
    let percentiles: Vec<Option<f64>> = param
        .iter()
        .map(|element| match element.to_value() {
            Value::Null => None,
            percentile => Some(datum::get_float8(&percentile)),
        })
        .collect();
    if percentiles.is_empty() {
        return Ok(construct_empty_array(key_type));
    }
    // All fractions are checked before the first interpolation, which can fail too.
    for percentile in percentiles.iter().flatten() {
        check_percentile(*percentile)?;
    }
    let result = percentiles
        .into_iter()
        .map(|percentile| {
            percentile.map_or(Ok(Value::Null), |percentile| {
                value_at(&osastate.values, percentile)
            })
        })
        .collect::<Result<Vec<Value>>>()?;
    // We make the output array the same shape as the input.
    construct_md_array(&result, param.dims(), param.lbound(), key_type)
}

/// The discrete percentile of `values`, which are sorted and at least one.
fn discrete_percentile(values: &[Value], percentile: f64) -> &Value {
    // We need the smallest K such that (K/N) >= percentile. N>0, therefore
    // K >= N*percentile, therefore K = ceil(N*percentile). So we skip K-1
    // rows (if K>0) and return the next row fetched.
    let rownum = (percentile * values.len() as f64).ceil() as usize;
    assert!(rownum <= values.len());
    &values[rownum.saturating_sub(1)]
}

/// Fails with 22003 when the fraction is not between 0 and 1.
/// Example: `percentile_cont(1.5) WITHIN GROUP (ORDER BY x)`.
fn check_percentile(percentile: f64) -> Result<()> {
    if (0.0..=1.0).contains(&percentile) {
        return Ok(());
    }
    Err(ereport(
        ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
        format!(
            "percentile value {} is not between 0 and 1",
            percent_g(percentile)
        ),
    ))
}

/// `float8_lerp`.
fn float8_lerp(_call: &Call<'_>, lo: &Value, hi: &Value, pct: f64) -> Result<Value> {
    let loval = datum::get_float8(lo);
    let hival = datum::get_float8(hi);
    // One fused operation: see [fused_multiply_add].
    Ok(datum::float8(fused_multiply_add(pct, hival - loval, loval)))
}

/// `interval_lerp`.
fn interval_lerp(call: &Call<'_>, lo: &Value, hi: &Value, pct: f64) -> Result<Value> {
    let diff_result = call.oid_function_call(F_INTERVAL_MI, 0, &[hi.clone(), lo.clone()])?;
    let mul_result =
        call.oid_function_call(F_INTERVAL_MUL, 0, &[diff_result, datum::float8(pct)])?;
    call.oid_function_call(F_INTERVAL_PL, 0, &[mul_result, lo.clone()])
}

/// `mode() within group (anyelement)`: the most common value. On a tie, the value that sorts
/// first wins. Example: `mode() WITHIN GROUP (ORDER BY x)` over 2, 1, 2, 1 returns 1.
fn mode_final(call: &Call<'_>) -> Result<Value> {
    assert!(call.is_aggregate_call());
    // If there were no regular rows, the result is NULL.
    let Some(osastate) = call.internal::<OsaPerGroupState>() else {
        return Ok(Value::Null);
    };
    // FIXME(pg-catalog): PostgreSQL uses the equality operator of the WITHIN GROUP sort clause
    // (`SortGroupClause.eqop`). Without USING, which tursopg rejects, that is the type cache's
    // equality operator, which this lookup returns. A state that holds the sort clause would
    // replace the lookup.
    let equalfn = equality_function(call, call.arg_type(1))?;
    let mut mode_val = None;
    let mut mode_freq = 0_i64;
    let mut last_val = None;
    let mut last_val_freq = 0_i64;
    let mut last_val_is_mode = false;
    // Scan the values and count frequencies.
    for val in &osastate.values {
        match last_val {
            None => {
                // First nonnull value - it's the mode for now.
                mode_val = Some(val);
                last_val = Some(val);
                mode_freq = 1;
                last_val_freq = 1;
                last_val_is_mode = true;
            }
            Some(last) if datum::get_bool(&equalfn.call(&[val.clone(), last.clone()])?) => {
                // Value equal to previous value, count it.
                if last_val_is_mode {
                    // Needn't maintain last_val_freq.
                    mode_freq += 1;
                } else {
                    last_val_freq += 1;
                    if last_val_freq > mode_freq {
                        // last_val becomes new mode.
                        mode_val = last_val;
                        mode_freq = last_val_freq;
                        last_val_is_mode = true;
                    }
                }
            }
            Some(_) => {
                // val should replace last_val.
                last_val = Some(val);
                last_val_freq = 1;
                last_val_is_mode = false;
            }
        }
    }
    Ok(mode_val.cloned().unwrap_or(Value::Null))
}

#[cfg(test)]
mod tests {
    use turso_pg_catalog::PgProc;

    use super::*;

    #[test]
    fn the_functions_of_other_files() {
        for (oid, symbol) in [
            (F_INTERVAL_PL, "interval_pl"),
            (F_INTERVAL_MI, "interval_mi"),
            (F_INTERVAL_MUL, "interval_mul"),
        ] {
            assert_eq!(PgProc::by_oid(oid).unwrap().prosrc, symbol);
        }
    }
}
