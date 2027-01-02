//! The arithmetic of `timestamp.c`: the operators of timestamps and
//! intervals, the `justify` functions, the `in_range` functions of window
//! frames, the aggregates of intervals and `age`.

use turso_core::{Result, Value};
use turso_pg_tz::Zone;

use super::compare::{interval_cmp_internal, interval_sign};
use super::{
    get_interval, interval_datum, interval_out_of_range, is_valid_timestamp, itm2interval,
    lookup_timezone, timestamp2tm, timestamp2tm_zone, timestamp_not_finite, tm2timestamp, Interval,
    DT_NOBEGIN, DT_NOEND,
};
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DIVISION_BY_ZERO, ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
};

/// `timestamp_mi`: the interval between two timestamps, in days and a
/// time.
pub(super) fn timestamp_mi(call: &Call<'_>) -> Result<Value> {
    let dt1 = call.int64(0);
    let dt2 = call.int64(1);

    // "infinity - infinity" is an error, because no interval is like NaN.
    if timestamp_not_finite(dt1) || timestamp_not_finite(dt2) {
        return Ok(interval_datum(&infinite_difference(dt1, dt2)?));
    }

    let result = Interval {
        time: dt1.checked_sub(dt2).ok_or_else(interval_out_of_range)?,
        day: 0,
        month: 0,
    };

    // For two `timestamptz` this is wrong when the days between them have
    // not 24 hours. PostgreSQL keeps it, because much depends on it.
    Ok(interval_datum(&justify_hours(result)?))
}

/// `interval_justify_interval`: makes the time less than a day and the
/// days less than a month, and gives the three fields one sign.
pub(super) fn interval_justify_interval(call: &Call<'_>) -> Result<Value> {
    let mut result = get_interval(call.datum(0));
    if result.not_finite() {
        return Ok(interval_datum(&result));
    }

    // The days go to the months first when that can prevent an overflow.
    if (result.day > 0 && result.time > 0) || (result.day < 0 && result.time < 0) {
        let wholemonth = result.day / DAYS_PER_MONTH;
        result.day -= wholemonth * DAYS_PER_MONTH;
        result.month = result
            .month
            .checked_add(wholemonth)
            .ok_or_else(interval_out_of_range)?;
    }

    // The whole days of the time are at most about 1.07e8. After the step
    // above the days are less than a month, and without it the days and
    // the time have two signs. So this sum does not overflow.
    let wholeday = result.time / USECS_PER_DAY;
    result.time -= wholeday * USECS_PER_DAY;
    result.day += wholeday as i32;

    let wholemonth = result.day / DAYS_PER_MONTH;
    result.day -= wholemonth * DAYS_PER_MONTH;
    result.month = result
        .month
        .checked_add(wholemonth)
        .ok_or_else(interval_out_of_range)?;

    if result.month > 0 && (result.day < 0 || (result.day == 0 && result.time < 0)) {
        result.day += DAYS_PER_MONTH;
        result.month -= 1;
    } else if result.month < 0 && (result.day > 0 || (result.day == 0 && result.time > 0)) {
        result.day -= DAYS_PER_MONTH;
        result.month += 1;
    }

    if result.day > 0 && result.time < 0 {
        result.time += USECS_PER_DAY;
        result.day -= 1;
    } else if result.day < 0 && result.time > 0 {
        result.time -= USECS_PER_DAY;
        result.day += 1;
    }

    Ok(interval_datum(&result))
}

/// `interval_justify_hours`: makes the time less than a day, and adds the
/// rest to the days.
pub(super) fn interval_justify_hours(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&justify_hours(get_interval(call.datum(0)))?))
}

/// `interval_justify_days`: makes the days less than a month, and adds the
/// rest to the months.
pub(super) fn interval_justify_days(call: &Call<'_>) -> Result<Value> {
    let mut result = get_interval(call.datum(0));
    if result.not_finite() {
        return Ok(interval_datum(&result));
    }

    let wholemonth = result.day / DAYS_PER_MONTH;
    result.day -= wholemonth * DAYS_PER_MONTH;
    result.month = result
        .month
        .checked_add(wholemonth)
        .ok_or_else(interval_out_of_range)?;

    if result.month > 0 && result.day < 0 {
        result.day += DAYS_PER_MONTH;
        result.month -= 1;
    } else if result.month < 0 && result.day > 0 {
        result.day -= DAYS_PER_MONTH;
        result.month += 1;
    }

    Ok(interval_datum(&result))
}

/// `timestamp_pl_interval`: adds an interval to a timestamp.
pub(super) fn timestamp_pl_interval(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(1));
    Ok(datum::int64(timestamp_pl_interval_internal(
        call.int64(0),
        &span,
    )?))
}

pub(super) fn timestamp_mi_interval(call: &Call<'_>) -> Result<Value> {
    let tspan = interval_um_internal(&get_interval(call.datum(1)))?;
    Ok(datum::int64(timestamp_pl_interval_internal(
        call.int64(0),
        &tspan,
    )?))
}

/// `timestamptz_pl_interval`: adds an interval to an instant. The months
/// and the days are those of the time zone of the session.
pub(super) fn timestamptz_pl_interval(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(1));
    let zone = call.session().time_zone();
    Ok(datum::int64(timestamptz_pl_interval_internal(
        call.int64(0),
        &span,
        zone.zone(),
    )?))
}

pub(super) fn timestamptz_mi_interval(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(1));
    let zone = call.session().time_zone();
    Ok(datum::int64(timestamptz_mi_interval_internal(
        call.int64(0),
        &span,
        zone.zone(),
    )?))
}

/// `timestamptz_pl_interval_at_zone`: [timestamptz_pl_interval] in the
/// time zone of the third argument.
pub(super) fn timestamptz_pl_interval_at_zone(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(1));
    let attimezone = lookup_timezone(call.text(2), call.session())?;
    Ok(datum::int64(timestamptz_pl_interval_internal(
        call.int64(0),
        &span,
        attimezone.zone(),
    )?))
}

pub(super) fn timestamptz_mi_interval_at_zone(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(1));
    let attimezone = lookup_timezone(call.text(2), call.session())?;
    Ok(datum::int64(timestamptz_mi_interval_internal(
        call.int64(0),
        &span,
        attimezone.zone(),
    )?))
}

pub(super) fn interval_um(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&interval_um_internal(&get_interval(
        call.datum(0),
    ))?))
}

pub(super) fn interval_pl(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&interval_pl_internal(
        &get_interval(call.datum(0)),
        &get_interval(call.datum(1)),
    )?))
}

pub(super) fn interval_mi(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&interval_mi_internal(
        &get_interval(call.datum(0)),
        &get_interval(call.datum(1)),
    )?))
}

/// `interval_mul`: an interval times a number. PostgreSQL has no
/// `interval_abs`, because it is not clear what its result is.
pub(super) fn interval_mul(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&interval_mul_internal(
        &get_interval(call.datum(0)),
        call.float8(1),
    )?))
}

pub(super) fn mul_d_interval(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&interval_mul_internal(
        &get_interval(call.datum(1)),
        call.float8(0),
    )?))
}

pub(super) fn interval_div(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&interval_div_internal(
        &get_interval(call.datum(0)),
        call.float8(1),
    )?))
}

/// `in_range_timestamptz_interval`: whether `val` is in the frame of a
/// window that starts or ends at `base` minus or plus `offset`.
///
/// The standard says that the offset is not negative. For an interval,
/// that is the sign that the comparison operators of intervals see.
pub(super) fn in_range_timestamptz_interval(call: &Call<'_>) -> Result<Value> {
    let val = call.int64(0);
    let base = call.int64(1);
    let offset = get_interval(call.datum(2));
    let sub = call.bool(3);
    let less = call.bool(4);

    check_in_range_offset(&offset)?;

    // An infinite base and an infinite offset, whose sum is an error. As
    // for the float types, each value is infinitely before +infinity and
    // infinitely after -infinity.
    if offset.is_noend()
        && (if sub {
            base == DT_NOEND
        } else {
            base == DT_NOBEGIN
        })
    {
        return Ok(datum::bool(true));
    }

    // PostgreSQL does not prevent an overflow here.
    let zone = call.session().time_zone();
    let sum = if sub {
        timestamptz_mi_interval_internal(base, &offset, zone.zone())?
    } else {
        timestamptz_pl_interval_internal(base, &offset, zone.zone())?
    };

    Ok(datum::bool(if less { val <= sum } else { val >= sum }))
}

pub(super) fn in_range_timestamp_interval(call: &Call<'_>) -> Result<Value> {
    let offset = get_interval(call.datum(2));
    Ok(datum::bool(in_range_timestamp_interval_internal(
        call.int64(0),
        call.int64(1),
        &offset,
        call.bool(3),
        call.bool(4),
    )?))
}

/// The code of `in_range_timestamp_interval`, for the ports that call it
/// with `DirectFunctionCall5` in C.
pub(crate) fn in_range_timestamp_interval_internal(
    val: i64,
    base: i64,
    offset: &Interval,
    sub: bool,
    less: bool,
) -> Result<bool> {
    check_in_range_offset(offset)?;

    if offset.is_noend()
        && (if sub {
            base == DT_NOEND
        } else {
            base == DT_NOBEGIN
        })
    {
        return Ok(true);
    }

    let sum = if sub {
        timestamp_pl_interval_internal(base, &interval_um_internal(offset)?)?
    } else {
        timestamp_pl_interval_internal(base, offset)?
    };

    Ok(if less { val <= sum } else { val >= sum })
}

pub(super) fn in_range_interval_interval(call: &Call<'_>) -> Result<Value> {
    let val = get_interval(call.datum(0));
    let base = get_interval(call.datum(1));
    let offset = get_interval(call.datum(2));
    let sub = call.bool(3);
    let less = call.bool(4);

    check_in_range_offset(&offset)?;

    if offset.is_noend()
        && (if sub {
            base.is_noend()
        } else {
            base.is_nobegin()
        })
    {
        return Ok(datum::bool(true));
    }

    let sum = if sub {
        interval_mi_internal(&base, &offset)?
    } else {
        interval_pl_internal(&base, &offset)?
    };

    let order = interval_cmp_internal(&val, &sum);
    Ok(datum::bool(if less { order <= 0 } else { order >= 0 }))
}

/// `IntervalAggState`: the state of the aggregates `sum(interval)` and
/// `avg(interval)`.
#[derive(Debug, Default)]
struct IntervalAggState {
    /// The number of finite intervals.
    n: i64,
    /// The sum of the finite intervals.
    sum_x: Interval,
    /// The number of intervals that are `infinity`. `n` does not count
    /// them.
    p_inf_count: i64,
    /// The number of intervals that are `-infinity`. `n` does not count
    /// them.
    n_inf_count: i64,
}

impl IntervalAggState {
    /// `IA_TOTAL_COUNT`.
    fn total_count(&self) -> i64 {
        self.n + self.p_inf_count + self.n_inf_count
    }
}

/// `interval_avg_accum`: the transition function of `sum(interval)` and
/// `avg(interval)`.
pub(super) fn interval_avg_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(IntervalAggState::default);
    if !call.is_null(1) {
        do_interval_accum(&mut state, &get_interval(call.datum(1)))?;
    }
    Ok(Value::Null)
}

/// `interval_avg_accum_inv`: the inverse transition function of
/// `sum(interval)` and `avg(interval)`, for a window frame that moves.
pub(super) fn interval_avg_accum_inv(call: &Call<'_>) -> Result<Value> {
    let mut state = call
        .internal::<IntervalAggState>()
        .expect("interval_avg_accum_inv called with NULL state");
    if !call.is_null(1) {
        do_interval_discard(&mut state, &get_interval(call.datum(1)))?;
    }
    Ok(datum::state_pointer())
}

/// `interval_avg`: the final function of `avg(interval)`.
pub(super) fn interval_avg(call: &Call<'_>) -> Result<Value> {
    // NULL when no input was not NULL.
    let Some(state) = call.internal::<IntervalAggState>() else {
        return Ok(Value::Null);
    };
    if state.total_count() == 0 {
        return Ok(Value::Null);
    }

    // Infinities of one sign give that infinity. Infinities of two signs
    // are an error.
    if state.p_inf_count > 0 || state.n_inf_count > 0 {
        if state.p_inf_count > 0 && state.n_inf_count > 0 {
            return Err(interval_out_of_range());
        }
        return Ok(interval_datum(if state.p_inf_count > 0 {
            &Interval::NOEND
        } else {
            &Interval::NOBEGIN
        }));
    }

    Ok(interval_datum(&interval_div_internal(
        &state.sum_x,
        state.n as f64,
    )?))
}

/// `interval_sum`: the final function of `sum(interval)`.
pub(super) fn interval_sum(call: &Call<'_>) -> Result<Value> {
    let Some(state) = call.internal::<IntervalAggState>() else {
        return Ok(Value::Null);
    };
    if state.total_count() == 0 {
        return Ok(Value::Null);
    }

    if state.p_inf_count > 0 && state.n_inf_count > 0 {
        return Err(interval_out_of_range());
    }

    Ok(interval_datum(if state.p_inf_count > 0 {
        &Interval::NOEND
    } else if state.n_inf_count > 0 {
        &Interval::NOBEGIN
    } else {
        &state.sum_x
    }))
}

/// `timestamp_age`: the difference of two timestamps in years, months,
/// days and a time. The years and the months of the result have no
/// calendar, so the result is not an exact length of time.
pub(super) fn timestamp_age(call: &Call<'_>) -> Result<Value> {
    let dt1 = call.int64(0);
    let dt2 = call.int64(1);

    if timestamp_not_finite(dt1) || timestamp_not_finite(dt2) {
        return Ok(interval_datum(&infinite_difference(dt1, dt2)?));
    }

    let fields1 = timestamp2tm(dt1).ok_or_else(timestamp_out_of_range)?;
    let fields2 = timestamp2tm(dt2).ok_or_else(timestamp_out_of_range)?;
    Ok(interval_datum(&age(dt1 < dt2, fields1, fields2)?))
}

/// `timestamptz_age`: [timestamp_age] of the local times of two instants
/// in the time zone of the session. A difference between the offsets of
/// the two local times has no effect.
pub(super) fn timestamptz_age(call: &Call<'_>) -> Result<Value> {
    let dt1 = call.int64(0);
    let dt2 = call.int64(1);

    if timestamp_not_finite(dt1) || timestamp_not_finite(dt2) {
        return Ok(interval_datum(&infinite_difference(dt1, dt2)?));
    }

    let zone = call.session().time_zone();
    let (tm1, fsec1, ..) =
        timestamp2tm_zone(dt1, zone.zone()).ok_or_else(timestamp_out_of_range)?;
    let (tm2, fsec2, ..) =
        timestamp2tm_zone(dt2, zone.zone()).ok_or_else(timestamp_out_of_range)?;
    Ok(interval_datum(&age(dt1 < dt2, (tm1, fsec1), (tm2, fsec2))?))
}

/// `timestamptz_pl_interval_internal`: adds an interval to an instant in
/// the time zone `attimezone`.
///
/// A month more is the same day of the next month, or the last day of
/// that month when it has fewer days. A day more is the same time of the
/// next day. The time of the interval is added last.
pub(super) fn timestamptz_pl_interval_internal(
    timestamp: i64,
    span: &Interval,
    attimezone: &Zone,
) -> Result<i64> {
    if let Some(result) = infinite_sum(timestamp, span)? {
        return Ok(result);
    }
    let mut timestamp = timestamp;

    if span.month != 0 {
        let (mut tm, fsec, ..) =
            timestamp2tm_zone(timestamp, attimezone).ok_or_else(timestamp_out_of_range)?;
        add_months(&mut tm, span.month)?;
        let tz = determine_time_zone_offset(&mut tm, attimezone);
        timestamp = tm2timestamp(&tm, fsec, Some(tz)).ok_or_else(timestamp_out_of_range)?;
    }

    if span.day != 0 {
        let (mut tm, fsec, ..) =
            timestamp2tm_zone(timestamp, attimezone).ok_or_else(timestamp_out_of_range)?;

        // `j2date` wants a Julian day that is not negative. It is right
        // for small negative days also, and -1 is the local date of the
        // first instants in some time zones.
        let julian = date2j(tm.tm_year, tm.tm_mon, tm.tm_mday)
            .checked_add(span.day)
            .filter(|julian| *julian >= -1)
            .ok_or_else(timestamp_out_of_range)?;
        (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(julian);

        let tz = determine_time_zone_offset(&mut tm, attimezone);
        timestamp = tm2timestamp(&tm, fsec, Some(tz)).ok_or_else(timestamp_out_of_range)?;
    }

    timestamp
        .checked_add(span.time)
        .filter(|timestamp| is_valid_timestamp(*timestamp))
        .ok_or_else(timestamp_out_of_range)
}

/// `timestamptz_mi_interval_internal`.
fn timestamptz_mi_interval_internal(
    timestamp: i64,
    span: &Interval,
    attimezone: &Zone,
) -> Result<i64> {
    timestamptz_pl_interval_internal(timestamp, &interval_um_internal(span)?, attimezone)
}

/// The code of `timestamp_pl_interval`: adds an interval to a timestamp,
/// by the rules of [timestamptz_pl_interval_internal] without a time zone.
pub(crate) fn timestamp_pl_interval_internal(timestamp: i64, span: &Interval) -> Result<i64> {
    if let Some(result) = infinite_sum(timestamp, span)? {
        return Ok(result);
    }
    let mut timestamp = timestamp;

    if span.month != 0 {
        let (mut tm, fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
        add_months(&mut tm, span.month)?;
        timestamp = tm2timestamp(&tm, fsec, None).ok_or_else(timestamp_out_of_range)?;
    }

    if span.day != 0 {
        let (mut tm, fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;

        // `j2date` wants a Julian day that is not negative.
        let julian = date2j(tm.tm_year, tm.tm_mon, tm.tm_mday)
            .checked_add(span.day)
            .filter(|julian| *julian >= 0)
            .ok_or_else(timestamp_out_of_range)?;
        (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(julian);

        timestamp = tm2timestamp(&tm, fsec, None).ok_or_else(timestamp_out_of_range)?;
    }

    timestamp
        .checked_add(span.time)
        .filter(|timestamp| is_valid_timestamp(*timestamp))
        .ok_or_else(timestamp_out_of_range)
}

/// `interval_um_internal`: the negation of an interval.
pub(crate) fn interval_um_internal(interval: &Interval) -> Result<Interval> {
    if interval.is_nobegin() {
        return Ok(Interval::NOEND);
    }
    if interval.is_noend() {
        return Ok(Interval::NOBEGIN);
    }
    let negate = || {
        Some(Interval {
            time: 0i64.checked_sub(interval.time)?,
            day: 0i32.checked_sub(interval.day)?,
            month: 0i32.checked_sub(interval.month)?,
        })
    };
    negate()
        .filter(|result| !result.not_finite())
        .ok_or_else(interval_out_of_range)
}

/// `finite_interval_pl`: the sum of two finite intervals.
fn finite_interval_pl(span1: &Interval, span2: &Interval) -> Result<Interval> {
    assert!(!span1.not_finite() && !span2.not_finite());
    let add = || {
        Some(Interval {
            month: span1.month.checked_add(span2.month)?,
            day: span1.day.checked_add(span2.day)?,
            time: span1.time.checked_add(span2.time)?,
        })
    };
    add()
        .filter(|result| !result.not_finite())
        .ok_or_else(interval_out_of_range)
}

/// The code of `interval_mul`.
fn interval_mul_internal(span: &Interval, factor: f64) -> Result<Interval> {
    let orig_month = span.month;
    let orig_day = span.day;

    // "0 * infinity" and "infinity * 0" are errors, because no interval is
    // like NaN.
    if factor.is_nan() {
        return Err(interval_out_of_range());
    }

    if span.not_finite() {
        if factor == 0.0 {
            return Err(interval_out_of_range());
        }
        return if factor < 0.0 {
            interval_um_internal(span)
        } else {
            Ok(*span)
        };
    }
    if factor.is_infinite() {
        let isign = interval_sign(span);
        if isign == 0 {
            return Err(interval_out_of_range());
        }
        return Ok(if factor * f64::from(isign) < 0.0 {
            Interval::NOBEGIN
        } else {
            Interval::NOEND
        });
    }

    let month = float8_to_int32(f64::from(span.month) * factor)?;
    let mut day = float8_to_int32(f64::from(span.day) * factor)?;

    // The whole months and days are right. A factor with a fraction leaves
    // a fraction of a month and of a day. A fraction goes down to the
    // smaller units, with 30 days in a month and 24 hours in a day. It
    // does not go up: the user can do that with `justify_hours` and
    // `justify_days`.
    //
    // `tsround` makes whole numbers where the float arithmetic is not
    // exact.
    //
    // The C compiler of PostgreSQL makes one fused operation (FMA) of a
    // product and the sum after it, on the processors that have one. The
    // fused operation does not round the product, so the last digits of a
    // large interval depend on it. `mul_add` is that operation here,
    // because PostgreSQL 18 on 64-bit ARM, which the tests compare with,
    // fuses these three products. PostgreSQL on x86-64 without FMA rounds
    // the products, and its last digits can differ.
    let month_remainder_days = tsround(
        f64::from(orig_month).mul_add(factor, -f64::from(month)) * f64::from(DAYS_PER_MONTH),
    );
    let mut sec_remainder = tsround(
        (f64::from(orig_day).mul_add(factor, -f64::from(day)) + month_remainder_days
            - f64::from(month_remainder_days as i32))
            * f64::from(SECS_PER_DAY),
    );

    // 24 hours from the rounding, or more from the fractions of the months
    // and the days.
    cascade_seconds(&mut day, &mut sec_remainder)?;

    day = day
        .checked_add(month_remainder_days as i32)
        .ok_or_else(interval_out_of_range)?;

    let time = float8_to_int64(
        (span.time as f64)
            .mul_add(factor, sec_remainder * USECS_PER_SEC as f64)
            .round_ties_even(),
    )?;

    let result = Interval { time, day, month };
    if result.not_finite() {
        return Err(interval_out_of_range());
    }
    Ok(result)
}

/// The code of `interval_div`.
fn interval_div_internal(span: &Interval, factor: f64) -> Result<Interval> {
    let orig_month = span.month;
    let orig_day = span.day;

    if factor == 0.0 {
        return Err(ereport(ERRCODE_DIVISION_BY_ZERO, "division by zero"));
    }

    // "infinity / infinity" is an error, because no interval is like NaN.
    // A finite interval divided by infinity is the plain division, which
    // makes each field zero.
    if factor.is_nan() {
        return Err(interval_out_of_range());
    }

    if span.not_finite() {
        if factor.is_infinite() {
            return Err(interval_out_of_range());
        }
        return if factor < 0.0 {
            interval_um_internal(span)
        } else {
            Ok(*span)
        };
    }

    let month = float8_to_int32(f64::from(span.month) / factor)?;
    let mut day = float8_to_int32(f64::from(span.day) / factor)?;

    // The fractions go down to the smaller units, as in `interval_mul`.
    let month_remainder_days =
        tsround((f64::from(orig_month) / factor - f64::from(month)) * f64::from(DAYS_PER_MONTH));
    let mut sec_remainder = tsround(
        (f64::from(orig_day) / factor - f64::from(day) + month_remainder_days
            - f64::from(month_remainder_days as i32))
            * f64::from(SECS_PER_DAY),
    );
    cascade_seconds(&mut day, &mut sec_remainder)?;

    day = day
        .checked_add(month_remainder_days as i32)
        .ok_or_else(interval_out_of_range)?;

    // The one product here is fused with the sum, as in `interval_mul`.
    let time = float8_to_int64(
        sec_remainder
            .mul_add(USECS_PER_SEC as f64, span.time as f64 / factor)
            .round_ties_even(),
    )?;

    let result = Interval { time, day, month };
    if result.not_finite() {
        return Err(interval_out_of_range());
    }
    Ok(result)
}

/// Moves the whole days of `sec_remainder` seconds to `day`.
fn cascade_seconds(day: &mut i32, sec_remainder: &mut f64) -> Result<()> {
    if sec_remainder.abs() >= f64::from(SECS_PER_DAY) {
        let days = (*sec_remainder / f64::from(SECS_PER_DAY)) as i32;
        *day = day.checked_add(days).ok_or_else(interval_out_of_range)?;
        *sec_remainder -= f64::from(days * SECS_PER_DAY);
    }
    Ok(())
}

/// `TSROUND`: rounds to 6 digits after the decimal point.
fn tsround(j: f64) -> f64 {
    const TS_PREC_INV: f64 = 1_000_000.0;
    (j * TS_PREC_INV).round_ties_even() / TS_PREC_INV
}

/// The cast to `int32` of a product, or the error for a product that is
/// not a number or does not fit (`FLOAT8_FITS_IN_INT32`).
fn float8_to_int32(num: f64) -> Result<i32> {
    if num.is_nan() || !(num >= f64::from(i32::MIN) && num < -f64::from(i32::MIN)) {
        return Err(interval_out_of_range());
    }
    Ok(num as i32)
}

/// The cast to `int64` of a rounded number, or the error for a number
/// that is not a number or does not fit (`FLOAT8_FITS_IN_INT64`).
fn float8_to_int64(num: f64) -> Result<i64> {
    if num.is_nan() || !(num >= i64::MIN as f64 && num < -(i64::MIN as f64)) {
        return Err(interval_out_of_range());
    }
    Ok(num as i64)
}

/// The code of `interval_pl`.
fn interval_pl_internal(span1: &Interval, span2: &Interval) -> Result<Interval> {
    // "infinity - infinity" is an error, because no interval is like NaN.
    if span1.is_nobegin() {
        if span2.is_noend() {
            return Err(interval_out_of_range());
        }
        Ok(Interval::NOBEGIN)
    } else if span1.is_noend() {
        if span2.is_nobegin() {
            return Err(interval_out_of_range());
        }
        Ok(Interval::NOEND)
    } else if span2.not_finite() {
        Ok(*span2)
    } else {
        finite_interval_pl(span1, span2)
    }
}

/// The code of `interval_mi`.
fn interval_mi_internal(span1: &Interval, span2: &Interval) -> Result<Interval> {
    if span1.is_nobegin() {
        if span2.is_nobegin() {
            return Err(interval_out_of_range());
        }
        Ok(Interval::NOBEGIN)
    } else if span1.is_noend() {
        if span2.is_noend() {
            return Err(interval_out_of_range());
        }
        Ok(Interval::NOEND)
    } else if span2.is_nobegin() {
        Ok(Interval::NOEND)
    } else if span2.is_noend() {
        Ok(Interval::NOBEGIN)
    } else {
        finite_interval_mi(span1, span2)
    }
}

/// `finite_interval_mi`: the difference of two finite intervals.
fn finite_interval_mi(span1: &Interval, span2: &Interval) -> Result<Interval> {
    assert!(!span1.not_finite() && !span2.not_finite());
    let subtract = || {
        Some(Interval {
            month: span1.month.checked_sub(span2.month)?,
            day: span1.day.checked_sub(span2.day)?,
            time: span1.time.checked_sub(span2.time)?,
        })
    };
    subtract()
        .filter(|result| !result.not_finite())
        .ok_or_else(interval_out_of_range)
}

/// The code of `interval_justify_hours`.
fn justify_hours(span: Interval) -> Result<Interval> {
    let mut result = span;
    if result.not_finite() {
        return Ok(result);
    }

    let wholeday = result.time / USECS_PER_DAY;
    result.time -= wholeday * USECS_PER_DAY;
    // The whole days of an `int64` of microseconds fit in an `int32`.
    result.day = result
        .day
        .checked_add(wholeday as i32)
        .ok_or_else(interval_out_of_range)?;

    if result.day > 0 && result.time < 0 {
        result.time += USECS_PER_DAY;
        result.day -= 1;
    } else if result.day < 0 && result.time > 0 {
        result.time -= USECS_PER_DAY;
        result.day += 1;
    }
    Ok(result)
}

/// The difference of two timestamps of which one or two are infinite.
/// "infinity - infinity" is an error, because no interval is like NaN.
fn infinite_difference(dt1: i64, dt2: i64) -> Result<Interval> {
    if dt1 == DT_NOBEGIN {
        if dt2 == DT_NOBEGIN {
            return Err(interval_out_of_range());
        }
        Ok(Interval::NOBEGIN)
    } else if dt1 == DT_NOEND {
        if dt2 == DT_NOEND {
            return Err(interval_out_of_range());
        }
        Ok(Interval::NOEND)
    } else if dt2 == DT_NOBEGIN {
        Ok(Interval::NOEND)
    } else {
        assert_eq!(dt2, DT_NOEND);
        Ok(Interval::NOBEGIN)
    }
}

/// The sum of a timestamp and an interval of which one or two are
/// infinite. None when the two are finite. "infinity - infinity" is an
/// error, because no timestamp is like NaN.
fn infinite_sum(timestamp: i64, span: &Interval) -> Result<Option<i64>> {
    if span.is_nobegin() {
        if timestamp == DT_NOEND {
            return Err(timestamp_out_of_range());
        }
        Ok(Some(DT_NOBEGIN))
    } else if span.is_noend() {
        if timestamp == DT_NOBEGIN {
            return Err(timestamp_out_of_range());
        }
        Ok(Some(DT_NOEND))
    } else if timestamp_not_finite(timestamp) {
        Ok(Some(timestamp))
    } else {
        Ok(None)
    }
}

/// Adds `months` months to the date of `tm`. A day that the new month
/// does not have becomes the last day of the month.
fn add_months(tm: &mut PgTm, months: i32) -> Result<()> {
    tm.tm_mon = tm
        .tm_mon
        .checked_add(months)
        .ok_or_else(timestamp_out_of_range)?;
    if tm.tm_mon > MONTHS_PER_YEAR {
        tm.tm_year += (tm.tm_mon - 1) / MONTHS_PER_YEAR;
        tm.tm_mon = ((tm.tm_mon - 1) % MONTHS_PER_YEAR) + 1;
    } else if tm.tm_mon < 1 {
        tm.tm_year += tm.tm_mon / MONTHS_PER_YEAR - 1;
        tm.tm_mon = tm.tm_mon % MONTHS_PER_YEAR + MONTHS_PER_YEAR;
    }

    let days = DAY_TAB[usize::from(isleap(tm.tm_year))][(tm.tm_mon - 1) as usize];
    if tm.tm_mday > days {
        tm.tm_mday = days;
    }
    Ok(())
}

/// The error of an `in_range` function for a negative offset.
fn check_in_range_offset(offset: &Interval) -> Result<()> {
    if interval_sign(offset) < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
            "invalid preceding or following size in window function",
        ));
    }
    Ok(())
}

/// `do_interval_accum`: adds an input to the state of an aggregate.
fn do_interval_accum(state: &mut IntervalAggState, newval: &Interval) -> Result<()> {
    if newval.is_nobegin() {
        state.n_inf_count += 1;
        return Ok(());
    }
    if newval.is_noend() {
        state.p_inf_count += 1;
        return Ok(());
    }
    state.sum_x = finite_interval_pl(&state.sum_x, newval)?;
    state.n += 1;
    Ok(())
}

/// `do_interval_discard`: removes an input from the state of an
/// aggregate.
fn do_interval_discard(state: &mut IntervalAggState, newval: &Interval) -> Result<()> {
    if newval.is_nobegin() {
        state.n_inf_count -= 1;
        return Ok(());
    }
    if newval.is_noend() {
        state.p_inf_count -= 1;
        return Ok(());
    }

    state.n -= 1;
    if state.n > 0 {
        state.sum_x = finite_interval_mi(&state.sum_x, newval)?;
    } else {
        // No value is left. The sum starts again.
        assert_eq!(state.n, 0);
        state.sum_x = Interval::default();
    }
    Ok(())
}

/// The common code of `timestamp_age` and `timestamptz_age`: the
/// difference of the fields of two finite timestamps. `negative` says
/// that the first timestamp is before the second one.
fn age(negative: bool, (tm1, fsec1): (PgTm, Fsec), (tm2, fsec2): (PgTm, Fsec)) -> Result<Interval> {
    // The difference of each field.
    let mut tm = PgItm {
        tm_usec: fsec1 - fsec2,
        tm_sec: tm1.tm_sec - tm2.tm_sec,
        tm_min: tm1.tm_min - tm2.tm_min,
        tm_hour: i64::from(tm1.tm_hour - tm2.tm_hour),
        tm_mday: tm1.tm_mday - tm2.tm_mday,
        tm_mon: tm1.tm_mon - tm2.tm_mon,
        tm_year: tm1.tm_year - tm2.tm_year,
    };
    let flip = |tm: &mut PgItm| {
        tm.tm_usec = -tm.tm_usec;
        tm.tm_sec = -tm.tm_sec;
        tm.tm_min = -tm.tm_min;
        tm.tm_hour = -tm.tm_hour;
        tm.tm_mday = -tm.tm_mday;
        tm.tm_mon = -tm.tm_mon;
        tm.tm_year = -tm.tm_year;
    };

    if negative {
        flip(&mut tm);
    }

    // A negative field borrows from the next larger field.
    while tm.tm_usec < 0 {
        tm.tm_usec += USECS_PER_SEC as i32;
        tm.tm_sec -= 1;
    }
    while tm.tm_sec < 0 {
        tm.tm_sec += SECS_PER_MINUTE;
        tm.tm_min -= 1;
    }
    while tm.tm_min < 0 {
        tm.tm_min += MINS_PER_HOUR;
        tm.tm_hour -= 1;
    }
    while tm.tm_hour < 0 {
        tm.tm_hour += i64::from(HOURS_PER_DAY);
        tm.tm_mday -= 1;
    }
    while tm.tm_mday < 0 {
        // The days of the month of the earlier timestamp.
        let earlier = if negative { &tm1 } else { &tm2 };
        tm.tm_mday += DAY_TAB[usize::from(isleap(earlier.tm_year))][(earlier.tm_mon - 1) as usize];
        tm.tm_mon -= 1;
    }
    while tm.tm_mon < 0 {
        tm.tm_mon += MONTHS_PER_YEAR;
        tm.tm_year -= 1;
    }

    if negative {
        flip(&mut tm);
    }

    itm2interval(&tm).ok_or_else(interval_out_of_range)
}
