//! The comparison and hash functions of `timestamp.c`.

use std::cmp::Ordering;

use turso_core::{Result, Value};

use super::{
    get_interval, interval_datum, timestamp2timestamptz_opt_overflow, Interval, DT_NOBEGIN,
    DT_NOEND,
};
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;

/// `timestamp_cmp_internal`: -1, 0 or 1.
pub(crate) fn timestamp_cmp_internal(dt1: i64, dt2: i64) -> i32 {
    dt1.cmp(&dt2) as i32
}

pub(super) fn timestamp_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) == call.int64(1)))
}

pub(super) fn timestamp_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) != call.int64(1)))
}

pub(super) fn timestamp_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) < call.int64(1)))
}

pub(super) fn timestamp_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) > call.int64(1)))
}

pub(super) fn timestamp_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) <= call.int64(1)))
}

pub(super) fn timestamp_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) >= call.int64(1)))
}

/// `timestamp_cmp`: the comparison function of the B-tree operator classes
/// of `timestamp` and `timestamptz`.
pub(super) fn timestamp_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(timestamp_cmp_internal(
        call.int64(0),
        call.int64(1),
    )))
}

pub(super) fn timestamp_hash(call: &Call<'_>) -> Result<Value> {
    Ok(hashint8(call.int64(0)))
}

pub(super) fn timestamp_hash_extended(call: &Call<'_>) -> Result<Value> {
    Ok(hashint8extended(call.int64(0), call.int64(1)))
}

pub(super) fn timestamptz_hash(call: &Call<'_>) -> Result<Value> {
    Ok(hashint8(call.int64(0)))
}

pub(super) fn timestamptz_hash_extended(call: &Call<'_>) -> Result<Value> {
    Ok(hashint8extended(call.int64(0), call.int64(1)))
}

pub(super) fn timestamp_eq_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 0, 1)? == 0))
}

pub(super) fn timestamp_ne_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 0, 1)? != 0))
}

pub(super) fn timestamp_lt_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 0, 1)? < 0))
}

pub(super) fn timestamp_gt_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 0, 1)? > 0))
}

pub(super) fn timestamp_le_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 0, 1)? <= 0))
}

pub(super) fn timestamp_ge_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 0, 1)? >= 0))
}

pub(super) fn timestamp_cmp_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(timestamp_cmp_timestamptz_of(call, 0, 1)?))
}

pub(super) fn timestamptz_eq_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 1, 0)? == 0))
}

pub(super) fn timestamptz_ne_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 1, 0)? != 0))
}

pub(super) fn timestamptz_lt_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 1, 0)? > 0))
}

pub(super) fn timestamptz_gt_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 1, 0)? < 0))
}

pub(super) fn timestamptz_le_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 1, 0)? >= 0))
}

pub(super) fn timestamptz_ge_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timestamp_cmp_timestamptz_of(call, 1, 0)? <= 0))
}

pub(super) fn timestamptz_cmp_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(-timestamp_cmp_timestamptz_of(call, 1, 0)?))
}

/// `interval_cmp_value`: the microseconds of an interval, when a day has
/// 24 hours and a month has 30 days. The comparisons of intervals compare
/// these numbers. 64 bits are not enough for them.
fn interval_cmp_value(interval: &Interval) -> i128 {
    let days = i64::from(interval.month) * 30 + i64::from(interval.day);
    i128::from(interval.time) + i128::from(days) * i128::from(USECS_PER_DAY)
}

/// `interval_cmp_internal`: -1, 0 or 1.
pub(super) fn interval_cmp_internal(interval1: &Interval, interval2: &Interval) -> i32 {
    interval_cmp_value(interval1).cmp(&interval_cmp_value(interval2)) as i32
}

/// `interval_sign`: -1, 0 or 1.
pub(super) fn interval_sign(interval: &Interval) -> i32 {
    interval_cmp_value(interval).cmp(&0) as i32
}

pub(super) fn interval_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(interval_order(call) == Ordering::Equal))
}

pub(super) fn interval_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(interval_order(call) != Ordering::Equal))
}

pub(super) fn interval_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(interval_order(call) == Ordering::Less))
}

pub(super) fn interval_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(interval_order(call) == Ordering::Greater))
}

pub(super) fn interval_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(interval_order(call) != Ordering::Greater))
}

pub(super) fn interval_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(interval_order(call) != Ordering::Less))
}

/// `interval_cmp`: the comparison function of the B-tree operator class of
/// `interval`.
pub(super) fn interval_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(interval_order(call) as i32))
}

/// `interval_hash`: intervals that are equal in [interval_cmp] have the
/// same hash, so the hash is of the number that [interval_cmp] compares.
pub(super) fn interval_hash(call: &Call<'_>) -> Result<Value> {
    let span = interval_cmp_value(&get_interval(call.datum(0)));
    // Only the low 64 bits, as before PostgreSQL had the 128 bits.
    Ok(hashint8(span as i64))
}

pub(super) fn interval_hash_extended(call: &Call<'_>) -> Result<Value> {
    let span = interval_cmp_value(&get_interval(call.datum(0)));
    Ok(hashint8extended(span as i64, call.int64(1)))
}

/// `overlaps_timestamp`: the operator `OVERLAPS` of SQL. The standard
/// wants a result that is not NULL for some arguments that are NULL.
pub(super) fn overlaps_timestamp(call: &Call<'_>) -> Result<Value> {
    let endpoint = |n: usize| (!call.is_null(n)).then(|| call.int64(n));

    // Each period becomes a start that is not NULL and an end that can be
    // NULL. With two endpoints, the start is the lesser one.
    let period = |start: Option<i64>, end: Option<i64>| match (start, end) {
        (None, None) => None,
        (None, Some(only)) | (Some(only), None) => Some((only, None)),
        (Some(start), Some(end)) if start > end => Some((end, Some(start))),
        (Some(start), Some(end)) => Some((start, Some(end))),
    };
    let Some((ts1, te1)) = period(endpoint(0), endpoint(1)) else {
        return Ok(Value::Null);
    };
    let Some((ts2, te2)) = period(endpoint(2), endpoint(3)) else {
        return Ok(Value::Null);
    };

    let result = match ts1.cmp(&ts2) {
        // This is ts1 < te2 OR te1 < te2. With NULLs, the second part is
        // not always the same as the first one.
        Ordering::Greater => match te2 {
            None => None,
            Some(te2) if ts1 < te2 => Some(true),
            // te1 is not before ts1, and ts1 is not before te2.
            Some(_) => te1.map(|_| false),
        },
        // This is ts2 < te1 OR te2 < te1.
        Ordering::Less => match te1 {
            None => None,
            Some(te1) if ts2 < te1 => Some(true),
            Some(_) => te2.map(|_| false),
        },
        // The standard says te1 <> te2 OR te1 = te2: true when no end is
        // NULL.
        Ordering::Equal => (te1.is_some() && te2.is_some()).then_some(true),
    };
    Ok(result.map_or(Value::Null, datum::bool))
}

pub(super) fn timestamp_smaller(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0).min(call.int64(1))))
}

pub(super) fn timestamp_larger(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0).max(call.int64(1))))
}

/// `interval_smaller`: the second argument when the two are equal in
/// [interval_cmp].
pub(super) fn interval_smaller(call: &Call<'_>) -> Result<Value> {
    let interval1 = get_interval(call.datum(0));
    let interval2 = get_interval(call.datum(1));
    Ok(interval_datum(
        if interval_cmp_internal(&interval1, &interval2) < 0 {
            &interval1
        } else {
            &interval2
        },
    ))
}

/// `interval_larger`: the second argument when the two are equal in
/// [interval_cmp].
pub(super) fn interval_larger(call: &Call<'_>) -> Result<Value> {
    let interval1 = get_interval(call.datum(0));
    let interval2 = get_interval(call.datum(1));
    Ok(interval_datum(
        if interval_cmp_internal(&interval1, &interval2) > 0 {
            &interval1
        } else {
            &interval2
        },
    ))
}

/// `timestamp_cmp_timestamptz_internal` on the argument `timestamp` of the
/// type `timestamp` and the argument `timestamptz` of the type
/// `timestamptz`: -1, 0 or 1.
fn timestamp_cmp_timestamptz_of(
    call: &Call<'_>,
    timestamp: usize,
    timestamptz: usize,
) -> Result<i32> {
    let zone = call.session().time_zone();
    timestamp_cmp_timestamptz_internal(call.int64(timestamp), call.int64(timestamptz), zone.zone())
}

/// `timestamp_cmp_timestamptz_internal`: compares the local time
/// `timestamp_val` in the zone of the session with the instant `dt2`.
fn timestamp_cmp_timestamptz_internal(
    timestamp_val: i64,
    dt2: i64,
    session_timezone: &turso_pg_tz::Zone,
) -> Result<i32> {
    let (dt1, overflow) = timestamp2timestamptz_opt_overflow(timestamp_val, session_timezone)?;
    Ok(match overflow.cmp(&0) {
        // dt1 is after each finite instant and before infinity.
        Ordering::Greater => {
            if dt2 == DT_NOEND {
                -1
            } else {
                1
            }
        }
        // dt1 is before each finite instant and after -infinity.
        Ordering::Less => {
            if dt2 == DT_NOBEGIN {
                1
            } else {
                -1
            }
        }
        Ordering::Equal => timestamp_cmp_internal(dt1, dt2),
    })
}

/// The order of the two arguments, which are intervals.
fn interval_order(call: &Call<'_>) -> Ordering {
    let interval1 = get_interval(call.datum(0));
    let interval2 = get_interval(call.datum(1));
    interval_cmp_value(&interval1).cmp(&interval_cmp_value(&interval2))
}

/// `hashint8` of `hashfunc.c`: the hash of an `int8`, which is also the
/// hash of the same number as an `int4` or an `int2`.
fn hashint8(val: i64) -> Value {
    datum::int32(hash_bytes_uint32(fold_int8(val)) as i32)
}

/// `hashint8extended` of `hashfunc.c`: [hashint8] with a seed and 64
/// bits.
fn hashint8extended(val: i64, seed: i64) -> Value {
    datum::int64(hash_bytes_uint32_extended(fold_int8(val), seed as u64) as i64)
}

/// The 32 bits that `hashint8` hashes: the low half, changed by the high
/// half or by its complement when the number is negative.
pub(crate) fn fold_int8(val: i64) -> u32 {
    let lohalf = val as u32;
    let hihalf = (val >> 32) as u32;
    lohalf ^ if val >= 0 { hihalf } else { !hihalf }
}

/// `hash_bytes_uint32` of `hashfn.c`.
fn hash_bytes_uint32(k: u32) -> u32 {
    let mut a = HASH_START;
    let mut b = HASH_START;
    let mut c = HASH_START;
    a = a.wrapping_add(k);
    hash_final(&mut a, &mut b, &mut c);
    c
}

/// `hash_bytes_uint32_extended` of `hashfn.c`.
fn hash_bytes_uint32_extended(k: u32, seed: u64) -> u64 {
    let mut a = HASH_START;
    let mut b = HASH_START;
    let mut c = HASH_START;
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        hash_mix(&mut a, &mut b, &mut c);
    }
    a = a.wrapping_add(k);
    hash_final(&mut a, &mut b, &mut c);
    (u64::from(b) << 32) | u64::from(c)
}

/// The first value of the three words of the hash of a key of 4 bytes.
const HASH_START: u32 = 0x9e37_79b9_u32.wrapping_add(4).wrapping_add(3_923_095);

/// The macro `mix` of `hashfn.c`.
fn hash_mix(a: &mut u32, b: &mut u32, c: &mut u32) {
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(4);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(6);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(8);
    *b = b.wrapping_add(*a);
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(16);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(19);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(4);
    *b = b.wrapping_add(*a);
}

/// The macro `final` of `hashfn.c`.
fn hash_final(a: &mut u32, b: &mut u32, c: &mut u32) {
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(14));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(11));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(25));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(16));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(4));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(14));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(24));
}
