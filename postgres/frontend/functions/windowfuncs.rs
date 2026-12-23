//! Ports of `src/backend/utils/adt/windowfuncs.c`.
//!
//! A window function reads its rows and arguments from [Call::window_object], not from the
//! call's arguments.
//!
//! A function can run more than once for one row ([WindowObject]). So get all arguments before
//! you change the partition's local memory.

use turso_core::{Result, Value};

use crate::functions::error::{
    ereport, ERRCODE_INVALID_ARGUMENT_FOR_NTH_VALUE, ERRCODE_INVALID_ARGUMENT_FOR_NTILE,
};
use crate::functions::{datum, ports, Call, Port, WindowObject, WindowSeek};

pub(super) const PORTS: &[Port] = ports![
    window_row_number,
    window_rank,
    window_dense_rank,
    window_percent_rank,
    window_cume_dist,
    window_ntile,
    window_lag,
    window_lag_with_offset,
    window_lag_with_offset_and_default,
    window_lead,
    window_lead_with_offset,
    window_lead_with_offset_and_default,
    window_first_value,
    window_last_value,
    window_nth_value,
];

/// `first_value`, `last_value` and `nth_value` read the frame. All other window functions read
/// the whole partition.
///
/// FIXME(pg-window): PostgreSQL gives every function both, so it needs no list.
pub(crate) fn window_function_reads_frame(symbol: &str) -> bool {
    matches!(
        symbol,
        "window_first_value" | "window_last_value" | "window_nth_value"
    )
}

/// `rank_context`: what the rank functions remember.
#[derive(Default)]
struct RankContext {
    /// The rank so far. 0 before the first row.
    rank: i64,
}

/// `ntile_context`: what ntile remembers.
#[derive(Default)]
struct NtileContext {
    /// The bucket we are in. 0 before the first row.
    ntile: i32,
    /// How many rows of this bucket we have seen.
    rows_per_bucket: i64,
    /// How many rows go in this bucket.
    boundary: i64,
    /// The rows that are left over when they do not split evenly.
    remainder: i64,
}

/// `rank_up`: true when the current row does not tie with the row before it.
fn rank_up(winobj: WindowObject<'_>) -> bool {
    let mut up = false;
    let curpos = winobj.current_position();
    let mut context = winobj.partition_local_memory::<RankContext>();
    if context.rank == 0 {
        // The first row always has rank 1.
        assert_eq!(curpos, 0);
        context.rank = 1;
    } else {
        assert!(curpos > 0);
        // Does the current row tie with the row before it?
        if !winobj.rows_are_peers(curpos - 1, curpos) {
            up = true;
        }
    }
    up
}

/// `row_number()`: the row's number in its partition, from 1.
fn window_row_number(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let curpos = winobj.current_position();
    Ok(datum::int64(curpos + 1))
}

/// `rank()`: rows that tie get the same rank, and then it skips: 1, 1, 3.
fn window_rank(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let up = rank_up(winobj);
    let mut context = winobj.partition_local_memory::<RankContext>();
    if up {
        context.rank = winobj.current_position() + 1;
    }
    Ok(datum::int64(context.rank))
}

/// `dense_rank()`: rows that tie get the same rank, and it does not skip: 1, 1, 2.
fn window_dense_rank(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let up = rank_up(winobj);
    let mut context = winobj.partition_local_memory::<RankContext>();
    if up {
        context.rank += 1;
    }
    Ok(datum::int64(context.rank))
}

/// `percent_rank()`: (rank - 1) / (partition row count - 1).
fn window_percent_rank(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let totalrows = winobj.partition_row_count();
    assert!(totalrows > 0);
    let up = rank_up(winobj);
    let mut context = winobj.partition_local_memory::<RankContext>();
    if up {
        context.rank = winobj.current_position() + 1;
    }
    // One row gives 0. The SQL standard says so.
    if totalrows <= 1 {
        return Ok(datum::float8(0.0));
    }
    Ok(datum::float8(
        (context.rank - 1) as f64 / (totalrows - 1) as f64,
    ))
}

/// `cume_dist()`: which part of the rows come before the current row or tie with it, from 0 to 1.
fn window_cume_dist(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let totalrows = winobj.partition_row_count();
    assert!(totalrows > 0);
    let up = rank_up(winobj);
    let mut context = winobj.partition_local_memory::<RankContext>();
    if up || context.rank == 1 {
        // First row of a new group of ties. Count how many rows are in it.
        context.rank = winobj.current_position() + 1;
        let mut row = context.rank;
        while row < totalrows {
            if !winobj.rows_are_peers(row - 1, row) {
                break;
            }
            context.rank += 1;
            row += 1;
        }
    }
    Ok(datum::float8(context.rank as f64 / totalrows as f64))
}

/// `ntile(n)`: splits the rows into n buckets and gives the bucket number, from 1.
fn window_ntile(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let mut context = winobj.partition_local_memory::<NtileContext>();
    if context.ntile == 0 {
        // The first row.
        let total = winobj.partition_row_count();
        let nbuckets = winobj.func_arg_current(0)?;
        // The SQL standard says that ntile(NULL) is NULL.
        if matches!(nbuckets, Value::Null) {
            return Ok(Value::Null);
        }
        let nbuckets = datum::get_int32(nbuckets);
        // The SQL standard says that 0 or less is an error.
        if nbuckets <= 0 {
            return Err(ereport(
                ERRCODE_INVALID_ARGUMENT_FOR_NTILE,
                "argument of ntile must be greater than zero",
            ));
        }
        let nbuckets = i64::from(nbuckets);
        context.ntile = 1;
        context.rows_per_bucket = 0;
        context.boundary = total / nbuckets;
        if context.boundary <= 0 {
            context.boundary = 1;
        } else {
            // The rows do not split evenly, so the first buckets get one extra row.
            context.remainder = total % nbuckets;
            if context.remainder != 0 {
                context.boundary += 1;
            }
        }
    }
    context.rows_per_bucket += 1;
    if context.boundary < context.rows_per_bucket {
        // All extra rows are used, so the buckets are one row smaller from here on.
        if context.remainder != 0 && i64::from(context.ntile) == context.remainder {
            context.remainder = 0;
            context.boundary -= 1;
        }
        context.ntile += 1;
        context.rows_per_bucket = 1;
    }
    Ok(datum::int32(context.ntile))
}

/// `leadlag_common`: the code that lag and lead share. `forward` is true for lead.
fn leadlag_common(
    call: &Call<'_>,
    forward: bool,
    withoffset: bool,
    withdefault: bool,
) -> Result<Value> {
    let winobj = call.window_object();
    let offset = if withoffset {
        let offset = winobj.func_arg_current(1)?;
        if matches!(offset, Value::Null) {
            return Ok(Value::Null);
        }
        datum::get_int32(offset)
    } else {
        1
    };
    // Wraps for the smallest int4, as in C.
    let relpos = if forward {
        offset
    } else {
        offset.wrapping_neg()
    };
    let result = match winobj.func_arg_in_partition(0, relpos, WindowSeek::Current)? {
        Some(result) => result,
        // No such row. Use the default if there is one, else NULL.
        None if withdefault => winobj.func_arg_current(2)?,
        None => &Value::Null,
    };
    Ok(result.clone())
}

/// `lag(x)`: x from the row before.
fn window_lag(call: &Call<'_>) -> Result<Value> {
    leadlag_common(call, false, false, false)
}

/// `lag(x, n)`: x from n rows before.
fn window_lag_with_offset(call: &Call<'_>) -> Result<Value> {
    leadlag_common(call, false, true, false)
}

/// `lag(x, n, default)`: x from n rows before, or the default when there is no such row.
fn window_lag_with_offset_and_default(call: &Call<'_>) -> Result<Value> {
    leadlag_common(call, false, true, true)
}

/// `lead(x)`: x from the next row.
fn window_lead(call: &Call<'_>) -> Result<Value> {
    leadlag_common(call, true, false, false)
}

/// `lead(x, n)`: x from n rows after.
fn window_lead_with_offset(call: &Call<'_>) -> Result<Value> {
    leadlag_common(call, true, true, false)
}

/// `lead(x, n, default)`: x from n rows after, or the default when there is no such row.
fn window_lead_with_offset_and_default(call: &Call<'_>) -> Result<Value> {
    leadlag_common(call, true, true, true)
}

/// `first_value(x)`: x from the first row of the frame.
fn window_first_value(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let result = winobj.func_arg_in_frame(0, 0, WindowSeek::Head)?;
    Ok(result.cloned().unwrap_or(Value::Null))
}

/// `last_value(x)`: x from the last row of the frame.
fn window_last_value(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let result = winobj.func_arg_in_frame(0, 0, WindowSeek::Tail)?;
    Ok(result.cloned().unwrap_or(Value::Null))
}

/// `nth_value(x, n)`: x from row n of the frame, from 1.
fn window_nth_value(call: &Call<'_>) -> Result<Value> {
    let winobj = call.window_object();
    let nth = winobj.func_arg_current(1)?;
    if matches!(nth, Value::Null) {
        return Ok(Value::Null);
    }
    let nth = datum::get_int32(nth);
    if nth <= 0 {
        return Err(ereport(
            ERRCODE_INVALID_ARGUMENT_FOR_NTH_VALUE,
            "argument of nth_value must be greater than zero",
        ));
    }
    let result = winobj.func_arg_in_frame(0, nth - 1, WindowSeek::Head)?;
    Ok(result.cloned().unwrap_or(Value::Null))
}
