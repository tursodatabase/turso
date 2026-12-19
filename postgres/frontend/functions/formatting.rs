//! Ports of `src/backend/utils/adt/formatting.c`: `to_char`, `to_date`,
//! `to_timestamp` and `to_number`.
//!
//! The ports follow the code of PostgreSQL 18.7, which the reference server
//! runs.
//!
//! - [parse] reads a format picture into nodes, with the tables of the
//!   keywords.
//! - [dch] writes the fields of a date, a time or an interval as a format
//!   says (`DCH_to_char`), and reads them from a text (`DCH_from_char`).
//! - [num] writes a number as a format says and reads a number from a
//!   text (`NUM_processor`).
//!
//! PostgreSQL keeps the nodes of the last formats in a cache (`DCHCache`,
//! `NUMCache`). There is no cache here: see [parse].
//!
//! Not here:
//! - `parse_datetime` and `datetime_format_has_tz`, which only the jsonpath
//!   method `.datetime()` calls. They are not pg_proc rows.

#[cfg(test)]
mod cases;
mod dch;
mod num;
mod parse;
#[cfg(test)]
mod tests;

use turso_core::{Result, Value};

use crate::functions::call::{Call, INVALID_OID};
use crate::functions::date::is_valid_date;
use crate::functions::datetime::{
    date2j, determine_time_zone_offset, is_valid_julian, timestamp_out_of_range, DAYS_PER_MONTH,
    MONTHS_PER_YEAR, POSTGRES_EPOCH_JDATE,
};
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, ERRCODE_INVALID_TEXT_REPRESENTATION,
};
use crate::functions::numeric::{
    get_numeric, int64_to_numeric, numeric_in_internal, numeric_int4_opt_error,
    numeric_mul_opt_error, numeric_out_internal, numeric_out_sci,
};
use crate::functions::timestamp::{
    adjust_timestamp_for_typmod, get_interval, interval2itm, timestamp2tm, timestamp2tm_zone,
    timestamp_not_finite, tm2timestamp,
};
use crate::functions::{ports, set_ports, Port, SetPort};

use dch::{datetime_to_char_body, do_to_timestamp, FmtTm, TmToChar};
use num::{int_to_roman, num_from_char, num_to_char, NUM_MAX_ITEM_SIZ};
use parse::{parse_num_format, NumDesc};

pub(super) const PORTS: &[Port] = ports![
    timestamp_to_char,
    timestamptz_to_char,
    interval_to_char,
    to_timestamp,
    to_date,
    numeric_to_number,
    numeric_to_char,
    int4_to_char,
    int8_to_char,
    float4_to_char,
    float8_to_char,
];

/// The pg_proc oids of the functions that the ports for numbers call.
const F_INT4MUL: u32 = 141;
const F_DTOI4: u32 = 317;
const F_INT8MUL: u32 = 465;
const F_DTOI8: u32 = 483;
const F_NUMERIC_ROUND: u32 = 1707;
const F_NUMERIC_POWER: u32 = 1738;

/// `FLT_DIG` and `DBL_DIG`: the count of decimal digits that a `float4` and
/// a `float8` keep.
const FLT_DIG: i32 = 6;
const DBL_DIG: i32 = 15;

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `timestamp_to_char`: the text of a `timestamp` in a format.
fn timestamp_to_char(call: &Call<'_>) -> Result<Value> {
    let dt = call.int64(0);
    let fmt = call.text(1);
    if fmt.is_empty() || timestamp_not_finite(dt) {
        return Ok(Value::Null);
    }

    let (tt, fsec) = timestamp2tm(dt).ok_or_else(timestamp_out_of_range)?;
    let tmtc = TmToChar {
        tm: fmt_tm_of(&tt),
        fsec,
        tzn: None,
    };
    let result = datetime_to_char_body(&tmtc, fmt, false, call.collation(), call.session())?;
    Ok(datum::text(result))
}

/// `timestamptz_to_char`: the text of a `timestamptz` in a format, in the
/// time zone of the session.
fn timestamptz_to_char(call: &Call<'_>) -> Result<Value> {
    let dt = call.int64(0);
    let fmt = call.text(1);
    if fmt.is_empty() || timestamp_not_finite(dt) {
        return Ok(Value::Null);
    }

    let zone = call.session().time_zone();
    let (tt, fsec, _, tzn) =
        timestamp2tm_zone(dt, zone.zone()).ok_or_else(timestamp_out_of_range)?;
    let tmtc = TmToChar {
        tm: fmt_tm_of(&tt),
        fsec,
        tzn: Some(tzn),
    };
    let result = datetime_to_char_body(&tmtc, fmt, false, call.collation(), call.session())?;
    Ok(datum::text(result))
}

/// `interval_to_char`: the text of an `interval` in a format.
fn interval_to_char(call: &Call<'_>) -> Result<Value> {
    let it = get_interval(call.datum(0));
    let fmt = call.text(1);
    if fmt.is_empty() || it.not_finite() {
        return Ok(Value::Null);
    }

    let itm = interval2itm(it);
    let tm = FmtTm {
        tm_sec: itm.tm_sec,
        tm_min: itm.tm_min,
        tm_hour: itm.tm_hour,
        tm_mday: itm.tm_mday,
        tm_mon: itm.tm_mon,
        tm_year: itm.tm_year,
        // An interval has no day of the week.
        tm_wday: 0,
        // The day of the year is about the length of the interval in days.
        // PostgreSQL does not check this sum, which wraps there.
        tm_yday: itm
            .tm_year
            .wrapping_mul(MONTHS_PER_YEAR)
            .wrapping_add(itm.tm_mon)
            .wrapping_mul(DAYS_PER_MONTH)
            .wrapping_add(itm.tm_mday),
        tm_gmtoff: 0,
    };
    let tmtc = TmToChar {
        tm,
        fsec: itm.tm_usec,
        tzn: None,
    };
    let result = datetime_to_char_body(&tmtc, fmt, true, call.collation(), call.session())?;
    Ok(datum::text(result))
}

/// `to_timestamp`: the `timestamptz` that a text has in a format.
fn to_timestamp(call: &Call<'_>) -> Result<Value> {
    let date_txt = call.text(0);
    let fmt = call.text(1);
    let mut parsed = do_to_timestamp(date_txt, fmt, call.collation(), false, call.session())?;

    // The time zone of the text, else the time zone of the session.
    let tz = match parsed.tz {
        Some(tz) => tz,
        None => determine_time_zone_offset(&mut parsed.tm, call.session().time_zone().zone()),
    };

    let mut result =
        tm2timestamp(&parsed.tm, parsed.fsec, Some(tz)).ok_or_else(timestamp_out_of_range)?;

    // The precision of the fraction of the second that FF gives.
    if parsed.fprec != 0 {
        adjust_timestamp_for_typmod(&mut result, parsed.fprec)?;
    }
    Ok(datum::int64(result))
}

/// `to_date`: the `date` that a text has in a format.
fn to_date(call: &Call<'_>) -> Result<Value> {
    let date_txt = call.text(0);
    let fmt = call.text(1);
    let parsed = do_to_timestamp(date_txt, fmt, call.collation(), false, call.session())?;
    let tm = &parsed.tm;
    let date_out_of_range = || {
        ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            format!("date out of range: \"{date_txt}\""),
        )
    };

    // date2j overflows for a date out of this range.
    if !is_valid_julian(tm.tm_year, tm.tm_mon, tm.tm_mday) {
        return Err(date_out_of_range());
    }
    let result = date2j(tm.tm_year, tm.tm_mon, tm.tm_mday) - POSTGRES_EPOCH_JDATE;
    if !is_valid_date(result) {
        return Err(date_out_of_range());
    }
    Ok(datum::int32(result))
}

/// `numeric_to_number`: the number that a text has in a format.
fn numeric_to_number(call: &Call<'_>) -> Result<Value> {
    let value = call.text(0);
    let fmt = call.text(1);
    if fmt.is_empty() || fmt.len() >= i32::MAX as usize / NUM_MAX_ITEM_SIZ {
        return Ok(Value::Null);
    }

    let (format, mut num) = parse_num_format(fmt)?;
    let numstr = num_from_char(&format, &mut num, value.as_bytes(), call.session())?;

    let scale = num.post;
    let precision = num.pre + num.multi + scale;
    let result = numeric_in_internal(&numstr, ((precision << 16) | scale) + VARHDRSZ)?;

    if num.is_multi() {
        let x = call.oid_function_call(
            F_NUMERIC_POWER,
            INVALID_OID,
            &[
                int64_to_numeric(10),
                int64_to_numeric(i64::from(-num.multi)),
            ],
        )?;
        return numeric_mul_opt_error(get_numeric(&result), get_numeric(&x));
    }
    Ok(result)
}

/// `VARHDRSZ`, which a type modifier of `numeric` adds to the precision and
/// the scale.
const VARHDRSZ: i32 = 4;

/// `numeric_to_char`: the text of a `numeric` in a format.
fn numeric_to_char(call: &Call<'_>) -> Result<Value> {
    let value = call.datum(0);
    let fmt = call.text(1);
    let Some((format, mut num)) = num_tochar_prepare(fmt)? else {
        return Ok(datum::text(String::new()));
    };
    let mut out_pre_spaces = 0;
    let mut sign = 0;

    let numstr = if num.is_roman() {
        // A number out of the range of int4 is too large for a Roman
        // numeral, and int_to_roman writes '#' for PG_INT32_MAX. NaN and
        // the infinities do the same.
        let intvalue = match numeric_int4_opt_error(get_numeric(value)) {
            Ok(intvalue) => intvalue,
            Err(_) => i32::MAX,
        };
        int_to_roman(intvalue)
    } else if num.is_eeee() {
        let orgnum = numeric_out_sci(get_numeric(value), num.post)?;
        // numeric_out_sci writes no sign for a positive number. A space
        // takes its place, so that positive and negative numbers align.
        if orgnum == "NaN" || orgnum == "Infinity" || orgnum == "-Infinity" {
            eeee_not_finite(&num)
        } else if !orgnum.starts_with('-') {
            format!(" {orgnum}").into_bytes()
        } else {
            orgnum.into_bytes()
        }
    } else {
        let mut val = value.clone();
        if num.is_multi() {
            let x = call.oid_function_call(
                F_NUMERIC_POWER,
                INVALID_OID,
                &[int64_to_numeric(10), int64_to_numeric(i64::from(num.multi))],
            )?;
            val = numeric_mul_opt_error(get_numeric(value), get_numeric(&x))?;
            num.pre += num.multi;
        }

        let x =
            call.oid_function_call(F_NUMERIC_ROUND, INVALID_OID, &[val, datum::int32(num.post)])?;
        let orgnum = numeric_out_internal(get_numeric(&x));
        let numstr = match orgnum.strip_prefix('-') {
            Some(numstr) => {
                sign = b'-';
                numstr
            }
            None => {
                sign = b'+';
                orgnum.as_str()
            }
        };
        let numstr_pre_len = numstr.find('.').unwrap_or(numstr.len()) as i32;
        pad_or_overflow(
            numstr.as_bytes().to_vec(),
            numstr_pre_len,
            &num,
            &mut out_pre_spaces,
        )
    };

    let result = num_to_char(
        &format,
        &mut num,
        numstr,
        out_pre_spaces,
        sign,
        call.session(),
    )?;
    Ok(datum::text(result))
}

/// `NUM_TOCHAR_prepare`: the nodes of the format, or None when the result
/// is the empty text.
fn num_tochar_prepare(fmt: &str) -> Result<Option<(Vec<parse::FormatNode<parse::Num>>, NumDesc)>> {
    if fmt.is_empty() || fmt.len() >= (i32::MAX as usize - 4) / NUM_MAX_ITEM_SIZ {
        return Ok(None);
    }
    parse_num_format(fmt).map(Some)
}

/// The number that EEEE writes for NaN and the infinities: '#' for each
/// digit, with 6 more characters for the sign, the decimal point, "e", the
/// sign of the exponent and two digits of the exponent.
fn eeee_not_finite(num: &NumDesc) -> Vec<u8> {
    let mut numstr = vec![b'#'; (num.pre + num.post + 6) as usize];
    numstr[0] = b' ';
    numstr[(num.pre + 1) as usize] = b'.';
    numstr
}

/// The end of the `to_char` ports: sets the count of spaces before a
/// number that is shorter than the format, or writes '#' for each digit
/// when the number is longer.
fn pad_or_overflow(
    numstr: Vec<u8>,
    numstr_pre_len: i32,
    num: &NumDesc,
    out_pre_spaces: &mut i32,
) -> Vec<u8> {
    if numstr_pre_len < num.pre {
        *out_pre_spaces = num.pre - numstr_pre_len;
        numstr
    } else if numstr_pre_len > num.pre {
        let mut numstr = vec![b'#'; (num.pre + num.post + 1) as usize];
        numstr[num.pre as usize] = b'.';
        numstr
    } else {
        numstr
    }
}

/// `int4_to_char`: the text of an `int4` in a format.
fn int4_to_char(call: &Call<'_>) -> Result<Value> {
    let value = call.int32(0);
    let fmt = call.text(1);
    let Some((format, mut num)) = num_tochar_prepare(fmt)? else {
        return Ok(datum::text(String::new()));
    };
    let mut out_pre_spaces = 0;
    let mut sign = 0;

    let numstr = if num.is_roman() {
        int_to_roman(value)
    } else if num.is_eeee() {
        // A float8 has all the digits of an int4.
        let mut orgnum = c_printf_e(num.post, f64::from(value)).into_bytes();
        if orgnum[0] == b'+' {
            orgnum[0] = b' ';
        }
        orgnum
    } else {
        let mut value = value;
        if num.is_multi() {
            let multi = 10f64.powf(f64::from(num.multi));
            let multi = call.oid_function_call(F_DTOI4, INVALID_OID, &[datum::float8(multi)])?;
            let product =
                call.oid_function_call(F_INT4MUL, INVALID_OID, &[datum::int32(value), multi])?;
            value = datum::get_int32(&product);
            num.pre += num.multi;
        }
        let orgnum = value.to_string();
        integer_numstr(&orgnum, &num, &mut sign, &mut out_pre_spaces)
    };

    let result = num_to_char(
        &format,
        &mut num,
        numstr,
        out_pre_spaces,
        sign,
        call.session(),
    )?;
    Ok(datum::text(result))
}

/// The number of `int4_to_char` and `int8_to_char`: the digits without the
/// sign, with zeros after the decimal point when the format has digits
/// there.
fn integer_numstr(orgnum: &str, num: &NumDesc, sign: &mut u8, out_pre_spaces: &mut i32) -> Vec<u8> {
    let orgnum = match orgnum.strip_prefix('-') {
        Some(orgnum) => {
            *sign = b'-';
            orgnum
        }
        None => {
            *sign = b'+';
            orgnum
        }
    };
    let numstr_pre_len = orgnum.len() as i32;
    let mut numstr = orgnum.as_bytes().to_vec();
    if num.post != 0 {
        numstr.push(b'.');
        numstr.extend(std::iter::repeat_n(b'0', num.post as usize));
    }
    pad_or_overflow(numstr, numstr_pre_len, num, out_pre_spaces)
}

/// `int8_to_char`: the text of an `int8` in a format.
fn int8_to_char(call: &Call<'_>) -> Result<Value> {
    let value = call.int64(0);
    let fmt = call.text(1);
    let Some((format, mut num)) = num_tochar_prepare(fmt)? else {
        return Ok(datum::text(String::new()));
    };
    let mut out_pre_spaces = 0;
    let mut sign = 0;

    let numstr = if num.is_roman() {
        // A number out of the range of int4 is too large for a Roman
        // numeral, and int_to_roman writes '#' for PG_INT32_MAX.
        let intvalue = match i32::try_from(value) {
            Ok(intvalue) => intvalue,
            Err(_) => i32::MAX,
        };
        int_to_roman(intvalue)
    } else if num.is_eeee() {
        // A float8 does not have all the digits of an int8, so the number
        // goes through numeric.
        let orgnum = numeric_out_sci(get_numeric(&int64_to_numeric(value)), num.post)?;
        if !orgnum.starts_with('-') {
            format!(" {orgnum}").into_bytes()
        } else {
            orgnum.into_bytes()
        }
    } else {
        let mut value = value;
        if num.is_multi() {
            let multi = 10f64.powf(f64::from(num.multi));
            let multi = call.oid_function_call(F_DTOI8, INVALID_OID, &[datum::float8(multi)])?;
            let product =
                call.oid_function_call(F_INT8MUL, INVALID_OID, &[datum::int64(value), multi])?;
            value = datum::get_int64(&product);
            num.pre += num.multi;
        }
        let orgnum = value.to_string();
        integer_numstr(&orgnum, &num, &mut sign, &mut out_pre_spaces)
    };

    let result = num_to_char(
        &format,
        &mut num,
        numstr,
        out_pre_spaces,
        sign,
        call.session(),
    )?;
    Ok(datum::text(result))
}

/// `float4_to_char`: the text of a `float4` in a format.
fn float4_to_char(call: &Call<'_>) -> Result<Value> {
    let value = call.float4(0);
    let fmt = call.text(1);
    let Some((format, mut num)) = num_tochar_prepare(fmt)? else {
        return Ok(datum::text(String::new()));
    };
    let mut out_pre_spaces = 0;
    let mut sign = 0;

    let numstr = if num.is_roman() {
        let value = value.round_ties_even();
        // FLOAT4_FITS_IN_INT32. A number out of the range of int4 is too
        // large for a Roman numeral, and int_to_roman writes '#' for
        // PG_INT32_MAX.
        let intvalue = if !value.is_nan() && value >= i32::MIN as f32 && value < -(i32::MIN as f32)
        {
            value as i32
        } else {
            i32::MAX
        };
        int_to_roman(intvalue)
    } else if num.is_eeee() {
        if value.is_nan() || value.is_infinite() {
            eeee_not_finite(&num)
        } else {
            let mut numstr = c_printf_e(num.post, f64::from(value)).into_bytes();
            if numstr[0] == b'+' {
                numstr[0] = b' ';
            }
            numstr
        }
    } else {
        let mut val = value;
        if num.is_multi() {
            // C keeps the power of 10 in a float.
            let multi = 10f64.powf(f64::from(num.multi)) as f32;
            val = value * multi;
            num.pre += num.multi;
        }
        float_numstr(
            f64::from(val),
            FLT_DIG,
            &mut num,
            &mut sign,
            &mut out_pre_spaces,
        )
    };

    let result = num_to_char(
        &format,
        &mut num,
        numstr,
        out_pre_spaces,
        sign,
        call.session(),
    )?;
    Ok(datum::text(result))
}

/// The number of `float4_to_char` and `float8_to_char`, with at most
/// `max_digits` digits.
fn float_numstr(
    val: f64,
    max_digits: i32,
    num: &mut NumDesc,
    sign: &mut u8,
    out_pre_spaces: &mut i32,
) -> Vec<u8> {
    let numstr_pre_len = c_printf_f(0, val.abs()).len() as i32;

    // The digits after the decimal point are cut to the digits that the
    // type keeps.
    if numstr_pre_len >= max_digits {
        num.post = 0;
    } else if numstr_pre_len + num.post > max_digits {
        num.post = max_digits - numstr_pre_len;
    }
    let orgnum = c_printf_f(num.post, val);

    let numstr = match orgnum.strip_prefix('-') {
        Some(numstr) => {
            *sign = b'-';
            numstr
        }
        None => {
            *sign = b'+';
            orgnum.as_str()
        }
    };
    let numstr_pre_len = numstr.find('.').unwrap_or(numstr.len()) as i32;
    pad_or_overflow(
        numstr.as_bytes().to_vec(),
        numstr_pre_len,
        num,
        out_pre_spaces,
    )
}

/// `float8_to_char`: the text of a `float8` in a format.
fn float8_to_char(call: &Call<'_>) -> Result<Value> {
    let value = call.float8(0);
    let fmt = call.text(1);
    let Some((format, mut num)) = num_tochar_prepare(fmt)? else {
        return Ok(datum::text(String::new()));
    };
    let mut out_pre_spaces = 0;
    let mut sign = 0;

    let numstr = if num.is_roman() {
        let value = value.round_ties_even();
        // FLOAT8_FITS_IN_INT32. A number out of the range of int4 is too
        // large for a Roman numeral, and int_to_roman writes '#' for
        // PG_INT32_MAX.
        let intvalue =
            if !value.is_nan() && value >= f64::from(i32::MIN) && value < -f64::from(i32::MIN) {
                value as i32
            } else {
                i32::MAX
            };
        int_to_roman(intvalue)
    } else if num.is_eeee() {
        if value.is_nan() || value.is_infinite() {
            eeee_not_finite(&num)
        } else {
            let mut numstr = c_printf_e(num.post, value).into_bytes();
            if numstr[0] == b'+' {
                numstr[0] = b' ';
            }
            numstr
        }
    } else {
        let mut val = value;
        if num.is_multi() {
            let multi = 10f64.powf(f64::from(num.multi));
            val = value * multi;
            num.pre += num.multi;
        }
        float_numstr(val, DBL_DIG, &mut num, &mut sign, &mut out_pre_spaces)
    };

    let result = num_to_char(
        &format,
        &mut num,
        numstr,
        out_pre_spaces,
        sign,
        call.session(),
    )?;
    Ok(datum::text(result))
}

/// The text of `printf("%+.*e", precision, value)` for a finite value:
/// the sign, the significand and an exponent of at least 2 digits.
fn c_printf_e(precision: i32, value: f64) -> String {
    assert!(
        value.is_finite(),
        "the callers write NaN and the infinities as '#'"
    );
    let precision = precision as usize;
    let text = format!("{value:+.precision$e}");
    let (significand, exponent) = text.split_once('e').expect("{:e} writes an exponent");
    let exponent: i32 = exponent.parse().expect("{:e} writes an integer exponent");
    let exponent_sign = if exponent < 0 { '-' } else { '+' };
    format!(
        "{significand}e{exponent_sign}{:02}",
        exponent.unsigned_abs()
    )
}

/// The text of `psprintf("%.*f", precision, value)`. The `snprintf` of
/// PostgreSQL (`src/port/snprintf.c`) writes NaN and the infinities as
/// "NaN", "Infinity" and "-Infinity", not as the C library does.
fn c_printf_f(precision: i32, value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value < 0.0 { "-Infinity" } else { "Infinity" }.to_string();
    }
    let precision = precision as usize;
    format!("{value:.precision$}")
}

/// `COPY_tm`, with the day of the week and the day of the year, which
/// `timestamp2tm` does not set.
fn fmt_tm_of(tt: &crate::functions::datetime::PgTm) -> FmtTm {
    let thisdate = date2j(tt.tm_year, tt.tm_mon, tt.tm_mday);
    FmtTm {
        tm_sec: tt.tm_sec,
        tm_min: tt.tm_min,
        tm_hour: i64::from(tt.tm_hour),
        tm_mday: tt.tm_mday,
        tm_mon: tt.tm_mon,
        tm_year: tt.tm_year,
        tm_wday: (thisdate + 1) % 7,
        tm_yday: thisdate - date2j(tt.tm_year, 1, 1) + 1,
        tm_gmtoff: tt.tm_gmtoff,
    }
}

/// `get_th`: the ordinal ending of the number `num` ("ST", "ND", "RD" or
/// "TH"), in uppercase when `upper` is true.
fn get_th(num: &str, upper: bool) -> Result<&'static str> {
    let bytes = num.as_bytes();
    let Some(&last) = bytes.last().filter(|last| last.is_ascii_digit()) else {
        return Err(ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("\"{num}\" is not a number"),
        ));
    };
    // All the numbers from 10 to 19 of each hundred end in "TH".
    let teen = bytes.len() > 1 && bytes[bytes.len() - 2] == b'1';
    Ok(match (if teen { b'0' } else { last }, upper) {
        (b'1', true) => "ST",
        (b'1', false) => "st",
        (b'2', true) => "ND",
        (b'2', false) => "nd",
        (b'3', true) => "RD",
        (b'3', false) => "rd",
        (_, true) => "TH",
        (_, false) => "th",
    })
}
