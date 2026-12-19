//! The functions of `bytea` of `varlena.c`.

use std::cmp::Ordering;

use turso_core::{Result, Value};

use super::{string_agg_append, StringAggState, MAX_ALLOC_SIZE};
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::encode::{hex_decode, hex_encode};
use crate::functions::error::{
    ereport, ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
    ERRCODE_PROGRAM_LIMIT_EXCEEDED, ERRCODE_SUBSTRING_ERROR,
};

/// `byteain(cstring)`. The text is `\x` and hex digits, or the escape form:
/// `\\` is a backslash, `\nnn` is the byte with the octal value `nnn`, and
/// each other byte is itself.
pub(super) fn byteain(call: &Call<'_>) -> Result<Value> {
    let input_text = call.cstring(0);
    if let Some(hex) = input_text.strip_prefix("\\x") {
        return Ok(datum::bytea(hex_decode(hex)?));
    }
    let mut tp = input_text.as_bytes();
    let mut result = Vec::with_capacity(tp.len());
    while let Some(&byte) = tp.first() {
        if byte != b'\\' {
            result.push(byte);
            tp = &tp[1..];
        } else if tp.len() >= 4
            && (b'0'..=b'3').contains(&tp[1])
            && (b'0'..=b'7').contains(&tp[2])
            && (b'0'..=b'7').contains(&tp[3])
        {
            result.push(((tp[1] - b'0') << 6) + ((tp[2] - b'0') << 3) + (tp[3] - b'0'));
            tp = &tp[4..];
        } else if tp.len() >= 2 && tp[1] == b'\\' {
            result.push(b'\\');
            tp = &tp[2..];
        } else {
            // A backslash followed by something else.
            return Err(ereport(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                "invalid input syntax for type bytea",
            ));
        }
    }
    Ok(datum::bytea(result))
}

/// `byteaout(bytea)`, in the form that the setting `bytea_output` names.
pub(super) fn byteaout(call: &Call<'_>) -> Result<Value> {
    let vlena = call.bytea(0);
    let bytea_output = call.session().setting("bytea_output");
    let mut result = String::new();
    match bytea_output.as_deref() {
        Some("hex") => {
            result.reserve(vlena.len() * 2 + 2);
            result.push_str("\\x");
            hex_encode(vlena, &mut result);
        }
        Some("escape") => {
            let len: usize = vlena
                .iter()
                .map(|&byte| match byte {
                    b'\\' => 2,
                    0..0x20 | 0x7f.. => 4,
                    _ => 1,
                })
                .sum();
            // The length in PostgreSQL has the zero byte that ends the
            // text.
            if len + 1 > MAX_ALLOC_SIZE {
                return Err(ereport(
                    ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                    "result of bytea output conversion is too large",
                ));
            }
            result.reserve(len);
            for &byte in vlena {
                match byte {
                    b'\\' => result.push_str("\\\\"),
                    0..0x20 | 0x7f.. => {
                        result.push('\\');
                        result.push(char::from(b'0' + (byte >> 6)));
                        result.push(char::from(b'0' + ((byte >> 3) & 7)));
                        result.push(char::from(b'0' + (byte & 7)));
                    }
                    _ => result.push(char::from(byte)),
                }
            }
        }
        other => panic!("unrecognized \"bytea_output\" setting: {other:?}"),
    }
    Ok(datum::cstring(result))
}

/// `bytearecv(internal)`.
pub(super) fn bytearecv(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.bytea(0).to_vec()))
}

/// `byteasend(bytea)`.
pub(super) fn byteasend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.bytea(0).to_vec()))
}

/// The transition function of `string_agg(bytea, bytea)`. The state is a
/// [StringAggState].
pub(super) fn bytea_string_agg_transfn(call: &Call<'_>) -> Result<Value> {
    if !call.is_null(1) {
        let delim = (!call.is_null(2)).then(|| call.bytea(2));
        string_agg_append(call, call.bytea(1), delim)?;
    }
    Ok(Value::Null)
}

/// The final function of `string_agg(bytea, bytea)`.
pub(super) fn bytea_string_agg_finalfn(call: &Call<'_>) -> Result<Value> {
    match call.internal::<StringAggState>() {
        Some(state) => Ok(datum::bytea(state.data[state.cursor..].to_vec())),
        None => Ok(Value::Null),
    }
}

/// `octet_length(bytea)`.
pub(super) fn byteaoctetlen(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.bytea(0).len() as i32))
}

/// `bytea || bytea`.
pub(super) fn byteacat(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea([call.bytea(0), call.bytea(1)].concat()))
}

/// `substr(bytea, int4, int4)`.
pub(super) fn bytea_substr(call: &Call<'_>) -> Result<Value> {
    let result = bytea_substring(call.bytea(0), call.int32(1), call.int32(2), false)?;
    Ok(datum::bytea(result.to_vec()))
}

/// `substr(bytea, int4)`.
pub(super) fn bytea_substr_no_len(call: &Call<'_>) -> Result<Value> {
    let result = bytea_substring(call.bytea(0), call.int32(1), -1, true)?;
    Ok(datum::bytea(result.to_vec()))
}

/// `overlay(bytea, bytea, int4, int4)`.
pub(super) fn byteaoverlay(call: &Call<'_>) -> Result<Value> {
    let result = bytea_overlay(call.bytea(0), call.bytea(1), call.int32(2), call.int32(3))?;
    Ok(datum::bytea(result))
}

/// `overlay(bytea, bytea, int4)`: the length is that of the second value.
pub(super) fn byteaoverlay_no_len(call: &Call<'_>) -> Result<Value> {
    let t2 = call.bytea(1);
    let result = bytea_overlay(call.bytea(0), t2, call.int32(2), t2.len() as i32)?;
    Ok(datum::bytea(result))
}

/// `bit_count(bytea)`.
pub(super) fn bytea_bit_count(call: &Call<'_>) -> Result<Value> {
    let count: i64 = call
        .bytea(0)
        .iter()
        .map(|byte| i64::from(byte.count_ones()))
        .sum();
    Ok(datum::int64(count))
}

/// `position(bytea, bytea)`: the place of the second value in the first,
/// from 1, or 0.
pub(super) fn byteapos(call: &Call<'_>) -> Result<Value> {
    let t1 = call.bytea(0);
    let t2 = call.bytea(1);
    if t2.is_empty() {
        return Ok(datum::int32(1));
    }
    let pos = t1
        .windows(t2.len())
        .position(|window| window == t2)
        .map_or(0, |p| p + 1);
    Ok(datum::int32(pos as i32))
}

/// `get_byte(bytea, int4)`.
#[allow(non_snake_case)]
pub(super) fn byteaGetByte(call: &Call<'_>) -> Result<Value> {
    let v = call.bytea(0);
    let n = call.int32(1);
    let byte = v[byte_index(v, n)?];
    Ok(datum::int32(i32::from(byte)))
}

/// `get_bit(bytea, int8)`. Bit 0 is the lowest bit of the first byte.
#[allow(non_snake_case)]
pub(super) fn byteaGetBit(call: &Call<'_>) -> Result<Value> {
    let v = call.bytea(0);
    let (byte_no, bit_no) = bit_index(v, call.int64(1))?;
    Ok(datum::int32(i32::from(v[byte_no] & (1 << bit_no) != 0)))
}

/// `set_byte(bytea, int4, int4)`. The new byte is the low 8 bits of the
/// third argument.
#[allow(non_snake_case)]
pub(super) fn byteaSetByte(call: &Call<'_>) -> Result<Value> {
    let mut res = call.bytea(0).to_vec();
    let n = byte_index(&res, call.int32(1))?;
    res[n] = call.int32(2) as u8;
    Ok(datum::bytea(res))
}

/// `set_bit(bytea, int8, int4)`.
#[allow(non_snake_case)]
pub(super) fn byteaSetBit(call: &Call<'_>) -> Result<Value> {
    let mut res = call.bytea(0).to_vec();
    let new_bit = call.int32(2);
    let (byte_no, bit_no) = bit_index(&res, call.int64(1))?;
    match new_bit {
        0 => res[byte_no] &= !(1 << bit_no),
        1 => res[byte_no] |= 1 << bit_no,
        _ => {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "new bit must be 0 or 1",
            ))
        }
    }
    Ok(datum::bytea(res))
}

/// `reverse(bytea)`.
pub(super) fn bytea_reverse(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.bytea(0).iter().rev().copied().collect()))
}

/// `bytea = bytea`.
pub(super) fn byteaeq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bytea(0) == call.bytea(1)))
}

/// `bytea <> bytea`.
pub(super) fn byteane(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bytea(0) != call.bytea(1)))
}

/// The comparisons of two `bytea` values: the order of the bytes, and a
/// value is less than a longer value that starts with it.
macro_rules! bytea_comparisons {
    ($($name:ident: $op:tt,)*) => {$(
        pub(super) fn $name(call: &Call<'_>) -> Result<Value> {
            let cmp = call.bytea(0).cmp(call.bytea(1));
            Ok(datum::bool(cmp $op Ordering::Equal))
        }
    )*};
}

bytea_comparisons! {
    bytealt: <,
    byteale: <=,
    byteagt: >,
    byteage: >=,
}

/// `byteacmp(bytea, bytea)`.
pub(super) fn byteacmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.bytea(0).cmp(call.bytea(1)) as i32))
}

/// `bytea_larger(bytea, bytea)`.
pub(super) fn bytea_larger(call: &Call<'_>) -> Result<Value> {
    let larger = if call.bytea(0) > call.bytea(1) { 0 } else { 1 };
    Ok(call.datum(larger).clone())
}

/// `bytea_smaller(bytea, bytea)`.
pub(super) fn bytea_smaller(call: &Call<'_>) -> Result<Value> {
    let smaller = if call.bytea(0) < call.bytea(1) { 0 } else { 1 };
    Ok(call.datum(smaller).clone())
}

/// The cast of a `bytea` to an `int2`: the bytes are the number in two's
/// complement, with the most significant byte first.
pub(super) fn bytea_int2(call: &Call<'_>) -> Result<Value> {
    let result = bytea_integer(call.bytea(0), 2, "smallint out of range")?;
    Ok(datum::int16(result as u16 as i16))
}

/// The cast of a `bytea` to an `int4`.
pub(super) fn bytea_int4(call: &Call<'_>) -> Result<Value> {
    let result = bytea_integer(call.bytea(0), 4, "integer out of range")?;
    Ok(datum::int32(result as u32 as i32))
}

/// The cast of a `bytea` to an `int8`.
pub(super) fn bytea_int8(call: &Call<'_>) -> Result<Value> {
    let result = bytea_integer(call.bytea(0), 8, "bigint out of range")?;
    Ok(datum::int64(result as i64))
}

/// The cast of an `int2` to a `bytea`: the two bytes of the number, with
/// the most significant byte first. PostgreSQL calls `int2send`.
pub(super) fn int2_bytea(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int16(0).to_be_bytes().to_vec()))
}

/// The cast of an `int4` to a `bytea`.
pub(super) fn int4_bytea(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int32(0).to_be_bytes().to_vec()))
}

/// The cast of an `int8` to a `bytea`.
pub(super) fn int8_bytea(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int64(0).to_be_bytes().to_vec()))
}

/// `bytea_substring`: the `l` bytes of `str` from the byte `s`, which
/// counts from 1. A start before the first byte uses a part of the length.
/// Without a length, the result goes to the end.
fn bytea_substring(str: &[u8], s: i32, l: i32, length_not_specified: bool) -> Result<&[u8]> {
    let s1 = s.max(1);
    // The number of bytes of the result. None: to the end of the value.
    let l1 = if length_not_specified {
        None
    } else if l < 0 {
        return Err(ereport(
            ERRCODE_SUBSTRING_ERROR,
            "negative substring length not allowed",
        ));
    } else {
        match s.checked_add(l) {
            None => None,
            Some(e) if e < 1 => return Ok(&[]),
            Some(e) => Some((e - s1) as usize),
        }
    };
    let from = ((s1 - 1) as usize).min(str.len());
    let rest = &str[from..];
    match l1 {
        Some(l1) if l1 < rest.len() => Ok(&rest[..l1]),
        _ => Ok(rest),
    }
}

/// `bytea_overlay`: `t1` with `t2` in the place of the `sl` bytes from the
/// byte `sp`.
fn bytea_overlay(t1: &[u8], t2: &[u8], sp: i32, sl: i32) -> Result<Vec<u8>> {
    if sp <= 0 {
        return Err(ereport(
            ERRCODE_SUBSTRING_ERROR,
            "negative substring length not allowed",
        ));
    }
    let Some(sp_pl_sl) = sp.checked_add(sl) else {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
        ));
    };
    let s1 = bytea_substring(t1, 1, sp - 1, false)?;
    let s2 = bytea_substring(t1, sp_pl_sl, -1, true)?;
    Ok([s1, t2, s2].concat())
}

/// The index `n` of a byte of `v`, or the error of an index that `v` does
/// not have.
fn byte_index(v: &[u8], n: i32) -> Result<usize> {
    let len = v.len() as i32;
    if n < 0 || n >= len {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            format!("index {n} out of valid range, 0..{}", len - 1),
        ));
    }
    Ok(n as usize)
}

/// The index of the byte and the number of the bit in it of bit `n` of `v`,
/// or the error of a bit that `v` does not have.
fn bit_index(v: &[u8], n: i64) -> Result<(usize, u32)> {
    let bits = v.len() as i64 * 8;
    if n < 0 || n >= bits {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            format!("index {n} out of valid range, 0..{}", bits - 1),
        ));
    }
    Ok(((n / 8) as usize, (n % 8) as u32))
}

/// The number whose bytes are `v`, with the most significant byte first,
/// for an integer type of `size` bytes. `out_of_range` is the message for a
/// value with more bytes.
fn bytea_integer(v: &[u8], size: usize, out_of_range: &'static str) -> Result<u64> {
    if v.len() > size {
        return Err(ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, out_of_range));
    }
    Ok(v.iter()
        .fold(0, |result, &byte| (result << 8) | u64::from(byte)))
}

#[cfg(test)]
mod tests {
    use crate::functions::varlena::testing::*;
    use crate::functions::varlena::tests::aggregate;
    use crate::functions::{oid_function_call, FixedSession, Site};

    #[test]
    #[rustfmt::skip]
    fn bytea_input_and_output() {
        ok("byteain", DEFAULT, &[t("")], bx(""));
        ok("byteain", DEFAULT, &[t("abc")], bx("616263"));
        ok("byteain", DEFAULT, &[t("\\x")], bx(""));
        ok("byteain", DEFAULT, &[t("\\x00ff")], bx("00ff"));
        ok("byteain", DEFAULT, &[t("\\xDEADbeef")], bx("deadbeef"));
        ok("byteain", DEFAULT, &[t("\\x de ad")], bx("dead"));
        err("byteain", DEFAULT, &[t("\\xabc")], "22023", "invalid hexadecimal data: odd number of digits");
        err("byteain", DEFAULT, &[t("\\xag")], "22023", "invalid hexadecimal digit: \"g\"");
        err("byteain", DEFAULT, &[t("\\xzz")], "22023", "invalid hexadecimal digit: \"z\"");
        err("byteain", DEFAULT, &[t("\\xé")], "22023", "invalid hexadecimal digit: \"é\"");
        ok("byteain", DEFAULT, &[t("\\\\")], bx("5c"));
        ok("byteain", DEFAULT, &[t("a\\\\b")], bx("615c62"));
        ok("byteain", DEFAULT, &[t("\\000")], bx("00"));
        ok("byteain", DEFAULT, &[t("\\001\\377")], bx("01ff"));
        ok("byteain", DEFAULT, &[t("\\101")], bx("41"));
        err("byteain", DEFAULT, &[t("\\400")], "22P02", "invalid input syntax for type bytea");
        err("byteain", DEFAULT, &[t("\\8")], "22P02", "invalid input syntax for type bytea");
        err("byteain", DEFAULT, &[t("\\")], "22P02", "invalid input syntax for type bytea");
        err("byteain", DEFAULT, &[t("\\12")], "22P02", "invalid input syntax for type bytea");
        ok("byteain", DEFAULT, &[t("\\1234")], bx("5334"));
        err("byteain", DEFAULT, &[t("a\\")], "22P02", "invalid input syntax for type bytea");
        ok("byteain", DEFAULT, &[t("hé")], bx("68c3a9"));
        err("byteain", DEFAULT, &[t("\\X41")], "22P02", "invalid input syntax for type bytea");
        err("byteain", DEFAULT, &[t("x\\x41")], "22P02", "invalid input syntax for type bytea");
        err("byteain", DEFAULT, &[t(" \\x41")], "22P02", "invalid input syntax for type bytea");
        ok("byteain", DEFAULT, &[t("\\x41 ")], bx("41"));
        err("byteain", DEFAULT, &[t("\\x4 1")], "22023", "invalid hexadecimal digit: \" \"");
        ok("byteaout", DEFAULT, &[bx("")], t("\\x"));
        ok("byteaout", DEFAULT, &[bx("616263")], t("\\x616263"));
        ok("byteaout", DEFAULT, &[bx("0001027f80ff")], t("\\x0001027f80ff"));
        ok("byteaout", DEFAULT, &[bx("5c")], t("\\x5c"));
        ok("byteaout", DEFAULT, &[bx("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")], t("\\x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"));
        ok("byteasend", DEFAULT, &[bx("0001027f80ff")], bx("0001027f80ff"));
    }

    /// `set bytea_output = escape; select byteaout(..)`.
    #[test]
    fn bytea_output_in_the_escape_form() {
        let session = FixedSession::default().set("bytea_output", "escape");
        let out = |value| {
            let row = crate::functions::tests::row_of("byteaout");
            oid_function_call(row.oid, &Site::DIRECT, &session, &[value]).unwrap()
        };
        assert_eq!(
            out(bx("000102415c7e7f80ff20")),
            t("\\000\\001\\002A\\\\~\\177\\200\\377 ")
        );
        assert_eq!(out(bx("")), t(""));
    }

    #[test]
    #[rustfmt::skip]
    fn bytea_comparisons() {
        ok("byteaeq", DEFAULT, &[bx(""), bx("")], bo(true));
        ok("byteaeq", DEFAULT, &[bx("61"), bx("61")], bo(true));
        ok("byteaeq", DEFAULT, &[bx("61"), bx("62")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("62"), bx("61")], bo(false));
        ok("byteaeq", DEFAULT, &[bx(""), bx("61")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("61"), bx("")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("6162"), bx("616263")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("616263"), bx("6162")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("00"), bx("")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("ff"), bx("00")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("7f"), bx("80")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("01"), bx("05")], bo(false));
        ok("byteaeq", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bo(false));
        ok("byteane", DEFAULT, &[bx(""), bx("")], bo(false));
        ok("byteane", DEFAULT, &[bx("61"), bx("61")], bo(false));
        ok("byteane", DEFAULT, &[bx("61"), bx("62")], bo(true));
        ok("byteane", DEFAULT, &[bx("62"), bx("61")], bo(true));
        ok("byteane", DEFAULT, &[bx(""), bx("61")], bo(true));
        ok("byteane", DEFAULT, &[bx("61"), bx("")], bo(true));
        ok("byteane", DEFAULT, &[bx("6162"), bx("616263")], bo(true));
        ok("byteane", DEFAULT, &[bx("616263"), bx("6162")], bo(true));
        ok("byteane", DEFAULT, &[bx("00"), bx("")], bo(true));
        ok("byteane", DEFAULT, &[bx("ff"), bx("00")], bo(true));
        ok("byteane", DEFAULT, &[bx("7f"), bx("80")], bo(true));
        ok("byteane", DEFAULT, &[bx("01"), bx("05")], bo(true));
        ok("byteane", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bo(true));
        ok("bytealt", DEFAULT, &[bx(""), bx("")], bo(false));
        ok("bytealt", DEFAULT, &[bx("61"), bx("61")], bo(false));
        ok("bytealt", DEFAULT, &[bx("61"), bx("62")], bo(true));
        ok("bytealt", DEFAULT, &[bx("62"), bx("61")], bo(false));
        ok("bytealt", DEFAULT, &[bx(""), bx("61")], bo(true));
        ok("bytealt", DEFAULT, &[bx("61"), bx("")], bo(false));
        ok("bytealt", DEFAULT, &[bx("6162"), bx("616263")], bo(true));
        ok("bytealt", DEFAULT, &[bx("616263"), bx("6162")], bo(false));
        ok("bytealt", DEFAULT, &[bx("00"), bx("")], bo(false));
        ok("bytealt", DEFAULT, &[bx("ff"), bx("00")], bo(false));
        ok("bytealt", DEFAULT, &[bx("7f"), bx("80")], bo(true));
        ok("bytealt", DEFAULT, &[bx("01"), bx("05")], bo(true));
        ok("bytealt", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bo(true));
        ok("byteale", DEFAULT, &[bx(""), bx("")], bo(true));
        ok("byteale", DEFAULT, &[bx("61"), bx("61")], bo(true));
        ok("byteale", DEFAULT, &[bx("61"), bx("62")], bo(true));
        ok("byteale", DEFAULT, &[bx("62"), bx("61")], bo(false));
        ok("byteale", DEFAULT, &[bx(""), bx("61")], bo(true));
        ok("byteale", DEFAULT, &[bx("61"), bx("")], bo(false));
        ok("byteale", DEFAULT, &[bx("6162"), bx("616263")], bo(true));
        ok("byteale", DEFAULT, &[bx("616263"), bx("6162")], bo(false));
        ok("byteale", DEFAULT, &[bx("00"), bx("")], bo(false));
        ok("byteale", DEFAULT, &[bx("ff"), bx("00")], bo(false));
        ok("byteale", DEFAULT, &[bx("7f"), bx("80")], bo(true));
        ok("byteale", DEFAULT, &[bx("01"), bx("05")], bo(true));
        ok("byteale", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bo(true));
        ok("byteagt", DEFAULT, &[bx(""), bx("")], bo(false));
        ok("byteagt", DEFAULT, &[bx("61"), bx("61")], bo(false));
        ok("byteagt", DEFAULT, &[bx("61"), bx("62")], bo(false));
        ok("byteagt", DEFAULT, &[bx("62"), bx("61")], bo(true));
        ok("byteagt", DEFAULT, &[bx(""), bx("61")], bo(false));
        ok("byteagt", DEFAULT, &[bx("61"), bx("")], bo(true));
        ok("byteagt", DEFAULT, &[bx("6162"), bx("616263")], bo(false));
        ok("byteagt", DEFAULT, &[bx("616263"), bx("6162")], bo(true));
        ok("byteagt", DEFAULT, &[bx("00"), bx("")], bo(true));
        ok("byteagt", DEFAULT, &[bx("ff"), bx("00")], bo(true));
        ok("byteagt", DEFAULT, &[bx("7f"), bx("80")], bo(false));
        ok("byteagt", DEFAULT, &[bx("01"), bx("05")], bo(false));
        ok("byteagt", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bo(false));
        ok("byteage", DEFAULT, &[bx(""), bx("")], bo(true));
        ok("byteage", DEFAULT, &[bx("61"), bx("61")], bo(true));
        ok("byteage", DEFAULT, &[bx("61"), bx("62")], bo(false));
        ok("byteage", DEFAULT, &[bx("62"), bx("61")], bo(true));
        ok("byteage", DEFAULT, &[bx(""), bx("61")], bo(false));
        ok("byteage", DEFAULT, &[bx("61"), bx("")], bo(true));
        ok("byteage", DEFAULT, &[bx("6162"), bx("616263")], bo(false));
        ok("byteage", DEFAULT, &[bx("616263"), bx("6162")], bo(true));
        ok("byteage", DEFAULT, &[bx("00"), bx("")], bo(true));
        ok("byteage", DEFAULT, &[bx("ff"), bx("00")], bo(true));
        ok("byteage", DEFAULT, &[bx("7f"), bx("80")], bo(false));
        ok("byteage", DEFAULT, &[bx("01"), bx("05")], bo(false));
        ok("byteage", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bo(false));
        sign("byteacmp", DEFAULT, &[bx(""), bx("")], 0);
        sign("byteacmp", DEFAULT, &[bx("61"), bx("61")], 0);
        sign("byteacmp", DEFAULT, &[bx("61"), bx("62")], -1);
        sign("byteacmp", DEFAULT, &[bx("62"), bx("61")], 1);
        sign("byteacmp", DEFAULT, &[bx(""), bx("61")], -1);
        sign("byteacmp", DEFAULT, &[bx("61"), bx("")], 1);
        sign("byteacmp", DEFAULT, &[bx("6162"), bx("616263")], -1);
        sign("byteacmp", DEFAULT, &[bx("616263"), bx("6162")], 1);
        sign("byteacmp", DEFAULT, &[bx("00"), bx("")], 1);
        sign("byteacmp", DEFAULT, &[bx("ff"), bx("00")], 255);
        sign("byteacmp", DEFAULT, &[bx("7f"), bx("80")], -1);
        sign("byteacmp", DEFAULT, &[bx("01"), bx("05")], -4);
        sign("byteacmp", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], -1);
        ok("bytea_larger", DEFAULT, &[bx(""), bx("")], bx(""));
        ok("bytea_larger", DEFAULT, &[bx("61"), bx("61")], bx("61"));
        ok("bytea_larger", DEFAULT, &[bx("61"), bx("62")], bx("62"));
        ok("bytea_larger", DEFAULT, &[bx("62"), bx("61")], bx("62"));
        ok("bytea_larger", DEFAULT, &[bx(""), bx("61")], bx("61"));
        ok("bytea_larger", DEFAULT, &[bx("61"), bx("")], bx("61"));
        ok("bytea_larger", DEFAULT, &[bx("6162"), bx("616263")], bx("616263"));
        ok("bytea_larger", DEFAULT, &[bx("616263"), bx("6162")], bx("616263"));
        ok("bytea_larger", DEFAULT, &[bx("00"), bx("")], bx("00"));
        ok("bytea_larger", DEFAULT, &[bx("ff"), bx("00")], bx("ff"));
        ok("bytea_larger", DEFAULT, &[bx("7f"), bx("80")], bx("80"));
        ok("bytea_larger", DEFAULT, &[bx("01"), bx("05")], bx("05"));
        ok("bytea_larger", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bx("6161616161616161616109"));
        ok("bytea_smaller", DEFAULT, &[bx(""), bx("")], bx(""));
        ok("bytea_smaller", DEFAULT, &[bx("61"), bx("61")], bx("61"));
        ok("bytea_smaller", DEFAULT, &[bx("61"), bx("62")], bx("61"));
        ok("bytea_smaller", DEFAULT, &[bx("62"), bx("61")], bx("61"));
        ok("bytea_smaller", DEFAULT, &[bx(""), bx("61")], bx(""));
        ok("bytea_smaller", DEFAULT, &[bx("61"), bx("")], bx(""));
        ok("bytea_smaller", DEFAULT, &[bx("6162"), bx("616263")], bx("6162"));
        ok("bytea_smaller", DEFAULT, &[bx("616263"), bx("6162")], bx("6162"));
        ok("bytea_smaller", DEFAULT, &[bx("00"), bx("")], bx(""));
        ok("bytea_smaller", DEFAULT, &[bx("ff"), bx("00")], bx("00"));
        ok("bytea_smaller", DEFAULT, &[bx("7f"), bx("80")], bx("7f"));
        ok("bytea_smaller", DEFAULT, &[bx("01"), bx("05")], bx("01"));
        ok("bytea_smaller", DEFAULT, &[bx("6161616161616161616101"), bx("6161616161616161616109")], bx("6161616161616161616101"));
    }

    #[test]
    #[rustfmt::skip]
    fn bytea_operations() {
        ok("byteaoctetlen", DEFAULT, &[bx("")], i(0));
        ok("byteaoctetlen", DEFAULT, &[bx("616263")], i(3));
        ok("byteaoctetlen", DEFAULT, &[bx("0001027f80ff")], i(6));
        ok("byteacat", DEFAULT, &[bx(""), bx("")], bx(""));
        ok("byteacat", DEFAULT, &[bx("6162"), bx("")], bx("6162"));
        ok("byteacat", DEFAULT, &[bx(""), bx("6364")], bx("6364"));
        ok("byteacat", DEFAULT, &[bx("0001027f80ff"), bx("0001027f80ff")], bx("0001027f80ff0001027f80ff"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(1), i(3)], bx("616263"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(2), i(2)], bx("6263"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(0), i(2)], bx("61"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(0), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(0), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(-1), i(3)], bx("61"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(-5), i(3)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(-5), i(7)], bx("61"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(3), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(3), i(100)], bx("63646566"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(6), i(1)], bx("66"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(7), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(100), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(1), i(2147483647)], bx("616263646566"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(2), i(2147483647)], bx("6263646566"));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(2147483647), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(2147483647), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(-2147483648), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(-2147483648), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(-1), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(2147483647), i(0)], bx(""));
        err("bytea_substr", DEFAULT, &[bx("616263646566"), i(3), i(-1)], "22011", "negative substring length not allowed");
        err("bytea_substr", DEFAULT, &[bx("616263646566"), i(1), i(-2147483648)], "22011", "negative substring length not allowed");
        err("bytea_substr", DEFAULT, &[bx("616263646566"), i(-2147483648), i(-1)], "22011", "negative substring length not allowed");
        ok("bytea_substr", DEFAULT, &[bx("616263646566"), i(-1), i(2)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(1), i(3)], bx("000102"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(2), i(2)], bx("0102"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(0), i(2)], bx("00"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(0), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(0), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-1), i(3)], bx("00"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-5), i(3)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-5), i(7)], bx("00"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(3), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(3), i(100)], bx("027f80ff"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(6), i(1)], bx("ff"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(7), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(100), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(1), i(2147483647)], bx("0001027f80ff"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(2), i(2147483647)], bx("01027f80ff"));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(2147483647), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(2147483647), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-2147483648), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-2147483648), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-1), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(2147483647), i(0)], bx(""));
        err("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(3), i(-1)], "22011", "negative substring length not allowed");
        err("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(1), i(-2147483648)], "22011", "negative substring length not allowed");
        err("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-2147483648), i(-1)], "22011", "negative substring length not allowed");
        ok("bytea_substr", DEFAULT, &[bx("0001027f80ff"), i(-1), i(2)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(1), i(3)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(2), i(2)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(0), i(2)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(0), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(0), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(-1), i(3)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(-5), i(3)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(-5), i(7)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(3), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(3), i(100)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(6), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(7), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(100), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(1), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(2), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(2147483647), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(2147483647), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(-2147483648), i(2147483647)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(-2147483648), i(0)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(-1), i(1)], bx(""));
        ok("bytea_substr", DEFAULT, &[bx(""), i(2147483647), i(0)], bx(""));
        err("bytea_substr", DEFAULT, &[bx(""), i(3), i(-1)], "22011", "negative substring length not allowed");
        err("bytea_substr", DEFAULT, &[bx(""), i(1), i(-2147483648)], "22011", "negative substring length not allowed");
        err("bytea_substr", DEFAULT, &[bx(""), i(-2147483648), i(-1)], "22011", "negative substring length not allowed");
        ok("bytea_substr", DEFAULT, &[bx(""), i(-1), i(2)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(1)], bx("616263646566"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(2)], bx("6263646566"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(0)], bx("616263646566"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(-1)], bx("616263646566"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(-100)], bx("616263646566"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(6)], bx("66"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(7)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(100)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(2147483647)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx("616263646566"), i(-2147483648)], bx("616263646566"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(1)], bx("0001027f80ff"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(2)], bx("01027f80ff"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(0)], bx("0001027f80ff"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(-1)], bx("0001027f80ff"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(-100)], bx("0001027f80ff"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(6)], bx("ff"));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(7)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(100)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(2147483647)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx("0001027f80ff"), i(-2147483648)], bx("0001027f80ff"));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(1)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(2)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(0)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(-1)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(-100)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(6)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(7)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(100)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(2147483647)], bx(""));
        ok("bytea_substr_no_len", DEFAULT, &[bx(""), i(-2147483648)], bx(""));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(1), i(0)], bx("5859616263646566"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(1), i(2)], bx("585963646566"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(2), i(1)], bx("61585963646566"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(3), i(100)], bx("61625859"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(6), i(1)], bx("61626364655859"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(7), i(0)], bx("6162636465665859"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(100), i(1)], bx("6162636465665859"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(1), i(-1)], bx("5859616263646566"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(3), i(-2)], bx("61625859616263646566"));
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(3), i(-100)], bx("61625859616263646566"));
        err("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(0), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(2147483647), i(1)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(2147483647), i(0)], bx("6162636465665859"));
        err("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(1), i(2147483647)], "22003", "integer out of range");
        err("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(2), i(2147483647)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx("616263646566"), bx("5859"), i(1), i(-2147483648)], bx("5859616263646566"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(1), i(0)], bx("000001027f80ff"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(1), i(2)], bx("00027f80ff"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(2), i(1)], bx("0000027f80ff"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(3), i(100)], bx("000100"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(6), i(1)], bx("0001027f8000"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(7), i(0)], bx("0001027f80ff00"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(100), i(1)], bx("0001027f80ff00"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(1), i(-1)], bx("000001027f80ff"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(3), i(-2)], bx("0001000001027f80ff"));
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(3), i(-100)], bx("0001000001027f80ff"));
        err("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(0), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(2147483647), i(1)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(2147483647), i(0)], bx("0001027f80ff00"));
        err("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(1), i(2147483647)], "22003", "integer out of range");
        err("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(2), i(2147483647)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx("0001027f80ff"), bx("00"), i(1), i(-2147483648)], bx("000001027f80ff"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(1), i(0)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(1), i(2)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(2), i(1)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(3), i(100)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(6), i(1)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(7), i(0)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(100), i(1)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(1), i(-1)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(3), i(-2)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(3), i(-100)], bx("78"));
        err("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(0), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(2147483647), i(1)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(2147483647), i(0)], bx("78"));
        err("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(1), i(2147483647)], "22003", "integer out of range");
        err("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(2), i(2147483647)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx(""), bx("78"), i(1), i(-2147483648)], bx("78"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(1), i(0)], bx("616263"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(1), i(2)], bx("63"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(2), i(1)], bx("6163"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(3), i(100)], bx("6162"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(6), i(1)], bx("616263"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(7), i(0)], bx("616263"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(100), i(1)], bx("616263"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(1), i(-1)], bx("616263"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(3), i(-2)], bx("6162616263"));
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(3), i(-100)], bx("6162616263"));
        err("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(0), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(2147483647), i(1)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(2147483647), i(0)], bx("616263"));
        err("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(1), i(2147483647)], "22003", "integer out of range");
        err("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(2), i(2147483647)], "22003", "integer out of range");
        ok("byteaoverlay", DEFAULT, &[bx("616263"), bx(""), i(1), i(-2147483648)], bx("616263"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(1)], bx("585963646566"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(2)], bx("615859646566"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(3)], bx("616258596566"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(4)], bx("616263585966"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(100)], bx("6162636465665859"));
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(0)], "22011", "negative substring length not allowed");
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(-1)], "22011", "negative substring length not allowed");
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(2147483647)], "22003", "integer out of range");
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263646566"), bx("5859"), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(1)], bx("78"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(2)], bx("78"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(3)], bx("78"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(4)], bx("78"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(100)], bx("78"));
        err("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(0)], "22011", "negative substring length not allowed");
        err("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(-1)], "22011", "negative substring length not allowed");
        err("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(2147483647)], "22003", "integer out of range");
        err("byteaoverlay_no_len", DEFAULT, &[bx(""), bx("78"), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(1)], bx("616263"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(2)], bx("616263"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(3)], bx("616263"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(4)], bx("616263"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(100)], bx("616263"));
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(0)], "22011", "negative substring length not allowed");
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(-1)], "22011", "negative substring length not allowed");
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(2147483647)], bx("616263"));
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx(""), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(1)], bx("7778797a"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(2)], bx("617778797a"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(3)], bx("61627778797a"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(4)], bx("6162637778797a"));
        ok("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(100)], bx("6162637778797a"));
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(0)], "22011", "negative substring length not allowed");
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(-1)], "22011", "negative substring length not allowed");
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(2147483647)], "22003", "integer out of range");
        err("byteaoverlay_no_len", DEFAULT, &[bx("616263"), bx("7778797a"), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("bytea_bit_count", DEFAULT, &[bx("")], i(0));
        ok("bytea_bit_count", DEFAULT, &[bx("00")], i(0));
        ok("bytea_bit_count", DEFAULT, &[bx("ff")], i(8));
        ok("bytea_bit_count", DEFAULT, &[bx("010307")], i(6));
        ok("bytea_bit_count", DEFAULT, &[bx("0001027f80ff")], i(18));
        ok("bytea_bit_count", DEFAULT, &[bx("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")], i(1024));
        ok("byteapos", DEFAULT, &[bx("616263616263"), bx("62")], i(2));
        ok("byteapos", DEFAULT, &[bx("616263616263"), bx("6263")], i(2));
        ok("byteapos", DEFAULT, &[bx("616263616263"), bx("616263616263")], i(1));
        ok("byteapos", DEFAULT, &[bx("616263616263"), bx("61626361626364")], i(0));
        ok("byteapos", DEFAULT, &[bx("616263"), bx("78")], i(0));
        ok("byteapos", DEFAULT, &[bx("616263"), bx("")], i(1));
        ok("byteapos", DEFAULT, &[bx(""), bx("")], i(1));
        ok("byteapos", DEFAULT, &[bx(""), bx("61")], i(0));
        ok("byteapos", DEFAULT, &[bx("0001027f80ff"), bx("80ff")], i(5));
        ok("byteapos", DEFAULT, &[bx("0001027f80ff"), bx("00")], i(1));
        ok("byteapos", DEFAULT, &[bx("616162"), bx("6162")], i(2));
        ok("byteaGetByte", DEFAULT, &[bx("0001027f80ff"), i(0)], i(0));
        ok("byteaGetByte", DEFAULT, &[bx("0001027f80ff"), i(1)], i(1));
        ok("byteaGetByte", DEFAULT, &[bx("0001027f80ff"), i(5)], i(255));
        err("byteaGetByte", DEFAULT, &[bx("0001027f80ff"), i(6)], "2202E", "index 6 out of valid range, 0..5");
        err("byteaGetByte", DEFAULT, &[bx("0001027f80ff"), i(-1)], "2202E", "index -1 out of valid range, 0..5");
        err("byteaGetByte", DEFAULT, &[bx("0001027f80ff"), i(2147483647)], "2202E", "index 2147483647 out of valid range, 0..5");
        err("byteaGetByte", DEFAULT, &[bx("0001027f80ff"), i(-2147483648)], "2202E", "index -2147483648 out of valid range, 0..5");
        err("byteaGetByte", DEFAULT, &[bx(""), i(0)], "2202E", "index 0 out of valid range, 0..-1");
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(0)], i(0));
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(7)], i(0));
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(8)], i(1));
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(9)], i(0));
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(31)], i(0));
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(39)], i(1));
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(40)], i(1));
        ok("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(47)], i(1));
        err("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(48)], "2202E", "index 48 out of valid range, 0..47");
        err("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(-1)], "2202E", "index -1 out of valid range, 0..47");
        err("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(1099511627776)], "2202E", "index 1099511627776 out of valid range, 0..47");
        err("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(-9223372036854775808)], "2202E", "index -9223372036854775808 out of valid range, 0..47");
        err("byteaGetBit", DEFAULT, &[bx("0001027f80ff"), i(9223372036854775807)], "2202E", "index 9223372036854775807 out of valid range, 0..47");
        err("byteaGetBit", DEFAULT, &[bx(""), i(0)], "2202E", "index 0 out of valid range, 0..-1");
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(0), i(65)], bx("4101027f80ff"));
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(5), i(0)], bx("0001027f8000"));
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(2), i(255)], bx("0001ff7f80ff"));
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(2), i(256)], bx("0001007f80ff"));
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(2), i(257)], bx("0001017f80ff"));
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(2), i(-1)], bx("0001ff7f80ff"));
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(2), i(-2147483648)], bx("0001007f80ff"));
        ok("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(2), i(2147483647)], bx("0001ff7f80ff"));
        err("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(6), i(1)], "2202E", "index 6 out of valid range, 0..5");
        err("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(-1), i(1)], "2202E", "index -1 out of valid range, 0..5");
        err("byteaSetByte", DEFAULT, &[bx("0001027f80ff"), i(2147483647), i(1)], "2202E", "index 2147483647 out of valid range, 0..5");
        err("byteaSetByte", DEFAULT, &[bx(""), i(0), i(0)], "2202E", "index 0 out of valid range, 0..-1");
        ok("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(0), i(1)], bx("0101027f80ff"));
        ok("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(0), i(0)], bx("0001027f80ff"));
        ok("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(7), i(1)], bx("8001027f80ff"));
        ok("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(8), i(0)], bx("0000027f80ff"));
        ok("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(47), i(0)], bx("0001027f807f"));
        ok("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(47), i(1)], bx("0001027f80ff"));
        err("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(48), i(1)], "2202E", "index 48 out of valid range, 0..47");
        err("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(-1), i(1)], "2202E", "index -1 out of valid range, 0..47");
        err("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(0), i(2)], "22023", "new bit must be 0 or 1");
        err("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(0), i(-1)], "22023", "new bit must be 0 or 1");
        err("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(48), i(2)], "2202E", "index 48 out of valid range, 0..47");
        err("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(1099511627776), i(1)], "2202E", "index 1099511627776 out of valid range, 0..47");
        err("byteaSetBit", DEFAULT, &[bx("0001027f80ff"), i(3), i(2147483647)], "22023", "new bit must be 0 or 1");
        err("byteaSetBit", DEFAULT, &[bx(""), i(0), i(1)], "2202E", "index 0 out of valid range, 0..-1");
        ok("bytea_reverse", DEFAULT, &[bx("")], bx(""));
        ok("bytea_reverse", DEFAULT, &[bx("61")], bx("61"));
        ok("bytea_reverse", DEFAULT, &[bx("616263")], bx("636261"));
        ok("bytea_reverse", DEFAULT, &[bx("0001027f80ff")], bx("ff807f020100"));
        ok("bytea_int2", DEFAULT, &[bx("")], i(0));
        ok("bytea_int2", DEFAULT, &[bx("01")], i(1));
        ok("bytea_int2", DEFAULT, &[bx("80")], i(128));
        ok("bytea_int2", DEFAULT, &[bx("ff")], i(255));
        ok("bytea_int2", DEFAULT, &[bx("1234")], i(4660));
        ok("bytea_int2", DEFAULT, &[bx("8000")], i(-32768));
        ok("bytea_int2", DEFAULT, &[bx("ffff")], i(-1));
        err("bytea_int2", DEFAULT, &[bx("000001")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("123456")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("12345678")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("80000000")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("ffffffff")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("0000000001")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("123456789abcdef0")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("8000000000000000")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("ffffffffffffffff")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("000000000000000000")], "22003", "smallint out of range");
        err("bytea_int2", DEFAULT, &[bx("010000000000000000")], "22003", "smallint out of range");
        ok("bytea_int4", DEFAULT, &[bx("")], i(0));
        ok("bytea_int4", DEFAULT, &[bx("01")], i(1));
        ok("bytea_int4", DEFAULT, &[bx("80")], i(128));
        ok("bytea_int4", DEFAULT, &[bx("ff")], i(255));
        ok("bytea_int4", DEFAULT, &[bx("1234")], i(4660));
        ok("bytea_int4", DEFAULT, &[bx("8000")], i(32768));
        ok("bytea_int4", DEFAULT, &[bx("ffff")], i(65535));
        ok("bytea_int4", DEFAULT, &[bx("000001")], i(1));
        ok("bytea_int4", DEFAULT, &[bx("123456")], i(1193046));
        ok("bytea_int4", DEFAULT, &[bx("12345678")], i(305419896));
        ok("bytea_int4", DEFAULT, &[bx("80000000")], i(-2147483648));
        ok("bytea_int4", DEFAULT, &[bx("ffffffff")], i(-1));
        err("bytea_int4", DEFAULT, &[bx("0000000001")], "22003", "integer out of range");
        err("bytea_int4", DEFAULT, &[bx("123456789abcdef0")], "22003", "integer out of range");
        err("bytea_int4", DEFAULT, &[bx("8000000000000000")], "22003", "integer out of range");
        err("bytea_int4", DEFAULT, &[bx("ffffffffffffffff")], "22003", "integer out of range");
        err("bytea_int4", DEFAULT, &[bx("000000000000000000")], "22003", "integer out of range");
        err("bytea_int4", DEFAULT, &[bx("010000000000000000")], "22003", "integer out of range");
        ok("bytea_int8", DEFAULT, &[bx("")], i(0));
        ok("bytea_int8", DEFAULT, &[bx("01")], i(1));
        ok("bytea_int8", DEFAULT, &[bx("80")], i(128));
        ok("bytea_int8", DEFAULT, &[bx("ff")], i(255));
        ok("bytea_int8", DEFAULT, &[bx("1234")], i(4660));
        ok("bytea_int8", DEFAULT, &[bx("8000")], i(32768));
        ok("bytea_int8", DEFAULT, &[bx("ffff")], i(65535));
        ok("bytea_int8", DEFAULT, &[bx("000001")], i(1));
        ok("bytea_int8", DEFAULT, &[bx("123456")], i(1193046));
        ok("bytea_int8", DEFAULT, &[bx("12345678")], i(305419896));
        ok("bytea_int8", DEFAULT, &[bx("80000000")], i(2147483648));
        ok("bytea_int8", DEFAULT, &[bx("ffffffff")], i(4294967295));
        ok("bytea_int8", DEFAULT, &[bx("0000000001")], i(1));
        ok("bytea_int8", DEFAULT, &[bx("123456789abcdef0")], i(1311768467463790320));
        ok("bytea_int8", DEFAULT, &[bx("8000000000000000")], i(-9223372036854775808));
        ok("bytea_int8", DEFAULT, &[bx("ffffffffffffffff")], i(-1));
        err("bytea_int8", DEFAULT, &[bx("000000000000000000")], "22003", "bigint out of range");
        err("bytea_int8", DEFAULT, &[bx("010000000000000000")], "22003", "bigint out of range");
        ok("int2_bytea", DEFAULT, &[i(0)], bx("0000"));
        ok("int2_bytea", DEFAULT, &[i(1)], bx("0001"));
        ok("int2_bytea", DEFAULT, &[i(-1)], bx("ffff"));
        ok("int2_bytea", DEFAULT, &[i(4660)], bx("1234"));
        ok("int2_bytea", DEFAULT, &[i(32767)], bx("7fff"));
        ok("int2_bytea", DEFAULT, &[i(-32768)], bx("8000"));
        ok("int2_bytea", DEFAULT, &[i(255)], bx("00ff"));
        ok("int2_bytea", DEFAULT, &[i(256)], bx("0100"));
        ok("int4_bytea", DEFAULT, &[i(0)], bx("00000000"));
        ok("int4_bytea", DEFAULT, &[i(1)], bx("00000001"));
        ok("int4_bytea", DEFAULT, &[i(-1)], bx("ffffffff"));
        ok("int4_bytea", DEFAULT, &[i(305419896)], bx("12345678"));
        ok("int4_bytea", DEFAULT, &[i(2147483647)], bx("7fffffff"));
        ok("int4_bytea", DEFAULT, &[i(-2147483648)], bx("80000000"));
        ok("int4_bytea", DEFAULT, &[i(65536)], bx("00010000"));
        ok("int8_bytea", DEFAULT, &[i(0)], bx("0000000000000000"));
        ok("int8_bytea", DEFAULT, &[i(1)], bx("0000000000000001"));
        ok("int8_bytea", DEFAULT, &[i(-1)], bx("ffffffffffffffff"));
        ok("int8_bytea", DEFAULT, &[i(1311768467463790320)], bx("123456789abcdef0"));
        ok("int8_bytea", DEFAULT, &[i(9223372036854775807)], bx("7fffffffffffffff"));
        ok("int8_bytea", DEFAULT, &[i(-9223372036854775808)], bx("8000000000000000"));
        ok("int8_bytea", DEFAULT, &[i(4294967296)], bx("0000000100000000"));
    }

    /// `select encode(string_agg(x, d), 'hex') from (values ..) v(x, d)` on
    /// the reference server gives each result.
    #[test]
    fn string_agg_of_bytea() {
        let agg = |rows: &[&[turso_core::Value]]| {
            aggregate("bytea_string_agg_transfn", "bytea_string_agg_finalfn", rows)
        };
        assert_eq!(
            agg(&[
                &[bx("01"), bx("ff")],
                &[bx("02"), bx("fe")],
                &[null(), bx("fd")],
                &[bx("03"), null()],
                &[bx("04"), bx("fc")],
            ]),
            bx("01fe0203fc04")
        );
        assert_eq!(agg(&[&[null(), bx("00")]]), null());
        assert_eq!(agg(&[]), null());
    }
}
