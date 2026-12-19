//! Ports of `src/backend/utils/adt/varbit.c`: the functions of `bit` and
//! `varbit` (`bit varying`).
//!
//! # The stored form
//!
//! A `bit` or a `varbit` is a blob. Its first 4 bytes are the count of bits,
//! the most significant byte first. Then come the bits, the first bit in
//! the high bit of the first byte. The blob has exactly the bytes that the
//! count of bits needs, and the unused low bits of the last byte are zero.
//! These are also the bytes of the external binary format.
//! [get_varbit] reads the form and [varbit_datum] writes it.
//!
//! Not here:
//! - `varbit_support`: a support function of PostgreSQL's planner.

use std::cmp::Ordering;

use turso_core::{LimboError, Result, Value};

use crate::functions::arrayfuncs::{getarg_arraytype, ArrayType};
use crate::functions::arrayutils::array_get_integer_typmods;
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_ARRAY_SUBSCRIPT_ERROR, ERRCODE_INVALID_BINARY_REPRESENTATION,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, ERRCODE_PROGRAM_LIMIT_EXCEEDED,
    ERRCODE_STRING_DATA_LENGTH_MISMATCH, ERRCODE_STRING_DATA_RIGHT_TRUNCATION,
    ERRCODE_SUBSTRING_ERROR,
};
use crate::functions::pqformat::Message;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    bit_in,
    bit_out,
    bit_recv,
    bit_send,
    bit,
    bittypmodin,
    bittypmodout,
    varbit_in,
    varbit_out,
    varbit_recv,
    varbit_send,
    varbit,
    varbittypmodin,
    varbittypmodout,
    biteq,
    bitne,
    bitlt,
    bitle,
    bitgt,
    bitge,
    bitcmp,
    bitcat,
    bitsubstr,
    bitsubstr_no_len,
    bitoverlay,
    bitoverlay_no_len,
    bit_bit_count,
    bitlength,
    bitoctetlength,
    bit_and,
    bit_or,
    bitxor,
    bitnot,
    bitshiftleft,
    bitshiftright,
    bitfromint4,
    bittoint4,
    bitfromint8,
    bittoint8,
    bitposition,
    bitsetbit,
    bitgetbit,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `VARBITMAXLEN`: the largest count of bits of a bit string. It makes the
/// count of bits plus 7 fit in an `int`.
const VARBITMAXLEN: i32 = i32::MAX - BITS_PER_BYTE + 1;

const BITS_PER_BYTE: i32 = 8;

/// `VARBITHDRSZ`: the count of bytes of the count of bits in the stored
/// form.
const VARBITHDRSZ: usize = 4;

const HIGHBIT: u8 = 0x80;

const BITMASK: u8 = 0xFF;

/// `MaxAttrSize * BITS_PER_BYTE`: the largest type modifier of `bit` and
/// `varbit`.
const MAX_TYPMOD: i32 = 10 * 1024 * 1024 * BITS_PER_BYTE;

/// A `bit` or `varbit` datum: the C struct `VarBit`.
#[derive(Clone, Copy)]
struct VarBit<'a> {
    bit_len: i32,
    bits: &'a [u8],
}

impl<'a> VarBit<'a> {
    /// `VARBITLEN`: the count of bits.
    fn bit_len(&self) -> i32 {
        self.bit_len
    }

    /// `VARBITS` to `VARBITEND`: the bytes that hold the bits. The first
    /// bit is the high bit of the first byte. The count of the bytes is
    /// `VARBITBYTES`.
    fn bits(&self) -> &'a [u8] {
        self.bits
    }
}

/// `DatumGetVarBitP`.
fn get_varbit(value: &Value) -> VarBit<'_> {
    let Value::Blob(blob) = value else {
        panic!("{value:?} is not a bit string datum");
    };
    let Some((header, bits)) = blob.split_first_chunk::<VARBITHDRSZ>() else {
        panic!("{blob:?} is not a bit string datum");
    };
    let bit_len = i32::from_be_bytes(*header);
    assert!(
        (0..=VARBITMAXLEN).contains(&bit_len) && bits.len() == varbit_bytes(bit_len),
        "{blob:?} is not a bit string datum"
    );
    VarBit { bit_len, bits }
}

/// `VarBitPGetDatum`: the datum of the bit string of `bit_len` bits whose
/// bytes are `bits`. The unused bits of the last byte must be zero.
#[cfg(test)]
fn varbit_datum(bit_len: i32, bits: &[u8]) -> Value {
    let mut result = NewVarBit::new(bit_len);
    result.bits().copy_from_slice(bits);
    assert!(
        result.as_varbit().is_correctly_padded(),
        "the unused bits of {bits:?} are not zero"
    );
    result.into_datum()
}

/// Converts a string to the stored form of a bit string. The count of bits
/// is that of the string, and it must be the type modifier if there is one.
fn bit_in(call: &Call<'_>) -> Result<Value> {
    let input = Input::new(call.cstring(0))?;
    let mut atttypmod = call.int32(2);

    // Sometimes atttypmod is not supplied. If it is supplied, the bit
    // string must have that length.
    if atttypmod <= 0 {
        atttypmod = input.bitlen;
    } else if input.bitlen != atttypmod {
        return Err(length_mismatch(input.bitlen, atttypmod));
    }

    let mut result = NewVarBit::new(atttypmod);
    input.parse(result.bits())?;
    Ok(result.into_datum())
}

fn bit_out(call: &Call<'_>) -> Result<Value> {
    // The same as the output of varbit.
    varbit_out(call)
}

/// Converts the external binary format to `bit`.
fn bit_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let atttypmod = call.int32(2);

    let bitlen = recv_bitlen(&mut buf)?;

    // Sometimes atttypmod is not supplied. If it is supplied, the bit
    // string must have that length.
    if atttypmod > 0 && bitlen != atttypmod {
        return Err(length_mismatch(bitlen, atttypmod));
    }

    recv_bits(&mut buf, bitlen)
}

fn bit_send(call: &Call<'_>) -> Result<Value> {
    // Exactly the same as varbit_send.
    varbit_send(call)
}

/// Converts a `bit` to the length `len` of a column definition.
///
/// An implicit cast raises an error when the source has another length. An
/// explicit cast truncates or pads with zeros without a message.
fn bit(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    let len = call.int32(1);
    let is_explicit = call.bool(2);

    // No work if the typmod is invalid or the data has that length already.
    if len <= 0 || len > VARBITMAXLEN || len == arg.bit_len() {
        return Ok(call.datum(0).clone());
    }

    if !is_explicit {
        return Err(length_mismatch(arg.bit_len(), len));
    }

    let mut result = NewVarBit::new(len);
    let count = result.bits().len().min(arg.bits().len());
    result.bits()[..count].copy_from_slice(&arg.bits()[..count]);
    // The last byte needs the padding only when the source was longer.
    result.pad();
    Ok(result.into_datum())
}

fn bittypmodin(call: &Call<'_>) -> Result<Value> {
    let ta = getarg_arraytype(call, 0);
    Ok(datum::int32(anybit_typmodin(ta, "bit")?))
}

fn bittypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(anybit_typmodout(call.int32(0)))
}

/// Converts a string to the stored form of a bit string. This is the same
/// as [bit_in], but the type modifier is the largest length, not the exact
/// length.
fn varbit_in(call: &Call<'_>) -> Result<Value> {
    let input = Input::new(call.cstring(0))?;
    let atttypmod = call.int32(2);

    // Sometimes atttypmod is not supplied. If it is supplied, the bit
    // string must fit.
    if atttypmod > 0 && input.bitlen > atttypmod {
        return Err(too_long(atttypmod));
    }

    let mut result = NewVarBit::new(input.bitlen);
    input.parse(result.bits())?;
    Ok(result.into_datum())
}

/// Prints the string as bits, to keep the length exactly.
fn varbit_out(call: &Call<'_>) -> Result<Value> {
    let s = get_varbit(call.datum(0));
    // A function that does not pad its result is a bug of this module.
    debug_assert!(s.is_correctly_padded());

    let len = s.bit_len() as usize;
    let mut result = String::with_capacity(len);
    for (i, &byte) in s.bits().iter().enumerate() {
        // The last byte can be partial.
        let count = (len - i * 8).min(8);
        let mut x = byte;
        for _ in 0..count {
            result.push(if x & HIGHBIT != 0 { '1' } else { '0' });
            x <<= 1;
        }
    }
    Ok(datum::cstring(result))
}

/// Converts the external binary format to `varbit`. The format is the count
/// of bits as an int32, then the bytes.
fn varbit_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let atttypmod = call.int32(2);

    let bitlen = recv_bitlen(&mut buf)?;

    // Sometimes atttypmod is not supplied. If it is supplied, the bit
    // string must fit.
    if atttypmod > 0 && bitlen > atttypmod {
        return Err(too_long(atttypmod));
    }

    recv_bits(&mut buf, bitlen)
}

/// Converts a bit string to the external binary format.
fn varbit_send(call: &Call<'_>) -> Result<Value> {
    let s = get_varbit(call.datum(0));
    let mut buf = Vec::with_capacity(VARBITHDRSZ + s.bits().len());
    buf.extend_from_slice(&s.bit_len().to_be_bytes());
    buf.extend_from_slice(s.bits());
    Ok(datum::bytea(buf))
}

/// Converts a `varbit` to the largest length `len` of a column definition.
///
/// An implicit cast raises an error when the source is too long. An
/// explicit cast truncates without a message.
fn varbit(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    let len = call.int32(1);
    let is_explicit = call.bool(2);

    // No work if the typmod is invalid or the data fits already.
    if len <= 0 || len >= arg.bit_len() {
        return Ok(call.datum(0).clone());
    }

    if !is_explicit {
        return Err(too_long(len));
    }

    let mut result = NewVarBit::new(len);
    let count = result.bits().len();
    result.bits().copy_from_slice(&arg.bits()[..count]);
    result.pad();
    Ok(result.into_datum())
}

fn varbittypmodin(call: &Call<'_>) -> Result<Value> {
    let ta = getarg_arraytype(call, 0);
    Ok(datum::int32(anybit_typmodin(ta, "varbit")?))
}

fn varbittypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(anybit_typmodout(call.int32(0)))
}

// The comparison operators.
//
// One set of operators is enough for `bit` and `varbit`, because both store
// the length in the same way. Zero bits at the start or at the end of a
// string are significant.

fn biteq(call: &Call<'_>) -> Result<Value> {
    let arg1 = get_varbit(call.datum(0));
    let arg2 = get_varbit(call.datum(1));
    // The fast path for inputs of different lengths.
    Ok(datum::bool(
        arg1.bit_len() == arg2.bit_len() && bit_cmp(arg1, arg2).is_eq(),
    ))
}

fn bitne(call: &Call<'_>) -> Result<Value> {
    let arg1 = get_varbit(call.datum(0));
    let arg2 = get_varbit(call.datum(1));
    // The fast path for inputs of different lengths.
    Ok(datum::bool(
        arg1.bit_len() != arg2.bit_len() || bit_cmp(arg1, arg2).is_ne(),
    ))
}

fn bitlt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(bit_cmp_args(call).is_lt()))
}

fn bitle(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(bit_cmp_args(call).is_le()))
}

fn bitgt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(bit_cmp_args(call).is_gt()))
}

fn bitge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(bit_cmp_args(call).is_ge()))
}

/// The C function gives the result of `memcmp` when the common bytes
/// differ. C defines only the sign of that number, so this port gives -1,
/// 0 or 1.
fn bitcmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(bit_cmp_args(call) as i32))
}

/// The concatenation of two bit strings.
fn bitcat(call: &Call<'_>) -> Result<Value> {
    let arg1 = get_varbit(call.datum(0));
    let arg2 = get_varbit(call.datum(1));
    Ok(bit_catenate(arg1, arg2)?.into_datum())
}

/// A substring of the bit string. The start is 1-based.
fn bitsubstr(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    Ok(bitsubstring(arg, call.int32(1), call.int32(2), false)?.into_datum())
}

fn bitsubstr_no_len(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    Ok(bitsubstring(arg, call.int32(1), -1, true)?.into_datum())
}

/// Replaces the given substring of the first string with the second.
fn bitoverlay(call: &Call<'_>) -> Result<Value> {
    let t1 = get_varbit(call.datum(0));
    let t2 = get_varbit(call.datum(1));
    // The start position and the length of the substring.
    let sp = call.int32(2);
    let sl = call.int32(3);
    Ok(bit_overlay(t1, t2, sp, sl)?.into_datum())
}

fn bitoverlay_no_len(call: &Call<'_>) -> Result<Value> {
    let t1 = get_varbit(call.datum(0));
    let t2 = get_varbit(call.datum(1));
    let sp = call.int32(2);
    // The length defaults to the length of the second string.
    let sl = t2.bit_len();
    Ok(bit_overlay(t1, t2, sp, sl)?.into_datum())
}

/// The count of bits that are set in a bit string.
fn bit_bit_count(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    let count: i64 = arg
        .bits()
        .iter()
        .map(|byte| i64::from(byte.count_ones()))
        .sum();
    Ok(datum::int64(count))
}

fn bitlength(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(get_varbit(call.datum(0)).bit_len()))
}

fn bitoctetlength(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(get_varbit(call.datum(0)).bits().len() as i32))
}

/// The logical AND of two bit strings.
fn bit_and(call: &Call<'_>) -> Result<Value> {
    // The padding is not needed, because the AND of zero pads is zero.
    bitwise(call, "AND", |byte1, byte2| byte1 & byte2)
}

/// The logical OR of two bit strings.
fn bit_or(call: &Call<'_>) -> Result<Value> {
    // The padding is not needed, because the OR of zero pads is zero.
    bitwise(call, "OR", |byte1, byte2| byte1 | byte2)
}

/// The logical XOR of two bit strings.
fn bitxor(call: &Call<'_>) -> Result<Value> {
    // The padding is not needed, because the XOR of zero pads is zero.
    bitwise(call, "XOR", |byte1, byte2| byte1 ^ byte2)
}

/// The logical NOT of a bit string.
fn bitnot(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    let mut result = NewVarBit::new(arg.bit_len());
    for (r, &p) in result.bits().iter_mut().zip(arg.bits()) {
        *r = !p;
    }
    // The unused bits are surely 1's here.
    result.pad();
    Ok(result.into_datum())
}

/// A shift to the left: to the start of the string.
fn bitshiftleft(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    let shft = call.int32(1);
    // A negative shift is a shift to the right.
    let result = if shft < 0 {
        shift_right(arg, opposite_shift(shft))
    } else {
        shift_left(arg, shft)
    };
    Ok(result.into_datum())
}

/// A shift to the right: to the end of the string.
fn bitshiftright(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));
    let shft = call.int32(1);
    // A negative shift is a shift to the left.
    let result = if shft < 0 {
        shift_left(arg, opposite_shift(shft))
    } else {
        shift_right(arg, shft)
    };
    Ok(result.into_datum())
}

/// No standard defines this cast. It keeps the natural order of the bits.
fn bitfromint4(call: &Call<'_>) -> Result<Value> {
    Ok(bit_from_int(i64::from(call.int32(0)), 32, call.int32(1)).into_datum())
}

fn bittoint4(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));

    // Check that the bit string is not too long.
    if arg.bit_len() > 32 {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
        ));
    }

    let mut result: u32 = 0;
    for &byte in arg.bits() {
        result = (result << BITS_PER_BYTE) | u32::from(byte);
    }
    // Shift the result to take account of the padding at the end.
    result >>= arg.pad();

    Ok(datum::int32(result as i32))
}

fn bitfromint8(call: &Call<'_>) -> Result<Value> {
    Ok(bit_from_int(call.int64(0), 64, call.int32(1)).into_datum())
}

fn bittoint8(call: &Call<'_>) -> Result<Value> {
    let arg = get_varbit(call.datum(0));

    // Check that the bit string is not too long.
    if arg.bit_len() > 64 {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "bigint out of range",
        ));
    }

    let mut result: u64 = 0;
    for &byte in arg.bits() {
        result = (result << BITS_PER_BYTE) | u64::from(byte);
    }
    // Shift the result to take account of the padding at the end.
    result >>= arg.pad();

    Ok(datum::int64(result as i64))
}

/// The 1-based position of the bit string S2 in the bit string S1.
/// The result is 0 if S2 does not appear in S1, and 1 if the length of S2
/// is 0.
fn bitposition(call: &Call<'_>) -> Result<Value> {
    let str = get_varbit(call.datum(0));
    let substr = get_varbit(call.datum(1));
    let str_bits = str.bits();
    let substr_bits = substr.bits();

    // The string has no bits or the substring is longer than the string.
    if str.bit_len() == 0 || substr.bit_len() > str.bit_len() {
        return Ok(datum::int32(0));
    }

    // A substring of zero length is at position 1.
    if substr.bit_len() == 0 {
        return Ok(datum::int32(1));
    }

    // The masks of the used bits of the last byte of each string.
    let end_mask = BITMASK << substr.pad();
    let str_mask = BITMASK << str.pad();
    let last_of_str = str_bits.len() - 1;
    let last_of_substr = substr_bits.len() - 1;

    for i in 0..str_bits.len() - substr_bits.len() + 1 {
        for is in 0..BITS_PER_BYTE as u32 {
            // A byte of the substring, shifted by `is`, lies on two bytes of
            // the string. `mask1` selects its bits in the first of them and
            // `mask2` its bits in the second. C keeps these masks in a byte,
            // so a shift by 8 gives 0.
            let shifted_left = |byte: u8| (u32::from(byte) << (8 - is)) as u8;
            let mut is_match = true;
            let mut p = i;
            let mut mask1 = BITMASK >> is;
            let mut mask2 = !mask1;
            for (s, &byte) in substr_bits.iter().enumerate() {
                let mut cmp = byte >> is;
                if s == last_of_substr {
                    mask1 &= end_mask >> is;
                    if p == last_of_str {
                        // Check that there is enough of the string left.
                        if (mask1 & !str_mask) != 0 {
                            is_match = false;
                            break;
                        }
                        mask1 &= str_mask;
                    }
                }
                is_match = ((cmp ^ str_bits[p]) & mask1) == 0;
                if !is_match {
                    break;
                }
                // Move on to the next byte.
                p += 1;
                if p == str_bits.len() {
                    mask2 = shifted_left(end_mask);
                    is_match = mask2 == 0;
                    break;
                }
                cmp = shifted_left(byte);
                if s == last_of_substr {
                    mask2 &= shifted_left(end_mask);
                    if p == last_of_str {
                        if (mask2 & !str_mask) != 0 {
                            is_match = false;
                            break;
                        }
                        mask2 &= str_mask;
                    }
                }
                is_match = ((cmp ^ str_bits[p]) & mask2) == 0;
                if !is_match {
                    break;
                }
            }
            if is_match {
                return Ok(datum::int32(i as i32 * BITS_PER_BYTE + is as i32 + 1));
            }
        }
    }
    Ok(datum::int32(0))
}

/// A copy of the bit string with bit `n` set to the given value.
///
/// The bits count from the left and from zero, as in the other functions
/// `get_bit` and `set_bit`, and not as in substring, position and overlay
/// of the standard.
fn bitsetbit(call: &Call<'_>) -> Result<Value> {
    let arg1 = get_varbit(call.datum(0));
    let n = call.int32(1);
    let new_bit = call.int32(2);

    let (byte_no, mask) = bit_at(arg1, n)?;

    if new_bit != 0 && new_bit != 1 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "new bit must be 0 or 1",
        ));
    }

    let mut result = NewVarBit::new(arg1.bit_len());
    result.bits().copy_from_slice(arg1.bits());
    if new_bit == 0 {
        result.bits()[byte_no] &= !mask;
    } else {
        result.bits()[byte_no] |= mask;
    }
    Ok(result.into_datum())
}

/// The value of bit `n` of a bit string: 0 or 1. The bits count as in
/// [bitsetbit].
fn bitgetbit(call: &Call<'_>) -> Result<Value> {
    let arg1 = get_varbit(call.datum(0));
    let (byte_no, mask) = bit_at(arg1, call.int32(1))?;
    Ok(datum::int32(i32::from((arg1.bits()[byte_no] & mask) != 0)))
}

/// The start of `bit_in` and `varbit_in`: the digits of the input string
/// and the count of bits that they give.
struct Input<'a> {
    /// False for hexadecimal digits, true for binary digits.
    bit_not_hex: bool,
    /// The input string after its prefix.
    digits: &'a str,
    bitlen: i32,
}

impl<'a> Input<'a> {
    fn new(input_string: &'a str) -> Result<Self> {
        // A first character b or x says which digits follow. A string with
        // neither is binary, so that a cast of '1001' to bit works.
        let (bit_not_hex, digits) = match input_string.as_bytes().first() {
            Some(b'b' | b'B') => (true, &input_string[1..]),
            Some(b'x' | b'X') => (false, &input_string[1..]),
            _ => (true, input_string),
        };

        // PostgreSQL cannot hold a string that has more binary digits than
        // this (MaxAllocSize), so only a hexadecimal input needs the check.
        let slen = digits.len();
        let bitlen = if bit_not_hex {
            assert!(slen <= VARBITMAXLEN as usize, "the input is too long");
            slen as i32
        } else {
            if slen > (VARBITMAXLEN / 4) as usize {
                return Err(length_exceeds_the_maximum());
            }
            slen as i32 * 4
        };
        Ok(Self {
            bit_not_hex,
            digits,
            bitlen,
        })
    }

    /// Sets in `r` the bits that the digits give. `r` has only zero bits
    /// and has room for them.
    fn parse(&self, r: &mut [u8]) -> Result<()> {
        for (i, digit) in self.digits.bytes().enumerate() {
            if self.bit_not_hex {
                match digit {
                    b'1' => r[i / 8] |= HIGHBIT >> (i % 8),
                    b'0' => {}
                    _ => return Err(self.invalid_digit(i, "binary")),
                }
            } else {
                let Some(x) = char::from(digit).to_digit(16) else {
                    return Err(self.invalid_digit(i, "hexadecimal"));
                };
                let x = x as u8;
                r[i / 2] |= if i % 2 == 0 { x << 4 } else { x };
            }
        }
        Ok(())
    }

    /// The error for the character at byte `at` of the digits. The bytes
    /// before it are ASCII digits, so a character starts there.
    fn invalid_digit(&self, at: usize, kind: &str) -> LimboError {
        let character = self.digits[at..]
            .chars()
            .next()
            .expect("a character starts at the byte that is not a digit");
        ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("\"{character}\" is not a valid {kind} digit"),
        )
    }
}

/// The count of bits at the start of the external binary format.
fn recv_bitlen(buf: &mut Message<'_>) -> Result<i32> {
    let bitlen = buf.pq_getmsgint32()? as i32;
    if !(0..=VARBITMAXLEN).contains(&bitlen) {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            "invalid length in external bit string",
        ));
    }
    Ok(bitlen)
}

/// The bit string of `bitlen` bits whose bytes are next in `buf`.
fn recv_bits(buf: &mut Message<'_>, bitlen: i32) -> Result<Value> {
    let bytes = buf.pq_getmsgbytes(varbit_bytes(bitlen))?;
    let mut result = NewVarBit::new(bitlen);
    result.bits().copy_from_slice(bytes);
    // The sender can have set unused bits of the last byte.
    result.pad();
    Ok(result.into_datum())
}

/// The common code of `bittypmodin` and `varbittypmodin`: the type modifier
/// from the `cstring[]` of the numbers in the parentheses. `typename` is
/// the name of the type in the messages.
fn anybit_typmodin(ta: ArrayType<'_>, typename: &str) -> Result<i32> {
    let tl = array_get_integer_typmods(ta)?;
    // The grammar does not allow another count of modifiers for BIT, so
    // the message is not specific.
    let &[typmod] = tl.as_slice() else {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "invalid type modifier",
        ));
    };

    if typmod < 1 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("length for type {typename} must be at least 1"),
        ));
    }
    if typmod > MAX_TYPMOD {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("length for type {typename} cannot exceed {MAX_TYPMOD}"),
        ));
    }

    Ok(typmod)
}

/// The common code of `bittypmodout` and `varbittypmodout`.
fn anybit_typmodout(typmod: i32) -> Value {
    if typmod >= 0 {
        datum::cstring(format!("({typmod})"))
    } else {
        datum::cstring("")
    }
}

/// [bit_cmp] on the two arguments of `call`.
fn bit_cmp_args(call: &Call<'_>) -> Ordering {
    bit_cmp(get_varbit(call.datum(0)), get_varbit(call.datum(1)))
}

/// Compares two bit strings. All the bits count: more zero bits at the end
/// make a string larger than the same string without them.
fn bit_cmp(arg1: VarBit<'_>, arg2: VarBit<'_>) -> Ordering {
    let common = arg1.bits().len().min(arg2.bits().len());
    arg1.bits()[..common]
        .cmp(&arg2.bits()[..common])
        .then(arg1.bit_len().cmp(&arg2.bit_len()))
}

/// `bit_overlay`: the standard defines OVERLAY() with substring and
/// concatenation, and this does what the standard says.
fn bit_overlay(t1: VarBit<'_>, t2: VarBit<'_>, sp: i32, sl: i32) -> Result<NewVarBit> {
    // The standard's definition of OVERLAY() gives a "substring length"
    // error for a start that is not positive.
    if sp <= 0 {
        return Err(negative_substring_length());
    }
    let Some(sp_pl_sl) = sp.checked_add(sl) else {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "integer out of range",
        ));
    };

    let s1 = bitsubstring(t1, 1, sp - 1, false)?;
    let s2 = bitsubstring(t1, sp_pl_sl, -1, true)?;
    let result = bit_catenate(s1.as_varbit(), t2)?;
    bit_catenate(result.as_varbit(), s2.as_varbit())
}

fn bit_catenate(arg1: VarBit<'_>, arg2: VarBit<'_>) -> Result<NewVarBit> {
    let bitlen1 = arg1.bit_len();
    let bitlen2 = arg2.bit_len();

    if bitlen1 > VARBITMAXLEN - bitlen2 {
        return Err(length_exceeds_the_maximum());
    }

    let mut result = NewVarBit::new(bitlen1 + bitlen2);
    let r = result.bits();
    let bytes1 = arg1.bits().len();

    // Copy the first bit string in.
    r[..bytes1].copy_from_slice(arg1.bits());

    // Copy the second bit string.
    let bit1pad = arg1.pad();
    if bit1pad == 0 {
        r[bytes1..].copy_from_slice(arg2.bits());
    } else if bitlen2 > 0 {
        // Shift all the bits to fit after the last bits of the first
        // string.
        let bit2shift = BITS_PER_BYTE as u32 - bit1pad;
        let mut pr = bytes1 - 1;
        for &pa in arg2.bits() {
            r[pr] |= pa >> bit2shift;
            pr += 1;
            if let Some(next) = r.get_mut(pr) {
                *next = pa << bit1pad;
            }
        }
    }

    // The unused bits are zero already.
    Ok(result)
}

/// `bitsubstring`: the bits `s` to `s + l - 1` of `arg`, 1-based, or the
/// bits from `s` to the end when `length_not_specified`.
fn bitsubstring(arg: VarBit<'_>, s: i32, l: i32, length_not_specified: bool) -> Result<NewVarBit> {
    let bitlen = arg.bit_len();
    let s1 = s.max(1);
    let e1 = if length_not_specified {
        // Without an upper bound, use the end of the string.
        bitlen + 1
    } else if l < 0 {
        // SQL99 says to throw an error for E < S: a negative length.
        return Err(negative_substring_length());
    } else {
        // When S + L overflows, the substring runs to the end of the
        // string.
        s.checked_add(l).map_or(bitlen + 1, |e| e.min(bitlen + 1))
    };

    if s1 > bitlen || e1 <= s1 {
        return Ok(NewVarBit::new(0));
    }

    // A true substring that starts at position s1-1 and ends at position
    // e1-1.
    let mut result = NewVarBit::new(e1 - s1);
    let first = ((s1 - 1) / BITS_PER_BYTE) as usize;
    let ishift = ((s1 - 1) % BITS_PER_BYTE) as u32;
    let source = &arg.bits()[first..];
    if ishift == 0 {
        // The copy is from a byte boundary.
        let len = result.bits().len();
        result.bits().copy_from_slice(&source[..len]);
    } else {
        for (i, r) in result.bits().iter_mut().enumerate() {
            *r = source[i] << ishift;
            if let Some(next) = source.get(i + 1) {
                *r |= next >> (BITS_PER_BYTE as u32 - ishift);
            }
        }
    }

    result.pad();
    Ok(result)
}

/// The code that `bit_and`, `bit_or` and `bitxor` have in common: the bit
/// string whose bytes are `operation` of the bytes of the two arguments.
/// `name` is the name of the operation in the error message.
fn bitwise(call: &Call<'_>, name: &str, operation: fn(u8, u8) -> u8) -> Result<Value> {
    let arg1 = get_varbit(call.datum(0));
    let arg2 = get_varbit(call.datum(1));

    if arg1.bit_len() != arg2.bit_len() {
        return Err(ereport(
            ERRCODE_STRING_DATA_LENGTH_MISMATCH,
            format!("cannot {name} bit strings of different sizes"),
        ));
    }

    let mut result = NewVarBit::new(arg1.bit_len());
    let bytes = arg1.bits().iter().zip(arg2.bits());
    for (r, (&p1, &p2)) in result.bits().iter_mut().zip(bytes) {
        *r = operation(p1, p2);
    }
    Ok(result.into_datum())
}

/// The shift in the other direction that a negative shift `shft` is. The
/// limit prevents an integer overflow in the negation, and it shifts all
/// the bits out as every larger shift does.
fn opposite_shift(shft: i32) -> i32 {
    -shft.max(-VARBITMAXLEN)
}

/// `arg` shifted to the left by `shft` bits, which is not negative.
fn shift_left(arg: VarBit<'_>, shft: i32) -> NewVarBit {
    debug_assert!(shft >= 0);
    let mut result = NewVarBit::new(arg.bit_len());

    // If all the bits are shifted out, the result is an all-zero string.
    if shft >= arg.bit_len() {
        return result;
    }

    let byte_shift = (shft / BITS_PER_BYTE) as usize;
    let ishift = (shft % BITS_PER_BYTE) as u32;
    let p = &arg.bits()[byte_shift..];
    let r = result.bits();

    if ishift == 0 {
        r[..p.len()].copy_from_slice(p);
    } else {
        for (i, &byte) in p.iter().enumerate() {
            r[i] = byte << ishift;
            if let Some(next) = p.get(i + 1) {
                r[i] |= next >> (BITS_PER_BYTE as u32 - ishift);
            }
        }
    }

    // The unused bits are zero already.
    result
}

/// `arg` shifted to the right by `shft` bits, which is not negative.
fn shift_right(arg: VarBit<'_>, shft: i32) -> NewVarBit {
    debug_assert!(shft >= 0);
    let mut result = NewVarBit::new(arg.bit_len());

    // If all the bits are shifted out, the result is an all-zero string.
    if shft >= arg.bit_len() {
        return result;
    }

    let byte_shift = (shft / BITS_PER_BYTE) as usize;
    let ishift = (shft % BITS_PER_BYTE) as u32;
    // The first `byte_shift` bytes of the result stay 0.
    let r = &mut result.bits()[byte_shift..];

    if ishift == 0 {
        let len = r.len();
        r.copy_from_slice(&arg.bits()[..len]);
    } else {
        // The low bits of a byte go to the high bits of the next byte.
        let mut carry = 0;
        for (r, &p) in r.iter_mut().zip(arg.bits()) {
            *r = carry | (p >> ishift);
            carry = p << (BITS_PER_BYTE as u32 - ishift);
        }
    }

    // The shift can have moved 1's into the unused bits.
    result.pad();
    result
}

/// The code that `bitfromint4` and `bitfromint8` have in common: the bit
/// string of `typmod` bits of the integer `a`, which has `srcbits` bits.
/// The last bit of the string is the lowest bit of the integer. A longer
/// string starts with copies of the sign bit, and a shorter string does not
/// have the high bits.
fn bit_from_int(a: i64, srcbits: i32, mut typmod: i32) -> NewVarBit {
    if typmod <= 0 || typmod > VARBITMAXLEN {
        // The default length of bit.
        typmod = 1;
    }

    let mut result = NewVarBit::new(typmod);
    let mut r = result.bits().iter_mut();
    let mut store = |byte: u8| *r.next().expect("the result has room for the byte") = byte;
    let mut destbitsleft = typmod;
    // Drop the input bits that do not fit.
    let srcbitsleft = srcbits.min(destbitsleft);

    // Fill the excess bytes of the output with the sign.
    while destbitsleft >= srcbitsleft + 8 {
        store(if a < 0 { BITMASK } else { 0 });
        destbitsleft -= 8;
    }
    // Store the first fractional byte.
    if destbitsleft > srcbitsleft {
        let mut val = (a >> (destbitsleft - 8)) as u32;
        if a < 0 {
            val |= u32::MAX << (srcbitsleft + 8 - destbitsleft);
        }
        store(val as u8);
        destbitsleft -= 8;
    }
    // Now srcbitsleft and destbitsleft are the same. Store the whole bytes.
    while destbitsleft >= 8 {
        store((a >> (destbitsleft - 8)) as u8);
        destbitsleft -= 8;
    }
    // Store the last fractional byte.
    if destbitsleft > 0 {
        store((a << (8 - destbitsleft)) as u8);
    }

    result
}

/// The index of the byte that holds bit `n` of `arg`, and the mask of the
/// bit in that byte.
fn bit_at(arg: VarBit<'_>, n: i32) -> Result<(usize, u8)> {
    let bitlen = arg.bit_len();
    if n < 0 || n >= bitlen {
        return Err(ereport(
            ERRCODE_ARRAY_SUBSCRIPT_ERROR,
            format!("bit index {n} out of valid range (0..{})", bitlen - 1),
        ));
    }
    let byte_no = (n / BITS_PER_BYTE) as usize;
    let bit_no = BITS_PER_BYTE - 1 - n % BITS_PER_BYTE;
    Ok((byte_no, 1 << bit_no))
}

fn length_mismatch(bitlen: i32, typmod: i32) -> LimboError {
    ereport(
        ERRCODE_STRING_DATA_LENGTH_MISMATCH,
        format!("bit string length {bitlen} does not match type bit({typmod})"),
    )
}

fn too_long(typmod: i32) -> LimboError {
    ereport(
        ERRCODE_STRING_DATA_RIGHT_TRUNCATION,
        format!("bit string too long for type bit varying({typmod})"),
    )
}

fn length_exceeds_the_maximum() -> LimboError {
    ereport(
        ERRCODE_PROGRAM_LIMIT_EXCEEDED,
        format!("bit string length exceeds the maximum allowed ({VARBITMAXLEN})"),
    )
}

fn negative_substring_length() -> LimboError {
    ereport(
        ERRCODE_SUBSTRING_ERROR,
        "negative substring length not allowed",
    )
}

/// A bit string that a function builds: the bytes of the stored form. All
/// its bits are zero at first.
struct NewVarBit {
    blob: Vec<u8>,
}

impl NewVarBit {
    fn new(bit_len: i32) -> Self {
        let mut blob = vec![0; VARBITHDRSZ + varbit_bytes(bit_len)];
        blob[..VARBITHDRSZ].copy_from_slice(&bit_len.to_be_bytes());
        Self { blob }
    }

    /// The bytes that hold the bits.
    fn bits(&mut self) -> &mut [u8] {
        &mut self.blob[VARBITHDRSZ..]
    }

    fn as_varbit(&self) -> VarBit<'_> {
        let (header, bits) = self
            .blob
            .split_first_chunk::<VARBITHDRSZ>()
            .expect("the blob starts with the count of bits");
        VarBit {
            bit_len: i32::from_be_bytes(*header),
            bits,
        }
    }

    /// `VARBIT_PAD`: sets the unused bits of the last byte to zero.
    fn pad(&mut self) {
        let pad = self.as_varbit().pad();
        if pad > 0 {
            let last = self.blob.last_mut().expect("unused bits are in a byte");
            *last &= BITMASK << pad;
        }
    }

    fn into_datum(self) -> Value {
        debug_assert!(self.as_varbit().is_correctly_padded());
        datum::blob(self.blob)
    }
}

impl VarBit<'_> {
    /// `VARBIT_CORRECTLY_PADDED`: whether the unused bits of the last byte
    /// are zero.
    fn is_correctly_padded(&self) -> bool {
        let pad = self.pad();
        pad == 0
            || self
                .bits
                .last()
                .is_some_and(|last| (last & !(BITMASK << pad)) == 0)
    }

    /// `VARBITPAD`: the count of unused bits in the last byte.
    fn pad(&self) -> u32 {
        (self.bits.len() * BITS_PER_BYTE as usize) as u32 - self.bit_len as u32
    }
}

/// `VARBITBYTES` of a bit string of `bit_len` bits.
fn varbit_bytes(bit_len: i32) -> usize {
    assert!(
        (0..=VARBITMAXLEN).contains(&bit_len),
        "{bit_len} is not a length of a bit string"
    );
    // The largest length plus 7 fits in an i32, and plus 8 does not.
    ((bit_len + (BITS_PER_BYTE - 1)) / BITS_PER_BYTE) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::arrayutils::tests::{refused_typmod_arrays, typmod_array};
    use crate::functions::tests::{call, error_of, i, int32, run};

    /// The `varbit` of a string of binary digits.
    fn bits(text: &str) -> Value {
        run("varbit_in", &[datum::cstring(text), i(0), i(-1)])
    }

    /// The binary digits of a bit string.
    fn out(value: Value) -> String {
        datum::get_text(&run("varbit_out", &[value])).to_string()
    }

    fn int(text: &str) -> Value {
        i(text.parse::<i64>().unwrap())
    }

    /// The text of psql for a boolean.
    fn boolean(value: Value) -> &'static str {
        if datum::get_bool(&value) {
            "t"
        } else {
            "f"
        }
    }

    /// The bytes of the `bytea` whose text is `hex`, as psql shows it.
    fn bytea(hex: &str) -> Value {
        let hex = hex.strip_prefix("\\x").unwrap();
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect();
        datum::bytea(bytes)
    }

    /// The rows of a result of psql in the unaligned format.
    fn rows(table: &str) -> impl Iterator<Item = Vec<&str>> {
        table
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|line| line.split('|').collect())
    }

    fn error(code: &'static str, message: &str) -> (&'static str, String) {
        (code, message.to_string())
    }

    #[test]
    fn stored_form() {
        let value = bits("101010101");
        let varbit = get_varbit(&value);
        assert_eq!(varbit.bit_len(), 9);
        assert_eq!(varbit.bits(), [0xAA, 0x80]);
        assert_eq!(varbit_datum(9, &[0xAA, 0x80]), value);
        assert_eq!(get_varbit(&bits("")).bits(), [0u8; 0]);
    }

    #[test]
    fn input_and_output() {
        // select bit_in(text, 0, typmod)
        let bit = "
            |-1|
            1|-1|1
            0101|-1|0101
            b0101|-1|0101
            B11110000|-1|11110000
            x1F|-1|00011111
            Xa5c|-1|101001011100
            b|-1|
            x|-1|
            101101101|9|101101101
            xF|4|1111
            1|0|1
            xaBcDeF0123456789|-1|1010101111001101111011110000000100100011010001010110011110001001
        ";
        for row in rows(bit) {
            let value = run("bit_in", &[datum::cstring(row[0]), i(0), int(row[1])]);
            assert_eq!(out(value.clone()), row[2], "{row:?}");
            assert_eq!(datum::get_text(&run("bit_out", &[value])), row[2]);
        }
        // select varbit_in(text, 0, typmod)
        let varbit = "
            |-1|
            0101|-1|0101
            x1F|-1|00011111
            101|5|101
            10101|5|10101
            B1|0|1
            X|3|
            b0011|4|0011
            XfF|8|11111111
        ";
        for row in rows(varbit) {
            let value = run("varbit_in", &[datum::cstring(row[0]), i(0), int(row[1])]);
            assert_eq!(out(value), row[2], "{row:?}");
        }
    }

    #[test]
    fn input_errors() {
        let bit_in =
            |text: &str, typmod: i32| error_of("bit_in", &[datum::cstring(text), i(0), i(typmod)]);
        let not_binary =
            |digit: &str| error("22P02", &format!("\"{digit}\" is not a valid binary digit"));
        let not_hex = |digit: &str| {
            error(
                "22P02",
                &format!("\"{digit}\" is not a valid hexadecimal digit"),
            )
        };
        let mismatch = |bitlen: i32, typmod: i32| {
            error(
                "22026",
                &format!("bit string length {bitlen} does not match type bit({typmod})"),
            )
        };
        assert_eq!(bit_in("102", -1), not_binary("2"));
        assert_eq!(bit_in("1é0", -1), not_binary("é"));
        assert_eq!(bit_in("xfg", -1), not_hex("g"));
        assert_eq!(bit_in("x1é", -1), not_hex("é"));
        assert_eq!(bit_in("101", 4), mismatch(3, 4));
        assert_eq!(bit_in("x1", 5), mismatch(4, 5));
        assert_eq!(bit_in(" 101", -1), not_binary(" "));
        assert_eq!(bit_in("bb1", -1), not_binary("b"));
        assert_eq!(bit_in("0x1", -1), not_binary("x"));
        // The length is checked before the digits.
        assert_eq!(bit_in("12", 1), mismatch(2, 1));
        assert_eq!(bit_in("1 ", -1), not_binary(" "));
        assert_eq!(bit_in("", 1), mismatch(0, 1));

        let varbit_in = |text: &str, typmod: i32| {
            error_of("varbit_in", &[datum::cstring(text), i(0), i(typmod)])
        };
        let too_long = |typmod: i32| {
            error(
                "22001",
                &format!("bit string too long for type bit varying({typmod})"),
            )
        };
        assert_eq!(varbit_in("101010", 5), too_long(5));
        assert_eq!(varbit_in("x1f", 7), too_long(7));
        assert_eq!(varbit_in("1a", -1), not_binary("a"));
        assert_eq!(varbit_in("xZ", -1), not_hex("Z"));
        assert_eq!(varbit_in("123", 2), too_long(2));
        assert_eq!(varbit_in("1€", -1), not_binary("€"));
    }

    #[test]
    fn binary_output_and_input() {
        // select a, varbit_send(a), bit_send(a)
        let table = r"
            |\x00000000|\x00000000
            1|\x0000000180|\x0000000180
            101010101|\x00000009aa80|\x00000009aa80
            11111111|\x00000008ff|\x00000008ff
            000000001|\x000000090080|\x000000090080
            11011110101011011011111011101111|\x00000020deadbeef|\x00000020deadbeef
        ";
        for row in rows(table) {
            assert_eq!(
                run("varbit_send", &[bits(row[0])]),
                bytea(row[1]),
                "{row:?}"
            );
            assert_eq!(run("bit_send", &[bits(row[0])]), bytea(row[2]), "{row:?}");
            let received = run("varbit_recv", &[bytea(row[1]), i(0), i(-1)]);
            assert_eq!(out(received), row[0]);
            let received = run("bit_recv", &[bytea(row[2]), i(0), i(-1)]);
            assert_eq!(out(received), row[0]);
        }

        // The function, the bytes of a COPY in the binary format, the type
        // modifier of the column, and the value that COPY stored.
        let received = "
            varbit_recv|00000009aa80|-1|101010101
            varbit_recv|00000009aaff|-1|101010101
            varbit_recv|00000000|-1|
            varbit_recv|00000005f8|5|11111
            varbit_recv|00000003ff|5|111
            bit_recv|00000005ff|5|11111
        ";
        for row in rows(received) {
            let bytes = bytea(&format!("\\x{}", row[1]));
            let value = run(row[0], &[bytes, i(0), int(row[2])]);
            assert_eq!(out(value), row[3], "{row:?}");
        }
        let errors = "
            varbit_recv|ffffffff|-1|22P03|invalid length in external bit string
            varbit_recv|7ffffff9|-1|22P03|invalid length in external bit string
            varbit_recv|7ffffff8|-1|08P01|insufficient data left in message
            varbit_recv|00000009aa|-1|08P01|insufficient data left in message
            varbit_recv|0000|-1|08P01|insufficient data left in message
            varbit_recv||-1|08P01|insufficient data left in message
            varbit_recv|00000006fc|5|22001|bit string too long for type bit varying(5)
            bit_recv|00000003e0|5|22026|bit string length 3 does not match type bit(5)
            bit_recv|00000006fc|5|22026|bit string length 6 does not match type bit(5)
            bit_recv|ffffffff|5|22P03|invalid length in external bit string
            bit_recv|00000005|5|08P01|insufficient data left in message
        ";
        for row in rows(errors) {
            let bytes = bytea(&format!("\\x{}", row[1]));
            assert_eq!(
                error_of(row[0], &[bytes, i(0), int(row[2])]),
                (row[3], row[4].to_string()),
                "{row:?}"
            );
        }
    }

    #[test]
    fn length_casts() {
        // select a, len, "bit"(a, len, true)
        let table = "
            10101|-1|10101
            1010101011|-1|1010101011
            1111111111|-1|1111111111
            |-1|
            10101|0|10101
            1010101011|0|1010101011
            1111111111|0|1111111111
            |0|
            10101|1|1
            1010101011|1|1
            1111111111|1|1
            |1|0
            10101|3|101
            1010101011|3|101
            1111111111|3|111
            |3|000
            10101|5|10101
            1010101011|5|10101
            1111111111|5|11111
            |5|00000
            10101|8|10101000
            1010101011|8|10101010
            1111111111|8|11111111
            |8|00000000
            10101|9|101010000
            1010101011|9|101010101
            1111111111|9|111111111
            |9|000000000
            10101|10|1010100000
            1010101011|10|1010101011
            1111111111|10|1111111111
            |10|0000000000
            10101|16|1010100000000000
            1010101011|16|1010101011000000
            1111111111|16|1111111111000000
            |16|0000000000000000
            10101|17|10101000000000000
            1010101011|17|10101010110000000
            1111111111|17|11111111110000000
            |17|00000000000000000
        ";
        for row in rows(table) {
            let result = run("bit", &[bits(row[0]), int(row[1]), datum::bool(true)]);
            assert_eq!(out(result), row[2], "{row:?}");
        }
        // select a, len, varbit(a, len, true)
        let table = "
            10101|-1|10101
            1010101011|-1|1010101011
            1111111111|-1|1111111111
            |-1|
            10101|0|10101
            1010101011|0|1010101011
            1111111111|0|1111111111
            |0|
            10101|1|1
            1010101011|1|1
            1111111111|1|1
            |1|
            10101|3|101
            1010101011|3|101
            1111111111|3|111
            |3|
            10101|5|10101
            1010101011|5|10101
            1111111111|5|11111
            |5|
            10101|8|10101
            1010101011|8|10101010
            1111111111|8|11111111
            |8|
            10101|9|10101
            1010101011|9|101010101
            1111111111|9|111111111
            |9|
            10101|10|10101
            1010101011|10|1010101011
            1111111111|10|1111111111
            |10|
            10101|16|10101
            1010101011|16|1010101011
            1111111111|16|1111111111
            |16|
            10101|17|10101
            1010101011|17|1010101011
            1111111111|17|1111111111
            |17|
        ";
        for row in rows(table) {
            let result = run("varbit", &[bits(row[0]), int(row[1]), datum::bool(true)]);
            assert_eq!(out(result), row[2], "{row:?}");
        }

        // The implicit casts.
        let implicit =
            |symbol: &str, len: i32| call(symbol, &[bits("10101"), i(len), datum::bool(false)]);
        for len in [5, 0, -1] {
            assert_eq!(out(implicit("bit", len).unwrap()), "10101");
        }
        for len in [9, 5, 0, -7] {
            assert_eq!(out(implicit("varbit", len).unwrap()), "10101");
        }
        // A length that no bit string can have is not a type modifier.
        let run3 = |symbol: &str, len: i32, explicit: bool| {
            out(run(symbol, &[bits("101"), i(len), datum::bool(explicit)]))
        };
        assert_eq!(run3("bit", i32::MAX, true), "101");
        assert_eq!(run3("bit", VARBITMAXLEN + 1, false), "101");
        assert_eq!(run3("varbit", i32::MAX, false), "101");

        let implicit =
            |symbol: &str, len: i32| error_of(symbol, &[bits("10101"), i(len), datum::bool(false)]);
        assert_eq!(
            implicit("bit", 3),
            error("22026", "bit string length 5 does not match type bit(3)")
        );
        assert_eq!(
            implicit("bit", 8),
            error("22026", "bit string length 5 does not match type bit(8)")
        );
        assert_eq!(
            implicit("varbit", 3),
            error("22001", "bit string too long for type bit varying(3)")
        );
    }

    #[test]
    fn type_modifiers() {
        let typmodout = |symbol: &str, typmod: i32| run(symbol, &[i(typmod)]);
        assert_eq!(typmodout("bittypmodout", 5), datum::cstring("(5)"));
        assert_eq!(typmodout("bittypmodout", -1), datum::cstring(""));
        assert_eq!(typmodout("bittypmodout", 0), datum::cstring("(0)"));
        assert_eq!(
            typmodout("varbittypmodout", 83886080),
            datum::cstring("(83886080)")
        );
        assert_eq!(typmodout("varbittypmodout", -5), datum::cstring(""));
        assert_eq!(typmodout("varbittypmodout", 1), datum::cstring("(1)"));

        // select bittypmodin('{5}') and so on.
        let typmod = |symbol: &str, text: &str| int32(run(symbol, &[typmod_array(text)]));
        assert_eq!(typmod("bittypmodin", "5"), 5);
        assert_eq!(typmod("bittypmodin", "83886080"), 83886080);
        assert_eq!(typmod("varbittypmodin", "1"), 1);
        assert_eq!(typmod("varbittypmodin", "83886080"), 83886080);
        let typmodin = |symbol: &str, text: &str| error_of(symbol, &[typmod_array(text)]);
        assert_eq!(
            typmodin("bittypmodin", "0"),
            error("22023", "length for type bit must be at least 1")
        );
        assert_eq!(
            typmodin("bittypmodin", "-3"),
            error("22023", "length for type bit must be at least 1")
        );
        assert_eq!(
            typmodin("bittypmodin", "83886081"),
            error("22023", "length for type bit cannot exceed 83886080")
        );
        assert_eq!(
            typmodin("bittypmodin", "1,2"),
            error("22023", "invalid type modifier")
        );
        assert_eq!(
            typmodin("varbittypmodin", "0"),
            error("22023", "length for type varbit must be at least 1")
        );
        assert_eq!(
            typmodin("varbittypmodin", "83886081"),
            error("22023", "length for type varbit cannot exceed 83886080")
        );
        assert_eq!(
            typmodin("varbittypmodin", "1,2"),
            error("22023", "invalid type modifier")
        );
        // The errors of `ArrayGetIntegerTypmods`.
        for symbol in ["bittypmodin", "varbittypmodin"] {
            assert_eq!(
                typmodin(symbol, ""),
                error("2202E", "typmod array must be one-dimensional")
            );
            for (array, expected) in refused_typmod_arrays() {
                assert_eq!(error_of(symbol, &[array]), expected);
            }
        }
    }

    #[test]
    fn comparisons() {
        // select a, b, sign(bitcmp(a, b)), biteq(a, b), bitne(a, b),
        // bitlt(a, b), bitle(a, b), bitgt(a, b), bitge(a, b)
        let table = "
            ||0|t|f|f|t|f|t
            |0|-1|f|t|t|t|f|f
            0|1|-1|f|t|t|t|f|f
            1|0|1|f|t|f|f|t|t
            0|00|-1|f|t|t|t|f|f
            00|0|1|f|t|f|f|t|t
            1|01|1|f|t|f|f|t|t
            10|1|1|f|t|f|f|t|t
            11111111|00000000|1|f|t|f|f|t|t
            0000000011111111|0000000100000000|-1|f|t|t|t|f|f
            101|101|0|t|f|f|t|f|t
            1010|101|1|f|t|f|f|t|t
            00000000|000000000|-1|f|t|t|t|f|f
            000000001|00000000|1|f|t|f|f|t|t
            1111111100000001|11111111000000001|1|f|t|f|f|t|t
            1111111100000001|1111111100000001|0|t|f|f|t|f|t
            0111111111111111|1000000000000000|-1|f|t|t|t|f|f
        ";
        for row in rows(table) {
            let compare = |symbol: &str| run(symbol, &[bits(row[0]), bits(row[1])]);
            assert_eq!(compare("bitcmp"), int(row[2]), "{row:?}");
            assert_eq!(boolean(compare("biteq")), row[3], "{row:?}");
            assert_eq!(boolean(compare("bitne")), row[4], "{row:?}");
            assert_eq!(boolean(compare("bitlt")), row[5], "{row:?}");
            assert_eq!(boolean(compare("bitle")), row[6], "{row:?}");
            assert_eq!(boolean(compare("bitgt")), row[7], "{row:?}");
            assert_eq!(boolean(compare("bitge")), row[8], "{row:?}");
        }
    }

    #[test]
    fn concatenation() {
        // select a, b, bitcat(a, b)
        let table = "
            ||
            101||101
            |101|101
            101|11|10111
            10101010|1111|101010101111
            1|0000000011111111|10000000011111111
            1010101|1|10101011
            1010101|11|101010111
            111|000001111100000|111000001111100000
            1111000011110000|1010101010101010|11110000111100001010101010101010
            1111111|111111111|1111111111111111
            0|1111111111111111|01111111111111111
        ";
        for row in rows(table) {
            let result = run("bitcat", &[bits(row[0]), bits(row[1])]);
            assert_eq!(out(result), row[2], "{row:?}");
        }
    }

    #[test]
    fn substring() {
        // select s, l, substring(B'0101011100110', s, l)
        let table = "
            -2147483648|0|
            -2147483648|1|
            -2147483648|3|
            -2147483648|8|
            -2147483648|9|
            -2147483648|100|
            -2147483648|2147483647|
            -3|0|
            -3|1|
            -3|3|
            -3|8|0101
            -3|9|01010
            -3|100|0101011100110
            -3|2147483647|0101011100110
            0|0|
            0|1|
            0|3|01
            0|8|0101011
            0|9|01010111
            0|100|0101011100110
            0|2147483647|0101011100110
            1|0|
            1|1|0
            1|3|010
            1|8|01010111
            1|9|010101110
            1|100|0101011100110
            1|2147483647|0101011100110
            2|0|
            2|1|1
            2|3|101
            2|8|10101110
            2|9|101011100
            2|100|101011100110
            2|2147483647|101011100110
            8|0|
            8|1|1
            8|3|100
            8|8|100110
            8|9|100110
            8|100|100110
            8|2147483647|100110
            9|0|
            9|1|0
            9|3|001
            9|8|00110
            9|9|00110
            9|100|00110
            9|2147483647|00110
            10|0|
            10|1|0
            10|3|011
            10|8|0110
            10|9|0110
            10|100|0110
            10|2147483647|0110
            13|0|
            13|1|0
            13|3|0
            13|8|0
            13|9|0
            13|100|0
            13|2147483647|0
            14|0|
            14|1|
            14|3|
            14|8|
            14|9|
            14|100|
            14|2147483647|
            20|0|
            20|1|
            20|3|
            20|8|
            20|9|
            20|100|
            20|2147483647|
            2147483647|0|
            2147483647|1|
            2147483647|3|
            2147483647|8|
            2147483647|9|
            2147483647|100|
            2147483647|2147483647|
        ";
        for row in rows(table) {
            let result = run(
                "bitsubstr",
                &[bits("0101011100110"), int(row[0]), int(row[1])],
            );
            assert_eq!(out(result), row[2], "{row:?}");
        }
        // select s, l, substring(B'1100101011110001', s, l)
        let table = "
            1|4|1100
            1|5|11001
            1|8|11001010
            1|12|110010101111
            1|16|1100101011110001
            5|4|1010
            5|5|10101
            5|8|10101111
            5|12|101011110001
            5|16|101011110001
            9|4|1111
            9|5|11110
            9|8|11110001
            9|12|11110001
            9|16|11110001
            12|4|1000
            12|5|10001
            12|8|10001
            12|12|10001
            12|16|10001
        ";
        for row in rows(table) {
            let result = run(
                "bitsubstr",
                &[bits("1100101011110001"), int(row[0]), int(row[1])],
            );
            assert_eq!(out(result), row[2], "{row:?}");
        }
        // select s, substring(B'0101011100110', s)
        let table = "
            -2147483648|0101011100110
            -3|0101011100110
            0|0101011100110
            1|0101011100110
            2|101011100110
            8|100110
            9|00110
            10|0110
            13|0
            14|
            20|
            2147483647|
        ";
        for row in rows(table) {
            let result = run("bitsubstr_no_len", &[bits("0101011100110"), int(row[0])]);
            assert_eq!(out(result), row[1], "{row:?}");
        }

        for start in [2, 20] {
            assert_eq!(
                error_of("bitsubstr", &[bits("0101011100110"), i(start), i(-1)]),
                error("22011", "negative substring length not allowed")
            );
        }
    }

    #[test]
    fn overlay() {
        // select sp, sl, overlay(B'0101011100', B'001', sp, sl)
        let table = "
            2|3|0001011100
            1|0|0010101011100
            1|10|001
            11|0|0101011100001
            20|3|0101011100001
            3|-1|01001101011100
            5|100|0101001
            10|-20|0101011100010101011100
            2147483647|0|0101011100001
            1|2147483646|001
            9|1|010101110010
            4|-3|0100010101011100
            3|5|01001100
        ";
        let args = |sp: i32, sl: i32| [bits("0101011100"), bits("001"), i(sp), i(sl)];
        for row in rows(table) {
            let (sp, sl) = (row[0].parse().unwrap(), row[1].parse().unwrap());
            assert_eq!(out(run("bitoverlay", &args(sp, sl))), row[2], "{row:?}");
        }
        let negative = error("22011", "negative substring length not allowed");
        let out_of_range = error("22003", "integer out of range");
        assert_eq!(error_of("bitoverlay", &args(2, i32::MAX)), out_of_range);
        assert_eq!(error_of("bitoverlay", &args(0, 1)), negative);
        assert_eq!(error_of("bitoverlay", &args(-1, 1)), negative);
        assert_eq!(error_of("bitoverlay", &args(i32::MIN, -1)), negative);
        assert_eq!(error_of("bitoverlay", &args(i32::MAX, 1)), out_of_range);

        // select sp, overlay(B'0101011100', B'001', sp)
        let table = "
            1|0011011100
            2|0001011100
            8|0101011001
            9|01010111001
            10|010101110001
            11|0101011100001
            50|0101011100001
            2147483644|0101011100001
        ";
        let args = |sp: i32| [bits("0101011100"), bits("001"), i(sp)];
        for row in rows(table) {
            let sp = row[0].parse().unwrap();
            assert_eq!(out(run("bitoverlay_no_len", &args(sp))), row[1], "{row:?}");
        }
        assert_eq!(error_of("bitoverlay_no_len", &args(0)), negative);
        assert_eq!(
            error_of("bitoverlay_no_len", &args(2147483645)),
            out_of_range
        );
    }

    #[test]
    fn counts_and_lengths() {
        // select a, bit_count(a), length(a), octet_length(a)
        let table = "
            |0|0|0
            0101011100|5|10|2
            1111111111|10|10|2
            1|1|1|1
            0|0|1|1
            1111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111|136|136|17
            11111111|8|8|1
            111111111|9|9|2
        ";
        for row in rows(table) {
            assert_eq!(run("bit_bit_count", &[bits(row[0])]), int(row[1]));
            assert_eq!(run("bitlength", &[bits(row[0])]), int(row[2]));
            assert_eq!(run("bitoctetlength", &[bits(row[0])]), int(row[3]));
        }
    }

    #[test]
    fn logic() {
        // select a, b, bitand(a, b), bitor(a, b), bitxor(a, b), bitnot(a)
        let table = "
            0101|0011|0001|0111|0110|1010
            |||||
            010101010101|001100110011|000100010001|011101110111|011001100110|101010101010
            11111111|00000000|00000000|11111111|11111111|00000000
            010101010|111111111|010101010|111111111|101010101|101010101
            1111111111111111|1010101010101010|1010101010101010|1111111111111111|0101010101010101|0000000000000000
        ";
        for row in rows(table) {
            let run2 = |symbol: &str| out(run(symbol, &[bits(row[0]), bits(row[1])]));
            assert_eq!(run2("bit_and"), row[2], "{row:?}");
            assert_eq!(run2("bit_or"), row[3], "{row:?}");
            assert_eq!(run2("bitxor"), row[4], "{row:?}");
            assert_eq!(out(run("bitnot", &[bits(row[0])])), row[5], "{row:?}");
        }
        for (symbol, name) in [("bit_and", "AND"), ("bit_or", "OR"), ("bitxor", "XOR")] {
            assert_eq!(
                error_of(symbol, &[bits("01"), bits("011")]),
                error(
                    "22026",
                    &format!("cannot {name} bit strings of different sizes")
                )
            );
        }
        assert_eq!(out(run("bitnot", &[bits("")])), "");
        assert_eq!(out(run("bitnot", &[bits("00000000")])), "11111111");
    }

    #[test]
    fn shifts() {
        // select n, bitshiftleft(B'1101100000', n),
        // bitshiftright(B'1101100000', n),
        // bitshiftleft(B'1100110011110001', n),
        // bitshiftright(B'1100110011110001', n), bitshiftleft(B'', n),
        // bitshiftright(B'1', n)
        let table = "
            0|1101100000|1101100000|1100110011110001|1100110011110001||1
            1|1011000000|0110110000|1001100111100010|0110011001111000||0
            3|1100000000|0001101100|0110011110001000|0001100110011110||0
            4|1000000000|0000110110|1100111100010000|0000110011001111||0
            7|0000000000|0000000110|0111100010000000|0000000110011001||0
            8|0000000000|0000000011|1111000100000000|0000000011001100||0
            9|0000000000|0000000001|1110001000000000|0000000001100110||0
            10|0000000000|0000000000|1100010000000000|0000000000110011||0
            11|0000000000|0000000000|1000100000000000|0000000000011001||0
            15|0000000000|0000000000|1000000000000000|0000000000000001||0
            16|0000000000|0000000000|0000000000000000|0000000000000000||0
            17|0000000000|0000000000|0000000000000000|0000000000000000||0
            -1|0110110000|1011000000|0110011001111000|1001100111100010||0
            -4|0000110110|1000000000|0000110011001111|1100111100010000||0
            -8|0000000011|0000000000|0000000011001100|1111000100000000||0
            -9|0000000001|0000000000|0000000001100110|1110001000000000||0
            -10|0000000000|0000000000|0000000000110011|1100010000000000||0
            -11|0000000000|0000000000|0000000000011001|1000100000000000||0
            -16|0000000000|0000000000|0000000000000000|0000000000000000||0
            2147483647|0000000000|0000000000|0000000000000000|0000000000000000||0
            -2147483648|0000000000|0000000000|0000000000000000|0000000000000000||0
            -2147483647|0000000000|0000000000|0000000000000000|0000000000000000||0
            -2147483641|0000000000|0000000000|0000000000000000|0000000000000000||0
            -2147483640|0000000000|0000000000|0000000000000000|0000000000000000||0
        ";
        for row in rows(table) {
            let shift = |symbol: &str, arg: &str| out(run(symbol, &[bits(arg), int(row[0])]));
            assert_eq!(shift("bitshiftleft", "1101100000"), row[1], "{row:?}");
            assert_eq!(shift("bitshiftright", "1101100000"), row[2], "{row:?}");
            assert_eq!(shift("bitshiftleft", "1100110011110001"), row[3], "{row:?}");
            assert_eq!(
                shift("bitshiftright", "1100110011110001"),
                row[4],
                "{row:?}"
            );
            assert_eq!(shift("bitshiftleft", ""), row[5], "{row:?}");
            assert_eq!(shift("bitshiftright", "1"), row[6], "{row:?}");
        }
    }

    #[test]
    fn casts_from_integers() {
        // select n, t, "bit"(n::int4, t)
        let table = "
            -2147483648|-1|0
            -2147483648|0|0
            -2147483648|1|0
            -2147483648|3|000
            -2147483648|8|00000000
            -2147483648|9|000000000
            -2147483648|31|0000000000000000000000000000000
            -2147483648|32|10000000000000000000000000000000
            -2147483648|33|110000000000000000000000000000000
            -2147483648|39|111111110000000000000000000000000000000
            -2147483648|40|1111111110000000000000000000000000000000
            -2147483648|41|11111111110000000000000000000000000000000
            -2147483648|64|1111111111111111111111111111111110000000000000000000000000000000
            -2147483648|70|1111111111111111111111111111111111111110000000000000000000000000000000
            -123456789|-1|1
            -123456789|0|1
            -123456789|1|1
            -123456789|3|011
            -123456789|8|11101011
            -123456789|9|011101011
            -123456789|31|1111000101001000011001011101011
            -123456789|32|11111000101001000011001011101011
            -123456789|33|111111000101001000011001011101011
            -123456789|39|111111111111000101001000011001011101011
            -123456789|40|1111111111111000101001000011001011101011
            -123456789|41|11111111111111000101001000011001011101011
            -123456789|64|1111111111111111111111111111111111111000101001000011001011101011
            -123456789|70|1111111111111111111111111111111111111111111000101001000011001011101011
            -256|-1|0
            -256|0|0
            -256|1|0
            -256|3|000
            -256|8|00000000
            -256|9|100000000
            -256|31|1111111111111111111111100000000
            -256|32|11111111111111111111111100000000
            -256|33|111111111111111111111111100000000
            -256|39|111111111111111111111111111111100000000
            -256|40|1111111111111111111111111111111100000000
            -256|41|11111111111111111111111111111111100000000
            -256|64|1111111111111111111111111111111111111111111111111111111100000000
            -256|70|1111111111111111111111111111111111111111111111111111111111111100000000
            -1|-1|1
            -1|0|1
            -1|1|1
            -1|3|111
            -1|8|11111111
            -1|9|111111111
            -1|31|1111111111111111111111111111111
            -1|32|11111111111111111111111111111111
            -1|33|111111111111111111111111111111111
            -1|39|111111111111111111111111111111111111111
            -1|40|1111111111111111111111111111111111111111
            -1|41|11111111111111111111111111111111111111111
            -1|64|1111111111111111111111111111111111111111111111111111111111111111
            -1|70|1111111111111111111111111111111111111111111111111111111111111111111111
            0|-1|0
            0|0|0
            0|1|0
            0|3|000
            0|8|00000000
            0|9|000000000
            0|31|0000000000000000000000000000000
            0|32|00000000000000000000000000000000
            0|33|000000000000000000000000000000000
            0|39|000000000000000000000000000000000000000
            0|40|0000000000000000000000000000000000000000
            0|41|00000000000000000000000000000000000000000
            0|64|0000000000000000000000000000000000000000000000000000000000000000
            0|70|0000000000000000000000000000000000000000000000000000000000000000000000
            1|-1|1
            1|0|1
            1|1|1
            1|3|001
            1|8|00000001
            1|9|000000001
            1|31|0000000000000000000000000000001
            1|32|00000000000000000000000000000001
            1|33|000000000000000000000000000000001
            1|39|000000000000000000000000000000000000001
            1|40|0000000000000000000000000000000000000001
            1|41|00000000000000000000000000000000000000001
            1|64|0000000000000000000000000000000000000000000000000000000000000001
            1|70|0000000000000000000000000000000000000000000000000000000000000000000001
            5|-1|1
            5|0|1
            5|1|1
            5|3|101
            5|8|00000101
            5|9|000000101
            5|31|0000000000000000000000000000101
            5|32|00000000000000000000000000000101
            5|33|000000000000000000000000000000101
            5|39|000000000000000000000000000000000000101
            5|40|0000000000000000000000000000000000000101
            5|41|00000000000000000000000000000000000000101
            5|64|0000000000000000000000000000000000000000000000000000000000000101
            5|70|0000000000000000000000000000000000000000000000000000000000000000000101
            255|-1|1
            255|0|1
            255|1|1
            255|3|111
            255|8|11111111
            255|9|011111111
            255|31|0000000000000000000000011111111
            255|32|00000000000000000000000011111111
            255|33|000000000000000000000000011111111
            255|39|000000000000000000000000000000011111111
            255|40|0000000000000000000000000000000011111111
            255|41|00000000000000000000000000000000011111111
            255|64|0000000000000000000000000000000000000000000000000000000011111111
            255|70|0000000000000000000000000000000000000000000000000000000000000011111111
            256|-1|0
            256|0|0
            256|1|0
            256|3|000
            256|8|00000000
            256|9|100000000
            256|31|0000000000000000000000100000000
            256|32|00000000000000000000000100000000
            256|33|000000000000000000000000100000000
            256|39|000000000000000000000000000000100000000
            256|40|0000000000000000000000000000000100000000
            256|41|00000000000000000000000000000000100000000
            256|64|0000000000000000000000000000000000000000000000000000000100000000
            256|70|0000000000000000000000000000000000000000000000000000000000000100000000
            123456789|-1|1
            123456789|0|1
            123456789|1|1
            123456789|3|101
            123456789|8|00010101
            123456789|9|100010101
            123456789|31|0000111010110111100110100010101
            123456789|32|00000111010110111100110100010101
            123456789|33|000000111010110111100110100010101
            123456789|39|000000000000111010110111100110100010101
            123456789|40|0000000000000111010110111100110100010101
            123456789|41|00000000000000111010110111100110100010101
            123456789|64|0000000000000000000000000000000000000111010110111100110100010101
            123456789|70|0000000000000000000000000000000000000000000111010110111100110100010101
            2147483647|-1|1
            2147483647|0|1
            2147483647|1|1
            2147483647|3|111
            2147483647|8|11111111
            2147483647|9|111111111
            2147483647|31|1111111111111111111111111111111
            2147483647|32|01111111111111111111111111111111
            2147483647|33|001111111111111111111111111111111
            2147483647|39|000000001111111111111111111111111111111
            2147483647|40|0000000001111111111111111111111111111111
            2147483647|41|00000000001111111111111111111111111111111
            2147483647|64|0000000000000000000000000000000001111111111111111111111111111111
            2147483647|70|0000000000000000000000000000000000000001111111111111111111111111111111
        ";
        for row in rows(table) {
            let result = run("bitfromint4", &[int(row[0]), int(row[1])]);
            assert_eq!(out(result), row[2], "{row:?}");
        }
        // select n, t, "bit"(n::int8, t)
        let table = "
            -9223372036854775808|-1|0
            -9223372036854775808|0|0
            -9223372036854775808|1|0
            -9223372036854775808|7|0000000
            -9223372036854775808|8|00000000
            -9223372036854775808|9|000000000
            -9223372036854775808|63|000000000000000000000000000000000000000000000000000000000000000
            -9223372036854775808|64|1000000000000000000000000000000000000000000000000000000000000000
            -9223372036854775808|65|11000000000000000000000000000000000000000000000000000000000000000
            -9223372036854775808|71|11111111000000000000000000000000000000000000000000000000000000000000000
            -9223372036854775808|72|111111111000000000000000000000000000000000000000000000000000000000000000
            -9223372036854775808|73|1111111111000000000000000000000000000000000000000000000000000000000000000
            -9223372036854775808|100|1111111111111111111111111111111111111000000000000000000000000000000000000000000000000000000000000000
            -1234567890123456789|-1|1
            -1234567890123456789|0|1
            -1234567890123456789|1|1
            -1234567890123456789|7|1101011
            -1234567890123456789|8|11101011
            -1234567890123456789|9|011101011
            -1234567890123456789|63|110111011011101111011110000101110000010000101100111111011101011
            -1234567890123456789|64|1110111011011101111011110000101110000010000101100111111011101011
            -1234567890123456789|65|11110111011011101111011110000101110000010000101100111111011101011
            -1234567890123456789|71|11111111110111011011101111011110000101110000010000101100111111011101011
            -1234567890123456789|72|111111111110111011011101111011110000101110000010000101100111111011101011
            -1234567890123456789|73|1111111111110111011011101111011110000101110000010000101100111111011101011
            -1234567890123456789|100|1111111111111111111111111111111111111110111011011101111011110000101110000010000101100111111011101011
            -1|-1|1
            -1|0|1
            -1|1|1
            -1|7|1111111
            -1|8|11111111
            -1|9|111111111
            -1|63|111111111111111111111111111111111111111111111111111111111111111
            -1|64|1111111111111111111111111111111111111111111111111111111111111111
            -1|65|11111111111111111111111111111111111111111111111111111111111111111
            -1|71|11111111111111111111111111111111111111111111111111111111111111111111111
            -1|72|111111111111111111111111111111111111111111111111111111111111111111111111
            -1|73|1111111111111111111111111111111111111111111111111111111111111111111111111
            -1|100|1111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111
            0|-1|0
            0|0|0
            0|1|0
            0|7|0000000
            0|8|00000000
            0|9|000000000
            0|63|000000000000000000000000000000000000000000000000000000000000000
            0|64|0000000000000000000000000000000000000000000000000000000000000000
            0|65|00000000000000000000000000000000000000000000000000000000000000000
            0|71|00000000000000000000000000000000000000000000000000000000000000000000000
            0|72|000000000000000000000000000000000000000000000000000000000000000000000000
            0|73|0000000000000000000000000000000000000000000000000000000000000000000000000
            0|100|0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000
            1|-1|1
            1|0|1
            1|1|1
            1|7|0000001
            1|8|00000001
            1|9|000000001
            1|63|000000000000000000000000000000000000000000000000000000000000001
            1|64|0000000000000000000000000000000000000000000000000000000000000001
            1|65|00000000000000000000000000000000000000000000000000000000000000001
            1|71|00000000000000000000000000000000000000000000000000000000000000000000001
            1|72|000000000000000000000000000000000000000000000000000000000000000000000001
            1|73|0000000000000000000000000000000000000000000000000000000000000000000000001
            1|100|0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001
            255|-1|1
            255|0|1
            255|1|1
            255|7|1111111
            255|8|11111111
            255|9|011111111
            255|63|000000000000000000000000000000000000000000000000000000011111111
            255|64|0000000000000000000000000000000000000000000000000000000011111111
            255|65|00000000000000000000000000000000000000000000000000000000011111111
            255|71|00000000000000000000000000000000000000000000000000000000000000011111111
            255|72|000000000000000000000000000000000000000000000000000000000000000011111111
            255|73|0000000000000000000000000000000000000000000000000000000000000000011111111
            255|100|0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000011111111
            1234567890123456789|-1|1
            1234567890123456789|0|1
            1234567890123456789|1|1
            1234567890123456789|7|0010101
            1234567890123456789|8|00010101
            1234567890123456789|9|100010101
            1234567890123456789|63|001000100100010000100001111010001111101111010011000000100010101
            1234567890123456789|64|0001000100100010000100001111010001111101111010011000000100010101
            1234567890123456789|65|00001000100100010000100001111010001111101111010011000000100010101
            1234567890123456789|71|00000000001000100100010000100001111010001111101111010011000000100010101
            1234567890123456789|72|000000000001000100100010000100001111010001111101111010011000000100010101
            1234567890123456789|73|0000000000001000100100010000100001111010001111101111010011000000100010101
            1234567890123456789|100|0000000000000000000000000000000000000001000100100010000100001111010001111101111010011000000100010101
            9223372036854775807|-1|1
            9223372036854775807|0|1
            9223372036854775807|1|1
            9223372036854775807|7|1111111
            9223372036854775807|8|11111111
            9223372036854775807|9|111111111
            9223372036854775807|63|111111111111111111111111111111111111111111111111111111111111111
            9223372036854775807|64|0111111111111111111111111111111111111111111111111111111111111111
            9223372036854775807|65|00111111111111111111111111111111111111111111111111111111111111111
            9223372036854775807|71|00000000111111111111111111111111111111111111111111111111111111111111111
            9223372036854775807|72|000000000111111111111111111111111111111111111111111111111111111111111111
            9223372036854775807|73|0000000000111111111111111111111111111111111111111111111111111111111111111
            9223372036854775807|100|0000000000000000000000000000000000000111111111111111111111111111111111111111111111111111111111111111
        ";
        for row in rows(table) {
            let result = run("bitfromint8", &[int(row[0]), int(row[1])]);
            assert_eq!(out(result), row[2], "{row:?}");
        }
    }

    #[test]
    fn cast_from_an_integer_to_an_impossible_length_gives_one_bit() {
        let from = |symbol: &str, a: i64, typmod: i32| out(run(symbol, &[i(a), i(typmod)]));
        assert_eq!(from("bitfromint4", 5, i32::MAX), "1");
        assert_eq!(from("bitfromint4", 4, VARBITMAXLEN + 1), "0");
        assert_eq!(from("bitfromint8", 5, i32::MAX), "1");
        assert_eq!(from("bitfromint8", -2, VARBITMAXLEN + 1), "0");
    }

    #[test]
    fn casts_to_integers() {
        // select b, int4(b)
        let table = "
            |0
            1|1
            101|5
            11111111111111111111111111111111|-1
            10000000000000000000000000000000|-2147483648
            01111111111111111111111111111111|2147483647
            1111111111111111111111111111111|2147483647
            100000000|256
            0001001000110100010101100111|19088743
            1111111111|1023
        ";
        for row in rows(table) {
            assert_eq!(run("bittoint4", &[bits(row[0])]), int(row[1]), "{row:?}");
        }
        assert_eq!(
            error_of("bittoint4", &[bits("000000000000000000000000000000001")]),
            error("22003", "integer out of range")
        );
        // select b, int8(b)
        let table = "
            |0
            1|1
            101|5
            1111111111111111111111111111111111111111111111111111111111111111|-1
            1000000000000000000000000000000000000000000000000000000000000000|-9223372036854775808
            111111111111111111111111111111111111111111111111111111111111111|9223372036854775807
            100000000000000000000000000000000|4294967296
            000100100011010001010110011110001001101010111100110111101111|81985529216486895
            1111111111|1023
        ";
        for row in rows(table) {
            assert_eq!(run("bittoint8", &[bits(row[0])]), int(row[1]), "{row:?}");
        }
        assert_eq!(
            error_of("bittoint8", &[bits(&format!("{}1", "0".repeat(64)))]),
            error("22003", "bigint out of range")
        );
    }

    #[test]
    fn position() {
        // select s, sub, position(sub in s)
        let table = "
            ||0
            |0|0
            |0000000000000001|0
            |000000001|0
            |00000001|0
            |0000000100000001|0
            |00000001000000010|0
            |01|0
            |0111|0
            |01111111|0
            |011111111|0
            |1|0
            |10|0
            |101|0
            |1010101|0
            |1111111|0
            |11111111|0
            |111111111|0
            0||1
            0|0|1
            0|0000000000000001|0
            0|000000001|0
            0|00000001|0
            0|0000000100000001|0
            0|00000001000000010|0
            0|01|0
            0|0111|0
            0|01111111|0
            0|011111111|0
            0|1|0
            0|10|0
            0|101|0
            0|1010101|0
            0|1111111|0
            0|11111111|0
            0|111111111|0
            00000000000000000||1
            00000000000000000|0|1
            00000000000000000|0000000000000001|0
            00000000000000000|000000001|0
            00000000000000000|00000001|0
            00000000000000000|0000000100000001|0
            00000000000000000|00000001000000010|0
            00000000000000000|01|0
            00000000000000000|0111|0
            00000000000000000|01111111|0
            00000000000000000|011111111|0
            00000000000000000|1|0
            00000000000000000|10|0
            00000000000000000|101|0
            00000000000000000|1010101|0
            00000000000000000|1111111|0
            00000000000000000|11111111|0
            00000000000000000|111111111|0
            0000000000000001||1
            0000000000000001|0|1
            0000000000000001|0000000000000001|1
            0000000000000001|000000001|8
            0000000000000001|00000001|9
            0000000000000001|0000000100000001|0
            0000000000000001|00000001000000010|0
            0000000000000001|01|15
            0000000000000001|0111|0
            0000000000000001|01111111|0
            0000000000000001|011111111|0
            0000000000000001|1|16
            0000000000000001|10|0
            0000000000000001|101|0
            0000000000000001|1010101|0
            0000000000000001|1111111|0
            0000000000000001|11111111|0
            0000000000000001|111111111|0
            000000011111111||1
            000000011111111|0|1
            000000011111111|0000000000000001|0
            000000011111111|000000001|0
            000000011111111|00000001|1
            000000011111111|0000000100000001|0
            000000011111111|00000001000000010|0
            000000011111111|01|7
            000000011111111|0111|7
            000000011111111|01111111|7
            000000011111111|011111111|7
            000000011111111|1|8
            000000011111111|10|0
            000000011111111|101|0
            000000011111111|1010101|0
            000000011111111|1111111|8
            000000011111111|11111111|8
            000000011111111|111111111|0
            0000000111111111||1
            0000000111111111|0|1
            0000000111111111|0000000000000001|0
            0000000111111111|000000001|0
            0000000111111111|00000001|1
            0000000111111111|0000000100000001|0
            0000000111111111|00000001000000010|0
            0000000111111111|01|7
            0000000111111111|0111|7
            0000000111111111|01111111|7
            0000000111111111|011111111|7
            0000000111111111|1|8
            0000000111111111|10|0
            0000000111111111|101|0
            0000000111111111|1010101|0
            0000000111111111|1111111|8
            0000000111111111|11111111|8
            0000000111111111|111111111|8
            010101010101010101||1
            010101010101010101|0|1
            010101010101010101|0000000000000001|0
            010101010101010101|000000001|0
            010101010101010101|00000001|0
            010101010101010101|0000000100000001|0
            010101010101010101|00000001000000010|0
            010101010101010101|01|1
            010101010101010101|0111|0
            010101010101010101|01111111|0
            010101010101010101|011111111|0
            010101010101010101|1|2
            010101010101010101|10|2
            010101010101010101|101|2
            010101010101010101|1010101|2
            010101010101010101|1111111|0
            010101010101010101|11111111|0
            010101010101010101|111111111|0
            1||1
            1|0|0
            1|0000000000000001|0
            1|000000001|0
            1|00000001|0
            1|0000000100000001|0
            1|00000001000000010|0
            1|01|0
            1|0111|0
            1|01111111|0
            1|011111111|0
            1|1|1
            1|10|0
            1|101|0
            1|1010101|0
            1|1111111|0
            1|11111111|0
            1|111111111|0
            10000000100000001||1
            10000000100000001|0|2
            10000000100000001|0000000000000001|0
            10000000100000001|000000001|0
            10000000100000001|00000001|2
            10000000100000001|0000000100000001|2
            10000000100000001|00000001000000010|0
            10000000100000001|01|8
            10000000100000001|0111|0
            10000000100000001|01111111|0
            10000000100000001|011111111|0
            10000000100000001|1|1
            10000000100000001|10|1
            10000000100000001|101|0
            10000000100000001|1010101|0
            10000000100000001|1111111|0
            10000000100000001|11111111|0
            10000000100000001|111111111|0
            110||1
            110|0|3
            110|0000000000000001|0
            110|000000001|0
            110|00000001|0
            110|0000000100000001|0
            110|00000001000000010|0
            110|01|0
            110|0111|0
            110|01111111|0
            110|011111111|0
            110|1|1
            110|10|2
            110|101|0
            110|1010101|0
            110|1111111|0
            110|11111111|0
            110|111111111|0
            11111111||1
            11111111|0|0
            11111111|0000000000000001|0
            11111111|000000001|0
            11111111|00000001|0
            11111111|0000000100000001|0
            11111111|00000001000000010|0
            11111111|01|0
            11111111|0111|0
            11111111|01111111|0
            11111111|011111111|0
            11111111|1|1
            11111111|10|0
            11111111|101|0
            11111111|1010101|0
            11111111|1111111|1
            11111111|11111111|1
            11111111|111111111|0
            1111111101111111||1
            1111111101111111|0|9
            1111111101111111|0000000000000001|0
            1111111101111111|000000001|0
            1111111101111111|00000001|0
            1111111101111111|0000000100000001|0
            1111111101111111|00000001000000010|0
            1111111101111111|01|9
            1111111101111111|0111|9
            1111111101111111|01111111|9
            1111111101111111|011111111|0
            1111111101111111|1|1
            1111111101111111|10|8
            1111111101111111|101|8
            1111111101111111|1010101|0
            1111111101111111|1111111|1
            1111111101111111|11111111|1
            1111111101111111|111111111|0
        ";
        for row in rows(table) {
            let result = run("bitposition", &[bits(row[0]), bits(row[1])]);
            assert_eq!(result, int(row[2]), "{row:?}");
        }
    }

    #[test]
    fn get_bit_and_set_bit() {
        // select n, get_bit(B'0101011000100101', n),
        // set_bit(B'0101011000100101', n, 0),
        // set_bit(B'0101011000100101', n, 1)
        let table = "
            0|0|0101011000100101|1101011000100101
            1|1|0001011000100101|0101011000100101
            6|1|0101010000100101|0101011000100101
            7|0|0101011000100101|0101011100100101
            8|0|0101011000100101|0101011010100101
            9|0|0101011000100101|0101011001100101
            14|0|0101011000100101|0101011000100111
            15|1|0101011000100100|0101011000100101
        ";
        let arg = || bits("0101011000100101");
        for row in rows(table) {
            let n = || int(row[0]);
            assert_eq!(run("bitgetbit", &[arg(), n()]), int(row[1]), "{row:?}");
            assert_eq!(out(run("bitsetbit", &[arg(), n(), i(0)])), row[2]);
            assert_eq!(out(run("bitsetbit", &[arg(), n(), i(1)])), row[3]);
        }
        assert_eq!(int32(run("bitgetbit", &[bits("010"), i(2)])), 0);
        assert_eq!(out(run("bitsetbit", &[bits("010"), i(2), i(1)])), "011");
        assert_eq!(out(run("bitsetbit", &[bits("010"), i(1), i(0)])), "000");

        let index = |n: i32, last: i32| {
            error(
                "2202E",
                &format!("bit index {n} out of valid range (0..{last})"),
            )
        };
        let new_bit = error("22023", "new bit must be 0 or 1");
        let get = |arg: &str, n: i32| error_of("bitgetbit", &[bits(arg), i(n)]);
        assert_eq!(get("010", 3), index(3, 2));
        assert_eq!(get("010", -1), index(-1, 2));
        assert_eq!(get("", 0), index(0, -1));
        let set = |arg: &str, n: i32, bit: i32| error_of("bitsetbit", &[bits(arg), i(n), i(bit)]);
        assert_eq!(set("010", 3, 1), index(3, 2));
        assert_eq!(set("010", -1, 0), index(-1, 2));
        assert_eq!(set("010", 1, 2), new_bit);
        assert_eq!(set("010", 1, -1), new_bit);
        // The index is checked before the new bit.
        assert_eq!(set("010", 5, 2), index(5, 2));
        assert_eq!(set("", 0, 1), index(0, -1));
    }
}
