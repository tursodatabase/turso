//! Ports of `src/backend/utils/adt/char.c`: the functions of `"char"`, the
//! type of one byte.
//!
//! The comparisons take the byte as unsigned. The casts from and to `int4`
//! take it as signed. PostgreSQL does the same.

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE};
use crate::functions::pqformat::pq_getmsgbyte;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    charin, charout, charrecv, charsend, chareq, charne, charlt, charle, chargt, charge, chartoi4,
    i4tochar, text_char, char_text,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// Accepts the texts that `charout` writes. Of other text with more than
/// one byte it takes the first byte and drops the rest, as PostgreSQL does
/// for old dumps.
fn charin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::char(from_text(call.cstring(0).as_bytes())))
}

/// The forms are: the empty text for the byte 0, the ASCII character for a
/// byte up to 127, and a backslash and three octal digits for a byte above.
fn charout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(to_text(call.char(0))))
}

/// The binary form is the byte.
fn charrecv(call: &Call<'_>) -> Result<Value> {
    Ok(datum::char(pq_getmsgbyte(call.bytea(0))?))
}

fn charsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(vec![call.char(0)]))
}

fn chareq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.char(0) == call.char(1)))
}

fn charne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.char(0) != call.char(1)))
}

fn charlt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.char(0) < call.char(1)))
}

fn charle(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.char(0) <= call.char(1)))
}

fn chargt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.char(0) > call.char(1)))
}

fn charge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.char(0) >= call.char(1)))
}

/// The cast from `"char"` to `int4`: the byte as a signed number.
fn chartoi4(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(i32::from(call.char(0) as i8)))
}

/// The cast from `int4` to `"char"`: the signed number as a byte.
fn i4tochar(call: &Call<'_>) -> Result<Value> {
    let arg1 = call.int32(0);
    let result = i8::try_from(arg1)
        .map_err(|_| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "\"char\" out of range"))?;
    Ok(datum::char(result as u8))
}

/// The cast from `text` to `"char"`, with the rules of `charin`.
fn text_char(call: &Call<'_>) -> Result<Value> {
    Ok(datum::char(from_text(call.text(0).as_bytes())))
}

/// The cast from `"char"` to `text`, with the rules of `charout`.
fn char_text(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(to_text(call.char(0))))
}

/// The byte that the text `ch` gives: the byte of a backslash and three
/// octal digits, or else the first byte of the text. The empty text gives
/// the byte 0.
///
/// C adds the octal digits in an `int` and keeps the low 8 bits, so `\777`
/// is the byte 255.
fn from_text(ch: &[u8]) -> u8 {
    if let [b'\\', d1 @ b'0'..=b'7', d2 @ b'0'..=b'7', d3 @ b'0'..=b'7'] = ch {
        let digit = |byte: &u8| u32::from(byte - b'0');
        return ((digit(d1) << 6) + (digit(d2) << 3) + digit(d3)) as u8;
    }
    ch.first().copied().unwrap_or(0)
}

/// The text of the byte `ch`. The byte 0 is the empty text: a C string ends
/// at it.
fn to_text(ch: u8) -> String {
    match ch {
        0 => String::new(),
        1..=0x7f => char::from(ch).to_string(),
        _ => format!("\\{}{}{}", ch >> 6, (ch >> 3) & 7, ch & 7),
    }
}

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::{error_of, i, int32, run};
    use turso_core::Value;

    fn text(value: &str) -> Value {
        Value::build_text(value.to_string())
    }

    const TRUE: Value = Value::from_i64(1);
    const FALSE: Value = Value::from_i64(0);

    #[test]
    fn input_takes_an_octal_escape_or_the_first_byte() {
        for (input, byte) in [
            ("a", 0x61),
            ("", 0),
            ("abc", 0x61),
            ("\\101", 0x41),
            ("\\377", 0xff),
            ("\\777", 0xff),
            ("\\400", 0),
            ("é", 0xc3),
            ("\\08", 0x5c),
            ("\\1234", 0x5c),
        ] {
            assert_eq!(run("charin", &[text(input)]), i(byte), "{input:?}");
            assert_eq!(run("text_char", &[text(input)]), i(byte), "{input:?}");
        }
    }

    #[test]
    fn output_escapes_a_byte_above_127() {
        for (byte, output) in [
            (0x61, "a"),
            (0, ""),
            (0x7f, "\u{7f}"),
            (0x80, "\\200"),
            (0xc3, "\\303"),
            (0xff, "\\377"),
        ] {
            assert_eq!(run("charout", &[i(byte)]), text(output), "{byte}");
            assert_eq!(run("char_text", &[i(byte)]), text(output), "{byte}");
        }
    }

    #[test]
    fn casts_from_and_to_int4_take_the_byte_as_signed() {
        for (byte, number) in [(0x61, 97), (0, 0), (0x7f, 127), (0x80, -128), (0xff, -1)] {
            assert_eq!(int32(run("chartoi4", &[i(byte)])), number);
            assert_eq!(run("i4tochar", &[i(number)]), i(byte));
        }
        let out_of_range = ("22003", "\"char\" out of range".to_string());
        assert_eq!(error_of("i4tochar", &[i(128)]), out_of_range);
        assert_eq!(error_of("i4tochar", &[i(-129)]), out_of_range);
    }

    #[test]
    fn binary_form_is_the_byte() {
        assert_eq!(run("charsend", &[i(0x61)]), datum::blob(vec![0x61]));
        assert_eq!(run("charsend", &[i(0xff)]), datum::blob(vec![0xff]));
        assert_eq!(run("charsend", &[i(0)]), datum::blob(vec![0]));
        assert_eq!(run("charrecv", &[datum::blob(vec![0xff])]), i(0xff));
        assert_eq!(
            error_of("charrecv", &[datum::blob(vec![])]),
            ("08P01", "no data left in message".to_string())
        );
    }

    #[test]
    fn comparisons_take_the_byte_as_unsigned() {
        assert_eq!(run("charlt", &[i(0x61), i(0x62)]), TRUE);
        assert_eq!(run("chargt", &[i(0xff), i(0x61)]), TRUE);
        assert_eq!(run("charlt", &[i(0xff), i(0x61)]), FALSE);
        assert_eq!(run("charle", &[i(0x61), i(0x61)]), TRUE);
        assert_eq!(run("charge", &[i(0x61), i(0x62)]), FALSE);
        assert_eq!(run("charne", &[i(0x61), i(0x61)]), FALSE);
        assert_eq!(run("chareq", &[i(0x61), i(0x61)]), TRUE);
    }
}
