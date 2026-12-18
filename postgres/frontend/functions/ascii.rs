//! Ports of `src/backend/utils/adt/ascii.c`: `to_ascii`.
//!
//! `to_ascii` reads the bytes of its text as characters of LATIN1, LATIN2,
//! LATIN9 or WIN1250 and gives a character of ASCII for each byte. It
//! refuses each other encoding. The encoding of the database is UTF8, so
//! `to_ascii(text)` always fails, and the forms with an encoding read the
//! bytes of the UTF8 text, as PostgreSQL does in a UTF8 database.
//!
//! Not here: `ascii_safe_strlcpy`. It is not a function of pg_proc, and no
//! port calls it.

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_UNDEFINED_OBJECT};
use crate::functions::mbutils::{
    get_database_encoding, pg_char_to_encoding, pg_encoding_to_char, pg_valid_encoding, PG_LATIN1,
    PG_LATIN2, PG_LATIN9, PG_WIN1250,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![to_ascii_encname, to_ascii_enc, to_ascii_default];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `to_ascii(text, name)`: the encoding is the one with the name.
fn to_ascii_encname(call: &Call<'_>) -> Result<Value> {
    let data = call.text(0);
    let encname = call.text(1);
    let enc = pg_char_to_encoding(encname);
    if enc < 0 {
        return Err(ereport(
            ERRCODE_UNDEFINED_OBJECT,
            format!("{encname} is not a valid encoding name"),
        ));
    }
    Ok(datum::text(pg_to_ascii(data.as_bytes(), enc)?))
}

/// `to_ascii(text, int4)`: the encoding is the one with the number.
fn to_ascii_enc(call: &Call<'_>) -> Result<Value> {
    let data = call.text(0);
    let enc = call.int32(1);
    if !pg_valid_encoding(enc) {
        return Err(ereport(
            ERRCODE_UNDEFINED_OBJECT,
            format!("{enc} is not a valid encoding code"),
        ));
    }
    Ok(datum::text(pg_to_ascii(data.as_bytes(), enc)?))
}

/// `to_ascii(text)`: the encoding is that of the database.
fn to_ascii_default(call: &Call<'_>) -> Result<Value> {
    let data = call.text(0);
    let enc = get_database_encoding();
    Ok(datum::text(pg_to_ascii(data.as_bytes(), enc)?))
}

/// The first byte that the table of an encoding has a character for.
const RANGE_128: u8 = 128;
const RANGE_160: u8 = 160;

/// ISO-8859-1, the bytes 160 to 255.
const LATIN1: &[u8] = b"  cL Y  \"Ca  -R     'u .,      ?AAAAAAACEEEEIIII NOOOOOxOUUUUYTBaaaaaaaceeeeiiii nooooo/ouuuuyty";

/// ISO-8859-2, the bytes 160 to 255.
const LATIN2: &[u8] = b" A L LS \"SSTZ-ZZ a,l'ls ,sstz\"zzRAAAALCCCEEEEIIDDNNOOOOxRUUUUYTBraaaalccceeeeiiddnnoooo/ruuuuyt.";

/// ISO-8859-15, the bytes 160 to 255.
const LATIN9: &[u8] = b"  cL YS sCa  -R     Zu .z   EeY?AAAAAAACEEEEIIII NOOOOOxOUUUUYTBaaaaaaaceeeeiiii nooooo/ouuuuyty";

/// Windows CP1250, the bytes 128 to 255.
const WIN1250: &[u8] = b"  ' \"    %S<STZZ `'\"\".--  s>stzz   L A  \"CS  -RZ  ,l'u .,as L\"lzRAAAALCCCEEEEIIDDNNOOOOxRUUUUYTBraaaalccceeeeiiddnnoooo/ruuuuyt ";

/// The ASCII text of the bytes `src`, which are characters of the encoding
/// `enc`. The C function writes over a copy of the text. Each byte gives
/// one byte, so the result has the length of `src`.
fn pg_to_ascii(src: &[u8], enc: i32) -> Result<String> {
    let (ascii, range) = if enc == PG_LATIN1 {
        (LATIN1, RANGE_160)
    } else if enc == PG_LATIN2 {
        (LATIN2, RANGE_160)
    } else if enc == PG_LATIN9 {
        (LATIN9, RANGE_160)
    } else if enc == PG_WIN1250 {
        (WIN1250, RANGE_128)
    } else {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "encoding conversion from {} to ASCII not supported",
                pg_encoding_to_char(enc)
            ),
        ));
    };
    let mut dest = String::with_capacity(src.len());
    for &x in src {
        let byte = if x < 128 {
            x
        } else if x < range {
            // A byte from 128 to `range` is no character.
            b' '
        } else {
            ascii[usize::from(x - range)]
        };
        dest.push(char::from(byte));
    }
    Ok(dest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::{call, i};
    use turso_core::LimboError;

    fn text_of_hex(digits: &str) -> Value {
        let bytes: Vec<u8> = (0..digits.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
            .collect();
        datum::text(String::from_utf8(bytes).unwrap())
    }

    /// The result of a call in the form of the tables here: `OK` and the
    /// text, or the SQLSTATE and the message.
    fn outcome(symbol: &str, args: &[Value]) -> String {
        match call(symbol, args) {
            Ok(value) => format!("OK {}", datum::get_text(&value)),
            Err(LimboError::Dialect(error)) => format!("{} {}", error.code, error.message),
            Err(other) => panic!("{other:?}"),
        }
    }

    /// A table has one ASCII character for each byte from its range to
    /// 255, so the result is a text.
    #[test]
    fn the_tables_have_a_character_for_each_byte() {
        for (table, range) in [
            (LATIN1, RANGE_160),
            (LATIN2, RANGE_160),
            (LATIN9, RANGE_160),
            (WIN1250, RANGE_128),
        ] {
            assert_eq!(table.len(), 256 - usize::from(range));
            assert!(table.is_ascii());
        }
    }

    /// `select to_ascii(convert_from(b, 'UTF8'), name)`: the bytes of the
    /// text, the name, the answer.
    #[test]
    fn with_the_name_of_an_encoding() {
        for (digits, encname, expected) in [
            ("616263", "LATIN1", "OK abc"),
            ("c3a9", "LATIN1", "OK AC"),
            ("c3a9c2a0c3bf", "LATIN1", "OK ACA A?"),
            ("c3a9c2a0c3bf", "latin2", "OK ASA Az"),
            ("c3a9c2a0c3bf", "ISO-8859-15", "OK ACA A?"),
            ("c3a9c2a0c3bfc280c29f", "WIN1250", "OK ACA AzA Az"),
            ("e282ac", "WIN1250", "OK a' "),
            ("e282ac", "LATIN9", "OK a  "),
            (
                "c3a9",
                "UTF8",
                "0A000 encoding conversion from UTF8 to ASCII not supported",
            ),
            (
                "c3a9",
                "LATIN3",
                "0A000 encoding conversion from LATIN3 to ASCII not supported",
            ),
            (
                "61",
                "SQL_ASCII",
                "0A000 encoding conversion from SQL_ASCII to ASCII not supported",
            ),
            ("61", "nope", "42704 nope is not a valid encoding name"),
            ("", "LATIN1", "OK "),
            (
                "",
                "UTF8",
                "0A000 encoding conversion from UTF8 to ASCII not supported",
            ),
            ("f09f9880", "latin1", "OK     "),
            (
                "c2a1c2a2c2a3c2a4c2a5c2a6c2a7c2a8c2a9c2aac2abc2acc2adc2aec2af",
                "LATIN1",
                "OK A AcALA AYA A A\"ACAaA A A-ARA ",
            ),
            (
                "c3a9",
                "KOI8R",
                "0A000 encoding conversion from KOI8R to ASCII not supported",
            ),
            (
                "c3a9",
                "SJIS",
                "0A000 encoding conversion from SJIS to ASCII not supported",
            ),
        ] {
            let args = [text_of_hex(digits), datum::text(encname)];
            assert_eq!(
                outcome("to_ascii_encname", &args),
                expected,
                "{digits} {encname}"
            );
        }
    }

    /// `select to_ascii(convert_from(b, 'UTF8'), n)`.
    #[test]
    fn with_the_number_of_an_encoding() {
        for (digits, enc, expected) in [
            ("c3a9c2a0c3bf", 8, "OK ACA A?"),
            ("c3a9c2a0c3bf", 9, "OK ASA Az"),
            ("c3a9c2a0c3bf", 16, "OK ACA A?"),
            ("c3a9c2a0c3bf", 29, "OK ACA Az"),
            (
                "c3a9",
                6,
                "0A000 encoding conversion from UTF8 to ASCII not supported",
            ),
            (
                "c3a9",
                0,
                "0A000 encoding conversion from SQL_ASCII to ASCII not supported",
            ),
            (
                "c3a9",
                41,
                "0A000 encoding conversion from SHIFT_JIS_2004 to ASCII not supported",
            ),
            ("c3a9", 42, "42704 42 is not a valid encoding code"),
            ("c3a9", -1, "42704 -1 is not a valid encoding code"),
            (
                "c3a9",
                2147483647,
                "42704 2147483647 is not a valid encoding code",
            ),
            (
                "61",
                10,
                "0A000 encoding conversion from LATIN3 to ASCII not supported",
            ),
            (
                "",
                6,
                "0A000 encoding conversion from UTF8 to ASCII not supported",
            ),
            ("", 42, "42704 42 is not a valid encoding code"),
        ] {
            let args = [text_of_hex(digits), i(enc)];
            assert_eq!(outcome("to_ascii_enc", &args), expected, "{digits} {enc}");
        }
    }

    /// `select to_ascii('abc')`, `to_ascii('é')` and `to_ascii('')`.
    #[test]
    fn with_the_encoding_of_the_database() {
        for text in ["abc", "é", ""] {
            assert_eq!(
                outcome("to_ascii_default", &[datum::text(text)]),
                "0A000 encoding conversion from UTF8 to ASCII not supported",
                "{text}"
            );
        }
    }

    /// The text has one character for each first byte that a UTF8 character
    /// can have, and each continuation byte. No UTF8 text has the bytes
    /// 192, 193 and 245 to 255, so the server cannot show their characters.
    #[test]
    fn each_byte_that_a_text_can_have() {
        let text = text_of_hex(
            "c280c281c282c283c284c285c286c287c288c289c28ac28bc28cc28dc28ec28fc290c291c292c293c294c295c296c297c298c299c29ac29bc29cc29dc29ec29fc2a0c2a1c2a2c2a3c2a4c2a5c2a6c2a7c2a8c2a9c2aac2abc2acc2adc2aec2afc2b0c2b1c2b2c2b3c2b4c2b5c2b6c2b7c2b8c2b9c2bac2bbc2bcc2bdc2bec2bfc280c380c480c580c680c780c880c980ca80cb80cc80cd80ce80cf80d080d180d280d380d480d580d680d780d880d980da80db80dc80dd80de80df80e0a080e18080e28080e38080e48080e58080e68080e78080e88080e98080ea8080eb8080ec8080ed8080ee8080ef8080f0908080f1808080f2808080f3808080f4808080",
        );
        for (encname, expected) in [
            ("LATIN1", "A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A AcALA AYA A A\"ACAaA A A-ARA A A A A A'AuA A.A,A A A A A A A?A A A A A C E E E E I I I I   N O O O O O x O U U U U Y T B a  a  a  a  a  a  a  c  e  e  e  e  i  i  i  i      n   o   o   o   "),
            ("LATIN2", "A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A AAA ALA ALASA A\"ASASATAZA-AZAZA AaA,AlA'AlAsA A,AsAsAtAzA\"AzAzA A A L C C C E E E E I I D D N N O O O O x R U U U U Y T B r  a  a  a  a  l  c  c  c  e  e  e  e  i  i  d  d   n   n   o   o   "),
            ("LATIN9", "A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A A AcALA AYASA AsACAaA A A-ARA A A A A AZAuA A.AzA A A AEAeAYA?A A A A A C E E E E I I I I   N O O O O O x O U U U U Y T B a  a  a  a  a  a  a  c  e  e  e  e  i  i  i  i      n   o   o   o   "),
            ("WIN1250", "A A A'A A\"A A A A A%ASA<ASATAZAZA A`A'A\"A\"A.A-A-A A AsA>AsAtAzAzA A A ALA AAA A A\"ACASA A A-ARAZA A A,AlA'AuA A.A,AaAsA ALA\"AlAzA A A L C C C E E E E I I D D N N O O O O x R U U U U Y T B r  a  a  a  a  l  c  c  c  e  e  e  e  i  i  d  d   n   n   o   o   "),
        ] {
            let args = [text.clone(), datum::text(encname)];
            assert_eq!(
                outcome("to_ascii_encname", &args),
                format!("OK {expected}"),
                "{encname}"
            );
        }
    }
}
