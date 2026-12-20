//! Ports of the functions of pg_proc of `src/backend/utils/mb/mbutils.c`:
//! the names of the encodings, and the conversion of a text between two
//! encodings.
//!
//! The submodule `encnames` is the port of `src/common/encnames.c`, and the
//! submodule `wchar` the port of the verifiers of `src/common/wchar.c`.
//!
//! The encoding of the database is always UTF8. The encoding of the client
//! is the setting `client_encoding` of the session.
//!
//! # Conversions
//!
//! PostgreSQL converts a text with the conversion function of the row of
//! pg_conversion for the two encodings. This module has no port of those
//! functions and of their tables. `pg_convert` gives the result of
//! PostgreSQL when PostgreSQL calls no conversion function: for two equal
//! encodings, for an empty text, and to or from SQL_ASCII. It refuses each
//! other pair of encodings (see `pg_do_encoding_conversion`).

mod encnames;
mod wchar;

use std::borrow::Cow;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::{Oid, PG_CONVERSION};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_CHARACTER_NOT_IN_REPERTOIRE, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_UNDEFINED_FUNCTION,
};
use crate::functions::session::Session;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) use encnames::*;
use wchar::pg_wchar_table;

pub(super) const PORTS: &[Port] = ports![
    pg_convert_to,
    pg_convert_from,
    pg_convert,
    length_in_encoding,
    pg_encoding_max_length_sql,
    getdatabaseencoding,
    pg_client_encoding,
    PG_char_to_encoding,
    PG_encoding_to_char,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `convert_to(text, name)`: the bytes of a text of the database in the
/// encoding with the name of the second argument.
fn pg_convert_to(call: &Call<'_>) -> Result<Value> {
    let string = call.text(0).as_bytes();
    let dest_encoding_name = call.text(1);
    let src_encoding_name = pg_encoding_to_char(get_database_encoding());
    let result = convert(string, src_encoding_name, dest_encoding_name)?;
    Ok(datum::bytea(result.into_owned()))
}

/// `convert_from(bytea, name)`: the text of the database that the bytes
/// are in the encoding with the name of the second argument.
fn pg_convert_from(call: &Call<'_>) -> Result<Value> {
    let string = call.bytea(0);
    let src_encoding_name = call.text(1);
    let dest_encoding_name = pg_encoding_to_char(get_database_encoding());
    let result = convert(string, src_encoding_name, dest_encoding_name)?;
    // `convert` verified the bytes in the encoding of the database, or the
    // text is empty.
    let text = String::from_utf8(result.into_owned()).expect("a text of the database");
    Ok(datum::text(text))
}

/// `convert(bytea, name, name)`: the bytes in the encoding of the third
/// argument of the text that the first argument is in the encoding of the
/// second argument.
fn pg_convert(call: &Call<'_>) -> Result<Value> {
    let result = convert(call.bytea(0), call.text(1), call.text(2))?;
    Ok(datum::bytea(result.into_owned()))
}

/// The body of `pg_convert`, which `pg_convert_to` and `pg_convert_from`
/// also run. A borrowed result is the C code's "no conversion happened".
fn convert<'a>(
    string: &'a [u8],
    src_encoding_name: &str,
    dest_encoding_name: &str,
) -> Result<Cow<'a, [u8]>> {
    let src_encoding = pg_char_to_encoding(src_encoding_name);
    let dest_encoding = pg_char_to_encoding(dest_encoding_name);
    if src_encoding < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("invalid source encoding name \"{src_encoding_name}\""),
        ));
    }
    if dest_encoding < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("invalid destination encoding name \"{dest_encoding_name}\""),
        ));
    }
    // The source must be valid in its encoding.
    pg_verify_mbstr(src_encoding, string)?;
    pg_do_encoding_conversion(string, src_encoding, dest_encoding)
}

/// `length(bytea, name)`: the count of characters of the bytes as a text
/// in the encoding with the name of the second argument. Fails when the
/// bytes are not valid in that encoding.
fn length_in_encoding(call: &Call<'_>) -> Result<Value> {
    let string = call.bytea(0);
    let src_encoding_name = call.text(1);
    let src_encoding = pg_char_to_encoding(src_encoding_name);
    if src_encoding < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("invalid encoding name \"{src_encoding_name}\""),
        ));
    }
    let retval = pg_verify_mbstr_len(src_encoding, string)?;
    Ok(datum::int32(retval))
}

/// `pg_encoding_max_length(int4)`: the most bytes of one character in the
/// encoding with the number of the argument.
fn pg_encoding_max_length_sql(call: &Call<'_>) -> Result<Value> {
    let encoding = call.int32(0);
    if pg_valid_encoding(encoding) {
        Ok(datum::int32(pg_wchar_table(encoding).maxmblen))
    } else {
        Ok(Value::Null)
    }
}

fn getdatabaseencoding(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(pg_encoding_to_char(get_database_encoding())))
}

fn pg_client_encoding(call: &Call<'_>) -> Result<Value> {
    let encoding = pg_get_client_encoding(call.session());
    Ok(datum::text(pg_encoding_to_char(encoding)))
}

// The registry finds a port by the name of its C function, and this one
// has capital letters.
#[allow(non_snake_case)]
fn PG_char_to_encoding(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(pg_char_to_encoding(call.text(0))))
}

#[allow(non_snake_case)]
fn PG_encoding_to_char(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(pg_encoding_to_char(call.int32(0))))
}

/// `GetDatabaseEncoding`: the encoding of the texts of the database.
pub(super) fn get_database_encoding() -> i32 {
    PG_UTF8
}

/// `pg_get_client_encoding`: the encoding of the client of `session`.
///
/// A session with no setting `client_encoding` has the encoding of the
/// database, which is PostgreSQL's value for a client that asks for none.
fn pg_get_client_encoding(session: &dyn Session) -> i32 {
    let Some(name) = session.setting("client_encoding") else {
        return get_database_encoding();
    };
    let encoding = pg_char_to_encoding(&name);
    assert!(
        pg_valid_encoding(encoding),
        "client_encoding is {name:?}, which is not an encoding"
    );
    encoding
}

/// Converts `src` from one encoding to another. A borrowed result is
/// `src`: the two encodings need no conversion.
fn pg_do_encoding_conversion(
    src: &[u8],
    src_encoding: i32,
    dest_encoding: i32,
) -> Result<Cow<'_, [u8]>> {
    // An empty text is valid in each encoding.
    if src.is_empty() {
        return Ok(Cow::Borrowed(src));
    }
    if src_encoding == dest_encoding {
        return Ok(Cow::Borrowed(src));
    }
    // Each text is valid in SQL_ASCII.
    if dest_encoding == PG_SQL_ASCII {
        return Ok(Cow::Borrowed(src));
    }
    if src_encoding == PG_SQL_ASCII {
        // No conversion is possible, but the result must be valid.
        pg_verify_mbstr(dest_encoding, src)?;
        return Ok(Cow::Borrowed(src));
    }
    if find_default_conversion_proc(src_encoding, dest_encoding).is_none() {
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "default conversion function for encoding \"{}\" to \"{}\" does not exist",
                pg_encoding_to_char(src_encoding),
                pg_encoding_to_char(dest_encoding)
            ),
        ));
    }
    // FIXME(pg-encoding): PostgreSQL calls the conversion function of the
    // row of pg_conversion here (`conproc`), which reads the tables of the
    // two encodings. This module has no port of the conversion functions,
    // so it refuses. The ports of the functions of
    // `src/backend/utils/mb/conversion_procs` and a call of `conproc` by
    // oid replace the refusal.
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!(
            "conversion from encoding \"{}\" to \"{}\" is not supported",
            pg_encoding_to_char(src_encoding),
            pg_encoding_to_char(dest_encoding)
        ),
    ))
}

/// `FindDefaultConversionProc`: the conversion function of the default
/// conversion from one encoding to another.
// FIXME(pg-catalog): PostgreSQL searches pg_conversion in each schema of
// the search path, so a default conversion that a user made with CREATE
// DEFAULT CONVERSION also counts. This reads only the built-in rows, which
// are in pg_catalog. A lookup in the pg_conversion of the database
// replaces it.
fn find_default_conversion_proc(for_encoding: i32, to_encoding: i32) -> Option<Oid> {
    PG_CONVERSION
        .iter()
        .find(|row| {
            row.condefault && row.conforencoding == for_encoding && row.contoencoding == to_encoding
        })
        .map(|row| row.conproc)
}

/// `pg_verify_mbstr` with `noError` false: fails when `mbstr` is not a
/// valid text of `encoding`.
fn pg_verify_mbstr(encoding: i32, mbstr: &[u8]) -> Result<()> {
    assert!(pg_valid_encoding(encoding));
    let oklen = (pg_wchar_table(encoding).mbverifystr)(mbstr);
    if oklen != mbstr.len() {
        return Err(report_invalid_encoding(encoding, &mbstr[oklen..]));
    }
    Ok(())
}

/// `pg_verify_mbstr_len` with `noError` false: the count of characters of
/// `mbstr` as a text of `encoding`. Fails when `mbstr` is not a valid
/// text.
fn pg_verify_mbstr_len(encoding: i32, mbstr: &[u8]) -> Result<i32> {
    assert!(pg_valid_encoding(encoding));
    let table = pg_wchar_table(encoding);
    // In an encoding of single bytes, only a zero byte is not valid.
    if table.maxmblen <= 1 {
        return match mbstr.iter().position(|&byte| byte == 0) {
            None => Ok(mbstr.len() as i32),
            Some(nullpos) => Err(report_invalid_encoding(
                encoding,
                &mbstr[nullpos..nullpos + 1],
            )),
        };
    }
    let mut mb_len = 0;
    let mut rest = mbstr;
    while !rest.is_empty() {
        // The fast path for the characters of ASCII.
        if rest[0] & 0x80 == 0 {
            if rest[0] != 0 {
                mb_len += 1;
                rest = &rest[1..];
                continue;
            }
            return Err(report_invalid_encoding(encoding, rest));
        }
        let Some(l) = (table.mbverifychar)(rest) else {
            return Err(report_invalid_encoding(encoding, rest));
        };
        rest = &rest[l..];
        mb_len += 1;
    }
    Ok(mb_len)
}

/// `report_invalid_encoding`: the error for the bytes at the start of
/// `mbstr` that are not a character of `encoding`. `mbstr` is the rest of
/// the text and has one byte or more. The message shows the bytes of one
/// character, but not more than `mbstr` has, and not more than 8.
fn report_invalid_encoding(encoding: i32, mbstr: &[u8]) -> LimboError {
    // `pg_encoding_mblen_or_incomplete`: the length function of GB18030
    // reads two bytes. With one byte, the C code shows all of the rest.
    let incomplete = encoding == PG_GB18030 && mbstr[0] & 0x80 != 0 && mbstr.len() < 2;
    let l = if incomplete {
        usize::MAX
    } else {
        (pg_wchar_table(encoding).mblen)(mbstr)
    };
    let jlimit = l.min(mbstr.len()).min(8);
    let mut buf = String::with_capacity(8 * 5);
    for (j, byte) in mbstr[..jlimit].iter().enumerate() {
        if j > 0 {
            buf.push(' ');
        }
        buf.push_str(&format!("0x{byte:02x}"));
    }
    ereport(
        ERRCODE_CHARACTER_NOT_IN_REPERTOIRE,
        format!(
            "invalid byte sequence for encoding \"{}\": {buf}",
            pg_encoding_to_char(encoding)
        ),
    )
}

#[cfg(test)]
mod tests;
