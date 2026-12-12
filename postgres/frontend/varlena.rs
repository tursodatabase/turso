// Translated from PostgreSQL 18.6, src/backend/utils/adt/varlena.c. See licenses/postgres-license.md.

//! The functions of varlena.c that the frontend runs, found by the `prosrc` of
//! their rows in `pg_proc`.

use crate::proc_functions::ProcFunction;
use turso_core::{LimboError, Result, Value};

pub(crate) fn proc_function(prosrc: &str) -> Option<ProcFunction> {
    Some(match prosrc {
        "textpos" => |a| Ok(Value::from_i64(textpos(text(&a[0])?, text(&a[1])?))),
        "byteapos" => |a| Ok(Value::from_i64(byteapos(bytes(&a[0])?, bytes(&a[1])?))),
        _ => return None,
    })
}

/// The position of the substring `search_str` in `str`, counted in characters
/// from 1, or 0 when it does not occur. The comparison is bytewise, as the
/// collation of the session (C) compares.
///
/// FIXME(pg-locale): `text_position` searches by the collation of the call,
/// which can be nondeterministic. Only the C collation exists here.
fn textpos(str: &str, search_str: &str) -> i64 {
    if search_str.is_empty() {
        return 1;
    }
    if str.len() < search_str.len() {
        return 0;
    }
    match str.find(search_str) {
        Some(byte_index) => str[..byte_index].chars().count() as i64 + 1,
        None => 0,
    }
}

/// The position of the substring `t2` in `t1`, counted in bytes from 1, or 0
/// when it does not occur.
fn byteapos(t1: &[u8], t2: &[u8]) -> i64 {
    if t2.is_empty() {
        return 1;
    }
    if t1.len() < t2.len() {
        return 0;
    }
    t1.windows(t2.len())
        .position(|window| window == t2)
        .map_or(0, |index| index as i64 + 1)
}

fn text(value: &Value) -> Result<&str> {
    match value {
        Value::Text(text) => Ok(text.as_str()),
        other => Err(LimboError::InternalError(format!("{other} is not text"))),
    }
}

fn bytes(value: &Value) -> Result<&[u8]> {
    match value {
        Value::Blob(blob) => Ok(blob.as_slice()),
        other => Err(LimboError::InternalError(format!("{other} is not bytea"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn textpos_counts_characters() {
        assert_eq!(textpos("abc", "b"), 2);
        assert_eq!(textpos("aéb", "b"), 3);
        assert_eq!(textpos("axxxb", "xx"), 2);
        assert_eq!(textpos("ab", "abc"), 0);
        assert_eq!(textpos("abc", ""), 1);
        assert_eq!(textpos("", ""), 1);
    }

    #[test]
    fn byteapos_counts_bytes() {
        assert_eq!(byteapos(b"abc", b"b"), 2);
        assert_eq!(byteapos("aéb".as_bytes(), b"b"), 4);
        assert_eq!(byteapos(b"ab", b"abc"), 0);
        assert_eq!(byteapos(b"abc", b""), 1);
    }
}
