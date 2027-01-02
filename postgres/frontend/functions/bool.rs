//! Ports of `src/backend/utils/adt/bool.c`: the functions of `bool`.
//!
//! The state of the aggregates `bool_and`, `bool_or` and `every` in a moving
//! window is [BoolAggState], a state of the type `internal`.

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_INVALID_TEXT_REPRESENTATION};
use crate::functions::hashfn::{
    hash_bytes_uint32, hash_bytes_uint32_extended, hash_datum, hash_extended_datum,
};
use crate::functions::numutils::isspace;
use crate::functions::pqformat::pq_getmsgbyte;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![
    boolin,
    boolout,
    boolrecv,
    boolsend,
    booltext,
    booleq,
    boolne,
    boollt,
    boolgt,
    boolle,
    boolge,
    hashbool,
    hashboolextended,
    booland_statefunc,
    boolor_statefunc,
    bool_accum,
    bool_accum_inv,
    bool_alltrue,
    bool_anytrue,
];

/// `parse_bool`: the boolean that `value` is the text of, or None.
///
/// The texts are `true`, `false`, `yes`, `no`, `on`, `off`, each prefix of
/// one of them that is not a prefix of another, `1` and `0`. The case of a
/// letter does not matter.
pub(crate) fn parse_bool(value: &str) -> Option<bool> {
    parse_bool_with_len(value.as_bytes(), value.len())
}

/// `parse_bool_with_len`: [parse_bool] of the first `len` bytes of `value`.
/// `value` is all of the C string, which can be longer than `len`.
fn parse_bool_with_len(value: &[u8], len: usize) -> Option<bool> {
    let is = |word: &[u8], n: usize| pg_strncasecmp(value, word, n);
    match value.first().copied().unwrap_or(0) {
        b't' | b'T' if is(b"true", len) => Some(true),
        b'f' | b'F' if is(b"false", len) => Some(false),
        b'y' | b'Y' if is(b"yes", len) => Some(true),
        b'n' | b'N' if is(b"no", len) => Some(false),
        // `o` alone is the start of two words.
        b'o' | b'O' if is(b"on", len.max(2)) => Some(true),
        b'o' | b'O' if is(b"off", len.max(2)) => Some(false),
        b'1' if len == 1 => Some(true),
        b'0' if len == 1 => Some(false),
        _ => None,
    }
}

fn boolin(call: &Call<'_>) -> Result<Value> {
    let in_str = call.cstring(0);
    // Skip the spaces at the start and at the end.
    let bytes = in_str.as_bytes();
    let start = bytes
        .iter()
        .position(|&byte| !isspace(byte))
        .unwrap_or(bytes.len());
    let str = &bytes[start..];
    let mut len = str.len();
    while len > 0 && isspace(str[len - 1]) {
        len -= 1;
    }
    match parse_bool_with_len(str, len) {
        Some(result) => Ok(datum::bool(result)),
        None => Err(ereport(
            ERRCODE_INVALID_TEXT_REPRESENTATION,
            format!("invalid input syntax for type boolean: \"{in_str}\""),
        )),
    }
}

fn boolout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(if call.bool(0) { "t" } else { "f" }))
}

/// The binary form is one byte. Each byte that is not zero is true.
fn boolrecv(call: &Call<'_>) -> Result<Value> {
    let ext = pq_getmsgbyte(call.bytea(0))?;
    Ok(datum::bool(ext != 0))
}

fn boolsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(vec![u8::from(call.bool(0))]))
}

/// The cast from `bool` to `text`. It gives the words of the SQL standard,
/// which `boolout` does not.
fn booltext(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(if call.bool(0) { "true" } else { "false" }))
}

fn booleq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bool(0) == call.bool(1)))
}

fn boolne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bool(0) != call.bool(1)))
}

fn boollt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(!call.bool(0) & call.bool(1)))
}

fn boolgt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bool(0) & !call.bool(1)))
}

fn boolle(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bool(0) <= call.bool(1)))
}

fn boolge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bool(0) >= call.bool(1)))
}

fn hashbool(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(u32::from(call.bool(0)))))
}

fn hashboolextended(call: &Call<'_>) -> Result<Value> {
    let seed = call.int64(1) as u64;
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        u32::from(call.bool(0)),
        seed,
    )))
}

/// The transition function of `bool_and` and `every`.
fn booland_statefunc(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bool(0) && call.bool(1)))
}

/// The transition function of `bool_or`.
fn boolor_statefunc(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.bool(0) || call.bool(1)))
}

/// The state of `bool_and`, `bool_or` and `every` as moving aggregates.
#[derive(Default)]
struct BoolAggState {
    /// The number of values that are not NULL.
    aggcount: i64,
    /// The number of values that are true.
    aggtrue: i64,
}

fn bool_accum(call: &Call<'_>) -> Result<Value> {
    let mut state = call.internal_or_insert_with(BoolAggState::default);
    if !call.is_null(1) {
        state.aggcount += 1;
        if call.bool(1) {
            state.aggtrue += 1;
        }
    }
    Ok(Value::Null)
}

fn bool_accum_inv(call: &Call<'_>) -> Result<Value> {
    let mut state = call
        .internal::<BoolAggState>()
        .expect("bool_accum makes the state before bool_accum_inv reads it");
    if !call.is_null(1) {
        state.aggcount -= 1;
        if call.bool(1) {
            state.aggtrue -= 1;
        }
    }
    Ok(datum::state_pointer())
}

fn bool_alltrue(call: &Call<'_>) -> Result<Value> {
    match call.internal::<BoolAggState>() {
        // True when each value that is not NULL is true.
        Some(state) if state.aggcount != 0 => Ok(datum::bool(state.aggtrue == state.aggcount)),
        // No value that is not NULL.
        _ => Ok(Value::Null),
    }
}

fn bool_anytrue(call: &Call<'_>) -> Result<Value> {
    match call.internal::<BoolAggState>() {
        Some(state) if state.aggcount != 0 => Ok(datum::bool(state.aggtrue > 0)),
        _ => Ok(Value::Null),
    }
}

/// `pg_strncasecmp(s1, s2, n) == 0`: whether the first `n` bytes of the C
/// strings `s1` and `s2` are equal when the case of an ASCII letter does not
/// matter. A string ends at its last byte, as at the NUL of C.
///
/// The C function also folds a byte above 127 that `isupper` accepts. No
/// such byte exists in a UTF-8 locale or in the C locale, and the server
/// encoding is always UTF-8.
fn pg_strncasecmp(s1: &[u8], s2: &[u8], n: usize) -> bool {
    for index in 0..n {
        let ch1 = s1.get(index).copied().unwrap_or(0);
        let ch2 = s2.get(index).copied().unwrap_or(0);
        if !ch1.eq_ignore_ascii_case(&ch2) {
            return false;
        }
        if ch1 == 0 {
            break;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use crate::functions::datum;
    use crate::functions::tests::{error_of, i, int32, row_of, run};
    use crate::functions::{implementation, Call, FixedSession, Internal, Site};
    use turso_core::Value;

    fn text(value: &str) -> Value {
        Value::build_text(value.to_string())
    }

    const TRUE: Value = Value::from_i64(1);
    const FALSE: Value = Value::from_i64(0);

    #[test]
    fn input_accepts_the_words_and_their_prefixes() {
        for word in [
            "t",
            "TRUE",
            " tr ",
            "y",
            "yes",
            "YeS",
            "on",
            "1",
            "\t\n\u{b}\u{c}\r true \t",
        ] {
            assert_eq!(run("boolin", &[text(word)]), TRUE, "{word:?}");
        }
        for word in ["f", "fal", "n", "no", "of", "off", "0"] {
            assert_eq!(run("boolin", &[text(word)]), FALSE, "{word:?}");
        }
    }

    #[test]
    fn input_refuses_other_text() {
        for word in [
            "o", "", "  ", "truex", "tru e", "11", "01", "offf", "onn", "yess", "nope", "2", "o n",
        ] {
            assert_eq!(
                error_of("boolin", &[text(word)]),
                (
                    "22P02",
                    format!("invalid input syntax for type boolean: \"{word}\"")
                ),
            );
        }
    }

    #[test]
    fn output_and_the_cast_to_text() {
        assert_eq!(run("boolout", &[TRUE]), text("t"));
        assert_eq!(run("boolout", &[FALSE]), text("f"));
        assert_eq!(run("booltext", &[TRUE]), text("true"));
        assert_eq!(run("booltext", &[FALSE]), text("false"));
    }

    #[test]
    fn binary_form_is_one_byte() {
        assert_eq!(run("boolsend", &[TRUE]), datum::blob(vec![1]));
        assert_eq!(run("boolsend", &[FALSE]), datum::blob(vec![0]));
        assert_eq!(run("boolrecv", &[datum::blob(vec![0])]), FALSE);
        assert_eq!(run("boolrecv", &[datum::blob(vec![2])]), TRUE);
        assert_eq!(
            error_of("boolrecv", &[datum::blob(vec![])]),
            ("08P01", "no data left in message".to_string())
        );
    }

    #[test]
    fn false_is_less_than_true() {
        assert_eq!(run("boollt", &[TRUE, FALSE]), FALSE);
        assert_eq!(run("boollt", &[FALSE, TRUE]), TRUE);
        assert_eq!(run("boolgt", &[TRUE, FALSE]), TRUE);
        assert_eq!(run("boolle", &[TRUE, TRUE]), TRUE);
        assert_eq!(run("boolge", &[FALSE, TRUE]), FALSE);
        assert_eq!(run("boolne", &[TRUE, FALSE]), TRUE);
        assert_eq!(run("booleq", &[TRUE, TRUE]), TRUE);
    }

    #[test]
    fn hash_is_the_hash_of_the_int4() {
        assert_eq!(int32(run("hashbool", &[TRUE])), -1905060026);
        assert_eq!(int32(run("hashbool", &[FALSE])), -272711505);
        assert_eq!(
            run("hashboolextended", &[TRUE, i(42)]),
            i(2207685931686633351_i64)
        );
        assert_eq!(
            run("hashboolextended", &[FALSE, i(0)]),
            i(4154612158245552303_i64)
        );
    }

    #[test]
    fn plain_aggregates() {
        assert_eq!(run("booland_statefunc", &[TRUE, TRUE]), TRUE);
        assert_eq!(run("booland_statefunc", &[TRUE, FALSE]), FALSE);
        assert_eq!(run("boolor_statefunc", &[FALSE, FALSE]), FALSE);
        assert_eq!(run("boolor_statefunc", &[FALSE, TRUE]), TRUE);
    }

    /// `bool_and(x) OVER w` and `bool_or(x) OVER w` for the values true,
    /// false, NULL, true, true and a frame of the row before and the row.
    #[test]
    fn moving_aggregates() {
        let state = RefCell::new(Internal::None);
        let session = FixedSession::default();
        let call = |symbol: &str, args: &[Value]| {
            let row = row_of(symbol);
            let port = implementation(row.oid).unwrap();
            port(&Call::new(&Site::DIRECT, &session, args).in_aggregate(&state)).unwrap()
        };
        // NULL means that the function cannot take the row out.
        let take_out = |value| {
            assert_ne!(call("bool_accum_inv", &[Value::Null, value]), Value::Null);
        };
        let results = || {
            (
                call("bool_alltrue", &[Value::Null]),
                call("bool_anytrue", &[Value::Null]),
            )
        };
        // No transition function made the state.
        assert_eq!(results(), (Value::Null, Value::Null));
        call("bool_accum", &[Value::Null, TRUE]);
        assert_eq!(results(), (TRUE, TRUE));
        call("bool_accum", &[Value::Null, FALSE]);
        assert_eq!(results(), (FALSE, TRUE));
        take_out(TRUE);
        call("bool_accum", &[Value::Null, Value::Null]);
        assert_eq!(results(), (FALSE, FALSE));
        take_out(FALSE);
        // Only a NULL is in the frame.
        assert_eq!(results(), (Value::Null, Value::Null));
        call("bool_accum", &[Value::Null, TRUE]);
        assert_eq!(results(), (TRUE, TRUE));
        take_out(Value::Null);
        call("bool_accum", &[Value::Null, TRUE]);
        assert_eq!(results(), (TRUE, TRUE));
    }
}
