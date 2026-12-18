//! Ports of `src/backend/utils/adt/varlena.c`: the functions of `text`,
//! `bytea` and `unknown`.
//!
//! A `text` and an `unknown` are a text value, and a `bytea` is a blob. See
//! [crate::functions::datum]. The argument of a receive function, which has the type
//! `internal` in pg_proc, is a blob: the bytes of the message.
//!
//! A comparison function that returns an `int4` returns -1, 0 or 1.
//! PostgreSQL returns what `memcmp` returns, which is a number that only has
//! the same sign.
//!
//! Not here:
//! - `bttextsortsupport`, `bttext_pattern_sortsupport`, `bytea_sortsupport`:
//!   sort support.
//! - `btvarstrequalimage`: the `equalimage` support function of B-tree.
//! - `string_agg_combine`, `string_agg_serialize`, `string_agg_deserialize`:
//!   only parallel queries use them.
//!
//! Not done:
//! - `pg_column_size`, `pg_column_compression`, `pg_column_toast_chunk_id`:
//!   each tells how PostgreSQL stores a value on disk. A value here has no
//!   varlena header and no TOAST pointer.

mod bytea;
mod format;

use std::cmp::Ordering;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{
    accum_array_result, construct_empty_array, getarg_arraytype, make_array_result,
    scanner_isspace, ArrayBuildState, ArrayElement, ArrayType,
};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_CHARACTER_NOT_IN_REPERTOIRE, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INDETERMINATE_COLLATION, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, ERRCODE_PROGRAM_LIMIT_EXCEEDED, ERRCODE_SUBSTRING_ERROR,
    ERRCODE_SYNTAX_ERROR,
};
use crate::functions::lsyscache::{get_type_io_data, FmgrInfo, IOFuncSelector, TEXTOID};
use crate::functions::pg_locale::unicode_category::{unicode_category, PG_U_UNASSIGNED};
use crate::functions::pg_locale::unicode_norm::{
    unicode_is_normalized_quickcheck, unicode_normalize, UnicodeNormalizationForm,
    UnicodeNormalizationQC,
};
use crate::functions::pg_locale::{
    pg_newlocale_from_collation, pg_strncoll, PgLocale, PG_UNICODE_VERSION,
};
use crate::functions::pqformat::pq_getmsgtext;
use crate::functions::timestamp::downcase_truncate_identifier;
use crate::functions::{ports, set_ports, Port, Rows, SetPort};

use bytea::*;
use format::*;

pub(super) const PORTS: &[Port] = ports![
    byteain,
    byteaout,
    bytearecv,
    byteasend,
    bytea_string_agg_transfn,
    bytea_string_agg_finalfn,
    textin,
    textout,
    textrecv,
    textsend,
    unknownin,
    unknownout,
    unknownrecv,
    unknownsend,
    textlen,
    textoctetlen,
    textcat,
    text_substr,
    text_substr_no_len,
    textoverlay,
    textoverlay_no_len,
    textpos,
    texteq,
    textne,
    text_lt,
    text_le,
    text_gt,
    text_ge,
    text_starts_with,
    bttextcmp,
    text_larger,
    text_smaller,
    nameeqtext,
    texteqname,
    namenetext,
    textnename,
    btnametextcmp,
    bttextnamecmp,
    namelttext,
    nameletext,
    namegttext,
    namegetext,
    textltname,
    textlename,
    textgtname,
    textgename,
    text_pattern_lt,
    text_pattern_le,
    text_pattern_ge,
    text_pattern_gt,
    bttext_pattern_cmp,
    byteaoctetlen,
    byteacat,
    bytea_substr,
    bytea_substr_no_len,
    byteaoverlay,
    byteaoverlay_no_len,
    bytea_bit_count,
    byteapos,
    byteaGetByte,
    byteaGetBit,
    byteaSetByte,
    byteaSetBit,
    bytea_reverse,
    text_name,
    name_text,
    byteaeq,
    byteane,
    bytealt,
    byteale,
    byteagt,
    byteage,
    byteacmp,
    bytea_larger,
    bytea_smaller,
    bytea_int2,
    bytea_int4,
    bytea_int8,
    int2_bytea,
    int4_bytea,
    int8_bytea,
    replace_text,
    split_part,
    text_to_array,
    text_to_array_null,
    array_to_text,
    array_to_text_null,
    to_bin32,
    to_bin64,
    to_oct32,
    to_oct64,
    to_hex32,
    to_hex64,
    string_agg_transfn,
    string_agg_finalfn,
    text_concat,
    text_concat_ws,
    text_left,
    text_right,
    text_reverse,
    text_format,
    text_format_nv,
    unicode_version,
    icu_unicode_version,
    unicode_assigned,
    unicode_normalize_func,
    unicode_is_normalized,
    unistr,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![text_to_table, text_to_table_null];

/// PostgreSQL's `MaxAllocSize`: the most bytes that one value can have.
pub(super) const MAX_ALLOC_SIZE: usize = 0x3fff_ffff;

/// The test of `palloc` for a request of `size` bytes (C's `Size`): a size
/// above `MaxAllocSize` is an error. A port calls it where the C function
/// calls `palloc` with a size that an argument gives, before it makes the
/// value, so that it fails at once as PostgreSQL does.
pub(super) fn palloc(size: u64) -> Result<()> {
    if size > MAX_ALLOC_SIZE as u64 {
        // elog(ERROR) in C, which a user can reach.
        return Err(ereport(
            ERRCODE_INTERNAL_ERROR,
            format!("invalid memory alloc request size {size}"),
        ));
    }
    Ok(())
}

/// PostgreSQL's `NAMEDATALEN`: a `name` has less than this number of bytes.
pub(super) const NAMEDATALEN: usize = 64;

/// `textin(cstring)`.
fn textin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(call.cstring(0)))
}

/// `textout(text)`.
fn textout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.text(0)))
}

/// `textrecv(internal)`.
fn textrecv(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(pq_getmsgtext(call.bytea(0))?))
}

/// `textsend(text)`.
fn textsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.text(0).as_bytes().to_vec()))
}

/// `unknownin(cstring)`.
fn unknownin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.cstring(0)))
}

/// `unknownout(unknown)`.
fn unknownout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.cstring(0)))
}

/// `unknownrecv(internal)`.
fn unknownrecv(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(pq_getmsgtext(call.bytea(0))?))
}

/// `unknownsend(unknown)`.
fn unknownsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.cstring(0).as_bytes().to_vec()))
}

/// `length(text)`: the number of characters.
fn textlen(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(text_length(call.text(0))))
}

/// `octet_length(text)`.
fn textoctetlen(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.text(0).len() as i32))
}

/// `text || text`.
fn textcat(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text([call.text(0), call.text(1)].concat()))
}

/// `substr(text, int4, int4)`.
fn text_substr(call: &Call<'_>) -> Result<Value> {
    let result = text_substring(call.text(0), call.int32(1), call.int32(2), false)?;
    Ok(datum::text(result))
}

/// `substr(text, int4)`.
fn text_substr_no_len(call: &Call<'_>) -> Result<Value> {
    let result = text_substring(call.text(0), call.int32(1), -1, true)?;
    Ok(datum::text(result))
}

/// `overlay(text, text, int4, int4)`.
fn textoverlay(call: &Call<'_>) -> Result<Value> {
    let result = text_overlay(call.text(0), call.text(1), call.int32(2), call.int32(3))?;
    Ok(datum::text(result))
}

/// `overlay(text, text, int4)`: the length is that of the second text.
fn textoverlay_no_len(call: &Call<'_>) -> Result<Value> {
    let t2 = call.text(1);
    let result = text_overlay(call.text(0), t2, call.int32(2), text_length(t2))?;
    Ok(datum::text(result))
}

/// `position(text, text)`: the place of the second text in the first, from
/// 1, or 0.
fn textpos(call: &Call<'_>) -> Result<Value> {
    let result = text_position(call.text(0), call.text(1), call.collation())?;
    Ok(datum::int32(result))
}

/// `text = text`.
fn texteq(call: &Call<'_>) -> Result<Value> {
    let result = text_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(result))
}

/// `text <> text`.
fn textne(call: &Call<'_>) -> Result<Value> {
    let result = text_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(!result))
}

/// The comparisons of two texts that use the order of the collation.
macro_rules! text_comparisons {
    ($($name:ident: $op:tt,)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let result = text_cmp(call.text(0), call.text(1), call.collation())?;
            Ok(datum::bool(result $op Ordering::Equal))
        }
    )*};
}

text_comparisons! {
    text_lt: <,
    text_le: <=,
    text_gt: >,
    text_ge: >=,
}

/// `starts_with(text, text)`.
fn text_starts_with(call: &Call<'_>) -> Result<Value> {
    let collid = call.collation();
    check_collation_set(collid)?;
    let mylocale = pg_newlocale_from_collation(collid)?;
    if !mylocale.deterministic {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "nondeterministic collations are not supported for substring searches",
        ));
    }
    Ok(datum::bool(call.text(0).starts_with(call.text(1))))
}

/// `bttextcmp(text, text)`.
fn bttextcmp(call: &Call<'_>) -> Result<Value> {
    let result = text_cmp(call.text(0), call.text(1), call.collation())?;
    Ok(datum::int32(result as i32))
}

/// `text_larger(text, text)`.
fn text_larger(call: &Call<'_>) -> Result<Value> {
    let result = text_cmp(call.text(0), call.text(1), call.collation())?;
    let larger = if result.is_gt() { 0 } else { 1 };
    Ok(call.datum(larger).clone())
}

/// `text_smaller(text, text)`.
fn text_smaller(call: &Call<'_>) -> Result<Value> {
    let result = text_cmp(call.text(0), call.text(1), call.collation())?;
    let smaller = if result.is_lt() { 0 } else { 1 };
    Ok(call.datum(smaller).clone())
}

/// `name = text`. A `name` and a `text` have the same form, so this is also
/// `text = name`.
fn nameeqtext(call: &Call<'_>) -> Result<Value> {
    let result = name_text_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(result))
}

/// `text = name`.
fn texteqname(call: &Call<'_>) -> Result<Value> {
    nameeqtext(call)
}

/// `name <> text`.
fn namenetext(call: &Call<'_>) -> Result<Value> {
    let result = name_text_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(!result))
}

/// `text <> name`.
fn textnename(call: &Call<'_>) -> Result<Value> {
    namenetext(call)
}

/// `btnametextcmp(name, text)`.
fn btnametextcmp(call: &Call<'_>) -> Result<Value> {
    let result = varstr_cmp(
        call.text(0).as_bytes(),
        call.text(1).as_bytes(),
        call.collation(),
    )?;
    Ok(datum::int32(result as i32))
}

/// `bttextnamecmp(text, name)`.
fn bttextnamecmp(call: &Call<'_>) -> Result<Value> {
    btnametextcmp(call)
}

/// The comparisons of a name and a text in each order, which PostgreSQL
/// writes with `btnametextcmp` and `bttextnamecmp`.
macro_rules! name_text_comparisons {
    ($($name:ident: $op:tt,)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let result = varstr_cmp(
                call.text(0).as_bytes(),
                call.text(1).as_bytes(),
                call.collation(),
            )?;
            Ok(datum::bool(result $op Ordering::Equal))
        }
    )*};
}

name_text_comparisons! {
    namelttext: <,
    nameletext: <=,
    namegttext: >,
    namegetext: >=,
    textltname: <,
    textlename: <=,
    textgtname: >,
    textgename: >=,
}

/// The comparisons of the operator class `text_pattern_ops`, which compare
/// the bytes with any collation.
macro_rules! text_pattern_comparisons {
    ($($name:ident: $op:tt,)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let result = internal_text_pattern_compare(call.text(0), call.text(1));
            Ok(datum::bool(result $op Ordering::Equal))
        }
    )*};
}

text_pattern_comparisons! {
    text_pattern_lt: <,
    text_pattern_le: <=,
    text_pattern_ge: >=,
    text_pattern_gt: >,
}

/// `bttext_pattern_cmp(text, text)`.
fn bttext_pattern_cmp(call: &Call<'_>) -> Result<Value> {
    let result = internal_text_pattern_compare(call.text(0), call.text(1));
    Ok(datum::int32(result as i32))
}

/// The cast of a `text` to a `name`: the text without the bytes after the
/// first 63, and without a part of a character.
fn text_name(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let len = pg_mbcliplen(s, NAMEDATALEN - 1);
    Ok(datum::text(&s[..len]))
}

/// The cast of a `name` to a `text`.
fn name_text(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(call.text(0)))
}

/// `replace(text, text, text)`: the first text with the third in the place
/// of each second.
fn replace_text(call: &Call<'_>) -> Result<Value> {
    let src_text = call.text(0);
    let from_sub_text = call.text(1);
    let to_sub_text = call.text(2);
    if src_text.is_empty() || from_sub_text.is_empty() {
        return Ok(call.datum(0).clone());
    }
    let mut state = TextPositionState::setup(src_text, from_sub_text, call.collation())?;
    if !state.next()? {
        return Ok(call.datum(0).clone());
    }
    let mut str = Vec::new();
    let mut start_ptr = 0;
    loop {
        let curr_ptr = state.match_ptr();
        append_binary_string_info(&mut str, &src_text.as_bytes()[start_ptr..curr_ptr])?;
        append_binary_string_info(&mut str, to_sub_text.as_bytes())?;
        start_ptr = curr_ptr + state.last_match_len;
        if !state.next()? {
            break;
        }
    }
    append_binary_string_info(&mut str, &src_text.as_bytes()[start_ptr..])?;
    Ok(datum::text(text_of_string_info(str)))
}

/// `split_part(text, text, int4)`: the field with the number of the third
/// argument, of the fields that the second argument separates. A negative
/// number counts from the last field.
fn split_part(call: &Call<'_>) -> Result<Value> {
    let inputstring = call.text(0);
    let fldsep = call.text(1);
    let mut fldnum = call.int32(2);
    if fldnum == 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "field position must not be zero",
        ));
    }
    if inputstring.is_empty() {
        return Ok(datum::text(""));
    }
    // With no separator, the text is one field.
    let one_field = |fldnum: i32| {
        if fldnum == 1 || fldnum == -1 {
            datum::text(inputstring)
        } else {
            datum::text("")
        }
    };
    if fldsep.is_empty() {
        return Ok(one_field(fldnum));
    }
    let mut state = TextPositionState::setup(inputstring, fldsep, call.collation())?;
    let mut found = state.next()?;
    if !found {
        return Ok(one_field(fldnum));
    }
    if fldnum < 0 {
        // The first match makes two fields. Each next match adds one.
        let mut numfields = 2;
        while state.next()? {
            numfields += 1;
        }
        if fldnum == -1 {
            let start_ptr = state.match_ptr() + state.last_match_len;
            return Ok(datum::text(&inputstring[start_ptr..]));
        }
        fldnum += numfields + 1;
        if fldnum <= 0 {
            return Ok(datum::text(""));
        }
        state.reset();
        found = state.next()?;
        assert!(found);
    }
    let mut start_ptr = 0;
    let mut end_ptr = state.match_ptr();
    while found && {
        fldnum -= 1;
        fldnum > 0
    } {
        start_ptr = end_ptr + state.last_match_len;
        found = state.next()?;
        if found {
            end_ptr = state.match_ptr();
        }
    }
    let result = if fldnum > 0 {
        // The text has no more separators. The field is the last field, or
        // a field after it.
        if fldnum == 1 {
            &inputstring[start_ptr..]
        } else {
            ""
        }
    } else {
        &inputstring[start_ptr..end_ptr]
    };
    Ok(datum::text(result))
}

/// `string_to_array(text, text)`. The result is NULL when the text is NULL.
fn text_to_array(call: &Call<'_>) -> Result<Value> {
    let mut tstate = SplitTextOutputData {
        astate: None,
        tupstore: None,
    };
    if !split_text(call, &mut tstate)? {
        return Ok(Value::Null);
    }
    match tstate.astate {
        None => Ok(construct_empty_array(TEXTOID)),
        Some(astate) => make_array_result(&astate),
    }
}

/// `string_to_array(text, text, text)`.
fn text_to_array_null(call: &Call<'_>) -> Result<Value> {
    text_to_array(call)
}

/// `string_to_table(text, text)`.
fn text_to_table(call: &Call<'_>) -> Result<Rows> {
    let mut tstate = SplitTextOutputData {
        astate: None,
        tupstore: Some(Vec::new()),
    };
    split_text(call, &mut tstate)?;
    let tupstore = tstate.tupstore.expect("the rows that this function made");
    Ok(Box::new(tupstore.into_iter().map(Ok)))
}

/// `string_to_table(text, text, text)`.
fn text_to_table_null(call: &Call<'_>) -> Result<Rows> {
    text_to_table(call)
}

/// `array_to_string(anyarray, text)`: the texts of the elements that are not
/// NULL, with the second argument between two of them.
fn array_to_text(call: &Call<'_>) -> Result<Value> {
    let v = getarg_arraytype(call, 0);
    let fldsep = call.text(1);
    Ok(datum::text(array_to_text_internal(call, v, fldsep, None)?))
}

/// `array_to_string(anyarray, text, text)`: [array_to_text] with the third
/// argument in the place of each NULL element. The function is not strict:
/// the result is NULL when the array or the separator is NULL, and a NULL
/// third argument leaves the NULL elements out.
fn array_to_text_null(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) || call.is_null(1) {
        return Ok(Value::Null);
    }
    let v = getarg_arraytype(call, 0);
    let fldsep = call.text(1);
    let null_string = (!call.is_null(2)).then(|| call.text(2));
    Ok(datum::text(array_to_text_internal(
        call,
        v,
        fldsep,
        null_string,
    )?))
}

/// `to_bin(int4)`.
fn to_bin32(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(format!("{:b}", call.int32(0) as u32)))
}

/// `to_bin(int8)`.
fn to_bin64(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(format!("{:b}", call.int64(0) as u64)))
}

/// `to_oct(int4)`.
fn to_oct32(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(format!("{:o}", call.int32(0) as u32)))
}

/// `to_oct(int8)`.
fn to_oct64(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(format!("{:o}", call.int64(0) as u64)))
}

/// `to_hex(int4)`.
fn to_hex32(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(format!("{:x}", call.int32(0) as u32)))
}

/// `to_hex(int8)`.
fn to_hex64(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(format!("{:x}", call.int64(0) as u64)))
}

/// The transition function of `string_agg(text, text)`. The state is a
/// [StringAggState].
fn string_agg_transfn(call: &Call<'_>) -> Result<Value> {
    if !call.is_null(1) {
        let delim = (!call.is_null(2)).then(|| call.text(2).as_bytes());
        string_agg_append(call, call.text(1).as_bytes(), delim)?;
    }
    Ok(Value::Null)
}

/// The final function of `string_agg(text, text)`.
fn string_agg_finalfn(call: &Call<'_>) -> Result<Value> {
    let Some(state) = call.internal::<StringAggState>() else {
        return Ok(Value::Null);
    };
    let result = String::from_utf8(state.data[state.cursor..].to_vec())
        .expect("the state has whole texts after the cursor");
    Ok(datum::text(result))
}

/// `left(text, int4)`: the first characters. A negative number is the
/// number of characters to leave out at the end.
fn text_left(call: &Call<'_>) -> Result<Value> {
    let str = call.text(0);
    let n = call.int32(1);
    let result = if n < 0 {
        let n = text_length(str) + n;
        &str[..pg_mbcharcliplen(str, n)]
    } else {
        text_substring(str, 1, n, false)?
    };
    Ok(datum::text(result))
}

/// `right(text, int4)`: the last characters. A negative number is the
/// number of characters to leave out at the start.
fn text_right(call: &Call<'_>) -> Result<Value> {
    let str = call.text(0);
    let n = call.int32(1);
    let n = if n < 0 {
        // The least int4 has no positive value.
        n.checked_neg().unwrap_or(i32::MAX)
    } else {
        text_length(str) - n
    };
    let off = pg_mbcharcliplen(str, n);
    Ok(datum::text(&str[off..]))
}

/// `reverse(text)`: the characters in the opposite order.
fn text_reverse(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(call.text(0).chars().rev().collect::<String>()))
}

/// `unicode_version()`.
fn unicode_version(_call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(PG_UNICODE_VERSION))
}

/// `icu_unicode_version()`: the version of Unicode of the ICU library, or
/// NULL in a server that has no ICU.
// FIXME(pg-collation): tursopg has no ICU library, so this is the result of
// a PostgreSQL that was built without ICU. A server that supports the
// collations of the ICU provider returns the Unicode version of its ICU.
fn icu_unicode_version(_call: &Call<'_>) -> Result<Value> {
    Ok(Value::Null)
}

/// `unicode_assigned(text)`: whether Unicode assigns each character of the
/// text.
fn unicode_assigned(call: &Call<'_>) -> Result<Value> {
    let assigned = call
        .text(0)
        .chars()
        .all(|uchar| unicode_category(u32::from(uchar)) != PG_U_UNASSIGNED);
    Ok(datum::bool(assigned))
}

/// `normalize(text, text)`.
fn unicode_normalize_func(call: &Call<'_>) -> Result<Value> {
    let form = unicode_norm_form_from_string(call.text(1))?;
    let input_chars: Vec<u32> = call.text(0).chars().map(u32::from).collect();
    let output_chars = unicode_normalize(form, &input_chars)?;
    let result: String = output_chars
        .into_iter()
        .map(|code| char::from_u32(code).expect("a normal form has characters only"))
        .collect();
    Ok(datum::text(result))
}

/// `is_normalized(text, text)`.
fn unicode_is_normalized(call: &Call<'_>) -> Result<Value> {
    let form = unicode_norm_form_from_string(call.text(1))?;
    let input_chars: Vec<u32> = call.text(0).chars().map(u32::from).collect();
    let result = match unicode_is_normalized_quickcheck(form, &input_chars) {
        UnicodeNormalizationQC::Yes => true,
        UnicodeNormalizationQC::No => false,
        UnicodeNormalizationQC::Maybe => unicode_normalize(form, &input_chars)? == input_chars,
    };
    Ok(datum::bool(result))
}

/// `unistr(text)`: the text with each Unicode escape (`\XXXX`, `\+XXXXXX`,
/// `\uXXXX`, `\UXXXXXXXX`) as its character. Two escapes can be the two
/// halves of a UTF-16 surrogate pair.
fn unistr(call: &Call<'_>) -> Result<Value> {
    let invalid_pair = || ereport(ERRCODE_SYNTAX_ERROR, "invalid Unicode surrogate pair");
    let mut instr = call.text(0).as_bytes();
    let mut str = String::new();
    let mut pair_first: u32 = 0;
    while !instr.is_empty() {
        if instr[0] != b'\\' {
            if pair_first != 0 {
                return Err(invalid_pair());
            }
            // Copy the text up to the next backslash, which is whole
            // characters.
            let len = instr
                .iter()
                .position(|&byte| byte == b'\\')
                .unwrap_or(instr.len());
            let chars = std::str::from_utf8(&instr[..len]).expect("a part of a text");
            enlarge_string_info(str.len(), len)?;
            str.push_str(chars);
            instr = &instr[len..];
            continue;
        }
        let len = instr.len();
        if len >= 2 && instr[1] == b'\\' {
            if pair_first != 0 {
                return Err(invalid_pair());
            }
            str.push('\\');
            instr = &instr[2..];
            continue;
        }
        // The number of bytes of the escape, and the place and the number
        // of its hex digits.
        let (used, digits, ndigits) = if len >= 5 && isxdigits_n(&instr[1..], 4) {
            (5, 1, 4)
        } else if len >= 6 && instr[1] == b'u' && isxdigits_n(&instr[2..], 4) {
            (6, 2, 4)
        } else if len >= 8 && instr[1] == b'+' && isxdigits_n(&instr[2..], 6) {
            (8, 2, 6)
        } else if len >= 10 && instr[1] == b'U' && isxdigits_n(&instr[2..], 8) {
            (10, 2, 8)
        } else {
            return Err(Report::new(ERRCODE_SYNTAX_ERROR, "invalid Unicode escape")
                .hint("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX.")
                .into());
        };
        let mut unicode = hexval_n(&instr[digits..digits + ndigits]);
        if !is_valid_unicode_codepoint(unicode) {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("invalid Unicode code point: {unicode:04X}"),
            ));
        }
        if pair_first != 0 {
            if !is_utf16_surrogate_second(unicode) {
                return Err(invalid_pair());
            }
            unicode = surrogate_pair_to_codepoint(pair_first, unicode);
            pair_first = 0;
        } else if is_utf16_surrogate_second(unicode) {
            return Err(invalid_pair());
        }
        if is_utf16_surrogate_first(unicode) {
            pair_first = unicode;
        } else {
            enlarge_string_info(str.len(), 4)?;
            str.push(char::from_u32(unicode).expect("a code point that is not a surrogate"));
        }
        instr = &instr[used..];
    }
    if pair_first != 0 {
        return Err(invalid_pair());
    }
    Ok(datum::text(str))
}

/// The state of `string_agg`: PostgreSQL's `StringInfo`. `data` has, for
/// each value, the delimiter and then the value. The result starts at
/// `cursor`, which is after the first delimiter.
struct StringAggState {
    data: Vec<u8>,
    cursor: usize,
}

/// Adds `value` and the delimiter before it to the state of the aggregate
/// that makes `call`: the transition of `string_agg` for a value that is not
/// NULL.
fn string_agg_append(call: &Call<'_>, value: &[u8], delim: Option<&[u8]>) -> Result<()> {
    let isfirst = call.internal::<StringAggState>().is_none();
    let mut state = call.internal_or_insert_with(|| StringAggState {
        data: Vec::new(),
        cursor: 0,
    });
    if let Some(delim) = delim {
        append_binary_string_info(&mut state.data, delim)?;
        if isfirst {
            state.cursor = delim.len();
        }
    }
    append_binary_string_info(&mut state.data, value)
}

/// PostgreSQL's `SplitTextOutputData`: where [split_text] puts the fields.
struct SplitTextOutputData {
    /// The array of the fields, when the caller wants an array. It is None
    /// before the first field.
    astate: Option<ArrayBuildState>,
    /// One row for each field, when the caller wants a set of rows.
    tupstore: Option<Vec<Vec<Value>>>,
}

/// `split_text`: gives each field of the text of argument 0 to `tstate`.
/// The fields are what the text of argument 1 separates, or the characters
/// when argument 1 is NULL. A field that is equal to argument 2 is a NULL.
/// Returns false, and gives nothing, when argument 0 is NULL.
fn split_text(call: &Call<'_>, tstate: &mut SplitTextOutputData) -> Result<bool> {
    let collation = call.collation();
    if call.is_null(0) {
        return Ok(false);
    }
    let inputstring = call.text(0);
    let fldsep = (!call.is_null(1)).then(|| call.text(1));
    let null_string = (call.nargs() > 2 && !call.is_null(2)).then(|| call.text(2));
    let Some(fldsep) = fldsep else {
        for (at, ch) in inputstring.char_indices() {
            let field = &inputstring[at..at + ch.len_utf8()];
            split_text_accum_result(tstate, field, null_string, collation)?;
        }
        return Ok(true);
    };
    if inputstring.is_empty() {
        return Ok(true);
    }
    if fldsep.is_empty() {
        split_text_accum_result(tstate, inputstring, null_string, collation)?;
        return Ok(true);
    }
    let mut state = TextPositionState::setup(inputstring, fldsep, collation)?;
    let mut start_ptr = 0;
    loop {
        let found = state.next()?;
        let end_ptr = if found {
            state.match_ptr()
        } else {
            inputstring.len()
        };
        let field = &inputstring[start_ptr..end_ptr];
        split_text_accum_result(tstate, field, null_string, collation)?;
        if !found {
            break;
        }
        start_ptr = end_ptr + state.last_match_len;
    }
    Ok(true)
}

/// `split_text_accum_result`: adds one row or one element with the field,
/// or with NULL when the field is equal to `null_string`.
fn split_text_accum_result(
    tstate: &mut SplitTextOutputData,
    field_value: &str,
    null_string: Option<&str>,
    collation: Oid,
) -> Result<()> {
    let is_null = match null_string {
        Some(null_string) => text_isequal(field_value, null_string, collation)?,
        None => false,
    };
    let value = if is_null {
        Value::Null
    } else {
        datum::text(field_value)
    };
    match &mut tstate.tupstore {
        Some(tupstore) => tupstore.push(vec![value]),
        None => {
            tstate.astate = Some(accum_array_result(tstate.astate.take(), value, TEXTOID)?);
        }
    }
    Ok(())
}

/// `array_to_text_internal`: the text of each element of `v`, which the
/// output function of the element type gives, with `fldsep` between two of
/// them. A NULL element has the text `null_string`, or no text and no
/// separator when `null_string` is None.
fn array_to_text_internal(
    call: &Call<'_>,
    v: ArrayType<'_>,
    fldsep: &str,
    null_string: Option<&str>,
) -> Result<String> {
    // If there are no elements, return an empty string.
    if v.nitems() == 0 {
        return Ok(String::new());
    }
    let io = get_type_io_data(call.session(), v.elemtype(), IOFuncSelector::Output)?;
    let proc = FmgrInfo::new(call, io.func, INVALID_OID);
    let mut buf = Vec::new();
    let mut printed = false;
    for element in v.iter() {
        let value;
        let text = match element {
            ArrayElement::Null => match null_string {
                Some(null_string) => null_string,
                None => continue,
            },
            element => {
                value = proc.call(&[element.to_value()])?;
                datum::get_text(&value)
            }
        };
        if printed {
            append_binary_string_info(&mut buf, fldsep.as_bytes())?;
        }
        append_binary_string_info(&mut buf, text.as_bytes())?;
        printed = true;
    }
    Ok(text_of_string_info(buf))
}

/// `text_length`: the number of characters of `str`.
pub(super) fn text_length(str: &str) -> i32 {
    str.chars().count() as i32
}

/// `text_overlay`: `t1` with `t2` in the place of the `sl` characters from
/// the character `sp`.
fn text_overlay(t1: &str, t2: &str, sp: i32, sl: i32) -> Result<String> {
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
    let s1 = text_substring(t1, 1, sp - 1, false)?;
    let s2 = text_substring(t1, sp_pl_sl, -1, true)?;
    Ok([s1, t2, s2].concat())
}

/// `text_substring`: the `length` characters of `str` from the character
/// `start`, which counts from 1. A start before the first character uses a
/// part of the length. Without a length, the result goes to the end.
fn text_substring(str: &str, start: i32, length: i32, length_not_specified: bool) -> Result<&str> {
    let s1 = start.max(1);
    // The number of characters of the result. None: to the end of the text.
    let l1 = if length_not_specified {
        None
    } else if length < 0 {
        return Err(ereport(
            ERRCODE_SUBSTRING_ERROR,
            "negative substring length not allowed",
        ));
    } else {
        match start.checked_add(length) {
            // The end is past the largest place, so the result goes to the
            // end of the text.
            None => None,
            Some(e) if e <= 1 => return Ok(""),
            Some(e) => Some(e - s1),
        }
    };
    let from = pg_mbcharcliplen(str, s1 - 1);
    let rest = &str[from..];
    match l1 {
        None => Ok(rest),
        Some(l1) => Ok(&rest[..pg_mbcharcliplen(rest, l1)]),
    }
}

/// `text_position`: the place in characters of `t2` in `t1`, from 1, or 0.
fn text_position(t1: &str, t2: &str, collid: Oid) -> Result<i32> {
    check_collation_set(collid)?;
    if t2.is_empty() {
        return Ok(1);
    }
    if t1.len() < t2.len() && pg_newlocale_from_collation(collid)?.deterministic {
        return Ok(0);
    }
    let mut state = TextPositionState::setup(t1, t2, collid)?;
    // A caller that only wants the first place does not need the longest
    // match there.
    state.greedy = false;
    if state.next()? {
        Ok(state.match_pos())
    } else {
        Ok(0)
    }
}

/// A search for each place of the text `str2`, which is not empty, in the
/// text `str1`: PostgreSQL's `TextPositionState` and its `text_position_`
/// functions.
///
/// With a deterministic collation a match has the bytes of `str2`.
/// PostgreSQL finds it with the algorithm of Boyer, Moore and Horspool. The
/// search of the standard library finds the same places. With a
/// nondeterministic collation a match is a part of `str1` that the collation
/// says is equal to `str2`, and it can have another length.
struct TextPositionState<'a> {
    locale: PgLocale,
    /// Whether to find the longest match at a place. Only a
    /// nondeterministic collation has more than one.
    greedy: bool,
    str1: &'a str,
    str2: &'a str,
    /// The byte offset of the last match in `str1`.
    last_match: Option<usize>,
    /// The number of bytes of the last match.
    last_match_len: usize,
    /// A byte offset in `str1` and the number of characters before it, from
    /// which [TextPositionState::match_pos] counts.
    refpoint: usize,
    refpos: usize,
}

impl<'a> TextPositionState<'a> {
    /// `text_position_setup`.
    fn setup(t1: &'a str, t2: &'a str, collid: Oid) -> Result<Self> {
        check_collation_set(collid)?;
        let locale = pg_newlocale_from_collation(collid)?;
        assert!(!t2.is_empty());
        Ok(Self {
            locale,
            greedy: true,
            str1: t1,
            str2: t2,
            last_match: None,
            last_match_len: 0,
            refpoint: 0,
            refpos: 0,
        })
    }

    /// `text_position_next`: finds the next match after the last match.
    /// Returns false when there is no more match.
    // The method has the name of the C function, and the search is not an
    // iterator: a caller reads the match from the state.
    #[allow(clippy::should_implement_trait)]
    fn next(&mut self) -> Result<bool> {
        let start_ptr = match self.last_match {
            Some(last_match) => last_match + self.last_match_len,
            None => 0,
        };
        // A character of UTF-8 cannot match in the middle of another
        // character, so each match starts at a character.
        match self.next_internal(start_ptr)? {
            Some((matchptr, len)) => {
                self.last_match = Some(matchptr);
                self.last_match_len = len;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// `text_position_next_internal`: the byte offset and the number of
    /// bytes of the first match at or after `start_ptr`.
    fn next_internal(&self, start_ptr: usize) -> Result<Option<(usize, usize)>> {
        let haystack = self.str1;
        let needle = self.str2;
        if self.locale.deterministic {
            let found = haystack[start_ptr..].find(needle);
            return Ok(found.map(|at| (start_ptr + at, needle.len())));
        }
        let needle = needle.as_bytes();
        let mut result = None;
        let mut hptr = start_ptr;
        while hptr < haystack.len() {
            // First try the part with the length of the needle, which is
            // the match in most cases.
            if !self.greedy && haystack.len() - hptr >= needle.len() {
                let part = &haystack.as_bytes()[hptr..hptr + needle.len()];
                if pg_strncoll(part, needle, &self.locale)?.is_eq() {
                    return Ok(Some((hptr, needle.len())));
                }
            }
            // Then try each part that starts here, from the shortest.
            for (at, ch) in haystack[hptr..].char_indices() {
                let test_end = hptr + at + ch.len_utf8();
                let part = &haystack.as_bytes()[hptr..test_end];
                if pg_strncoll(part, needle, &self.locale)?.is_eq() {
                    result = Some((hptr, test_end - hptr));
                    if !self.greedy {
                        break;
                    }
                }
            }
            if result.is_some() {
                break;
            }
            hptr += pg_mblen(haystack, hptr);
        }
        Ok(result)
    }

    /// `text_position_get_match_ptr`: the byte offset of the last match.
    fn match_ptr(&self) -> usize {
        self.last_match.expect("the search found a match")
    }

    /// `text_position_get_match_pos`: the place of the last match in
    /// characters, from 1.
    fn match_pos(&mut self) -> i32 {
        let last_match = self.match_ptr();
        self.refpos += self.str1[self.refpoint..last_match].chars().count();
        self.refpoint = last_match;
        self.refpos as i32 + 1
    }

    /// `text_position_reset`: starts the search from the start again.
    fn reset(&mut self) {
        self.last_match = None;
        self.refpoint = 0;
        self.refpos = 0;
    }
}

/// `check_collation_set`: refuses a comparison that has no collation.
fn check_collation_set(collid: Oid) -> Result<()> {
    if collid == crate::functions::INVALID_OID {
        return Err(Report::new(
            ERRCODE_INDETERMINATE_COLLATION,
            "could not determine which collation to use for string comparison",
        )
        .hint("Use the COLLATE clause to set the collation explicitly.")
        .into());
    }
    Ok(())
}

/// `varstr_cmp`: the order of two texts in the collation `collid`.
pub(super) fn varstr_cmp(arg1: &[u8], arg2: &[u8], collid: Oid) -> Result<Ordering> {
    check_collation_set(collid)?;
    let mylocale = pg_newlocale_from_collation(collid)?;
    if mylocale.collate_is_c {
        return Ok(arg1.cmp(arg2));
    }
    // Equal bytes are equal in every collation, and the test is cheap.
    if arg1 == arg2 {
        return Ok(Ordering::Equal);
    }
    let result = pg_strncoll(arg1, arg2, &mylocale)?;
    // A deterministic collation says that two texts are equal only when
    // their bytes are equal, so the bytes break the tie.
    if result.is_eq() && mylocale.deterministic {
        return Ok(arg1.cmp(arg2));
    }
    Ok(result)
}

/// `text_cmp`.
fn text_cmp(arg1: &str, arg2: &str, collid: Oid) -> Result<Ordering> {
    varstr_cmp(arg1.as_bytes(), arg2.as_bytes(), collid)
}

/// `text_isequal`, and the test of `texteq`: whether two texts are equal in
/// the collation `collid`.
fn text_isequal(txt1: &str, txt2: &str, collid: Oid) -> Result<bool> {
    varstr_eq(txt1.as_bytes(), txt2.as_bytes(), collid)
}

/// The test of `nameeqtext` and `texteqname`.
fn name_text_isequal(arg1: &str, arg2: &str, collid: Oid) -> Result<bool> {
    varstr_eq(arg1.as_bytes(), arg2.as_bytes(), collid)
}

/// Whether [varstr_cmp] says that two texts are equal. A deterministic
/// collation says so only when their bytes are equal, so this does not need
/// the order of the collation, which [varstr_cmp] does not have for each
/// collation.
pub(super) fn varstr_eq(arg1: &[u8], arg2: &[u8], collid: Oid) -> Result<bool> {
    check_collation_set(collid)?;
    let mylocale = pg_newlocale_from_collation(collid)?;
    if arg1 == arg2 {
        Ok(true)
    } else if mylocale.deterministic {
        Ok(false)
    } else {
        Ok(pg_strncoll(arg1, arg2, &mylocale)?.is_eq())
    }
}

/// `internal_text_pattern_compare`: the order of the bytes.
fn internal_text_pattern_compare(arg1: &str, arg2: &str) -> Ordering {
    arg1.as_bytes().cmp(arg2.as_bytes())
}

/// `unicode_norm_form_from_string`.
fn unicode_norm_form_from_string(formstr: &str) -> Result<UnicodeNormalizationForm> {
    if formstr.eq_ignore_ascii_case("NFC") {
        Ok(UnicodeNormalizationForm::Nfc)
    } else if formstr.eq_ignore_ascii_case("NFD") {
        Ok(UnicodeNormalizationForm::Nfd)
    } else if formstr.eq_ignore_ascii_case("NFKC") {
        Ok(UnicodeNormalizationForm::Nfkc)
    } else if formstr.eq_ignore_ascii_case("NFKD") {
        Ok(UnicodeNormalizationForm::Nfkd)
    } else {
        Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("invalid normalization form: {formstr}"),
        ))
    }
}

/// `isxdigits_n`: whether the first `n` bytes of `instr` are hex digits.
fn isxdigits_n(instr: &[u8], n: usize) -> bool {
    instr[..n].iter().all(u8::is_ascii_hexdigit)
}

/// `hexval_n`: the number that the hex digits `instr` are.
fn hexval_n(instr: &[u8]) -> u32 {
    instr.iter().fold(0, |result, &c| {
        let digit = char::from(c).to_digit(16).expect("a hex digit");
        (result << 4) + digit
    })
}

/// `is_valid_unicode_codepoint` of `mb/pg_wchar.h`.
fn is_valid_unicode_codepoint(c: u32) -> bool {
    c > 0 && c <= 0x10FFFF
}

/// `is_utf16_surrogate_first` of `mb/pg_wchar.h`.
fn is_utf16_surrogate_first(c: u32) -> bool {
    (0xD800..=0xDBFF).contains(&c)
}

/// `is_utf16_surrogate_second` of `mb/pg_wchar.h`.
fn is_utf16_surrogate_second(c: u32) -> bool {
    (0xDC00..=0xDFFF).contains(&c)
}

/// `surrogate_pair_to_codepoint` of `mb/pg_wchar.h`.
fn surrogate_pair_to_codepoint(first: u32, second: u32) -> u32 {
    ((first & 0x3FF) << 10) + 0x10000 + (second & 0x3FF)
}

/// `enlargeStringInfo` of `src/common/stringinfo.c`: refuses to add `needed`
/// bytes to a buffer that has `len` bytes when the result is too long for
/// one value.
pub(super) fn enlarge_string_info(len: usize, needed: usize) -> Result<()> {
    if needed >= MAX_ALLOC_SIZE.saturating_sub(len) {
        return Err(Report::new(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!("string buffer exceeds maximum allowed length ({MAX_ALLOC_SIZE} bytes)"),
        )
        .detail(format!(
            "Cannot enlarge string buffer containing {len} bytes by {needed} more bytes."
        ))
        .into());
    }
    Ok(())
}

/// `appendBinaryStringInfo` of `src/common/stringinfo.c`.
fn append_binary_string_info(str: &mut Vec<u8>, data: &[u8]) -> Result<()> {
    enlarge_string_info(str.len(), data.len())?;
    str.extend_from_slice(data);
    Ok(())
}

/// The text that a buffer has. A caller adds whole texts to the buffer, or
/// the bytes of a text in their order.
fn text_of_string_info(str: Vec<u8>) -> String {
    String::from_utf8(str).expect("the buffer has the bytes of texts")
}

/// `pg_verify_mbstr` of `src/backend/utils/mb/mbutils.c` for UTF8: `mbstr`
/// as a text, or the error of the first byte sequence that is not a
/// character. A zero byte is not a character.
pub(super) fn pg_verify_mbstr(mbstr: &[u8]) -> Result<&str> {
    let (valid, invalid) = match std::str::from_utf8(mbstr) {
        Ok(valid) => (valid, None),
        Err(error) => {
            let (valid, _) = mbstr.split_at(error.valid_up_to());
            let valid = std::str::from_utf8(valid).expect("the valid part");
            (valid, Some(error.valid_up_to()))
        }
    };
    match valid.bytes().position(|byte| byte == 0).or(invalid) {
        None => Ok(valid),
        Some(at) => Err(report_invalid_encoding(&mbstr[at..])),
    }
}

/// `report_invalid_encoding` of `src/backend/utils/mb/mbutils.c` for UTF8.
/// The message has the bytes of the character that the first byte starts,
/// but not more than the text has, and not more than 8.
fn report_invalid_encoding(mbstr: &[u8]) -> LimboError {
    let l = match mbstr[0] {
        byte if byte & 0x80 == 0 => 1,
        byte if byte & 0xe0 == 0xc0 => 2,
        byte if byte & 0xf0 == 0xe0 => 3,
        byte if byte & 0xf8 == 0xf0 => 4,
        _ => 1,
    };
    let bytes: Vec<String> = mbstr
        .iter()
        .take(l.min(8))
        .map(|byte| format!("0x{byte:02x}"))
        .collect();
    ereport(
        ERRCODE_CHARACTER_NOT_IN_REPERTOIRE,
        format!(
            "invalid byte sequence for encoding \"UTF8\": {}",
            bytes.join(" ")
        ),
    )
}

/// `pg_mblen_range`: the number of bytes of the character at the byte
/// offset `at` of `str`.
pub(super) fn pg_mblen(str: &str, at: usize) -> usize {
    str[at..]
        .chars()
        .next()
        .expect("the offset is before the end")
        .len_utf8()
}

/// `pg_mbcliplen` of `src/backend/utils/mb/mbutils.c`: the number of bytes
/// of the longest start of `mbstr` that has whole characters and not more
/// than `limit` bytes.
pub(super) fn pg_mbcliplen(mbstr: &str, limit: usize) -> usize {
    let mut clen = limit.min(mbstr.len());
    while !mbstr.is_char_boundary(clen) {
        clen -= 1;
    }
    clen
}

/// `pg_mbcharcliplen` of `src/backend/utils/mb/mbutils.c`: the number of
/// bytes of the first `limit` characters of `mbstr`, or of all of it when
/// it has fewer. 0 when `limit` is not positive.
pub(super) fn pg_mbcharcliplen(mbstr: &str, limit: i32) -> usize {
    let Ok(limit) = usize::try_from(limit) else {
        return 0;
    };
    match mbstr.char_indices().nth(limit) {
        Some((at, _)) => at,
        None => mbstr.len(),
    }
}

/// `SplitIdentifierString`: the identifiers of `rawstring`, which are
/// separated by `separator` and may have whitespace around them. A name in
/// double quotes keeps its case, and two double quotes in it are one. A
/// name without quotes is in lowercase. Each name is cut to the length of
/// a `name`. None when the syntax is not valid. An empty text gives no
/// names.
pub(super) fn split_identifier_string(rawstring: &str, separator: u8) -> Option<Vec<String>> {
    let bytes = rawstring.as_bytes();
    let byte = |at: usize| bytes.get(at).copied().unwrap_or(b'\0');
    let mut namelist = Vec::new();
    let mut nextp = 0;
    while scanner_isspace(byte(nextp)) {
        nextp += 1;
    }
    if nextp == bytes.len() {
        return Some(namelist);
    }
    loop {
        let mut curname;
        if byte(nextp) == b'"' {
            // A quoted name: two quotes are one quote, and the case stays.
            curname = String::new();
            let mut start = nextp + 1;
            loop {
                let endp = start + rawstring[start..].find('"')?;
                curname.push_str(&rawstring[start..endp]);
                if byte(endp + 1) != b'"' {
                    nextp = endp + 1;
                    break;
                }
                curname.push('"');
                start = endp + 2;
            }
        } else {
            // A name without quotes ends at the separator or at whitespace.
            let start = nextp;
            while nextp < bytes.len() && byte(nextp) != separator && !scanner_isspace(byte(nextp)) {
                nextp += 1;
            }
            if start == nextp {
                return None;
            }
            curname = downcase_truncate_identifier(&rawstring[start..nextp]);
        }
        while scanner_isspace(byte(nextp)) {
            nextp += 1;
        }
        let done = if byte(nextp) == separator {
            nextp += 1;
            while scanner_isspace(byte(nextp)) {
                nextp += 1;
            }
            false
        } else if nextp == bytes.len() {
            true
        } else {
            return None;
        };
        // truncate_identifier
        if curname.len() >= NAMEDATALEN {
            curname.truncate(pg_mbcliplen(&curname, NAMEDATALEN - 1));
        }
        namelist.push(curname);
        if done {
            return Some(namelist);
        }
    }
}

/// What the tests of the text family share.
#[cfg(test)]
pub(super) mod testing {
    use turso_core::{LimboError, Result, Value};
    use turso_pg_catalog::{Oid, PgProc, PG_PROC};

    use crate::functions::{oid_function_call, FixedSession, Site};

    pub(crate) use crate::functions::pg_locale::tests::{
        EN_US, PG_C_UTF8, PG_UNICODE_FAST, POSIX, UCS_BASIC, UND_X_ICU,
    };
    pub(crate) use crate::functions::pg_locale::{
        C_COLLATION_OID as C, DEFAULT_COLLATION_OID as DEFAULT,
    };

    /// A text datum.
    pub(in crate::functions) fn t(value: &str) -> Value {
        Value::build_text(value.to_string())
    }

    /// A bytea datum with the bytes that the hex digits are.
    pub(in crate::functions) fn bx(hex: &str) -> Value {
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect::<Vec<u8>>();
        crate::functions::datum::blob(bytes)
    }

    /// An integer datum.
    pub(in crate::functions) fn i(value: i64) -> Value {
        Value::from_i64(value)
    }

    /// A bool datum.
    pub(in crate::functions) fn bo(value: bool) -> Value {
        Value::from_i64(i64::from(value))
    }

    pub(in crate::functions) fn null() -> Value {
        Value::Null
    }

    /// The pg_proc row that the C function `symbol` runs with `nargs`
    /// arguments, or its row with a `VARIADIC` argument.
    pub(super) fn row_of(symbol: &str, nargs: usize) -> &'static PgProc {
        let rows = || PG_PROC.iter().filter(|row| row.prosrc == symbol);
        rows()
            .find(|row| row.pronargs as usize == nargs)
            .or_else(|| rows().find(|row| row.provariadic != 0))
            .unwrap_or_else(|| panic!("no pg_proc row runs {symbol} with {nargs} arguments"))
    }

    /// The result of the port of `symbol` on `args` with the input
    /// collation `collation`.
    pub(in crate::functions) fn call(
        symbol: &str,
        collation: Oid,
        args: &[Value],
    ) -> Result<Value> {
        oid_function_call(
            row_of(symbol, args.len()).oid,
            &Site::with_collation(collation),
            &FixedSession::default(),
            args,
        )
    }

    /// [call] in an expression that gives each argument its type.
    fn call_any(symbol: &str, collation: Oid, args: &[(Oid, Value)]) -> Result<Value> {
        let site = Site {
            arg_types: args.iter().map(|(oid, _)| *oid).collect(),
            collation,
            ..Site::DIRECT
        };
        let values: Vec<Value> = args.iter().map(|(_, value)| value.clone()).collect();
        oid_function_call(
            row_of(symbol, args.len()).oid,
            &site,
            &FixedSession::default(),
            &values,
        )
    }

    #[track_caller]
    pub(in crate::functions) fn ok(symbol: &str, collation: Oid, args: &[Value], expected: Value) {
        match call(symbol, collation, args) {
            Ok(result) => assert_eq!(result, expected, "{symbol} {args:?}"),
            Err(error) => panic!("{symbol} {args:?}: {error:?}"),
        }
    }

    /// Checks a comparison function that returns an `int4`. `expected` is
    /// the result of the reference server, which is what `memcmp` or
    /// `strncmp` returned there. The port returns -1, 0 or 1 with the same
    /// sign.
    #[track_caller]
    pub(in crate::functions) fn sign(symbol: &str, collation: Oid, args: &[Value], expected: i64) {
        ok(symbol, collation, args, i(expected.signum()));
    }

    #[track_caller]
    pub(super) fn ok_any(symbol: &str, collation: Oid, args: &[(Oid, Value)], expected: Value) {
        match call_any(symbol, collation, args) {
            Ok(result) => assert_eq!(result, expected, "{symbol} {args:?}"),
            Err(error) => panic!("{symbol} {args:?}: {error:?}"),
        }
    }

    #[track_caller]
    pub(in crate::functions) fn err_full(
        symbol: &str,
        collation: Oid,
        args: &[Value],
        code: &str,
        message: &str,
        detail: Option<&str>,
        hint: Option<&str>,
    ) {
        let result = call(symbol, collation, args);
        check_error(
            result,
            &format!("{symbol} {args:?}"),
            code,
            message,
            detail,
            hint,
        );
    }

    #[track_caller]
    pub(super) fn err_full_any(
        symbol: &str,
        collation: Oid,
        args: &[(Oid, Value)],
        code: &str,
        message: &str,
        detail: Option<&str>,
        hint: Option<&str>,
    ) {
        let result = call_any(symbol, collation, args);
        check_error(
            result,
            &format!("{symbol} {args:?}"),
            code,
            message,
            detail,
            hint,
        );
    }

    /// [err_full] for an error with no DETAIL and no HINT.
    #[track_caller]
    pub(in crate::functions) fn err(
        symbol: &str,
        collation: Oid,
        args: &[Value],
        code: &str,
        message: &str,
    ) {
        err_full(symbol, collation, args, code, message, None, None);
    }

    /// [err_full_any] for an error with no DETAIL and no HINT.
    #[track_caller]
    pub(super) fn err_any(
        symbol: &str,
        collation: Oid,
        args: &[(Oid, Value)],
        code: &str,
        message: &str,
    ) {
        err_full_any(symbol, collation, args, code, message, None, None);
    }

    /// Checks that `result` is the error with each given field.
    #[track_caller]
    pub(super) fn check_error<T: std::fmt::Debug>(
        result: Result<T>,
        what: &str,
        code: &str,
        message: &str,
        detail: Option<&str>,
        hint: Option<&str>,
    ) {
        match result {
            Err(LimboError::Dialect(error)) => {
                assert_eq!(
                    (error.code, error.message.as_str()),
                    (code, message),
                    "{what}"
                );
                assert_eq!(error.detail.as_deref(), detail, "{what}");
                assert_eq!(error.hint.as_deref(), hint, "{what}");
            }
            other => panic!("{what}: {other:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use turso_core::Value;
    use turso_pg_catalog::PG_PROC;

    use super::testing::*;
    use crate::functions::arrayfuncs::tests::{array, out_or_null};
    use crate::functions::{Call, FixedSession, Internal, Site};

    /// The result of an aggregate with the transition function
    /// `transition` and the final function `final_function` on `rows`.
    /// Each row has the arguments of the transition function after its
    /// state.
    pub(super) fn aggregate(transition: &str, final_function: &str, rows: &[&[Value]]) -> Value {
        let session = FixedSession::default();
        let site = Site::DIRECT;
        let state: RefCell<Internal> = RefCell::new(None);
        let transition_row = row_of(transition, 3);
        let port = crate::functions::implementation(transition_row.oid).unwrap();
        for row in rows {
            let mut args = vec![Value::Null];
            args.extend(row.iter().cloned());
            let call = Call::new(&site, &session, &args).in_aggregate(&state);
            assert_eq!(port(&call).unwrap(), Value::Null);
        }
        let final_row = row_of(final_function, 1);
        let port = crate::functions::implementation(final_row.oid).unwrap();
        let args = [Value::Null];
        port(&Call::new(&site, &session, &args).in_aggregate(&state)).unwrap()
    }

    /// The rows of the port of `symbol`, which returns a set of one
    /// column.
    fn rows_of(symbol: &str, collation: u32, args: &[Value]) -> turso_core::Result<Vec<Value>> {
        let row = PG_PROC
            .iter()
            .find(|row| row.prosrc == symbol && row.proretset)
            .unwrap();
        let port = crate::functions::set_implementation(row.oid).unwrap();
        let session = FixedSession::default();
        let site = Site::with_collation(collation);
        let rows: turso_core::Result<Vec<Vec<Value>>> =
            port(&Call::new(&site, &session, args))?.collect();
        Ok(rows?.into_iter().map(|mut row| row.remove(0)).collect())
    }

    /// `select string_agg(x, d) from (values ..) v(x, d)` on the reference
    /// server gives each result.
    #[test]
    fn string_agg_adds_the_delimiter_before_each_value_but_the_first() {
        let agg = |rows: &[&[Value]]| aggregate("string_agg_transfn", "string_agg_finalfn", rows);
        assert_eq!(
            agg(&[
                &[t("a"), t(",")],
                &[t("b"), t(",")],
                &[null(), t(",")],
                &[t("c"), t(",")]
            ]),
            t("a,b,c")
        );
        // The delimiter of the first value is not in the result, and a
        // NULL delimiter adds nothing.
        assert_eq!(
            agg(&[
                &[t("a"), t("1")],
                &[t("b"), t("2")],
                &[null(), t("3")],
                &[t("c"), null()],
                &[t("d"), t("5")],
            ]),
            t("a2bc5d")
        );
        assert_eq!(agg(&[&[null(), t(",")]]), null());
        assert_eq!(agg(&[]), null());
        assert_eq!(agg(&[&[t("a"), null()], &[t("b"), null()]]), t("ab"));
        assert_eq!(agg(&[&[t("a"), t("héé")], &[t("b"), t("héé")]]), t("ahééb"));
    }

    /// `select string_to_table(..)` on the reference server gives each
    /// result.
    #[test]
    fn string_to_table_gives_one_row_for_each_field() {
        let table = |symbol: &str, args: &[Value]| rows_of(symbol, DEFAULT, args).unwrap();
        assert_eq!(
            table("text_to_table", &[t("a,b,,c"), t(",")]),
            [t("a"), t("b"), t(""), t("c")]
        );
        assert_eq!(
            table("text_to_table_null", &[t("a,b,,c"), t(","), t("")]),
            [t("a"), t("b"), null(), t("c")]
        );
        // A NULL separator: each character is a field.
        assert_eq!(
            table("text_to_table", &[t("abc"), null()]),
            [t("a"), t("b"), t("c")]
        );
        assert_eq!(
            table("text_to_table_null", &[t("héb"), null(), t("b")]),
            [t("h"), t("é"), null()]
        );
        assert_eq!(table("text_to_table", &[null(), t(",")]), []);
        assert_eq!(table("text_to_table", &[t(""), t(",")]), []);
        assert_eq!(table("text_to_table", &[t(""), null()]), []);
        // An empty separator: the text is one field.
        assert_eq!(table("text_to_table", &[t("abc"), t("")]), [t("abc")]);
        assert_eq!(
            table("text_to_table_null", &[t("abc"), t(""), t("abc")]),
            [null()]
        );
        assert_eq!(
            table("text_to_table_null", &[t("a<>b<>"), t("<>"), t("a")]),
            [null(), t("b"), t("")]
        );
    }

    /// PostgreSQL cannot call a receive function from SQL. The messages
    /// are those of `select convert_from('\x..', 'UTF8')` on the reference
    /// server, which checks the bytes with the same function.
    /// The text of the array that the port of `symbol` returns, or None
    /// for NULL.
    fn fields(symbol: &str, args: &[Value]) -> Option<String> {
        out_or_null(call(symbol, DEFAULT, args).unwrap())
    }

    #[test]
    fn string_to_array_gives_one_element_for_each_field() {
        let some = |text: &str| Some(text.to_string());
        assert_eq!(
            fields("text_to_array", &[t("a,b,c"), t(",")]),
            some("{a,b,c}")
        );
        assert_eq!(fields("text_to_array", &[t(""), t(",")]), some("{}"));
        assert_eq!(
            fields("text_to_array", &[t("abc"), null()]),
            some("{a,b,c}")
        );
        assert_eq!(fields("text_to_array", &[t("abc"), t("")]), some("{abc}"));
        assert_eq!(fields("text_to_array", &[null(), t(",")]), None);
        assert_eq!(
            fields("text_to_array", &[t("a,,b,"), t(",")]),
            some(r#"{a,"",b,""}"#)
        );
        assert_eq!(fields("text_to_array", &[t(""), null()]), some("{}"));
        assert_eq!(fields("text_to_array", &[t(""), t("")]), some("{}"));
        assert_eq!(
            fields("text_to_array_null", &[t("a,b,NULL,c"), t(","), t("NULL")]),
            some("{a,b,NULL,c}")
        );
        assert_eq!(
            fields("text_to_array_null", &[t("a,b,,c"), t(","), t("")]),
            some("{a,b,NULL,c}")
        );
        assert_eq!(
            fields("text_to_array_null", &[t("abc"), null(), t("b")]),
            some("{a,NULL,c}")
        );
        assert_eq!(
            fields("text_to_array", &[t("a--b--c"), t("--")]),
            some("{a,b,c}")
        );
        assert_eq!(
            fields("text_to_array_null", &[t("a,b"), t(","), null()]),
            some("{a,b}")
        );
        assert_eq!(
            fields("text_to_array_null", &[null(), t(","), t("x")]),
            None
        );
        assert_eq!(
            fields("text_to_array", &[t("héllo wörld"), t(" ")]),
            some("{héllo,wörld}")
        );
        assert_eq!(
            fields("text_to_array", &[t("h\u{1f600}é"), null()]),
            some("{h,\u{1f600},é}")
        );
        assert_eq!(
            fields("text_to_array", &[t("abc"), t("abc")]),
            some(r#"{"",""}"#)
        );
        assert_eq!(
            fields("text_to_array", &[t("abc"), t("abcd")]),
            some("{abc}")
        );
        assert_eq!(
            fields("text_to_array", &[t("aXbxc"), t("x")]),
            some("{aXb,c}")
        );
        // `select array_send(string_to_array(..))`: the array has the
        // element type text, one dimension and the lower bound 1, and the
        // empty array has no dimension.
        let sent = |args: &[Value]| {
            let array = call("text_to_array", DEFAULT, &args[..2]).unwrap();
            let array = match args.get(2) {
                Some(_) => call("text_to_array_null", DEFAULT, args).unwrap(),
                None => array,
            };
            call("array_send", DEFAULT, &[array]).unwrap()
        };
        assert_eq!(
            sent(&[t("a,b"), t(",")]),
            bx("000000010000000000000019000000020000000100000001610000000162")
        );
        assert_eq!(
            sent(&[t("a,,b"), t(","), t("")]),
            bx("00000001000000010000001900000003000000010000000161ffffffff0000000162")
        );
        assert_eq!(sent(&[t(""), t(",")]), bx("000000000000000000000019"));
    }

    #[test]
    #[rustfmt::skip]
    fn array_to_string_writes_each_element_with_its_output_function() {
        let ints = |text: &str| array(text, 23);
        ok("array_to_text", DEFAULT, &[ints("{1,2,3}"), t(",")], t("1,2,3"));
        ok("array_to_text", DEFAULT, &[ints("{1,NULL,3}"), t(",")], t("1,3"));
        ok("array_to_text_null", DEFAULT, &[ints("{1,NULL,3}"), t(","), t("*")], t("1,*,3"));
        ok("array_to_text", DEFAULT, &[ints("{}"), t(",")], t(""));
        ok("array_to_text", DEFAULT, &[ints("{{1,2},{3,4}}"), t("-")], t("1-2-3-4"));
        ok("array_to_text", DEFAULT, &[ints("[5:6]={7,8}"), t("")], t("78"));
        ok("array_to_text", DEFAULT, &[ints("{NULL,NULL}"), t(",")], t(""));
        ok("array_to_text_null", DEFAULT, &[ints("{NULL,NULL}"), t(","), t("x")], t("x,x"));
        ok("array_to_text", DEFAULT, &[ints("{NULL,1}"), t(",")], t("1"));
        ok("array_to_text_null", DEFAULT, &[ints("{NULL,1}"), t(","), t("")], t(",1"));
        ok("array_to_text_null", DEFAULT, &[array(r#"{a,"b c",NULL,""}"#, 25), t("|"), t("N")], t("a|b c|N|"));
        ok("array_to_text", DEFAULT, &[array(r#"{a,"b c",NULL,""}"#, 25), t("|")], t("a|b c|"));
        ok("array_to_text_null", DEFAULT, &[null(), t(","), t("x")], null());
        ok("array_to_text_null", DEFAULT, &[ints("{1,2}"), null(), t("x")], null());
        ok("array_to_text_null", DEFAULT, &[ints("{1,NULL}"), t(","), null()], t("1"));
        ok("array_to_text", DEFAULT, &[array("{1.5,-2,NaN}", 701), t(" ")], t("1.5 -2 NaN"));
        ok("array_to_text", DEFAULT, &[array("{t,f}", 16), t(",")], t("t,f"));
        ok("array_to_text", DEFAULT, &[array(r#"{"1 2",3}"#, 30), t(";")], t("1 2;3"));
        ok("array_to_text", DEFAULT, &[array("{1,2}", 21), t("é")], t("1é2"));
        ok("array_to_text", DEFAULT, &[array("{1.50,2}", 1700), t(",")], t("1.50,2"));
        ok("array_to_text", DEFAULT, &[array(r#"{"a b",c}"#, 1043), t(",")], t("a b,c"));
        ok("array_to_text", DEFAULT, &[array(r#"{"\\x01ff"}"#, 17), t(",")], t("\\x01ff"));
    }

    #[test]
    fn receive_functions_check_the_encoding() {
        for symbol in ["textrecv", "unknownrecv"] {
            ok(symbol, DEFAULT, &[bx("")], t(""));
            ok(symbol, DEFAULT, &[bx("68c3a9f09f9880")], t("hé\u{1f600}"));
            for (bytes, shown) in [
                ("ff", "0xff"),
                ("61c3", "0xc3"),
                ("6100", "0x00"),
                ("e28261", "0xe2 0x82 0x61"),
                ("f0808080", "0xf0 0x80 0x80 0x80"),
                ("eda080", "0xed 0xa0 0x80"),
                ("c080", "0xc0 0x80"),
                ("f09f98", "0xf0 0x9f 0x98"),
                ("80", "0x80"),
                ("f8888080", "0xf8"),
                ("f4908080", "0xf4 0x90 0x80 0x80"),
            ] {
                let message = format!("invalid byte sequence for encoding \"UTF8\": {shown}");
                err_full(symbol, DEFAULT, &[bx(bytes)], "22021", &message, None, None);
            }
        }
        ok("bytearecv", DEFAULT, &[bx("00ff80")], bx("00ff80"));
    }

    /// `select encode(unknownsend(unknownin('abc')), 'hex')`.
    #[test]
    fn unknownin_keeps_the_text() {
        ok("unknownin", DEFAULT, &[t("abc")], t("abc"));
        ok("unknownin", DEFAULT, &[t("")], t(""));
    }

    /// The errors of the reference server for two columns with the
    /// collations "C" and "POSIX", which give an expression no collation.
    #[test]
    fn a_function_that_compares_needs_a_collation() {
        let message = "could not determine which collation to use for string comparison";
        let hint = Some("Use the COLLATE clause to set the collation explicitly.");
        for symbol in [
            "texteq",
            "textne",
            "text_lt",
            "text_le",
            "text_gt",
            "text_ge",
            "bttextcmp",
            "text_larger",
            "text_smaller",
            "textpos",
            "text_starts_with",
            "nameeqtext",
            "texteqname",
            "namenetext",
            "textnename",
            "btnametextcmp",
            "bttextnamecmp",
            "namelttext",
            "textgename",
        ] {
            err_full(symbol, 0, &[t("a"), t("b")], "42P22", message, None, hint);
        }
        err_full(
            "replace_text",
            0,
            &[t("a"), t("b"), t("x")],
            "42P22",
            message,
            None,
            hint,
        );
        err_full(
            "split_part",
            0,
            &[t("a"), t("b"), i(1)],
            "42P22",
            message,
            None,
            hint,
        );
        check_error(
            rows_of("text_to_table_null", 0, &[t("a"), t(","), t("b")]),
            "text_to_table_null",
            "42P22",
            message,
            None,
            hint,
        );
        err_full(
            "text_to_array_null",
            0,
            &[t("a"), t(","), t("b")],
            "42P22",
            message,
            None,
            hint,
        );
        // The operators of text_pattern_ops and the functions that do not
        // compare do not need one.
        ok("text_pattern_lt", 0, &[t("a"), t("b")], bo(true));
        ok("textcat", 0, &[t("a"), t("b")], t("ab"));
        ok("replace_text", 0, &[t(""), t("b"), t("x")], t(""));
    }

    /// The locale of the database is the builtin `C.UTF-8`, which orders
    /// by code point. The values are those of the reference server for the
    /// collation `pg_c_utf8`, which has the same locale.
    #[test]
    fn the_default_collation_orders_by_code_point() {
        ok("text_lt", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("text_ge", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("text_larger", DEFAULT, &[t("a"), t("B")], t("a"));
        ok("text_smaller", DEFAULT, &[t("a"), t("B")], t("B"));
        sign("bttextcmp", DEFAULT, &[t("a"), t("B")], 1);
    }

    /// For a collation of libc or of ICU, the reference server orders
    /// these texts with the locale of glibc or with ICU. The port has
    /// neither, so it refuses.
    #[test]
    fn an_order_of_the_libc_or_icu_provider_is_refused() {
        let libc = "The collation orders text by the locale \"en_US.utf8\" of the libc provider, which is not available.";
        for symbol in [
            "text_lt",
            "text_le",
            "text_gt",
            "text_ge",
            "bttextcmp",
            "text_larger",
            "text_smaller",
        ] {
            err_full(
                symbol,
                EN_US,
                &[t("a"), t("B")],
                "0A000",
                "collation \"en_US\" is not supported",
                Some(libc),
                None,
            );
            let result = call(symbol, UND_X_ICU, &[t("a"), t("B")]);
            assert!(
                matches!(result, Err(turso_core::LimboError::Dialect(error)) if error.code == "0A000")
            );
            // Equal bytes are equal in each collation.
            assert!(call(symbol, EN_US, &[t("a"), t("a")]).is_ok());
        }
        // A nondeterministic collation needs the provider for equality
        // too. No built-in collation is nondeterministic.
    }

    #[test]
    #[rustfmt::skip]
    fn text_input_and_output() {
        ok("textin", DEFAULT, &[t("")], t(""));
        ok("textin", DEFAULT, &[t("abc")], t("abc"));
        ok("textin", DEFAULT, &[t("héllo wörld")], t("héllo wörld"));
        ok("textout", DEFAULT, &[t("")], t(""));
        ok("textout", DEFAULT, &[t("a\u{1f600}b")], t("a\u{1f600}b"));
        ok("unknownout", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("textsend", DEFAULT, &[t("")], bx(""));
        ok("textsend", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], bx("e697a5e69cace8aa9e"));
        ok("unknownsend", DEFAULT, &[t("héllo wörld")], bx("68c3a96c6c6f2077c3b6726c64"));
        ok("text_name", DEFAULT, &[t("")], t(""));
        ok("text_name", DEFAULT, &[t("abc")], t("abc"));
        ok("text_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("text_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("text_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("text_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("text_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé"));
        ok("text_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\u{65e5}")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("text_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\u{1f600}")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("text_name", DEFAULT, &[t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}")], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"));
        ok("name_text", DEFAULT, &[t("")], t(""));
        ok("name_text", DEFAULT, &[t("pg_class")], t("pg_class"));
        ok("name_text", DEFAULT, &[t("héllo wörld")], t("héllo wörld"));
    }

    #[test]
    #[rustfmt::skip]
    fn text_lengths_and_parts() {
        ok("textlen", DEFAULT, &[t("")], i(0));
        ok("textlen", DEFAULT, &[t("abc")], i(3));
        ok("textlen", DEFAULT, &[t("héllo wörld")], i(11));
        ok("textlen", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], i(3));
        ok("textlen", DEFAULT, &[t("a\u{1f600}b")], i(3));
        ok("textoctetlen", DEFAULT, &[t("")], i(0));
        ok("textoctetlen", DEFAULT, &[t("abc")], i(3));
        ok("textoctetlen", DEFAULT, &[t("héllo wörld")], i(13));
        ok("textoctetlen", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], i(9));
        ok("textoctetlen", DEFAULT, &[t("a\u{1f600}b")], i(6));
        ok("textcat", DEFAULT, &[t(""), t("")], t(""));
        ok("textcat", DEFAULT, &[t("abc"), t("")], t("abc"));
        ok("textcat", DEFAULT, &[t(""), t("abc")], t("abc"));
        ok("textcat", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}")], t("héllo wörld\u{65e5}\u{672c}\u{8a9e}"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(1), i(3)], t("abc"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(2), i(2)], t("bc"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(0), i(2)], t("a"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(0), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(0), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(-1), i(3)], t("a"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(-5), i(3)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(-5), i(7)], t("a"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(3), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(3), i(100)], t("cdef"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(6), i(1)], t("f"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(7), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(100), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(1), i(2147483647)], t("abcdef"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(2), i(2147483647)], t("bcdef"));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(2147483647), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(2147483647), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(-2147483648), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(-2147483648), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(-1), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("abcdef"), i(2147483647), i(0)], t(""));
        err("text_substr", DEFAULT, &[t("abcdef"), i(3), i(-1)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t("abcdef"), i(1), i(-2147483648)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t("abcdef"), i(-2147483648), i(-1)], "22011", "negative substring length not allowed");
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(1), i(3)], t("hél"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(2), i(2)], t("él"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(0), i(2)], t("h"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(0), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(0), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(-1), i(3)], t("h"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(-5), i(3)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(-5), i(7)], t("h"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(3), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(3), i(100)], t("llo wörld"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(6), i(1)], t(" "));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(7), i(1)], t("w"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(100), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(1), i(2147483647)], t("héllo wörld"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(2), i(2147483647)], t("éllo wörld"));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(2147483647), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(2147483647), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(-2147483648), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(-2147483648), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(-1), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("héllo wörld"), i(2147483647), i(0)], t(""));
        err("text_substr", DEFAULT, &[t("héllo wörld"), i(3), i(-1)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t("héllo wörld"), i(1), i(-2147483648)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t("héllo wörld"), i(-2147483648), i(-1)], "22011", "negative substring length not allowed");
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(1), i(3)], t("a\u{1f600}b"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(2), i(2)], t("\u{1f600}b"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(0), i(2)], t("a"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(0), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(0), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(-1), i(3)], t("a"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(-5), i(3)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(-5), i(7)], t("a"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(3), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(3), i(100)], t("b"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(6), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(7), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(100), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(1), i(2147483647)], t("a\u{1f600}b"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(2), i(2147483647)], t("\u{1f600}b"));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(2147483647), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(2147483647), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(-1), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(2147483647), i(0)], t(""));
        err("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(3), i(-1)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(1), i(-2147483648)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648), i(-1)], "22011", "negative substring length not allowed");
        ok("text_substr", DEFAULT, &[t(""), i(1), i(3)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(2), i(2)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(0), i(2)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(0), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(0), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(-1), i(3)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(-5), i(3)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(-5), i(7)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(3), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(3), i(100)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(6), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(7), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(100), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(1), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(2), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(2147483647), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(2147483647), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(-2147483648), i(2147483647)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(-2147483648), i(0)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(-1), i(1)], t(""));
        ok("text_substr", DEFAULT, &[t(""), i(2147483647), i(0)], t(""));
        err("text_substr", DEFAULT, &[t(""), i(3), i(-1)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t(""), i(1), i(-2147483648)], "22011", "negative substring length not allowed");
        err("text_substr", DEFAULT, &[t(""), i(-2147483648), i(-1)], "22011", "negative substring length not allowed");
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(1)], t("abcdef"));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(2)], t("bcdef"));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(0)], t("abcdef"));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(-1)], t("abcdef"));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(-100)], t("abcdef"));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(6)], t("f"));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(7)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(100)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(2147483647)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("abcdef"), i(-2147483648)], t("abcdef"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(1)], t("héllo wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(2)], t("éllo wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(0)], t("héllo wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(-1)], t("héllo wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(-100)], t("héllo wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(6)], t(" wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(7)], t("wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(100)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(2147483647)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("héllo wörld"), i(-2147483648)], t("héllo wörld"));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(1)], t("a\u{1f600}b"));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(2)], t("\u{1f600}b"));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(0)], t("a\u{1f600}b"));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(-1)], t("a\u{1f600}b"));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(-100)], t("a\u{1f600}b"));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(6)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(7)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(100)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(2147483647)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648)], t("a\u{1f600}b"));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(1)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(2)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(0)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(-1)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(-100)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(6)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(7)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(100)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(2147483647)], t(""));
        ok("text_substr_no_len", DEFAULT, &[t(""), i(-2147483648)], t(""));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(1), i(0)], t("XYabcdef"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(1), i(2)], t("XYcdef"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(2), i(1)], t("aXYcdef"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(3), i(100)], t("abXY"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(6), i(1)], t("abcdeXY"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(7), i(0)], t("abcdefXY"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(100), i(1)], t("abcdefXY"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(1), i(-1)], t("XYabcdef"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(3), i(-2)], t("abXYabcdef"));
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(3), i(-100)], t("abXYabcdef"));
        err("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(0), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(2147483647), i(1)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(2147483647), i(0)], t("abcdefXY"));
        err("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(1), i(2147483647)], "22003", "integer out of range");
        err("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(2), i(2147483647)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t("abcdef"), t("XY"), i(1), i(-2147483648)], t("XYabcdef"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(1), i(0)], t("\u{65e5}\u{672c}\u{8a9e}héllo wörld"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(1), i(2)], t("\u{65e5}\u{672c}\u{8a9e}llo wörld"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(2), i(1)], t("h\u{65e5}\u{672c}\u{8a9e}llo wörld"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(3), i(100)], t("hé\u{65e5}\u{672c}\u{8a9e}"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(6), i(1)], t("héllo\u{65e5}\u{672c}\u{8a9e}wörld"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(7), i(0)], t("héllo \u{65e5}\u{672c}\u{8a9e}wörld"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(100), i(1)], t("héllo wörld\u{65e5}\u{672c}\u{8a9e}"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(1), i(-1)], t("\u{65e5}\u{672c}\u{8a9e}héllo wörld"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(3), i(-2)], t("hé\u{65e5}\u{672c}\u{8a9e}héllo wörld"));
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(3), i(-100)], t("hé\u{65e5}\u{672c}\u{8a9e}héllo wörld"));
        err("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(0), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(2147483647), i(1)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(2147483647), i(0)], t("héllo wörld\u{65e5}\u{672c}\u{8a9e}"));
        err("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(1), i(2147483647)], "22003", "integer out of range");
        err("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(2), i(2147483647)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(1), i(-2147483648)], t("\u{65e5}\u{672c}\u{8a9e}héllo wörld"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(1), i(0)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(1), i(2)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(2), i(1)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(3), i(100)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(6), i(1)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(7), i(0)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(100), i(1)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(1), i(-1)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(3), i(-2)], t("x"));
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(3), i(-100)], t("x"));
        err("textoverlay", DEFAULT, &[t(""), t("x"), i(0), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t(""), t("x"), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t(""), t("x"), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t(""), t("x"), i(2147483647), i(1)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(2147483647), i(0)], t("x"));
        err("textoverlay", DEFAULT, &[t(""), t("x"), i(1), i(2147483647)], "22003", "integer out of range");
        err("textoverlay", DEFAULT, &[t(""), t("x"), i(2), i(2147483647)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t(""), t("x"), i(1), i(-2147483648)], t("x"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(1), i(0)], t("abc"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(1), i(2)], t("c"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(2), i(1)], t("ac"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(3), i(100)], t("ab"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(6), i(1)], t("abc"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(7), i(0)], t("abc"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(100), i(1)], t("abc"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(1), i(-1)], t("abc"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(3), i(-2)], t("ababc"));
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(3), i(-100)], t("ababc"));
        err("textoverlay", DEFAULT, &[t("abc"), t(""), i(0), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("abc"), t(""), i(-1), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("abc"), t(""), i(-2147483648), i(1)], "22011", "negative substring length not allowed");
        err("textoverlay", DEFAULT, &[t("abc"), t(""), i(2147483647), i(1)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(2147483647), i(0)], t("abc"));
        err("textoverlay", DEFAULT, &[t("abc"), t(""), i(1), i(2147483647)], "22003", "integer out of range");
        err("textoverlay", DEFAULT, &[t("abc"), t(""), i(2), i(2147483647)], "22003", "integer out of range");
        ok("textoverlay", DEFAULT, &[t("abc"), t(""), i(1), i(-2147483648)], t("abc"));
        ok("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(1)], t("XYcdef"));
        ok("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(2)], t("aXYdef"));
        ok("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(3)], t("abXYef"));
        ok("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(4)], t("abcXYf"));
        ok("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(100)], t("abcdefXY"));
        err("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(0)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(-1)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(2147483647)], "22003", "integer out of range");
        err("textoverlay_no_len", DEFAULT, &[t("abcdef"), t("XY"), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(1)], t("\u{65e5}\u{672c}\u{8a9e}lo wörld"));
        ok("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(2)], t("h\u{65e5}\u{672c}\u{8a9e}o wörld"));
        ok("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(3)], t("hé\u{65e5}\u{672c}\u{8a9e} wörld"));
        ok("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(4)], t("hél\u{65e5}\u{672c}\u{8a9e}wörld"));
        ok("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(100)], t("héllo wörld\u{65e5}\u{672c}\u{8a9e}"));
        err("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(0)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(-1)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(2147483647)], "22003", "integer out of range");
        err("textoverlay_no_len", DEFAULT, &[t("héllo wörld"), t("\u{65e5}\u{672c}\u{8a9e}"), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(1)], t("x"));
        ok("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(2)], t("x"));
        ok("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(3)], t("x"));
        ok("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(4)], t("x"));
        ok("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(100)], t("x"));
        err("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(0)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(-1)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(2147483647)], "22003", "integer out of range");
        err("textoverlay_no_len", DEFAULT, &[t(""), t("x"), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(1)], t("abc"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(2)], t("abc"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(3)], t("abc"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(4)], t("abc"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(100)], t("abc"));
        err("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(0)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(-1)], "22011", "negative substring length not allowed");
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(2147483647)], t("abc"));
        err("textoverlay_no_len", DEFAULT, &[t("abc"), t(""), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(1)], t("wxyz"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(2)], t("awxyz"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(3)], t("abwxyz"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(4)], t("abcwxyz"));
        ok("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(100)], t("abcwxyz"));
        err("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(0)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(-1)], "22011", "negative substring length not allowed");
        err("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(2147483647)], "22003", "integer out of range");
        err("textoverlay_no_len", DEFAULT, &[t("abc"), t("wxyz"), i(-2147483648)], "22011", "negative substring length not allowed");
        ok("text_left", DEFAULT, &[t("abcdef"), i(0)], t(""));
        ok("text_left", DEFAULT, &[t("abcdef"), i(1)], t("a"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(2)], t("ab"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(5)], t("abcde"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(6)], t("abcdef"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(7)], t("abcdef"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(100)], t("abcdef"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-1)], t("abcde"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-2)], t("abcd"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-5)], t("a"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-6)], t(""));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-7)], t(""));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-100)], t(""));
        ok("text_left", DEFAULT, &[t("abcdef"), i(2147483647)], t("abcdef"));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-2147483648)], t(""));
        ok("text_left", DEFAULT, &[t("abcdef"), i(-2147483647)], t(""));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(0)], t(""));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(1)], t("h"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(2)], t("hé"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(5)], t("héllo"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(6)], t("héllo "));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(7)], t("héllo w"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(100)], t("héllo wörld"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-1)], t("héllo wörl"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-2)], t("héllo wör"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-5)], t("héllo "));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-6)], t("héllo"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-7)], t("héll"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-100)], t(""));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(2147483647)], t("héllo wörld"));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-2147483648)], t(""));
        ok("text_left", DEFAULT, &[t("héllo wörld"), i(-2147483647)], t(""));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(0)], t(""));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(1)], t("a"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(2)], t("a\u{1f600}"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(5)], t("a\u{1f600}b"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(6)], t("a\u{1f600}b"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(7)], t("a\u{1f600}b"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(100)], t("a\u{1f600}b"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-1)], t("a\u{1f600}"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-2)], t("a"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-5)], t(""));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-6)], t(""));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-7)], t(""));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-100)], t(""));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(2147483647)], t("a\u{1f600}b"));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648)], t(""));
        ok("text_left", DEFAULT, &[t("a\u{1f600}b"), i(-2147483647)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(0)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(1)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(2)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(5)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(6)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(7)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(100)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-1)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-2)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-5)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-6)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-7)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-100)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(2147483647)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-2147483648)], t(""));
        ok("text_left", DEFAULT, &[t(""), i(-2147483647)], t(""));
        ok("text_right", DEFAULT, &[t("abcdef"), i(0)], t(""));
        ok("text_right", DEFAULT, &[t("abcdef"), i(1)], t("f"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(2)], t("ef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(5)], t("bcdef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(6)], t("abcdef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(7)], t("abcdef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(100)], t("abcdef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-1)], t("bcdef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-2)], t("cdef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-5)], t("f"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-6)], t(""));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-7)], t(""));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-100)], t(""));
        ok("text_right", DEFAULT, &[t("abcdef"), i(2147483647)], t("abcdef"));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-2147483648)], t(""));
        ok("text_right", DEFAULT, &[t("abcdef"), i(-2147483647)], t(""));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(0)], t(""));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(1)], t("d"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(2)], t("ld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(5)], t("wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(6)], t(" wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(7)], t("o wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(100)], t("héllo wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-1)], t("éllo wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-2)], t("llo wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-5)], t(" wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-6)], t("wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-7)], t("örld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-100)], t(""));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(2147483647)], t("héllo wörld"));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-2147483648)], t(""));
        ok("text_right", DEFAULT, &[t("héllo wörld"), i(-2147483647)], t(""));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(0)], t(""));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(1)], t("b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(2)], t("\u{1f600}b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(5)], t("a\u{1f600}b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(6)], t("a\u{1f600}b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(7)], t("a\u{1f600}b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(100)], t("a\u{1f600}b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-1)], t("\u{1f600}b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-2)], t("b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-5)], t(""));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-6)], t(""));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-7)], t(""));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-100)], t(""));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(2147483647)], t("a\u{1f600}b"));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648)], t(""));
        ok("text_right", DEFAULT, &[t("a\u{1f600}b"), i(-2147483647)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(0)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(1)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(2)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(5)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(6)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(7)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(100)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-1)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-2)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-5)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-6)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-7)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-100)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(2147483647)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-2147483648)], t(""));
        ok("text_right", DEFAULT, &[t(""), i(-2147483647)], t(""));
        ok("text_reverse", DEFAULT, &[t("")], t(""));
        ok("text_reverse", DEFAULT, &[t("a")], t("a"));
        ok("text_reverse", DEFAULT, &[t("abc")], t("cba"));
        ok("text_reverse", DEFAULT, &[t("héllo wörld")], t("dlröw olléh"));
        ok("text_reverse", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{8a9e}\u{672c}\u{65e5}"));
        ok("text_reverse", DEFAULT, &[t("a\u{1f600}b")], t("b\u{1f600}a"));
        ok("text_reverse", DEFAULT, &[t("e\u{301}x")], t("x\u{301}e"));
    }

    #[test]
    #[rustfmt::skip]
    fn text_comparisons_in_a_byte_order() {
        ok("texteq", C, &[t(""), t("")], bo(true));
        ok("texteq", C, &[t("a"), t("a")], bo(true));
        ok("texteq", C, &[t("a"), t("b")], bo(false));
        ok("texteq", C, &[t("b"), t("a")], bo(false));
        ok("texteq", C, &[t("a"), t("B")], bo(false));
        ok("texteq", C, &[t("B"), t("a")], bo(false));
        ok("texteq", C, &[t("abc"), t("abd")], bo(false));
        ok("texteq", C, &[t("abc"), t("ab")], bo(false));
        ok("texteq", C, &[t("ab"), t("abc")], bo(false));
        ok("texteq", C, &[t(""), t("a")], bo(false));
        ok("texteq", C, &[t("a"), t("")], bo(false));
        ok("texteq", C, &[t("a"), t("c")], bo(false));
        ok("texteq", C, &[t("é"), t("e")], bo(false));
        ok("texteq", C, &[t("é"), t("f")], bo(false));
        ok("texteq", C, &[t("e"), t("é")], bo(false));
        ok("texteq", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("texteq", C, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("texteq", C, &[t("a b"), t("ab")], bo(false));
        ok("texteq", C, &[t("a-b"), t("ab")], bo(false));
        ok("texteq", C, &[t("A"), t("a")], bo(false));
        ok("texteq", C, &[t("Z"), t("a")], bo(false));
        ok("texteq", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("texteq", C, &[t("é"), t("e\u{301}")], bo(false));
        ok("textne", C, &[t(""), t("")], bo(false));
        ok("textne", C, &[t("a"), t("a")], bo(false));
        ok("textne", C, &[t("a"), t("b")], bo(true));
        ok("textne", C, &[t("b"), t("a")], bo(true));
        ok("textne", C, &[t("a"), t("B")], bo(true));
        ok("textne", C, &[t("B"), t("a")], bo(true));
        ok("textne", C, &[t("abc"), t("abd")], bo(true));
        ok("textne", C, &[t("abc"), t("ab")], bo(true));
        ok("textne", C, &[t("ab"), t("abc")], bo(true));
        ok("textne", C, &[t(""), t("a")], bo(true));
        ok("textne", C, &[t("a"), t("")], bo(true));
        ok("textne", C, &[t("a"), t("c")], bo(true));
        ok("textne", C, &[t("é"), t("e")], bo(true));
        ok("textne", C, &[t("é"), t("f")], bo(true));
        ok("textne", C, &[t("e"), t("é")], bo(true));
        ok("textne", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("textne", C, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("textne", C, &[t("a b"), t("ab")], bo(true));
        ok("textne", C, &[t("a-b"), t("ab")], bo(true));
        ok("textne", C, &[t("A"), t("a")], bo(true));
        ok("textne", C, &[t("Z"), t("a")], bo(true));
        ok("textne", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("textne", C, &[t("é"), t("e\u{301}")], bo(true));
        ok("text_lt", C, &[t(""), t("")], bo(false));
        ok("text_lt", C, &[t("a"), t("a")], bo(false));
        ok("text_lt", C, &[t("a"), t("b")], bo(true));
        ok("text_lt", C, &[t("b"), t("a")], bo(false));
        ok("text_lt", C, &[t("a"), t("B")], bo(false));
        ok("text_lt", C, &[t("B"), t("a")], bo(true));
        ok("text_lt", C, &[t("abc"), t("abd")], bo(true));
        ok("text_lt", C, &[t("abc"), t("ab")], bo(false));
        ok("text_lt", C, &[t("ab"), t("abc")], bo(true));
        ok("text_lt", C, &[t(""), t("a")], bo(true));
        ok("text_lt", C, &[t("a"), t("")], bo(false));
        ok("text_lt", C, &[t("a"), t("c")], bo(true));
        ok("text_lt", C, &[t("é"), t("e")], bo(false));
        ok("text_lt", C, &[t("é"), t("f")], bo(false));
        ok("text_lt", C, &[t("e"), t("é")], bo(true));
        ok("text_lt", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("text_lt", C, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("text_lt", C, &[t("a b"), t("ab")], bo(true));
        ok("text_lt", C, &[t("a-b"), t("ab")], bo(true));
        ok("text_lt", C, &[t("A"), t("a")], bo(true));
        ok("text_lt", C, &[t("Z"), t("a")], bo(true));
        ok("text_lt", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("text_lt", C, &[t("é"), t("e\u{301}")], bo(false));
        ok("text_le", C, &[t(""), t("")], bo(true));
        ok("text_le", C, &[t("a"), t("a")], bo(true));
        ok("text_le", C, &[t("a"), t("b")], bo(true));
        ok("text_le", C, &[t("b"), t("a")], bo(false));
        ok("text_le", C, &[t("a"), t("B")], bo(false));
        ok("text_le", C, &[t("B"), t("a")], bo(true));
        ok("text_le", C, &[t("abc"), t("abd")], bo(true));
        ok("text_le", C, &[t("abc"), t("ab")], bo(false));
        ok("text_le", C, &[t("ab"), t("abc")], bo(true));
        ok("text_le", C, &[t(""), t("a")], bo(true));
        ok("text_le", C, &[t("a"), t("")], bo(false));
        ok("text_le", C, &[t("a"), t("c")], bo(true));
        ok("text_le", C, &[t("é"), t("e")], bo(false));
        ok("text_le", C, &[t("é"), t("f")], bo(false));
        ok("text_le", C, &[t("e"), t("é")], bo(true));
        ok("text_le", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("text_le", C, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("text_le", C, &[t("a b"), t("ab")], bo(true));
        ok("text_le", C, &[t("a-b"), t("ab")], bo(true));
        ok("text_le", C, &[t("A"), t("a")], bo(true));
        ok("text_le", C, &[t("Z"), t("a")], bo(true));
        ok("text_le", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("text_le", C, &[t("é"), t("e\u{301}")], bo(false));
        ok("text_gt", C, &[t(""), t("")], bo(false));
        ok("text_gt", C, &[t("a"), t("a")], bo(false));
        ok("text_gt", C, &[t("a"), t("b")], bo(false));
        ok("text_gt", C, &[t("b"), t("a")], bo(true));
        ok("text_gt", C, &[t("a"), t("B")], bo(true));
        ok("text_gt", C, &[t("B"), t("a")], bo(false));
        ok("text_gt", C, &[t("abc"), t("abd")], bo(false));
        ok("text_gt", C, &[t("abc"), t("ab")], bo(true));
        ok("text_gt", C, &[t("ab"), t("abc")], bo(false));
        ok("text_gt", C, &[t(""), t("a")], bo(false));
        ok("text_gt", C, &[t("a"), t("")], bo(true));
        ok("text_gt", C, &[t("a"), t("c")], bo(false));
        ok("text_gt", C, &[t("é"), t("e")], bo(true));
        ok("text_gt", C, &[t("é"), t("f")], bo(true));
        ok("text_gt", C, &[t("e"), t("é")], bo(false));
        ok("text_gt", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("text_gt", C, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("text_gt", C, &[t("a b"), t("ab")], bo(false));
        ok("text_gt", C, &[t("a-b"), t("ab")], bo(false));
        ok("text_gt", C, &[t("A"), t("a")], bo(false));
        ok("text_gt", C, &[t("Z"), t("a")], bo(false));
        ok("text_gt", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("text_gt", C, &[t("é"), t("e\u{301}")], bo(true));
        ok("text_ge", C, &[t(""), t("")], bo(true));
        ok("text_ge", C, &[t("a"), t("a")], bo(true));
        ok("text_ge", C, &[t("a"), t("b")], bo(false));
        ok("text_ge", C, &[t("b"), t("a")], bo(true));
        ok("text_ge", C, &[t("a"), t("B")], bo(true));
        ok("text_ge", C, &[t("B"), t("a")], bo(false));
        ok("text_ge", C, &[t("abc"), t("abd")], bo(false));
        ok("text_ge", C, &[t("abc"), t("ab")], bo(true));
        ok("text_ge", C, &[t("ab"), t("abc")], bo(false));
        ok("text_ge", C, &[t(""), t("a")], bo(false));
        ok("text_ge", C, &[t("a"), t("")], bo(true));
        ok("text_ge", C, &[t("a"), t("c")], bo(false));
        ok("text_ge", C, &[t("é"), t("e")], bo(true));
        ok("text_ge", C, &[t("é"), t("f")], bo(true));
        ok("text_ge", C, &[t("e"), t("é")], bo(false));
        ok("text_ge", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("text_ge", C, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("text_ge", C, &[t("a b"), t("ab")], bo(false));
        ok("text_ge", C, &[t("a-b"), t("ab")], bo(false));
        ok("text_ge", C, &[t("A"), t("a")], bo(false));
        ok("text_ge", C, &[t("Z"), t("a")], bo(false));
        ok("text_ge", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("text_ge", C, &[t("é"), t("e\u{301}")], bo(true));
        sign("bttextcmp", C, &[t(""), t("")], 0);
        sign("bttextcmp", C, &[t("a"), t("a")], 0);
        sign("bttextcmp", C, &[t("a"), t("b")], -1);
        sign("bttextcmp", C, &[t("b"), t("a")], 1);
        sign("bttextcmp", C, &[t("a"), t("B")], 31);
        sign("bttextcmp", C, &[t("B"), t("a")], -31);
        sign("bttextcmp", C, &[t("abc"), t("abd")], -1);
        sign("bttextcmp", C, &[t("abc"), t("ab")], 1);
        sign("bttextcmp", C, &[t("ab"), t("abc")], -1);
        sign("bttextcmp", C, &[t(""), t("a")], -1);
        sign("bttextcmp", C, &[t("a"), t("")], 1);
        sign("bttextcmp", C, &[t("a"), t("c")], -2);
        sign("bttextcmp", C, &[t("é"), t("e")], 94);
        sign("bttextcmp", C, &[t("é"), t("f")], 93);
        sign("bttextcmp", C, &[t("e"), t("é")], -94);
        sign("bttextcmp", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], 1);
        sign("bttextcmp", C, &[t("a\u{1f600}b"), t("a")], 1);
        sign("bttextcmp", C, &[t("a b"), t("ab")], -1);
        sign("bttextcmp", C, &[t("a-b"), t("ab")], -1);
        sign("bttextcmp", C, &[t("A"), t("a")], -32);
        sign("bttextcmp", C, &[t("Z"), t("a")], -7);
        sign("bttextcmp", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], -1);
        sign("bttextcmp", C, &[t("é"), t("e\u{301}")], 1);
        ok("text_larger", C, &[t(""), t("")], t(""));
        ok("text_larger", C, &[t("a"), t("a")], t("a"));
        ok("text_larger", C, &[t("a"), t("b")], t("b"));
        ok("text_larger", C, &[t("b"), t("a")], t("b"));
        ok("text_larger", C, &[t("a"), t("B")], t("a"));
        ok("text_larger", C, &[t("B"), t("a")], t("a"));
        ok("text_larger", C, &[t("abc"), t("abd")], t("abd"));
        ok("text_larger", C, &[t("abc"), t("ab")], t("abc"));
        ok("text_larger", C, &[t("ab"), t("abc")], t("abc"));
        ok("text_larger", C, &[t(""), t("a")], t("a"));
        ok("text_larger", C, &[t("a"), t("")], t("a"));
        ok("text_larger", C, &[t("a"), t("c")], t("c"));
        ok("text_larger", C, &[t("é"), t("e")], t("é"));
        ok("text_larger", C, &[t("é"), t("f")], t("é"));
        ok("text_larger", C, &[t("e"), t("é")], t("é"));
        ok("text_larger", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("text_larger", C, &[t("a\u{1f600}b"), t("a")], t("a\u{1f600}b"));
        ok("text_larger", C, &[t("a b"), t("ab")], t("ab"));
        ok("text_larger", C, &[t("a-b"), t("ab")], t("ab"));
        ok("text_larger", C, &[t("A"), t("a")], t("a"));
        ok("text_larger", C, &[t("Z"), t("a")], t("a"));
        ok("text_larger", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy"));
        ok("text_larger", C, &[t("é"), t("e\u{301}")], t("é"));
        ok("text_smaller", C, &[t(""), t("")], t(""));
        ok("text_smaller", C, &[t("a"), t("a")], t("a"));
        ok("text_smaller", C, &[t("a"), t("b")], t("a"));
        ok("text_smaller", C, &[t("b"), t("a")], t("a"));
        ok("text_smaller", C, &[t("a"), t("B")], t("B"));
        ok("text_smaller", C, &[t("B"), t("a")], t("B"));
        ok("text_smaller", C, &[t("abc"), t("abd")], t("abc"));
        ok("text_smaller", C, &[t("abc"), t("ab")], t("ab"));
        ok("text_smaller", C, &[t("ab"), t("abc")], t("ab"));
        ok("text_smaller", C, &[t(""), t("a")], t(""));
        ok("text_smaller", C, &[t("a"), t("")], t(""));
        ok("text_smaller", C, &[t("a"), t("c")], t("a"));
        ok("text_smaller", C, &[t("é"), t("e")], t("e"));
        ok("text_smaller", C, &[t("é"), t("f")], t("f"));
        ok("text_smaller", C, &[t("e"), t("é")], t("e"));
        ok("text_smaller", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], t("héllo wörld"));
        ok("text_smaller", C, &[t("a\u{1f600}b"), t("a")], t("a"));
        ok("text_smaller", C, &[t("a b"), t("ab")], t("a b"));
        ok("text_smaller", C, &[t("a-b"), t("ab")], t("a-b"));
        ok("text_smaller", C, &[t("A"), t("a")], t("A"));
        ok("text_smaller", C, &[t("Z"), t("a")], t("Z"));
        ok("text_smaller", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("text_smaller", C, &[t("é"), t("e\u{301}")], t("e\u{301}"));
        ok("texteq", POSIX, &[t("a"), t("b")], bo(false));
        ok("texteq", POSIX, &[t("a"), t("B")], bo(false));
        ok("texteq", POSIX, &[t("abc"), t("ab")], bo(false));
        ok("texteq", POSIX, &[t("é"), t("e")], bo(false));
        ok("textne", POSIX, &[t("a"), t("b")], bo(true));
        ok("textne", POSIX, &[t("a"), t("B")], bo(true));
        ok("textne", POSIX, &[t("abc"), t("ab")], bo(true));
        ok("textne", POSIX, &[t("é"), t("e")], bo(true));
        ok("text_lt", POSIX, &[t("a"), t("b")], bo(true));
        ok("text_lt", POSIX, &[t("a"), t("B")], bo(false));
        ok("text_lt", POSIX, &[t("abc"), t("ab")], bo(false));
        ok("text_lt", POSIX, &[t("é"), t("e")], bo(false));
        ok("text_le", POSIX, &[t("a"), t("b")], bo(true));
        ok("text_le", POSIX, &[t("a"), t("B")], bo(false));
        ok("text_le", POSIX, &[t("abc"), t("ab")], bo(false));
        ok("text_le", POSIX, &[t("é"), t("e")], bo(false));
        ok("text_gt", POSIX, &[t("a"), t("b")], bo(false));
        ok("text_gt", POSIX, &[t("a"), t("B")], bo(true));
        ok("text_gt", POSIX, &[t("abc"), t("ab")], bo(true));
        ok("text_gt", POSIX, &[t("é"), t("e")], bo(true));
        ok("text_ge", POSIX, &[t("a"), t("b")], bo(false));
        ok("text_ge", POSIX, &[t("a"), t("B")], bo(true));
        ok("text_ge", POSIX, &[t("abc"), t("ab")], bo(true));
        ok("text_ge", POSIX, &[t("é"), t("e")], bo(true));
        sign("bttextcmp", POSIX, &[t("a"), t("b")], -1);
        sign("bttextcmp", POSIX, &[t("a"), t("B")], 31);
        sign("bttextcmp", POSIX, &[t("abc"), t("ab")], 1);
        sign("bttextcmp", POSIX, &[t("é"), t("e")], 94);
        ok("text_larger", POSIX, &[t("a"), t("b")], t("b"));
        ok("text_larger", POSIX, &[t("a"), t("B")], t("a"));
        ok("text_larger", POSIX, &[t("abc"), t("ab")], t("abc"));
        ok("text_larger", POSIX, &[t("é"), t("e")], t("é"));
        ok("text_smaller", POSIX, &[t("a"), t("b")], t("a"));
        ok("text_smaller", POSIX, &[t("a"), t("B")], t("B"));
        ok("text_smaller", POSIX, &[t("abc"), t("ab")], t("ab"));
        ok("text_smaller", POSIX, &[t("é"), t("e")], t("e"));
        ok("texteq", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("texteq", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("texteq", UCS_BASIC, &[t("abc"), t("ab")], bo(false));
        ok("texteq", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("textne", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("textne", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("textne", UCS_BASIC, &[t("abc"), t("ab")], bo(true));
        ok("textne", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("text_lt", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("text_lt", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("text_lt", UCS_BASIC, &[t("abc"), t("ab")], bo(false));
        ok("text_lt", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("text_le", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("text_le", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("text_le", UCS_BASIC, &[t("abc"), t("ab")], bo(false));
        ok("text_le", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("text_gt", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("text_gt", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("text_gt", UCS_BASIC, &[t("abc"), t("ab")], bo(true));
        ok("text_gt", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("text_ge", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("text_ge", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("text_ge", UCS_BASIC, &[t("abc"), t("ab")], bo(true));
        ok("text_ge", UCS_BASIC, &[t("é"), t("e")], bo(true));
        sign("bttextcmp", UCS_BASIC, &[t("a"), t("b")], -1);
        sign("bttextcmp", UCS_BASIC, &[t("a"), t("B")], 31);
        sign("bttextcmp", UCS_BASIC, &[t("abc"), t("ab")], 1);
        sign("bttextcmp", UCS_BASIC, &[t("é"), t("e")], 94);
        ok("text_larger", UCS_BASIC, &[t("a"), t("b")], t("b"));
        ok("text_larger", UCS_BASIC, &[t("a"), t("B")], t("a"));
        ok("text_larger", UCS_BASIC, &[t("abc"), t("ab")], t("abc"));
        ok("text_larger", UCS_BASIC, &[t("é"), t("e")], t("é"));
        ok("text_smaller", UCS_BASIC, &[t("a"), t("b")], t("a"));
        ok("text_smaller", UCS_BASIC, &[t("a"), t("B")], t("B"));
        ok("text_smaller", UCS_BASIC, &[t("abc"), t("ab")], t("ab"));
        ok("text_smaller", UCS_BASIC, &[t("é"), t("e")], t("e"));
        ok("texteq", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("texteq", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("texteq", PG_C_UTF8, &[t("abc"), t("ab")], bo(false));
        ok("texteq", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("textne", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("textne", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("textne", PG_C_UTF8, &[t("abc"), t("ab")], bo(true));
        ok("textne", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("text_lt", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("text_lt", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("text_lt", PG_C_UTF8, &[t("abc"), t("ab")], bo(false));
        ok("text_lt", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("text_le", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("text_le", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("text_le", PG_C_UTF8, &[t("abc"), t("ab")], bo(false));
        ok("text_le", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("text_gt", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("text_gt", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("text_gt", PG_C_UTF8, &[t("abc"), t("ab")], bo(true));
        ok("text_gt", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("text_ge", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("text_ge", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("text_ge", PG_C_UTF8, &[t("abc"), t("ab")], bo(true));
        ok("text_ge", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        sign("bttextcmp", PG_C_UTF8, &[t("a"), t("b")], -1);
        sign("bttextcmp", PG_C_UTF8, &[t("a"), t("B")], 31);
        sign("bttextcmp", PG_C_UTF8, &[t("abc"), t("ab")], 1);
        sign("bttextcmp", PG_C_UTF8, &[t("é"), t("e")], 94);
        ok("text_larger", PG_C_UTF8, &[t("a"), t("b")], t("b"));
        ok("text_larger", PG_C_UTF8, &[t("a"), t("B")], t("a"));
        ok("text_larger", PG_C_UTF8, &[t("abc"), t("ab")], t("abc"));
        ok("text_larger", PG_C_UTF8, &[t("é"), t("e")], t("é"));
        ok("text_smaller", PG_C_UTF8, &[t("a"), t("b")], t("a"));
        ok("text_smaller", PG_C_UTF8, &[t("a"), t("B")], t("B"));
        ok("text_smaller", PG_C_UTF8, &[t("abc"), t("ab")], t("ab"));
        ok("text_smaller", PG_C_UTF8, &[t("é"), t("e")], t("e"));
        ok("texteq", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("texteq", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("texteq", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(false));
        ok("texteq", PG_UNICODE_FAST, &[t("é"), t("e")], bo(false));
        ok("textne", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("textne", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("textne", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(true));
        ok("textne", PG_UNICODE_FAST, &[t("é"), t("e")], bo(true));
        ok("text_lt", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("text_lt", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("text_lt", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(false));
        ok("text_lt", PG_UNICODE_FAST, &[t("é"), t("e")], bo(false));
        ok("text_le", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("text_le", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("text_le", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(false));
        ok("text_le", PG_UNICODE_FAST, &[t("é"), t("e")], bo(false));
        ok("text_gt", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("text_gt", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("text_gt", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(true));
        ok("text_gt", PG_UNICODE_FAST, &[t("é"), t("e")], bo(true));
        ok("text_ge", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("text_ge", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("text_ge", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(true));
        ok("text_ge", PG_UNICODE_FAST, &[t("é"), t("e")], bo(true));
        sign("bttextcmp", PG_UNICODE_FAST, &[t("a"), t("b")], -1);
        sign("bttextcmp", PG_UNICODE_FAST, &[t("a"), t("B")], 31);
        sign("bttextcmp", PG_UNICODE_FAST, &[t("abc"), t("ab")], 1);
        sign("bttextcmp", PG_UNICODE_FAST, &[t("é"), t("e")], 94);
        ok("text_larger", PG_UNICODE_FAST, &[t("a"), t("b")], t("b"));
        ok("text_larger", PG_UNICODE_FAST, &[t("a"), t("B")], t("a"));
        ok("text_larger", PG_UNICODE_FAST, &[t("abc"), t("ab")], t("abc"));
        ok("text_larger", PG_UNICODE_FAST, &[t("é"), t("e")], t("é"));
        ok("text_smaller", PG_UNICODE_FAST, &[t("a"), t("b")], t("a"));
        ok("text_smaller", PG_UNICODE_FAST, &[t("a"), t("B")], t("B"));
        ok("text_smaller", PG_UNICODE_FAST, &[t("abc"), t("ab")], t("ab"));
        ok("text_smaller", PG_UNICODE_FAST, &[t("é"), t("e")], t("e"));
    }

    #[test]
    #[rustfmt::skip]
    fn text_comparisons_in_other_collations() {
        ok("texteq", DEFAULT, &[t(""), t("")], bo(true));
        ok("texteq", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("texteq", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("texteq", DEFAULT, &[t("b"), t("a")], bo(false));
        ok("texteq", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("texteq", DEFAULT, &[t("B"), t("a")], bo(false));
        ok("texteq", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("texteq", DEFAULT, &[t("abc"), t("ab")], bo(false));
        ok("texteq", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("texteq", DEFAULT, &[t(""), t("a")], bo(false));
        ok("texteq", DEFAULT, &[t("a"), t("")], bo(false));
        ok("texteq", DEFAULT, &[t("a"), t("c")], bo(false));
        ok("texteq", DEFAULT, &[t("é"), t("e")], bo(false));
        ok("texteq", DEFAULT, &[t("é"), t("f")], bo(false));
        ok("texteq", DEFAULT, &[t("e"), t("é")], bo(false));
        ok("texteq", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("texteq", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("texteq", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("texteq", DEFAULT, &[t("a-b"), t("ab")], bo(false));
        ok("texteq", DEFAULT, &[t("A"), t("a")], bo(false));
        ok("texteq", DEFAULT, &[t("Z"), t("a")], bo(false));
        ok("texteq", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("texteq", DEFAULT, &[t("é"), t("e\u{301}")], bo(false));
        ok("textne", DEFAULT, &[t(""), t("")], bo(false));
        ok("textne", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("textne", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("textne", DEFAULT, &[t("b"), t("a")], bo(true));
        ok("textne", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("textne", DEFAULT, &[t("B"), t("a")], bo(true));
        ok("textne", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("textne", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("textne", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("textne", DEFAULT, &[t(""), t("a")], bo(true));
        ok("textne", DEFAULT, &[t("a"), t("")], bo(true));
        ok("textne", DEFAULT, &[t("a"), t("c")], bo(true));
        ok("textne", DEFAULT, &[t("é"), t("e")], bo(true));
        ok("textne", DEFAULT, &[t("é"), t("f")], bo(true));
        ok("textne", DEFAULT, &[t("e"), t("é")], bo(true));
        ok("textne", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("textne", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("textne", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("textne", DEFAULT, &[t("a-b"), t("ab")], bo(true));
        ok("textne", DEFAULT, &[t("A"), t("a")], bo(true));
        ok("textne", DEFAULT, &[t("Z"), t("a")], bo(true));
        ok("textne", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("textne", DEFAULT, &[t("é"), t("e\u{301}")], bo(true));
        ok("nameeqtext", DEFAULT, &[t(""), t("")], bo(true));
        ok("nameeqtext", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("nameeqtext", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("b"), t("a")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("B"), t("a")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("abc"), t("ab")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("nameeqtext", DEFAULT, &[t(""), t("a")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("a"), t("")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("a"), t("c")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("é"), t("e")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("é"), t("f")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("e"), t("é")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("a-b"), t("ab")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("A"), t("a")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("Z"), t("a")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("nameeqtext", DEFAULT, &[t("é"), t("e\u{301}")], bo(false));
        ok("texteqname", DEFAULT, &[t(""), t("")], bo(true));
        ok("texteqname", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("texteqname", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("texteqname", DEFAULT, &[t("b"), t("a")], bo(false));
        ok("texteqname", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("texteqname", DEFAULT, &[t("B"), t("a")], bo(false));
        ok("texteqname", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("texteqname", DEFAULT, &[t("abc"), t("ab")], bo(false));
        ok("texteqname", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("texteqname", DEFAULT, &[t(""), t("a")], bo(false));
        ok("texteqname", DEFAULT, &[t("a"), t("")], bo(false));
        ok("texteqname", DEFAULT, &[t("a"), t("c")], bo(false));
        ok("texteqname", DEFAULT, &[t("é"), t("e")], bo(false));
        ok("texteqname", DEFAULT, &[t("é"), t("f")], bo(false));
        ok("texteqname", DEFAULT, &[t("e"), t("é")], bo(false));
        ok("texteqname", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("texteqname", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("texteqname", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("texteqname", DEFAULT, &[t("a-b"), t("ab")], bo(false));
        ok("texteqname", DEFAULT, &[t("A"), t("a")], bo(false));
        ok("texteqname", DEFAULT, &[t("Z"), t("a")], bo(false));
        ok("texteqname", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("texteqname", DEFAULT, &[t("é"), t("e\u{301}")], bo(false));
        ok("namenetext", DEFAULT, &[t(""), t("")], bo(false));
        ok("namenetext", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("namenetext", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("namenetext", DEFAULT, &[t("b"), t("a")], bo(true));
        ok("namenetext", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("namenetext", DEFAULT, &[t("B"), t("a")], bo(true));
        ok("namenetext", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("namenetext", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("namenetext", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("namenetext", DEFAULT, &[t(""), t("a")], bo(true));
        ok("namenetext", DEFAULT, &[t("a"), t("")], bo(true));
        ok("namenetext", DEFAULT, &[t("a"), t("c")], bo(true));
        ok("namenetext", DEFAULT, &[t("é"), t("e")], bo(true));
        ok("namenetext", DEFAULT, &[t("é"), t("f")], bo(true));
        ok("namenetext", DEFAULT, &[t("e"), t("é")], bo(true));
        ok("namenetext", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("namenetext", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("namenetext", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("namenetext", DEFAULT, &[t("a-b"), t("ab")], bo(true));
        ok("namenetext", DEFAULT, &[t("A"), t("a")], bo(true));
        ok("namenetext", DEFAULT, &[t("Z"), t("a")], bo(true));
        ok("namenetext", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("namenetext", DEFAULT, &[t("é"), t("e\u{301}")], bo(true));
        ok("textnename", DEFAULT, &[t(""), t("")], bo(false));
        ok("textnename", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("textnename", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("textnename", DEFAULT, &[t("b"), t("a")], bo(true));
        ok("textnename", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("textnename", DEFAULT, &[t("B"), t("a")], bo(true));
        ok("textnename", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("textnename", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("textnename", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("textnename", DEFAULT, &[t(""), t("a")], bo(true));
        ok("textnename", DEFAULT, &[t("a"), t("")], bo(true));
        ok("textnename", DEFAULT, &[t("a"), t("c")], bo(true));
        ok("textnename", DEFAULT, &[t("é"), t("e")], bo(true));
        ok("textnename", DEFAULT, &[t("é"), t("f")], bo(true));
        ok("textnename", DEFAULT, &[t("e"), t("é")], bo(true));
        ok("textnename", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("textnename", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("textnename", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("textnename", DEFAULT, &[t("a-b"), t("ab")], bo(true));
        ok("textnename", DEFAULT, &[t("A"), t("a")], bo(true));
        ok("textnename", DEFAULT, &[t("Z"), t("a")], bo(true));
        ok("textnename", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("textnename", DEFAULT, &[t("é"), t("e\u{301}")], bo(true));
        ok("texteq", EN_US, &[t(""), t("")], bo(true));
        ok("texteq", EN_US, &[t("a"), t("a")], bo(true));
        ok("texteq", EN_US, &[t("a"), t("b")], bo(false));
        ok("texteq", EN_US, &[t("b"), t("a")], bo(false));
        ok("texteq", EN_US, &[t("a"), t("B")], bo(false));
        ok("texteq", EN_US, &[t("B"), t("a")], bo(false));
        ok("texteq", EN_US, &[t("abc"), t("abd")], bo(false));
        ok("texteq", EN_US, &[t("abc"), t("ab")], bo(false));
        ok("texteq", EN_US, &[t("ab"), t("abc")], bo(false));
        ok("texteq", EN_US, &[t(""), t("a")], bo(false));
        ok("texteq", EN_US, &[t("a"), t("")], bo(false));
        ok("texteq", EN_US, &[t("a"), t("c")], bo(false));
        ok("texteq", EN_US, &[t("é"), t("e")], bo(false));
        ok("texteq", EN_US, &[t("é"), t("f")], bo(false));
        ok("texteq", EN_US, &[t("e"), t("é")], bo(false));
        ok("texteq", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("texteq", EN_US, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("texteq", EN_US, &[t("a b"), t("ab")], bo(false));
        ok("texteq", EN_US, &[t("a-b"), t("ab")], bo(false));
        ok("texteq", EN_US, &[t("A"), t("a")], bo(false));
        ok("texteq", EN_US, &[t("Z"), t("a")], bo(false));
        ok("texteq", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("texteq", EN_US, &[t("é"), t("e\u{301}")], bo(false));
        ok("textne", EN_US, &[t(""), t("")], bo(false));
        ok("textne", EN_US, &[t("a"), t("a")], bo(false));
        ok("textne", EN_US, &[t("a"), t("b")], bo(true));
        ok("textne", EN_US, &[t("b"), t("a")], bo(true));
        ok("textne", EN_US, &[t("a"), t("B")], bo(true));
        ok("textne", EN_US, &[t("B"), t("a")], bo(true));
        ok("textne", EN_US, &[t("abc"), t("abd")], bo(true));
        ok("textne", EN_US, &[t("abc"), t("ab")], bo(true));
        ok("textne", EN_US, &[t("ab"), t("abc")], bo(true));
        ok("textne", EN_US, &[t(""), t("a")], bo(true));
        ok("textne", EN_US, &[t("a"), t("")], bo(true));
        ok("textne", EN_US, &[t("a"), t("c")], bo(true));
        ok("textne", EN_US, &[t("é"), t("e")], bo(true));
        ok("textne", EN_US, &[t("é"), t("f")], bo(true));
        ok("textne", EN_US, &[t("e"), t("é")], bo(true));
        ok("textne", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("textne", EN_US, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("textne", EN_US, &[t("a b"), t("ab")], bo(true));
        ok("textne", EN_US, &[t("a-b"), t("ab")], bo(true));
        ok("textne", EN_US, &[t("A"), t("a")], bo(true));
        ok("textne", EN_US, &[t("Z"), t("a")], bo(true));
        ok("textne", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("textne", EN_US, &[t("é"), t("e\u{301}")], bo(true));
        ok("nameeqtext", EN_US, &[t(""), t("")], bo(true));
        ok("nameeqtext", EN_US, &[t("a"), t("a")], bo(true));
        ok("nameeqtext", EN_US, &[t("a"), t("b")], bo(false));
        ok("nameeqtext", EN_US, &[t("b"), t("a")], bo(false));
        ok("nameeqtext", EN_US, &[t("a"), t("B")], bo(false));
        ok("nameeqtext", EN_US, &[t("B"), t("a")], bo(false));
        ok("nameeqtext", EN_US, &[t("abc"), t("abd")], bo(false));
        ok("nameeqtext", EN_US, &[t("abc"), t("ab")], bo(false));
        ok("nameeqtext", EN_US, &[t("ab"), t("abc")], bo(false));
        ok("nameeqtext", EN_US, &[t(""), t("a")], bo(false));
        ok("nameeqtext", EN_US, &[t("a"), t("")], bo(false));
        ok("nameeqtext", EN_US, &[t("a"), t("c")], bo(false));
        ok("nameeqtext", EN_US, &[t("é"), t("e")], bo(false));
        ok("nameeqtext", EN_US, &[t("é"), t("f")], bo(false));
        ok("nameeqtext", EN_US, &[t("e"), t("é")], bo(false));
        ok("nameeqtext", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("nameeqtext", EN_US, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("nameeqtext", EN_US, &[t("a b"), t("ab")], bo(false));
        ok("nameeqtext", EN_US, &[t("a-b"), t("ab")], bo(false));
        ok("nameeqtext", EN_US, &[t("A"), t("a")], bo(false));
        ok("nameeqtext", EN_US, &[t("Z"), t("a")], bo(false));
        ok("nameeqtext", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("nameeqtext", EN_US, &[t("é"), t("e\u{301}")], bo(false));
        ok("texteqname", EN_US, &[t(""), t("")], bo(true));
        ok("texteqname", EN_US, &[t("a"), t("a")], bo(true));
        ok("texteqname", EN_US, &[t("a"), t("b")], bo(false));
        ok("texteqname", EN_US, &[t("b"), t("a")], bo(false));
        ok("texteqname", EN_US, &[t("a"), t("B")], bo(false));
        ok("texteqname", EN_US, &[t("B"), t("a")], bo(false));
        ok("texteqname", EN_US, &[t("abc"), t("abd")], bo(false));
        ok("texteqname", EN_US, &[t("abc"), t("ab")], bo(false));
        ok("texteqname", EN_US, &[t("ab"), t("abc")], bo(false));
        ok("texteqname", EN_US, &[t(""), t("a")], bo(false));
        ok("texteqname", EN_US, &[t("a"), t("")], bo(false));
        ok("texteqname", EN_US, &[t("a"), t("c")], bo(false));
        ok("texteqname", EN_US, &[t("é"), t("e")], bo(false));
        ok("texteqname", EN_US, &[t("é"), t("f")], bo(false));
        ok("texteqname", EN_US, &[t("e"), t("é")], bo(false));
        ok("texteqname", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("texteqname", EN_US, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("texteqname", EN_US, &[t("a b"), t("ab")], bo(false));
        ok("texteqname", EN_US, &[t("a-b"), t("ab")], bo(false));
        ok("texteqname", EN_US, &[t("A"), t("a")], bo(false));
        ok("texteqname", EN_US, &[t("Z"), t("a")], bo(false));
        ok("texteqname", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("texteqname", EN_US, &[t("é"), t("e\u{301}")], bo(false));
        ok("namenetext", EN_US, &[t(""), t("")], bo(false));
        ok("namenetext", EN_US, &[t("a"), t("a")], bo(false));
        ok("namenetext", EN_US, &[t("a"), t("b")], bo(true));
        ok("namenetext", EN_US, &[t("b"), t("a")], bo(true));
        ok("namenetext", EN_US, &[t("a"), t("B")], bo(true));
        ok("namenetext", EN_US, &[t("B"), t("a")], bo(true));
        ok("namenetext", EN_US, &[t("abc"), t("abd")], bo(true));
        ok("namenetext", EN_US, &[t("abc"), t("ab")], bo(true));
        ok("namenetext", EN_US, &[t("ab"), t("abc")], bo(true));
        ok("namenetext", EN_US, &[t(""), t("a")], bo(true));
        ok("namenetext", EN_US, &[t("a"), t("")], bo(true));
        ok("namenetext", EN_US, &[t("a"), t("c")], bo(true));
        ok("namenetext", EN_US, &[t("é"), t("e")], bo(true));
        ok("namenetext", EN_US, &[t("é"), t("f")], bo(true));
        ok("namenetext", EN_US, &[t("e"), t("é")], bo(true));
        ok("namenetext", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("namenetext", EN_US, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("namenetext", EN_US, &[t("a b"), t("ab")], bo(true));
        ok("namenetext", EN_US, &[t("a-b"), t("ab")], bo(true));
        ok("namenetext", EN_US, &[t("A"), t("a")], bo(true));
        ok("namenetext", EN_US, &[t("Z"), t("a")], bo(true));
        ok("namenetext", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("namenetext", EN_US, &[t("é"), t("e\u{301}")], bo(true));
        ok("textnename", EN_US, &[t(""), t("")], bo(false));
        ok("textnename", EN_US, &[t("a"), t("a")], bo(false));
        ok("textnename", EN_US, &[t("a"), t("b")], bo(true));
        ok("textnename", EN_US, &[t("b"), t("a")], bo(true));
        ok("textnename", EN_US, &[t("a"), t("B")], bo(true));
        ok("textnename", EN_US, &[t("B"), t("a")], bo(true));
        ok("textnename", EN_US, &[t("abc"), t("abd")], bo(true));
        ok("textnename", EN_US, &[t("abc"), t("ab")], bo(true));
        ok("textnename", EN_US, &[t("ab"), t("abc")], bo(true));
        ok("textnename", EN_US, &[t(""), t("a")], bo(true));
        ok("textnename", EN_US, &[t("a"), t("")], bo(true));
        ok("textnename", EN_US, &[t("a"), t("c")], bo(true));
        ok("textnename", EN_US, &[t("é"), t("e")], bo(true));
        ok("textnename", EN_US, &[t("é"), t("f")], bo(true));
        ok("textnename", EN_US, &[t("e"), t("é")], bo(true));
        ok("textnename", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("textnename", EN_US, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("textnename", EN_US, &[t("a b"), t("ab")], bo(true));
        ok("textnename", EN_US, &[t("a-b"), t("ab")], bo(true));
        ok("textnename", EN_US, &[t("A"), t("a")], bo(true));
        ok("textnename", EN_US, &[t("Z"), t("a")], bo(true));
        ok("textnename", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("textnename", EN_US, &[t("é"), t("e\u{301}")], bo(true));
        ok("text_starts_with", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("text_starts_with", DEFAULT, &[t("abc"), t("abc")], bo(true));
        ok("text_starts_with", DEFAULT, &[t("abc"), t("abcd")], bo(false));
        ok("text_starts_with", DEFAULT, &[t("abc"), t("")], bo(true));
        ok("text_starts_with", DEFAULT, &[t(""), t("")], bo(true));
        ok("text_starts_with", DEFAULT, &[t(""), t("a")], bo(false));
        ok("text_starts_with", DEFAULT, &[t("abc"), t("b")], bo(false));
        ok("text_starts_with", DEFAULT, &[t("héllo wörld"), t("hé")], bo(true));
        ok("text_starts_with", DEFAULT, &[t("héllo wörld"), t("he")], bo(false));
        ok("text_starts_with", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}")], bo(true));
        ok("text_starts_with", DEFAULT, &[t("é"), t("e")], bo(false));
        ok("text_starts_with", C, &[t("abc"), t("ab")], bo(true));
        ok("text_starts_with", C, &[t("abc"), t("abc")], bo(true));
        ok("text_starts_with", C, &[t("abc"), t("abcd")], bo(false));
        ok("text_starts_with", C, &[t("abc"), t("")], bo(true));
        ok("text_starts_with", C, &[t(""), t("")], bo(true));
        ok("text_starts_with", C, &[t(""), t("a")], bo(false));
        ok("text_starts_with", C, &[t("abc"), t("b")], bo(false));
        ok("text_starts_with", C, &[t("héllo wörld"), t("hé")], bo(true));
        ok("text_starts_with", C, &[t("héllo wörld"), t("he")], bo(false));
        ok("text_starts_with", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}")], bo(true));
        ok("text_starts_with", C, &[t("é"), t("e")], bo(false));
        ok("text_starts_with", EN_US, &[t("abc"), t("ab")], bo(true));
        ok("text_starts_with", EN_US, &[t("abc"), t("abc")], bo(true));
        ok("text_starts_with", EN_US, &[t("abc"), t("abcd")], bo(false));
        ok("text_starts_with", EN_US, &[t("abc"), t("")], bo(true));
        ok("text_starts_with", EN_US, &[t(""), t("")], bo(true));
        ok("text_starts_with", EN_US, &[t(""), t("a")], bo(false));
        ok("text_starts_with", EN_US, &[t("abc"), t("b")], bo(false));
        ok("text_starts_with", EN_US, &[t("héllo wörld"), t("hé")], bo(true));
        ok("text_starts_with", EN_US, &[t("héllo wörld"), t("he")], bo(false));
        ok("text_starts_with", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}")], bo(true));
        ok("text_starts_with", EN_US, &[t("é"), t("e")], bo(false));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(true));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("abc"), t("abc")], bo(true));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("abc"), t("abcd")], bo(false));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("abc"), t("")], bo(true));
        ok("text_starts_with", PG_UNICODE_FAST, &[t(""), t("")], bo(true));
        ok("text_starts_with", PG_UNICODE_FAST, &[t(""), t("a")], bo(false));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("abc"), t("b")], bo(false));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("héllo wörld"), t("hé")], bo(true));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("héllo wörld"), t("he")], bo(false));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}")], bo(true));
        ok("text_starts_with", PG_UNICODE_FAST, &[t("é"), t("e")], bo(false));
    }

    #[test]
    #[rustfmt::skip]
    fn name_and_text_comparisons() {
        ok("nameeqtext", C, &[t(""), t("")], bo(true));
        ok("nameeqtext", C, &[t("a"), t("a")], bo(true));
        ok("nameeqtext", C, &[t("a"), t("b")], bo(false));
        ok("nameeqtext", C, &[t("b"), t("a")], bo(false));
        ok("nameeqtext", C, &[t("a"), t("B")], bo(false));
        ok("nameeqtext", C, &[t("B"), t("a")], bo(false));
        ok("nameeqtext", C, &[t("abc"), t("abd")], bo(false));
        ok("nameeqtext", C, &[t("abc"), t("ab")], bo(false));
        ok("nameeqtext", C, &[t("ab"), t("abc")], bo(false));
        ok("nameeqtext", C, &[t(""), t("a")], bo(false));
        ok("nameeqtext", C, &[t("a"), t("")], bo(false));
        ok("nameeqtext", C, &[t("a"), t("c")], bo(false));
        ok("nameeqtext", C, &[t("é"), t("e")], bo(false));
        ok("nameeqtext", C, &[t("é"), t("f")], bo(false));
        ok("texteqname", C, &[t(""), t("")], bo(true));
        ok("texteqname", C, &[t("a"), t("a")], bo(true));
        ok("texteqname", C, &[t("a"), t("b")], bo(false));
        ok("texteqname", C, &[t("b"), t("a")], bo(false));
        ok("texteqname", C, &[t("a"), t("B")], bo(false));
        ok("texteqname", C, &[t("B"), t("a")], bo(false));
        ok("texteqname", C, &[t("abc"), t("abd")], bo(false));
        ok("texteqname", C, &[t("abc"), t("ab")], bo(false));
        ok("texteqname", C, &[t("ab"), t("abc")], bo(false));
        ok("texteqname", C, &[t(""), t("a")], bo(false));
        ok("texteqname", C, &[t("a"), t("")], bo(false));
        ok("texteqname", C, &[t("a"), t("c")], bo(false));
        ok("texteqname", C, &[t("é"), t("e")], bo(false));
        ok("texteqname", C, &[t("é"), t("f")], bo(false));
        ok("namenetext", C, &[t(""), t("")], bo(false));
        ok("namenetext", C, &[t("a"), t("a")], bo(false));
        ok("namenetext", C, &[t("a"), t("b")], bo(true));
        ok("namenetext", C, &[t("b"), t("a")], bo(true));
        ok("namenetext", C, &[t("a"), t("B")], bo(true));
        ok("namenetext", C, &[t("B"), t("a")], bo(true));
        ok("namenetext", C, &[t("abc"), t("abd")], bo(true));
        ok("namenetext", C, &[t("abc"), t("ab")], bo(true));
        ok("namenetext", C, &[t("ab"), t("abc")], bo(true));
        ok("namenetext", C, &[t(""), t("a")], bo(true));
        ok("namenetext", C, &[t("a"), t("")], bo(true));
        ok("namenetext", C, &[t("a"), t("c")], bo(true));
        ok("namenetext", C, &[t("é"), t("e")], bo(true));
        ok("namenetext", C, &[t("é"), t("f")], bo(true));
        ok("textnename", C, &[t(""), t("")], bo(false));
        ok("textnename", C, &[t("a"), t("a")], bo(false));
        ok("textnename", C, &[t("a"), t("b")], bo(true));
        ok("textnename", C, &[t("b"), t("a")], bo(true));
        ok("textnename", C, &[t("a"), t("B")], bo(true));
        ok("textnename", C, &[t("B"), t("a")], bo(true));
        ok("textnename", C, &[t("abc"), t("abd")], bo(true));
        ok("textnename", C, &[t("abc"), t("ab")], bo(true));
        ok("textnename", C, &[t("ab"), t("abc")], bo(true));
        ok("textnename", C, &[t(""), t("a")], bo(true));
        ok("textnename", C, &[t("a"), t("")], bo(true));
        ok("textnename", C, &[t("a"), t("c")], bo(true));
        ok("textnename", C, &[t("é"), t("e")], bo(true));
        ok("textnename", C, &[t("é"), t("f")], bo(true));
        sign("btnametextcmp", C, &[t(""), t("")], 0);
        sign("btnametextcmp", C, &[t("a"), t("a")], 0);
        sign("btnametextcmp", C, &[t("a"), t("b")], -1);
        sign("btnametextcmp", C, &[t("b"), t("a")], 1);
        sign("btnametextcmp", C, &[t("a"), t("B")], 31);
        sign("btnametextcmp", C, &[t("B"), t("a")], -31);
        sign("btnametextcmp", C, &[t("abc"), t("abd")], -1);
        sign("btnametextcmp", C, &[t("abc"), t("ab")], 1);
        sign("btnametextcmp", C, &[t("ab"), t("abc")], -1);
        sign("btnametextcmp", C, &[t(""), t("a")], -1);
        sign("btnametextcmp", C, &[t("a"), t("")], 1);
        sign("btnametextcmp", C, &[t("a"), t("c")], -2);
        sign("btnametextcmp", C, &[t("é"), t("e")], 94);
        sign("btnametextcmp", C, &[t("é"), t("f")], 93);
        sign("bttextnamecmp", C, &[t(""), t("")], 0);
        sign("bttextnamecmp", C, &[t("a"), t("a")], 0);
        sign("bttextnamecmp", C, &[t("a"), t("b")], -1);
        sign("bttextnamecmp", C, &[t("b"), t("a")], 1);
        sign("bttextnamecmp", C, &[t("a"), t("B")], 31);
        sign("bttextnamecmp", C, &[t("B"), t("a")], -31);
        sign("bttextnamecmp", C, &[t("abc"), t("abd")], -1);
        sign("bttextnamecmp", C, &[t("abc"), t("ab")], 1);
        sign("bttextnamecmp", C, &[t("ab"), t("abc")], -1);
        sign("bttextnamecmp", C, &[t(""), t("a")], -1);
        sign("bttextnamecmp", C, &[t("a"), t("")], 1);
        sign("bttextnamecmp", C, &[t("a"), t("c")], -2);
        sign("bttextnamecmp", C, &[t("é"), t("e")], 94);
        sign("bttextnamecmp", C, &[t("é"), t("f")], 93);
        ok("namelttext", C, &[t(""), t("")], bo(false));
        ok("namelttext", C, &[t("a"), t("a")], bo(false));
        ok("namelttext", C, &[t("a"), t("b")], bo(true));
        ok("namelttext", C, &[t("b"), t("a")], bo(false));
        ok("namelttext", C, &[t("a"), t("B")], bo(false));
        ok("namelttext", C, &[t("B"), t("a")], bo(true));
        ok("namelttext", C, &[t("abc"), t("abd")], bo(true));
        ok("namelttext", C, &[t("abc"), t("ab")], bo(false));
        ok("namelttext", C, &[t("ab"), t("abc")], bo(true));
        ok("namelttext", C, &[t(""), t("a")], bo(true));
        ok("namelttext", C, &[t("a"), t("")], bo(false));
        ok("namelttext", C, &[t("a"), t("c")], bo(true));
        ok("namelttext", C, &[t("é"), t("e")], bo(false));
        ok("namelttext", C, &[t("é"), t("f")], bo(false));
        ok("nameletext", C, &[t(""), t("")], bo(true));
        ok("nameletext", C, &[t("a"), t("a")], bo(true));
        ok("nameletext", C, &[t("a"), t("b")], bo(true));
        ok("nameletext", C, &[t("b"), t("a")], bo(false));
        ok("nameletext", C, &[t("a"), t("B")], bo(false));
        ok("nameletext", C, &[t("B"), t("a")], bo(true));
        ok("nameletext", C, &[t("abc"), t("abd")], bo(true));
        ok("nameletext", C, &[t("abc"), t("ab")], bo(false));
        ok("nameletext", C, &[t("ab"), t("abc")], bo(true));
        ok("nameletext", C, &[t(""), t("a")], bo(true));
        ok("nameletext", C, &[t("a"), t("")], bo(false));
        ok("nameletext", C, &[t("a"), t("c")], bo(true));
        ok("nameletext", C, &[t("é"), t("e")], bo(false));
        ok("nameletext", C, &[t("é"), t("f")], bo(false));
        ok("namegttext", C, &[t(""), t("")], bo(false));
        ok("namegttext", C, &[t("a"), t("a")], bo(false));
        ok("namegttext", C, &[t("a"), t("b")], bo(false));
        ok("namegttext", C, &[t("b"), t("a")], bo(true));
        ok("namegttext", C, &[t("a"), t("B")], bo(true));
        ok("namegttext", C, &[t("B"), t("a")], bo(false));
        ok("namegttext", C, &[t("abc"), t("abd")], bo(false));
        ok("namegttext", C, &[t("abc"), t("ab")], bo(true));
        ok("namegttext", C, &[t("ab"), t("abc")], bo(false));
        ok("namegttext", C, &[t(""), t("a")], bo(false));
        ok("namegttext", C, &[t("a"), t("")], bo(true));
        ok("namegttext", C, &[t("a"), t("c")], bo(false));
        ok("namegttext", C, &[t("é"), t("e")], bo(true));
        ok("namegttext", C, &[t("é"), t("f")], bo(true));
        ok("namegetext", C, &[t(""), t("")], bo(true));
        ok("namegetext", C, &[t("a"), t("a")], bo(true));
        ok("namegetext", C, &[t("a"), t("b")], bo(false));
        ok("namegetext", C, &[t("b"), t("a")], bo(true));
        ok("namegetext", C, &[t("a"), t("B")], bo(true));
        ok("namegetext", C, &[t("B"), t("a")], bo(false));
        ok("namegetext", C, &[t("abc"), t("abd")], bo(false));
        ok("namegetext", C, &[t("abc"), t("ab")], bo(true));
        ok("namegetext", C, &[t("ab"), t("abc")], bo(false));
        ok("namegetext", C, &[t(""), t("a")], bo(false));
        ok("namegetext", C, &[t("a"), t("")], bo(true));
        ok("namegetext", C, &[t("a"), t("c")], bo(false));
        ok("namegetext", C, &[t("é"), t("e")], bo(true));
        ok("namegetext", C, &[t("é"), t("f")], bo(true));
        ok("textltname", C, &[t(""), t("")], bo(false));
        ok("textltname", C, &[t("a"), t("a")], bo(false));
        ok("textltname", C, &[t("a"), t("b")], bo(true));
        ok("textltname", C, &[t("b"), t("a")], bo(false));
        ok("textltname", C, &[t("a"), t("B")], bo(false));
        ok("textltname", C, &[t("B"), t("a")], bo(true));
        ok("textltname", C, &[t("abc"), t("abd")], bo(true));
        ok("textltname", C, &[t("abc"), t("ab")], bo(false));
        ok("textltname", C, &[t("ab"), t("abc")], bo(true));
        ok("textltname", C, &[t(""), t("a")], bo(true));
        ok("textltname", C, &[t("a"), t("")], bo(false));
        ok("textltname", C, &[t("a"), t("c")], bo(true));
        ok("textltname", C, &[t("é"), t("e")], bo(false));
        ok("textltname", C, &[t("é"), t("f")], bo(false));
        ok("textlename", C, &[t(""), t("")], bo(true));
        ok("textlename", C, &[t("a"), t("a")], bo(true));
        ok("textlename", C, &[t("a"), t("b")], bo(true));
        ok("textlename", C, &[t("b"), t("a")], bo(false));
        ok("textlename", C, &[t("a"), t("B")], bo(false));
        ok("textlename", C, &[t("B"), t("a")], bo(true));
        ok("textlename", C, &[t("abc"), t("abd")], bo(true));
        ok("textlename", C, &[t("abc"), t("ab")], bo(false));
        ok("textlename", C, &[t("ab"), t("abc")], bo(true));
        ok("textlename", C, &[t(""), t("a")], bo(true));
        ok("textlename", C, &[t("a"), t("")], bo(false));
        ok("textlename", C, &[t("a"), t("c")], bo(true));
        ok("textlename", C, &[t("é"), t("e")], bo(false));
        ok("textlename", C, &[t("é"), t("f")], bo(false));
        ok("textgtname", C, &[t(""), t("")], bo(false));
        ok("textgtname", C, &[t("a"), t("a")], bo(false));
        ok("textgtname", C, &[t("a"), t("b")], bo(false));
        ok("textgtname", C, &[t("b"), t("a")], bo(true));
        ok("textgtname", C, &[t("a"), t("B")], bo(true));
        ok("textgtname", C, &[t("B"), t("a")], bo(false));
        ok("textgtname", C, &[t("abc"), t("abd")], bo(false));
        ok("textgtname", C, &[t("abc"), t("ab")], bo(true));
        ok("textgtname", C, &[t("ab"), t("abc")], bo(false));
        ok("textgtname", C, &[t(""), t("a")], bo(false));
        ok("textgtname", C, &[t("a"), t("")], bo(true));
        ok("textgtname", C, &[t("a"), t("c")], bo(false));
        ok("textgtname", C, &[t("é"), t("e")], bo(true));
        ok("textgtname", C, &[t("é"), t("f")], bo(true));
        ok("textgename", C, &[t(""), t("")], bo(true));
        ok("textgename", C, &[t("a"), t("a")], bo(true));
        ok("textgename", C, &[t("a"), t("b")], bo(false));
        ok("textgename", C, &[t("b"), t("a")], bo(true));
        ok("textgename", C, &[t("a"), t("B")], bo(true));
        ok("textgename", C, &[t("B"), t("a")], bo(false));
        ok("textgename", C, &[t("abc"), t("abd")], bo(false));
        ok("textgename", C, &[t("abc"), t("ab")], bo(true));
        ok("textgename", C, &[t("ab"), t("abc")], bo(false));
        ok("textgename", C, &[t(""), t("a")], bo(false));
        ok("textgename", C, &[t("a"), t("")], bo(true));
        ok("textgename", C, &[t("a"), t("c")], bo(false));
        ok("textgename", C, &[t("é"), t("e")], bo(true));
        ok("textgename", C, &[t("é"), t("f")], bo(true));
        ok("nameeqtext", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("nameeqtext", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("nameeqtext", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("texteqname", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("texteqname", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("texteqname", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("namenetext", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("namenetext", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("namenetext", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("textnename", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("textnename", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("textnename", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        sign("btnametextcmp", PG_C_UTF8, &[t("a"), t("b")], -1);
        sign("btnametextcmp", PG_C_UTF8, &[t("a"), t("B")], 31);
        sign("btnametextcmp", PG_C_UTF8, &[t("é"), t("e")], 94);
        sign("bttextnamecmp", PG_C_UTF8, &[t("a"), t("b")], -1);
        sign("bttextnamecmp", PG_C_UTF8, &[t("a"), t("B")], 31);
        sign("bttextnamecmp", PG_C_UTF8, &[t("é"), t("e")], 94);
        ok("namelttext", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("namelttext", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("namelttext", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("nameletext", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("nameletext", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("nameletext", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("namegttext", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("namegttext", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("namegttext", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("namegetext", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("namegetext", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("namegetext", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("textltname", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("textltname", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("textltname", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("textlename", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("textlename", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("textlename", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("textgtname", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("textgtname", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("textgtname", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("textgename", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("textgename", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("textgename", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("nameeqtext", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("nameeqtext", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("nameeqtext", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("texteqname", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("texteqname", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("texteqname", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("namenetext", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("namenetext", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("namenetext", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("textnename", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("textnename", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("textnename", UCS_BASIC, &[t("é"), t("e")], bo(true));
        sign("btnametextcmp", UCS_BASIC, &[t("a"), t("b")], -1);
        sign("btnametextcmp", UCS_BASIC, &[t("a"), t("B")], 31);
        sign("btnametextcmp", UCS_BASIC, &[t("é"), t("e")], 94);
        sign("bttextnamecmp", UCS_BASIC, &[t("a"), t("b")], -1);
        sign("bttextnamecmp", UCS_BASIC, &[t("a"), t("B")], 31);
        sign("bttextnamecmp", UCS_BASIC, &[t("é"), t("e")], 94);
        ok("namelttext", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("namelttext", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("namelttext", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("nameletext", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("nameletext", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("nameletext", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("namegttext", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("namegttext", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("namegttext", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("namegetext", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("namegetext", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("namegetext", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("textltname", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("textltname", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("textltname", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("textlename", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("textlename", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("textlename", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("textgtname", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("textgtname", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("textgtname", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("textgename", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("textgename", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("textgename", UCS_BASIC, &[t("é"), t("e")], bo(true));
    }

    #[test]
    #[rustfmt::skip]
    fn text_pattern_comparisons() {
        ok("text_pattern_lt", DEFAULT, &[t(""), t("")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("b"), t("a")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("B"), t("a")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("abc"), t("ab")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t(""), t("a")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("a"), t("")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("a"), t("c")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("é"), t("e")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("é"), t("f")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("e"), t("é")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("text_pattern_lt", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("a-b"), t("ab")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("A"), t("a")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("Z"), t("a")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("text_pattern_lt", DEFAULT, &[t("é"), t("e\u{301}")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t(""), t("")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("b"), t("a")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("B"), t("a")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("abc"), t("ab")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t(""), t("a")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("a"), t("")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("a"), t("c")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("é"), t("e")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("é"), t("f")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("e"), t("é")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(false));
        ok("text_pattern_le", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("a-b"), t("ab")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("A"), t("a")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("Z"), t("a")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("text_pattern_le", DEFAULT, &[t("é"), t("e\u{301}")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t(""), t("")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("b"), t("a")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("B"), t("a")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t(""), t("a")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("a"), t("")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("a"), t("c")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("é"), t("e")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("é"), t("f")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("e"), t("é")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("text_pattern_ge", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("a-b"), t("ab")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("A"), t("a")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("Z"), t("a")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("text_pattern_ge", DEFAULT, &[t("é"), t("e\u{301}")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t(""), t("")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("b"), t("a")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("B"), t("a")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t(""), t("a")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("a"), t("")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("a"), t("c")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("é"), t("e")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("é"), t("f")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("e"), t("é")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("a\u{1f600}b"), t("a")], bo(true));
        ok("text_pattern_gt", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("a-b"), t("ab")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("A"), t("a")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("Z"), t("a")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("text_pattern_gt", DEFAULT, &[t("é"), t("e\u{301}")], bo(true));
        sign("bttext_pattern_cmp", DEFAULT, &[t(""), t("")], 0);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a"), t("a")], 0);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a"), t("b")], -1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("b"), t("a")], 1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a"), t("B")], 31);
        sign("bttext_pattern_cmp", DEFAULT, &[t("B"), t("a")], -31);
        sign("bttext_pattern_cmp", DEFAULT, &[t("abc"), t("abd")], -1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("abc"), t("ab")], 1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("ab"), t("abc")], -1);
        sign("bttext_pattern_cmp", DEFAULT, &[t(""), t("a")], -1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a"), t("")], 1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a"), t("c")], -2);
        sign("bttext_pattern_cmp", DEFAULT, &[t("é"), t("e")], 94);
        sign("bttext_pattern_cmp", DEFAULT, &[t("é"), t("f")], 93);
        sign("bttext_pattern_cmp", DEFAULT, &[t("e"), t("é")], -94);
        sign("bttext_pattern_cmp", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo wörld")], 1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a\u{1f600}b"), t("a")], 1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a b"), t("ab")], -1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("a-b"), t("ab")], -1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("A"), t("a")], -32);
        sign("bttext_pattern_cmp", DEFAULT, &[t("Z"), t("a")], -7);
        sign("bttext_pattern_cmp", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], -1);
        sign("bttext_pattern_cmp", DEFAULT, &[t("é"), t("e\u{301}")], 1);
        ok("text_pattern_lt", C, &[t(""), t("")], bo(false));
        ok("text_pattern_lt", C, &[t("a"), t("a")], bo(false));
        ok("text_pattern_lt", C, &[t("a"), t("b")], bo(true));
        ok("text_pattern_lt", C, &[t("b"), t("a")], bo(false));
        ok("text_pattern_lt", C, &[t("a"), t("B")], bo(false));
        ok("text_pattern_lt", C, &[t("B"), t("a")], bo(true));
        ok("text_pattern_le", C, &[t(""), t("")], bo(true));
        ok("text_pattern_le", C, &[t("a"), t("a")], bo(true));
        ok("text_pattern_le", C, &[t("a"), t("b")], bo(true));
        ok("text_pattern_le", C, &[t("b"), t("a")], bo(false));
        ok("text_pattern_le", C, &[t("a"), t("B")], bo(false));
        ok("text_pattern_le", C, &[t("B"), t("a")], bo(true));
        ok("text_pattern_ge", C, &[t(""), t("")], bo(true));
        ok("text_pattern_ge", C, &[t("a"), t("a")], bo(true));
        ok("text_pattern_ge", C, &[t("a"), t("b")], bo(false));
        ok("text_pattern_ge", C, &[t("b"), t("a")], bo(true));
        ok("text_pattern_ge", C, &[t("a"), t("B")], bo(true));
        ok("text_pattern_ge", C, &[t("B"), t("a")], bo(false));
        ok("text_pattern_gt", C, &[t(""), t("")], bo(false));
        ok("text_pattern_gt", C, &[t("a"), t("a")], bo(false));
        ok("text_pattern_gt", C, &[t("a"), t("b")], bo(false));
        ok("text_pattern_gt", C, &[t("b"), t("a")], bo(true));
        ok("text_pattern_gt", C, &[t("a"), t("B")], bo(true));
        ok("text_pattern_gt", C, &[t("B"), t("a")], bo(false));
        sign("bttext_pattern_cmp", C, &[t(""), t("")], 0);
        sign("bttext_pattern_cmp", C, &[t("a"), t("a")], 0);
        sign("bttext_pattern_cmp", C, &[t("a"), t("b")], -1);
        sign("bttext_pattern_cmp", C, &[t("b"), t("a")], 1);
        sign("bttext_pattern_cmp", C, &[t("a"), t("B")], 31);
        sign("bttext_pattern_cmp", C, &[t("B"), t("a")], -31);
        ok("text_pattern_lt", EN_US, &[t(""), t("")], bo(false));
        ok("text_pattern_lt", EN_US, &[t("a"), t("a")], bo(false));
        ok("text_pattern_lt", EN_US, &[t("a"), t("b")], bo(true));
        ok("text_pattern_lt", EN_US, &[t("b"), t("a")], bo(false));
        ok("text_pattern_lt", EN_US, &[t("a"), t("B")], bo(false));
        ok("text_pattern_lt", EN_US, &[t("B"), t("a")], bo(true));
        ok("text_pattern_le", EN_US, &[t(""), t("")], bo(true));
        ok("text_pattern_le", EN_US, &[t("a"), t("a")], bo(true));
        ok("text_pattern_le", EN_US, &[t("a"), t("b")], bo(true));
        ok("text_pattern_le", EN_US, &[t("b"), t("a")], bo(false));
        ok("text_pattern_le", EN_US, &[t("a"), t("B")], bo(false));
        ok("text_pattern_le", EN_US, &[t("B"), t("a")], bo(true));
        ok("text_pattern_ge", EN_US, &[t(""), t("")], bo(true));
        ok("text_pattern_ge", EN_US, &[t("a"), t("a")], bo(true));
        ok("text_pattern_ge", EN_US, &[t("a"), t("b")], bo(false));
        ok("text_pattern_ge", EN_US, &[t("b"), t("a")], bo(true));
        ok("text_pattern_ge", EN_US, &[t("a"), t("B")], bo(true));
        ok("text_pattern_ge", EN_US, &[t("B"), t("a")], bo(false));
        ok("text_pattern_gt", EN_US, &[t(""), t("")], bo(false));
        ok("text_pattern_gt", EN_US, &[t("a"), t("a")], bo(false));
        ok("text_pattern_gt", EN_US, &[t("a"), t("b")], bo(false));
        ok("text_pattern_gt", EN_US, &[t("b"), t("a")], bo(true));
        ok("text_pattern_gt", EN_US, &[t("a"), t("B")], bo(true));
        ok("text_pattern_gt", EN_US, &[t("B"), t("a")], bo(false));
        sign("bttext_pattern_cmp", EN_US, &[t(""), t("")], 0);
        sign("bttext_pattern_cmp", EN_US, &[t("a"), t("a")], 0);
        sign("bttext_pattern_cmp", EN_US, &[t("a"), t("b")], -1);
        sign("bttext_pattern_cmp", EN_US, &[t("b"), t("a")], 1);
        sign("bttext_pattern_cmp", EN_US, &[t("a"), t("B")], 31);
        sign("bttext_pattern_cmp", EN_US, &[t("B"), t("a")], -31);
    }

    #[test]
    #[rustfmt::skip]
    fn search_and_replace() {
        ok("textpos", DEFAULT, &[t("abcabc"), t("b")], i(2));
        ok("textpos", DEFAULT, &[t("abcabc"), t("bc")], i(2));
        ok("textpos", DEFAULT, &[t("abcabc"), t("abc")], i(1));
        ok("textpos", DEFAULT, &[t("abcabc"), t("abcabc")], i(1));
        ok("textpos", DEFAULT, &[t("abcabc"), t("abcabcd")], i(0));
        ok("textpos", DEFAULT, &[t("abcabc"), t("x")], i(0));
        ok("textpos", DEFAULT, &[t("abcabc"), t("")], i(1));
        ok("textpos", DEFAULT, &[t(""), t("")], i(1));
        ok("textpos", DEFAULT, &[t(""), t("a")], i(0));
        ok("textpos", DEFAULT, &[t("héllo wörld"), t("ö")], i(8));
        ok("textpos", DEFAULT, &[t("héllo wörld"), t("wör")], i(7));
        ok("textpos", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}")], i(3));
        ok("textpos", DEFAULT, &[t("a\u{1f600}b"), t("b")], i(3));
        ok("textpos", DEFAULT, &[t("a\u{1f600}b"), t("\u{1f600}")], i(2));
        ok("textpos", DEFAULT, &[t("aaa"), t("aa")], i(1));
        ok("textpos", DEFAULT, &[t("abc"), t("c")], i(3));
        ok("textpos", DEFAULT, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc")], i(80));
        ok("textpos", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle")], i(301));
        ok("textpos", C, &[t("abcabc"), t("b")], i(2));
        ok("textpos", C, &[t("abcabc"), t("bc")], i(2));
        ok("textpos", C, &[t("abcabc"), t("abc")], i(1));
        ok("textpos", C, &[t("abcabc"), t("abcabc")], i(1));
        ok("textpos", C, &[t("abcabc"), t("abcabcd")], i(0));
        ok("textpos", C, &[t("abcabc"), t("x")], i(0));
        ok("textpos", C, &[t("abcabc"), t("")], i(1));
        ok("textpos", C, &[t(""), t("")], i(1));
        ok("textpos", C, &[t(""), t("a")], i(0));
        ok("textpos", C, &[t("héllo wörld"), t("ö")], i(8));
        ok("textpos", C, &[t("héllo wörld"), t("wör")], i(7));
        ok("textpos", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}")], i(3));
        ok("textpos", C, &[t("a\u{1f600}b"), t("b")], i(3));
        ok("textpos", C, &[t("a\u{1f600}b"), t("\u{1f600}")], i(2));
        ok("textpos", C, &[t("aaa"), t("aa")], i(1));
        ok("textpos", C, &[t("abc"), t("c")], i(3));
        ok("textpos", C, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc")], i(80));
        ok("textpos", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle")], i(301));
        ok("textpos", EN_US, &[t("abcabc"), t("b")], i(2));
        ok("textpos", EN_US, &[t("abcabc"), t("bc")], i(2));
        ok("textpos", EN_US, &[t("abcabc"), t("abc")], i(1));
        ok("textpos", EN_US, &[t("abcabc"), t("abcabc")], i(1));
        ok("textpos", EN_US, &[t("abcabc"), t("abcabcd")], i(0));
        ok("textpos", EN_US, &[t("abcabc"), t("x")], i(0));
        ok("textpos", EN_US, &[t("abcabc"), t("")], i(1));
        ok("textpos", EN_US, &[t(""), t("")], i(1));
        ok("textpos", EN_US, &[t(""), t("a")], i(0));
        ok("textpos", EN_US, &[t("héllo wörld"), t("ö")], i(8));
        ok("textpos", EN_US, &[t("héllo wörld"), t("wör")], i(7));
        ok("textpos", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}")], i(3));
        ok("textpos", EN_US, &[t("a\u{1f600}b"), t("b")], i(3));
        ok("textpos", EN_US, &[t("a\u{1f600}b"), t("\u{1f600}")], i(2));
        ok("textpos", EN_US, &[t("aaa"), t("aa")], i(1));
        ok("textpos", EN_US, &[t("abc"), t("c")], i(3));
        ok("textpos", EN_US, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc")], i(80));
        ok("textpos", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle")], i(301));
        ok("textpos", PG_UNICODE_FAST, &[t("abcabc"), t("b")], i(2));
        ok("textpos", PG_UNICODE_FAST, &[t("abcabc"), t("bc")], i(2));
        ok("textpos", PG_UNICODE_FAST, &[t("abcabc"), t("abc")], i(1));
        ok("textpos", PG_UNICODE_FAST, &[t("abcabc"), t("abcabc")], i(1));
        ok("textpos", PG_UNICODE_FAST, &[t("abcabc"), t("abcabcd")], i(0));
        ok("textpos", PG_UNICODE_FAST, &[t("abcabc"), t("x")], i(0));
        ok("textpos", PG_UNICODE_FAST, &[t("abcabc"), t("")], i(1));
        ok("textpos", PG_UNICODE_FAST, &[t(""), t("")], i(1));
        ok("textpos", PG_UNICODE_FAST, &[t(""), t("a")], i(0));
        ok("textpos", PG_UNICODE_FAST, &[t("héllo wörld"), t("ö")], i(8));
        ok("textpos", PG_UNICODE_FAST, &[t("héllo wörld"), t("wör")], i(7));
        ok("textpos", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}")], i(3));
        ok("textpos", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("b")], i(3));
        ok("textpos", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("\u{1f600}")], i(2));
        ok("textpos", PG_UNICODE_FAST, &[t("aaa"), t("aa")], i(1));
        ok("textpos", PG_UNICODE_FAST, &[t("abc"), t("c")], i(3));
        ok("textpos", PG_UNICODE_FAST, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc")], i(80));
        ok("textpos", PG_UNICODE_FAST, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle")], i(301));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("b"), t("")], t("acac"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("b"), t("XY")], t("aXYcaXYc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("b"), t("é")], t("aécaéc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("bc"), t("")], t("aa"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("bc"), t("XY")], t("aXYaXY"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("bc"), t("é")], t("aéaé"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abc"), t("")], t(""));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abc"), t("XY")], t("XYXY"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abc"), t("é")], t("éé"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abcabc"), t("")], t(""));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abcabc"), t("XY")], t("XY"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abcabc"), t("é")], t("é"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abcabcd"), t("")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abcabcd"), t("XY")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("abcabcd"), t("é")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("x"), t("")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("x"), t("XY")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t("x"), t("é")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t(""), t("")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t(""), t("XY")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t("abcabc"), t(""), t("é")], t("abcabc"));
        ok("replace_text", DEFAULT, &[t(""), t(""), t("")], t(""));
        ok("replace_text", DEFAULT, &[t(""), t(""), t("XY")], t(""));
        ok("replace_text", DEFAULT, &[t(""), t(""), t("é")], t(""));
        ok("replace_text", DEFAULT, &[t(""), t("a"), t("")], t(""));
        ok("replace_text", DEFAULT, &[t(""), t("a"), t("XY")], t(""));
        ok("replace_text", DEFAULT, &[t(""), t("a"), t("é")], t(""));
        ok("replace_text", DEFAULT, &[t("héllo wörld"), t("ö"), t("")], t("héllo wrld"));
        ok("replace_text", DEFAULT, &[t("héllo wörld"), t("ö"), t("XY")], t("héllo wXYrld"));
        ok("replace_text", DEFAULT, &[t("héllo wörld"), t("ö"), t("é")], t("héllo wérld"));
        ok("replace_text", DEFAULT, &[t("héllo wörld"), t("wör"), t("")], t("héllo ld"));
        ok("replace_text", DEFAULT, &[t("héllo wörld"), t("wör"), t("XY")], t("héllo XYld"));
        ok("replace_text", DEFAULT, &[t("héllo wörld"), t("wör"), t("é")], t("héllo éld"));
        ok("replace_text", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}"), t("")], t("\u{65e5}\u{672c}"));
        ok("replace_text", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}"), t("XY")], t("\u{65e5}\u{672c}XY"));
        ok("replace_text", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}"), t("é")], t("\u{65e5}\u{672c}é"));
        ok("replace_text", DEFAULT, &[t("a\u{1f600}b"), t("b"), t("")], t("a\u{1f600}"));
        ok("replace_text", DEFAULT, &[t("a\u{1f600}b"), t("b"), t("XY")], t("a\u{1f600}XY"));
        ok("replace_text", DEFAULT, &[t("a\u{1f600}b"), t("b"), t("é")], t("a\u{1f600}é"));
        ok("replace_text", DEFAULT, &[t("a\u{1f600}b"), t("\u{1f600}"), t("")], t("ab"));
        ok("replace_text", DEFAULT, &[t("a\u{1f600}b"), t("\u{1f600}"), t("XY")], t("aXYb"));
        ok("replace_text", DEFAULT, &[t("a\u{1f600}b"), t("\u{1f600}"), t("é")], t("aéb"));
        ok("replace_text", DEFAULT, &[t("aaa"), t("aa"), t("")], t("a"));
        ok("replace_text", DEFAULT, &[t("aaa"), t("aa"), t("XY")], t("XYa"));
        ok("replace_text", DEFAULT, &[t("aaa"), t("aa"), t("é")], t("éa"));
        ok("replace_text", DEFAULT, &[t("abc"), t("c"), t("")], t("ab"));
        ok("replace_text", DEFAULT, &[t("abc"), t("c"), t("XY")], t("abXY"));
        ok("replace_text", DEFAULT, &[t("abc"), t("c"), t("é")], t("abé"));
        ok("replace_text", DEFAULT, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc"), t("")], t("abababababababababababababababababababababababababababababababababababababababa"));
        ok("replace_text", DEFAULT, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc"), t("XY")], t("abababababababababababababababababababababababababababababababababababababababaXY"));
        ok("replace_text", DEFAULT, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc"), t("é")], t("abababababababababababababababababababababababababababababababababababababababaé"));
        ok("replace_text", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle"), t("")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"));
        ok("replace_text", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle"), t("XY")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxXYyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"));
        ok("replace_text", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle"), t("é")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxéyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"));
        ok("replace_text", C, &[t("abcabc"), t("b"), t("")], t("acac"));
        ok("replace_text", C, &[t("abcabc"), t("b"), t("XY")], t("aXYcaXYc"));
        ok("replace_text", C, &[t("abcabc"), t("b"), t("é")], t("aécaéc"));
        ok("replace_text", C, &[t("abcabc"), t("bc"), t("")], t("aa"));
        ok("replace_text", C, &[t("abcabc"), t("bc"), t("XY")], t("aXYaXY"));
        ok("replace_text", C, &[t("abcabc"), t("bc"), t("é")], t("aéaé"));
        ok("replace_text", C, &[t("abcabc"), t("abc"), t("")], t(""));
        ok("replace_text", C, &[t("abcabc"), t("abc"), t("XY")], t("XYXY"));
        ok("replace_text", C, &[t("abcabc"), t("abc"), t("é")], t("éé"));
        ok("replace_text", C, &[t("abcabc"), t("abcabc"), t("")], t(""));
        ok("replace_text", C, &[t("abcabc"), t("abcabc"), t("XY")], t("XY"));
        ok("replace_text", C, &[t("abcabc"), t("abcabc"), t("é")], t("é"));
        ok("replace_text", C, &[t("abcabc"), t("abcabcd"), t("")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t("abcabcd"), t("XY")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t("abcabcd"), t("é")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t("x"), t("")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t("x"), t("XY")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t("x"), t("é")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t(""), t("")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t(""), t("XY")], t("abcabc"));
        ok("replace_text", C, &[t("abcabc"), t(""), t("é")], t("abcabc"));
        ok("replace_text", C, &[t(""), t(""), t("")], t(""));
        ok("replace_text", C, &[t(""), t(""), t("XY")], t(""));
        ok("replace_text", C, &[t(""), t(""), t("é")], t(""));
        ok("replace_text", C, &[t(""), t("a"), t("")], t(""));
        ok("replace_text", C, &[t(""), t("a"), t("XY")], t(""));
        ok("replace_text", C, &[t(""), t("a"), t("é")], t(""));
        ok("replace_text", C, &[t("héllo wörld"), t("ö"), t("")], t("héllo wrld"));
        ok("replace_text", C, &[t("héllo wörld"), t("ö"), t("XY")], t("héllo wXYrld"));
        ok("replace_text", C, &[t("héllo wörld"), t("ö"), t("é")], t("héllo wérld"));
        ok("replace_text", C, &[t("héllo wörld"), t("wör"), t("")], t("héllo ld"));
        ok("replace_text", C, &[t("héllo wörld"), t("wör"), t("XY")], t("héllo XYld"));
        ok("replace_text", C, &[t("héllo wörld"), t("wör"), t("é")], t("héllo éld"));
        ok("replace_text", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}"), t("")], t("\u{65e5}\u{672c}"));
        ok("replace_text", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}"), t("XY")], t("\u{65e5}\u{672c}XY"));
        ok("replace_text", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{8a9e}"), t("é")], t("\u{65e5}\u{672c}é"));
        ok("replace_text", C, &[t("a\u{1f600}b"), t("b"), t("")], t("a\u{1f600}"));
        ok("replace_text", C, &[t("a\u{1f600}b"), t("b"), t("XY")], t("a\u{1f600}XY"));
        ok("replace_text", C, &[t("a\u{1f600}b"), t("b"), t("é")], t("a\u{1f600}é"));
        ok("replace_text", C, &[t("a\u{1f600}b"), t("\u{1f600}"), t("")], t("ab"));
        ok("replace_text", C, &[t("a\u{1f600}b"), t("\u{1f600}"), t("XY")], t("aXYb"));
        ok("replace_text", C, &[t("a\u{1f600}b"), t("\u{1f600}"), t("é")], t("aéb"));
        ok("replace_text", C, &[t("aaa"), t("aa"), t("")], t("a"));
        ok("replace_text", C, &[t("aaa"), t("aa"), t("XY")], t("XYa"));
        ok("replace_text", C, &[t("aaa"), t("aa"), t("é")], t("éa"));
        ok("replace_text", C, &[t("abc"), t("c"), t("")], t("ab"));
        ok("replace_text", C, &[t("abc"), t("c"), t("XY")], t("abXY"));
        ok("replace_text", C, &[t("abc"), t("c"), t("é")], t("abé"));
        ok("replace_text", C, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc"), t("")], t("abababababababababababababababababababababababababababababababababababababababa"));
        ok("replace_text", C, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc"), t("XY")], t("abababababababababababababababababababababababababababababababababababababababaXY"));
        ok("replace_text", C, &[t("ababababababababababababababababababababababababababababababababababababababababc"), t("bc"), t("é")], t("abababababababababababababababababababababababababababababababababababababababaé"));
        ok("replace_text", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle"), t("")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"));
        ok("replace_text", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle"), t("XY")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxXYyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"));
        ok("replace_text", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxneedleyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"), t("needle"), t("é")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxéyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"));
        ok("replace_text", DEFAULT, &[t("aaaa"), t("aa"), t("a")], t("aa"));
        ok("replace_text", DEFAULT, &[t("abc"), t("b"), t("bbb")], t("abbbc"));
        ok("replace_text", DEFAULT, &[t("a.b.c"), t("."), t("..")], t("a..b..c"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(1)], t("a"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(2)], t("b"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(3)], t("c"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(4)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(5)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(100)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(-1)], t("c"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(-2)], t("b"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(-3)], t("a"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(","), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(1)], t("a,b,c"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(2)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(3)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(4)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(5)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(100)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(-1)], t("a,b,c"));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(-2)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t(""), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(1)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(2)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(3)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(4)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(5)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(100)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(-1)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(-2)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t(""), t(","), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(1)], t("abc"));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(2)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(3)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(4)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(5)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(100)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(-1)], t("abc"));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(-2)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t("abc"), t(","), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(1)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(2)], t("a"));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(3)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(4)], t("b"));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(5)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(100)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(-1)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(-2)], t("b"));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(-4)], t("a"));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t(",a,,b,"), t(","), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(1)], t("a"));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(2)], t("b"));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(3)], t("c"));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(4)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(5)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(100)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(-1)], t("c"));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(-2)], t("b"));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(-3)], t("a"));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t("a<>b<>c"), t("<>"), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(1)], t("\u{65e5}"));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(2)], t("\u{8a9e}"));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(3)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(4)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(5)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(100)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-1)], t("\u{8a9e}"));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-2)], t("\u{65e5}"));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(1)], t("aXbXc"));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(2)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(3)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(4)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(5)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(100)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(-1)], t("aXbXc"));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(-2)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t("aXbXc"), t("x"), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(1)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(2)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(3)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(4)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(5)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(100)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(-1)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(-2)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t(","), t(","), i(-2147483648)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(1)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(2)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(3)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(4)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(5)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(100)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(-1)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(-2)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(-3)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(-4)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(-5)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(-100)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(2147483647)], t(""));
        ok("split_part", DEFAULT, &[t("a,b,c"), t("a,b,c"), i(-2147483648)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(1)], t("a"));
        ok("split_part", C, &[t("a,b,c"), t(","), i(2)], t("b"));
        ok("split_part", C, &[t("a,b,c"), t(","), i(3)], t("c"));
        ok("split_part", C, &[t("a,b,c"), t(","), i(4)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(5)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(100)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(-1)], t("c"));
        ok("split_part", C, &[t("a,b,c"), t(","), i(-2)], t("b"));
        ok("split_part", C, &[t("a,b,c"), t(","), i(-3)], t("a"));
        ok("split_part", C, &[t("a,b,c"), t(","), i(-4)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(-5)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(-100)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(2147483647)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(","), i(-2147483648)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(1)], t("a,b,c"));
        ok("split_part", C, &[t("a,b,c"), t(""), i(2)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(3)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(4)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(5)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(100)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(-1)], t("a,b,c"));
        ok("split_part", C, &[t("a,b,c"), t(""), i(-2)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(-3)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(-4)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(-5)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(-100)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(2147483647)], t(""));
        ok("split_part", C, &[t("a,b,c"), t(""), i(-2147483648)], t(""));
        ok("split_part", C, &[t(""), t(","), i(1)], t(""));
        ok("split_part", C, &[t(""), t(","), i(2)], t(""));
        ok("split_part", C, &[t(""), t(","), i(3)], t(""));
        ok("split_part", C, &[t(""), t(","), i(4)], t(""));
        ok("split_part", C, &[t(""), t(","), i(5)], t(""));
        ok("split_part", C, &[t(""), t(","), i(100)], t(""));
        ok("split_part", C, &[t(""), t(","), i(-1)], t(""));
        ok("split_part", C, &[t(""), t(","), i(-2)], t(""));
        ok("split_part", C, &[t(""), t(","), i(-3)], t(""));
        ok("split_part", C, &[t(""), t(","), i(-4)], t(""));
        ok("split_part", C, &[t(""), t(","), i(-5)], t(""));
        ok("split_part", C, &[t(""), t(","), i(-100)], t(""));
        ok("split_part", C, &[t(""), t(","), i(2147483647)], t(""));
        ok("split_part", C, &[t(""), t(","), i(-2147483648)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(1)], t("abc"));
        ok("split_part", C, &[t("abc"), t(","), i(2)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(3)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(4)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(5)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(100)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(-1)], t("abc"));
        ok("split_part", C, &[t("abc"), t(","), i(-2)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(-3)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(-4)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(-5)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(-100)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(2147483647)], t(""));
        ok("split_part", C, &[t("abc"), t(","), i(-2147483648)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(1)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(2)], t("a"));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(3)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(4)], t("b"));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(5)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(100)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(-1)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(-2)], t("b"));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(-3)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(-4)], t("a"));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(-5)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(-100)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(2147483647)], t(""));
        ok("split_part", C, &[t(",a,,b,"), t(","), i(-2147483648)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(1)], t("a"));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(2)], t("b"));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(3)], t("c"));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(4)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(5)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(100)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(-1)], t("c"));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(-2)], t("b"));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(-3)], t("a"));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(-4)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(-5)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(-100)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(2147483647)], t(""));
        ok("split_part", C, &[t("a<>b<>c"), t("<>"), i(-2147483648)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(1)], t("\u{65e5}"));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(2)], t("\u{8a9e}"));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(3)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(4)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(5)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(100)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-1)], t("\u{8a9e}"));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-2)], t("\u{65e5}"));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-3)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-4)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-5)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-100)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(2147483647)], t(""));
        ok("split_part", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), i(-2147483648)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(1)], t("aXbXc"));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(2)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(3)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(4)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(5)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(100)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(-1)], t("aXbXc"));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(-2)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(-3)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(-4)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(-5)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(-100)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(2147483647)], t(""));
        ok("split_part", C, &[t("aXbXc"), t("x"), i(-2147483648)], t(""));
        ok("split_part", C, &[t(","), t(","), i(1)], t(""));
        ok("split_part", C, &[t(","), t(","), i(2)], t(""));
        ok("split_part", C, &[t(","), t(","), i(3)], t(""));
        ok("split_part", C, &[t(","), t(","), i(4)], t(""));
        ok("split_part", C, &[t(","), t(","), i(5)], t(""));
        ok("split_part", C, &[t(","), t(","), i(100)], t(""));
        ok("split_part", C, &[t(","), t(","), i(-1)], t(""));
        ok("split_part", C, &[t(","), t(","), i(-2)], t(""));
        ok("split_part", C, &[t(","), t(","), i(-3)], t(""));
        ok("split_part", C, &[t(","), t(","), i(-4)], t(""));
        ok("split_part", C, &[t(","), t(","), i(-5)], t(""));
        ok("split_part", C, &[t(","), t(","), i(-100)], t(""));
        ok("split_part", C, &[t(","), t(","), i(2147483647)], t(""));
        ok("split_part", C, &[t(","), t(","), i(-2147483648)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(1)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(2)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(3)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(4)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(5)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(100)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(-1)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(-2)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(-3)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(-4)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(-5)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(-100)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(2147483647)], t(""));
        ok("split_part", C, &[t("a,b,c"), t("a,b,c"), i(-2147483648)], t(""));
        err("split_part", DEFAULT, &[t("a,b"), t(","), i(0)], "22023", "field position must not be zero");
        err("split_part", DEFAULT, &[t(""), t(""), i(0)], "22023", "field position must not be zero");
    }

    #[test]
    #[rustfmt::skip]
    fn numbers_in_other_bases() {
        ok("to_bin32", DEFAULT, &[i(0)], t("0"));
        ok("to_bin32", DEFAULT, &[i(1)], t("1"));
        ok("to_bin32", DEFAULT, &[i(2)], t("10"));
        ok("to_bin32", DEFAULT, &[i(7)], t("111"));
        ok("to_bin32", DEFAULT, &[i(8)], t("1000"));
        ok("to_bin32", DEFAULT, &[i(15)], t("1111"));
        ok("to_bin32", DEFAULT, &[i(16)], t("10000"));
        ok("to_bin32", DEFAULT, &[i(255)], t("11111111"));
        ok("to_bin32", DEFAULT, &[i(-1)], t("11111111111111111111111111111111"));
        ok("to_bin32", DEFAULT, &[i(2147483647)], t("1111111111111111111111111111111"));
        ok("to_bin32", DEFAULT, &[i(-2147483648)], t("10000000000000000000000000000000"));
        ok("to_oct32", DEFAULT, &[i(0)], t("0"));
        ok("to_oct32", DEFAULT, &[i(1)], t("1"));
        ok("to_oct32", DEFAULT, &[i(2)], t("2"));
        ok("to_oct32", DEFAULT, &[i(7)], t("7"));
        ok("to_oct32", DEFAULT, &[i(8)], t("10"));
        ok("to_oct32", DEFAULT, &[i(15)], t("17"));
        ok("to_oct32", DEFAULT, &[i(16)], t("20"));
        ok("to_oct32", DEFAULT, &[i(255)], t("377"));
        ok("to_oct32", DEFAULT, &[i(-1)], t("37777777777"));
        ok("to_oct32", DEFAULT, &[i(2147483647)], t("17777777777"));
        ok("to_oct32", DEFAULT, &[i(-2147483648)], t("20000000000"));
        ok("to_hex32", DEFAULT, &[i(0)], t("0"));
        ok("to_hex32", DEFAULT, &[i(1)], t("1"));
        ok("to_hex32", DEFAULT, &[i(2)], t("2"));
        ok("to_hex32", DEFAULT, &[i(7)], t("7"));
        ok("to_hex32", DEFAULT, &[i(8)], t("8"));
        ok("to_hex32", DEFAULT, &[i(15)], t("f"));
        ok("to_hex32", DEFAULT, &[i(16)], t("10"));
        ok("to_hex32", DEFAULT, &[i(255)], t("ff"));
        ok("to_hex32", DEFAULT, &[i(-1)], t("ffffffff"));
        ok("to_hex32", DEFAULT, &[i(2147483647)], t("7fffffff"));
        ok("to_hex32", DEFAULT, &[i(-2147483648)], t("80000000"));
        ok("to_bin64", DEFAULT, &[i(0)], t("0"));
        ok("to_bin64", DEFAULT, &[i(1)], t("1"));
        ok("to_bin64", DEFAULT, &[i(255)], t("11111111"));
        ok("to_bin64", DEFAULT, &[i(-1)], t("1111111111111111111111111111111111111111111111111111111111111111"));
        ok("to_bin64", DEFAULT, &[i(2147483647)], t("1111111111111111111111111111111"));
        ok("to_bin64", DEFAULT, &[i(-2147483648)], t("1111111111111111111111111111111110000000000000000000000000000000"));
        ok("to_bin64", DEFAULT, &[i(9223372036854775807)], t("111111111111111111111111111111111111111111111111111111111111111"));
        ok("to_bin64", DEFAULT, &[i(-9223372036854775808)], t("1000000000000000000000000000000000000000000000000000000000000000"));
        ok("to_bin64", DEFAULT, &[i(4294967296)], t("100000000000000000000000000000000"));
        ok("to_oct64", DEFAULT, &[i(0)], t("0"));
        ok("to_oct64", DEFAULT, &[i(1)], t("1"));
        ok("to_oct64", DEFAULT, &[i(255)], t("377"));
        ok("to_oct64", DEFAULT, &[i(-1)], t("1777777777777777777777"));
        ok("to_oct64", DEFAULT, &[i(2147483647)], t("17777777777"));
        ok("to_oct64", DEFAULT, &[i(-2147483648)], t("1777777777760000000000"));
        ok("to_oct64", DEFAULT, &[i(9223372036854775807)], t("777777777777777777777"));
        ok("to_oct64", DEFAULT, &[i(-9223372036854775808)], t("1000000000000000000000"));
        ok("to_oct64", DEFAULT, &[i(4294967296)], t("40000000000"));
        ok("to_hex64", DEFAULT, &[i(0)], t("0"));
        ok("to_hex64", DEFAULT, &[i(1)], t("1"));
        ok("to_hex64", DEFAULT, &[i(255)], t("ff"));
        ok("to_hex64", DEFAULT, &[i(-1)], t("ffffffffffffffff"));
        ok("to_hex64", DEFAULT, &[i(2147483647)], t("7fffffff"));
        ok("to_hex64", DEFAULT, &[i(-2147483648)], t("ffffffff80000000"));
        ok("to_hex64", DEFAULT, &[i(9223372036854775807)], t("7fffffffffffffff"));
        ok("to_hex64", DEFAULT, &[i(-9223372036854775808)], t("8000000000000000"));
        ok("to_hex64", DEFAULT, &[i(4294967296)], t("100000000"));
    }

    #[test]
    #[rustfmt::skip]
    fn unicode_functions() {
        ok("unicode_version", DEFAULT, &[], t("16.0"));
        ok("unicode_assigned", DEFAULT, &[t("")], bo(true));
        ok("unicode_assigned", DEFAULT, &[t("abc")], bo(true));
        ok("unicode_assigned", DEFAULT, &[t("héllo wörld")], bo(true));
        ok("unicode_assigned", DEFAULT, &[t("a\u{1f600}b")], bo(true));
        ok("unicode_assigned", DEFAULT, &[t("͸")], bo(false));
        ok("unicode_assigned", DEFAULT, &[t("a͸")], bo(false));
        ok("unicode_assigned", DEFAULT, &[t("\u{e0080}")], bo(false));
        ok("unicode_assigned", DEFAULT, &[t("\u{e000}")], bo(true));
        ok("unicode_assigned", DEFAULT, &[t("\u{10ffff}")], bo(false));
        ok("unicode_assigned", DEFAULT, &[t("\u{fffe}")], bo(false));
        ok("unicode_normalize_func", DEFAULT, &[t(""), t("NFC")], t(""));
        ok("unicode_normalize_func", DEFAULT, &[t("abc"), t("NFC")], t("abc"));
        ok("unicode_normalize_func", DEFAULT, &[t("é"), t("NFC")], t("é"));
        ok("unicode_normalize_func", DEFAULT, &[t("e\u{301}"), t("NFC")], t("é"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{fb01}"), t("NFC")], t("\u{fb01}"));
        ok("unicode_normalize_func", DEFAULT, &[t("ẛ\u{323}"), t("NFC")], t("ẛ\u{323}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{ac00}"), t("NFC")], t("\u{ac00}"));
        ok("unicode_normalize_func", DEFAULT, &[t("가"), t("NFC")], t("\u{ac00}"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{308}\u{323}"), t("NFC")], t("ạ\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{323}\u{308}"), t("NFC")], t("ạ\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{212b}"), t("NFC")], t("Å"));
        ok("unicode_normalize_func", DEFAULT, &[t("Å"), t("NFC")], t("Å"));
        ok("unicode_normalize_func", DEFAULT, &[t("A\u{30a}"), t("NFC")], t("Å"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{2126}"), t("NFC")], t("Ω"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{1d15e}"), t("NFC")], t("\u{1d157}\u{1d165}"));
        ok("unicode_normalize_func", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFC")], t("x\u{327}\u{301}y"));
        ok("unicode_normalize_func", DEFAULT, &[t(""), t("NFD")], t(""));
        ok("unicode_normalize_func", DEFAULT, &[t("abc"), t("NFD")], t("abc"));
        ok("unicode_normalize_func", DEFAULT, &[t("é"), t("NFD")], t("e\u{301}"));
        ok("unicode_normalize_func", DEFAULT, &[t("e\u{301}"), t("NFD")], t("e\u{301}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{fb01}"), t("NFD")], t("\u{fb01}"));
        ok("unicode_normalize_func", DEFAULT, &[t("ẛ\u{323}"), t("NFD")], t("ſ\u{323}\u{307}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{ac00}"), t("NFD")], t("가"));
        ok("unicode_normalize_func", DEFAULT, &[t("가"), t("NFD")], t("가"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{308}\u{323}"), t("NFD")], t("a\u{323}\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{323}\u{308}"), t("NFD")], t("a\u{323}\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{212b}"), t("NFD")], t("A\u{30a}"));
        ok("unicode_normalize_func", DEFAULT, &[t("Å"), t("NFD")], t("A\u{30a}"));
        ok("unicode_normalize_func", DEFAULT, &[t("A\u{30a}"), t("NFD")], t("A\u{30a}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{2126}"), t("NFD")], t("Ω"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{1d15e}"), t("NFD")], t("\u{1d157}\u{1d165}"));
        ok("unicode_normalize_func", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFD")], t("x\u{327}\u{301}y"));
        ok("unicode_normalize_func", DEFAULT, &[t(""), t("NFKC")], t(""));
        ok("unicode_normalize_func", DEFAULT, &[t("abc"), t("NFKC")], t("abc"));
        ok("unicode_normalize_func", DEFAULT, &[t("é"), t("NFKC")], t("é"));
        ok("unicode_normalize_func", DEFAULT, &[t("e\u{301}"), t("NFKC")], t("é"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{fb01}"), t("NFKC")], t("fi"));
        ok("unicode_normalize_func", DEFAULT, &[t("ẛ\u{323}"), t("NFKC")], t("ṩ"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{ac00}"), t("NFKC")], t("\u{ac00}"));
        ok("unicode_normalize_func", DEFAULT, &[t("가"), t("NFKC")], t("\u{ac00}"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{308}\u{323}"), t("NFKC")], t("ạ\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{323}\u{308}"), t("NFKC")], t("ạ\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{212b}"), t("NFKC")], t("Å"));
        ok("unicode_normalize_func", DEFAULT, &[t("Å"), t("NFKC")], t("Å"));
        ok("unicode_normalize_func", DEFAULT, &[t("A\u{30a}"), t("NFKC")], t("Å"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{2126}"), t("NFKC")], t("Ω"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{1d15e}"), t("NFKC")], t("\u{1d157}\u{1d165}"));
        ok("unicode_normalize_func", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFKC")], t("x\u{327}\u{301}y"));
        ok("unicode_normalize_func", DEFAULT, &[t(""), t("NFKD")], t(""));
        ok("unicode_normalize_func", DEFAULT, &[t("abc"), t("NFKD")], t("abc"));
        ok("unicode_normalize_func", DEFAULT, &[t("é"), t("NFKD")], t("e\u{301}"));
        ok("unicode_normalize_func", DEFAULT, &[t("e\u{301}"), t("NFKD")], t("e\u{301}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{fb01}"), t("NFKD")], t("fi"));
        ok("unicode_normalize_func", DEFAULT, &[t("ẛ\u{323}"), t("NFKD")], t("s\u{323}\u{307}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{ac00}"), t("NFKD")], t("가"));
        ok("unicode_normalize_func", DEFAULT, &[t("가"), t("NFKD")], t("가"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{308}\u{323}"), t("NFKD")], t("a\u{323}\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("a\u{323}\u{308}"), t("NFKD")], t("a\u{323}\u{308}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{212b}"), t("NFKD")], t("A\u{30a}"));
        ok("unicode_normalize_func", DEFAULT, &[t("Å"), t("NFKD")], t("A\u{30a}"));
        ok("unicode_normalize_func", DEFAULT, &[t("A\u{30a}"), t("NFKD")], t("A\u{30a}"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{2126}"), t("NFKD")], t("Ω"));
        ok("unicode_normalize_func", DEFAULT, &[t("\u{1d15e}"), t("NFKD")], t("\u{1d157}\u{1d165}"));
        ok("unicode_normalize_func", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFKD")], t("x\u{327}\u{301}y"));
        ok("unicode_is_normalized", DEFAULT, &[t(""), t("NFC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("abc"), t("NFC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("é"), t("NFC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("e\u{301}"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{fb01}"), t("NFC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("ẛ\u{323}"), t("NFC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{ac00}"), t("NFC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("가"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{308}\u{323}"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{323}\u{308}"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{212b}"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("Å"), t("NFC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("A\u{30a}"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{2126}"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{1d15e}"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t(""), t("NFD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("abc"), t("NFD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("é"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("e\u{301}"), t("NFD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{fb01}"), t("NFD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("ẛ\u{323}"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{ac00}"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("가"), t("NFD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{308}\u{323}"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{323}\u{308}"), t("NFD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{212b}"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("Å"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("A\u{30a}"), t("NFD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{2126}"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{1d15e}"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t(""), t("NFKC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("abc"), t("NFKC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("é"), t("NFKC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("e\u{301}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{fb01}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("ẛ\u{323}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{ac00}"), t("NFKC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("가"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{308}\u{323}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{323}\u{308}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{212b}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("Å"), t("NFKC")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("A\u{30a}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{2126}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{1d15e}"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFKC")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t(""), t("NFKD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("abc"), t("NFKD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("é"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("e\u{301}"), t("NFKD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{fb01}"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("ẛ\u{323}"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{ac00}"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("가"), t("NFKD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{308}\u{323}"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("a\u{323}\u{308}"), t("NFKD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{212b}"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("Å"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("A\u{30a}"), t("NFKD")], bo(true));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{2126}"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("\u{1d15e}"), t("NFKD")], bo(false));
        ok("unicode_is_normalized", DEFAULT, &[t("x\u{301}\u{327}y"), t("NFKD")], bo(false));
        ok("unicode_normalize_func", DEFAULT, &[t("e\u{301}"), t("nfc")], t("é"));
        ok("unicode_normalize_func", DEFAULT, &[t("é"), t("nFkD")], t("e\u{301}"));
        err("unicode_normalize_func", DEFAULT, &[t("abc"), t("")], "22023", "invalid normalization form: ");
        err("unicode_normalize_func", DEFAULT, &[t("abc"), t("NFX")], "22023", "invalid normalization form: NFX");
        err("unicode_normalize_func", DEFAULT, &[t("abc"), t("NFC ")], "22023", "invalid normalization form: NFC ");
        ok("unicode_is_normalized", DEFAULT, &[t("abc"), t("nfkc")], bo(true));
        err("unicode_is_normalized", DEFAULT, &[t("abc"), t("x")], "22023", "invalid normalization form: x");
        ok("unistr", DEFAULT, &[t("")], t(""));
        ok("unistr", DEFAULT, &[t("abc")], t("abc"));
        ok("unistr", DEFAULT, &[t("\\0061")], t("a"));
        ok("unistr", DEFAULT, &[t("\\u0061")], t("a"));
        ok("unistr", DEFAULT, &[t("\\+000061")], t("a"));
        ok("unistr", DEFAULT, &[t("\\U00000061")], t("a"));
        ok("unistr", DEFAULT, &[t("d\\0061t\\+000061")], t("data"));
        ok("unistr", DEFAULT, &[t("\\\\")], t("\\"));
        ok("unistr", DEFAULT, &[t("a\\\\b")], t("a\\b"));
        ok("unistr", DEFAULT, &[t("\\00e9")], t("é"));
        ok("unistr", DEFAULT, &[t("\\u00E9")], t("é"));
        ok("unistr", DEFAULT, &[t("\\+01F600")], t("\u{1f600}"));
        ok("unistr", DEFAULT, &[t("\\U0001F600")], t("\u{1f600}"));
        ok("unistr", DEFAULT, &[t("\\D83D\\DE00")], t("\u{1f600}"));
        ok("unistr", DEFAULT, &[t("\\uD83D\\uDE00")], t("\u{1f600}"));
        ok("unistr", DEFAULT, &[t("\\+00D83D\\+00DE00")], t("\u{1f600}"));
        ok("unistr", DEFAULT, &[t("\\U0000D83D\\U0000DE00")], t("\u{1f600}"));
        ok("unistr", DEFAULT, &[t("\\uD83D\\DE00")], t("\u{1f600}"));
        ok("unistr", DEFAULT, &[t("hé\\0061")], t("héa"));
        err("unistr", DEFAULT, &[t("\\D83D")], "42601", "invalid Unicode surrogate pair");
        err("unistr", DEFAULT, &[t("\\D83Dx")], "42601", "invalid Unicode surrogate pair");
        err("unistr", DEFAULT, &[t("\\D83D\\0061")], "42601", "invalid Unicode surrogate pair");
        err("unistr", DEFAULT, &[t("\\D83D\\\\")], "42601", "invalid Unicode surrogate pair");
        err("unistr", DEFAULT, &[t("\\DE00")], "42601", "invalid Unicode surrogate pair");
        err("unistr", DEFAULT, &[t("\\DE00\\D83D")], "42601", "invalid Unicode surrogate pair");
        err("unistr", DEFAULT, &[t("\\D83D\\D83D")], "42601", "invalid Unicode surrogate pair");
        err("unistr", DEFAULT, &[t("\\0000")], "22023", "invalid Unicode code point: 0000");
        err("unistr", DEFAULT, &[t("\\u0000")], "22023", "invalid Unicode code point: 0000");
        err("unistr", DEFAULT, &[t("\\+000000")], "22023", "invalid Unicode code point: 0000");
        err("unistr", DEFAULT, &[t("\\U00000000")], "22023", "invalid Unicode code point: 0000");
        err("unistr", DEFAULT, &[t("\\+110000")], "22023", "invalid Unicode code point: 110000");
        err("unistr", DEFAULT, &[t("\\U00110000")], "22023", "invalid Unicode code point: 110000");
        err("unistr", DEFAULT, &[t("\\UFFFFFFFF")], "22023", "invalid Unicode code point: FFFFFFFF");
        ok("unistr", DEFAULT, &[t("\\+10FFFF")], t("\u{10ffff}"));
        err_full("unistr", DEFAULT, &[t("\\")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\x")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\006")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\u006")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\+00006")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\U0000006")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\u")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\+")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\U")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\00g1")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("a\\")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        err_full("unistr", DEFAULT, &[t("\\0061\\")], "42601", "invalid Unicode escape", None, Some("Unicode escapes must be \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX."));
        ok("unistr", DEFAULT, &[t("\\00610")], t("a0"));
        ok("unistr", DEFAULT, &[t("\\uFFFE")], t("\u{fffe}"));
        ok("unistr", DEFAULT, &[t("\\U0010ffff")], t("\u{10ffff}"));
        ok("unistr", DEFAULT, &[t("\\00e9\\0301")], t("é\u{301}"));
    }
}
