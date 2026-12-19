//! Ports of `src/backend/utils/adt/varchar.c`: the functions of `bpchar`
//! (`character(n)`) and `varchar`.
//!
//! A `varchar` is a text value. A `bpchar` is a text value that has the
//! spaces that pad it to its length. See [crate::functions::datum]. The comparisons and
//! the hash functions of `bpchar` do not look at the spaces at the end.
//!
//! `bpcharcmp` and `btbpchar_pattern_cmp` return -1, 0 or 1. PostgreSQL
//! returns what `memcmp` returns, which is a number that only has the same
//! sign.
//!
//! Not here:
//! - `varchar_support`, which only PostgreSQL's planner calls.
//! - `bpchar_sortsupport`, `btbpchar_pattern_sortsupport`: sort support.

use std::cmp::Ordering;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{getarg_arraytype, ArrayType};
use crate::functions::arrayutils::array_get_integer_typmods;
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INDETERMINATE_COLLATION,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_STRING_DATA_RIGHT_TRUNCATION,
};
use crate::functions::hashfn::{hash_bytes, hash_bytes_extended};
use crate::functions::pg_locale::{pg_newlocale_from_collation, pg_strnxfrm};
use crate::functions::pqformat::pq_getmsgtext;
use crate::functions::varlena::{
    palloc, pg_mbcharcliplen, pg_mbcliplen, text_length, varstr_cmp, varstr_eq, NAMEDATALEN,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    bpcharin,
    bpcharout,
    bpcharrecv,
    bpcharsend,
    bpchar,
    char_bpchar,
    bpchar_name,
    name_bpchar,
    bpchartypmodin,
    bpchartypmodout,
    varcharin,
    varcharout,
    varcharrecv,
    varcharsend,
    varchar,
    varchartypmodin,
    varchartypmodout,
    bpcharlen,
    bpcharoctetlen,
    bpchareq,
    bpcharne,
    bpcharlt,
    bpcharle,
    bpchargt,
    bpcharge,
    bpcharcmp,
    bpchar_larger,
    bpchar_smaller,
    hashbpchar,
    hashbpcharextended,
    bpchar_pattern_lt,
    bpchar_pattern_le,
    bpchar_pattern_ge,
    bpchar_pattern_gt,
    btbpchar_pattern_cmp,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// PostgreSQL's `VARHDRSZ`: a type modifier of `bpchar` and `varchar` is
/// the length plus this number.
const VARHDRSZ: i32 = 4;

/// PostgreSQL's `MaxAttrSize`: the largest length of `character(n)` and
/// `varchar(n)`.
const MAX_ATTR_SIZE: i32 = 10 * 1024 * 1024;

/// `bpcharin(cstring, oid, int4)`: the text with spaces up to the length of
/// the type modifier. A longer text is an error when the part that is too
/// long has something that is not a space.
fn bpcharin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(bpchar_input(call.cstring(0), call.int32(2))?))
}

/// `bpcharout(bpchar)`.
fn bpcharout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.text(0)))
}

/// `bpcharrecv(internal, oid, int4)`.
fn bpcharrecv(call: &Call<'_>) -> Result<Value> {
    let str = pq_getmsgtext(call.bytea(0))?;
    Ok(datum::text(bpchar_input(str, call.int32(2))?))
}

/// `bpcharsend(bpchar)`.
fn bpcharsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.text(0).as_bytes().to_vec()))
}

/// `bpchar(bpchar, int4, bool)`: the cast of a `bpchar` to a length. The
/// third argument says that the cast is explicit: it then cuts a text that
/// is too long, and an implicit cast refuses one that has more than spaces
/// in the part that is too long.
fn bpchar(call: &Call<'_>) -> Result<Value> {
    let source = call.text(0);
    let maxlen = call.int32(1);
    let is_explicit = call.bool(2);
    // No length to check.
    if maxlen < VARHDRSZ {
        return Ok(call.datum(0).clone());
    }
    let maxlen = maxlen - VARHDRSZ;
    let charlen = text_length(source);
    if charlen == maxlen {
        return Ok(call.datum(0).clone());
    }
    if charlen > maxlen {
        let maxmblen = pg_mbcharcliplen(source, maxlen);
        if !is_explicit && source.as_bytes()[maxmblen..].iter().any(|&c| c != b' ') {
            return Err(value_too_long("character", maxlen));
        }
        return Ok(datum::text(&source[..maxmblen]));
    }
    // C adds the lengths as an int and gives palloc the int as a Size.
    let len = source.len() as i32;
    let bytes = len.wrapping_add(maxlen - charlen);
    palloc(bytes.wrapping_add(VARHDRSZ) as u64)?;
    Ok(datum::text(pad(source, (maxlen - charlen) as usize)))
}

/// The cast of a `"char"` to a `bpchar`: a text with the one byte.
fn char_bpchar(call: &Call<'_>) -> Result<Value> {
    let c = call.char(0);
    // PostgreSQL makes a value with the byte also when the byte is zero or
    // is not a character of UTF8. The form of a `bpchar` here is a text,
    // which cannot have such a byte.
    if c == 0 || !c.is_ascii() {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("cannot cast the \"char\" with the code {c} to character"),
        ));
    }
    Ok(datum::text(char::from(c).to_string()))
}

/// The cast of a `bpchar` to a `name`: the first 63 bytes without the
/// spaces at the end.
fn bpchar_name(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let len = pg_mbcliplen(s, NAMEDATALEN - 1);
    Ok(datum::text(s[..len].trim_end_matches(' ')))
}

/// The cast of a `name` to a `bpchar`.
fn name_bpchar(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(call.text(0)))
}

/// `bpchartypmodin(cstring[])`.
fn bpchartypmodin(call: &Call<'_>) -> Result<Value> {
    let ta = getarg_arraytype(call, 0);
    Ok(datum::int32(anychar_typmodin(ta, "char")?))
}

/// `bpchartypmodout(int4)`.
fn bpchartypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(anychar_typmodout(call.int32(0))))
}

/// `varcharin(cstring, oid, int4)`. A text that is longer than the length
/// of the type modifier is an error when the part that is too long has
/// something that is not a space.
fn varcharin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(varchar_input(call.cstring(0), call.int32(2))?))
}

/// `varcharout(varchar)`.
fn varcharout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.text(0)))
}

/// `varcharrecv(internal, oid, int4)`.
fn varcharrecv(call: &Call<'_>) -> Result<Value> {
    let str = pq_getmsgtext(call.bytea(0))?;
    Ok(datum::text(varchar_input(str, call.int32(2))?))
}

/// `varcharsend(varchar)`.
fn varcharsend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.text(0).as_bytes().to_vec()))
}

/// `varchar(varchar, int4, bool)`: the cast of a `varchar` to a length. The
/// third argument is that of [bpchar].
fn varchar(call: &Call<'_>) -> Result<Value> {
    let source = call.text(0);
    let typmod = call.int32(1);
    let is_explicit = call.bool(2);
    // C subtracts in an int, which wraps. The four smallest type modifiers
    // give a large maxlen, so the text is not cut.
    let maxlen = typmod.wrapping_sub(VARHDRSZ);
    // No length to check, or the text is short enough in bytes, so it is
    // short enough in characters.
    if maxlen < 0 || source.len() <= maxlen as usize {
        return Ok(call.datum(0).clone());
    }
    let maxmblen = pg_mbcharcliplen(source, maxlen);
    if !is_explicit && source.as_bytes()[maxmblen..].iter().any(|&c| c != b' ') {
        return Err(value_too_long("character varying", maxlen));
    }
    Ok(datum::text(&source[..maxmblen]))
}

/// `varchartypmodin(cstring[])`.
fn varchartypmodin(call: &Call<'_>) -> Result<Value> {
    let ta = getarg_arraytype(call, 0);
    Ok(datum::int32(anychar_typmodin(ta, "varchar")?))
}

/// `varchartypmodout(int4)`.
fn varchartypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(anychar_typmodout(call.int32(0))))
}

/// `length(bpchar)`: the number of characters without the spaces at the
/// end.
fn bpcharlen(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(text_length(bc_true(call.text(0)))))
}

/// `octet_length(bpchar)`: the number of bytes with the spaces at the end.
fn bpcharoctetlen(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.text(0).len() as i32))
}

/// `bpchar = bpchar`.
fn bpchareq(call: &Call<'_>) -> Result<Value> {
    let result = bpchar_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(result))
}

/// `bpchar <> bpchar`.
fn bpcharne(call: &Call<'_>) -> Result<Value> {
    let result = bpchar_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(!result))
}

/// The comparisons of two `bpchar` values that use the order of the
/// collation.
macro_rules! bpchar_comparisons {
    ($($name:ident: $op:tt,)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let cmp = bpchar_cmp(call.text(0), call.text(1), call.collation())?;
            Ok(datum::bool(cmp $op Ordering::Equal))
        }
    )*};
}

bpchar_comparisons! {
    bpcharlt: <,
    bpcharle: <=,
    bpchargt: >,
    bpcharge: >=,
}

/// `bpcharcmp(bpchar, bpchar)`.
fn bpcharcmp(call: &Call<'_>) -> Result<Value> {
    let cmp = bpchar_cmp(call.text(0), call.text(1), call.collation())?;
    Ok(datum::int32(cmp as i32))
}

/// `bpchar_larger(bpchar, bpchar)`.
fn bpchar_larger(call: &Call<'_>) -> Result<Value> {
    let cmp = bpchar_cmp(call.text(0), call.text(1), call.collation())?;
    let larger = if cmp.is_ge() { 0 } else { 1 };
    Ok(call.datum(larger).clone())
}

/// `bpchar_smaller(bpchar, bpchar)`.
fn bpchar_smaller(call: &Call<'_>) -> Result<Value> {
    let cmp = bpchar_cmp(call.text(0), call.text(1), call.collation())?;
    let smaller = if cmp.is_le() { 0 } else { 1 };
    Ok(call.datum(smaller).clone())
}

/// `hashbpchar(bpchar)`.
fn hashbpchar(call: &Call<'_>) -> Result<Value> {
    let key = bpchar_hash_key(call)?;
    Ok(datum::int32(hash_bytes(&key) as i32))
}

/// `hashbpcharextended(bpchar, int8)`: a hash of 64 bits with a seed.
fn hashbpcharextended(call: &Call<'_>) -> Result<Value> {
    let key = bpchar_hash_key(call)?;
    let seed = call.int64(1) as u64;
    Ok(datum::int64(hash_bytes_extended(&key, seed) as i64))
}

/// The comparisons of the operator class `bpchar_pattern_ops`, which
/// compare the bytes with any collation.
macro_rules! bpchar_pattern_comparisons {
    ($($name:ident: $op:tt,)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let result = internal_bpchar_pattern_compare(call.text(0), call.text(1));
            Ok(datum::bool(result $op Ordering::Equal))
        }
    )*};
}

bpchar_pattern_comparisons! {
    bpchar_pattern_lt: <,
    bpchar_pattern_le: <=,
    bpchar_pattern_ge: >=,
    bpchar_pattern_gt: >,
}

/// `btbpchar_pattern_cmp(bpchar, bpchar)`.
fn btbpchar_pattern_cmp(call: &Call<'_>) -> Result<Value> {
    let result = internal_bpchar_pattern_compare(call.text(0), call.text(1));
    Ok(datum::int32(result as i32))
}

/// `anychar_typmodin`: the type modifier for the length in `ta`, the
/// `cstring[]` of the numbers that are written after the name of the type.
/// `typename` is the name in the messages.
fn anychar_typmodin(ta: ArrayType<'_>, typename: &str) -> Result<i32> {
    let tl = array_get_integer_typmods(ta)?;
    let &[length] = tl.as_slice() else {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "invalid type modifier",
        ));
    };
    if length < 1 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("length for type {typename} must be at least 1"),
        ));
    }
    if length > MAX_ATTR_SIZE {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("length for type {typename} cannot exceed {MAX_ATTR_SIZE}"),
        ));
    }
    Ok(VARHDRSZ + length)
}

/// `anychar_typmodout`: `(n)` for the length `n` of the type modifier, or
/// nothing when it has no length.
fn anychar_typmodout(typmod: i32) -> String {
    if typmod > VARHDRSZ {
        format!("({})", typmod - VARHDRSZ)
    } else {
        String::new()
    }
}

/// `bpchar_input`: the `bpchar` value for the text `s` and the type
/// modifier `atttypmod`.
fn bpchar_input(s: &str, atttypmod: i32) -> Result<String> {
    // No length: the value is the text.
    if atttypmod < VARHDRSZ {
        return Ok(s.to_string());
    }
    let maxlen = atttypmod - VARHDRSZ;
    let charlen = text_length(s);
    if charlen > maxlen {
        let mbmaxlen = pg_mbcharcliplen(s, maxlen);
        if s.as_bytes()[mbmaxlen..].iter().any(|&c| c != b' ') {
            return Err(value_too_long("character", maxlen));
        }
        return Ok(s[..mbmaxlen].to_string());
    }
    // C adds the lengths as a size_t, which does not wrap here.
    let spaces = (maxlen - charlen) as u64;
    palloc(s.len() as u64 + spaces + VARHDRSZ as u64)?;
    Ok(pad(s, spaces as usize))
}

/// `varchar_input`: the `varchar` value for the text `s` and the type
/// modifier `atttypmod`.
fn varchar_input(s: &str, atttypmod: i32) -> Result<&str> {
    // No length to check. C subtracts before this check, but it does not
    // use the result when the check fails.
    if atttypmod < VARHDRSZ {
        return Ok(s);
    }
    let maxlen = atttypmod - VARHDRSZ;
    if s.len() > maxlen as usize {
        let mbmaxlen = pg_mbcharcliplen(s, maxlen);
        if s.as_bytes()[mbmaxlen..].iter().any(|&c| c != b' ') {
            return Err(value_too_long("character varying", maxlen));
        }
        return Ok(&s[..mbmaxlen]);
    }
    Ok(s)
}

/// `s` and `spaces` spaces after it.
fn pad(s: &str, spaces: usize) -> String {
    let mut result = String::with_capacity(s.len() + spaces);
    result.push_str(s);
    result.extend(std::iter::repeat_n(' ', spaces));
    result
}

fn value_too_long(type_name: &str, maxlen: i32) -> LimboError {
    ereport(
        ERRCODE_STRING_DATA_RIGHT_TRUNCATION,
        format!("value too long for type {type_name}({maxlen})"),
    )
}

/// `bcTruelen`: `arg` without the spaces at its end.
fn bc_true(arg: &str) -> &str {
    arg.trim_end_matches(' ')
}

/// The order of two `bpchar` values in the collation `collid`.
fn bpchar_cmp(arg1: &str, arg2: &str, collid: Oid) -> Result<Ordering> {
    varstr_cmp(bc_true(arg1).as_bytes(), bc_true(arg2).as_bytes(), collid)
}

/// The test of `bpchareq`.
fn bpchar_isequal(arg1: &str, arg2: &str, collid: Oid) -> Result<bool> {
    varstr_eq(bc_true(arg1).as_bytes(), bc_true(arg2).as_bytes(), collid)
}

/// `internal_bpchar_pattern_compare`: the order of the bytes.
fn internal_bpchar_pattern_compare(arg1: &str, arg2: &str) -> Ordering {
    bc_true(arg1).as_bytes().cmp(bc_true(arg2).as_bytes())
}

/// The bytes that the hash functions of the `bpchar` of argument 0 hash:
/// the text without the spaces at the end, or the sort key of that text in
/// a nondeterministic collation, so that equal values have one hash.
fn bpchar_hash_key<'a>(call: &Call<'a>) -> Result<std::borrow::Cow<'a, [u8]>> {
    let collid = call.collation();
    if collid == INVALID_OID {
        return Err(Report::new(
            ERRCODE_INDETERMINATE_COLLATION,
            "could not determine which collation to use for string hashing",
        )
        .hint("Use the COLLATE clause to set the collation explicitly.")
        .into());
    }
    let key = bc_true(call.text(0)).as_bytes();
    let mylocale = pg_newlocale_from_collation(collid)?;
    if mylocale.deterministic {
        return Ok(key.into());
    }
    // PostgreSQL hashes the sort key and the zero byte that ends it.
    let mut buf = pg_strnxfrm(key, &mylocale)?;
    buf.push(0);
    Ok(buf.into())
}

#[cfg(test)]
mod tests {
    use crate::functions::arrayutils::tests::{refused_typmod_arrays, typmod_array};
    use crate::functions::varlena::testing::*;

    /// The cast to a length asks palloc for the length in bytes and the
    /// header, and fails at once for more than MaxAllocSize bytes. The
    /// messages are those of the reference server. For 'é', C adds the
    /// lengths as an int, which wraps, and gives the negative int to palloc.
    #[test]
    #[rustfmt::skip]
    fn bpchar_refuses_a_length_above_max_alloc_size() {
        err("bpchar", DEFAULT, &[t("a"), i(1073741824), bo(true)], "XX000", "invalid memory alloc request size 1073741824");
        err("bpchar", DEFAULT, &[t("ab "), i(2147483647), bo(false)], "XX000", "invalid memory alloc request size 2147483647");
        err("bpchar", DEFAULT, &[t("a"), i(1179951468), bo(true)], "XX000", "invalid memory alloc request size 1179951468");
        err("bpchar", DEFAULT, &[t("é"), i(2147483647), bo(true)], "XX000", "invalid memory alloc request size 18446744071562067968");
        err("bpcharin", DEFAULT, &[t("abc"), i(0), i(2147483647)], "XX000", "invalid memory alloc request size 2147483647");
        err("bpcharin", DEFAULT, &[t("é"), i(0), i(2147483647)], "XX000", "invalid memory alloc request size 2147483648");
        err("bpcharin", DEFAULT, &[t("a"), i(0), i(1073741824)], "XX000", "invalid memory alloc request size 1073741824");
    }

    /// The results of PostgreSQL for the smallest type modifiers, which
    /// make the subtraction of `VARHDRSZ` wrap in C.
    #[test]
    #[rustfmt::skip]
    fn varchar_accepts_the_smallest_type_modifiers() {
        for typmod in [-2147483648, -2147483645, -2147483644] {
            ok("varchar", DEFAULT, &[t("abc"), i(typmod), bo(false)], t("abc"));
            ok("varchar", DEFAULT, &[t("abc"), i(typmod), bo(true)], t("abc"));
            ok("varcharin", DEFAULT, &[t("abc"), i(0), i(typmod)], t("abc"));
            ok("bpcharin", DEFAULT, &[t("abc"), i(0), i(typmod)], t("abc"));
            ok("bpchar", DEFAULT, &[t("abc"), i(typmod), bo(false)], t("abc"));
        }
    }

    #[test]
    #[rustfmt::skip]
    fn bpchar_and_varchar_input_and_casts() {
        ok("bpcharin", DEFAULT, &[t(""), i(0), i(-1)], t(""));
        ok("bpcharin", DEFAULT, &[t(""), i(0), i(0)], t(""));
        ok("bpcharin", DEFAULT, &[t(""), i(0), i(4)], t(""));
        ok("bpcharin", DEFAULT, &[t(""), i(0), i(5)], t(" "));
        ok("bpcharin", DEFAULT, &[t(""), i(0), i(6)], t("  "));
        ok("bpcharin", DEFAULT, &[t(""), i(0), i(7)], t("   "));
        ok("bpcharin", DEFAULT, &[t(""), i(0), i(14)], t("          "));
        ok("bpcharin", DEFAULT, &[t("a"), i(0), i(-1)], t("a"));
        ok("bpcharin", DEFAULT, &[t("a"), i(0), i(0)], t("a"));
        err("bpcharin", DEFAULT, &[t("a"), i(0), i(4)], "22001", "value too long for type character(0)");
        ok("bpcharin", DEFAULT, &[t("a"), i(0), i(5)], t("a"));
        ok("bpcharin", DEFAULT, &[t("a"), i(0), i(6)], t("a "));
        ok("bpcharin", DEFAULT, &[t("a"), i(0), i(7)], t("a  "));
        ok("bpcharin", DEFAULT, &[t("a"), i(0), i(14)], t("a         "));
        ok("bpcharin", DEFAULT, &[t("abc"), i(0), i(-1)], t("abc"));
        ok("bpcharin", DEFAULT, &[t("abc"), i(0), i(0)], t("abc"));
        err("bpcharin", DEFAULT, &[t("abc"), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("abc"), i(0), i(5)], "22001", "value too long for type character(1)");
        err("bpcharin", DEFAULT, &[t("abc"), i(0), i(6)], "22001", "value too long for type character(2)");
        ok("bpcharin", DEFAULT, &[t("abc"), i(0), i(7)], t("abc"));
        ok("bpcharin", DEFAULT, &[t("abc"), i(0), i(14)], t("abc       "));
        ok("bpcharin", DEFAULT, &[t("abc "), i(0), i(-1)], t("abc "));
        ok("bpcharin", DEFAULT, &[t("abc "), i(0), i(0)], t("abc "));
        err("bpcharin", DEFAULT, &[t("abc "), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("abc "), i(0), i(5)], "22001", "value too long for type character(1)");
        err("bpcharin", DEFAULT, &[t("abc "), i(0), i(6)], "22001", "value too long for type character(2)");
        ok("bpcharin", DEFAULT, &[t("abc "), i(0), i(7)], t("abc"));
        ok("bpcharin", DEFAULT, &[t("abc "), i(0), i(14)], t("abc       "));
        ok("bpcharin", DEFAULT, &[t("abc   "), i(0), i(-1)], t("abc   "));
        ok("bpcharin", DEFAULT, &[t("abc   "), i(0), i(0)], t("abc   "));
        err("bpcharin", DEFAULT, &[t("abc   "), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("abc   "), i(0), i(5)], "22001", "value too long for type character(1)");
        err("bpcharin", DEFAULT, &[t("abc   "), i(0), i(6)], "22001", "value too long for type character(2)");
        ok("bpcharin", DEFAULT, &[t("abc   "), i(0), i(7)], t("abc"));
        ok("bpcharin", DEFAULT, &[t("abc   "), i(0), i(14)], t("abc       "));
        ok("bpcharin", DEFAULT, &[t("ab c"), i(0), i(-1)], t("ab c"));
        ok("bpcharin", DEFAULT, &[t("ab c"), i(0), i(0)], t("ab c"));
        err("bpcharin", DEFAULT, &[t("ab c"), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("ab c"), i(0), i(5)], "22001", "value too long for type character(1)");
        err("bpcharin", DEFAULT, &[t("ab c"), i(0), i(6)], "22001", "value too long for type character(2)");
        err("bpcharin", DEFAULT, &[t("ab c"), i(0), i(7)], "22001", "value too long for type character(3)");
        ok("bpcharin", DEFAULT, &[t("ab c"), i(0), i(14)], t("ab c      "));
        ok("bpcharin", DEFAULT, &[t("   "), i(0), i(-1)], t("   "));
        ok("bpcharin", DEFAULT, &[t("   "), i(0), i(0)], t("   "));
        ok("bpcharin", DEFAULT, &[t("   "), i(0), i(4)], t(""));
        ok("bpcharin", DEFAULT, &[t("   "), i(0), i(5)], t(" "));
        ok("bpcharin", DEFAULT, &[t("   "), i(0), i(6)], t("  "));
        ok("bpcharin", DEFAULT, &[t("   "), i(0), i(7)], t("   "));
        ok("bpcharin", DEFAULT, &[t("   "), i(0), i(14)], t("          "));
        ok("bpcharin", DEFAULT, &[t("héllo"), i(0), i(-1)], t("héllo"));
        ok("bpcharin", DEFAULT, &[t("héllo"), i(0), i(0)], t("héllo"));
        err("bpcharin", DEFAULT, &[t("héllo"), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("héllo"), i(0), i(5)], "22001", "value too long for type character(1)");
        err("bpcharin", DEFAULT, &[t("héllo"), i(0), i(6)], "22001", "value too long for type character(2)");
        err("bpcharin", DEFAULT, &[t("héllo"), i(0), i(7)], "22001", "value too long for type character(3)");
        ok("bpcharin", DEFAULT, &[t("héllo"), i(0), i(14)], t("héllo     "));
        ok("bpcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(-1)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("bpcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(0)], t("\u{65e5}\u{672c}\u{8a9e} "));
        err("bpcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(5)], "22001", "value too long for type character(1)");
        err("bpcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(6)], "22001", "value too long for type character(2)");
        ok("bpcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(7)], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("bpcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(14)], t("\u{65e5}\u{672c}\u{8a9e}       "));
        ok("bpcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(-1)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("bpcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(0)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        err("bpcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(5)], "22001", "value too long for type character(1)");
        err("bpcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(6)], "22001", "value too long for type character(2)");
        err("bpcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(7)], "22001", "value too long for type character(3)");
        ok("bpcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(14)], t("a\u{65e5}\u{672c}\u{8a9e}      "));
        ok("bpcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(-1)], t("\u{1f600}\u{1f600}"));
        ok("bpcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(0)], t("\u{1f600}\u{1f600}"));
        err("bpcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(4)], "22001", "value too long for type character(0)");
        err("bpcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(5)], "22001", "value too long for type character(1)");
        ok("bpcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(6)], t("\u{1f600}\u{1f600}"));
        ok("bpcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(7)], t("\u{1f600}\u{1f600} "));
        ok("bpcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(14)], t("\u{1f600}\u{1f600}        "));
        ok("varcharin", DEFAULT, &[t(""), i(0), i(-1)], t(""));
        ok("varcharin", DEFAULT, &[t(""), i(0), i(0)], t(""));
        ok("varcharin", DEFAULT, &[t(""), i(0), i(4)], t(""));
        ok("varcharin", DEFAULT, &[t(""), i(0), i(5)], t(""));
        ok("varcharin", DEFAULT, &[t(""), i(0), i(6)], t(""));
        ok("varcharin", DEFAULT, &[t(""), i(0), i(7)], t(""));
        ok("varcharin", DEFAULT, &[t(""), i(0), i(14)], t(""));
        ok("varcharin", DEFAULT, &[t("a"), i(0), i(-1)], t("a"));
        ok("varcharin", DEFAULT, &[t("a"), i(0), i(0)], t("a"));
        err("varcharin", DEFAULT, &[t("a"), i(0), i(4)], "22001", "value too long for type character varying(0)");
        ok("varcharin", DEFAULT, &[t("a"), i(0), i(5)], t("a"));
        ok("varcharin", DEFAULT, &[t("a"), i(0), i(6)], t("a"));
        ok("varcharin", DEFAULT, &[t("a"), i(0), i(7)], t("a"));
        ok("varcharin", DEFAULT, &[t("a"), i(0), i(14)], t("a"));
        ok("varcharin", DEFAULT, &[t("abc"), i(0), i(-1)], t("abc"));
        ok("varcharin", DEFAULT, &[t("abc"), i(0), i(0)], t("abc"));
        err("varcharin", DEFAULT, &[t("abc"), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("abc"), i(0), i(5)], "22001", "value too long for type character varying(1)");
        err("varcharin", DEFAULT, &[t("abc"), i(0), i(6)], "22001", "value too long for type character varying(2)");
        ok("varcharin", DEFAULT, &[t("abc"), i(0), i(7)], t("abc"));
        ok("varcharin", DEFAULT, &[t("abc"), i(0), i(14)], t("abc"));
        ok("varcharin", DEFAULT, &[t("abc "), i(0), i(-1)], t("abc "));
        ok("varcharin", DEFAULT, &[t("abc "), i(0), i(0)], t("abc "));
        err("varcharin", DEFAULT, &[t("abc "), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("abc "), i(0), i(5)], "22001", "value too long for type character varying(1)");
        err("varcharin", DEFAULT, &[t("abc "), i(0), i(6)], "22001", "value too long for type character varying(2)");
        ok("varcharin", DEFAULT, &[t("abc "), i(0), i(7)], t("abc"));
        ok("varcharin", DEFAULT, &[t("abc "), i(0), i(14)], t("abc "));
        ok("varcharin", DEFAULT, &[t("abc   "), i(0), i(-1)], t("abc   "));
        ok("varcharin", DEFAULT, &[t("abc   "), i(0), i(0)], t("abc   "));
        err("varcharin", DEFAULT, &[t("abc   "), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("abc   "), i(0), i(5)], "22001", "value too long for type character varying(1)");
        err("varcharin", DEFAULT, &[t("abc   "), i(0), i(6)], "22001", "value too long for type character varying(2)");
        ok("varcharin", DEFAULT, &[t("abc   "), i(0), i(7)], t("abc"));
        ok("varcharin", DEFAULT, &[t("abc   "), i(0), i(14)], t("abc   "));
        ok("varcharin", DEFAULT, &[t("ab c"), i(0), i(-1)], t("ab c"));
        ok("varcharin", DEFAULT, &[t("ab c"), i(0), i(0)], t("ab c"));
        err("varcharin", DEFAULT, &[t("ab c"), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("ab c"), i(0), i(5)], "22001", "value too long for type character varying(1)");
        err("varcharin", DEFAULT, &[t("ab c"), i(0), i(6)], "22001", "value too long for type character varying(2)");
        err("varcharin", DEFAULT, &[t("ab c"), i(0), i(7)], "22001", "value too long for type character varying(3)");
        ok("varcharin", DEFAULT, &[t("ab c"), i(0), i(14)], t("ab c"));
        ok("varcharin", DEFAULT, &[t("   "), i(0), i(-1)], t("   "));
        ok("varcharin", DEFAULT, &[t("   "), i(0), i(0)], t("   "));
        ok("varcharin", DEFAULT, &[t("   "), i(0), i(4)], t(""));
        ok("varcharin", DEFAULT, &[t("   "), i(0), i(5)], t(" "));
        ok("varcharin", DEFAULT, &[t("   "), i(0), i(6)], t("  "));
        ok("varcharin", DEFAULT, &[t("   "), i(0), i(7)], t("   "));
        ok("varcharin", DEFAULT, &[t("   "), i(0), i(14)], t("   "));
        ok("varcharin", DEFAULT, &[t("héllo"), i(0), i(-1)], t("héllo"));
        ok("varcharin", DEFAULT, &[t("héllo"), i(0), i(0)], t("héllo"));
        err("varcharin", DEFAULT, &[t("héllo"), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("héllo"), i(0), i(5)], "22001", "value too long for type character varying(1)");
        err("varcharin", DEFAULT, &[t("héllo"), i(0), i(6)], "22001", "value too long for type character varying(2)");
        err("varcharin", DEFAULT, &[t("héllo"), i(0), i(7)], "22001", "value too long for type character varying(3)");
        ok("varcharin", DEFAULT, &[t("héllo"), i(0), i(14)], t("héllo"));
        ok("varcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(-1)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("varcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(0)], t("\u{65e5}\u{672c}\u{8a9e} "));
        err("varcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(5)], "22001", "value too long for type character varying(1)");
        err("varcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(6)], "22001", "value too long for type character varying(2)");
        ok("varcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(7)], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("varcharin", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), i(14)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("varcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(-1)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("varcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(0)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        err("varcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(5)], "22001", "value too long for type character varying(1)");
        err("varcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(6)], "22001", "value too long for type character varying(2)");
        err("varcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(7)], "22001", "value too long for type character varying(3)");
        ok("varcharin", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), i(14)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("varcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(-1)], t("\u{1f600}\u{1f600}"));
        ok("varcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(0)], t("\u{1f600}\u{1f600}"));
        err("varcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(4)], "22001", "value too long for type character varying(0)");
        err("varcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(5)], "22001", "value too long for type character varying(1)");
        ok("varcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(6)], t("\u{1f600}\u{1f600}"));
        ok("varcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(7)], t("\u{1f600}\u{1f600}"));
        ok("varcharin", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), i(14)], t("\u{1f600}\u{1f600}"));
        ok("bpchar", DEFAULT, &[t(""), i(-1), bo(false)], t(""));
        ok("bpchar", DEFAULT, &[t(""), i(-1), bo(true)], t(""));
        ok("bpchar", DEFAULT, &[t(""), i(0), bo(false)], t(""));
        ok("bpchar", DEFAULT, &[t(""), i(0), bo(true)], t(""));
        ok("bpchar", DEFAULT, &[t(""), i(4), bo(false)], t(""));
        ok("bpchar", DEFAULT, &[t(""), i(4), bo(true)], t(""));
        ok("bpchar", DEFAULT, &[t(""), i(5), bo(false)], t(" "));
        ok("bpchar", DEFAULT, &[t(""), i(5), bo(true)], t(" "));
        ok("bpchar", DEFAULT, &[t(""), i(6), bo(false)], t("  "));
        ok("bpchar", DEFAULT, &[t(""), i(6), bo(true)], t("  "));
        ok("bpchar", DEFAULT, &[t(""), i(7), bo(false)], t("   "));
        ok("bpchar", DEFAULT, &[t(""), i(7), bo(true)], t("   "));
        ok("bpchar", DEFAULT, &[t(""), i(14), bo(false)], t("          "));
        ok("bpchar", DEFAULT, &[t(""), i(14), bo(true)], t("          "));
        ok("bpchar", DEFAULT, &[t("a"), i(-1), bo(false)], t("a"));
        ok("bpchar", DEFAULT, &[t("a"), i(-1), bo(true)], t("a"));
        ok("bpchar", DEFAULT, &[t("a"), i(0), bo(false)], t("a"));
        ok("bpchar", DEFAULT, &[t("a"), i(0), bo(true)], t("a"));
        err("bpchar", DEFAULT, &[t("a"), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("a"), i(4), bo(true)], t(""));
        ok("bpchar", DEFAULT, &[t("a"), i(5), bo(false)], t("a"));
        ok("bpchar", DEFAULT, &[t("a"), i(5), bo(true)], t("a"));
        ok("bpchar", DEFAULT, &[t("a"), i(6), bo(false)], t("a "));
        ok("bpchar", DEFAULT, &[t("a"), i(6), bo(true)], t("a "));
        ok("bpchar", DEFAULT, &[t("a"), i(7), bo(false)], t("a  "));
        ok("bpchar", DEFAULT, &[t("a"), i(7), bo(true)], t("a  "));
        ok("bpchar", DEFAULT, &[t("a"), i(14), bo(false)], t("a         "));
        ok("bpchar", DEFAULT, &[t("a"), i(14), bo(true)], t("a         "));
        ok("bpchar", DEFAULT, &[t("abc"), i(-1), bo(false)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc"), i(-1), bo(true)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc"), i(0), bo(false)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc"), i(0), bo(true)], t("abc"));
        err("bpchar", DEFAULT, &[t("abc"), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("abc"), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("abc"), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("abc"), i(5), bo(true)], t("a"));
        err("bpchar", DEFAULT, &[t("abc"), i(6), bo(false)], "22001", "value too long for type character(2)");
        ok("bpchar", DEFAULT, &[t("abc"), i(6), bo(true)], t("ab"));
        ok("bpchar", DEFAULT, &[t("abc"), i(7), bo(false)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc"), i(7), bo(true)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc"), i(14), bo(false)], t("abc       "));
        ok("bpchar", DEFAULT, &[t("abc"), i(14), bo(true)], t("abc       "));
        ok("bpchar", DEFAULT, &[t("abc "), i(-1), bo(false)], t("abc "));
        ok("bpchar", DEFAULT, &[t("abc "), i(-1), bo(true)], t("abc "));
        ok("bpchar", DEFAULT, &[t("abc "), i(0), bo(false)], t("abc "));
        ok("bpchar", DEFAULT, &[t("abc "), i(0), bo(true)], t("abc "));
        err("bpchar", DEFAULT, &[t("abc "), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("abc "), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("abc "), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("abc "), i(5), bo(true)], t("a"));
        err("bpchar", DEFAULT, &[t("abc "), i(6), bo(false)], "22001", "value too long for type character(2)");
        ok("bpchar", DEFAULT, &[t("abc "), i(6), bo(true)], t("ab"));
        ok("bpchar", DEFAULT, &[t("abc "), i(7), bo(false)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc "), i(7), bo(true)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc "), i(14), bo(false)], t("abc       "));
        ok("bpchar", DEFAULT, &[t("abc "), i(14), bo(true)], t("abc       "));
        ok("bpchar", DEFAULT, &[t("abc   "), i(-1), bo(false)], t("abc   "));
        ok("bpchar", DEFAULT, &[t("abc   "), i(-1), bo(true)], t("abc   "));
        ok("bpchar", DEFAULT, &[t("abc   "), i(0), bo(false)], t("abc   "));
        ok("bpchar", DEFAULT, &[t("abc   "), i(0), bo(true)], t("abc   "));
        err("bpchar", DEFAULT, &[t("abc   "), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("abc   "), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("abc   "), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("abc   "), i(5), bo(true)], t("a"));
        err("bpchar", DEFAULT, &[t("abc   "), i(6), bo(false)], "22001", "value too long for type character(2)");
        ok("bpchar", DEFAULT, &[t("abc   "), i(6), bo(true)], t("ab"));
        ok("bpchar", DEFAULT, &[t("abc   "), i(7), bo(false)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc   "), i(7), bo(true)], t("abc"));
        ok("bpchar", DEFAULT, &[t("abc   "), i(14), bo(false)], t("abc       "));
        ok("bpchar", DEFAULT, &[t("abc   "), i(14), bo(true)], t("abc       "));
        ok("bpchar", DEFAULT, &[t("ab c"), i(-1), bo(false)], t("ab c"));
        ok("bpchar", DEFAULT, &[t("ab c"), i(-1), bo(true)], t("ab c"));
        ok("bpchar", DEFAULT, &[t("ab c"), i(0), bo(false)], t("ab c"));
        ok("bpchar", DEFAULT, &[t("ab c"), i(0), bo(true)], t("ab c"));
        err("bpchar", DEFAULT, &[t("ab c"), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("ab c"), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("ab c"), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("ab c"), i(5), bo(true)], t("a"));
        err("bpchar", DEFAULT, &[t("ab c"), i(6), bo(false)], "22001", "value too long for type character(2)");
        ok("bpchar", DEFAULT, &[t("ab c"), i(6), bo(true)], t("ab"));
        err("bpchar", DEFAULT, &[t("ab c"), i(7), bo(false)], "22001", "value too long for type character(3)");
        ok("bpchar", DEFAULT, &[t("ab c"), i(7), bo(true)], t("ab "));
        ok("bpchar", DEFAULT, &[t("ab c"), i(14), bo(false)], t("ab c      "));
        ok("bpchar", DEFAULT, &[t("ab c"), i(14), bo(true)], t("ab c      "));
        ok("bpchar", DEFAULT, &[t("   "), i(-1), bo(false)], t("   "));
        ok("bpchar", DEFAULT, &[t("   "), i(-1), bo(true)], t("   "));
        ok("bpchar", DEFAULT, &[t("   "), i(0), bo(false)], t("   "));
        ok("bpchar", DEFAULT, &[t("   "), i(0), bo(true)], t("   "));
        ok("bpchar", DEFAULT, &[t("   "), i(4), bo(false)], t(""));
        ok("bpchar", DEFAULT, &[t("   "), i(4), bo(true)], t(""));
        ok("bpchar", DEFAULT, &[t("   "), i(5), bo(false)], t(" "));
        ok("bpchar", DEFAULT, &[t("   "), i(5), bo(true)], t(" "));
        ok("bpchar", DEFAULT, &[t("   "), i(6), bo(false)], t("  "));
        ok("bpchar", DEFAULT, &[t("   "), i(6), bo(true)], t("  "));
        ok("bpchar", DEFAULT, &[t("   "), i(7), bo(false)], t("   "));
        ok("bpchar", DEFAULT, &[t("   "), i(7), bo(true)], t("   "));
        ok("bpchar", DEFAULT, &[t("   "), i(14), bo(false)], t("          "));
        ok("bpchar", DEFAULT, &[t("   "), i(14), bo(true)], t("          "));
        ok("bpchar", DEFAULT, &[t("héllo"), i(-1), bo(false)], t("héllo"));
        ok("bpchar", DEFAULT, &[t("héllo"), i(-1), bo(true)], t("héllo"));
        ok("bpchar", DEFAULT, &[t("héllo"), i(0), bo(false)], t("héllo"));
        ok("bpchar", DEFAULT, &[t("héllo"), i(0), bo(true)], t("héllo"));
        err("bpchar", DEFAULT, &[t("héllo"), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("héllo"), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("héllo"), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("héllo"), i(5), bo(true)], t("h"));
        err("bpchar", DEFAULT, &[t("héllo"), i(6), bo(false)], "22001", "value too long for type character(2)");
        ok("bpchar", DEFAULT, &[t("héllo"), i(6), bo(true)], t("hé"));
        err("bpchar", DEFAULT, &[t("héllo"), i(7), bo(false)], "22001", "value too long for type character(3)");
        ok("bpchar", DEFAULT, &[t("héllo"), i(7), bo(true)], t("hél"));
        ok("bpchar", DEFAULT, &[t("héllo"), i(14), bo(false)], t("héllo     "));
        ok("bpchar", DEFAULT, &[t("héllo"), i(14), bo(true)], t("héllo     "));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(-1), bo(false)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(-1), bo(true)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), bo(false)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), bo(true)], t("\u{65e5}\u{672c}\u{8a9e} "));
        err("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(5), bo(true)], t("\u{65e5}"));
        err("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(6), bo(false)], "22001", "value too long for type character(2)");
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(6), bo(true)], t("\u{65e5}\u{672c}"));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(7), bo(false)], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(7), bo(true)], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(14), bo(false)], t("\u{65e5}\u{672c}\u{8a9e}       "));
        ok("bpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(14), bo(true)], t("\u{65e5}\u{672c}\u{8a9e}       "));
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(-1), bo(false)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(-1), bo(true)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), bo(false)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), bo(true)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        err("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(5), bo(true)], t("a"));
        err("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(6), bo(false)], "22001", "value too long for type character(2)");
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(6), bo(true)], t("a\u{65e5}"));
        err("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(7), bo(false)], "22001", "value too long for type character(3)");
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(7), bo(true)], t("a\u{65e5}\u{672c}"));
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(14), bo(false)], t("a\u{65e5}\u{672c}\u{8a9e}      "));
        ok("bpchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(14), bo(true)], t("a\u{65e5}\u{672c}\u{8a9e}      "));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(-1), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(-1), bo(true)], t("\u{1f600}\u{1f600}"));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), bo(true)], t("\u{1f600}\u{1f600}"));
        err("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(4), bo(false)], "22001", "value too long for type character(0)");
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(4), bo(true)], t(""));
        err("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(5), bo(false)], "22001", "value too long for type character(1)");
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(5), bo(true)], t("\u{1f600}"));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(6), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(6), bo(true)], t("\u{1f600}\u{1f600}"));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(7), bo(false)], t("\u{1f600}\u{1f600} "));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(7), bo(true)], t("\u{1f600}\u{1f600} "));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(14), bo(false)], t("\u{1f600}\u{1f600}        "));
        ok("bpchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(14), bo(true)], t("\u{1f600}\u{1f600}        "));
        ok("varchar", DEFAULT, &[t(""), i(-1), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(-1), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(0), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(0), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(4), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(4), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(5), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(5), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(6), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(6), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(7), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(7), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(14), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t(""), i(14), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t("a"), i(-1), bo(false)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(-1), bo(true)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(0), bo(false)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(0), bo(true)], t("a"));
        err("varchar", DEFAULT, &[t("a"), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("a"), i(4), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t("a"), i(5), bo(false)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(5), bo(true)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(6), bo(false)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(6), bo(true)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(7), bo(false)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(7), bo(true)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(14), bo(false)], t("a"));
        ok("varchar", DEFAULT, &[t("a"), i(14), bo(true)], t("a"));
        ok("varchar", DEFAULT, &[t("abc"), i(-1), bo(false)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc"), i(-1), bo(true)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc"), i(0), bo(false)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc"), i(0), bo(true)], t("abc"));
        err("varchar", DEFAULT, &[t("abc"), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("abc"), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("abc"), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("abc"), i(5), bo(true)], t("a"));
        err("varchar", DEFAULT, &[t("abc"), i(6), bo(false)], "22001", "value too long for type character varying(2)");
        ok("varchar", DEFAULT, &[t("abc"), i(6), bo(true)], t("ab"));
        ok("varchar", DEFAULT, &[t("abc"), i(7), bo(false)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc"), i(7), bo(true)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc"), i(14), bo(false)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc"), i(14), bo(true)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc "), i(-1), bo(false)], t("abc "));
        ok("varchar", DEFAULT, &[t("abc "), i(-1), bo(true)], t("abc "));
        ok("varchar", DEFAULT, &[t("abc "), i(0), bo(false)], t("abc "));
        ok("varchar", DEFAULT, &[t("abc "), i(0), bo(true)], t("abc "));
        err("varchar", DEFAULT, &[t("abc "), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("abc "), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("abc "), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("abc "), i(5), bo(true)], t("a"));
        err("varchar", DEFAULT, &[t("abc "), i(6), bo(false)], "22001", "value too long for type character varying(2)");
        ok("varchar", DEFAULT, &[t("abc "), i(6), bo(true)], t("ab"));
        ok("varchar", DEFAULT, &[t("abc "), i(7), bo(false)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc "), i(7), bo(true)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc "), i(14), bo(false)], t("abc "));
        ok("varchar", DEFAULT, &[t("abc "), i(14), bo(true)], t("abc "));
        ok("varchar", DEFAULT, &[t("abc   "), i(-1), bo(false)], t("abc   "));
        ok("varchar", DEFAULT, &[t("abc   "), i(-1), bo(true)], t("abc   "));
        ok("varchar", DEFAULT, &[t("abc   "), i(0), bo(false)], t("abc   "));
        ok("varchar", DEFAULT, &[t("abc   "), i(0), bo(true)], t("abc   "));
        err("varchar", DEFAULT, &[t("abc   "), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("abc   "), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("abc   "), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("abc   "), i(5), bo(true)], t("a"));
        err("varchar", DEFAULT, &[t("abc   "), i(6), bo(false)], "22001", "value too long for type character varying(2)");
        ok("varchar", DEFAULT, &[t("abc   "), i(6), bo(true)], t("ab"));
        ok("varchar", DEFAULT, &[t("abc   "), i(7), bo(false)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc   "), i(7), bo(true)], t("abc"));
        ok("varchar", DEFAULT, &[t("abc   "), i(14), bo(false)], t("abc   "));
        ok("varchar", DEFAULT, &[t("abc   "), i(14), bo(true)], t("abc   "));
        ok("varchar", DEFAULT, &[t("ab c"), i(-1), bo(false)], t("ab c"));
        ok("varchar", DEFAULT, &[t("ab c"), i(-1), bo(true)], t("ab c"));
        ok("varchar", DEFAULT, &[t("ab c"), i(0), bo(false)], t("ab c"));
        ok("varchar", DEFAULT, &[t("ab c"), i(0), bo(true)], t("ab c"));
        err("varchar", DEFAULT, &[t("ab c"), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("ab c"), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("ab c"), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("ab c"), i(5), bo(true)], t("a"));
        err("varchar", DEFAULT, &[t("ab c"), i(6), bo(false)], "22001", "value too long for type character varying(2)");
        ok("varchar", DEFAULT, &[t("ab c"), i(6), bo(true)], t("ab"));
        err("varchar", DEFAULT, &[t("ab c"), i(7), bo(false)], "22001", "value too long for type character varying(3)");
        ok("varchar", DEFAULT, &[t("ab c"), i(7), bo(true)], t("ab "));
        ok("varchar", DEFAULT, &[t("ab c"), i(14), bo(false)], t("ab c"));
        ok("varchar", DEFAULT, &[t("ab c"), i(14), bo(true)], t("ab c"));
        ok("varchar", DEFAULT, &[t("   "), i(-1), bo(false)], t("   "));
        ok("varchar", DEFAULT, &[t("   "), i(-1), bo(true)], t("   "));
        ok("varchar", DEFAULT, &[t("   "), i(0), bo(false)], t("   "));
        ok("varchar", DEFAULT, &[t("   "), i(0), bo(true)], t("   "));
        ok("varchar", DEFAULT, &[t("   "), i(4), bo(false)], t(""));
        ok("varchar", DEFAULT, &[t("   "), i(4), bo(true)], t(""));
        ok("varchar", DEFAULT, &[t("   "), i(5), bo(false)], t(" "));
        ok("varchar", DEFAULT, &[t("   "), i(5), bo(true)], t(" "));
        ok("varchar", DEFAULT, &[t("   "), i(6), bo(false)], t("  "));
        ok("varchar", DEFAULT, &[t("   "), i(6), bo(true)], t("  "));
        ok("varchar", DEFAULT, &[t("   "), i(7), bo(false)], t("   "));
        ok("varchar", DEFAULT, &[t("   "), i(7), bo(true)], t("   "));
        ok("varchar", DEFAULT, &[t("   "), i(14), bo(false)], t("   "));
        ok("varchar", DEFAULT, &[t("   "), i(14), bo(true)], t("   "));
        ok("varchar", DEFAULT, &[t("héllo"), i(-1), bo(false)], t("héllo"));
        ok("varchar", DEFAULT, &[t("héllo"), i(-1), bo(true)], t("héllo"));
        ok("varchar", DEFAULT, &[t("héllo"), i(0), bo(false)], t("héllo"));
        ok("varchar", DEFAULT, &[t("héllo"), i(0), bo(true)], t("héllo"));
        err("varchar", DEFAULT, &[t("héllo"), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("héllo"), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("héllo"), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("héllo"), i(5), bo(true)], t("h"));
        err("varchar", DEFAULT, &[t("héllo"), i(6), bo(false)], "22001", "value too long for type character varying(2)");
        ok("varchar", DEFAULT, &[t("héllo"), i(6), bo(true)], t("hé"));
        err("varchar", DEFAULT, &[t("héllo"), i(7), bo(false)], "22001", "value too long for type character varying(3)");
        ok("varchar", DEFAULT, &[t("héllo"), i(7), bo(true)], t("hél"));
        ok("varchar", DEFAULT, &[t("héllo"), i(14), bo(false)], t("héllo"));
        ok("varchar", DEFAULT, &[t("héllo"), i(14), bo(true)], t("héllo"));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(-1), bo(false)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(-1), bo(true)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), bo(false)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(0), bo(true)], t("\u{65e5}\u{672c}\u{8a9e} "));
        err("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(5), bo(true)], t("\u{65e5}"));
        err("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(6), bo(false)], "22001", "value too long for type character varying(2)");
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(6), bo(true)], t("\u{65e5}\u{672c}"));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(7), bo(false)], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(7), bo(true)], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(14), bo(false)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("varchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e} "), i(14), bo(true)], t("\u{65e5}\u{672c}\u{8a9e} "));
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(-1), bo(false)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(-1), bo(true)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), bo(false)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(0), bo(true)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        err("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(5), bo(true)], t("a"));
        err("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(6), bo(false)], "22001", "value too long for type character varying(2)");
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(6), bo(true)], t("a\u{65e5}"));
        err("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(7), bo(false)], "22001", "value too long for type character varying(3)");
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(7), bo(true)], t("a\u{65e5}\u{672c}"));
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(14), bo(false)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("varchar", DEFAULT, &[t("a\u{65e5}\u{672c}\u{8a9e}"), i(14), bo(true)], t("a\u{65e5}\u{672c}\u{8a9e}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(-1), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(-1), bo(true)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(0), bo(true)], t("\u{1f600}\u{1f600}"));
        err("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(4), bo(false)], "22001", "value too long for type character varying(0)");
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(4), bo(true)], t(""));
        err("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(5), bo(false)], "22001", "value too long for type character varying(1)");
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(5), bo(true)], t("\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(6), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(6), bo(true)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(7), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(7), bo(true)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(14), bo(false)], t("\u{1f600}\u{1f600}"));
        ok("varchar", DEFAULT, &[t("\u{1f600}\u{1f600}"), i(14), bo(true)], t("\u{1f600}\u{1f600}"));
        ok("bpcharout", DEFAULT, &[t("")], t(""));
        ok("bpcharout", DEFAULT, &[t("ab  ")], t("ab  "));
        ok("bpcharout", DEFAULT, &[t("héllo")], t("héllo"));
        ok("varcharout", DEFAULT, &[t("")], t(""));
        ok("varcharout", DEFAULT, &[t("ab  ")], t("ab  "));
        ok("varcharout", DEFAULT, &[t("héllo")], t("héllo"));
        ok("bpcharsend", DEFAULT, &[t("ab  ")], bx("61622020"));
        ok("varcharsend", DEFAULT, &[t("héllo")], bx("68c3a96c6c6f"));
        ok("bpchartypmodout", DEFAULT, &[i(-1)], t(""));
        ok("bpchartypmodout", DEFAULT, &[i(0)], t(""));
        ok("bpchartypmodout", DEFAULT, &[i(4)], t(""));
        ok("bpchartypmodout", DEFAULT, &[i(5)], t("(1)"));
        ok("bpchartypmodout", DEFAULT, &[i(14)], t("(10)"));
        ok("bpchartypmodout", DEFAULT, &[i(10485764)], t("(10485760)"));
        ok("bpchartypmodout", DEFAULT, &[i(2147483647)], t("(2147483643)"));
        ok("bpchartypmodout", DEFAULT, &[i(-2147483648)], t(""));
        ok("varchartypmodout", DEFAULT, &[i(-1)], t(""));
        ok("varchartypmodout", DEFAULT, &[i(0)], t(""));
        ok("varchartypmodout", DEFAULT, &[i(4)], t(""));
        ok("varchartypmodout", DEFAULT, &[i(5)], t("(1)"));
        ok("varchartypmodout", DEFAULT, &[i(14)], t("(10)"));
        ok("varchartypmodout", DEFAULT, &[i(10485764)], t("(10485760)"));
        ok("char_bpchar", DEFAULT, &[i(97)], t("a"));
        ok("char_bpchar", DEFAULT, &[i(90)], t("Z"));
        ok("char_bpchar", DEFAULT, &[i(32)], t(" "));
        ok("char_bpchar", DEFAULT, &[i(126)], t("~"));
        ok("char_bpchar", DEFAULT, &[i(48)], t("0"));
        ok("char_bpchar", DEFAULT, &[i(1)], t("\u{1}"));
        ok("char_bpchar", DEFAULT, &[i(127)], t("\u{7f}"));
        ok("bpchar_name", DEFAULT, &[t("")], t(""));
        ok("bpchar_name", DEFAULT, &[t("abc")], t("abc"));
        ok("bpchar_name", DEFAULT, &[t("abc   ")], t("abc"));
        ok("bpchar_name", DEFAULT, &[t("   ")], t(""));
        ok("bpchar_name", DEFAULT, &[t(" a ")], t(" a"));
        ok("bpchar_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("bpchar_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("bpchar_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx     ")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("bpchar_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx          ")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("bpchar_name", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("bpchar_name", DEFAULT, &[t("héllo  ")], t("héllo"));
        ok("name_bpchar", DEFAULT, &[t("")], t(""));
        ok("name_bpchar", DEFAULT, &[t("abc")], t("abc"));
        ok("name_bpchar", DEFAULT, &[t("héllo")], t("héllo"));
        ok("name_bpchar", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("bpcharlen", DEFAULT, &[t("")], i(0));
        ok("bpcharlen", DEFAULT, &[t("abc")], i(3));
        ok("bpcharlen", DEFAULT, &[t("abc   ")], i(3));
        ok("bpcharlen", DEFAULT, &[t("   ")], i(0));
        ok("bpcharlen", DEFAULT, &[t(" a ")], i(2));
        ok("bpcharlen", DEFAULT, &[t("héllo  ")], i(5));
        ok("bpcharlen", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], i(3));
        ok("bpcharoctetlen", DEFAULT, &[t("")], i(0));
        ok("bpcharoctetlen", DEFAULT, &[t("abc")], i(3));
        ok("bpcharoctetlen", DEFAULT, &[t("abc   ")], i(6));
        ok("bpcharoctetlen", DEFAULT, &[t("   ")], i(3));
        ok("bpcharoctetlen", DEFAULT, &[t("héllo  ")], i(8));
        ok("bpcharoctetlen", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], i(9));
    }

    #[test]
    #[rustfmt::skip]
    fn bpchar_comparisons_do_not_see_the_spaces_at_the_end() {
        ok("bpchareq", C, &[t(""), t("")], bo(true));
        ok("bpchareq", C, &[t("a"), t("a")], bo(true));
        ok("bpchareq", C, &[t("a"), t("a   ")], bo(true));
        ok("bpchareq", C, &[t("a  "), t("a")], bo(true));
        ok("bpchareq", C, &[t("a"), t("b")], bo(false));
        ok("bpchareq", C, &[t("b"), t("a  ")], bo(false));
        ok("bpchareq", C, &[t("a"), t("B")], bo(false));
        ok("bpchareq", C, &[t("abc"), t("abd")], bo(false));
        ok("bpchareq", C, &[t("abc"), t("ab ")], bo(false));
        ok("bpchareq", C, &[t("ab"), t("abc")], bo(false));
        ok("bpchareq", C, &[t(""), t("  ")], bo(true));
        ok("bpchareq", C, &[t("   "), t("a")], bo(false));
        ok("bpchareq", C, &[t("a"), t("")], bo(false));
        ok("bpchareq", C, &[t("a"), t("d")], bo(false));
        ok("bpchareq", C, &[t("é "), t("e")], bo(false));
        ok("bpchareq", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(true));
        ok("bpchareq", C, &[t("a b"), t("a b ")], bo(true));
        ok("bpchareq", C, &[t("a b"), t("ab")], bo(false));
        ok("bpchareq", C, &[t(" a"), t("a")], bo(false));
        ok("bpchareq", C, &[t("a\t"), t("a")], bo(false));
        ok("bpchareq", C, &[t("a"), t("a\n")], bo(false));
        ok("bpcharne", C, &[t(""), t("")], bo(false));
        ok("bpcharne", C, &[t("a"), t("a")], bo(false));
        ok("bpcharne", C, &[t("a"), t("a   ")], bo(false));
        ok("bpcharne", C, &[t("a  "), t("a")], bo(false));
        ok("bpcharne", C, &[t("a"), t("b")], bo(true));
        ok("bpcharne", C, &[t("b"), t("a  ")], bo(true));
        ok("bpcharne", C, &[t("a"), t("B")], bo(true));
        ok("bpcharne", C, &[t("abc"), t("abd")], bo(true));
        ok("bpcharne", C, &[t("abc"), t("ab ")], bo(true));
        ok("bpcharne", C, &[t("ab"), t("abc")], bo(true));
        ok("bpcharne", C, &[t(""), t("  ")], bo(false));
        ok("bpcharne", C, &[t("   "), t("a")], bo(true));
        ok("bpcharne", C, &[t("a"), t("")], bo(true));
        ok("bpcharne", C, &[t("a"), t("d")], bo(true));
        ok("bpcharne", C, &[t("é "), t("e")], bo(true));
        ok("bpcharne", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(false));
        ok("bpcharne", C, &[t("a b"), t("a b ")], bo(false));
        ok("bpcharne", C, &[t("a b"), t("ab")], bo(true));
        ok("bpcharne", C, &[t(" a"), t("a")], bo(true));
        ok("bpcharne", C, &[t("a\t"), t("a")], bo(true));
        ok("bpcharne", C, &[t("a"), t("a\n")], bo(true));
        ok("bpcharlt", C, &[t(""), t("")], bo(false));
        ok("bpcharlt", C, &[t("a"), t("a")], bo(false));
        ok("bpcharlt", C, &[t("a"), t("a   ")], bo(false));
        ok("bpcharlt", C, &[t("a  "), t("a")], bo(false));
        ok("bpcharlt", C, &[t("a"), t("b")], bo(true));
        ok("bpcharlt", C, &[t("b"), t("a  ")], bo(false));
        ok("bpcharlt", C, &[t("a"), t("B")], bo(false));
        ok("bpcharlt", C, &[t("abc"), t("abd")], bo(true));
        ok("bpcharlt", C, &[t("abc"), t("ab ")], bo(false));
        ok("bpcharlt", C, &[t("ab"), t("abc")], bo(true));
        ok("bpcharlt", C, &[t(""), t("  ")], bo(false));
        ok("bpcharlt", C, &[t("   "), t("a")], bo(true));
        ok("bpcharlt", C, &[t("a"), t("")], bo(false));
        ok("bpcharlt", C, &[t("a"), t("d")], bo(true));
        ok("bpcharlt", C, &[t("é "), t("e")], bo(false));
        ok("bpcharlt", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(false));
        ok("bpcharlt", C, &[t("a b"), t("a b ")], bo(false));
        ok("bpcharlt", C, &[t("a b"), t("ab")], bo(true));
        ok("bpcharlt", C, &[t(" a"), t("a")], bo(true));
        ok("bpcharlt", C, &[t("a\t"), t("a")], bo(false));
        ok("bpcharlt", C, &[t("a"), t("a\n")], bo(true));
        ok("bpcharle", C, &[t(""), t("")], bo(true));
        ok("bpcharle", C, &[t("a"), t("a")], bo(true));
        ok("bpcharle", C, &[t("a"), t("a   ")], bo(true));
        ok("bpcharle", C, &[t("a  "), t("a")], bo(true));
        ok("bpcharle", C, &[t("a"), t("b")], bo(true));
        ok("bpcharle", C, &[t("b"), t("a  ")], bo(false));
        ok("bpcharle", C, &[t("a"), t("B")], bo(false));
        ok("bpcharle", C, &[t("abc"), t("abd")], bo(true));
        ok("bpcharle", C, &[t("abc"), t("ab ")], bo(false));
        ok("bpcharle", C, &[t("ab"), t("abc")], bo(true));
        ok("bpcharle", C, &[t(""), t("  ")], bo(true));
        ok("bpcharle", C, &[t("   "), t("a")], bo(true));
        ok("bpcharle", C, &[t("a"), t("")], bo(false));
        ok("bpcharle", C, &[t("a"), t("d")], bo(true));
        ok("bpcharle", C, &[t("é "), t("e")], bo(false));
        ok("bpcharle", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(true));
        ok("bpcharle", C, &[t("a b"), t("a b ")], bo(true));
        ok("bpcharle", C, &[t("a b"), t("ab")], bo(true));
        ok("bpcharle", C, &[t(" a"), t("a")], bo(true));
        ok("bpcharle", C, &[t("a\t"), t("a")], bo(false));
        ok("bpcharle", C, &[t("a"), t("a\n")], bo(true));
        ok("bpchargt", C, &[t(""), t("")], bo(false));
        ok("bpchargt", C, &[t("a"), t("a")], bo(false));
        ok("bpchargt", C, &[t("a"), t("a   ")], bo(false));
        ok("bpchargt", C, &[t("a  "), t("a")], bo(false));
        ok("bpchargt", C, &[t("a"), t("b")], bo(false));
        ok("bpchargt", C, &[t("b"), t("a  ")], bo(true));
        ok("bpchargt", C, &[t("a"), t("B")], bo(true));
        ok("bpchargt", C, &[t("abc"), t("abd")], bo(false));
        ok("bpchargt", C, &[t("abc"), t("ab ")], bo(true));
        ok("bpchargt", C, &[t("ab"), t("abc")], bo(false));
        ok("bpchargt", C, &[t(""), t("  ")], bo(false));
        ok("bpchargt", C, &[t("   "), t("a")], bo(false));
        ok("bpchargt", C, &[t("a"), t("")], bo(true));
        ok("bpchargt", C, &[t("a"), t("d")], bo(false));
        ok("bpchargt", C, &[t("é "), t("e")], bo(true));
        ok("bpchargt", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(false));
        ok("bpchargt", C, &[t("a b"), t("a b ")], bo(false));
        ok("bpchargt", C, &[t("a b"), t("ab")], bo(false));
        ok("bpchargt", C, &[t(" a"), t("a")], bo(false));
        ok("bpchargt", C, &[t("a\t"), t("a")], bo(true));
        ok("bpchargt", C, &[t("a"), t("a\n")], bo(false));
        ok("bpcharge", C, &[t(""), t("")], bo(true));
        ok("bpcharge", C, &[t("a"), t("a")], bo(true));
        ok("bpcharge", C, &[t("a"), t("a   ")], bo(true));
        ok("bpcharge", C, &[t("a  "), t("a")], bo(true));
        ok("bpcharge", C, &[t("a"), t("b")], bo(false));
        ok("bpcharge", C, &[t("b"), t("a  ")], bo(true));
        ok("bpcharge", C, &[t("a"), t("B")], bo(true));
        ok("bpcharge", C, &[t("abc"), t("abd")], bo(false));
        ok("bpcharge", C, &[t("abc"), t("ab ")], bo(true));
        ok("bpcharge", C, &[t("ab"), t("abc")], bo(false));
        ok("bpcharge", C, &[t(""), t("  ")], bo(true));
        ok("bpcharge", C, &[t("   "), t("a")], bo(false));
        ok("bpcharge", C, &[t("a"), t("")], bo(true));
        ok("bpcharge", C, &[t("a"), t("d")], bo(false));
        ok("bpcharge", C, &[t("é "), t("e")], bo(true));
        ok("bpcharge", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(true));
        ok("bpcharge", C, &[t("a b"), t("a b ")], bo(true));
        ok("bpcharge", C, &[t("a b"), t("ab")], bo(false));
        ok("bpcharge", C, &[t(" a"), t("a")], bo(false));
        ok("bpcharge", C, &[t("a\t"), t("a")], bo(true));
        ok("bpcharge", C, &[t("a"), t("a\n")], bo(false));
        sign("bpcharcmp", C, &[t(""), t("")], 0);
        sign("bpcharcmp", C, &[t("a"), t("a")], 0);
        sign("bpcharcmp", C, &[t("a"), t("a   ")], 0);
        sign("bpcharcmp", C, &[t("a  "), t("a")], 0);
        sign("bpcharcmp", C, &[t("a"), t("b")], -1);
        sign("bpcharcmp", C, &[t("b"), t("a  ")], 1);
        sign("bpcharcmp", C, &[t("a"), t("B")], 31);
        sign("bpcharcmp", C, &[t("abc"), t("abd")], -1);
        sign("bpcharcmp", C, &[t("abc"), t("ab ")], 1);
        sign("bpcharcmp", C, &[t("ab"), t("abc")], -1);
        sign("bpcharcmp", C, &[t(""), t("  ")], 0);
        sign("bpcharcmp", C, &[t("   "), t("a")], -1);
        sign("bpcharcmp", C, &[t("a"), t("")], 1);
        sign("bpcharcmp", C, &[t("a"), t("d")], -3);
        sign("bpcharcmp", C, &[t("é "), t("e")], 94);
        sign("bpcharcmp", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], 0);
        sign("bpcharcmp", C, &[t("a b"), t("a b ")], 0);
        sign("bpcharcmp", C, &[t("a b"), t("ab")], -1);
        sign("bpcharcmp", C, &[t(" a"), t("a")], -65);
        sign("bpcharcmp", C, &[t("a\t"), t("a")], 1);
        sign("bpcharcmp", C, &[t("a"), t("a\n")], -1);
        ok("bpchar_larger", C, &[t(""), t("")], t(""));
        ok("bpchar_larger", C, &[t("a"), t("a")], t("a"));
        ok("bpchar_larger", C, &[t("a"), t("a   ")], t("a"));
        ok("bpchar_larger", C, &[t("a  "), t("a")], t("a  "));
        ok("bpchar_larger", C, &[t("a"), t("b")], t("b"));
        ok("bpchar_larger", C, &[t("b"), t("a  ")], t("b"));
        ok("bpchar_larger", C, &[t("a"), t("B")], t("a"));
        ok("bpchar_larger", C, &[t("abc"), t("abd")], t("abd"));
        ok("bpchar_larger", C, &[t("abc"), t("ab ")], t("abc"));
        ok("bpchar_larger", C, &[t("ab"), t("abc")], t("abc"));
        ok("bpchar_larger", C, &[t(""), t("  ")], t(""));
        ok("bpchar_larger", C, &[t("   "), t("a")], t("a"));
        ok("bpchar_larger", C, &[t("a"), t("")], t("a"));
        ok("bpchar_larger", C, &[t("a"), t("d")], t("d"));
        ok("bpchar_larger", C, &[t("é "), t("e")], t("é "));
        ok("bpchar_larger", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}  "));
        ok("bpchar_larger", C, &[t("a b"), t("a b ")], t("a b"));
        ok("bpchar_larger", C, &[t("a b"), t("ab")], t("ab"));
        ok("bpchar_larger", C, &[t(" a"), t("a")], t("a"));
        ok("bpchar_larger", C, &[t("a\t"), t("a")], t("a\t"));
        ok("bpchar_larger", C, &[t("a"), t("a\n")], t("a\n"));
        ok("bpchar_smaller", C, &[t(""), t("")], t(""));
        ok("bpchar_smaller", C, &[t("a"), t("a")], t("a"));
        ok("bpchar_smaller", C, &[t("a"), t("a   ")], t("a"));
        ok("bpchar_smaller", C, &[t("a  "), t("a")], t("a  "));
        ok("bpchar_smaller", C, &[t("a"), t("b")], t("a"));
        ok("bpchar_smaller", C, &[t("b"), t("a  ")], t("a  "));
        ok("bpchar_smaller", C, &[t("a"), t("B")], t("B"));
        ok("bpchar_smaller", C, &[t("abc"), t("abd")], t("abc"));
        ok("bpchar_smaller", C, &[t("abc"), t("ab ")], t("ab "));
        ok("bpchar_smaller", C, &[t("ab"), t("abc")], t("ab"));
        ok("bpchar_smaller", C, &[t(""), t("  ")], t(""));
        ok("bpchar_smaller", C, &[t("   "), t("a")], t("   "));
        ok("bpchar_smaller", C, &[t("a"), t("")], t(""));
        ok("bpchar_smaller", C, &[t("a"), t("d")], t("a"));
        ok("bpchar_smaller", C, &[t("é "), t("e")], t("e"));
        ok("bpchar_smaller", C, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}  "));
        ok("bpchar_smaller", C, &[t("a b"), t("a b ")], t("a b"));
        ok("bpchar_smaller", C, &[t("a b"), t("ab")], t("a b"));
        ok("bpchar_smaller", C, &[t(" a"), t("a")], t(" a"));
        ok("bpchar_smaller", C, &[t("a\t"), t("a")], t("a"));
        ok("bpchar_smaller", C, &[t("a"), t("a\n")], t("a"));
        ok("bpchareq", PG_C_UTF8, &[t("a"), t("a   ")], bo(true));
        ok("bpchareq", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("bpchareq", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("bpchareq", PG_C_UTF8, &[t("é "), t("e")], bo(false));
        ok("bpcharne", PG_C_UTF8, &[t("a"), t("a   ")], bo(false));
        ok("bpcharne", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("bpcharne", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("bpcharne", PG_C_UTF8, &[t("é "), t("e")], bo(true));
        ok("bpcharlt", PG_C_UTF8, &[t("a"), t("a   ")], bo(false));
        ok("bpcharlt", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("bpcharlt", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("bpcharlt", PG_C_UTF8, &[t("é "), t("e")], bo(false));
        ok("bpcharle", PG_C_UTF8, &[t("a"), t("a   ")], bo(true));
        ok("bpcharle", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("bpcharle", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("bpcharle", PG_C_UTF8, &[t("é "), t("e")], bo(false));
        ok("bpchargt", PG_C_UTF8, &[t("a"), t("a   ")], bo(false));
        ok("bpchargt", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("bpchargt", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("bpchargt", PG_C_UTF8, &[t("é "), t("e")], bo(true));
        ok("bpcharge", PG_C_UTF8, &[t("a"), t("a   ")], bo(true));
        ok("bpcharge", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("bpcharge", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("bpcharge", PG_C_UTF8, &[t("é "), t("e")], bo(true));
        sign("bpcharcmp", PG_C_UTF8, &[t("a"), t("a   ")], 0);
        sign("bpcharcmp", PG_C_UTF8, &[t("a"), t("b")], -1);
        sign("bpcharcmp", PG_C_UTF8, &[t("a"), t("B")], 31);
        sign("bpcharcmp", PG_C_UTF8, &[t("é "), t("e")], 94);
        ok("bpchar_larger", PG_C_UTF8, &[t("a"), t("a   ")], t("a"));
        ok("bpchar_larger", PG_C_UTF8, &[t("a"), t("b")], t("b"));
        ok("bpchar_larger", PG_C_UTF8, &[t("a"), t("B")], t("a"));
        ok("bpchar_larger", PG_C_UTF8, &[t("é "), t("e")], t("é "));
        ok("bpchar_smaller", PG_C_UTF8, &[t("a"), t("a   ")], t("a"));
        ok("bpchar_smaller", PG_C_UTF8, &[t("a"), t("b")], t("a"));
        ok("bpchar_smaller", PG_C_UTF8, &[t("a"), t("B")], t("B"));
        ok("bpchar_smaller", PG_C_UTF8, &[t("é "), t("e")], t("e"));
        ok("bpchareq", PG_UNICODE_FAST, &[t("a"), t("a   ")], bo(true));
        ok("bpchareq", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("bpchareq", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("bpchareq", PG_UNICODE_FAST, &[t("é "), t("e")], bo(false));
        ok("bpcharne", PG_UNICODE_FAST, &[t("a"), t("a   ")], bo(false));
        ok("bpcharne", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("bpcharne", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("bpcharne", PG_UNICODE_FAST, &[t("é "), t("e")], bo(true));
        ok("bpcharlt", PG_UNICODE_FAST, &[t("a"), t("a   ")], bo(false));
        ok("bpcharlt", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("bpcharlt", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("bpcharlt", PG_UNICODE_FAST, &[t("é "), t("e")], bo(false));
        ok("bpcharle", PG_UNICODE_FAST, &[t("a"), t("a   ")], bo(true));
        ok("bpcharle", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("bpcharle", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("bpcharle", PG_UNICODE_FAST, &[t("é "), t("e")], bo(false));
        ok("bpchargt", PG_UNICODE_FAST, &[t("a"), t("a   ")], bo(false));
        ok("bpchargt", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("bpchargt", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("bpchargt", PG_UNICODE_FAST, &[t("é "), t("e")], bo(true));
        ok("bpcharge", PG_UNICODE_FAST, &[t("a"), t("a   ")], bo(true));
        ok("bpcharge", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("bpcharge", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("bpcharge", PG_UNICODE_FAST, &[t("é "), t("e")], bo(true));
        sign("bpcharcmp", PG_UNICODE_FAST, &[t("a"), t("a   ")], 0);
        sign("bpcharcmp", PG_UNICODE_FAST, &[t("a"), t("b")], -1);
        sign("bpcharcmp", PG_UNICODE_FAST, &[t("a"), t("B")], 31);
        sign("bpcharcmp", PG_UNICODE_FAST, &[t("é "), t("e")], 94);
        ok("bpchar_larger", PG_UNICODE_FAST, &[t("a"), t("a   ")], t("a"));
        ok("bpchar_larger", PG_UNICODE_FAST, &[t("a"), t("b")], t("b"));
        ok("bpchar_larger", PG_UNICODE_FAST, &[t("a"), t("B")], t("a"));
        ok("bpchar_larger", PG_UNICODE_FAST, &[t("é "), t("e")], t("é "));
        ok("bpchar_smaller", PG_UNICODE_FAST, &[t("a"), t("a   ")], t("a"));
        ok("bpchar_smaller", PG_UNICODE_FAST, &[t("a"), t("b")], t("a"));
        ok("bpchar_smaller", PG_UNICODE_FAST, &[t("a"), t("B")], t("B"));
        ok("bpchar_smaller", PG_UNICODE_FAST, &[t("é "), t("e")], t("e"));
        ok("bpchareq", DEFAULT, &[t(""), t("")], bo(true));
        ok("bpchareq", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("bpchareq", DEFAULT, &[t("a"), t("a   ")], bo(true));
        ok("bpchareq", DEFAULT, &[t("a  "), t("a")], bo(true));
        ok("bpchareq", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("bpchareq", DEFAULT, &[t("b"), t("a  ")], bo(false));
        ok("bpchareq", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("bpchareq", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("bpchareq", DEFAULT, &[t("abc"), t("ab ")], bo(false));
        ok("bpchareq", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("bpchareq", DEFAULT, &[t(""), t("  ")], bo(true));
        ok("bpchareq", DEFAULT, &[t("   "), t("a")], bo(false));
        ok("bpchareq", DEFAULT, &[t("a"), t("")], bo(false));
        ok("bpchareq", DEFAULT, &[t("a"), t("d")], bo(false));
        ok("bpchareq", DEFAULT, &[t("é "), t("e")], bo(false));
        ok("bpchareq", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(true));
        ok("bpchareq", DEFAULT, &[t("a b"), t("a b ")], bo(true));
        ok("bpchareq", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("bpchareq", DEFAULT, &[t(" a"), t("a")], bo(false));
        ok("bpchareq", DEFAULT, &[t("a\t"), t("a")], bo(false));
        ok("bpchareq", DEFAULT, &[t("a"), t("a\n")], bo(false));
        ok("bpcharne", DEFAULT, &[t(""), t("")], bo(false));
        ok("bpcharne", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("bpcharne", DEFAULT, &[t("a"), t("a   ")], bo(false));
        ok("bpcharne", DEFAULT, &[t("a  "), t("a")], bo(false));
        ok("bpcharne", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("bpcharne", DEFAULT, &[t("b"), t("a  ")], bo(true));
        ok("bpcharne", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("bpcharne", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("bpcharne", DEFAULT, &[t("abc"), t("ab ")], bo(true));
        ok("bpcharne", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("bpcharne", DEFAULT, &[t(""), t("  ")], bo(false));
        ok("bpcharne", DEFAULT, &[t("   "), t("a")], bo(true));
        ok("bpcharne", DEFAULT, &[t("a"), t("")], bo(true));
        ok("bpcharne", DEFAULT, &[t("a"), t("d")], bo(true));
        ok("bpcharne", DEFAULT, &[t("é "), t("e")], bo(true));
        ok("bpcharne", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(false));
        ok("bpcharne", DEFAULT, &[t("a b"), t("a b ")], bo(false));
        ok("bpcharne", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("bpcharne", DEFAULT, &[t(" a"), t("a")], bo(true));
        ok("bpcharne", DEFAULT, &[t("a\t"), t("a")], bo(true));
        ok("bpcharne", DEFAULT, &[t("a"), t("a\n")], bo(true));
        ok("bpchareq", EN_US, &[t(""), t("")], bo(true));
        ok("bpchareq", EN_US, &[t("a"), t("a")], bo(true));
        ok("bpchareq", EN_US, &[t("a"), t("a   ")], bo(true));
        ok("bpchareq", EN_US, &[t("a  "), t("a")], bo(true));
        ok("bpchareq", EN_US, &[t("a"), t("b")], bo(false));
        ok("bpchareq", EN_US, &[t("b"), t("a  ")], bo(false));
        ok("bpchareq", EN_US, &[t("a"), t("B")], bo(false));
        ok("bpchareq", EN_US, &[t("abc"), t("abd")], bo(false));
        ok("bpchareq", EN_US, &[t("abc"), t("ab ")], bo(false));
        ok("bpchareq", EN_US, &[t("ab"), t("abc")], bo(false));
        ok("bpchareq", EN_US, &[t(""), t("  ")], bo(true));
        ok("bpchareq", EN_US, &[t("   "), t("a")], bo(false));
        ok("bpchareq", EN_US, &[t("a"), t("")], bo(false));
        ok("bpchareq", EN_US, &[t("a"), t("d")], bo(false));
        ok("bpchareq", EN_US, &[t("é "), t("e")], bo(false));
        ok("bpchareq", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(true));
        ok("bpchareq", EN_US, &[t("a b"), t("a b ")], bo(true));
        ok("bpchareq", EN_US, &[t("a b"), t("ab")], bo(false));
        ok("bpchareq", EN_US, &[t(" a"), t("a")], bo(false));
        ok("bpchareq", EN_US, &[t("a\t"), t("a")], bo(false));
        ok("bpchareq", EN_US, &[t("a"), t("a\n")], bo(false));
        ok("bpcharne", EN_US, &[t(""), t("")], bo(false));
        ok("bpcharne", EN_US, &[t("a"), t("a")], bo(false));
        ok("bpcharne", EN_US, &[t("a"), t("a   ")], bo(false));
        ok("bpcharne", EN_US, &[t("a  "), t("a")], bo(false));
        ok("bpcharne", EN_US, &[t("a"), t("b")], bo(true));
        ok("bpcharne", EN_US, &[t("b"), t("a  ")], bo(true));
        ok("bpcharne", EN_US, &[t("a"), t("B")], bo(true));
        ok("bpcharne", EN_US, &[t("abc"), t("abd")], bo(true));
        ok("bpcharne", EN_US, &[t("abc"), t("ab ")], bo(true));
        ok("bpcharne", EN_US, &[t("ab"), t("abc")], bo(true));
        ok("bpcharne", EN_US, &[t(""), t("  ")], bo(false));
        ok("bpcharne", EN_US, &[t("   "), t("a")], bo(true));
        ok("bpcharne", EN_US, &[t("a"), t("")], bo(true));
        ok("bpcharne", EN_US, &[t("a"), t("d")], bo(true));
        ok("bpcharne", EN_US, &[t("é "), t("e")], bo(true));
        ok("bpcharne", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(false));
        ok("bpcharne", EN_US, &[t("a b"), t("a b ")], bo(false));
        ok("bpcharne", EN_US, &[t("a b"), t("ab")], bo(true));
        ok("bpcharne", EN_US, &[t(" a"), t("a")], bo(true));
        ok("bpcharne", EN_US, &[t("a\t"), t("a")], bo(true));
        ok("bpcharne", EN_US, &[t("a"), t("a\n")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t(""), t("")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a"), t("a   ")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a  "), t("a")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t("b"), t("a  ")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t("abc"), t("ab ")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t(""), t("  ")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("   "), t("a")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a"), t("")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a"), t("d")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t("é "), t("e")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a b"), t("a b ")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t(" a"), t("a")], bo(true));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a\t"), t("a")], bo(false));
        ok("bpchar_pattern_lt", DEFAULT, &[t("a"), t("a\n")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t(""), t("")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a"), t("a   ")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a  "), t("a")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("b"), t("a  ")], bo(false));
        ok("bpchar_pattern_le", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("bpchar_pattern_le", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("abc"), t("ab ")], bo(false));
        ok("bpchar_pattern_le", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t(""), t("  ")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("   "), t("a")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a"), t("")], bo(false));
        ok("bpchar_pattern_le", DEFAULT, &[t("a"), t("d")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("é "), t("e")], bo(false));
        ok("bpchar_pattern_le", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a b"), t("a b ")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a b"), t("ab")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t(" a"), t("a")], bo(true));
        ok("bpchar_pattern_le", DEFAULT, &[t("a\t"), t("a")], bo(false));
        ok("bpchar_pattern_le", DEFAULT, &[t("a"), t("a\n")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t(""), t("")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a"), t("a   ")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a  "), t("a")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("bpchar_pattern_ge", DEFAULT, &[t("b"), t("a  ")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("bpchar_pattern_ge", DEFAULT, &[t("abc"), t("ab ")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("bpchar_pattern_ge", DEFAULT, &[t(""), t("  ")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("   "), t("a")], bo(false));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a"), t("")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a"), t("d")], bo(false));
        ok("bpchar_pattern_ge", DEFAULT, &[t("é "), t("e")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a b"), t("a b ")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("bpchar_pattern_ge", DEFAULT, &[t(" a"), t("a")], bo(false));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a\t"), t("a")], bo(true));
        ok("bpchar_pattern_ge", DEFAULT, &[t("a"), t("a\n")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t(""), t("")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a"), t("a   ")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a  "), t("a")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("b"), t("a  ")], bo(true));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("bpchar_pattern_gt", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("abc"), t("ab ")], bo(true));
        ok("bpchar_pattern_gt", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t(""), t("  ")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("   "), t("a")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a"), t("")], bo(true));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a"), t("d")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("é "), t("e")], bo(true));
        ok("bpchar_pattern_gt", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a b"), t("a b ")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a b"), t("ab")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t(" a"), t("a")], bo(false));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a\t"), t("a")], bo(true));
        ok("bpchar_pattern_gt", DEFAULT, &[t("a"), t("a\n")], bo(false));
        sign("btbpchar_pattern_cmp", DEFAULT, &[t(""), t("")], 0);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a"), t("a")], 0);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a"), t("a   ")], 0);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a  "), t("a")], 0);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a"), t("b")], -1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("b"), t("a  ")], 1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a"), t("B")], 31);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("abc"), t("abd")], -1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("abc"), t("ab ")], 1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("ab"), t("abc")], -1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t(""), t("  ")], 0);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("   "), t("a")], -1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a"), t("")], 1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a"), t("d")], -3);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("é "), t("e")], 94);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}  "), t("\u{65e5}\u{672c}\u{8a9e}")], 0);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a b"), t("a b ")], 0);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a b"), t("ab")], -1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t(" a"), t("a")], -65);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a\t"), t("a")], 1);
        sign("btbpchar_pattern_cmp", DEFAULT, &[t("a"), t("a\n")], -1);
        ok("bpchar_pattern_lt", C, &[t("a"), t("a   ")], bo(false));
        ok("bpchar_pattern_lt", C, &[t("a  "), t("a")], bo(false));
        ok("bpchar_pattern_lt", C, &[t("a"), t("b")], bo(true));
        ok("bpchar_pattern_lt", C, &[t("b"), t("a  ")], bo(false));
        ok("bpchar_pattern_le", C, &[t("a"), t("a   ")], bo(true));
        ok("bpchar_pattern_le", C, &[t("a  "), t("a")], bo(true));
        ok("bpchar_pattern_le", C, &[t("a"), t("b")], bo(true));
        ok("bpchar_pattern_le", C, &[t("b"), t("a  ")], bo(false));
        ok("bpchar_pattern_ge", C, &[t("a"), t("a   ")], bo(true));
        ok("bpchar_pattern_ge", C, &[t("a  "), t("a")], bo(true));
        ok("bpchar_pattern_ge", C, &[t("a"), t("b")], bo(false));
        ok("bpchar_pattern_ge", C, &[t("b"), t("a  ")], bo(true));
        ok("bpchar_pattern_gt", C, &[t("a"), t("a   ")], bo(false));
        ok("bpchar_pattern_gt", C, &[t("a  "), t("a")], bo(false));
        ok("bpchar_pattern_gt", C, &[t("a"), t("b")], bo(false));
        ok("bpchar_pattern_gt", C, &[t("b"), t("a  ")], bo(true));
        sign("btbpchar_pattern_cmp", C, &[t("a"), t("a   ")], 0);
        sign("btbpchar_pattern_cmp", C, &[t("a  "), t("a")], 0);
        sign("btbpchar_pattern_cmp", C, &[t("a"), t("b")], -1);
        sign("btbpchar_pattern_cmp", C, &[t("b"), t("a  ")], 1);
    }

    #[test]
    #[rustfmt::skip]
    fn bpchar_hashes() {
        ok("hashbpchar", DEFAULT, &[t("")], i(-1477818771));
        ok("hashbpchar", DEFAULT, &[t(" ")], i(-1477818771));
        ok("hashbpchar", DEFAULT, &[t("a")], i(1075015857));
        ok("hashbpchar", DEFAULT, &[t("a  ")], i(1075015857));
        ok("hashbpchar", DEFAULT, &[t("ab")], i(1718550461));
        ok("hashbpchar", DEFAULT, &[t("abc")], i(-785388649));
        ok("hashbpchar", DEFAULT, &[t("abcd")], i(-393934804));
        ok("hashbpchar", DEFAULT, &[t("abcde")], i(-445659580));
        ok("hashbpchar", DEFAULT, &[t("abcdefg")], i(501636814));
        ok("hashbpchar", DEFAULT, &[t("abcdefgh")], i(-1960928205));
        ok("hashbpchar", DEFAULT, &[t("abcdefghi")], i(-92131489));
        ok("hashbpchar", DEFAULT, &[t("abcdefghij")], i(1948051852));
        ok("hashbpchar", DEFAULT, &[t("abcdefghijk")], i(-1483803693));
        ok("hashbpchar", DEFAULT, &[t("abcdefghijkl")], i(-1586087212));
        ok("hashbpchar", DEFAULT, &[t("abcdefghijklm")], i(405849808));
        ok("hashbpchar", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxx")], i(597544042));
        ok("hashbpchar", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxx")], i(1380215333));
        ok("hashbpchar", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxx")], i(733930510));
        ok("hashbpchar", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], i(1174826790));
        ok("hashbpchar", DEFAULT, &[t("héllo")], i(-1340490493));
        ok("hashbpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}")], i(554517316));
        ok("hashbpchar", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}   ")], i(554517316));
        ok("hashbpchar", DEFAULT, &[t("The quick brown fox jumps over the lazy dog")], i(-827430201));
        ok("hashbpchar", C, &[t("")], i(-1477818771));
        ok("hashbpchar", C, &[t(" ")], i(-1477818771));
        ok("hashbpchar", C, &[t("a")], i(1075015857));
        ok("hashbpchar", C, &[t("a  ")], i(1075015857));
        ok("hashbpchar", C, &[t("ab")], i(1718550461));
        ok("hashbpchar", C, &[t("abc")], i(-785388649));
        ok("hashbpchar", EN_US, &[t("")], i(-1477818771));
        ok("hashbpchar", EN_US, &[t(" ")], i(-1477818771));
        ok("hashbpchar", EN_US, &[t("a")], i(1075015857));
        ok("hashbpchar", EN_US, &[t("a  ")], i(1075015857));
        ok("hashbpchar", EN_US, &[t("ab")], i(1718550461));
        ok("hashbpchar", EN_US, &[t("abc")], i(-785388649));
        ok("hashbpchar", PG_UNICODE_FAST, &[t("")], i(-1477818771));
        ok("hashbpchar", PG_UNICODE_FAST, &[t(" ")], i(-1477818771));
        ok("hashbpchar", PG_UNICODE_FAST, &[t("a")], i(1075015857));
        ok("hashbpchar", PG_UNICODE_FAST, &[t("a  ")], i(1075015857));
        ok("hashbpchar", PG_UNICODE_FAST, &[t("ab")], i(1718550461));
        ok("hashbpchar", PG_UNICODE_FAST, &[t("abc")], i(-785388649));
        ok("hashbpcharextended", DEFAULT, &[t(""), i(0)], i(-6939563903564495251));
        ok("hashbpcharextended", DEFAULT, &[t(""), i(1)], i(-150071773020461347));
        ok("hashbpcharextended", DEFAULT, &[t(""), i(-1)], i(-5142811166230430645));
        ok("hashbpcharextended", DEFAULT, &[t(""), i(9223372036854775807)], i(-4298248173090169092));
        ok("hashbpcharextended", DEFAULT, &[t(""), i(-9223372036854775808)], i(-8806176666887012470));
        ok("hashbpcharextended", DEFAULT, &[t(""), i(12345678901234)], i(-6417556105466756261));
        ok("hashbpcharextended", DEFAULT, &[t(" "), i(0)], i(-6939563903564495251));
        ok("hashbpcharextended", DEFAULT, &[t(" "), i(1)], i(-150071773020461347));
        ok("hashbpcharextended", DEFAULT, &[t(" "), i(-1)], i(-5142811166230430645));
        ok("hashbpcharextended", DEFAULT, &[t(" "), i(9223372036854775807)], i(-4298248173090169092));
        ok("hashbpcharextended", DEFAULT, &[t(" "), i(-9223372036854775808)], i(-8806176666887012470));
        ok("hashbpcharextended", DEFAULT, &[t(" "), i(12345678901234)], i(-6417556105466756261));
        ok("hashbpcharextended", DEFAULT, &[t("a"), i(0)], i(3591986179850072241));
        ok("hashbpcharextended", DEFAULT, &[t("a"), i(1)], i(3325245193489759299));
        ok("hashbpcharextended", DEFAULT, &[t("a"), i(-1)], i(8688456822845412000));
        ok("hashbpcharextended", DEFAULT, &[t("a"), i(9223372036854775807)], i(-4948564415594343765));
        ok("hashbpcharextended", DEFAULT, &[t("a"), i(-9223372036854775808)], i(6837730478958681016));
        ok("hashbpcharextended", DEFAULT, &[t("a"), i(12345678901234)], i(1563880875342103994));
        ok("hashbpcharextended", DEFAULT, &[t("a  "), i(0)], i(3591986179850072241));
        ok("hashbpcharextended", DEFAULT, &[t("a  "), i(1)], i(3325245193489759299));
        ok("hashbpcharextended", DEFAULT, &[t("a  "), i(-1)], i(8688456822845412000));
        ok("hashbpcharextended", DEFAULT, &[t("a  "), i(9223372036854775807)], i(-4948564415594343765));
        ok("hashbpcharextended", DEFAULT, &[t("a  "), i(-9223372036854775808)], i(6837730478958681016));
        ok("hashbpcharextended", DEFAULT, &[t("a  "), i(12345678901234)], i(1563880875342103994));
        ok("hashbpcharextended", DEFAULT, &[t("ab"), i(0)], i(2833316173711343549));
        ok("hashbpcharextended", DEFAULT, &[t("ab"), i(1)], i(6831083245906393158));
        ok("hashbpcharextended", DEFAULT, &[t("ab"), i(-1)], i(3639176434904646991));
        ok("hashbpcharextended", DEFAULT, &[t("ab"), i(9223372036854775807)], i(-3624711498925237321));
        ok("hashbpcharextended", DEFAULT, &[t("ab"), i(-9223372036854775808)], i(-1192212772860286598));
        ok("hashbpcharextended", DEFAULT, &[t("ab"), i(12345678901234)], i(7031858021663092840));
        ok("hashbpcharextended", DEFAULT, &[t("abc"), i(0)], i(-6747756470228489321));
        ok("hashbpcharextended", DEFAULT, &[t("abc"), i(1)], i(2125675926272891485));
        ok("hashbpcharextended", DEFAULT, &[t("abc"), i(-1)], i(1911237551546830967));
        ok("hashbpcharextended", DEFAULT, &[t("abc"), i(9223372036854775807)], i(8851712801786142035));
        ok("hashbpcharextended", DEFAULT, &[t("abc"), i(-9223372036854775808)], i(-4393664051055053206));
        ok("hashbpcharextended", DEFAULT, &[t("abc"), i(12345678901234)], i(7395886174049016896));
        ok("hashbpcharextended", DEFAULT, &[t("abcd"), i(0)], i(-1038429303365892052));
        ok("hashbpcharextended", DEFAULT, &[t("abcd"), i(1)], i(-9042268383291675265));
        ok("hashbpcharextended", DEFAULT, &[t("abcd"), i(-1)], i(-8506387423880103258));
        ok("hashbpcharextended", DEFAULT, &[t("abcd"), i(9223372036854775807)], i(-4393227063995791472));
        ok("hashbpcharextended", DEFAULT, &[t("abcd"), i(-9223372036854775808)], i(-9215374928971329203));
        ok("hashbpcharextended", DEFAULT, &[t("abcd"), i(12345678901234)], i(-8615086898319816064));
        ok("hashbpcharextended", DEFAULT, &[t("abcde"), i(0)], i(3076356108696143428));
        ok("hashbpcharextended", DEFAULT, &[t("abcde"), i(1)], i(3336351395796527909));
        ok("hashbpcharextended", DEFAULT, &[t("abcde"), i(-1)], i(1101614911744638770));
        ok("hashbpcharextended", DEFAULT, &[t("abcde"), i(9223372036854775807)], i(140345642306784946));
        ok("hashbpcharextended", DEFAULT, &[t("abcde"), i(-9223372036854775808)], i(1509365065834186629));
        ok("hashbpcharextended", DEFAULT, &[t("abcde"), i(12345678901234)], i(5283641369622276866));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefg"), i(0)], i(-6158032784613548338));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefg"), i(1)], i(8893296306369806751));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefg"), i(-1)], i(6620770052711690062));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefg"), i(9223372036854775807)], i(8092175030054910351));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefg"), i(-9223372036854775808)], i(-2448800911576507596));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefg"), i(12345678901234)], i(-26763778273570652));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefgh"), i(0)], i(-8882191227074733005));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefgh"), i(1)], i(-996835456672934620));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefgh"), i(-1)], i(3589487173844465705));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefgh"), i(9223372036854775807)], i(4029779553967995786));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefgh"), i(-9223372036854775808)], i(6006029697499617153));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefgh"), i(12345678901234)], i(-5212005225062741617));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghi"), i(0)], i(-3278210106038014113));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghi"), i(1)], i(5773402991589158274));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghi"), i(-1)], i(-2999851607155231060));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghi"), i(9223372036854775807)], i(-2574806882761931857));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghi"), i(-9223372036854775808)], i(4385658164650818788));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghi"), i(12345678901234)], i(5058983334171946026));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghij"), i(0)], i(-3183301415634409076));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghij"), i(1)], i(3861069368272743232));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghij"), i(-1)], i(-5021275161817138704));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghij"), i(9223372036854775807)], i(-1961018437899898272));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghij"), i(-9223372036854775808)], i(-5565072708178708712));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghij"), i(12345678901234)], i(429239265789194826));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijk"), i(0)], i(3112909444737856467));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijk"), i(1)], i(8196382510784792041));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijk"), i(-1)], i(2833918571160852060));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijk"), i(9223372036854775807)], i(2145874302060842752));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijk"), i(-9223372036854775808)], i(4375886895833425672));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijk"), i(12345678901234)], i(-5228709545129434099));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijkl"), i(0)], i(-7556637188122330412));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijkl"), i(1)], i(-6429754808531195817));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijkl"), i(-1)], i(-3669402583748189229));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijkl"), i(9223372036854775807)], i(-7405302416993488311));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijkl"), i(-9223372036854775808)], i(7166779322169138750));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijkl"), i(12345678901234)], i(2510219518349812146));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijklm"), i(0)], i(8871624171452417744));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijklm"), i(1)], i(3808842878744369845));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijklm"), i(-1)], i(6205390682044465928));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijklm"), i(9223372036854775807)], i(-4348500005650857607));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijklm"), i(-9223372036854775808)], i(-8758644972904818305));
        ok("hashbpcharextended", DEFAULT, &[t("abcdefghijklm"), i(12345678901234)], i(-891857874857705819));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxx"), i(0)], i(815588739347500138));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxx"), i(1)], i(2591451698500490177));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxx"), i(-1)], i(-707494885436909661));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxx"), i(9223372036854775807)], i(-3344325196601986155));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxx"), i(-9223372036854775808)], i(-8695698260508761112));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxx"), i(12345678901234)], i(6967892475539530369));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxx"), i(0)], i(8354420297927256613));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxx"), i(1)], i(-5622869965559714736));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxx"), i(-1)], i(1845860125837938503));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxx"), i(9223372036854775807)], i(-7830571732878045198));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxx"), i(-9223372036854775808)], i(1691845975685375737));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxx"), i(12345678901234)], i(-5977746254834021329));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxx"), i(0)], i(3789499828392616974));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxx"), i(1)], i(4736688916293350593));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxx"), i(-1)], i(-6227289548902832846));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxx"), i(9223372036854775807)], i(7216860850837979579));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxx"), i(-9223372036854775808)], i(7950189700843317416));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxx"), i(12345678901234)], i(-3446949662947154187));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(0)], i(-6927006773748011226));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(1)], i(8113998652912083822));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(-1)], i(4423172905527254427));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(9223372036854775807)], i(8276703037469388746));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(-9223372036854775808)], i(-5719916896706962872));
        ok("hashbpcharextended", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(12345678901234)], i(4527983039026517515));
        ok("hashbpcharextended", DEFAULT, &[t("héllo"), i(0)], i(2465157995015290115));
        ok("hashbpcharextended", DEFAULT, &[t("héllo"), i(1)], i(-4745589531464487085));
        ok("hashbpcharextended", DEFAULT, &[t("héllo"), i(-1)], i(4805052016769612239));
        ok("hashbpcharextended", DEFAULT, &[t("héllo"), i(9223372036854775807)], i(-6553159074143459966));
        ok("hashbpcharextended", DEFAULT, &[t("héllo"), i(-9223372036854775808)], i(-8306399452540272558));
        ok("hashbpcharextended", DEFAULT, &[t("héllo"), i(12345678901234)], i(6674719463928022374));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), i(0)], i(2870829529307104068));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), i(1)], i(4918542965680842510));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), i(-1)], i(721106236517436916));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), i(9223372036854775807)], i(-327004348585597459));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), i(-9223372036854775808)], i(-4797521267890341802));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), i(12345678901234)], i(8940701174585567793));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}   "), i(0)], i(2870829529307104068));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}   "), i(1)], i(4918542965680842510));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}   "), i(-1)], i(721106236517436916));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}   "), i(9223372036854775807)], i(-327004348585597459));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}   "), i(-9223372036854775808)], i(-4797521267890341802));
        ok("hashbpcharextended", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}   "), i(12345678901234)], i(8940701174585567793));
        ok("hashbpcharextended", DEFAULT, &[t("The quick brown fox jumps over the lazy dog"), i(0)], i(2182139051089226439));
        ok("hashbpcharextended", DEFAULT, &[t("The quick brown fox jumps over the lazy dog"), i(1)], i(6385648752505156361));
        ok("hashbpcharextended", DEFAULT, &[t("The quick brown fox jumps over the lazy dog"), i(-1)], i(-2916183307962988523));
        ok("hashbpcharextended", DEFAULT, &[t("The quick brown fox jumps over the lazy dog"), i(9223372036854775807)], i(4062668703819273802));
        ok("hashbpcharextended", DEFAULT, &[t("The quick brown fox jumps over the lazy dog"), i(-9223372036854775808)], i(4558022326814259715));
        ok("hashbpcharextended", DEFAULT, &[t("The quick brown fox jumps over the lazy dog"), i(12345678901234)], i(-2167867417481682807));
        ok("hashbpcharextended", C, &[t(""), i(0)], i(-6939563903564495251));
        ok("hashbpcharextended", C, &[t(""), i(1)], i(-150071773020461347));
        ok("hashbpcharextended", C, &[t(""), i(-1)], i(-5142811166230430645));
        ok("hashbpcharextended", C, &[t(""), i(9223372036854775807)], i(-4298248173090169092));
        ok("hashbpcharextended", C, &[t(""), i(-9223372036854775808)], i(-8806176666887012470));
        ok("hashbpcharextended", C, &[t(""), i(12345678901234)], i(-6417556105466756261));
        ok("hashbpcharextended", C, &[t(" "), i(0)], i(-6939563903564495251));
        ok("hashbpcharextended", C, &[t(" "), i(1)], i(-150071773020461347));
        ok("hashbpcharextended", C, &[t(" "), i(-1)], i(-5142811166230430645));
        ok("hashbpcharextended", C, &[t(" "), i(9223372036854775807)], i(-4298248173090169092));
        ok("hashbpcharextended", C, &[t(" "), i(-9223372036854775808)], i(-8806176666887012470));
        ok("hashbpcharextended", C, &[t(" "), i(12345678901234)], i(-6417556105466756261));
        ok("hashbpcharextended", C, &[t("a"), i(0)], i(3591986179850072241));
        ok("hashbpcharextended", C, &[t("a"), i(1)], i(3325245193489759299));
        ok("hashbpcharextended", C, &[t("a"), i(-1)], i(8688456822845412000));
        ok("hashbpcharextended", C, &[t("a"), i(9223372036854775807)], i(-4948564415594343765));
        ok("hashbpcharextended", C, &[t("a"), i(-9223372036854775808)], i(6837730478958681016));
        ok("hashbpcharextended", C, &[t("a"), i(12345678901234)], i(1563880875342103994));
        ok("hashbpcharextended", C, &[t("a  "), i(0)], i(3591986179850072241));
        ok("hashbpcharextended", C, &[t("a  "), i(1)], i(3325245193489759299));
        ok("hashbpcharextended", C, &[t("a  "), i(-1)], i(8688456822845412000));
        ok("hashbpcharextended", C, &[t("a  "), i(9223372036854775807)], i(-4948564415594343765));
        ok("hashbpcharextended", C, &[t("a  "), i(-9223372036854775808)], i(6837730478958681016));
        ok("hashbpcharextended", C, &[t("a  "), i(12345678901234)], i(1563880875342103994));
        ok("hashbpcharextended", C, &[t("ab"), i(0)], i(2833316173711343549));
        ok("hashbpcharextended", C, &[t("ab"), i(1)], i(6831083245906393158));
        ok("hashbpcharextended", C, &[t("ab"), i(-1)], i(3639176434904646991));
        ok("hashbpcharextended", C, &[t("ab"), i(9223372036854775807)], i(-3624711498925237321));
        ok("hashbpcharextended", C, &[t("ab"), i(-9223372036854775808)], i(-1192212772860286598));
        ok("hashbpcharextended", C, &[t("ab"), i(12345678901234)], i(7031858021663092840));
        ok("hashbpcharextended", C, &[t("abc"), i(0)], i(-6747756470228489321));
        ok("hashbpcharextended", C, &[t("abc"), i(1)], i(2125675926272891485));
        ok("hashbpcharextended", C, &[t("abc"), i(-1)], i(1911237551546830967));
        ok("hashbpcharextended", C, &[t("abc"), i(9223372036854775807)], i(8851712801786142035));
        ok("hashbpcharextended", C, &[t("abc"), i(-9223372036854775808)], i(-4393664051055053206));
        ok("hashbpcharextended", C, &[t("abc"), i(12345678901234)], i(7395886174049016896));
    }

    /// PostgreSQL cannot call a receive function from SQL. The values and
    /// the errors are those of the input functions, which use the same
    /// `bpchar_input` and `varchar_input`.
    #[test]
    fn receive_functions_apply_the_type_modifier() {
        ok("bpcharrecv", DEFAULT, &[bx("6162"), i(0), i(8)], t("ab  "));
        ok("bpcharrecv", DEFAULT, &[bx("6162"), i(0), i(-1)], t("ab"));
        err_full(
            "bpcharrecv",
            DEFAULT,
            &[bx("616263"), i(0), i(6)],
            "22001",
            "value too long for type character(2)",
            None,
            None,
        );
        ok("varcharrecv", DEFAULT, &[bx("6162"), i(0), i(8)], t("ab"));
        ok(
            "varcharrecv",
            DEFAULT,
            &[bx("61622020"), i(0), i(6)],
            t("ab"),
        );
        err_full(
            "varcharrecv",
            DEFAULT,
            &[bx("616263"), i(0), i(6)],
            "22001",
            "value too long for type character varying(2)",
            None,
            None,
        );
        err_full(
            "varcharrecv",
            DEFAULT,
            &[bx("c3"), i(0), i(-1)],
            "22021",
            "invalid byte sequence for encoding \"UTF8\": 0xc3",
            None,
            None,
        );
    }

    /// The results and errors of `bpchartypmodin('{1}')`,
    /// `varchartypmodin('{10485760}')`, `bpchartypmodin('{0}')` and the like
    /// on the reference server.
    #[test]
    #[rustfmt::skip]
    fn the_type_modifier_input_functions_check_the_length() {
        let a = typmod_array;
        ok("bpchartypmodin", DEFAULT, &[a("1")], i(5));
        ok("bpchartypmodin", DEFAULT, &[a("10485760")], i(10485764));
        ok("varchartypmodin", DEFAULT, &[a("1")], i(5));
        ok("varchartypmodin", DEFAULT, &[a("10485760")], i(10485764));
        err("bpchartypmodin", DEFAULT, &[a("0")], "22023", "length for type char must be at least 1");
        err("bpchartypmodin", DEFAULT, &[a("10485761")], "22023", "length for type char cannot exceed 10485760");
        err("bpchartypmodin", DEFAULT, &[a("1,2")], "22023", "invalid type modifier");
        err("varchartypmodin", DEFAULT, &[a("0")], "22023", "length for type varchar must be at least 1");
        err("varchartypmodin", DEFAULT, &[a("10485761")], "22023", "length for type varchar cannot exceed 10485760");
        err("varchartypmodin", DEFAULT, &[a("1,2")], "22023", "invalid type modifier");
        // The errors of `ArrayGetIntegerTypmods`.
        err("bpchartypmodin", DEFAULT, &[a("a")], "22P02", "invalid input syntax for type integer: \"a\"");
        for symbol in ["bpchartypmodin", "varchartypmodin"] {
            err(symbol, DEFAULT, &[a("")], "2202E", "typmod array must be one-dimensional");
            for (array, (code, message)) in refused_typmod_arrays() {
                err(symbol, DEFAULT, &[array], code, &message);
            }
        }
    }

    /// PostgreSQL makes a value with a byte that is not a character. The
    /// port cannot.
    #[test]
    fn char_bpchar_refuses_a_byte_that_is_not_a_character() {
        for byte in [0, 128, 255] {
            let result = call("char_bpchar", DEFAULT, &[i(byte)]);
            assert!(
                matches!(result, Err(turso_core::LimboError::Dialect(error)) if error.code == "0A000")
            );
        }
    }

    /// The locale of the database is the builtin `C.UTF-8`, which orders
    /// by code point. The values are those of the reference server for the
    /// collation `pg_c_utf8`, which has the same locale.
    #[test]
    fn the_default_collation_orders_by_code_point() {
        ok("bpcharlt", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("bpchargt", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("bpchar_larger", DEFAULT, &[t("a"), t("B")], t("a"));
        ok("bpchar_smaller", DEFAULT, &[t("a"), t("B")], t("B"));
    }

    /// The reference server orders these values with the locale of glibc.
    /// The port does not have it, so it refuses. Equality needs only the
    /// bytes.
    #[test]
    fn an_order_of_the_libc_provider_is_refused() {
        for symbol in [
            "bpcharlt",
            "bpcharle",
            "bpchargt",
            "bpcharge",
            "bpcharcmp",
            "bpchar_larger",
            "bpchar_smaller",
        ] {
            let result = call(symbol, EN_US, &[t("a"), t("B")]);
            assert!(
                matches!(result, Err(turso_core::LimboError::Dialect(error)) if error.code == "0A000")
            );
        }
    }

    /// The errors of the reference server for two columns with the
    /// collations "C" and "POSIX", which give an expression no collation.
    #[test]
    fn a_comparison_and_a_hash_need_a_collation() {
        let hint = Some("Use the COLLATE clause to set the collation explicitly.");
        for symbol in [
            "bpchareq",
            "bpcharne",
            "bpcharlt",
            "bpcharle",
            "bpchargt",
            "bpcharge",
            "bpcharcmp",
            "bpchar_larger",
            "bpchar_smaller",
        ] {
            err_full(
                symbol,
                0,
                &[t("a"), t("b")],
                "42P22",
                "could not determine which collation to use for string comparison",
                None,
                hint,
            );
        }
        let message = "could not determine which collation to use for string hashing";
        err_full("hashbpchar", 0, &[t("a")], "42P22", message, None, hint);
        err_full(
            "hashbpcharextended",
            0,
            &[t("a"), i(1)],
            "42P22",
            message,
            None,
            hint,
        );
    }
}
