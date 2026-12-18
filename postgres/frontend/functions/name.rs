//! Ports of `src/backend/utils/adt/name.c`: the functions of `name`.
//!
//! A `name` is a text value of less than 64 bytes (`NAMEDATALEN`). See
//! [crate::functions::datum]. PostgreSQL stores 64 bytes, with zero bytes after the
//! text.
//!
//! `btnamecmp` returns -1, 0 or 1. PostgreSQL returns what `strncmp`
//! returns, which is a number that only has the same sign.
//!
//! Not here:
//! - `btnamesortsupport`: sort support.
//!
//! Not done:
//! - `current_user`, `session_user`: [crate::functions::Session] does not have the
//!   role of the session.
//! - `current_schema`, `current_schemas`: [crate::functions::Session] does not have
//!   the search path.

use std::cmp::Ordering;

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{Report, ERRCODE_NAME_TOO_LONG};
use crate::functions::pg_locale::C_COLLATION_OID;
use crate::functions::pqformat::pq_getmsgtext;
use crate::functions::varlena::{pg_mbcliplen, varstr_cmp, varstr_eq, NAMEDATALEN};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    namein,
    nameout,
    namerecv,
    namesend,
    nameeq,
    namene,
    namelt,
    namele,
    namegt,
    namege,
    btnamecmp,
    nameconcatoid,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `namein(cstring)`: the text without the bytes after the first 63, and
/// without a part of a character.
fn namein(call: &Call<'_>) -> Result<Value> {
    let s = call.cstring(0);
    let len = pg_mbcliplen(s, NAMEDATALEN - 1);
    Ok(datum::text(&s[..len]))
}

/// `nameout(name)`.
fn nameout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(call.text(0)))
}

/// `namerecv(internal)`. A message that is too long is an error: only
/// `namein` cuts the text.
fn namerecv(call: &Call<'_>) -> Result<Value> {
    let str = pq_getmsgtext(call.bytea(0))?;
    if str.len() >= NAMEDATALEN {
        return Err(Report::new(ERRCODE_NAME_TOO_LONG, "identifier too long")
            .detail(format!(
                "Identifier must be less than {NAMEDATALEN} characters."
            ))
            .into());
    }
    Ok(datum::text(str))
}

/// `namesend(name)`.
fn namesend(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.text(0).as_bytes().to_vec()))
}

/// `name = name`.
fn nameeq(call: &Call<'_>) -> Result<Value> {
    let result = name_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(result))
}

/// `name <> name`.
fn namene(call: &Call<'_>) -> Result<Value> {
    let result = name_isequal(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(!result))
}

/// The comparisons of two names that use the order of the collation.
macro_rules! name_comparisons {
    ($($name:ident: $op:tt,)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let result = namecmp(call.text(0), call.text(1), call.collation())?;
            Ok(datum::bool(result $op Ordering::Equal))
        }
    )*};
}

name_comparisons! {
    namelt: <,
    namele: <=,
    namegt: >,
    namege: >=,
}

/// `btnamecmp(name, name)`.
fn btnamecmp(call: &Call<'_>) -> Result<Value> {
    let result = namecmp(call.text(0), call.text(1), call.collation())?;
    Ok(datum::int32(result as i32))
}

/// `nameconcatoid(name, oid)`: the name, `_` and the oid. When the result
/// is too long for a name, the end of the name is cut, not the oid.
fn nameconcatoid(call: &Call<'_>) -> Result<Value> {
    let nam = call.text(0);
    let suffix = format!("_{}", call.oid(1));
    let mut namlen = nam.len();
    if namlen + suffix.len() >= NAMEDATALEN {
        namlen = pg_mbcliplen(nam, NAMEDATALEN - 1 - suffix.len());
    }
    Ok(datum::text([&nam[..namlen], &suffix].concat()))
}

/// `namecmp`: the order of two names in the collation `collid`.
fn namecmp(arg1: &str, arg2: &str, collid: Oid) -> Result<Ordering> {
    // The usual collation of a name is "C", and the comparison of the
    // bytes is fast.
    if collid == C_COLLATION_OID {
        return Ok(arg1.as_bytes().cmp(arg2.as_bytes()));
    }
    varstr_cmp(arg1.as_bytes(), arg2.as_bytes(), collid)
}

/// Whether [namecmp] says that two names are equal.
fn name_isequal(arg1: &str, arg2: &str, collid: Oid) -> Result<bool> {
    if collid == C_COLLATION_OID {
        return Ok(arg1 == arg2);
    }
    varstr_eq(arg1.as_bytes(), arg2.as_bytes(), collid)
}

#[cfg(test)]
mod tests {
    use crate::functions::varlena::testing::*;

    #[test]
    #[rustfmt::skip]
    fn name_input_and_output() {
        ok("namein", DEFAULT, &[t("")], t(""));
        ok("namein", DEFAULT, &[t("abc")], t("abc"));
        ok("namein", DEFAULT, &[t("héllo")], t("héllo"));
        ok("namein", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("namein", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("namein", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("namein", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("namein", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé"));
        ok("namein", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\u{65e5}")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("namein", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\u{1f600}")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("namein", DEFAULT, &[t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}")], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"));
        ok("namein", DEFAULT, &[t("a b")], t("a b"));
        ok("namein", DEFAULT, &[t("A")], t("A"));
        ok("nameout", DEFAULT, &[t("")], t(""));
        ok("nameout", DEFAULT, &[t("abc")], t("abc"));
        ok("nameout", DEFAULT, &[t("héllo")], t("héllo"));
        ok("nameout", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
        ok("namesend", DEFAULT, &[t("")], bx(""));
        ok("namesend", DEFAULT, &[t("abc")], bx("616263"));
        ok("namesend", DEFAULT, &[t("héllo")], bx("68c3a96c6c6f"));
        ok("nameconcatoid", DEFAULT, &[t(""), i(0)], t("_0"));
        ok("nameconcatoid", DEFAULT, &[t(""), i(1)], t("_1"));
        ok("nameconcatoid", DEFAULT, &[t(""), i(12345)], t("_12345"));
        ok("nameconcatoid", DEFAULT, &[t(""), i(4294967295)], t("_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("abc"), i(0)], t("abc_0"));
        ok("nameconcatoid", DEFAULT, &[t("abc"), i(1)], t("abc_1"));
        ok("nameconcatoid", DEFAULT, &[t("abc"), i(12345)], t("abc_12345"));
        ok("nameconcatoid", DEFAULT, &[t("abc"), i(4294967295)], t("abc_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("héllo"), i(0)], t("héllo_0"));
        ok("nameconcatoid", DEFAULT, &[t("héllo"), i(1)], t("héllo_1"));
        ok("nameconcatoid", DEFAULT, &[t("héllo"), i(12345)], t("héllo_12345"));
        ok("nameconcatoid", DEFAULT, &[t("héllo"), i(4294967295)], t("héllo_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(0)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_0"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(1)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_1"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(12345)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_12345"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(4294967295)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(0)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_0"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(1)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_1"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(12345)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_12345"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(4294967295)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(0)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_0"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(1)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_1"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(12345)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_12345"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(4294967295)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(0)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_0"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(1)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_1"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(12345)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_12345"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), i(4294967295)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxéé"), i(0)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé_0"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxéé"), i(1)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxé_1"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxéé"), i(12345)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_12345"));
        ok("nameconcatoid", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxéé"), i(4294967295)], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_4294967295"));
        ok("nameconcatoid", DEFAULT, &[t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"), i(0)], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}_0"));
        ok("nameconcatoid", DEFAULT, &[t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"), i(1)], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}_1"));
        ok("nameconcatoid", DEFAULT, &[t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"), i(12345)], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}_12345"));
        ok("nameconcatoid", DEFAULT, &[t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"), i(4294967295)], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}_4294967295"));
    }

    #[test]
    #[rustfmt::skip]
    fn name_comparisons() {
        ok("nameeq", C, &[t(""), t("")], bo(true));
        ok("nameeq", C, &[t("a"), t("a")], bo(true));
        ok("nameeq", C, &[t("a"), t("b")], bo(false));
        ok("nameeq", C, &[t("b"), t("a")], bo(false));
        ok("nameeq", C, &[t("a"), t("B")], bo(false));
        ok("nameeq", C, &[t("B"), t("a")], bo(false));
        ok("nameeq", C, &[t("abc"), t("abd")], bo(false));
        ok("nameeq", C, &[t("abc"), t("ab")], bo(false));
        ok("nameeq", C, &[t("ab"), t("abc")], bo(false));
        ok("nameeq", C, &[t(""), t("a")], bo(false));
        ok("nameeq", C, &[t("a"), t("")], bo(false));
        ok("nameeq", C, &[t("a"), t("d")], bo(false));
        ok("nameeq", C, &[t("é"), t("e")], bo(false));
        ok("nameeq", C, &[t("é"), t("f")], bo(false));
        ok("nameeq", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(false));
        ok("nameeq", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("namene", C, &[t(""), t("")], bo(false));
        ok("namene", C, &[t("a"), t("a")], bo(false));
        ok("namene", C, &[t("a"), t("b")], bo(true));
        ok("namene", C, &[t("b"), t("a")], bo(true));
        ok("namene", C, &[t("a"), t("B")], bo(true));
        ok("namene", C, &[t("B"), t("a")], bo(true));
        ok("namene", C, &[t("abc"), t("abd")], bo(true));
        ok("namene", C, &[t("abc"), t("ab")], bo(true));
        ok("namene", C, &[t("ab"), t("abc")], bo(true));
        ok("namene", C, &[t(""), t("a")], bo(true));
        ok("namene", C, &[t("a"), t("")], bo(true));
        ok("namene", C, &[t("a"), t("d")], bo(true));
        ok("namene", C, &[t("é"), t("e")], bo(true));
        ok("namene", C, &[t("é"), t("f")], bo(true));
        ok("namene", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(true));
        ok("namene", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("namelt", C, &[t(""), t("")], bo(false));
        ok("namelt", C, &[t("a"), t("a")], bo(false));
        ok("namelt", C, &[t("a"), t("b")], bo(true));
        ok("namelt", C, &[t("b"), t("a")], bo(false));
        ok("namelt", C, &[t("a"), t("B")], bo(false));
        ok("namelt", C, &[t("B"), t("a")], bo(true));
        ok("namelt", C, &[t("abc"), t("abd")], bo(true));
        ok("namelt", C, &[t("abc"), t("ab")], bo(false));
        ok("namelt", C, &[t("ab"), t("abc")], bo(true));
        ok("namelt", C, &[t(""), t("a")], bo(true));
        ok("namelt", C, &[t("a"), t("")], bo(false));
        ok("namelt", C, &[t("a"), t("d")], bo(true));
        ok("namelt", C, &[t("é"), t("e")], bo(false));
        ok("namelt", C, &[t("é"), t("f")], bo(false));
        ok("namelt", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(false));
        ok("namelt", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("namele", C, &[t(""), t("")], bo(true));
        ok("namele", C, &[t("a"), t("a")], bo(true));
        ok("namele", C, &[t("a"), t("b")], bo(true));
        ok("namele", C, &[t("b"), t("a")], bo(false));
        ok("namele", C, &[t("a"), t("B")], bo(false));
        ok("namele", C, &[t("B"), t("a")], bo(true));
        ok("namele", C, &[t("abc"), t("abd")], bo(true));
        ok("namele", C, &[t("abc"), t("ab")], bo(false));
        ok("namele", C, &[t("ab"), t("abc")], bo(true));
        ok("namele", C, &[t(""), t("a")], bo(true));
        ok("namele", C, &[t("a"), t("")], bo(false));
        ok("namele", C, &[t("a"), t("d")], bo(true));
        ok("namele", C, &[t("é"), t("e")], bo(false));
        ok("namele", C, &[t("é"), t("f")], bo(false));
        ok("namele", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(false));
        ok("namele", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("namegt", C, &[t(""), t("")], bo(false));
        ok("namegt", C, &[t("a"), t("a")], bo(false));
        ok("namegt", C, &[t("a"), t("b")], bo(false));
        ok("namegt", C, &[t("b"), t("a")], bo(true));
        ok("namegt", C, &[t("a"), t("B")], bo(true));
        ok("namegt", C, &[t("B"), t("a")], bo(false));
        ok("namegt", C, &[t("abc"), t("abd")], bo(false));
        ok("namegt", C, &[t("abc"), t("ab")], bo(true));
        ok("namegt", C, &[t("ab"), t("abc")], bo(false));
        ok("namegt", C, &[t(""), t("a")], bo(false));
        ok("namegt", C, &[t("a"), t("")], bo(true));
        ok("namegt", C, &[t("a"), t("d")], bo(false));
        ok("namegt", C, &[t("é"), t("e")], bo(true));
        ok("namegt", C, &[t("é"), t("f")], bo(true));
        ok("namegt", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(true));
        ok("namegt", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("namege", C, &[t(""), t("")], bo(true));
        ok("namege", C, &[t("a"), t("a")], bo(true));
        ok("namege", C, &[t("a"), t("b")], bo(false));
        ok("namege", C, &[t("b"), t("a")], bo(true));
        ok("namege", C, &[t("a"), t("B")], bo(true));
        ok("namege", C, &[t("B"), t("a")], bo(false));
        ok("namege", C, &[t("abc"), t("abd")], bo(false));
        ok("namege", C, &[t("abc"), t("ab")], bo(true));
        ok("namege", C, &[t("ab"), t("abc")], bo(false));
        ok("namege", C, &[t(""), t("a")], bo(false));
        ok("namege", C, &[t("a"), t("")], bo(true));
        ok("namege", C, &[t("a"), t("d")], bo(false));
        ok("namege", C, &[t("é"), t("e")], bo(true));
        ok("namege", C, &[t("é"), t("f")], bo(true));
        ok("namege", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(true));
        ok("namege", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        sign("btnamecmp", C, &[t(""), t("")], 0);
        sign("btnamecmp", C, &[t("a"), t("a")], 0);
        sign("btnamecmp", C, &[t("a"), t("b")], -64);
        sign("btnamecmp", C, &[t("b"), t("a")], 64);
        sign("btnamecmp", C, &[t("a"), t("B")], 124);
        sign("btnamecmp", C, &[t("B"), t("a")], -124);
        sign("btnamecmp", C, &[t("abc"), t("abd")], -32);
        sign("btnamecmp", C, &[t("abc"), t("ab")], 198);
        sign("btnamecmp", C, &[t("ab"), t("abc")], -99);
        sign("btnamecmp", C, &[t(""), t("a")], -97);
        sign("btnamecmp", C, &[t("a"), t("")], 194);
        sign("btnamecmp", C, &[t("a"), t("d")], -96);
        sign("btnamecmp", C, &[t("é"), t("e")], 94);
        sign("btnamecmp", C, &[t("é"), t("f")], 93);
        sign("btnamecmp", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], 126);
        sign("btnamecmp", C, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], -128);
        ok("nameeq", POSIX, &[t("a"), t("b")], bo(false));
        ok("nameeq", POSIX, &[t("a"), t("B")], bo(false));
        ok("nameeq", POSIX, &[t("é"), t("e")], bo(false));
        ok("namene", POSIX, &[t("a"), t("b")], bo(true));
        ok("namene", POSIX, &[t("a"), t("B")], bo(true));
        ok("namene", POSIX, &[t("é"), t("e")], bo(true));
        ok("namelt", POSIX, &[t("a"), t("b")], bo(true));
        ok("namelt", POSIX, &[t("a"), t("B")], bo(false));
        ok("namelt", POSIX, &[t("é"), t("e")], bo(false));
        ok("namele", POSIX, &[t("a"), t("b")], bo(true));
        ok("namele", POSIX, &[t("a"), t("B")], bo(false));
        ok("namele", POSIX, &[t("é"), t("e")], bo(false));
        ok("namegt", POSIX, &[t("a"), t("b")], bo(false));
        ok("namegt", POSIX, &[t("a"), t("B")], bo(true));
        ok("namegt", POSIX, &[t("é"), t("e")], bo(true));
        ok("namege", POSIX, &[t("a"), t("b")], bo(false));
        ok("namege", POSIX, &[t("a"), t("B")], bo(true));
        ok("namege", POSIX, &[t("é"), t("e")], bo(true));
        sign("btnamecmp", POSIX, &[t("a"), t("b")], -1);
        sign("btnamecmp", POSIX, &[t("a"), t("B")], 31);
        sign("btnamecmp", POSIX, &[t("é"), t("e")], 94);
        ok("nameeq", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("nameeq", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("nameeq", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("namene", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("namene", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("namene", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("namelt", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("namelt", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("namelt", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("namele", UCS_BASIC, &[t("a"), t("b")], bo(true));
        ok("namele", UCS_BASIC, &[t("a"), t("B")], bo(false));
        ok("namele", UCS_BASIC, &[t("é"), t("e")], bo(false));
        ok("namegt", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("namegt", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("namegt", UCS_BASIC, &[t("é"), t("e")], bo(true));
        ok("namege", UCS_BASIC, &[t("a"), t("b")], bo(false));
        ok("namege", UCS_BASIC, &[t("a"), t("B")], bo(true));
        ok("namege", UCS_BASIC, &[t("é"), t("e")], bo(true));
        sign("btnamecmp", UCS_BASIC, &[t("a"), t("b")], -1);
        sign("btnamecmp", UCS_BASIC, &[t("a"), t("B")], 31);
        sign("btnamecmp", UCS_BASIC, &[t("é"), t("e")], 94);
        ok("nameeq", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("nameeq", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("nameeq", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("namene", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("namene", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("namene", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("namelt", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("namelt", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("namelt", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("namele", PG_C_UTF8, &[t("a"), t("b")], bo(true));
        ok("namele", PG_C_UTF8, &[t("a"), t("B")], bo(false));
        ok("namele", PG_C_UTF8, &[t("é"), t("e")], bo(false));
        ok("namegt", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("namegt", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("namegt", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        ok("namege", PG_C_UTF8, &[t("a"), t("b")], bo(false));
        ok("namege", PG_C_UTF8, &[t("a"), t("B")], bo(true));
        ok("namege", PG_C_UTF8, &[t("é"), t("e")], bo(true));
        sign("btnamecmp", PG_C_UTF8, &[t("a"), t("b")], -1);
        sign("btnamecmp", PG_C_UTF8, &[t("a"), t("B")], 31);
        sign("btnamecmp", PG_C_UTF8, &[t("é"), t("e")], 94);
        ok("nameeq", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("nameeq", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("nameeq", PG_UNICODE_FAST, &[t("é"), t("e")], bo(false));
        ok("namene", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("namene", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("namene", PG_UNICODE_FAST, &[t("é"), t("e")], bo(true));
        ok("namelt", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("namelt", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("namelt", PG_UNICODE_FAST, &[t("é"), t("e")], bo(false));
        ok("namele", PG_UNICODE_FAST, &[t("a"), t("b")], bo(true));
        ok("namele", PG_UNICODE_FAST, &[t("a"), t("B")], bo(false));
        ok("namele", PG_UNICODE_FAST, &[t("é"), t("e")], bo(false));
        ok("namegt", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("namegt", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("namegt", PG_UNICODE_FAST, &[t("é"), t("e")], bo(true));
        ok("namege", PG_UNICODE_FAST, &[t("a"), t("b")], bo(false));
        ok("namege", PG_UNICODE_FAST, &[t("a"), t("B")], bo(true));
        ok("namege", PG_UNICODE_FAST, &[t("é"), t("e")], bo(true));
        sign("btnamecmp", PG_UNICODE_FAST, &[t("a"), t("b")], -1);
        sign("btnamecmp", PG_UNICODE_FAST, &[t("a"), t("B")], 31);
        sign("btnamecmp", PG_UNICODE_FAST, &[t("é"), t("e")], 94);
        ok("nameeq", DEFAULT, &[t(""), t("")], bo(true));
        ok("nameeq", DEFAULT, &[t("a"), t("a")], bo(true));
        ok("nameeq", DEFAULT, &[t("a"), t("b")], bo(false));
        ok("nameeq", DEFAULT, &[t("b"), t("a")], bo(false));
        ok("nameeq", DEFAULT, &[t("a"), t("B")], bo(false));
        ok("nameeq", DEFAULT, &[t("B"), t("a")], bo(false));
        ok("nameeq", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("nameeq", DEFAULT, &[t("abc"), t("ab")], bo(false));
        ok("nameeq", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("nameeq", DEFAULT, &[t(""), t("a")], bo(false));
        ok("nameeq", DEFAULT, &[t("a"), t("")], bo(false));
        ok("nameeq", DEFAULT, &[t("a"), t("d")], bo(false));
        ok("nameeq", DEFAULT, &[t("é"), t("e")], bo(false));
        ok("nameeq", DEFAULT, &[t("é"), t("f")], bo(false));
        ok("nameeq", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(false));
        ok("nameeq", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("namene", DEFAULT, &[t(""), t("")], bo(false));
        ok("namene", DEFAULT, &[t("a"), t("a")], bo(false));
        ok("namene", DEFAULT, &[t("a"), t("b")], bo(true));
        ok("namene", DEFAULT, &[t("b"), t("a")], bo(true));
        ok("namene", DEFAULT, &[t("a"), t("B")], bo(true));
        ok("namene", DEFAULT, &[t("B"), t("a")], bo(true));
        ok("namene", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("namene", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("namene", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("namene", DEFAULT, &[t(""), t("a")], bo(true));
        ok("namene", DEFAULT, &[t("a"), t("")], bo(true));
        ok("namene", DEFAULT, &[t("a"), t("d")], bo(true));
        ok("namene", DEFAULT, &[t("é"), t("e")], bo(true));
        ok("namene", DEFAULT, &[t("é"), t("f")], bo(true));
        ok("namene", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(true));
        ok("namene", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
        ok("nameeq", EN_US, &[t(""), t("")], bo(true));
        ok("nameeq", EN_US, &[t("a"), t("a")], bo(true));
        ok("nameeq", EN_US, &[t("a"), t("b")], bo(false));
        ok("nameeq", EN_US, &[t("b"), t("a")], bo(false));
        ok("nameeq", EN_US, &[t("a"), t("B")], bo(false));
        ok("nameeq", EN_US, &[t("B"), t("a")], bo(false));
        ok("nameeq", EN_US, &[t("abc"), t("abd")], bo(false));
        ok("nameeq", EN_US, &[t("abc"), t("ab")], bo(false));
        ok("nameeq", EN_US, &[t("ab"), t("abc")], bo(false));
        ok("nameeq", EN_US, &[t(""), t("a")], bo(false));
        ok("nameeq", EN_US, &[t("a"), t("")], bo(false));
        ok("nameeq", EN_US, &[t("a"), t("d")], bo(false));
        ok("nameeq", EN_US, &[t("é"), t("e")], bo(false));
        ok("nameeq", EN_US, &[t("é"), t("f")], bo(false));
        ok("nameeq", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(false));
        ok("nameeq", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(false));
        ok("namene", EN_US, &[t(""), t("")], bo(false));
        ok("namene", EN_US, &[t("a"), t("a")], bo(false));
        ok("namene", EN_US, &[t("a"), t("b")], bo(true));
        ok("namene", EN_US, &[t("b"), t("a")], bo(true));
        ok("namene", EN_US, &[t("a"), t("B")], bo(true));
        ok("namene", EN_US, &[t("B"), t("a")], bo(true));
        ok("namene", EN_US, &[t("abc"), t("abd")], bo(true));
        ok("namene", EN_US, &[t("abc"), t("ab")], bo(true));
        ok("namene", EN_US, &[t("ab"), t("abc")], bo(true));
        ok("namene", EN_US, &[t(""), t("a")], bo(true));
        ok("namene", EN_US, &[t("a"), t("")], bo(true));
        ok("namene", EN_US, &[t("a"), t("d")], bo(true));
        ok("namene", EN_US, &[t("é"), t("e")], bo(true));
        ok("namene", EN_US, &[t("é"), t("f")], bo(true));
        ok("namene", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("héllo")], bo(true));
        ok("namene", EN_US, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"), t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxy")], bo(true));
    }

    /// PostgreSQL cannot call a receive function from SQL. The error is
    /// that of `namerecv` in `name.c`.
    #[test]
    fn namerecv_refuses_a_long_name() {
        ok("namerecv", DEFAULT, &[bx("616263")], t("abc"));
        ok(
            "namerecv",
            DEFAULT,
            &[bx(&"78".repeat(63))],
            t(&"x".repeat(63)),
        );
        err_full(
            "namerecv",
            DEFAULT,
            &[bx(&"78".repeat(64))],
            "42622",
            "identifier too long",
            Some("Identifier must be less than 64 characters."),
            None,
        );
        err_full(
            "namerecv",
            DEFAULT,
            &[bx("ff")],
            "22021",
            "invalid byte sequence for encoding \"UTF8\": 0xff",
            None,
            None,
        );
    }

    /// The reference server orders these names with the locale of glibc.
    /// The port does not have it, so it refuses. Equality needs only the
    /// bytes.
    #[test]
    fn an_order_of_the_libc_provider_is_refused() {
        for symbol in ["namelt", "namele", "namegt", "namege", "btnamecmp"] {
            let result = call(symbol, EN_US, &[t("a"), t("B")]);
            assert!(
                matches!(result, Err(turso_core::LimboError::Dialect(error)) if error.code == "0A000")
            );
        }
    }

    /// The error of the reference server for a call such as `nameeq(a, b)`
    /// where the two name columns have the collations "C" and "POSIX".
    #[test]
    fn a_comparison_needs_a_collation() {
        for symbol in [
            "nameeq",
            "namene",
            "namelt",
            "namele",
            "namegt",
            "namege",
            "btnamecmp",
        ] {
            err_full(
                symbol,
                0,
                &[t("a"), t("b")],
                "42P22",
                "could not determine which collation to use for string comparison",
                None,
                Some("Use the COLLATE clause to set the collation explicitly."),
            );
        }
    }
}
