//! Ports of `src/backend/utils/adt/jsonb_op.c`: the operators of `jsonb`
//! and the support functions of its B-tree and hash operator classes.
//!
//! `jsonb.rs` describes the stored form of a `jsonb`.

use std::borrow::Cow;

use turso_core::{Result, Value};

use crate::functions::arrayfuncs::getarg_arraytype;
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::hashfn::{hash_datum, hash_extended_datum};
use crate::functions::jsonb::get_jsonb;
use crate::functions::jsonb::jsonb_util::{
    compare_jsonb_containers, find_jsonb_value_from_container, jsonb_deep_contains,
    jsonb_hash_scalar_value, jsonb_hash_scalar_value_extended, jsonb_iterator_init,
    jsonb_iterator_next, JsonbContainer, JsonbIteratorToken, JsonbValue, JB_FARRAY, JB_FOBJECT,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    jsonb_exists,
    jsonb_exists_any,
    jsonb_exists_all,
    jsonb_contains,
    jsonb_contained,
    jsonb_ne,
    jsonb_lt,
    jsonb_gt,
    jsonb_le,
    jsonb_ge,
    jsonb_eq,
    jsonb_cmp,
    jsonb_hash,
    jsonb_hash_extended,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `jsonb_exists(jsonb, text)`: the operator `?`.
///
/// The string must be a key of the object or an element of the array at
/// the top level. The pairs and elements of deeper levels do not count.
fn jsonb_exists(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    Ok(datum::bool(exists(jb, call.text(1))))
}

/// Whether the string `key` is a key of the object `jb` or an element of
/// the array `jb`.
fn exists(jb: JsonbContainer<'_>, key: &str) -> bool {
    let kval = JsonbValue::String(Cow::Borrowed(key.as_bytes()));
    find_jsonb_value_from_container(jb, JB_FOBJECT | JB_FARRAY, &kval).is_some()
}

/// `jsonb_exists_any(jsonb, text[])`: the operator `?|`, whether one of
/// the elements of the array is in the value. A NULL element is not looked
/// at.
fn jsonb_exists_any(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let mut keys = getarg_arraytype(call, 1).iter();
    Ok(datum::bool(
        keys.any(|key| !key.is_null() && exists(jb, key.text())),
    ))
}

/// `jsonb_exists_all(jsonb, text[])`: the operator `?&`, whether each of
/// the elements of the array is in the value. A NULL element is not looked
/// at.
fn jsonb_exists_all(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let mut keys = getarg_arraytype(call, 1).iter();
    Ok(datum::bool(
        keys.all(|key| key.is_null() || exists(jb, key.text())),
    ))
}

/// `jsonb_contains(jsonb, jsonb)`: the operator `@>`.
fn jsonb_contains(call: &Call<'_>) -> Result<Value> {
    let val = get_jsonb(call.datum(0));
    let tmpl = get_jsonb(call.datum(1));
    contains(val, tmpl)
}

/// `jsonb_contained(jsonb, jsonb)`: the operator `<@`, which is `@>` with
/// the other order of the arguments.
fn jsonb_contained(call: &Call<'_>) -> Result<Value> {
    let tmpl = get_jsonb(call.datum(0));
    let val = get_jsonb(call.datum(1));
    contains(val, tmpl)
}

/// Whether `val` contains `tmpl`.
fn contains(val: JsonbContainer<'_>, tmpl: JsonbContainer<'_>) -> Result<Value> {
    if val.is_object() != tmpl.is_object() {
        return Ok(datum::bool(false));
    }

    let mut it1 = jsonb_iterator_init(val);
    let mut it2 = jsonb_iterator_init(tmpl);

    Ok(datum::bool(jsonb_deep_contains(&mut it1, &mut it2)?))
}

/// `compareJsonbContainers` of the two arguments of the call.
fn compare(call: &Call<'_>) -> Result<i32> {
    compare_jsonb_containers(get_jsonb(call.datum(0)), get_jsonb(call.datum(1)))
}

/// `jsonb_ne(jsonb, jsonb)`.
fn jsonb_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(compare(call)? != 0))
}

/// `jsonb_lt(jsonb, jsonb)`. The order of the B-tree operator class.
fn jsonb_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(compare(call)? < 0))
}

/// `jsonb_gt(jsonb, jsonb)`.
fn jsonb_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(compare(call)? > 0))
}

/// `jsonb_le(jsonb, jsonb)`.
fn jsonb_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(compare(call)? <= 0))
}

/// `jsonb_ge(jsonb, jsonb)`.
fn jsonb_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(compare(call)? >= 0))
}

/// `jsonb_eq(jsonb, jsonb)`.
fn jsonb_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(compare(call)? == 0))
}

/// `jsonb_cmp(jsonb, jsonb)`.
fn jsonb_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(compare(call)?))
}

/// `jsonb_hash(jsonb)`: the hash of the hash operator class.
fn jsonb_hash(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let mut hash: u32 = 0;

    if jb.size() == 0 {
        return Ok(hash_datum(0));
    }

    let mut it = jsonb_iterator_init(jb);
    let mut v = JsonbValue::Null;

    loop {
        match jsonb_iterator_next(&mut it, &mut v, false) {
            JsonbIteratorToken::Done => break,
            // The start of an array and of an object change the hash, so
            // that an array and an object with the same scalars differ.
            JsonbIteratorToken::BeginArray => hash ^= JB_FARRAY,
            JsonbIteratorToken::BeginObject => hash ^= JB_FOBJECT,
            JsonbIteratorToken::Key | JsonbIteratorToken::Value | JsonbIteratorToken::Elem => {
                jsonb_hash_scalar_value(call, &v, &mut hash)?;
            }
            JsonbIteratorToken::EndArray | JsonbIteratorToken::EndObject => {}
        }
    }

    Ok(hash_datum(hash))
}

/// `jsonb_hash_extended(jsonb, int8)`: the hash of 64 bits with a seed.
fn jsonb_hash_extended(call: &Call<'_>) -> Result<Value> {
    let jb = get_jsonb(call.datum(0));
    let seed = call.int64(1) as u64;
    let mut hash: u64 = 0;

    if jb.size() == 0 {
        return Ok(hash_extended_datum(seed));
    }

    let mut it = jsonb_iterator_init(jb);
    let mut v = JsonbValue::Null;

    loop {
        match jsonb_iterator_next(&mut it, &mut v, false) {
            JsonbIteratorToken::Done => break,
            JsonbIteratorToken::BeginArray => {
                hash ^= (u64::from(JB_FARRAY) << 32) | u64::from(JB_FARRAY);
            }
            JsonbIteratorToken::BeginObject => {
                hash ^= (u64::from(JB_FOBJECT) << 32) | u64::from(JB_FOBJECT);
            }
            JsonbIteratorToken::Key | JsonbIteratorToken::Value | JsonbIteratorToken::Elem => {
                jsonb_hash_scalar_value_extended(call, &v, &mut hash, seed)?;
            }
            JsonbIteratorToken::EndArray | JsonbIteratorToken::EndObject => {}
        }
    }

    Ok(hash_extended_datum(hash))
}

#[cfg(test)]
mod tests {
    use crate::functions::arrayfuncs::tests::array;
    use crate::functions::json::tests::{jsonb, t};
    use crate::functions::jsonb::test_values::{CASES, CMP, CONTAINS};
    use crate::functions::lsyscache::TEXTOID;
    use crate::functions::tests::{i, run};
    use turso_core::Value;

    fn values() -> Vec<Value> {
        CASES
            .iter()
            .map(|case| run("jsonb_in", &[t(case.input)]))
            .collect()
    }

    /// `select jsonb_hash(j::jsonb), jsonb_hash_extended(j::jsonb, 0),
    /// jsonb_hash_extended(j::jsonb, 1), jsonb_hash_extended(j::jsonb, -7)`
    /// for each value.
    #[test]
    fn the_hashes_are_those_of_postgresql() {
        for (case, value) in CASES.iter().zip(values()) {
            assert_eq!(
                run("jsonb_hash", &[value.clone()]),
                i(case.hash),
                "{}",
                case.input
            );
            for (seed, hash) in [0i64, 1, -7].into_iter().zip(case.hash_extended) {
                assert_eq!(
                    run("jsonb_hash_extended", &[value.clone(), i(seed)]),
                    i(hash),
                    "{} with the seed {seed}",
                    case.input
                );
            }
        }
    }

    /// `select jsonb_cmp(a.j::jsonb, b.j::jsonb)` for each two values.
    #[test]
    fn the_order_is_that_of_postgresql() {
        let values = values();
        for (a, row) in CMP.iter().enumerate() {
            for (b, sign) in row.chars().enumerate() {
                let args = [values[a].clone(), values[b].clone()];
                let expected = match sign {
                    '<' => -1,
                    '=' => 0,
                    _ => 1,
                };
                let what = format!("{} and {}", CASES[a].input, CASES[b].input);
                assert_eq!(run("jsonb_cmp", &args), i(expected), "{what}");
                for (symbol, result) in [
                    ("jsonb_lt", expected < 0),
                    ("jsonb_le", expected <= 0),
                    ("jsonb_eq", expected == 0),
                    ("jsonb_ne", expected != 0),
                    ("jsonb_ge", expected >= 0),
                    ("jsonb_gt", expected > 0),
                ] {
                    assert_eq!(run(symbol, &args), i(result), "{symbol} of {what}");
                }
            }
        }
    }

    /// `select a.j::jsonb @> b.j::jsonb` for each two values.
    #[test]
    fn the_containment_is_that_of_postgresql() {
        let values = values();
        for (a, row) in CONTAINS.iter().enumerate() {
            for (b, contains) in row.chars().enumerate() {
                let expected = i(contains == '1');
                let what = format!("{} and {}", CASES[a].input, CASES[b].input);
                assert_eq!(
                    run("jsonb_contains", &[values[a].clone(), values[b].clone()]),
                    expected,
                    "{what}"
                );
                assert_eq!(
                    run("jsonb_contained", &[values[b].clone(), values[a].clone()]),
                    expected,
                    "{what}"
                );
            }
        }
    }

    /// `select j::jsonb ? 'a', j::jsonb ? 'b', j::jsonb ? '',
    /// j::jsonb ?| '{a,x}', j::jsonb ?| '{x,NULL}', j::jsonb ?& '{a,b}',
    /// j::jsonb ?& '{a,NULL}', j::jsonb ?& '{}', j::jsonb ?| '{}'` for
    /// each value.
    #[test]
    fn the_operators_that_look_for_a_key() {
        let cases = [
            ("{\"a\":1,\"b\":2}", "ttftftttf"),
            ("[\"a\",\"c\"]", "tfftffttf"),
            ("\"a\"", "tfftffttf"),
            ("{\"x\":{\"a\":1}}", "fffttfftf"),
            ("[[\"a\"]]", "ffffffftf"),
            ("{}", "ffffffftf"),
            ("[]", "ffffffftf"),
            ("1", "ffffffftf"),
            ("{\"\":1}", "fftfffftf"),
            ("[\"b\",\"a\",1]", "ttftftttf"),
        ];
        for (json, expected) in cases {
            let value = jsonb(json);
            let exists = |key: &str| run("jsonb_exists", &[value.clone(), t(key)]);
            let exists_in =
                |symbol: &str, keys: &str| run(symbol, &[value.clone(), array(keys, TEXTOID)]);
            let got = [
                exists("a"),
                exists("b"),
                exists(""),
                exists_in("jsonb_exists_any", "{a,x}"),
                exists_in("jsonb_exists_any", "{x,NULL}"),
                exists_in("jsonb_exists_all", "{a,b}"),
                exists_in("jsonb_exists_all", "{a,NULL}"),
                exists_in("jsonb_exists_all", "{}"),
                exists_in("jsonb_exists_any", "{}"),
            ];
            let got: String = got
                .iter()
                .map(|b| if *b == i(true) { 't' } else { 'f' })
                .collect();
            assert_eq!(got, expected, "{json}");
        }
    }
}
