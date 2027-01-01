//! Tests of the array functions. Each expected value is the result of the
//! same statement on PostgreSQL 18, unless a comment says otherwise.
//!
//! Many tests use `oidvector[]`, because the ports of the two vector types
//! were the first element functions that the array functions could call.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use super::*;
use crate::error::PgError;
use crate::functions::call::Site;
use crate::functions::lsyscache::{INT2OID, INT2VECTOROID, INT4OID, OIDOID, OIDVECTOROID, TEXTOID};
use crate::functions::oid_function_call;
use crate::functions::session::FixedSession;
use crate::functions::tests::{call, i, row_of, run, run_set, Raised};

const BYTEAOID: Oid = 17;
const POINTOID: Oid = 600;
const INT4ARRAYOID: Oid = 1007;

/// `'text'::type[]`, where `element_type` is the type.
fn try_array(text: &str, element_type: Oid) -> Result<Value> {
    call(
        "array_in",
        &[
            datum::cstring(text),
            datum::oid(element_type),
            datum::int32(-1),
        ],
    )
}

pub(in crate::functions) fn array(text: &str, element_type: Oid) -> Value {
    try_array(text, element_type).unwrap()
}

/// `'text'::int4[]`.
pub(in crate::functions) fn ints(text: &str) -> Value {
    array(text, INT4OID)
}

/// `'text'::oidvector[]`.
pub(in crate::functions) fn vectors(text: &str) -> Value {
    array(text, OIDVECTOROID)
}

/// `'text'::oidvector`.
pub(in crate::functions) fn oidvector(text: &str) -> Value {
    run("oidvectorin", &[datum::cstring(text)])
}

/// The text of an array, as psql shows it.
pub(in crate::functions) fn out(array: &Value) -> String {
    datum::get_text(&run("array_out", &[array.clone()])).to_string()
}

/// The text of an array, or None for NULL.
pub(in crate::functions) fn out_or_null(array: Value) -> Option<String> {
    match array {
        Value::Null => None,
        array => Some(out(&array)),
    }
}

/// The SQLSTATE, the message and the DETAIL of an error.
pub(in crate::functions) fn report(result: Result<Value>) -> (String, String, Option<String>) {
    let error = PgError::expect(&result.unwrap_err()).clone();
    (error.code.to_string(), error.message, error.detail)
}

/// The SQLSTATE and the message of an error that has no DETAIL.
pub(in crate::functions) fn error(result: Result<Value>) -> Raised {
    let error = result.unwrap_err();
    assert_eq!(PgError::expect(&error).detail, None, "{error}");
    error.into()
}

/// Whether an array has a null bitmap. The second word of `array_send` on
/// PostgreSQL shows it.
pub(in crate::functions) fn hasnull(array: &Value) -> bool {
    ArrayType::from_datum(array).hasnull()
}

/// An integer result, or None for NULL.
pub(in crate::functions) fn int(value: Value) -> Option<i32> {
    match value {
        Value::Null => None,
        value => Some(datum::get_int32(&value)),
    }
}

fn boolean(value: Value) -> bool {
    datum::get_bool(&value)
}

/// A bytea as psql shows it.
fn hex(bytes: &Value) -> String {
    let digits: Vec<String> = datum::get_bytea(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("\\x{}", digits.concat())
}

fn unhex(digits: &str) -> Value {
    let bytes = (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
        .collect();
    datum::bytea(bytes)
}

fn size_exceeded() -> (&'static str, String) {
    (
        "54000",
        "array size exceeds the maximum allowed (134217727)".to_string(),
    )
}

#[test]
fn array_in_and_array_out() {
    for (text, expected) in [
        ("{1,2,3}", "{1,2,3}"),
        ("{}", "{}"),
        (" { 1 , 2 } ", "{1,2}"),
        ("{1,NULL,3}", "{1,NULL,3}"),
        ("{1,null,3}", "{1,NULL,3}"),
        ("{{1,2},{3,4}}", "{{1,2},{3,4}}"),
        ("[0:2]={1,2,3}", "[0:2]={1,2,3}"),
        ("[2:3][-1:0]={{1,2},{3,4}}", "[2:3][-1:0]={{1,2},{3,4}}"),
        (" [1:2] = {1,2}", "{1,2}"),
        ("[2]={1,2}", "{1,2}"),
        ("[+1:+2]={1,2}", "{1,2}"),
        ("{1,2} \t\n", "{1,2}"),
        ("{{{{{{1}}}}}}", "{{{{{{1}}}}}}"),
        (r#"{"1",2}"#, "{1,2}"),
        ("{{}}", "{}"),
        ("{{},{}}", "{}"),
        (r#"{\1,"\2"}"#, "{1,2}"),
        (r#"{ "1" , " 2" }"#, "{1,2}"),
        ("[0:0]={5}", "[0:0]={5}"),
        ("{NULL}", "{NULL}"),
        ("{null,NULL,nUlL}", "{NULL,NULL,NULL}"),
        ("[1:2][1:2]={{1,2},{3,4}}", "{{1,2},{3,4}}"),
        (
            "{{{1,2},{3,4}},{{5,6},{7,8}}}",
            "{{{1,2},{3,4}},{{5,6},{7,8}}}",
        ),
        ("{{1},{2},{3}}", "{{1},{2},{3}}"),
        ("{{{1}},{{2}}}", "{{{1}},{{2}}}"),
        ("[5:5]={NULL}", "[5:5]={NULL}"),
        ("[2147483646:2147483646]={1}", "[2147483646:2147483646]={1}"),
        (
            "[-2147483648:-2147483648]={1}",
            "[-2147483648:-2147483648]={1}",
        ),
    ] {
        assert_eq!(out(&ints(text)), expected, "{text}");
    }
    assert_eq!(out(&array("{1,2,3}", INT2OID)), "{1,2,3}");

    // array_out puts quotes around an element with a space and around an
    // empty element.
    assert_eq!(out(&vectors(r#"{"1 2","3"}"#)), r#"{"1 2",3}"#);
    assert_eq!(out(&vectors(r#"{1,NULL,"",3}"#)), r#"{1,NULL,"",3}"#);
    assert_eq!(out(&vectors(r#"{" 1  2 ",3}"#)), r#"{"1 2",3}"#);
    let int2vectors = |text: &str| out(&array(text, INT2VECTOROID));
    assert_eq!(int2vectors(r#"{"1 2","3"}"#), r#"{"1 2",3}"#);
    assert_eq!(int2vectors(r#"{1,NULL,"",-3}"#), r#"{1,NULL,"",-3}"#);
}

#[test]
fn array_in_refuses_a_malformed_literal() {
    const MATCHING: &str = "Multidimensional arrays must have sub-arrays with matching dimensions.";
    const SPECIFIED: &str = "Specified array dimensions do not match array contents.";
    const END: &str = "Unexpected end of input.";
    const JUNK: &str = "Junk after closing right brace.";
    const START: &str = "Array value must start with \"{\" or dimension information.";
    const INTRODUCE: &str = "\"[\" must introduce explicitly-specified array dimensions.";
    const QUOTED: &str = "Incorrectly quoted array element.";
    for (text, detail) in [
        ("{{1,2},{3}}", MATCHING),
        ("{1,{2}}", MATCHING),
        ("{{1},2}", MATCHING),
        ("{{1},{}}", MATCHING),
        ("{1,2", END),
        (r#"{"1}"#, END),
        (r"{1\", END),
        (r#"{"1\"#, END),
        (r#"{"1""#, END),
        ("{{1,2},{3,4}", END),
        ("{{1,2}", END),
        ("{", END),
        ("{1,2}x", JUNK),
        ("{}}", JUNK),
        ("{1}{2}", JUNK),
        ("x", START),
        ("", START),
        ("[1:2]{1,2}", "Missing \"=\" after array dimensions."),
        ("[1:2]= x", "Array contents must start with \"{\"."),
        ("[1:3]={1,2}", SPECIFIED),
        ("[1:2]={{1,2}}", SPECIFIED),
        ("[1:1]={}", SPECIFIED),
        ("[1:1][1:2]={{1},{2}}", SPECIFIED),
        ("[1:2]={1,2,3}", SPECIFIED),
        ("[]={1}", INTRODUCE),
        ("[-]={1}", INTRODUCE),
        ("[1:]={1}", "Missing array dimension value."),
        ("[1:2={1,2}", "Missing \"]\" after array dimensions."),
        ("{1,,2}", "Unexpected \",\" character."),
        ("{,1}", "Unexpected \",\" character."),
        ("{1,}", "Unexpected \"}\" character."),
        (r#"{"1"x,2}"#, QUOTED),
        (r#"{1"2"}"#, QUOTED),
        ("{{1,2}{3,4}}", "Unexpected \"{\" character."),
        ("{1{2}}", "Unexpected \"{\" character."),
    ] {
        assert_eq!(
            report(try_array(text, INT4OID)),
            (
                "22P02".to_string(),
                format!("malformed array literal: \"{text}\""),
                Some(detail.to_string())
            ),
            "{text}"
        );
    }

    for (text, code, message) in [
        (
            "[2:1]={}",
            "2202E",
            "upper bound cannot be less than lower bound",
        ),
        (
            "[1:2147483647]={1}",
            "54000",
            "array upper bound is too large: 2147483647",
        ),
        (
            "[-2147483648:2147483646]={1}",
            "54000",
            "array size exceeds the maximum allowed (134217727)",
        ),
        (
            "[1:99999999999]={1}",
            "54000",
            "array bound is out of integer range",
        ),
        (
            "[1:99999999999999999999999]={1}",
            "54000",
            "array bound is out of integer range",
        ),
        (
            "[1][1][1][1][1][1][1]={{{{{{{1}}}}}}}",
            "54000",
            "number of array dimensions exceeds the maximum allowed (6)",
        ),
        (
            "{{{{{{{1}}}}}}}",
            "54000",
            "number of array dimensions exceeds the maximum allowed (6)",
        ),
        // The errors of the input function of the elements.
        (
            "{1 2}",
            "22P02",
            "invalid input syntax for type integer: \"1 2\"",
        ),
        (
            r#"{"NULL"}"#,
            "22P02",
            "invalid input syntax for type integer: \"NULL\"",
        ),
        (
            r"{N\ULL}",
            "22P02",
            "invalid input syntax for type integer: \"NULL\"",
        ),
        (
            "{abc}",
            "22P02",
            "invalid input syntax for type integer: \"abc\"",
        ),
    ] {
        assert_eq!(
            error(try_array(text, INT4OID)),
            (code, message.to_string()),
            "{text}"
        );
    }
    assert_eq!(
        error(try_array("{40000}", INT2OID)),
        (
            "22003",
            "value \"40000\" is out of range for type smallint".to_string()
        )
    );
}

// `set array_nulls = off`.
#[test]
fn array_in_reads_null_as_a_value_when_array_nulls_is_off() {
    let session = FixedSession::default().set("array_nulls", "off");
    let array_in = |text: &str| {
        oid_function_call(
            row_of("array_in").oid,
            &Site::DIRECT,
            &session,
            &[datum::cstring(text), datum::oid(INT4OID), datum::int32(-1)],
        )
    };
    assert_eq!(
        error(array_in("{NULL}")),
        (
            "22P02",
            "invalid input syntax for type integer: \"NULL\"".to_string()
        )
    );
    assert_eq!(out(&array_in("{1,2}").unwrap()), "{1,2}");
}

#[test]
fn dimensions() {
    let ndims = |text: &str| int(run("array_ndims", &[ints(text)]));
    assert_eq!(ndims("{}"), None);
    assert_eq!(ndims("{1}"), Some(1));
    assert_eq!(ndims("{{1,2},{3,4}}"), Some(2));

    let dims = |text: &str| match run("array_dims", &[ints(text)]) {
        Value::Null => None,
        dims => Some(datum::get_text(&dims).to_string()),
    };
    assert_eq!(dims("{}"), None);
    assert_eq!(dims("[0:2]={1,2,3}").as_deref(), Some("[0:2]"));
    assert_eq!(dims("{{1,2},{3,4}}").as_deref(), Some("[1:2][1:2]"));
    assert_eq!(
        dims("[2:3][-1:0]={{1,2},{3,4}}").as_deref(),
        Some("[2:3][-1:0]")
    );
    assert_eq!(
        dims("[-2147483648:-2147483648]={1}").as_deref(),
        Some("[-2147483648:-2147483648]")
    );

    let bound =
        |symbol: &str, text: &str, dimension: i32| int(run(symbol, &[ints(text), i(dimension)]));
    assert_eq!(bound("array_lower", "[0:2]={1,2,3}", 1), Some(0));
    assert_eq!(bound("array_lower", "{1}", 2), None);
    assert_eq!(bound("array_lower", "{1}", 0), None);
    assert_eq!(bound("array_lower", "{1}", -1), None);
    assert_eq!(bound("array_lower", "{}", 1), None);
    assert_eq!(
        bound("array_lower", "[2:3][-1:0]={{1,2},{3,4}}", 2),
        Some(-1)
    );
    assert_eq!(bound("array_upper", "[0:2]={1,2,3}", 1), Some(2));
    assert_eq!(bound("array_upper", "{1}", 2), None);
    assert_eq!(bound("array_upper", "{1}", 0), None);
    assert_eq!(bound("array_upper", "{}", 1), None);
    assert_eq!(
        bound("array_upper", "[2:3][-1:0]={{1,2},{3,4}}", 2),
        Some(0)
    );
    assert_eq!(
        bound("array_upper", "[2147483646:2147483646]={1}", 1),
        Some(2147483646)
    );
    assert_eq!(bound("array_length", "[0:2]={1,2,3}", 1), Some(3));
    assert_eq!(bound("array_length", "{1}", 2), None);
    assert_eq!(bound("array_length", "{1}", 0), None);
    assert_eq!(bound("array_length", "{}", 1), None);
    assert_eq!(bound("array_length", "{{1,2,3},{4,5,6}}", 2), Some(3));

    let cardinality = |text: &str| int(run("array_cardinality", &[ints(text)]));
    assert_eq!(cardinality("{}"), Some(0));
    assert_eq!(cardinality("{1,2,3}"), Some(3));
    assert_eq!(cardinality("{{1,2,3},{4,5,6}}"), Some(6));
    assert_eq!(cardinality("{NULL}"), Some(1));
}

#[test]
fn equality() {
    let eq = |a: &str, b: &str| boolean(run("array_eq", &[ints(a), ints(b)]));
    assert!(eq("{1,2}", "{1,2}"));
    assert!(!eq("{1,2}", "{1,3}"));
    assert!(eq("{1,NULL}", "{1,NULL}"));
    assert!(!eq("{1,NULL}", "{1,2}"));
    assert!(!eq("[0:1]={1,2}", "{1,2}"));
    assert!(!eq("{{1,2}}", "{1,2}"));
    assert!(eq("{}", "{}"));
    assert!(!eq("{1}", "{}"));
    assert!(!eq("{1,2}", "{1,2,3}"));

    let ne = |a: &str, b: &str| boolean(run("array_ne", &[ints(a), ints(b)]));
    assert!(!ne("{1,2}", "{1,2}"));
    assert!(ne("{1,2}", "{1,3}"));
    assert!(!ne("{1,NULL}", "{1,NULL}"));
    assert!(ne("{NULL}", "{1}"));

    let eq = |a: &str, b: &str| boolean(run("array_eq", &[vectors(a), vectors(b)]));
    assert!(eq(r#"{"1 2","3"}"#, r#"{"1 2","3"}"#));
    assert!(!eq(r#"{"1 2","3"}"#, r#"{"1 2","4"}"#));
    assert!(eq(r#"{"1 2",NULL}"#, r#"{"1 2",NULL}"#));
}

#[test]
fn order() {
    let cmp = |symbol: &str, a: &str, b: &str| run(symbol, &[vectors(a), vectors(b)]);
    let holds = |symbol: &str, a: &str, b: &str| boolean(cmp(symbol, a, b));
    assert!(holds("array_lt", "{1,2}", "{1,3}"));
    assert!(holds("array_lt", "{1,2}", "{1,2,3}"));
    assert!(!holds("array_lt", "{1,NULL}", "{1,2}"));
    assert!(holds("array_gt", "{1,NULL}", "{1,2}"));
    assert!(holds("array_lt", "{}", "{1}"));
    assert!(holds("array_le", "{1,2}", "{1,2}"));
    assert!(holds("array_ge", "{1,2}", "{1,2}"));
    assert!(holds("array_gt", "{2}", "{1,5}"));
    assert!(!holds("array_gt", "{1,2}", "{1,2}"));
    assert!(holds("array_gt", r#"{"1 2"}"#, "{9}"));

    for (a, b, expected) in [
        ("[0:1]={1,2}", "{1,2}", -1),
        ("{{1,2}}", "{1,2}", 1),
        ("{1,2}", "{{1,2}}", -1),
        ("{{1,2},{3,4}}", "{{1,2,3,4}}", 1),
        ("{{1},{2}}", "{{1,2}}", 1),
        ("{1,2}", "{1,2}", 0),
        ("{NULL}", "{NULL}", 0),
        ("{3}", "{NULL}", -1),
        ("{}", "{}", 0),
        ("[2:3]={1,2}", "[1:2]={1,2}", 1),
        ("{1,2}", "{1}", 1),
        ("{5}", "{1,2}", 1),
        ("{NULL}", "{3}", 1),
        ("{1}", "{}", 1),
        ("{{1,2}}", "{{1},{2}}", -1),
        ("[1:2]={1,2}", "[2:3]={1,2}", -1),
    ] {
        assert_eq!(int(cmp("btarraycmp", a, b)), Some(expected), "{a} {b}");
    }

    let pick = |symbol: &str, a: &str, b: &str| out(&cmp(symbol, a, b));
    assert_eq!(pick("array_larger", "{1,2}", "{1,3}"), "{1,3}");
    assert_eq!(pick("array_larger", "{1,2}", "{1,2}"), "{1,2}");
    assert_eq!(pick("array_larger", "{1,3}", "{1,2}"), "{1,3}");
    assert_eq!(pick("array_larger", "[0:0]={1}", "{1}"), "{1}");
    assert_eq!(pick("array_smaller", "{1,2}", "{1,3}"), "{1,2}");
    assert_eq!(pick("array_smaller", "{1,3}", "{1,2}"), "{1,2}");
    assert_eq!(pick("array_smaller", "[0:0]={1}", "{1}"), "[0:0]={1}");
}

// The comparison functions of the elements are `btint4cmp`, `btint2cmp` and
// `btoidcmp`.
#[test]
fn order_of_integers() {
    let cmp = |symbol: &str, a: &str, b: &str| run(symbol, &[ints(a), ints(b)]);
    let holds = |symbol: &str, a: &str, b: &str| boolean(cmp(symbol, a, b));
    assert!(holds("array_lt", "{1,2}", "{1,3}"));
    assert!(holds("array_lt", "{1,2}", "{1,2,3}"));
    assert!(!holds("array_lt", "{1,NULL}", "{1,2}"));
    assert!(holds("array_gt", "{1,NULL}", "{1,2}"));
    assert!(holds("array_lt", "{}", "{1}"));
    assert!(holds("array_le", "{1,2}", "{1,2}"));
    assert!(!holds("array_ge", "{-5}", "{3}"));
    assert!(holds("array_gt", "{2}", "{1,5}"));
    for (a, b, expected) in [
        ("{1,2}", "{1,3}", -1),
        ("{-2147483648}", "{2147483647}", -1),
        ("{3}", "{NULL}", -1),
        ("{{1,2}}", "{1,2}", 1),
        ("{5}", "{1,2}", 1),
        ("{1,2}", "{1,2}", 0),
    ] {
        assert_eq!(int(cmp("btarraycmp", a, b)), Some(expected), "{a} {b}");
    }

    let of = |element_type: Oid, symbol: &'static str| {
        move |a: &str, b: &str| run(symbol, &[array(a, element_type), array(b, element_type)])
    };
    let int2cmp = of(INT2OID, "btarraycmp");
    assert_eq!(int(int2cmp("{1,2}", "{1,3}")), Some(-1));
    assert_eq!(int(int2cmp("{-32768}", "{32767}")), Some(-1));
    assert_eq!(int(int2cmp("{7,NULL}", "{7,1}")), Some(1));
    assert!(boolean(of(INT2OID, "array_lt")("{-1}", "{1}")));
    // An oid is not negative.
    let oidcmp = of(OIDOID, "btarraycmp");
    assert_eq!(int(oidcmp("{1,2}", "{1,3}")), Some(-1));
    assert_eq!(int(oidcmp("{4294967295}", "{1}")), Some(1));
    assert!(boolean(of(OIDOID, "array_gt")("{4294967295}", "{1}")));

    let pick = |symbol: &str, a: &str, b: &str| out(&cmp(symbol, a, b));
    assert_eq!(pick("array_larger", "{1,2}", "{1,3}"), "{1,3}");
    assert_eq!(pick("array_larger", "{1,3}", "{1,2}"), "{1,3}");
    assert_eq!(pick("array_larger", "[0:0]={1}", "{1}"), "{1}");
    assert_eq!(pick("array_larger", "{1,NULL}", "{1,2}"), "{1,NULL}");
    assert_eq!(pick("array_smaller", "{1,2}", "{1,3}"), "{1,2}");
    assert_eq!(pick("array_smaller", "{1,3}", "{1,2}"), "{1,2}");
    assert_eq!(pick("array_smaller", "[0:0]={1}", "{1}"), "[0:0]={1}");
    assert_eq!(out(&of(INT2OID, "array_smaller")("{-3}", "{2}")), "{-3}");
}

#[test]
fn hashes() {
    let hash = |text: &str| int(run("hash_array", &[vectors(text)]));
    assert_eq!(hash("{1,2,3}"), Some(-325393530));
    assert_eq!(hash("{}"), Some(1));
    assert_eq!(hash("{NULL}"), Some(31));
    assert_eq!(hash("{{1,2},{3,4}}"), Some(1786625125));
    assert_eq!(hash("{1,NULL,3}"), Some(-1134681668));
    assert_eq!(hash("[5:6]={1,2}"), Some(-2087800271));
    assert_eq!(hash(r#"{"1 2 3",""}"#), Some(879018801));

    let extended = |text: &str, seed: i64| {
        datum::get_int64(&run(
            "hash_array_extended",
            &[vectors(text), datum::int64(seed)],
        ))
    };
    assert_eq!(extended("{1,2,3}", 0), -8286617039739886714);
    assert_eq!(extended("{1,2,3}", 1), -2630836081351614999);
    assert_eq!(extended("{}", 5), 1);
    assert_eq!(extended("{NULL,7}", -1), 5874088688735561906);
    assert_eq!(extended(r#"{"1 2 3",""}"#, 99), -1030955843686390338);
}

// The hash functions of the elements are `hashint4`, `hashint2`, `hashoid`
// and their extended forms.
#[test]
fn hashes_of_integers() {
    let hash = |text: &str, element_type: Oid| int(run("hash_array", &[array(text, element_type)]));
    assert_eq!(hash("{1,2,3}", INT4OID), Some(-325393530));
    assert_eq!(hash("{}", INT4OID), Some(1));
    assert_eq!(hash("{NULL}", INT4OID), Some(31));
    assert_eq!(hash("{{1,2},{3,4}}", INT4OID), Some(1786625125));
    assert_eq!(hash("{1,NULL,3}", INT4OID), Some(-1134681668));
    assert_eq!(hash("[5:6]={1,2}", INT4OID), Some(-2087800271));
    assert_eq!(hash("{-1,2147483647}", INT4OID), Some(-1023493686));
    assert_eq!(hash("{1,2,3}", INT2OID), Some(-325393530));
    assert_eq!(hash("{-32768,32767}", INT2OID), Some(-1297096075));
    assert_eq!(hash("{1,2,3}", OIDOID), Some(-325393530));
    assert_eq!(hash("{4294967295}", OIDOID), Some(385747305));

    let extended = |text: &str, element_type: Oid, seed: i64| {
        datum::get_int64(&run(
            "hash_array_extended",
            &[array(text, element_type), datum::int64(seed)],
        ))
    };
    assert_eq!(extended("{1,2,3}", INT4OID, 0), -8286617039739886714);
    assert_eq!(extended("{1,2,3}", INT4OID, 1), -2630836081351614999);
    assert_eq!(extended("{}", INT4OID, 5), 1);
    assert_eq!(extended("{NULL,7}", INT4OID, -1), 5874088688735561906);
    assert_eq!(extended("{1,2,3}", INT2OID, 99), -1022417793153253952);
    assert_eq!(extended("{4294967295,0}", OIDOID, 7), -3368901657871809087);
}

// `'{"(1,2)"}'::point[]` in each function. `point` has no operator class.
#[test]
fn a_type_with_no_operator_class() {
    let points = || construct_array(&[datum::bytea(vec![0; 16])], POINTOID).unwrap();
    let undefined = |what: &str| ("42883", format!("could not identify {what} for type point"));
    assert_eq!(
        error(call("array_eq", &[points(), points()])),
        undefined("an equality operator")
    );
    assert_eq!(
        error(call("array_lt", &[points(), points()])),
        undefined("a comparison function")
    );
    assert_eq!(
        error(call("btarraycmp", &[points(), points()])),
        undefined("a comparison function")
    );
    assert_eq!(
        error(call("hash_array", &[points()])),
        undefined("a hash function")
    );
    assert_eq!(
        error(call("hash_array_extended", &[points(), datum::int64(0)])),
        undefined("an extended hash function")
    );
}

// The parser of PostgreSQL gives both arrays one type, so no statement
// reaches this error. The text is that of arrayfuncs.c.
#[test]
fn arrays_of_two_element_types() {
    let different = (
        "42804",
        "cannot compare arrays of different element types".to_string(),
    );
    let args = [ints("{1}"), array("{1}", INT2OID)];
    for symbol in ["array_eq", "array_lt", "arraycontains", "arrayoverlap"] {
        assert_eq!(error(call(symbol, &args)), different, "{symbol}");
    }
}

/// The first built-in type for which `function` gives a function that
/// has no port, or None when each type's function has a port.
pub(in crate::functions) fn type_with_no_port(function: impl Fn(Oid) -> Oid) -> Option<Oid> {
    turso_pg_catalog::PG_TYPE
        .iter()
        // An array type has the functions of arrays, which have ports.
        .filter(|row| row.typtype == 'b' && row.typelem == INVALID_OID)
        .map(|row| row.oid)
        .find(|type_id| {
            let function = function(*type_id);
            function != INVALID_OID && crate::functions::implementation(function).is_none()
        })
}

// Not from PostgreSQL, where each built-in function exists. An array
// function does not hide the error of an element function with no port.
// Each check uses a type whose function has no port, and checks nothing
// when each built-in type has the port.
#[test]
fn the_error_of_an_element_function_with_no_port_passes_through() {
    // The function with no port is never called, so the form of the
    // element does not matter.
    let array_of = |element_type: Oid| construct_array(&[i(1)], element_type).unwrap();
    let cache = |type_id: Oid| lookup_type_cache(&FixedSession::default(), type_id).unwrap();
    if let Some(element_type) = type_with_no_port(|type_id| cache(type_id).cmp_proc) {
        let args = [array_of(element_type), array_of(element_type)];
        assert_eq!(error(call("array_lt", &args)).0, "0A000");
        assert_eq!(error(call("btarraycmp", &args)).0, "0A000");
    }
    if let Some(element_type) = type_with_no_port(|type_id| cache(type_id).hash_proc) {
        let args = [array_of(element_type)];
        assert_eq!(error(call("hash_array", &args)).0, "0A000");
        // No function is called for a NULL element.
        let nulls = construct_md_array(&[Value::Null], &[1], &[1], element_type).unwrap();
        assert_eq!(int(run("hash_array", &[nulls])), Some(31));
    }
    let send = |type_id: Oid| {
        get_type_io_data(&FixedSession::default(), type_id, IOFuncSelector::Send)
            .unwrap()
            .func
    };
    if let Some(element_type) = type_with_no_port(send) {
        let args = [array_of(element_type)];
        assert_eq!(error(call("array_send", &args)).0, "0A000");
    }
    let receive = |type_id: Oid| {
        get_type_binary_input_info(&FixedSession::default(), type_id)
            .map_or(INVALID_OID, |(typreceive, _)| typreceive)
    };
    if let Some(element_type) = type_with_no_port(receive) {
        // One dimension with one element of four bytes.
        let digits = format!("0000000100000000{element_type:08x}00000001000000010000000400000001");
        assert_eq!(error(recv(&digits, element_type)).0, "0A000");
    }
}

#[test]
fn containment() {
    let holds = |symbol: &str, a: &str, b: &str| boolean(run(symbol, &[ints(a), ints(b)]));
    assert!(holds("arraycontains", "{1,2,3}", "{2}"));
    assert!(!holds("arraycontains", "{1,2}", "{1,3}"));
    assert!(!holds("arraycontains", "{1,NULL}", "{NULL}"));
    assert!(holds("arraycontains", "{}", "{}"));
    assert!(holds("arraycontains", "{1}", "{}"));
    assert!(!holds("arraycontains", "{}", "{1}"));
    assert!(holds("arraycontains", "{{1,2},{3,4}}", "{4,1}"));
    assert!(holds("arraycontains", "{1,2,2}", "{2,2,2}"));

    assert!(holds("arraycontained", "{1,2}", "{2,1,3}"));
    assert!(!holds("arraycontained", "{1,4}", "{2,1,3}"));
    assert!(holds("arraycontained", "{}", "{1}"));
    assert!(!holds("arraycontained", "{NULL}", "{NULL,1}"));

    assert!(holds("arrayoverlap", "{1,2}", "{2,3}"));
    assert!(!holds("arrayoverlap", "{1}", "{2}"));
    assert!(!holds("arrayoverlap", "{NULL}", "{NULL}"));
    assert!(!holds("arrayoverlap", "{}", "{}"));
    assert!(holds("arrayoverlap", "{1,NULL}", "{NULL,1}"));

    let holds = |symbol: &str, a: &str, b: &str| boolean(run(symbol, &[vectors(a), vectors(b)]));
    assert!(holds("arraycontains", r#"{"1 2",3}"#, "{3}"));
    assert!(!holds("arrayoverlap", r#"{"1 2",3}"#, "{4,5}"));
}

#[test]
fn subscripts_of_a_dimension() {
    let subscripts = |symbol: &str, args: &[Value]| -> Vec<i32> {
        run_set(symbol, args)
            .into_iter()
            .map(|row| datum::get_int32(&row[0]))
            .collect()
    };
    let nodir = |text: &str, dimension: i32| {
        subscripts("generate_subscripts_nodir", &[ints(text), i(dimension)])
    };
    assert_eq!(nodir("[2:4]={1,2,3}", 1), [2, 3, 4]);
    assert_eq!(nodir("{{1,2,3},{4,5,6}}", 2), [1, 2, 3]);
    assert_eq!(nodir("{{1,2,3},{4,5,6}}", 3), [0; 0]);
    assert_eq!(nodir("{}", 1), [0; 0]);
    assert_eq!(nodir("{1}", 0), [0; 0]);
    let reverse = |text: &str, reverse: bool| {
        subscripts(
            "generate_subscripts",
            &[ints(text), i(1), datum::bool(reverse)],
        )
    };
    assert_eq!(reverse("[2:4]={1,2,3}", true), [4, 3, 2]);
    assert_eq!(reverse("{1,2}", false), [1, 2]);
}

/// `array_fill(value, dims)` or `array_fill(value, dims, lbs)` with a value
/// of the type `element_type`.
fn fill(args: &[Value], element_type: Oid) -> Result<Value> {
    let symbol = match args.len() {
        2 => "array_fill",
        _ => "array_fill_with_lower_bounds",
    };
    let site = Site {
        arg_types: [element_type, INT4ARRAYOID, INT4ARRAYOID][..args.len()].to_vec(),
        ..Site::DIRECT
    };
    oid_function_call(row_of(symbol).oid, &site, &FixedSession::default(), args)
}

#[test]
fn array_fill() {
    let fill4 = |args: &[Value]| fill(args, INT4OID);
    let filled = |args: &[Value]| out(&fill4(args).unwrap());
    assert_eq!(filled(&[i(7), ints("{3}")]), "{7,7,7}");
    assert_eq!(
        filled(&[i(7), ints("{2,2}"), ints("{0,5}")]),
        "[0:1][5:6]={{7,7},{7,7}}"
    );
    assert_eq!(filled(&[Value::Null, ints("{2}")]), "{NULL,NULL}");
    assert_eq!(filled(&[i(7), ints("{0}")]), "{}");
    assert_eq!(filled(&[i(7), ints("{}")]), "{}");
    assert_eq!(filled(&[i(7), ints("{2,0}")]), "{}");
    assert_eq!(filled(&[i(7), ints("{}"), ints("{}")]), "{}");
    assert_eq!(
        filled(&[i(1), ints("{1}"), ints("{2147483646}")]),
        "[2147483646:2147483646]={1}"
    );
    let int2s = fill(&[i(7), ints("{2}")], INT2OID).unwrap();
    assert_eq!(out(&int2s), "{7,7}");
    assert_eq!(ArrayType::from_datum(&int2s).elemtype(), INT2OID);
    // `array_send(array_fill(null::int4, array[2]))` has the flag 1.
    assert!(hasnull(&fill4(&[Value::Null, ints("{2}")]).unwrap()));
    assert!(!hasnull(&fill4(&[i(7), ints("{2}")]).unwrap()));

    let null_array = (
        "22004".to_string(),
        "dimension array or low bound array cannot be null".to_string(),
        None,
    );
    assert_eq!(report(fill4(&[i(7), Value::Null])), null_array);
    assert_eq!(report(fill4(&[i(7), ints("{1}"), Value::Null])), null_array);
    let wrong_number = |detail: &str| {
        (
            "2202E".to_string(),
            "wrong number of array subscripts".to_string(),
            Some(detail.to_string()),
        )
    };
    const ONE_DIMENSION: &str = "Dimension array must be one dimensional.";
    const SIZES: &str = "Low bound array has different size than dimensions array.";
    assert_eq!(
        report(fill4(&[i(7), ints("{{1,2}}")])),
        wrong_number(ONE_DIMENSION)
    );
    assert_eq!(
        report(fill4(&[i(7), ints("{1}"), ints("{{1}}")])),
        wrong_number(ONE_DIMENSION)
    );
    assert_eq!(
        report(fill4(&[i(7), ints("{1}"), ints("{1,2}")])),
        wrong_number(SIZES)
    );
    assert_eq!(
        report(fill4(&[i(7), ints("{2}"), ints("{}")])),
        wrong_number(SIZES)
    );
    let null_value = ("22004", "dimension values cannot be null".to_string());
    assert_eq!(error(fill4(&[i(7), ints("{1,NULL}")])), null_value);
    assert_eq!(
        error(fill4(&[i(7), ints("{1}"), ints("{NULL}")])),
        null_value
    );
    assert_eq!(
        error(fill4(&[i(7), ints("{1,1,1,1,1,1,1}")])),
        (
            "54000",
            "number of array dimensions (7) exceeds the maximum allowed (6)".to_string()
        )
    );
    assert_eq!(error(fill4(&[i(7), ints("{-1}")])), size_exceeded());
    assert_eq!(
        error(fill4(&[i(7), ints("{65536,65536}")])),
        size_exceeded()
    );
    assert_eq!(
        error(fill4(&[i(7), ints("{1}"), ints("{2147483647}")])),
        (
            "54000",
            "array lower bound is too large: 2147483647".to_string()
        )
    );
    assert_eq!(
        error(fill4(&[i(1), ints("{2}"), ints("{2147483646}")])),
        (
            "54000",
            "array lower bound is too large: 2147483646".to_string()
        )
    );
}

#[test]
fn unnest() {
    let unnest = |text: &str| -> Vec<Option<i32>> {
        run_set("array_unnest", &[ints(text)])
            .into_iter()
            .map(|mut row| int(row.remove(0)))
            .collect()
    };
    assert_eq!(unnest("{1,NULL,3}"), [Some(1), None, Some(3)]);
    assert_eq!(
        unnest("{{1,2},{3,4}}"),
        [Some(1), Some(2), Some(3), Some(4)]
    );
    assert_eq!(unnest("{}"), []);
    assert_eq!(unnest("[5:6]={8,9}"), [Some(8), Some(9)]);
}

#[test]
fn remove_and_replace() {
    let remove = |text: &str, search: Value| out(&run("array_remove", &[ints(text), search]));
    assert_eq!(remove("{1,2,1,NULL}", i(1)), "{2,NULL}");
    assert_eq!(remove("{1,2,NULL}", Value::Null), "{1,2}");
    assert_eq!(remove("{1,1}", i(1)), "{}");
    assert_eq!(remove("{}", i(1)), "{}");
    assert_eq!(remove("[5:7]={1,2,1}", i(1)), "[5:5]={2}");
    assert_eq!(remove("{1,2}", i(5)), "{1,2}");
    assert_eq!(remove("[5:7]={1,2,1}", i(9)), "[5:7]={1,2,1}");
    assert_eq!(remove("{1,2,3}", i(2)), "{1,3}");
    assert_eq!(run("array_remove", &[Value::Null, i(1)]), Value::Null);
    assert_eq!(
        error(call("array_remove", &[ints("{{1,2}}"), i(1)])),
        (
            "0A000",
            "removing elements from multidimensional arrays is not supported".to_string()
        )
    );

    let replace = |text: &str, search: Value, replace: Value| {
        out(&run("array_replace", &[ints(text), search, replace]))
    };
    assert_eq!(replace("{1,2,1}", i(1), i(9)), "{9,2,9}");
    assert_eq!(replace("{1,NULL}", Value::Null, i(0)), "{1,0}");
    assert_eq!(replace("{1,2}", i(1), Value::Null), "{NULL,2}");
    assert_eq!(replace("{{1,2},{1,1}}", i(1), i(0)), "{{0,2},{0,0}}");
    assert_eq!(replace("{1,2}", i(5), i(0)), "{1,2}");
    assert_eq!(replace("[5:6]={1,2}", i(1), i(0)), "[5:6]={0,2}");
    assert_eq!(replace("{}", i(1), i(2)), "{}");
    assert_eq!(replace("{NULL,1}", Value::Null, Value::Null), "{NULL,1}");
    assert_eq!(
        run("array_replace", &[Value::Null, i(1), i(2)]),
        Value::Null
    );

    // The null bitmap of the results, which array_send shows.
    let nulls = ints("{1,NULL,3}");
    assert!(!hasnull(&run(
        "array_remove",
        &[nulls.clone(), Value::Null]
    )));
    assert!(!hasnull(&run(
        "array_replace",
        &[nulls.clone(), Value::Null, i(2)]
    )));
    assert!(hasnull(&run("array_replace", &[nulls, i(1), i(2)])));
    // `('{1,NULL,3,4}'::int4[])[3:4]` has a null bitmap and no NULL. An
    // array that does not change keeps the bitmap.
    let slice = slice_of(&ints("{1,NULL,3,4}"), &[(Some(3), Some(4))]).unwrap();
    assert!(hasnull(&slice));
    assert!(hasnull(&run("array_replace", &[slice.clone(), i(9), i(3)])));
    assert!(!hasnull(&run(
        "array_replace",
        &[slice.clone(), i(3), i(9)]
    )));
    assert!(!hasnull(&run("array_remove", &[slice, i(3)])));

    let vectors_out = |symbol: &str, args: &[Value]| out(&run(symbol, args));
    let array = vectors(r#"{"1 2","3","1 2"}"#);
    assert_eq!(
        vectors_out("array_remove", &[array.clone(), oidvector("1 2")]),
        "{3}"
    );
    assert_eq!(
        vectors_out("array_replace", &[array, oidvector("1 2"), oidvector("7")]),
        "{7,3,7}"
    );
}

#[test]
fn width_bucket() {
    let floats = |values: &[f64]| {
        let values: Vec<Value> = values.iter().map(|value| datum::float8(*value)).collect();
        construct_md_array(&values, &[values.len() as i32], &[1], FLOAT8OID).unwrap()
    };
    let bucket = |operand: f64, thresholds: &[f64]| {
        int(run(
            "width_bucket_array",
            &[datum::float8(operand), floats(thresholds)],
        ))
    };
    assert_eq!(bucket(5.0, &[1.0, 5.0, 10.0]), Some(2));
    assert_eq!(bucket(0.5, &[1.0, 5.0, 10.0]), Some(0));
    assert_eq!(bucket(100.0, &[1.0, 5.0, 10.0]), Some(3));
    assert_eq!(bucket(f64::NAN, &[1.0, 2.0]), Some(2));
    assert_eq!(bucket(3.0, &[1.0, 2.0, f64::NAN]), Some(2));
    assert_eq!(bucket(3.0, &[]), Some(0));
    assert_eq!(bucket(1.0, &[1.0]), Some(1));
    assert_eq!(bucket(f64::INFINITY, &[1.0, f64::INFINITY]), Some(2));
    let values: Vec<Value> = [1.0, 5.0, 10.0, 20.0].map(datum::float8).to_vec();
    let two_dimensions = construct_md_array(&values, &[2, 2], &[1, 1], FLOAT8OID).unwrap();
    let one_dimension = (
        "2202E",
        "thresholds must be one-dimensional array".to_string(),
    );
    assert_eq!(
        error(call(
            "width_bucket_array",
            &[datum::float8(5.0), two_dimensions]
        )),
        one_dimension
    );

    // The path of a type that is not float8 calls the comparison function.
    let bucket = |operand: &str, thresholds: &str| {
        call(
            "width_bucket_array",
            &[oidvector(operand), vectors(thresholds)],
        )
    };
    let bucket_of = |operand: &str, thresholds: &str| int(bucket(operand, thresholds).unwrap());
    assert_eq!(bucket_of("5", "{1,5,10}"), Some(2));
    assert_eq!(bucket_of("0", "{1,5,10}"), Some(0));
    assert_eq!(bucket_of("100", "{1,5,10}"), Some(3));
    assert_eq!(bucket_of("3", "{}"), Some(0));
    assert_eq!(bucket_of("7", "{1,5,10,20,30}"), Some(2));
    assert_eq!(bucket_of("1 1", "{1,5,10}"), Some(3));
    // The comparison functions are `btint4cmp`, `btint2cmp` and `btoidcmp`.
    let bucket_in = |element_type: Oid, operand: i32, thresholds: &str| {
        call(
            "width_bucket_array",
            &[i(operand), array(thresholds, element_type)],
        )
    };
    let bucket_of_int =
        |operand: i32, thresholds: &str| int(bucket_in(INT4OID, operand, thresholds).unwrap());
    assert_eq!(bucket_of_int(5, "{1,5,10}"), Some(2));
    assert_eq!(bucket_of_int(0, "{1,5,10}"), Some(0));
    assert_eq!(bucket_of_int(100, "{1,5,10}"), Some(3));
    assert_eq!(bucket_of_int(3, "{}"), Some(0));
    assert_eq!(bucket_of_int(7, "{1,5,10,20,30}"), Some(2));
    assert_eq!(bucket_of_int(-7, "{-10,-5,0}"), Some(1));
    assert_eq!(int(bucket_in(INT2OID, 5, "{1,5,10}").unwrap()), Some(2));
    assert_eq!(int(bucket_in(OIDOID, 9, "{1,5,10}").unwrap()), Some(2));
    assert_eq!(
        error(bucket_in(INT4OID, 5, "{{1,5},{10,20}}")),
        one_dimension
    );
    assert_eq!(
        error(bucket_in(INT4OID, 5, "{1,NULL,10}")),
        (
            "22004",
            "thresholds array must not contain NULLs".to_string()
        )
    );
    assert_eq!(error(bucket("5", "{{1,5},{10,20}}")), one_dimension);
    assert_eq!(
        error(bucket("5", "{1,NULL,10}")),
        (
            "22004",
            "thresholds array must not contain NULLs".to_string()
        )
    );
}

#[test]
fn trim_array() {
    let trim = |text: &str, n: i32| call("trim_array", &[ints(text), i(n)]);
    let trimmed = |text: &str, n: i32| out(&trim(text, n).unwrap());
    assert_eq!(trimmed("{1,2,3}", 1), "{1,2}");
    assert_eq!(trimmed("{1,2,3}", 3), "{}");
    assert_eq!(trimmed("{1,2,3}", 0), "{1,2,3}");
    assert_eq!(trimmed("[5:7]={1,2,3}", 1), "{1,2}");
    assert_eq!(trimmed("[5:7]={1,2,3}", 0), "{1,2,3}");
    assert_eq!(trimmed("{{1,2},{3,4}}", 1), "{{1,2}}");
    assert_eq!(trimmed("{}", 0), "{}");
    assert_eq!(trimmed("{1,NULL,3}", 1), "{1,NULL}");
    // `array_send(trim_array('{1,NULL,3}'::int4[], 2))` has the flag 1.
    assert!(hasnull(&trim("{1,NULL,3}", 2).unwrap()));
    let between = |most: i32| {
        (
            "2202E",
            format!("number of elements to trim must be between 0 and {most}"),
        )
    };
    assert_eq!(error(trim("{1,2,3}", 4)), between(3));
    assert_eq!(error(trim("{1,2,3}", -1)), between(3));
    assert_eq!(error(trim("{}", 1)), between(0));
}

#[test]
fn array_send() {
    let send = |array: Value| hex(&run("array_send", &[array]));
    assert_eq!(send(ints("{}")), "\\x000000000000000000000017");
    assert_eq!(
        send(ints("{NULL,NULL}")),
        "\\x0000000100000001000000170000000200000001ffffffffffffffff"
    );
    assert_eq!(
        send(ints("[5:5][-1:0]={{NULL,NULL}}")),
        "\\x000000020000000100000017000000010000000500000002ffffffffffffffffffffffff"
    );
    // The send functions of the elements are `int4send`, `int2send`,
    // `oidsend` and `oidvectorsend`.
    assert_eq!(
        send(ints("{1,2,3}")),
        "\\x00000001000000000000001700000003000000010000000400000001000000040000000200000004\
         00000003"
    );
    assert_eq!(
        send(ints("{1,NULL,-3}")),
        "\\x00000001000000010000001700000003000000010000000400000001ffffffff00000004fffffffd"
    );
    assert_eq!(
        send(ints("[0:1][5:5]={{7},{8}}")),
        "\\x00000002000000000000001700000002000000000000000100000005000000040000000700000004\
         00000008"
    );
    assert_eq!(
        send(array("{1,-2}", INT2OID)),
        "\\x000000010000000000000015000000020000000100000002000100000002fffe"
    );
    assert_eq!(
        send(array("{4294967295,0}", OIDOID)),
        "\\x00000001000000000000001a000000020000000100000004ffffffff0000000400000000"
    );
    assert_eq!(
        send(vectors(r#"{"1 2",NULL,"3"}"#)),
        "\\x00000001000000010000001e00000003000000010000002400000001000000000000001a00000002\
         0000000000000004000000010000000400000002ffffffff0000001c00000001000000000000001a\
         00000001000000000000000400000003"
    );
    assert_eq!(
        send(vectors(r#"{"",NULL,""}"#)),
        "\\x00000001000000010000001e00000003000000010000001400000001000000000000001a\
         0000000000000000ffffffff0000001400000001000000000000001a0000000000000000"
    );
    assert_eq!(
        send(array(r#"{""}"#, INT2VECTOROID)),
        "\\x000000010000000000000016000000010000000100000014000000010000000000000015\
         0000000000000000"
    );
}

/// `array_recv` on the bytes with the hexadecimal digits `digits`, for a
/// column of the type `element_type[]`.
fn recv(digits: &str, element_type: Oid) -> Result<Value> {
    call(
        "array_recv",
        &[unhex(digits), datum::oid(element_type), datum::int32(-1)],
    )
}

// `COPY ... FROM ... (FORMAT binary)` of a file with these bytes as the one
// field, into a column `int4[]` or `oidvector[]`.
#[test]
fn array_recv() {
    let received = |digits: &str| {
        let array = recv(digits, INT4OID).unwrap();
        assert_eq!(ArrayType::from_datum(&array).elemtype(), INT4OID);
        (out(&array), hasnull(&array))
    };
    // The flag of the bytes does not decide the null bitmap.
    assert_eq!(
        received("0000000100000000000000170000000200000001ffffffffffffffff"),
        ("{NULL,NULL}".to_string(), true)
    );
    assert_eq!(
        received("000000020000000100000017000000010000000500000002ffffffffffffffffffffffff"),
        ("[5:5][-1:0]={{NULL,NULL}}".to_string(), true)
    );
    // No element gives the array with no dimension.
    for digits in [
        "0000000100000000000000170000000000000005",
        "00000002000000000000001700000003000000010000000000000001",
        "000000000000000000000017",
    ] {
        let array = recv(digits, INT4OID).unwrap();
        assert_eq!(out(&array), "{}");
        assert_eq!(ArrayType::from_datum(&array).ndim(), 0);
    }
    // An element type that is not built in is not compared.
    assert_eq!(
        received("00000001000000000001869f0000000100000001ffffffff"),
        ("{NULL}".to_string(), true)
    );

    let invalid = |digits: &str| error(recv(digits, INT4OID));
    assert_eq!(
        invalid("ffffffff0000000000000017"),
        ("22P03", "invalid number of dimensions: -1".to_string())
    );
    assert_eq!(
        invalid(
            "0000000700000000000000170000000100000001000000010000000100000001000000010000\
             0001000000010000000100000001000000010000000100000001000000010000000400000001"
        ),
        (
            "54000",
            "number of array dimensions (7) exceeds the maximum allowed (6)".to_string()
        )
    );
    let flags = ("22P03", "invalid array flags".to_string());
    assert_eq!(
        invalid("00000001000000020000001700000001000000010000000400000001"),
        flags
    );
    assert_eq!(
        invalid("00000001ffffffff0000001700000001000000010000000400000001"),
        flags
    );
    let other_type = |oid: u32, name: &str| {
        (
            "42804",
            format!(
                "binary data has array element type {oid} ({name}) instead of expected 23 (integer)"
            ),
        )
    };
    assert_eq!(
        invalid("00000001000000000000001900000001000000010000000400000001"),
        other_type(25, "text")
    );
    assert_eq!(
        invalid("00000001000000000000270f00000001000000010000000400000001"),
        other_type(9999, "???")
    );
    assert_eq!(
        invalid("00000001000000000000000000000001000000010000000400000001"),
        other_type(0, "-")
    );
    let short = ("08P01", "insufficient data left in message".to_string());
    assert_eq!(invalid(""), short);
    assert_eq!(invalid("00000001"), short);
    assert_eq!(invalid("0000000100000000"), short);
    assert_eq!(invalid("00000001000000000000001700000001"), short);
    assert_eq!(
        invalid("000000010000000000000017000000027fffffff00000004000000010000000400000001"),
        (
            "54000",
            "array lower bound is too large: 2147483647".to_string()
        )
    );
    assert_eq!(
        invalid("000000010000000000000017ffffffff00000001"),
        size_exceeded()
    );
    assert_eq!(
        invalid("00000002000000000000001700010000000000010001000000000001"),
        size_exceeded()
    );
    let length = ("22P03", "insufficient data left in message".to_string());
    assert_eq!(
        invalid("0000000100000000000000170000000100000001fffffffe"),
        length
    );
    assert_eq!(
        invalid("000000010000000000000017000000010000000100000064616263"),
        length
    );
    // The receive function of the elements is `int4recv`.
    assert_eq!(
        received(
            "00000001000000000000001700000003000000010000000400000001000000040000000200000004\
             00000003"
        ),
        ("{1,2,3}".to_string(), false)
    );
    assert_eq!(
        received(
            "00000001000000010000001700000003000000010000000400000001ffffffff00000004fffffffd"
        ),
        ("{1,NULL,-3}".to_string(), true)
    );
    assert_eq!(
        received(
            "00000002000000000000001700000002000000000000000100000005000000040000000700000004\
             00000008"
        ),
        ("[0:1][5:5]={{7},{8}}".to_string(), false)
    );
    // The flag of the bytes says that a NULL is there, and none is.
    assert_eq!(
        received("00000001000000010000001700000001000000010000000400000001"),
        ("{1}".to_string(), false)
    );
    // An element type that is not built in is not compared.
    assert_eq!(
        received("00000001000000000001869f00000001000000010000000400000001"),
        ("{1}".to_string(), false)
    );
    assert_eq!(
        invalid("00000001000000000000001700000002000000010000000400000001"),
        short
    );
    assert_eq!(
        invalid("00000001000000000000001700000001000000010000000100"),
        short
    );

    // `int2recv` and `oidrecv`.
    let int2s = |digits: &str| recv(digits, INT2OID);
    let array = int2s("000000010000000000000015000000020000000100000002000100000002fffe").unwrap();
    assert_eq!(out(&array), "{1,-2}");
    assert_eq!(
        error(int2s("0000000100000000000000150000000100000001000000017f")),
        short
    );
    let oids = |digits: &str| recv(digits, OIDOID);
    let array =
        oids("00000001000000000000001a000000020000000100000004ffffffff0000000400000000").unwrap();
    assert_eq!(out(&array), "{4294967295,0}");
    assert_eq!(
        error(oids("00000001000000000000001a0000000100000001000000020001")),
        short
    );

    let vectors = |digits: &str| recv(digits, OIDVECTOROID);
    let array = vectors("00000001000000000000001e0000000200000003ffffffffffffffff").unwrap();
    assert_eq!(out(&array), "[3:4]={NULL,NULL}");
    let array = vectors(
        "00000001000000000000001e00000002000000010000002400000001000000000000001a00000002\
         0000000000000004000000010000000400000002ffffffff",
    )
    .unwrap();
    assert_eq!(out(&array), r#"{"1 2",NULL}"#);
    let invalid_vector = ("22P03", "invalid oidvector data".to_string());
    // A vector with the lower bound 1, a vector of two dimensions.
    assert_eq!(
        error(vectors(
            "00000001000000000000001e00000001000000010000001c00000001000000000000001a00000001\
             000000010000000400000001"
        )),
        invalid_vector
    );
    assert_eq!(
        error(vectors(
            "00000001000000000000001e00000001000000010000002400000002000000000000001a00000001\
             0000000000000001000000000000000400000001"
        )),
        invalid_vector
    );
    // The bytes of an empty vector do not give a vector: array_recv makes
    // an array with no dimension from them.
    assert_eq!(
        error(vectors(
            "00000001000000000000001e00000001000000010000001400000001000000000000001a\
             0000000000000000"
        )),
        invalid_vector
    );
    assert_eq!(
        error(vectors(
            "00000001000000000000001e00000001000000010000000c00000000000000000000001a"
        )),
        invalid_vector
    );
    assert_eq!(
        error(vectors(
            "00000001000000000000001e00000001000000010000001800000001000000000000001a\
             0000000100000000ffffffff"
        )),
        invalid_vector
    );
    assert_eq!(
        error(vectors(
            "00000001000000000000001e00000001000000010000001c0000000100000000000000170000\
             0001000000000000000400000001"
        )),
        (
            "42804",
            "binary data has array element type 23 (integer) instead of expected 26 (oid)"
                .to_string()
        )
    );
}

#[test]
fn vector_recv_and_send() {
    let send = |symbol: &str, vector: Value| hex(&run(symbol, &[vector]));
    assert_eq!(
        send("oidvectorsend", oidvector("")),
        "\\x00000001000000000000001a0000000000000000"
    );
    let int2vector = |text: &str| run("int2vectorin", &[datum::cstring(text)]);
    assert_eq!(
        send("int2vectorsend", int2vector("")),
        "\\x0000000100000000000000150000000000000000"
    );
    assert_eq!(
        send("oidvectorsend", oidvector("1")),
        "\\x00000001000000000000001a00000001000000000000000400000001"
    );
    assert_eq!(
        send("oidvectorsend", oidvector("1 2 4294967295")),
        "\\x00000001000000000000001a00000003000000000000000400000001000000040000000200000004\
         ffffffff"
    );
    assert_eq!(
        send("int2vectorsend", int2vector("1 -2")),
        "\\x000000010000000000000015000000020000000000000002000100000002fffe"
    );

    let received = |recv: &str, out: &str, digits: &str| {
        let vector = run(recv, &[unhex(digits)]);
        datum::get_text(&run(out, &[vector])).to_string()
    };
    assert_eq!(
        received(
            "oidvectorrecv",
            "oidvectorout",
            "00000001000000000000001a000000020000000000000004000000010000000400000002"
        ),
        "1 2"
    );
    assert_eq!(
        received(
            "oidvectorrecv",
            "oidvectorout",
            "00000001000000000000001a00000003000000000000000400000001000000040000000200000004\
             ffffffff"
        ),
        "1 2 4294967295"
    );
    assert_eq!(
        received(
            "int2vectorrecv",
            "int2vectorout",
            "000000010000000000000015000000020000000000000002000100000002fffe"
        ),
        "1 -2"
    );

    let recv = |symbol: &str, digits: &str| error(call(symbol, &[unhex(digits)]));
    assert_eq!(
        recv("oidvectorrecv", "00000001000000000000001a0000000000000000"),
        ("22P03", "invalid oidvector data".to_string())
    );
    assert_eq!(
        recv("int2vectorrecv", "0000000100000000000000150000000000000000"),
        ("22P03", "invalid int2vector data".to_string())
    );
    assert_eq!(
        recv(
            "int2vectorrecv",
            "00000001000000000000001700000001000000000000000400000001"
        ),
        (
            "42804",
            "binary data has array element type 23 (integer) instead of expected 21 (smallint)"
                .to_string()
        )
    );
    assert_eq!(
        recv(
            "int2vectorrecv",
            "0000000100000000000000150000000100000001000000020001"
        ),
        ("22P03", "invalid int2vector data".to_string())
    );
    assert_eq!(
        recv(
            "oidvectorrecv",
            "00000001000000000000001a00000001000000000000000100"
        ),
        ("08P01", "insufficient data left in message".to_string())
    );
}

#[test]
fn int2vector() {
    let input = |text: &str| call("int2vectorin", &[datum::cstring(text)]);
    let output = |text: &str| {
        let vector = input(text).unwrap();
        datum::get_text(&run("int2vectorout", &[vector])).to_string()
    };
    assert_eq!(output("1 2 3"), "1 2 3");
    assert_eq!(output(""), "");
    assert_eq!(output("  -5   7 "), "-5 7");
    assert_eq!(output("32767 -32768"), "32767 -32768");
    assert_eq!(output("+4"), "4");

    let invalid = |text: &str, shown: &str| {
        assert_eq!(
            error(input(text)),
            (
                "22P02",
                format!("invalid input syntax for type smallint: \"{shown}\"")
            ),
            "{text}"
        );
    };
    invalid("1\t2\n3", "1\t2\n3");
    invalid("1 x", "x");
    invalid("1x 2", "1x 2");
    invalid("-", "-");
    invalid("1,2", "1,2");
    invalid("0x10", "0x10");
    let out_of_range = |text: &str, shown: &str| {
        assert_eq!(
            error(input(text)),
            (
                "22003",
                format!("value \"{shown}\" is out of range for type smallint")
            ),
            "{text}"
        );
    };
    out_of_range("40000", "40000");
    out_of_range("1 99999999999999999999999 2", "99999999999999999999999 2");

    // `select array_dims('1 2 3'::int2vector::int2[])`.
    let vector = input("1 2 3").unwrap();
    let vector = ArrayType::from_datum(&vector);
    assert_eq!((vector.dims(), vector.lbound()), (&[3][..], &[0][..]));
    assert_eq!(vector.elemtype(), INT2OID);
    assert!(!vector.hasnull());
}

#[test]
fn oidvector_in_and_out() {
    let input = |text: &str| call("oidvectorin", &[datum::cstring(text)]);
    let output = |text: &str| {
        let vector = input(text).unwrap();
        datum::get_text(&run("oidvectorout", &[vector])).to_string()
    };
    assert_eq!(output("1 2 3"), "1 2 3");
    assert_eq!(output(""), "");
    assert_eq!(output("  5   7 "), "5 7");
    assert_eq!(output("4294967295 0"), "4294967295 0");
    assert_eq!(output("-1"), "4294967295");
    assert_eq!(output("-2147483648"), "2147483648");
    assert_eq!(output("0x10 010 +3"), "16 8 3");
    assert_eq!(output("0X1f"), "31");
    assert_eq!(output("0b11"), "3");
    assert_eq!(output("1\t2\n3"), "1 2 3");
    assert_eq!(output("09"), "0 9");
    assert_eq!(output("18446744073709551615"), "4294967295");

    let invalid = |text: &str, shown: &str| {
        assert_eq!(
            error(input(text)),
            (
                "22P02",
                format!("invalid input syntax for type oid: \"{shown}\"")
            ),
            "{text}"
        );
    };
    invalid("1 x", "x");
    invalid("1x 2", "x 2");
    invalid("-", "-");
    invalid("1,2", ",2");
    invalid("0x", "x");
    let out_of_range = |text: &str| {
        assert_eq!(
            error(input(text)),
            (
                "22003",
                format!("value \"{text}\" is out of range for type oid")
            )
        );
    };
    out_of_range("4294967296");
    out_of_range("-2147483649");
    out_of_range("-4294967295");
    out_of_range("-4294967296");
    out_of_range("18446744073709551616");
    out_of_range("99999999999999999999999 2");

    // `select array_dims(''::oidvector::oid[])` is `[0:-1]`.
    let empty = input("").unwrap();
    assert_eq!(
        datum::get_text(&run("array_dims", &[empty.clone()])),
        "[0:-1]"
    );
    assert_eq!(int(run("array_ndims", &[empty])), Some(1));
}

#[test]
fn oidvector_order_and_hash() {
    let cmp = |symbol: &str, a: &str, b: &str| run(symbol, &[oidvector(a), oidvector(b)]);
    let holds = |symbol: &str, a: &str, b: &str| boolean(cmp(symbol, a, b));
    assert!(holds("oidvectoreq", "1 2", "1 2"));
    assert!(!holds("oidvectoreq", "1 2", "1 3"));
    assert!(holds("oidvectorne", "1 2", "1 3"));
    assert!(holds("oidvectorlt", "1 2", "1 3"));
    assert!(holds("oidvectorlt", "2", "1 3"));
    assert!(holds("oidvectorle", "1 3", "1 3"));
    assert!(!holds("oidvectorge", "1 3", "1 4"));
    assert!(holds("oidvectorgt", "1 3", "9"));
    assert!(holds("oidvectoreq", "", ""));
    assert!(holds("oidvectorgt", "4294967295", "1"));
    for (a, b, expected) in [
        ("1 2", "1 2", 0),
        ("1 2", "1 3", -1),
        ("1 3", "1 2", 1),
        ("1 2 3", "9", 2),
        ("9", "1 2 3", -2),
        ("", "", 0),
        ("", "1", -1),
        ("4294967295", "1", 1),
        ("1 2 3 4 5", "1", 4),
    ] {
        assert_eq!(int(cmp("btoidvectorcmp", a, b)), Some(expected), "{a} {b}");
    }

    let hash = |text: &str| int(run("hashoidvector", &[oidvector(text)]));
    assert_eq!(hash(""), Some(-1477818771));
    assert_eq!(hash("1"), Some(-1905060026));
    assert_eq!(hash("1 2"), Some(456323500));
    assert_eq!(hash("1 2 3"), Some(1738594973));
    assert_eq!(hash("1 2 3 4"), Some(-113751804));
    assert_eq!(hash("4294967295 0 7 8 9 10 11"), Some(2019352486));
    let extended = |text: &str, seed: i64| {
        datum::get_int64(&run(
            "hashoidvectorextended",
            &[oidvector(text), datum::int64(seed)],
        ))
    };
    assert_eq!(extended("", 0), -6939563903564495251);
    assert_eq!(extended("1", 0), -3670598878359251130);
    assert_eq!(extended("1 2", 0), 4561117610811519404);
    assert_eq!(extended("1 2 3", 1), 5472084770584206779);
    assert_eq!(extended("1 2 3 4", -1), 3895516634963234438);
    assert_eq!(
        extended("4294967295 0 7 8 9 10 11", 1234567890123),
        291318773658178038
    );
    assert_eq!(extended("", 5), -8122693617258832648);
}

// `select array_agg(x) from (values ('1 2'::oidvector), ('3 4')) v(x)` gives
// an array of two dimensions with the type oidvector, and its output fails.
// The same statement with int2vector gives the other message.
#[test]
fn an_array_that_is_not_a_vector() {
    let two_dimensions = construct_md_array(&[i(1), i(2)], &[1, 2], &[1, 0], 26).unwrap();
    let not_valid = ("42804", "array is not a valid oidvector".to_string());
    assert_eq!(
        error(call("oidvectorout", &[two_dimensions.clone()])),
        not_valid
    );
    assert_eq!(
        error(call(
            "oidvectoreq",
            &[two_dimensions.clone(), oidvector("1")]
        )),
        not_valid
    );
    assert_eq!(
        error(call("hashoidvector", &[two_dimensions.clone()])),
        not_valid
    );
    assert_eq!(
        error(call(
            "hashoidvectorextended",
            &[two_dimensions, datum::int64(0)]
        )),
        not_valid
    );
    let two_dimensions = construct_md_array(&[i(1), i(2)], &[1, 2], &[1, 0], INT2OID).unwrap();
    assert_eq!(
        error(call("int2vectorout", &[two_dimensions])),
        ("42804", "array is not a valid int2vector".to_string())
    );
}

#[test]
fn fetch_an_element() {
    let element = |text: &str, indx: &[i32]| {
        let array = ints(text);
        int(array_get_element(ArrayType::from_datum(&array), indx).to_value())
    };
    assert_eq!(element("{1,2,3}", &[1]), Some(1));
    assert_eq!(element("{1,2,3}", &[3]), Some(3));
    assert_eq!(element("{1,2,3}", &[0]), None);
    assert_eq!(element("{1,2,3}", &[4]), None);
    assert_eq!(element("{1,2,3}", &[1, 1]), None);
    assert_eq!(element("{}", &[1]), None);
    assert_eq!(element("[5:6]={8,9}", &[5]), Some(8));
    assert_eq!(element("[5:6]={8,9}", &[1]), None);
    assert_eq!(element("{1,NULL,3}", &[2]), None);
    assert_eq!(element("{{1,2,3},{4,5,6}}", &[2, 3]), Some(6));
    assert_eq!(element("{{1,2,3},{4,5,6}}", &[1, 1]), Some(1));
    assert_eq!(element("{{1,2,3},{4,5,6}}", &[2]), None);
    assert_eq!(element("{{1,2,3},{4,5,6}}", &[3, 1]), None);
    assert_eq!(element("{{1,2,3},{4,5,6}}", &[2, 0]), None);
    assert_eq!(element("[2:3][-1:0]={{1,2},{3,4}}", &[3, -1]), Some(3));
    assert_eq!(
        element("{{{1,2},{3,4}},{{5,6},{7,8}}}", &[2, 1, 2]),
        Some(6)
    );
}

/// The four slices of subscripts that `array_get_slice` and
/// `array_set_slice` take, from the bounds of `[lower:upper]` subscripts.
/// None is a bound that the statement does not give.
type Bounds = (Vec<i32>, Vec<i32>, Vec<bool>, Vec<bool>);

fn bounds(subscripts: &[(Option<i32>, Option<i32>)]) -> Bounds {
    let lower: Vec<_> = subscripts.iter().map(|(lower, _)| *lower).collect();
    let upper: Vec<_> = subscripts.iter().map(|(_, upper)| *upper).collect();
    (
        upper.iter().map(|bound| bound.unwrap_or(0)).collect(),
        lower.iter().map(|bound| bound.unwrap_or(0)).collect(),
        upper.iter().map(Option::is_some).collect(),
        lower.iter().map(Option::is_some).collect(),
    )
}

/// `array[lower:upper]...`.
pub(in crate::functions) fn slice_of(
    array: &Value,
    subscripts: &[(Option<i32>, Option<i32>)],
) -> Result<Value> {
    let (upper, lower, upper_provided, lower_provided) = bounds(subscripts);
    array_get_slice(
        ArrayType::from_datum(array),
        &upper,
        &lower,
        &upper_provided,
        &lower_provided,
    )
}

#[test]
fn fetch_a_slice() {
    let slice = |text: &str, subscripts: &[(Option<i32>, Option<i32>)]| {
        out(&slice_of(&ints(text), subscripts).unwrap())
    };
    let both = |lower: i32, upper: i32| (Some(lower), Some(upper));
    let five = "{1,2,3,4,5}";
    assert_eq!(slice(five, &[both(2, 4)]), "{2,3,4}");
    assert_eq!(slice(five, &[(None, Some(2))]), "{1,2}");
    assert_eq!(slice(five, &[(Some(4), None)]), "{4,5}");
    assert_eq!(slice(five, &[(None, None)]), "{1,2,3,4,5}");
    assert_eq!(slice(five, &[both(0, 9)]), "{1,2,3,4,5}");
    assert_eq!(slice(five, &[both(4, 2)]), "{}");
    assert_eq!(slice(five, &[both(7, 9)]), "{}");
    assert_eq!(slice(five, &[both(-3, 0)]), "{}");
    assert_eq!(slice(five, &[both(3, 3)]), "{3}");
    let from_five = "[5:9]={1,2,3,4,5}";
    assert_eq!(slice(from_five, &[both(6, 7)]), "{2,3}");
    assert_eq!(slice(from_five, &[(None, Some(6))]), "{1,2}");
    assert_eq!(slice(from_five, &[both(1, 2)]), "{}");
    assert_eq!(slice("{}", &[both(1, 2)]), "{}");
    assert_eq!(slice("{1,2,3}", &[both(1, 2), both(1, 1)]), "{}");
    assert_eq!(slice("{1,NULL,3}", &[both(2, 3)]), "{NULL,3}");
    let square = "{{1,2,3},{4,5,6},{7,8,9}}";
    assert_eq!(slice(square, &[both(2, 3), both(1, 2)]), "{{4,5},{7,8}}");
    assert_eq!(slice(square, &[both(2, 3)]), "{{4,5,6},{7,8,9}}");
    assert_eq!(slice(square, &[both(1, 1), both(3, 3)]), "{{3}}");
    assert_eq!(
        slice(square, &[(None, None), (Some(2), None)]),
        "{{2,3},{5,6},{8,9}}"
    );
    assert_eq!(slice(square, &[both(2, 1), both(1, 2)]), "{}");
    assert_eq!(slice(square, &[both(1, 2), both(1, 2), both(1, 1)]), "{}");
    assert_eq!(
        slice("[0:1][0:1]={{1,2},{3,4}}", &[both(0, 0), both(0, 1)]),
        "{{1,2}}"
    );

    // The slice of an array with a null bitmap has one, which array_send
    // shows.
    let flag = |text: &str, lower: i32, upper: i32| {
        hasnull(&slice_of(&ints(text), &[both(lower, upper)]).unwrap())
    };
    assert!(flag("{1,NULL,3}", 1, 1));
    assert!(flag("{1,NULL,3}", 2, 2));
    assert!(!flag("{1,2,3}", 1, 1));
    assert!(!flag("{1,NULL,3}", 5, 6));
}

/// `update t set a[indx] = value`, where `a` is `'text'::int4[]`.
fn set_element(text: &str, indx: &[i32], value: Option<i32>) -> Result<Value> {
    let array = ints(text);
    let value = value.map_or(ArrayElement::Null, |value| {
        ArrayElement::Integer(i64::from(value))
    });
    array_set_element(ArrayType::from_datum(&array), indx, value)
}

// The assignments are those of an UPDATE. An assignment in PL/pgSQL has
// other rules for an empty array, because it changes an expanded array.
#[test]
fn store_an_element() {
    for (text, indx, value, expected, bitmap) in [
        ("{1,2,3}", &[2][..], Some(9), "{1,9,3}", false),
        ("{1,2,3}", &[2], None, "{1,NULL,3}", true),
        ("{1,NULL,3}", &[2], Some(5), "{1,5,3}", true),
        ("{1,2,3}", &[4], Some(9), "{1,2,3,9}", false),
        ("{1,2,3}", &[6], Some(9), "{1,2,3,NULL,NULL,9}", true),
        ("{1,2,3}", &[0], Some(9), "[0:3]={9,1,2,3}", false),
        (
            "{1,2,3}",
            &[-2],
            Some(9),
            "[-2:3]={9,NULL,NULL,1,2,3}",
            true,
        ),
        ("{1,2,3}", &[5], None, "{1,2,3,NULL,NULL}", true),
        ("{}", &[3], Some(9), "[3:3]={9}", false),
        ("{}", &[3], None, "[3:3]={NULL}", true),
        ("{}", &[3, -1], Some(9), "[3:3][-1:-1]={{9}}", false),
        ("[5:6]={1,2}", &[5], Some(7), "[5:6]={7,2}", false),
        ("{{1,2},{3,4}}", &[2, 1], Some(9), "{{1,2},{9,4}}", false),
        ("{{1,2},{3,4}}", &[2, 1], None, "{{1,2},{NULL,4}}", true),
    ] {
        let array = set_element(text, indx, value).unwrap();
        assert_eq!(out(&array), expected, "{text} {indx:?}");
        assert_eq!(hasnull(&array), bitmap, "{text} {indx:?}");
    }

    let out_of_range = ("2202E", "array subscript out of range".to_string());
    let wrong_number = ("2202E", "wrong number of array subscripts".to_string());
    let failed = |text: &str, indx: &[i32]| error(set_element(text, indx, Some(9)));
    assert_eq!(failed("{{1,2},{3,4}}", &[3, 1]), out_of_range);
    assert_eq!(failed("{{1,2},{3,4}}", &[1, 0]), out_of_range);
    assert_eq!(failed("{{1,2},{3,4}}", &[1]), wrong_number);
    assert_eq!(failed("{1,2}", &[1, 1]), wrong_number);
    assert_eq!(failed("{1,2}", &[2147483647]), size_exceeded());
    assert_eq!(failed("{1,2}", &[-2147483648]), size_exceeded());
    assert_eq!(failed("{1,2}", &[200000000]), size_exceeded());
    assert_eq!(
        failed("[2147483646:2147483646]={1}", &[-2147483647]),
        size_exceeded()
    );
    assert_eq!(
        failed("{}", &[2147483647]),
        (
            "54000",
            "array lower bound is too large: 2147483647".to_string()
        )
    );
}

// `array_prepend(0, '[2147483646:2147483646]={1}'::int4[])` has the largest
// integer as its upper bound. PostgreSQL then computes with a sum that
// wraps, and so does each function here.
#[test]
fn an_upper_bound_that_is_the_largest_integer() {
    let a =
        ArrayType::from_datum(&ints("[2147483646:2147483646]={0}")).with_first_lbound(2147483646);
    let a = array_set_element(
        ArrayType::from_datum(&a),
        &[2147483645],
        ArrayElement::Integer(0),
    )
    .unwrap();
    let a = ArrayType::from_datum(&a).with_first_lbound(2147483646);
    let a = array_set_element(
        ArrayType::from_datum(&a),
        &[2147483647],
        ArrayElement::Integer(1),
    );
    // The array cannot be made with an assignment.
    assert_eq!(error(a), size_exceeded());

    let a = construct_md_array(&[i(0), i(1)], &[2], &[1], INT4OID).unwrap();
    let a = ArrayType::from_datum(&a).with_first_lbound(2147483646);
    assert_eq!(out(&a), "[2147483646:2147483647]={0,1}");
    assert_eq!(
        datum::get_text(&run("array_dims", &[a.clone()])),
        "[2147483646:2147483647]"
    );
    assert_eq!(
        int(run("array_upper", &[a.clone(), i(1)])),
        Some(2147483647)
    );
    assert_eq!(
        int(run("array_lower", &[a.clone(), i(1)])),
        Some(2147483646)
    );
    assert_eq!(int(run("array_length", &[a.clone(), i(1)])), Some(2));
    assert_eq!(int(run("array_cardinality", &[a.clone()])), Some(2));
    assert!(boolean(run("array_eq", &[a.clone(), a.clone()])));
    // No subscript is in the bounds.
    let array = ArrayType::from_datum(&a);
    for subscript in [2147483646, 2147483647, 1] {
        assert_eq!(array_get_element(array, &[subscript]), ArrayElement::Null);
    }
    let both = |lower: i32, upper: i32| (Some(lower), Some(upper));
    assert_eq!(
        out(&slice_of(&a, &[both(2147483646, 2147483647)]).unwrap()),
        "{0,1}"
    );
    assert_eq!(out(&slice_of(&a, &[(None, None)]).unwrap()), "{0,1}");
    // trim_array does not trim.
    assert_eq!(out(&run("trim_array", &[a.clone(), i(1)])), "{0,1}");
    assert_eq!(out(&run("trim_array", &[a.clone(), i(0)])), "{0,1}");
    assert_eq!(
        out(&run("array_remove", &[a.clone(), i(0)])),
        "[2147483646:2147483646]={1}"
    );
    assert_eq!(
        out(&run("array_replace", &[a.clone(), i(0), i(7)])),
        "[2147483646:2147483647]={7,1}"
    );
    let rows = run_set("array_unnest", &[a.clone()]);
    assert_eq!(rows, [[i(0)], [i(1)]]);
    // The subscripts in falling order end. In rising order they do not,
    // because the step from the largest integer wraps.
    let rows = run_set("generate_subscripts", &[a.clone(), i(1), datum::bool(true)]);
    assert_eq!(rows, [[i(2147483647)], [i(2147483646)]]);
    let port = crate::functions::tests::set_port(row_of("generate_subscripts_nodir").oid);
    let session = FixedSession::default();
    let args = [a, i(1)];
    let rows = port(&Call::new(&Site::DIRECT, &session, &args)).unwrap();
    let first: Vec<i32> = rows
        .take(4)
        .map(|row| datum::get_int32(&row.unwrap()[0]))
        .collect();
    assert_eq!(first, [2147483646, 2147483647, -2147483648, -2147483647]);
}

#[test]
fn construct_and_deconstruct() {
    let array = construct_array(&[i(1), i(2), i(3)], INT4OID).unwrap();
    assert_eq!(out(&array), "{1,2,3}");
    assert!(!hasnull(&array));
    assert_eq!(out(&construct_array(&[], INT4OID).unwrap()), "{}");
    let empty = construct_empty_array(INT4OID);
    let empty = ArrayType::from_datum(&empty);
    assert_eq!((empty.ndim(), empty.nitems()), (0, 0));
    assert_eq!(empty.elemtype(), INT4OID);

    let values = [i(1), Value::Null, i(3), i(4)];
    let array = construct_md_array(&values, &[2, 2], &[0, 5], INT4OID).unwrap();
    assert_eq!(out(&array), "[0:1][5:6]={{1,NULL},{3,4}}");
    assert!(hasnull(&array));
    assert_eq!(deconstruct_array(ArrayType::from_datum(&array)), values);
    assert_eq!(
        out(&construct_md_array(&values, &[2, 0], &[1, 1], INT4OID).unwrap()),
        "{}"
    );
    assert_eq!(
        error(construct_md_array(&values, &[1; 7], &[1; 7], INT4OID)),
        (
            "54000",
            "number of array dimensions (7) exceeds the maximum allowed (6)".to_string()
        )
    );
    assert_eq!(
        error(construct_md_array(&values, &[2], &[2147483647], INT4OID)),
        (
            "54000",
            "array lower bound is too large: 2147483647".to_string()
        )
    );
}

// The results of `array_agg` and of `ARRAY(SELECT ...)`.
#[test]
fn build_states() {
    assert_eq!(
        out(&make_array_result(&init_array_result(INT4OID)).unwrap()),
        "{}"
    );
    let mut astate = None;
    for value in [i(1), Value::Null, i(3)] {
        astate = Some(accum_array_result(astate, value, INT4OID).unwrap());
    }
    let astate = astate.unwrap();
    assert_eq!((astate.element_type, astate.nelems()), (INT4OID, 3));
    assert_eq!(out(&make_array_result(&astate).unwrap()), "{1,NULL,3}");
    assert_eq!(
        out(&make_md_array_result(&astate, &[1, 3], &[0, 0]).unwrap()),
        "[0:0][0:2]={{1,NULL,3}}"
    );

    let accumulate = |arrays: &[Value]| -> Result<Value> {
        let mut astate = None;
        for array in arrays {
            astate = Some(accum_array_result_any(
                &FixedSession::default(),
                astate,
                array,
                INT4ARRAYOID,
            )?);
        }
        make_array_result_any(&astate.unwrap())
    };
    let array = accumulate(&[ints("{1,2}"), ints("{3,4}")]).unwrap();
    assert_eq!(out(&array), "{{1,2},{3,4}}");
    assert!(!hasnull(&array));
    assert_eq!(
        out(&accumulate(&[ints("[5:6]={1,2}"), ints("[5:6]={3,4}")]).unwrap()),
        "[1:2][5:6]={{1,2},{3,4}}"
    );
    assert_eq!(
        out(&accumulate(&[ints("{{1,2},{3,4}}"), ints("{{5,6},{7,8}}")]).unwrap()),
        "{{{1,2},{3,4}},{{5,6},{7,8}}}"
    );
    assert!(hasnull(
        &accumulate(&[ints("{1,NULL}"), ints("{3,4}")]).unwrap()
    ));
    // A sub-array with a null bitmap and no NULL gives the bitmap.
    let slice = slice_of(&ints("{1,NULL,3}"), &[(Some(1), Some(1))]).unwrap();
    assert!(hasnull(&accumulate(&[slice, ints("{3}")]).unwrap()));

    let null_arrays = ("22004", "cannot accumulate null arrays".to_string());
    assert_eq!(
        error(accumulate(&[ints("{1,2}"), Value::Null])),
        null_arrays
    );
    assert_eq!(error(accumulate(&[Value::Null])), null_arrays);
    assert_eq!(
        error(accumulate(&[ints("{}")])),
        ("2202E", "cannot accumulate empty arrays".to_string())
    );
    let dimensionality = (
        "2202E",
        "cannot accumulate arrays of different dimensionality".to_string(),
    );
    for second in ["{3}", "{{3,4}}", "[0:1]={3,4}", "{}"] {
        assert_eq!(
            error(accumulate(&[ints("{1,2}"), ints(second)])),
            dimensionality,
            "{second}"
        );
    }
    assert_eq!(
        error(accumulate(&[ints("{{{{{{1}}}}}}")])),
        (
            "54000",
            "number of array dimensions (7) exceeds the maximum allowed (6)".to_string()
        )
    );

    // A value that is not an array goes to the other state.
    let astate = accum_array_result_any(&FixedSession::default(), None, &i(1), INT4OID).unwrap();
    assert!(matches!(astate, ArrayBuildStateAny::Scalar(_)));
    assert_eq!(out(&make_array_result_any(&astate).unwrap()), "{1}");
}

// These check the stored form, which PostgreSQL does not have.

/// The bytes that the module documentation specifies.
#[test]
fn the_stored_form_has_the_documented_bytes() {
    let stored = |values: &[Value], element_type: Oid| {
        hex(&construct_md_array(values, &[values.len() as i32], &[1], element_type).unwrap())
    };
    // The form, ndim, the element type, the length, the lower bound, the null bitmap, the elements.
    let cases: [(&[Value], Oid, &str); 14] = [
        (
            &[i(1), Value::Null, i(300)],
            INT4OID,
            "03 81 17000000 03000000 01000000 05 0100 2c01",
        ),
        (
            &[i(-1), i(127)],
            INT4OID,
            "01 01 17000000 02000000 01000000 ff 7f",
        ),
        (&[i(200)], INT4OID, "02 01 17000000 01000000 01000000 c8"),
        (
            &[i(40000)],
            INT4OID,
            "04 01 17000000 01000000 01000000 409c",
        ),
        (
            &[i(-40000)],
            INT4OID,
            "05 01 17000000 01000000 01000000 c063ffff",
        ),
        (
            &[i(4294967295_i64)],
            20,
            "06 01 14000000 01000000 01000000 ffffffff",
        ),
        (
            &[i(4294967296_i64)],
            20,
            "07 01 14000000 01000000 01000000 0000000001000000",
        ),
        (
            &[datum::float8(1.5)],
            FLOAT8OID,
            "08 01 bd020000 01000000 01000000 0000c03f",
        ),
        (
            &[datum::float8(0.1)],
            FLOAT8OID,
            "09 01 bd020000 01000000 01000000 9a9999999999b93f",
        ),
        (
            &[datum::text("ab"), Value::Null, datum::text("c")],
            TEXTOID,
            "0a 81 19000000 03000000 01000000 05 02000000 03000000 616263",
        ),
        (
            &[datum::bytea(vec![1]), datum::bytea(vec![2, 3])],
            BYTEAOID,
            "0b 01 11000000 02000000 01000000 01000000 03000000 010203",
        ),
        (
            &[
                datum::bytea(vec![1, 2]),
                Value::Null,
                datum::bytea(vec![3, 4]),
            ],
            BYTEAOID,
            "0c 81 11000000 03000000 01000000 05 02000000 01020304",
        ),
        (
            &[Value::Null],
            INT4OID,
            "00 81 17000000 01000000 01000000 00",
        ),
        (&[], INT4OID, "00 00 17000000"),
    ];
    for (values, element_type, bytes) in cases {
        assert_eq!(
            stored(values, element_type),
            format!("\\x{}", bytes.replace(' ', "")),
            "{values:?}"
        );
    }
}

/// An element is found from each start, also on both sides of a word of the null bitmap.
#[test]
fn an_array_with_nulls_gives_each_element() {
    let values: Vec<Value> = (0..200)
        .map(|n| match n % 3 == 0 || n / 64 == 1 {
            true => Value::Null,
            false => datum::text(n.to_string()),
        })
        .collect();
    let array = construct_md_array(&values, &[200], &[1], TEXTOID).unwrap();
    let array = ArrayType::from_datum(&array);
    assert_eq!(deconstruct_array(array), values);
    for start in 0..200 {
        assert_eq!(array.get(start).to_value(), values[start]);
        for skip in 0..200 - start {
            let mut elements = array.iter();
            elements.nth(start);
            let element = elements.nth(skip).map(ArrayElement::to_value);
            assert_eq!(element.as_ref(), values.get(start + 1 + skip));
        }
    }
}

/// The sizes in the table of the module documentation.
#[test]
fn the_stored_form_has_the_documented_sizes() {
    let size = |element: Value, element_type: Oid| {
        let array = construct_array(&vec![element; 1000], element_type).unwrap();
        datum::get_bytea(&array).len()
    };
    assert_eq!(size(i(99), INT4OID), 1014);
    assert_eq!(size(i(99), 20), 1014);
    assert_eq!(size(datum::text("12345"), TEXTOID), 9014);
    assert_eq!(size(datum::float8(0.1), FLOAT8OID), 8014);
    assert_eq!(size(datum::bytea(vec![1; 16]), 2950), 16018);
    assert_eq!(size(datum::float4(0.1), 700), 4014);

    let size_with_nulls = |element: Value, element_type: Oid| {
        let mut values = vec![Value::Null; 1000];
        values[..100].fill(element);
        let array = construct_md_array(&values, &[1000], &[1], element_type).unwrap();
        datum::get_bytea(&array).len()
    };
    assert_eq!(size_with_nulls(i(1_000_000), INT4OID), 539);
    assert_eq!(size_with_nulls(datum::text("12345"), TEXTOID), 1039);
}

#[test]
fn a_nan_in_an_array_keeps_its_bits() {
    // PostgreSQL shows the sign too: `array_send(ARRAY[-('NaN'::float8)])`.
    for nan in [f64::NAN, -f64::NAN] {
        let array = construct_array(&[datum::float8(nan)], FLOAT8OID).unwrap();
        let element = ArrayType::from_datum(&array).get(0).float();
        assert_eq!(element.to_bits(), nan.to_bits());
    }
}
