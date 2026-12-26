//! Tests of the ports of `numeric.c` against the results of PostgreSQL.
//!
//! [cases::CASES] has calls and their results on the reference server,
//! PostgreSQL 18.7. A case is the C function, its arguments and the text of
//! the result:
//!
//! - An argument is `kind:text`, where the kind is `n` for a numeric, `i2`,
//!   `i4`, `i8`, `oid`, `f4`, `f8`, `bool`, `s` for a cstring or `bytea` (in
//!   hexadecimal), or it is `null`. The server got the argument as the
//!   literal `'text'` cast to the type.
//! - The result is the text that the cast of the result to `text` gives. For
//!   a `float8` or a `float4` it is the text of `float8send` or `float4send`
//!   of the result, so that every bit counts. `NULL` is a NULL result.
//! - A result of more than 200 characters is `LONG`, its length and the
//!   result of `hashtext` on it, which is `hash_bytes` of its bytes.
//! - An error is `ERROR`, its SQLSTATE and its message, and a line `DETAIL`
//!   with its detail when it has one.
//! - `agg sum numeric` in the place of the C function is the aggregate
//!   `sum(numeric)` on the arguments in order. The test runs the transition
//!   function and the final function of its pg_aggregate row.
//! - `magg sum numeric 1` is the same aggregate as a window function on the
//!   frame `ROWS BETWEEN 1 PRECEDING AND CURRENT ROW`. The result has the
//!   value of each row. The test runs the transition, inverse transition and
//!   final functions for a moving aggregate of the row.
//! - The result of a function that returns a set is its rows with commas
//!   between them.

mod cases;

use std::cell::RefCell;
use std::fmt::Write as _;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::{Oid, PgAggregate, PgProc, PG_AGGREGATE, PG_PROC};

use super::{
    get_numeric, int64_div_fast_to_numeric, numeric_in_internal, numeric_out_internal,
    numeric_out_sci,
};
use crate::functions::arrayutils::tests::{refused_typmod_arrays, typmod_array};
use crate::functions::hashfn::hash_bytes;
use crate::functions::tests::{call, call_set, row_of};
use crate::functions::{datum, implementation, Call, FixedSession, Internal, Site};

const BOOLOID: Oid = 16;
const BYTEAOID: Oid = 17;
const INT8OID: Oid = 20;
const INT2OID: Oid = 21;
const INT4OID: Oid = 23;
const FLOAT4OID: Oid = 700;
const FLOAT8OID: Oid = 701;
const NUMERICOID: Oid = 1700;
const CSTRINGOID: Oid = 2275;
const INTERNALOID: Oid = 2281;
const PG_LSNOID: Oid = 3220;

#[test]
fn the_ports_give_the_results_of_the_reference_server() {
    let mut failures = String::new();
    let mut count = 0;
    for &(symbol, args, expected) in cases::CASES {
        let found = evaluate(symbol, args);
        if found != expected {
            count += 1;
            if count <= 60 {
                writeln!(
                    failures,
                    "{symbol}({args})\n  expected: {expected}\n  found:    {found}"
                )
                .unwrap();
            }
        }
    }
    assert!(
        count == 0,
        "{count} of {} cases differ:\n{failures}",
        cases::CASES.len()
    );
}

/// The table of cases has no text with a tab, a line end or a character
/// that is not ASCII. The results are those of the cast of the text to
/// `numeric` on the reference server.
#[test]
fn numeric_in_reads_other_white_space_and_refuses_other_characters() {
    let numeric_in = |text: &str| evaluate("numeric_in", &format!("s:{text}|oid:0|i4:-1"));
    assert_eq!(numeric_in("\t12\n"), "12");
    assert_eq!(numeric_in(" \x0b\x0c\r1.5\t\n\x0b\x0c\r "), "1.5");
    assert_eq!(numeric_in("\tNaN\n"), "NaN");
    assert_eq!(numeric_in("\n-inf\r"), "-Infinity");
    assert_eq!(numeric_in("0x1F\n"), "31");
    for text in ["1\t2", "12\u{a0}", "\u{661}", "1.5\u{e9}", "Na\u{ef}N"] {
        assert_eq!(
            numeric_in(text),
            format!("ERROR 22P02 invalid input syntax for type numeric: \"{text}\"")
        );
    }
}

/// The stored form is not a form of PostgreSQL, so the server has no bytes
/// to compare with. These are the bytes that the documentation of the
/// module gives. The fields of the first value are those that
/// `numeric_send` gives on the reference server:
/// `\x0003000140000003000109291a7c`.
#[test]
fn the_stored_form_is_the_layout_of_the_documentation() {
    let stored = |text: &str| {
        let value = numeric_in_internal(text, -1).unwrap();
        datum::get_bytea(&value).to_vec()
    };
    // The sign and the scale 3, the weight 1, the digits 1, 2345 and 6780.
    assert_eq!(
        stored("-12345.678"),
        [0x03, 0x40, 0x01, 0x00, 0x01, 0x00, 0x29, 0x09, 0x7c, 0x1a]
    );
    // No zero digit is stored: 1000000.0 is the digit 100 with the weight 1.
    assert_eq!(stored("1000000.0"), [0x01, 0x00, 0x01, 0x00, 0x64, 0x00]);
    assert_eq!(stored("0.0001"), [0x04, 0x00, 0xff, 0xff, 0x01, 0x00]);
    // Zero has only its scale.
    assert_eq!(stored("0.00"), [0x02, 0x00, 0x00, 0x00]);
    assert_eq!(stored("-0"), [0x00, 0x00, 0x00, 0x00]);
    assert_eq!(stored("NaN"), [0x00, 0xc0]);
    assert_eq!(stored("Infinity"), [0x00, 0xd0]);
    assert_eq!(stored("-Infinity"), [0x00, 0xf0]);
}

/// `select numerictypmodin('{10,2}')` and the like on the reference server.
#[test]
fn numerictypmodin_packs_the_precision_and_the_scale() {
    let typmodin = |array: Value| call("numerictypmodin", &[array]);
    let typmod = |text: &str| datum::get_int32(&typmodin(typmod_array(text)).unwrap());
    assert_eq!(typmod("10,2"), 655366);
    assert_eq!(typmod("10"), 655364);
    assert_eq!(typmod("1"), 65540);
    assert_eq!(typmod("1000"), 65536004);
    assert_eq!(typmod("1000,1000"), 65537004);
    assert_eq!(typmod("1000,-1000"), 65537052);
    assert_eq!(typmod("1,-1000"), 66588);
    assert_eq!(typmod("5,10"), 327694);
    assert_eq!(typmod("5,-3"), 329729);
    assert_eq!(typmod("3,-2"), 198658);
    // Each number is the text of an integer, as `int4in` reads it.
    assert_eq!(typmod("7,0x2"), 458758);

    let error_of = |array: Value| match typmodin(array).unwrap_err() {
        LimboError::Dialect(error) => (error.code, error.message),
        other => panic!("{other:?}"),
    };
    let error = |text: &str| error_of(typmod_array(text));
    let precision = |precision: i32| {
        (
            "22023",
            format!("NUMERIC precision {precision} must be between 1 and 1000"),
        )
    };
    let scale = |scale: i32| {
        (
            "22023",
            format!("NUMERIC scale {scale} must be between -1000 and 1000"),
        )
    };
    assert_eq!(error("0"), precision(0));
    assert_eq!(error("1001"), precision(1001));
    assert_eq!(error("-5"), precision(-5));
    assert_eq!(error("0,5"), precision(0));
    assert_eq!(error("1001,5"), precision(1001));
    assert_eq!(error("10,1001"), scale(1001));
    assert_eq!(error("10,-1001"), scale(-1001));
    assert_eq!(
        error("1,2,3"),
        ("22023", "invalid NUMERIC type modifier".to_string())
    );
    // The errors of `ArrayGetIntegerTypmods`.
    assert_eq!(
        error(""),
        ("2202E", "typmod array must be one-dimensional".to_string())
    );
    assert_eq!(
        error("1,x"),
        (
            "22P02",
            "invalid input syntax for type integer: \"x\"".to_string()
        )
    );
    assert_eq!(
        error("99999999999"),
        (
            "22003",
            "value \"99999999999\" is out of range for type integer".to_string()
        )
    );
    for (array, expected) in refused_typmod_arrays() {
        assert_eq!(error_of(array), expected);
    }
}

/// `to_char` with the format `EEEE` shows the text of `numeric_out_sci`,
/// after a space when the value is not negative. The results are those of
/// `to_char` on the reference server, with as many `9` after the decimal
/// point of the format as the scale here.
#[test]
fn numeric_out_sci_is_the_text_of_to_char() {
    for (value, scale, expected) in [
        ("12345.678", 3, "1.235e+04"),
        ("0", 2, "0.00e+00"),
        ("-0.000123456", 4, "-1.2346e-04"),
        ("1e100", 0, "1e+100"),
        ("1e-100", 1, "1.0e-100"),
        (
            "123456789012345678901234567890",
            20,
            "1.23456789012345678901e+29",
        ),
        ("5", 0, "5e+00"),
        ("0.00", 4, "0.0000e+00"),
        ("1e131071", 2, "1.00e+131071"),
        ("-1e-16383", 2, "-1.00e-16383"),
        ("0.095", 1, "9.5e-02"),
        // PostgreSQL rounds the significand after it has chosen the
        // exponent.
        ("9.9999", 2, "10.00e+00"),
        ("99999", 1, "10.0e+04"),
    ] {
        let value = numeric_in_internal(value, -1).unwrap();
        assert_eq!(
            numeric_out_sci(get_numeric(&value), scale).unwrap(),
            expected
        );
    }
}

/// `extract` of a field of seconds divides an integer of microseconds with
/// `int64_div_fast_to_numeric`. The results are those of `extract` on the
/// reference server: of `second` and `milliseconds` from a `time`, and of
/// `epoch` from a `timestamp`.
#[test]
fn int64_div_fast_to_numeric_is_the_result_of_extract() {
    for (val1, log10val2, expected) in [
        (56_789_000, 6, "56.789000"),
        (56_789_000, 3, "56789.000"),
        (6_789_012, 3, "6789.012"),
        (86_399_999_999, 6, "86399.999999"),
        (0, 6, "0.000000"),
        (-500_000, 6, "-0.500000"),
        (-1_500_000, 6, "-1.500000"),
        (-62_167_219_199_999_999, 6, "-62167219199.999999"),
        (30_357_763_200_123_456, 6, "30357763200.123456"),
        // The product with 100 is out of the range of an `int8` in these.
        (92_241_072_000_123_456, 6, "92241072000.123456"),
        (6_249_237_568_496_789_012, 6, "6249237568496.789012"),
        (-188_363_404_800_000_000, 6, "-188363404800.000000"),
    ] {
        let result = int64_div_fast_to_numeric(val1, log10val2).unwrap();
        assert_eq!(numeric_out_internal(get_numeric(&result)), expected);
    }
}

/// The sum of an aggregate propagates its carries after each 9999 values.
/// The table of cases has no aggregate of that many values. The results
/// are those of the aggregates on 25000 rows on the reference server.
#[test]
fn the_aggregates_of_many_values_give_the_results_of_the_server() {
    let numeric = |text: &str| numeric_in_internal(text, -1).unwrap();
    let results = |kind: &str, values: &[Value], names: &[&str]| -> Vec<String> {
        names
            .iter()
            .map(|name| aggregate(name, kind, values).unwrap())
            .collect()
    };

    let same = vec![numeric("9999.9999"); 25000];
    assert_eq!(
        results(
            "numeric",
            &same,
            &["sum", "avg", "var_samp", "var_pop", "stddev_pop"]
        ),
        ["249999997.5000", "9999.9999000000000000", "0", "0", "0"]
    );

    let mixed: Vec<Value> = (1..=25000)
        .map(|i| {
            numeric(if i % 3 == 0 {
                "-9999.9999"
            } else {
                "99999999.9999"
            })
        })
        .collect();
    assert_eq!(
        results(
            "numeric",
            &mixed,
            &["sum", "avg", "var_samp", "var_pop", "stddev_pop"]
        ),
        [
            "1666616669999.1666",
            "66664666.799966664000",
            "2222711142213776.71109334",
            "2222622233768088.16002490",
            "47144694.65134002"
        ]
    );

    let integers: Vec<Value> = (1..=25000)
        .map(|i| datum::int64(if i % 3 == 0 { -9999 } else { 9999 }))
        .collect();
    assert_eq!(
        results("int8", &integers, &["sum", "avg", "var_samp", "stddev_pop"]),
        [
            "83331666",
            "3333.2666400000000000",
            "88872889.422240000000",
            "9427.053331060725"
        ]
    );
}

/// The text of the result of the case, in the form of [cases::CASES].
fn evaluate(symbol: &str, args: &str) -> String {
    let args: Result<Vec<Value>> = if args.is_empty() {
        Ok(Vec::new())
    } else {
        args.split('|').map(arg).collect()
    };
    let words: Vec<&str> = symbol.split(' ').collect();
    let result = args.and_then(|args| match words[..] {
        ["agg", name, kind] => aggregate(name, kind, &args),
        ["magg", name, kind, preceding] => {
            moving_aggregate(name, kind, preceding.parse().unwrap(), &args)
        }
        [symbol]
            if PG_PROC
                .iter()
                .any(|row| row.prosrc == symbol && row.proretset) =>
        {
            call_set(symbol, &args).map(|rows| {
                let rows: Vec<String> = rows
                    .into_iter()
                    .map(|row| render(NUMERICOID, &row[0]))
                    .collect();
                rows.join(",")
            })
        }
        [symbol] => call(symbol, &args).map(|value| render(row_of(symbol).prorettype, &value)),
        _ => panic!("{symbol} is not a case"),
    });
    match result {
        Ok(text) if text.len() > 200 => {
            format!("LONG {} {}", text.len(), hash_bytes(text.as_bytes()) as i32)
        }
        Ok(text) => text,
        Err(LimboError::Dialect(error)) => {
            let mut text = format!("ERROR {} {}", error.code, error.message);
            if let Some(detail) = &error.detail {
                write!(text, "\nDETAIL {detail}").unwrap();
            }
            text
        }
        Err(other) => panic!("{other:?}"),
    }
}

/// The datum of an argument of a case. The error of the cast of the text
/// of a numeric is the result of the case, as on the server.
fn arg(spec: &str) -> Result<Value> {
    if spec == "null" {
        return Ok(Value::Null);
    }
    let (kind, text) = spec.split_once(':').expect("an argument is kind:text");
    Ok(match kind {
        "n" => numeric_in_internal(text, -1)?,
        "i2" => datum::int16(text.parse().unwrap()),
        "i4" => datum::int32(text.parse().unwrap()),
        "i8" => datum::int64(text.parse().unwrap()),
        "oid" => datum::oid(text.parse().unwrap()),
        "f4" => datum::float4(text.parse().unwrap()),
        "f8" => datum::float8(text.parse().unwrap()),
        "bool" => datum::bool(text == "t"),
        "s" => datum::cstring(text),
        "bytea" => datum::bytea(
            (0..text.len() / 2)
                .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
                .collect(),
        ),
        _ => panic!("{spec} is not an argument"),
    })
}

/// The result of the aggregate on `values`.
fn aggregate(name: &str, kind: &str, values: &[Value]) -> Result<String> {
    let (row, rettype) = aggregate_row(name, kind);
    if row.aggtranstype == INTERNALOID {
        let state = RefCell::new(None);
        for value in values {
            let result = aggregate_call(row.aggtransfn, &state, &[Value::Null, value.clone()])?;
            assert_eq!(result, Value::Null);
        }
        let result = aggregate_call(row.aggfinalfn, &state, &[Value::Null])?;
        Ok(render(rettype, &result))
    } else {
        // The state is a value. It is NULL at first, and the transition
        // function is not strict.
        assert!(row.agginitval.is_none() && row.aggfinalfn == 0);
        let transfn = PgProc::by_oid(row.aggtransfn).unwrap();
        assert!(!transfn.proisstrict);
        let mut state = Value::Null;
        for value in values {
            state = call(transfn.prosrc, &[state, value.clone()])?;
        }
        Ok(render(rettype, &state))
    }
}

/// The results of the aggregate as a window function on `values`, on the
/// frame of `preceding` rows before the current row and the current row.
/// This is what `eval_windowaggregates` of nodeWindowAgg.c does.
fn moving_aggregate(name: &str, kind: &str, preceding: usize, values: &[Value]) -> Result<String> {
    let (row, rettype) = aggregate_row(name, kind);
    assert_eq!(row.aggmtranstype, INTERNALOID);
    assert!(preceding >= 1 && row.aggminvtransfn != 0);
    let add = |state: &RefCell<Internal>, value: &Value| -> Result<()> {
        let result = aggregate_call(row.aggmtransfn, state, &[Value::Null, value.clone()])?;
        assert_eq!(result, Value::Null);
        Ok(())
    };

    let mut state = RefCell::new(None);
    let mut results = Vec::new();
    for (current, value) in values.iter().enumerate() {
        if current > preceding {
            // The first row of the frame of the row before leaves the frame.
            let leaves = &values[current - preceding - 1];
            let removed =
                aggregate_call(row.aggminvtransfn, &state, &[Value::Null, leaves.clone()])?;
            if removed == Value::Null {
                // The inverse transition function cannot remove the value:
                // the aggregate starts again on the rows of the frame.
                state = RefCell::new(None);
                for value in &values[current - preceding..current] {
                    add(&state, value)?;
                }
            }
        }
        add(&state, value)?;
        let result = aggregate_call(row.aggmfinalfn, &state, &[Value::Null])?;
        results.push(render(rettype, &result));
    }
    Ok(results.join(","))
}

/// The text of a result of the type `rettype`.
fn render(rettype: Oid, value: &Value) -> String {
    if matches!(value, Value::Null) {
        return "NULL".to_string();
    }
    let hex = |bytes: &[u8]| {
        let mut text = "\\x".to_string();
        for byte in bytes {
            write!(text, "{byte:02x}").unwrap();
        }
        text
    };
    match rettype {
        BOOLOID => datum::get_bool(value).to_string(),
        INT2OID | INT4OID | INT8OID => datum::get_int64(value).to_string(),
        NUMERICOID => numeric_out_internal(get_numeric(value)),
        CSTRINGOID => datum::get_text(value).to_string(),
        BYTEAOID => hex(datum::get_bytea(value)),
        FLOAT8OID => hex(&datum::get_float8(value).to_be_bytes()),
        FLOAT4OID => hex(&datum::get_float4(value).to_be_bytes()),
        PG_LSNOID => {
            let lsn = datum::get_int64(value) as u64;
            format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
        }
        _ => panic!("no text of a result of the type {rettype}"),
    }
}

/// The pg_aggregate row of the aggregate `name` of one argument of the type
/// `kind`, and the type of its result.
fn aggregate_row(name: &str, kind: &str) -> (&'static PgAggregate, Oid) {
    let argtype = match kind {
        "numeric" => NUMERICOID,
        "int2" => INT2OID,
        "int4" => INT4OID,
        "int8" => INT8OID,
        _ => panic!("no type {kind}"),
    };
    let proc = PG_PROC
        .iter()
        .find(|row| row.prokind == 'a' && row.proname == name && row.proargtypes == [argtype])
        .unwrap_or_else(|| panic!("no aggregate {name}({kind})"));
    let row = PG_AGGREGATE
        .iter()
        .find(|row| row.aggfnoid == proc.oid)
        .unwrap();
    (row, proc.prorettype)
}

/// One call of a function of an aggregate with the state `state`.
fn aggregate_call(function: Oid, state: &RefCell<Internal>, args: &[Value]) -> Result<Value> {
    let row = PgProc::by_oid(function).unwrap();
    let port = implementation(function).unwrap_or_else(|| panic!("no port of {}", row.prosrc));
    let session = FixedSession::default();
    port(&Call::new(&Site::DIRECT, &session, args).in_aggregate(state))
}
