//! Tests of the ports of `cash.c`.
//!
//! Every expected value is the answer of PostgreSQL 18.7 in a session with
//! `SET lc_monetary = 'C'`. The first column of a table is the integer of
//! a `money` where the SQL statement had the `money` of that integer.

use super::*;
use crate::error::PgError;
use crate::functions::call::{oid_function_call, Site};
use crate::functions::numeric::F_NUMERIC_IN;
use crate::functions::session::FixedSession;
use crate::functions::tests::{error_of, i, int32, run, Raised};
use turso_pg_catalog::PgProc;

/// The result of a statement of the server: a value, or the SQLSTATE and
/// the message of its error.
type Answer<T> = std::result::Result<T, (&'static str, &'static str)>;

const MIN: i64 = i64::MIN;

fn answer(result: Result<Value>) -> std::result::Result<Value, (String, String)> {
    result.map_err(|error| {
        let error = PgError::expect(&error).clone();
        (error.code.to_string(), error.message)
    })
}

/// Compares the result of the port `symbol` with the answer of the server
/// for the same arguments.
#[track_caller]
fn check<T: std::fmt::Debug>(
    symbol: &str,
    args: &[Value],
    expected: &Answer<T>,
    value: impl Fn(&T) -> Value,
) {
    let result = answer(crate::functions::tests::call(symbol, args));
    let expected = match expected {
        Ok(expected) => Ok(value(expected)),
        Err((code, message)) => Err((code.to_string(), message.to_string())),
    };
    assert_eq!(result, expected, "{symbol} {args:?}");
}

fn cash_of(value: &i64) -> Value {
    cash(*value)
}

/// `select cash_in(s), cash_out(cash_in(s))`: the integer and the text.
const CASH_IN: &[(&str, Answer<(i64, &str)>)] = &[
    ("123", Ok((12300, "$123.00"))),
    ("$123.45", Ok((12345, "$123.45"))),
    ("$123,456.78", Ok((12345678, "$123,456.78"))),
    ("  $ 123 ", Ok((12300, "$123.00"))),
    ("-123", Ok((-12300, "-$123.00"))),
    ("- $123", Ok((-12300, "-$123.00"))),
    ("$-123", Ok((-12300, "-$123.00"))),
    ("$ - $ 123", Ok((-12300, "-$123.00"))),
    ("(1)", Ok((-100, "-$1.00"))),
    ("($123,456.78)", Ok((-12345678, "-$123,456.78"))),
    ("123.451", Ok((12345, "$123.45"))),
    ("123.454", Ok((12345, "$123.45"))),
    ("123.455", Ok((12346, "$123.46"))),
    ("123.456", Ok((12346, "$123.46"))),
    ("123.459", Ok((12346, "$123.46"))),
    (".5", Ok((50, "$0.50"))),
    ("5.", Ok((500, "$5.00"))),
    ("", Ok((0, "$0.00"))),
    (" ", Ok((0, "$0.00"))),
    ("$", Ok((0, "$0.00"))),
    ("-", Ok((0, "$0.00"))),
    ("+", Ok((0, "$0.00"))),
    (".", Ok((0, "$0.00"))),
    (",", Ok((0, "$0.00"))),
    ("+5", Ok((500, "$5.00"))),
    ("5+", Ok((500, "$5.00"))),
    ("5-", Ok((-500, "-$5.00"))),
    ("5$", Ok((500, "$5.00"))),
    ("$5$", Ok((500, "$5.00"))),
    ("1,2,3", Ok((12300, "$123.00"))),
    (",1", Ok((100, "$1.00"))),
    ("1,,2", Ok((1200, "$12.00"))),
    ("1,", Ok((100, "$1.00"))),
    (
        "1.2.3",
        Err(("22P02", "invalid input syntax for type money: \"1.2.3\"")),
    ),
    ("1.239999", Ok((124, "$1.24"))),
    ("0.005", Ok((1, "$0.01"))),
    ("0.004", Ok((0, "$0.00"))),
    ("-0.005", Ok((-1, "-$0.01"))),
    ("-0.004", Ok((0, "$0.00"))),
    ("00012", Ok((1200, "$12.00"))),
    (
        "1e3",
        Err(("22P02", "invalid input syntax for type money: \"1e3\"")),
    ),
    (
        "abc",
        Err(("22P02", "invalid input syntax for type money: \"abc\"")),
    ),
    (
        "12 34",
        Err(("22P02", "invalid input syntax for type money: \"12 34\"")),
    ),
    ("12)", Ok((1200, "$12.00"))),
    (
        "((12",
        Err(("22P02", "invalid input syntax for type money: \"((12\"")),
    ),
    ("(12", Ok((-1200, "-$12.00"))),
    (
        "+-5",
        Err(("22P02", "invalid input syntax for type money: \"+-5\"")),
    ),
    (
        "-+5",
        Err(("22P02", "invalid input syntax for type money: \"-+5\"")),
    ),
    (
        "--5",
        Err(("22P02", "invalid input syntax for type money: \"--5\"")),
    ),
    ("$ $5", Ok((500, "$5.00"))),
    ("$$5", Ok((500, "$5.00"))),
    ("5 )- $", Ok((-500, "-$5.00"))),
    ("5 )+ $ ", Ok((500, "$5.00"))),
    ("1.5,5", Ok((155, "$1.55"))),
    ("1.,5", Ok((150, "$1.50"))),
    ("1,.5", Ok((150, "$1.50"))),
    ("1.2,34", Ok((123, "$1.23"))),
    ("12.3456789", Ok((1235, "$12.35"))),
    (
        "12.345x",
        Err(("22P02", "invalid input syntax for type money: \"12.345x\"")),
    ),
    (
        "12.34x",
        Err(("22P02", "invalid input syntax for type money: \"12.34x\"")),
    ),
    (
        "12.3x",
        Err(("22P02", "invalid input syntax for type money: \"12.3x\"")),
    ),
    (
        "12x",
        Err(("22P02", "invalid input syntax for type money: \"12x\"")),
    ),
    (
        "1.23 4",
        Err(("22P02", "invalid input syntax for type money: \"1.23 4\"")),
    ),
    (
        "1.239 4",
        Err(("22P02", "invalid input syntax for type money: \"1.239 4\"")),
    ),
    (
        "9223372036854775807",
        Err((
            "22003",
            "value \"9223372036854775807\" is out of range for type money",
        )),
    ),
    (
        "92233720368547758.07",
        Ok((9223372036854775807, "$92,233,720,368,547,758.07")),
    ),
    (
        "92233720368547758.08",
        Err((
            "22003",
            "value \"92233720368547758.08\" is out of range for type money",
        )),
    ),
    (
        "-92233720368547758.08",
        Ok((-9223372036854775808, "-$92,233,720,368,547,758.08")),
    ),
    (
        "-92233720368547758.09",
        Err((
            "22003",
            "value \"-92233720368547758.09\" is out of range for type money",
        )),
    ),
    (
        "92233720368547758.075",
        Err((
            "22003",
            "value \"92233720368547758.075\" is out of range for type money",
        )),
    ),
    (
        "-92233720368547758.085",
        Err((
            "22003",
            "value \"-92233720368547758.085\" is out of range for type money",
        )),
    ),
    (
        "92233720368547758.074",
        Ok((9223372036854775807, "$92,233,720,368,547,758.07")),
    ),
    (
        "-92233720368547758.084",
        Ok((-9223372036854775808, "-$92,233,720,368,547,758.08")),
    ),
    (
        "(92233720368547758.08)",
        Ok((-9223372036854775808, "-$92,233,720,368,547,758.08")),
    ),
    (
        "92233720368547758.08-",
        Ok((-9223372036854775808, "-$92,233,720,368,547,758.08")),
    ),
    (
        "92233720368547758.08+",
        Err((
            "22003",
            "value \"92233720368547758.08+\" is out of range for type money",
        )),
    ),
    (
        "1234567890123456789",
        Err((
            "22003",
            "value \"1234567890123456789\" is out of range for type money",
        )),
    ),
    (
        "922337203685477580",
        Err((
            "22003",
            "value \"922337203685477580\" is out of range for type money",
        )),
    ),
    (
        "922337203685477581",
        Err((
            "22003",
            "value \"922337203685477581\" is out of range for type money",
        )),
    ),
    (
        "-922337203685477580.8",
        Err((
            "22003",
            "value \"-922337203685477580.8\" is out of range for type money",
        )),
    ),
    (
        "92233720368547758",
        Ok((9223372036854775800, "$92,233,720,368,547,758.00")),
    ),
    (
        "92233720368547759",
        Err((
            "22003",
            "value \"92233720368547759\" is out of range for type money",
        )),
    ),
    ("0.999", Ok((100, "$1.00"))),
    ("-0.001", Ok((0, "$0.00"))),
    ("-0", Ok((0, "$0.00"))),
    ("(0)", Ok((0, "$0.00"))),
    ("\t5\n", Ok((500, "$5.00"))),
    ("\u{b}5\u{c}", Ok((500, "$5.00"))),
    ("5\r", Ok((500, "$5.00"))),
    (
        "１２",
        Err(("22P02", "invalid input syntax for type money: \"１２\"")),
    ),
    (
        "5 €",
        Err(("22P02", "invalid input syntax for type money: \"5 €\"")),
    ),
    (
        "€5",
        Err(("22P02", "invalid input syntax for type money: \"€5\"")),
    ),
    ("1,000,000", Ok((100000000, "$1,000,000.00"))),
    ("1,00,00.5,0", Ok((1000050, "$10,000.50"))),
    ("$1.", Ok((100, "$1.00"))),
    ("1.-", Ok((-100, "-$1.00"))),
    (".-", Ok((0, "$0.00"))),
    (".5-", Ok((-50, "-$0.50"))),
    ("-.5", Ok((-50, "-$0.50"))),
    ("-.", Ok((0, "$0.00"))),
    ("+.5", Ok((50, "$0.50"))),
    ("5 + -", Ok((-500, "-$5.00"))),
    ("5 - +", Ok((-500, "-$5.00"))),
    ("5)", Ok((500, "$5.00"))),
    ("5))", Ok((500, "$5.00"))),
    ("5 ) )", Ok((500, "$5.00"))),
    (
        "5(",
        Err(("22P02", "invalid input syntax for type money: \"5(\"")),
    ),
    (
        "192233720368547758.07",
        Err((
            "22003",
            "value \"192233720368547758.07\" is out of range for type money",
        )),
    ),
    (
        "\\x0001",
        Err(("22P02", "invalid input syntax for type money: \"\\x0001\"")),
    ),
    (
        "0.5.5",
        Err(("22P02", "invalid input syntax for type money: \"0.5.5\"")),
    ),
    ("1.999", Ok((200, "$2.00"))),
    ("99.995", Ok((10000, "$100.00"))),
    ("-99.995", Ok((-10000, "-$100.00"))),
    ("0.00", Ok((0, "$0.00"))),
    (
        "0000000000000000000000000000000012.340000000000000000000000",
        Ok((1234, "$12.34")),
    ),
];

#[test]
fn input() {
    for (text, expected) in CASH_IN {
        let result = answer(crate::functions::tests::call(
            "cash_in",
            &[datum::cstring(*text)],
        ));
        match expected {
            Ok((raw, out)) => {
                assert_eq!(result, Ok(cash(*raw)), "{text:?}");
                assert_eq!(
                    run("cash_out", &[cash(*raw)]),
                    datum::cstring(*out),
                    "{text:?}"
                );
            }
            Err((code, message)) => {
                assert_eq!(
                    result,
                    Err((code.to_string(), message.to_string())),
                    "{text:?}"
                );
            }
        }
    }
}

const CASH_OUT: &[(i64, &str)] = &[
    (0, "$0.00"),
    (1, "$0.01"),
    (-1, "-$0.01"),
    (5, "$0.05"),
    (10, "$0.10"),
    (99, "$0.99"),
    (100, "$1.00"),
    (-100, "-$1.00"),
    (101, "$1.01"),
    (12345, "$123.45"),
    (-12345, "-$123.45"),
    (99999, "$999.99"),
    (100000, "$1,000.00"),
    (123456, "$1,234.56"),
    (1234567, "$12,345.67"),
    (-1234567, "-$12,345.67"),
    (100000000, "$1,000,000.00"),
    (123456789012, "$1,234,567,890.12"),
    (9223372036854775807, "$92,233,720,368,547,758.07"),
    (-9223372036854775807, "-$92,233,720,368,547,758.07"),
    (1000000000000000000, "$10,000,000,000,000,000.00"),
    (-1000000000000000000, "-$10,000,000,000,000,000.00"),
    (MIN, "-$92,233,720,368,547,758.08"),
];

#[test]
fn output() {
    for (raw, text) in CASH_OUT {
        assert_eq!(
            run("cash_out", &[cash(*raw)]),
            datum::cstring(*text),
            "{raw}"
        );
        // The output is an input of the same value.
        assert_eq!(
            run("cash_in", &[datum::cstring(*text)]),
            cash(*raw),
            "{raw}"
        );
    }
}

const CASH_WORDS: &[(i64, &str)] = &[
    (0, "Zero dollars and zero cents"),
    (1, "Zero dollars and one cent"),
    (-1, "Minus zero dollars and one cent"),
    (5, "Zero dollars and five cents"),
    (20, "Zero dollars and twenty cents"),
    (21, "Zero dollars and twenty one cents"),
    (99, "Zero dollars and ninety nine cents"),
    (100, "One dollar and zero cents"),
    (101, "One dollar and one cent"),
    (110, "One dollar and ten cents"),
    (119, "One dollar and nineteen cents"),
    (120, "One dollar and twenty cents"),
    (121, "One dollar and twenty one cents"),
    (200, "Two dollars and zero cents"),
    (1000, "Ten dollars and zero cents"),
    (1100, "Eleven dollars and zero cents"),
    (1900, "Nineteen dollars and zero cents"),
    (2000, "Twenty dollars and zero cents"),
    (2100, "Twenty one dollars and zero cents"),
    (9900, "Ninety nine dollars and zero cents"),
    (10000, "One hundred dollars and zero cents"),
    (10100, "One hundred and one dollars and zero cents"),
    (11000, "One hundred and ten dollars and zero cents"),
    (11100, "One hundred and eleven dollars and zero cents"),
    (11500, "One hundred and fifteen dollars and zero cents"),
    (12000, "One hundred twenty dollars and zero cents"),
    (12100, "One hundred twenty one dollars and zero cents"),
    (12300, "One hundred twenty three dollars and zero cents"),
    (12423, "One hundred twenty four dollars and twenty three cents"),
    (100000, "One thousand  dollars and zero cents"),
    (100001, "One thousand  dollars and one cent"),
    (101000, "One thousand ten dollars and zero cents"),
    (123456, "One thousand two hundred thirty four dollars and fifty six cents"),
    (1234567, "Twelve thousand three hundred forty five dollars and sixty seven cents"),
    (99999999, "Nine hundred ninety nine thousand nine hundred ninety nine dollars and ninety nine cents"),
    (100000000, "One million  dollars and zero cents"),
    (100000100, "One million one dollars and zero cents"),
    (123456789012, "One billion two hundred thirty four million five hundred sixty seven thousand eight hundred ninety dollars and twelve cents"),
    (12345678901234567, "One hundred twenty three trillion four hundred fifty six billion seven hundred eighty nine million twelve thousand three hundred forty five dollars and sixty seven cents"),
    (100000000000000000, "One quadrillion  dollars and zero cents"),
    (9223372036854775807, "Ninety two quadrillion two hundred thirty three trillion seven hundred twenty billion three hundred sixty eight million five hundred forty seven thousand seven hundred fifty eight dollars and seven cents"),
    (-9223372036854775807, "Minus ninety two quadrillion two hundred thirty three trillion seven hundred twenty billion three hundred sixty eight million five hundred forty seven thousand seven hundred fifty eight dollars and seven cents"),
    (30000, "Three hundred dollars and zero cents"),
    (31500, "Three hundred and fifteen dollars and zero cents"),
    (40000, "Four hundred dollars and zero cents"),
    (99900, "Nine hundred ninety nine dollars and zero cents"),
    (55500, "Five hundred fifty five dollars and zero cents"),
    (61300, "Six hundred and thirteen dollars and zero cents"),
    (70700, "Seven hundred and seven dollars and zero cents"),
    (81000, "Eight hundred and ten dollars and zero cents"),
    (91100, "Nine hundred and eleven dollars and zero cents"),
    (20000, "Two hundred dollars and zero cents"),
    (21200, "Two hundred and twelve dollars and zero cents"),
    (MIN, "Minus ninety two quadrillion two hundred thirty three trillion seven hundred twenty billion three hundred sixty eight million five hundred forty seven thousand seven hundred fifty eight dollars and eight cents"),
];

#[test]
fn words() {
    for (raw, text) in CASH_WORDS {
        assert_eq!(
            run("cash_words", &[cash(*raw)]),
            datum::text(*text),
            "{raw}"
        );
    }
}

/// `a + b`, `a - b` and `a / b` of two `money` values.
#[allow(clippy::type_complexity)]
const MONEY_AND_MONEY: &[(i64, i64, Answer<i64>, Answer<i64>, Answer<f64>)] = &[
    (12300, 12345, Ok(24645), Ok(-45), Ok(0.9963547995139733)),
    (12300, 200, Ok(12500), Ok(12100), Ok(61.5)),
    (-5, 3, Ok(-2), Ok(-8), Ok(-1.6666666666666667)),
    (1, 3, Ok(4), Ok(-2), Ok(0.3333333333333333)),
    (7, -2, Ok(5), Ok(9), Ok(-3.5)),
    (
        9223372036854775807,
        1,
        Err(("22003", "money out of range")),
        Ok(9223372036854775806),
        Ok(9.223372036854776e18),
    ),
    (
        9223372036854775807,
        -1,
        Ok(9223372036854775806),
        Err(("22003", "money out of range")),
        Ok(-9.223372036854776e18),
    ),
    (
        -9223372036854775807,
        2,
        Ok(-9223372036854775805),
        Err(("22003", "money out of range")),
        Ok(-4.611686018427388e18),
    ),
    (
        -9223372036854775807,
        -2,
        Err(("22003", "money out of range")),
        Ok(-9223372036854775805),
        Ok(4.611686018427388e18),
    ),
    (0, 0, Ok(0), Ok(0), Err(("22012", "division by zero"))),
    (5, 0, Ok(5), Ok(5), Err(("22012", "division by zero"))),
    (
        9223372036854775807,
        9223372036854775806,
        Err(("22003", "money out of range")),
        Ok(1),
        Ok(1.0),
    ),
    (87808, 1100, Ok(88908), Ok(86708), Ok(79.82545454545455)),
];

#[test]
fn money_and_money() {
    for (a, b, pl, mi, div) in MONEY_AND_MONEY {
        let args = [cash(*a), cash(*b)];
        check("cash_pl", &args, pl, cash_of);
        check("cash_mi", &args, mi, cash_of);
        check("cash_div_cash", &args, div, |quotient| {
            datum::float8(*quotient)
        });
    }
    let out_of_range = ("22003", "money out of range".to_string());
    // The least value.
    assert_eq!(error_of("cash_pl", &[cash(MIN), cash(-1)]), out_of_range);
    assert_eq!(error_of("cash_mi", &[cash(MIN), cash(1)]), out_of_range);
    assert_eq!(run("cash_mi", &[cash(MIN), cash(-1)]), cash(-i64::MAX));
    assert_eq!(error_of("cash_mi", &[cash(0), cash(MIN)]), out_of_range);
    assert_eq!(
        run("cash_div_cash", &[cash(MIN), cash(-1)]),
        datum::float8(9.223372036854776e18)
    );
}

/// `c * i`, `i * c` and `c / i` of a `money` and an `int8`.
#[allow(clippy::type_complexity)]
const MONEY_AND_INT8: &[(i64, i64, Answer<i64>, Answer<i64>, Answer<i64>)] = &[
    (12300, 2, Ok(24600), Ok(24600), Ok(6150)),
    (12300, -2, Ok(-24600), Ok(-24600), Ok(-6150)),
    (87808, 11, Ok(965888), Ok(965888), Ok(7982)),
    (-87808, 11, Ok(-965888), Ok(-965888), Ok(-7982)),
    (87808, -11, Ok(-965888), Ok(-965888), Ok(-7982)),
    (
        9000000000000009900,
        10,
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(900000000000000990),
    ),
    (5, 0, Ok(0), Ok(0), Err(("22012", "division by zero"))),
    (0, 0, Ok(0), Ok(0), Err(("22012", "division by zero"))),
    (
        4611686018427387904,
        2,
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(2305843009213693952),
    ),
    (
        4611686018427387904,
        -2,
        Ok(MIN),
        Ok(MIN),
        Ok(-2305843009213693952),
    ),
    (
        -4611686018427387904,
        2,
        Ok(MIN),
        Ok(MIN),
        Ok(-2305843009213693952),
    ),
    (
        4611686018427387905,
        -2,
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(-2305843009213693952),
    ),
    (
        9223372036854775807,
        -1,
        Ok(-9223372036854775807),
        Ok(-9223372036854775807),
        Ok(-9223372036854775807),
    ),
    (
        3,
        9223372036854775807,
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (1, MIN, Ok(MIN), Ok(MIN), Ok(0)),
    (
        2,
        MIN,
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        -1,
        MIN,
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (7, 2, Ok(14), Ok(14), Ok(3)),
    (-7, 2, Ok(-14), Ok(-14), Ok(-3)),
    (7, -2, Ok(-14), Ok(-14), Ok(-3)),
    (-7, -2, Ok(14), Ok(14), Ok(3)),
    (12345, 32767, Ok(404508615), Ok(404508615), Ok(0)),
    (12345, -32768, Ok(-404520960), Ok(-404520960), Ok(0)),
    (
        12345,
        2147483647,
        Ok(26510685622215),
        Ok(26510685622215),
        Ok(0),
    ),
    (
        12345,
        -2147483648,
        Ok(-26510685634560),
        Ok(-26510685634560),
        Ok(0),
    ),
    (
        9223372036854775807,
        32767,
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(281483566907400),
    ),
];

#[test]
fn money_and_integer() {
    for (c, int, mul, int_mul, div) in MONEY_AND_INT8 {
        check("cash_mul_int8", &[cash(*c), i(*int)], mul, cash_of);
        check("int8_mul_cash", &[i(*int), cash(*c)], int_mul, cash_of);
        check("cash_div_int8", &[cash(*c), i(*int)], div, cash_of);
        // The functions of `int4` and `int2` convert the integer to an
        // `int8` and do the same.
        if i32::try_from(*int).is_ok() {
            check("cash_mul_int4", &[cash(*c), i(*int)], mul, cash_of);
            check("int4_mul_cash", &[i(*int), cash(*c)], int_mul, cash_of);
            check("cash_div_int4", &[cash(*c), i(*int)], div, cash_of);
        }
        if i16::try_from(*int).is_ok() {
            check("cash_mul_int2", &[cash(*c), i(*int)], mul, cash_of);
            check("int2_mul_cash", &[i(*int), cash(*c)], int_mul, cash_of);
            check("cash_div_int2", &[cash(*c), i(*int)], div, cash_of);
        }
    }
}

/// The statements that the server ran with an `int4` and an `int2`.
#[test]
fn money_and_int4_and_int2() {
    let out_of_range = ("22003", "money out of range".to_string());
    let by_zero = ("22012", "division by zero".to_string());
    assert_eq!(
        run("cash_mul_int4", &[cash(12345), i(i32::MAX)]),
        cash(26510685622215)
    );
    assert_eq!(
        run("int4_mul_cash", &[i(i32::MIN), cash(12345)]),
        cash(-26510685634560)
    );
    assert_eq!(run("cash_div_int4", &[cash(12345), i(7)]), cash(1763));
    assert_eq!(
        run("cash_mul_int2", &[cash(12345), i(i16::MAX)]),
        cash(404508615)
    );
    assert_eq!(
        run("int2_mul_cash", &[i(i16::MIN), cash(12345)]),
        cash(-404520960)
    );
    assert_eq!(run("cash_div_int2", &[cash(12345), i(7)]), cash(1763));
    assert_eq!(error_of("cash_div_int4", &[cash(12345), i(0)]), by_zero);
    assert_eq!(error_of("cash_div_int2", &[cash(12345), i(0)]), by_zero);
    assert_eq!(
        error_of("cash_mul_int4", &[cash(i64::MAX), i(2)]),
        out_of_range
    );
    assert_eq!(
        error_of("int2_mul_cash", &[i(2), cash(i64::MAX)]),
        out_of_range
    );
}

/// The least `money` has no negation. PostgreSQL 18.7 refuses the
/// division by -1. The C code of the release 18.4 does not test for it.
#[test]
fn least_money_and_minus_one() {
    let out_of_range = ("22003", "money out of range".to_string());
    for symbol in [
        "cash_div_int8",
        "cash_mul_int8",
        "cash_div_int4",
        "cash_div_int2",
    ] {
        assert_eq!(error_of(symbol, &[cash(MIN), i(-1)]), out_of_range);
    }
    assert_eq!(run("cash_mul_int2", &[cash(MIN), i(1)]), cash(MIN));
}

/// `c * f`, `f * c` and `c / f` of a `money` and a `float8`. The second
/// column is the text of the `float8`.
#[allow(clippy::type_complexity)]
const MONEY_AND_FLOAT8: &[(i64, &str, Answer<i64>, Answer<i64>, Answer<i64>)] = &[
    (12300, "2", Ok(24600), Ok(24600), Ok(6150)),
    (12300, "0.5", Ok(6150), Ok(6150), Ok(24600)),
    (87808, "11", Ok(965888), Ok(965888), Ok(7983)),
    (5, "0.5", Ok(2), Ok(2), Ok(10)),
    (15, "0.5", Ok(8), Ok(8), Ok(30)),
    (25, "0.5", Ok(12), Ok(12), Ok(50)),
    (-5, "0.5", Ok(-2), Ok(-2), Ok(-10)),
    (-15, "0.5", Ok(-8), Ok(-8), Ok(-30)),
    (1, "0.3", Ok(0), Ok(0), Ok(3)),
    (12345, "-1.5", Ok(-18518), Ok(-18518), Ok(-8230)),
    (
        9223372036854775807,
        "2",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(4611686018427387904),
    ),
    (
        9223372036854775807,
        "1",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
    ),
    (
        9223372036854775807,
        "0.5",
        Ok(4611686018427387904),
        Ok(4611686018427387904),
        Err(("22003", "money out of range")),
    ),
    (9223372036854775807, "-1", Ok(MIN), Ok(MIN), Ok(MIN)),
    (
        4200,
        "inf",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        4200,
        "-inf",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        4200,
        "nan",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
    ),
    (
        0,
        "inf",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        0,
        "nan",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
    ),
    (0, "0", Ok(0), Ok(0), Err(("22012", "division by zero"))),
    (5, "0", Ok(0), Ok(0), Err(("22012", "division by zero"))),
    (5, "-0", Ok(0), Ok(0), Err(("22012", "division by zero"))),
    (
        1,
        "1e-320",
        Ok(0),
        Ok(0),
        Err(("22003", "value out of range: overflow")),
    ),
    (
        1,
        "1e300",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        1,
        "1e-300",
        Ok(0),
        Ok(0),
        Err(("22003", "money out of range")),
    ),
    (
        4611686018427387904,
        "2",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(2305843009213693952),
    ),
    (
        4611686018427387904,
        "-2",
        Ok(MIN),
        Ok(MIN),
        Ok(-2305843009213693952),
    ),
    (
        4611686018427387904,
        "1.9999999999999998",
        Ok(9223372036854774784),
        Ok(9223372036854774784),
        Ok(2305843009213694464),
    ),
    (
        -100,
        "1.17549435e-38",
        Ok(0),
        Ok(0),
        Err(("22003", "money out of range")),
    ),
    (
        3,
        "9223372036854775807",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        1,
        "9223372036854774784",
        Ok(9223372036854774784),
        Ok(9223372036854774784),
        Ok(0),
    ),
    (1, "-9223372036854775808", Ok(MIN), Ok(MIN), Ok(0)),
    (
        1,
        "9223372036854775808",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
];

#[test]
fn money_and_float8() {
    for (c, float, mul, float_mul, div) in MONEY_AND_FLOAT8 {
        let f = datum::float8(float.parse().unwrap());
        check("cash_mul_flt8", &[cash(*c), f.clone()], mul, cash_of);
        check("flt8_mul_cash", &[f.clone(), cash(*c)], float_mul, cash_of);
        check("cash_div_flt8", &[cash(*c), f], div, cash_of);
    }
}

/// As [MONEY_AND_FLOAT8], for a `float4`.
#[allow(clippy::type_complexity)]
const MONEY_AND_FLOAT4: &[(i64, &str, Answer<i64>, Answer<i64>, Answer<i64>)] = &[
    (12300, "2", Ok(24600), Ok(24600), Ok(6150)),
    (12300, "0.5", Ok(6150), Ok(6150), Ok(24600)),
    (87808, "11", Ok(965888), Ok(965888), Ok(7983)),
    (1, "0.3", Ok(0), Ok(0), Ok(3)),
    (10, "0.1", Ok(1), Ok(1), Ok(100)),
    (
        1000000000,
        "0.1",
        Ok(100000001),
        Ok(100000001),
        Ok(9999999851),
    ),
    (12345, "-1.5", Ok(-18518), Ok(-18518), Ok(-8230)),
    (
        9223372036854775807,
        "2",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(4611686018427387904),
    ),
    (
        4200,
        "inf",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        4200,
        "-inf",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
    (
        4200,
        "nan",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
    ),
    (5, "0", Ok(0), Ok(0), Err(("22012", "division by zero"))),
    (
        -100,
        "1.175494e-38",
        Ok(0),
        Ok(0),
        Err(("22003", "money out of range")),
    ),
    (
        1,
        "1e-45",
        Ok(0),
        Ok(0),
        Err(("22003", "money out of range")),
    ),
    (
        1,
        "3.4e38",
        Err(("22003", "money out of range")),
        Err(("22003", "money out of range")),
        Ok(0),
    ),
];

#[test]
fn money_and_float4() {
    for (c, float, mul, float_mul, div) in MONEY_AND_FLOAT4 {
        let f = datum::float4(float.parse().unwrap());
        check("cash_mul_flt4", &[cash(*c), f.clone()], mul, cash_of);
        check("flt4_mul_cash", &[f.clone(), cash(*c)], float_mul, cash_of);
        check("cash_div_flt4", &[cash(*c), f], div, cash_of);
    }
}

/// `=`, `<>`, `<`, `<=`, `>`, `>=`, `cash_cmp`, `cashlarger` and
/// `cashsmaller` of two `money` values.
#[allow(clippy::type_complexity)]
const COMPARISONS: &[(i64, i64, bool, bool, bool, bool, bool, bool, i32, i64, i64)] = &[
    (1, 2, false, true, true, true, false, false, -1, 2, 1),
    (2, 1, false, true, false, false, true, true, 1, 2, 1),
    (2, 2, true, false, false, true, false, true, 0, 2, 2),
    (-1, 1, false, true, true, true, false, false, -1, 1, -1),
    (
        -9223372036854775807,
        9223372036854775807,
        false,
        true,
        true,
        true,
        false,
        false,
        -1,
        9223372036854775807,
        -9223372036854775807,
    ),
    (0, 0, true, false, false, true, false, true, 0, 0, 0),
];

#[test]
fn comparisons() {
    for (a, b, eq, ne, lt, le, gt, ge, cmp, larger, smaller) in COMPARISONS {
        let args = [cash(*a), cash(*b)];
        assert_eq!(run("cash_eq", &args), datum::bool(*eq), "{a} {b}");
        assert_eq!(run("cash_ne", &args), datum::bool(*ne), "{a} {b}");
        assert_eq!(run("cash_lt", &args), datum::bool(*lt), "{a} {b}");
        assert_eq!(run("cash_le", &args), datum::bool(*le), "{a} {b}");
        assert_eq!(run("cash_gt", &args), datum::bool(*gt), "{a} {b}");
        assert_eq!(run("cash_ge", &args), datum::bool(*ge), "{a} {b}");
        assert_eq!(int32(run("cash_cmp", &args)), *cmp, "{a} {b}");
        assert_eq!(run("cashlarger", &args), cash(*larger), "{a} {b}");
        assert_eq!(run("cashsmaller", &args), cash(*smaller), "{a} {b}");
    }
}

/// `select a::int4::money`.
const INT4_CASH: &[(i32, Answer<i64>)] = &[
    (0, Ok(0)),
    (1, Ok(100)),
    (-1, Ok(-100)),
    (1234567890, Ok(123456789000)),
    (-1234567890, Ok(-123456789000)),
    (2147483647, Ok(214748364700)),
    (-2147483648, Ok(-214748364800)),
];

/// `select a::int8::money`.
const INT8_CASH: &[(i64, Answer<i64>)] = &[
    (0, Ok(0)),
    (1, Ok(100)),
    (-1, Ok(-100)),
    (12345678901234567, Ok(1234567890123456700)),
    (-12345678901234567, Ok(-1234567890123456700)),
    (92233720368547758, Ok(9223372036854775800)),
    (92233720368547759, Err(("22003", "bigint out of range"))),
    (-92233720368547758, Ok(-9223372036854775800)),
    (-92233720368547759, Err(("22003", "bigint out of range"))),
    (9223372036854775807, Err(("22003", "bigint out of range"))),
    (MIN, Err(("22003", "bigint out of range"))),
];

#[test]
fn casts_from_integers() {
    for (amount, expected) in INT4_CASH {
        check("int4_cash", &[i(*amount)], expected, cash_of);
    }
    for (amount, expected) in INT8_CASH {
        check("int8_cash", &[i(*amount)], expected, cash_of);
    }
}

/// `select cash_send(m)`.
#[test]
fn binary_form() {
    for (raw, wire) in [
        (12345, [0, 0, 0, 0, 0, 0, 0x30, 0x39]),
        (-1, [0xff; 8]),
        (MIN, [0x80, 0, 0, 0, 0, 0, 0, 0]),
    ] {
        assert_eq!(run("cash_send", &[cash(raw)]), datum::bytea(wire.to_vec()));
        assert_eq!(run("cash_recv", &[datum::bytea(wire.to_vec())]), cash(raw));
    }
    assert_eq!(
        error_of("cash_recv", &[datum::bytea(vec![0; 7])]),
        ("08P01", "insufficient data left in message".to_string())
    );
}

/// Calls the port `symbol` in a session whose `lc_monetary` is `locale`.
fn call_in_locale(symbol: &str, locale: &str, args: &[Value]) -> Result<Value> {
    let session = FixedSession::default().set("lc_monetary", locale);
    oid_function_call(
        crate::functions::tests::row_of(symbol).oid,
        &Site::DIRECT,
        &session,
        args,
    )
}

/// `POSIX` is another name of the locale `C`. The server gives
/// `-$1,234,567.89` and `-$1,234.57` for both.
#[test]
fn the_posix_locale_is_the_c_locale() {
    for locale in ["C", "POSIX"] {
        assert_eq!(
            call_in_locale("cash_out", locale, &[cash(-123456789)]).unwrap(),
            datum::cstring("-$1,234,567.89")
        );
        assert_eq!(
            call_in_locale("cash_in", locale, &[datum::cstring("($1,234.567)")]).unwrap(),
            cash(-123457)
        );
    }
}

/// Each function that reads the conventions of the locale refuses a
/// locale that is not `C`. PostgreSQL has a result there.
#[test]
fn other_locales_are_refused() {
    let numeric = Value::Null;
    for (symbol, arg) in [
        ("cash_in", datum::cstring("1")),
        ("cash_out", cash(1)),
        ("int4_cash", i(1)),
        ("int8_cash", i(1)),
        ("cash_numeric", cash(1)),
        ("numeric_cash", numeric),
    ] {
        // `numeric_cash` is strict, so the test calls the port itself.
        let row = crate::functions::tests::row_of(symbol);
        let port = crate::functions::implementation(row.oid).unwrap();
        let session = FixedSession::default().set("lc_monetary", "en_US.utf8");
        let args = [arg];
        let result = answer(port(&Call::new(&Site::DIRECT, &session, &args)));
        assert_eq!(
            result,
            Err((
                "0A000".to_string(),
                "the lc_monetary locale \"en_US.utf8\" is not supported".to_string()
            )),
            "{symbol}"
        );
    }
}

// The pg_proc row of the output function of `numeric`.
const F_NUMERIC_OUT: Oid = 1702;

/// The pg_proc rows that the ports call by their oid.
#[test]
fn the_functions_of_other_files() {
    for (oid, symbol) in [
        (F_INT8MUL, "int8mul"),
        (F_NUMERIC_ROUND, "numeric_round"),
        (F_NUMERIC_MUL, "numeric_mul"),
        (F_NUMERIC_DIV, "numeric_div"),
        (F_NUMERIC_INT8, "numeric_int8"),
        (F_INT8_NUMERIC, "int8_numeric"),
        (F_NUMERIC_IN, "numeric_in"),
        (F_NUMERIC_OUT, "numeric_out"),
    ] {
        assert_eq!(PgProc::by_oid(oid).unwrap().prosrc, symbol);
    }
}

/// Whether the functions of `numeric` that the casts call have ports.
fn numeric_is_ported() -> bool {
    [
        F_NUMERIC_ROUND,
        F_NUMERIC_MUL,
        F_NUMERIC_DIV,
        F_NUMERIC_INT8,
        F_INT8_NUMERIC,
        F_NUMERIC_IN,
        F_NUMERIC_OUT,
    ]
    .into_iter()
    .all(|function| crate::functions::implementation(function).is_some())
}

/// `select a::numeric::money`: the text of the numeric and the integer of
/// the money.
const NUMERIC_CASH: &[(&str, Answer<i64>)] = &[
    ("0", Ok(0)),
    ("1", Ok(100)),
    ("-1", Ok(-100)),
    ("12345678901234567", Ok(1234567890123456700)),
    ("-12345678901234567", Ok(-1234567890123456700)),
    ("1.005", Ok(101)),
    ("1.004", Ok(100)),
    ("-1.005", Ok(-101)),
    ("0.005", Ok(1)),
    ("0.0049", Ok(0)),
    ("92233720368547758.07", Ok(9223372036854775807)),
    ("92233720368547758.074", Ok(9223372036854775807)),
    (
        "92233720368547758.075",
        Err(("22003", "bigint out of range")),
    ),
    ("-92233720368547758.08", Ok(MIN)),
    (
        "-92233720368547758.085",
        Err(("22003", "bigint out of range")),
    ),
    ("NaN", Err(("0A000", "cannot convert NaN to bigint"))),
    (
        "Infinity",
        Err(("0A000", "cannot convert infinity to bigint")),
    ),
    (
        "-Infinity",
        Err(("0A000", "cannot convert infinity to bigint")),
    ),
    ("1e30", Err(("22003", "bigint out of range"))),
    ("123.456", Ok(12346)),
];

/// `select m::numeric`: the integer of the money and the text of the
/// numeric.
const CASH_NUMERIC: &[(i64, &str)] = &[
    (0, "0.00"),
    (1, "0.01"),
    (-1, "-0.01"),
    (100, "1.00"),
    (12345, "123.45"),
    (-12345, "-123.45"),
    (1234567890123456700, "12345678901234567.00"),
    (-1234567890123456700, "-12345678901234567.00"),
    (9223372036854775807, "92233720368547758.07"),
    (-9223372036854775807, "-92233720368547758.07"),
    (10, "0.10"),
    (-10, "-0.10"),
    (120, "1.20"),
    (MIN, "-92233720368547758.08"),
];

/// The casts to and from `numeric` call functions of `numeric.c` by their
/// oid. While those functions have no port, the casts fail with 0A000.
/// When they have ports, this test compares the casts with the server.
#[test]
fn casts_to_and_from_numeric() {
    let session = FixedSession::default();
    let call_function =
        |function: Oid, args: &[Value]| oid_function_call(function, &Site::DIRECT, &session, args);
    if !numeric_is_ported() {
        let Raised(code, _) = error_of("cash_numeric", &[cash(12345)]);
        assert_eq!(code, "0A000");
        return;
    }
    for (text, expected) in NUMERIC_CASH {
        let numeric = call_function(F_NUMERIC_IN, &[datum::cstring(*text), i(0), i(-1)]).unwrap();
        check("numeric_cash", &[numeric], expected, cash_of);
    }
    for (raw, text) in CASH_NUMERIC {
        let numeric = run("cash_numeric", &[cash(*raw)]);
        assert_eq!(
            call_function(F_NUMERIC_OUT, &[numeric]).unwrap(),
            datum::cstring(*text),
            "{raw}"
        );
    }
}
