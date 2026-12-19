//! `concat`, `concat_ws` and `format` of `varlena.c`: the functions with a
//! `VARIADIC "any"` argument, which write each argument with the output
//! function of its type.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use super::{append_binary_string_info, array_to_text_internal, text_length, text_of_string_info};
use crate::functions::arrayfuncs::{deconstruct_array, getarg_arraytype};
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_NULL_VALUE_NOT_ALLOWED,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
};
use crate::functions::lsyscache::{get_type_io_data, IOFuncSelector, INT2OID, INT4OID};
use crate::functions::numutils::pg_strtoint32;
use crate::functions::quote::{quote_all_identifiers, quote_identifier, quote_literal_cstr};

/// `concat(VARIADIC "any")`: the text of each argument that is not NULL.
pub(super) fn text_concat(call: &Call<'_>) -> Result<Value> {
    match concat_internal("", 0, call)? {
        Some(result) => Ok(datum::text(result)),
        None => Ok(Value::Null),
    }
}

/// `concat_ws(text, VARIADIC "any")`: [text_concat] with the first argument
/// between two texts.
pub(super) fn text_concat_ws(call: &Call<'_>) -> Result<Value> {
    // The separator is NULL: the result is NULL.
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    match concat_internal(call.text(0), 1, call)? {
        Some(result) => Ok(datum::text(result)),
        None => Ok(Value::Null),
    }
}

/// `format(text, VARIADIC "any")`: the first argument with the text of an
/// argument in the place of each `%s`, `%I` and `%L`.
pub(super) fn text_format(call: &Call<'_>) -> Result<Value> {
    // The format is NULL: the result is NULL.
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    // The elements of the array of a VARIADIC call and their type. Each
    // element is one argument. A NULL array has no elements.
    let elements = call.variadic().then(|| {
        if call.is_null(1) {
            (Vec::new(), INVALID_OID)
        } else {
            let arr = getarg_arraytype(call, 1);
            let element_type = arr.elemtype();
            (deconstruct_array(arr), element_type)
        }
    });
    let elements = elements.as_ref();
    let nargs = match elements {
        Some((elements, _)) => elements.len() as i64 + 1,
        None => call.nargs() as i64,
    };
    let fmt = call.text(0);
    let bytes = fmt.as_bytes();
    let end_ptr = bytes.len();
    let mut str = Vec::new();
    // The number of the next argument to use.
    let mut arg: i64 = 1;
    let mut cp = 0;
    while cp < end_ptr {
        // A byte that is not `%` is a byte of the result.
        if bytes[cp] != b'%' {
            append_binary_string_info(&mut str, &bytes[cp..=cp])?;
            cp += 1;
            continue;
        }
        advance_parse_pointer(&mut cp, end_ptr)?;
        // `%%` is one `%`.
        if bytes[cp] == b'%' {
            append_binary_string_info(&mut str, b"%")?;
            cp += 1;
            continue;
        }
        let spec = text_format_parse_format(bytes, &mut cp)?;
        // The parser stops at the type of the conversion. Refuse a wrong
        // type before the arguments are read, as PostgreSQL does.
        let conversion = bytes[cp];
        if !matches!(conversion, b's' | b'I' | b'L') {
            let specifier = fmt[cp..].chars().next().expect("a character");
            return Err(Report::new(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("unrecognized format() type specifier \"{specifier}\""),
            )
            .hint("For a single \"%\" use \"%%\".")
            .into());
        }
        let mut width = spec.width;
        // The width is an argument: `*` or `*n$`.
        if let Some(widthpos) = spec.widthpos {
            if widthpos > 0 {
                arg = i64::from(widthpos);
            }
            let (value, typid) = format_argument(call, elements, arg, nargs)?;
            arg += 1;
            width = match value {
                Value::Null => 0,
                value if typid == INT4OID => datum::get_int32(value),
                value if typid == INT2OID => i32::from(datum::get_int16(value)),
                value => pg_strtoint32(&output_function_call(call, typid, value)?)?,
            };
        }
        if let Some(argpos) = spec.argpos {
            arg = i64::from(argpos);
        }
        let (value, typid) = format_argument(call, elements, arg, nargs)?;
        arg += 1;
        text_format_string_conversion(call, &mut str, conversion, typid, value, spec.minus, width)?;
        cp += 1;
    }
    Ok(datum::text(text_of_string_info(str)))
}

/// `format(text)`.
pub(super) fn text_format_nv(call: &Call<'_>) -> Result<Value> {
    text_format(call)
}

/// `concat_internal`: the texts of the arguments from `argidx` that are not
/// NULL, with `sepstr` between two of them. None when the result is NULL.
fn concat_internal(sepstr: &str, argidx: usize, call: &Call<'_>) -> Result<Option<String>> {
    if call.variadic() {
        // A NULL array of a VARIADIC call: the result is NULL.
        if call.is_null(argidx) {
            return Ok(None);
        }
        // The call is the same as `array_to_string`, which leaves the NULL
        // elements out as the loop below does.
        let arr = getarg_arraytype(call, argidx);
        return array_to_text_internal(call, arr, sepstr, None).map(Some);
    }
    let mut str = Vec::new();
    let mut first_arg = true;
    for i in argidx..call.nargs() {
        if call.is_null(i) {
            continue;
        }
        let valtype = call.arg_type(i);
        assert!(
            valtype != INVALID_OID,
            "could not determine data type of concat() input"
        );
        if first_arg {
            first_arg = false;
        } else {
            append_binary_string_info(&mut str, sepstr.as_bytes())?;
        }
        let text = output_function_call(call, valtype, call.datum(i))?;
        append_binary_string_info(&mut str, text.as_bytes())?;
    }
    Ok(Some(text_of_string_info(str)))
}

/// `getTypeOutputInfo` and `OutputFunctionCall`: the text of `value`, which
/// has the type `typid`.
fn output_function_call(call: &Call<'_>, typid: Oid, value: &Value) -> Result<String> {
    let output = get_type_io_data(call.session(), typid, IOFuncSelector::Output)?;
    let result = call.oid_function_call(output.func, INVALID_OID, std::slice::from_ref(value))?;
    Ok(datum::get_text(&result).to_string())
}

/// One conversion of a format, from after the `%` to before its type.
struct FormatSpec {
    /// The number of the argument to write (`n$`), or None for the next
    /// argument.
    argpos: Option<i32>,
    /// The number of the argument that is the width (`*n$`), 0 for the next
    /// argument (`*`), or None when the format has the width or none.
    widthpos: Option<i32>,
    /// The flag `-`: the text is at the left of the field.
    minus: bool,
    /// The width that the format has, or 0.
    width: i32,
}

/// `ADVANCE_PARSE_POINTER`: moves to the next byte of the format, which
/// must exist.
fn advance_parse_pointer(ptr: &mut usize, end_ptr: usize) -> Result<()> {
    *ptr += 1;
    if *ptr >= end_ptr {
        return Err(Report::new(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "unterminated format() type specifier",
        )
        .hint("For a single \"%\" use \"%%\".")
        .into());
    }
    Ok(())
}

/// `text_format_parse_digits`: reads a number at `ptr`. None when there is
/// no digit.
fn text_format_parse_digits(fmt: &[u8], ptr: &mut usize) -> Result<Option<i32>> {
    let mut found = false;
    let mut val: i32 = 0;
    while fmt[*ptr].is_ascii_digit() {
        let digit = i32::from(fmt[*ptr] - b'0');
        val = val
            .checked_mul(10)
            .and_then(|val| val.checked_add(digit))
            .ok_or_else(|| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "number is out of range"))?;
        advance_parse_pointer(ptr, fmt.len())?;
        found = true;
    }
    Ok(found.then_some(val))
}

/// `text_format_parse_format`: reads the part of a conversion before its
/// type, `[n$][-][width]` where the width is a number, `*` or `*n$`. `ptr`
/// is after the `%` at the start, and at the type at the end.
fn text_format_parse_format(fmt: &[u8], ptr: &mut usize) -> Result<FormatSpec> {
    let end_ptr = fmt.len();
    let mut spec = FormatSpec {
        argpos: None,
        widthpos: None,
        minus: false,
        width: 0,
    };
    let argument_zero = || {
        ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "format specifies argument 0, but arguments are numbered from 1",
        )
    };
    // A number at the start is the argument when `$` follows it. If not, it
    // is the width, and the conversion has nothing more.
    if let Some(n) = text_format_parse_digits(fmt, ptr)? {
        if fmt[*ptr] != b'$' {
            spec.width = n;
            return Ok(spec);
        }
        spec.argpos = Some(n);
        if n == 0 {
            return Err(argument_zero());
        }
        advance_parse_pointer(ptr, end_ptr)?;
    }
    while fmt[*ptr] == b'-' {
        spec.minus = true;
        advance_parse_pointer(ptr, end_ptr)?;
    }
    if fmt[*ptr] == b'*' {
        advance_parse_pointer(ptr, end_ptr)?;
        match text_format_parse_digits(fmt, ptr)? {
            Some(n) => {
                if fmt[*ptr] != b'$' {
                    return Err(ereport(
                        ERRCODE_INVALID_PARAMETER_VALUE,
                        "width argument position must be ended by \"$\"",
                    ));
                }
                spec.widthpos = Some(n);
                if n == 0 {
                    return Err(argument_zero());
                }
                advance_parse_pointer(ptr, end_ptr)?;
            }
            None => spec.widthpos = Some(0),
        }
    } else if let Some(n) = text_format_parse_digits(fmt, ptr)? {
        spec.width = n;
    }
    Ok(spec)
}

/// The value and the type of the argument with the number `arg` of a call
/// of `format` that has `nargs` arguments. `elements` has the elements of
/// the array of a `VARIADIC` call and their type.
fn format_argument<'a>(
    call: &Call<'a>,
    elements: Option<&'a (Vec<Value>, Oid)>,
    arg: i64,
    nargs: i64,
) -> Result<(&'a Value, Oid)> {
    if arg >= nargs {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "too few arguments for format()",
        ));
    }
    let arg = arg as usize;
    if let Some((elements, element_type)) = elements {
        return Ok((&elements[arg - 1], *element_type));
    }
    let typid = call.arg_type(arg);
    assert!(
        typid != INVALID_OID,
        "could not determine data type of format() input"
    );
    Ok((call.datum(arg), typid))
}

/// `text_format_string_conversion`: writes `value` for the conversion `%s`,
/// `%I` or `%L`.
fn text_format_string_conversion(
    call: &Call<'_>,
    buf: &mut Vec<u8>,
    conversion: u8,
    typid: Oid,
    value: &Value,
    minus: bool,
    width: i32,
) -> Result<()> {
    if matches!(value, Value::Null) {
        return match conversion {
            b's' => text_format_append_string(buf, "", minus, width),
            b'L' => text_format_append_string(buf, "NULL", minus, width),
            _ => Err(ereport(
                ERRCODE_NULL_VALUE_NOT_ALLOWED,
                "null values cannot be formatted as an SQL identifier",
            )),
        };
    }
    let str = output_function_call(call, typid, value)?;
    match conversion {
        b'I' => {
            let quoted = quote_identifier(&str, quote_all_identifiers(call));
            text_format_append_string(buf, &quoted, minus, width)
        }
        b'L' => text_format_append_string(buf, &quote_literal_cstr(&str), minus, width),
        _ => text_format_append_string(buf, &str, minus, width),
    }
}

/// `text_format_append_string`: writes `str` in a field of `width`
/// characters. The spaces are after the text when the width is negative or
/// the conversion has the flag `-`, and before it if not.
fn text_format_append_string(buf: &mut Vec<u8>, str: &str, minus: bool, width: i32) -> Result<()> {
    if width == 0 {
        return append_binary_string_info(buf, str.as_bytes());
    }
    let align_to_left = width < 0 || minus;
    // The least int4 has no positive value.
    let width = width
        .checked_abs()
        .ok_or_else(|| ereport(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, "number is out of range"))?;
    let spaces = (width - text_length(str)).max(0) as usize;
    if align_to_left {
        append_binary_string_info(buf, str.as_bytes())?;
        append_string_info_spaces(buf, spaces)
    } else {
        append_string_info_spaces(buf, spaces)?;
        append_binary_string_info(buf, str.as_bytes())
    }
}

/// `appendStringInfoSpaces` of `src/common/stringinfo.c`.
fn append_string_info_spaces(buf: &mut Vec<u8>, count: usize) -> Result<()> {
    super::enlarge_string_info(buf.len(), count)?;
    buf.resize(buf.len() + count, b' ');
    Ok(())
}

#[cfg(test)]
mod tests {
    use turso_core::Value;

    use crate::functions::arrayfuncs::tests::array;
    use crate::functions::varlena::testing::*;
    use crate::functions::{oid_function_call, FixedSession, Site};

    #[test]
    #[rustfmt::skip]
    fn concat_and_concat_ws() {
        ok_any("text_concat", DEFAULT, &[(25, t("a"))], t("a"));
        ok_any("text_concat", DEFAULT, &[(25, t("a")), (25, t("b")), (25, t("c"))], t("abc"));
        ok_any("text_concat", DEFAULT, &[(25, t("a")), (25, null()), (25, t("c"))], t("ac"));
        ok_any("text_concat", DEFAULT, &[(25, null())], t(""));
        ok_any("text_concat", DEFAULT, &[(25, null()), (23, null())], t(""));
        ok_any("text_concat", DEFAULT, &[(25, t("a")), (23, i(1)), (21, i(-2)), (19, t("nm")), (1043, t("vc")), (1042, t("bp  "))], t("a1-2nmvcbp  "));
        ok_any("text_concat", DEFAULT, &[(23, i(1)), (23, i(2))], t("12"));
        ok_any("text_concat", DEFAULT, &[(17, bx("006162"))], t("\\x006162"));
        ok_any("text_concat", DEFAULT, &[(25, t("hé")), (25, t("")), (25, t("\u{1f600}"))], t("hé\u{1f600}"));
        ok_any("text_concat", DEFAULT, &[(705, t("abc"))], t("abc"));
        ok_any("text_concat_ws", DEFAULT, &[(25, t(",")), (25, t("a"))], t("a"));
        ok_any("text_concat_ws", DEFAULT, &[(25, t(",")), (25, t("a")), (25, t("b")), (25, t("c"))], t("a,b,c"));
        ok_any("text_concat_ws", DEFAULT, &[(25, t(",")), (25, t("a")), (25, null()), (25, t("c"))], t("a,c"));
        ok_any("text_concat_ws", DEFAULT, &[(25, t(",")), (25, null()), (25, null())], t(""));
        ok_any("text_concat_ws", DEFAULT, &[(25, t(",")), (25, null()), (25, t("b"))], t("b"));
        ok_any("text_concat_ws", DEFAULT, &[(25, t(",")), (25, t("")), (25, t(""))], t(","));
        ok_any("text_concat_ws", DEFAULT, &[(25, null()), (25, t("a")), (25, t("b"))], null());
        ok_any("text_concat_ws", DEFAULT, &[(25, t("")), (25, t("a")), (23, i(5))], t("a5"));
        ok_any("text_concat_ws", DEFAULT, &[(25, t(" - ")), (23, i(1)), (21, i(2)), (19, t("x"))], t("1 - 2 - x"));
        ok_any("text_concat_ws", DEFAULT, &[(25, t("é")), (25, t("a")), (25, t("b"))], t("aéb"));
    }

    #[test]
    #[rustfmt::skip]
    fn format() {
        ok("text_format_nv", DEFAULT, &[t("")], t(""));
        ok("text_format_nv", DEFAULT, &[t("abc")], t("abc"));
        ok("text_format_nv", DEFAULT, &[t("100%%")], t("100%"));
        ok("text_format_nv", DEFAULT, &[t("%%%%")], t("%%"));
        ok("text_format_nv", DEFAULT, &[t("hé%%")], t("hé%"));
        err_full("text_format_nv", DEFAULT, &[t("%")], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err("text_format_nv", DEFAULT, &[t("%s")], "22023", "too few arguments for format()");
        err_full("text_format_nv", DEFAULT, &[t("a%")], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err("text_format_nv", DEFAULT, &[t("%I")], "22023", "too few arguments for format()");
        err_full("text_format_nv", DEFAULT, &[t("%5")], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err_full("text_format_nv", DEFAULT, &[t("%x")], "22023", "unrecognized format() type specifier \"x\"", None, Some("For a single \"%\" use \"%%\"."));
        ok("text_format_nv", DEFAULT, &[null()], null());
        ok_any("text_format", DEFAULT, &[(25, t("%s")), (25, t("a"))], t("a"));
        ok_any("text_format", DEFAULT, &[(25, t("%s%s")), (25, t("a")), (25, t("b"))], t("ab"));
        ok_any("text_format", DEFAULT, &[(25, t("%s")), (25, null())], t(""));
        ok_any("text_format", DEFAULT, &[(25, t("%I")), (25, t("abc"))], t("abc"));
        ok_any("text_format", DEFAULT, &[(25, t("%I")), (25, t("a b"))], t("\"a b\""));
        ok_any("text_format", DEFAULT, &[(25, t("%I")), (25, t("select"))], t("\"select\""));
        ok_any("text_format", DEFAULT, &[(25, t("%I")), (25, t("A\"b"))], t("\"A\"\"b\""));
        err_any("text_format", DEFAULT, &[(25, t("%I")), (25, null())], "22004", "null values cannot be formatted as an SQL identifier");
        ok_any("text_format", DEFAULT, &[(25, t("%I")), (23, i(5))], t("\"5\""));
        ok_any("text_format", DEFAULT, &[(25, t("%L")), (25, t("abc"))], t("'abc'"));
        ok_any("text_format", DEFAULT, &[(25, t("%L")), (25, t("it's"))], t("'it''s'"));
        ok_any("text_format", DEFAULT, &[(25, t("%L")), (25, t("a\\b"))], t("E'a\\\\b'"));
        ok_any("text_format", DEFAULT, &[(25, t("%L")), (25, null())], t("NULL"));
        ok_any("text_format", DEFAULT, &[(25, t("%L")), (23, i(5))], t("'5'"));
        ok_any("text_format", DEFAULT, &[(25, t("%s and %s")), (23, i(1)), (21, i(2))], t("1 and 2"));
        ok_any("text_format", DEFAULT, &[(25, t("%s")), (19, t("nm"))], t("nm"));
        ok_any("text_format", DEFAULT, &[(25, t("%s")), (1042, t("bp  "))], t("bp  "));
        ok_any("text_format", DEFAULT, &[(25, t("%s")), (17, bx("01ff"))], t("\\x01ff"));
        ok_any("text_format", DEFAULT, &[(25, t("%s")), (705, t("u"))], t("u"));
        ok_any("text_format", DEFAULT, &[(25, t("%2$s %1$s")), (25, t("a")), (25, t("b"))], t("b a"));
        err_any("text_format", DEFAULT, &[(25, t("%2$s %s")), (25, t("a")), (25, t("b"))], "22023", "too few arguments for format()");
        ok_any("text_format", DEFAULT, &[(25, t("%2$s %s")), (25, t("a")), (25, t("b")), (25, t("c"))], t("b c"));
        err_any("text_format", DEFAULT, &[(25, t("%1$s %s %s")), (25, t("a")), (25, t("b"))], "22023", "too few arguments for format()");
        ok_any("text_format", DEFAULT, &[(25, t("%1$s %1$s")), (25, t("a"))], t("a a"));
        err_any("text_format", DEFAULT, &[(25, t("%3$s")), (25, t("a")), (25, t("b"))], "22023", "too few arguments for format()");
        err_any("text_format", DEFAULT, &[(25, t("%0$s")), (25, t("a"))], "22023", "format specifies argument 0, but arguments are numbered from 1");
        err_any("text_format", DEFAULT, &[(25, t("%s %s")), (25, t("a"))], "22023", "too few arguments for format()");
        err("text_format", DEFAULT, &[t("%s")], "22023", "too few arguments for format()");
        ok_any("text_format", DEFAULT, &[(25, t("%10s|")), (25, t("abc"))], t("       abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%-10s|")), (25, t("abc"))], t("abc       |"));
        ok_any("text_format", DEFAULT, &[(25, t("%--10s|")), (25, t("abc"))], t("abc       |"));
        ok_any("text_format", DEFAULT, &[(25, t("%2s|")), (25, t("abc"))], t("abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%0s|")), (25, t("abc"))], t("abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%10s|")), (25, t("hé\u{1f600}"))], t("       hé\u{1f600}|"));
        ok_any("text_format", DEFAULT, &[(25, t("%-10I|")), (25, t("a b"))], t("\"a b\"     |"));
        ok_any("text_format", DEFAULT, &[(25, t("%10L|")), (25, null())], t("      NULL|"));
        ok_any("text_format", DEFAULT, &[(25, t("%10s|")), (25, null())], t("          |"));
        ok_any("text_format", DEFAULT, &[(25, t("%*s|")), (23, i(10)), (25, t("abc"))], t("       abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%*s|")), (23, i(-10)), (25, t("abc"))], t("abc       |"));
        ok_any("text_format", DEFAULT, &[(25, t("%-*s|")), (23, i(10)), (25, t("abc"))], t("abc       |"));
        ok_any("text_format", DEFAULT, &[(25, t("%-*s|")), (23, i(-10)), (25, t("abc"))], t("abc       |"));
        ok_any("text_format", DEFAULT, &[(25, t("%*s|")), (21, i(6)), (25, t("abc"))], t("   abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%*s|")), (25, t("6")), (25, t("abc"))], t("   abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%*s|")), (25, t(" 6 ")), (25, t("abc"))], t("   abc|"));
        err_any("text_format", DEFAULT, &[(25, t("%*s|")), (25, t("x")), (25, t("abc"))], "22P02", "invalid input syntax for type integer: \"x\"");
        err_any("text_format", DEFAULT, &[(25, t("%*s|")), (25, t("99999999999")), (25, t("abc"))], "22003", "value \"99999999999\" is out of range for type integer");
        ok_any("text_format", DEFAULT, &[(25, t("%*s|")), (23, null()), (25, t("abc"))], t("abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%*s|")), (23, i(0)), (25, t("abc"))], t("abc|"));
        err_any("text_format", DEFAULT, &[(25, t("%*s|")), (23, i(-2147483648)), (25, t("abc"))], "22003", "number is out of range");
        err_any("text_format", DEFAULT, &[(25, t("%*s|")), (23, i(5))], "22023", "too few arguments for format()");
        err_any("text_format", DEFAULT, &[(25, t("%*2$s|")), (25, t("abc")), (23, i(6))], "22023", "too few arguments for format()");
        ok_any("text_format", DEFAULT, &[(25, t("%1$*2$s|")), (25, t("abc")), (23, i(6))], t("   abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%2$*1$s|")), (23, i(6)), (25, t("abc"))], t("   abc|"));
        ok_any("text_format", DEFAULT, &[(25, t("%*1$s|")), (23, i(6)), (25, t("abc"))], t("   abc|"));
        err_any("text_format", DEFAULT, &[(25, t("%*1$s %s|")), (23, i(6)), (25, t("abc"))], "22023", "too few arguments for format()");
        err_any("text_format", DEFAULT, &[(25, t("%*3$s|")), (25, t("abc")), (23, i(6))], "22023", "too few arguments for format()");
        err_any("text_format", DEFAULT, &[(25, t("%*0$s|")), (25, t("abc"))], "22023", "format specifies argument 0, but arguments are numbered from 1");
        err_any("text_format", DEFAULT, &[(25, t("%*1s|")), (23, i(6)), (25, t("abc"))], "22023", "width argument position must be ended by \"$\"");
        ok_any("text_format", DEFAULT, &[(25, t("%1$-*2$s|")), (25, t("abc")), (23, i(6))], t("abc   |"));
        err_full_any("text_format", DEFAULT, &[(25, t("%1$")), (25, t("a"))], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%1")), (25, t("a"))], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%-")), (25, t("a"))], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%*")), (25, t("a"))], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%*1$")), (25, t("a"))], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%1$-")), (25, t("a"))], "22023", "unterminated format() type specifier", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%d")), (23, i(1))], "22023", "unrecognized format() type specifier \"d\"", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%1$d")), (23, i(1))], "22023", "unrecognized format() type specifier \"d\"", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%S")), (25, t("a"))], "22023", "unrecognized format() type specifier \"S\"", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%é")), (25, t("a"))], "22023", "unrecognized format() type specifier \"é\"", None, Some("For a single \"%\" use \"%%\"."));
        err_full_any("text_format", DEFAULT, &[(25, t("%5\u{1f600}")), (25, t("a"))], "22023", "unrecognized format() type specifier \"\u{1f600}\"", None, Some("For a single \"%\" use \"%%\"."));
        err_any("text_format", DEFAULT, &[(25, t("%99999999999s")), (25, t("a"))], "22003", "number is out of range");
        err("text_format", DEFAULT, &[t("%2147483647s")], "22023", "too few arguments for format()");
        err_any("text_format", DEFAULT, &[(25, t("%2147483648s")), (25, t("a"))], "22003", "number is out of range");
        err_any("text_format", DEFAULT, &[(25, t("%2147483648$s")), (25, t("a"))], "22003", "number is out of range");
        err_any("text_format", DEFAULT, &[(25, t("%2147483647$s")), (25, t("a"))], "22023", "too few arguments for format()");
        err_any("text_format", DEFAULT, &[(25, t("%*2147483648$s")), (25, t("a"))], "22003", "number is out of range");
        ok_any("text_format", DEFAULT, &[(25, t("%s %%")), (25, t("a"))], t("a %"));
        ok_any("text_format", DEFAULT, &[(25, t("%% %s")), (25, t("a"))], t("% a"));
        ok_any("text_format", DEFAULT, &[(25, t("hé %s \u{1f600}")), (25, t("é"))], t("hé é \u{1f600}"));
        ok_any("text_format", DEFAULT, &[(25, t("%s")), (25, t("a")), (25, t("unused"))], t("a"));
        ok_any("text_format", DEFAULT, &[(25, t("no spec")), (25, t("unused"))], t("no spec"));
        ok_any("text_format", DEFAULT, &[(25, t("%1$s %3$s")), (25, t("a")), (25, t("b")), (25, t("c"))], t("a c"));
        err_any("text_format", DEFAULT, &[(25, t("%3$s %s")), (25, t("a")), (25, t("b")), (25, t("c"))], "22023", "too few arguments for format()");
        ok_any("text_format", DEFAULT, &[(25, null()), (25, t("a"))], null());
    }

    /// The result of the port of `symbol` on a `VARIADIC` call.
    fn variadic(symbol: &str, args: &[Value]) -> turso_core::Result<Value> {
        let site = Site {
            variadic: true,
            ..Site::DIRECT
        };
        let row = row_of(symbol, args.len());
        oid_function_call(row.oid, &site, &FixedSession::default(), args)
    }

    /// `select concat(variadic null::text[]), concat_ws(',', variadic
    /// null::text[]), format('x%%', variadic null::text[])`, and
    /// `select format('%s', variadic null::text[])`.
    #[test]
    fn a_null_variadic_array_has_no_elements() {
        assert_eq!(variadic("text_concat", &[null()]).unwrap(), null());
        assert_eq!(
            variadic("text_concat_ws", &[t(","), null()]).unwrap(),
            null()
        );
        assert_eq!(
            variadic("text_format", &[t("x%%"), null()]).unwrap(),
            t("x%")
        );
        let result = variadic("text_format", &[t("%s"), null()]);
        check_error(
            result,
            "format",
            "22023",
            "too few arguments for format()",
            None,
            None,
        );
    }

    /// `select concat(variadic array[1,2,3])` and so on: each element of
    /// the array is one argument.
    #[test]
    #[rustfmt::skip]
    fn each_element_of_a_variadic_array_is_an_argument() {
        let ok = |symbol: &str, args: &[Value], expected: Value| {
            assert_eq!(variadic(symbol, args).unwrap(), expected, "{symbol} {args:?}");
        };
        let err = |symbol: &str, args: &[Value], code: &str, message: &str, hint: Option<&str>| {
            check_error(variadic(symbol, args), symbol, code, message, None, hint);
        };
        let ints = |text: &str| array(text, 23);
        let texts = |text: &str| array(text, 25);
        ok("text_concat", &[ints("{1,2,3}")], t("123"));
        ok("text_concat", &[texts("{a,b,NULL,c}")], t("abc"));
        ok("text_concat", &[ints("{}")], t(""));
        ok("text_concat", &[texts("{NULL}")], t(""));
        ok("text_concat", &[ints("{{1,2},{3,4}}")], t("1234"));
        ok("text_concat_ws", &[t(","), ints("{1,2,3}")], t("1,2,3"));
        ok("text_concat_ws", &[t("-"), texts("{a,NULL,c}")], t("a-c"));
        ok("text_concat_ws", &[t(","), ints("{}")], t(""));
        ok("text_concat_ws", &[null(), ints("{1,2}")], null());
        ok("text_concat_ws", &[t(""), texts("{x,y}")], t("xy"));
        ok("text_format", &[t("%s %s"), texts("{a,b}")], t("a b"));
        ok("text_format", &[t("%2$s %1$s"), ints("{1,2}")], t("2 1"));
        ok("text_format", &[t("%s"), texts("{NULL}")], t(""));
        ok("text_format", &[t("%L|%I"), texts(r#"{it's,"a b"}"#)], t("'it''s'|\"a b\""));
        ok("text_format", &[t("x%%"), texts("{}")], t("x%"));
        ok("text_format", &[t("%*s|"), ints("{5,7}")], t("    7|"));
        ok("text_format", &[t("%*s|"), texts("{5,ab}")], t("   ab|"));
        ok("text_format", &[t("%-*s|"), ints("{4,1}")], t("1   |"));
        ok("text_format", &[t("%3$s"), ints("{{1,2},{3,4}}")], t("3"));
        ok("text_format", &[t("%s"), ints("[5:6]={7,8}")], t("7"));
        ok("text_format", &[t("%*s|"), texts("{NULL,ab}")], t("ab|"));
        ok("text_format", &[null(), texts("{a}")], null());
        ok("text_format", &[t("%s %s %s"), array("{1.5,-2,NaN}", 701)], t("1.5 -2 NaN"));
        ok("text_format", &[t("%1$s %s %3$s %s"), ints("{1,2,3,4}")], t("1 2 3 4"));
        err("text_format", &[t("%s"), texts("{}")], "22023", "too few arguments for format()", None);
        err("text_format", &[t("%s %s"), texts("{a}")], "22023", "too few arguments for format()", None);
        err("text_format", &[t("%I"), texts("{NULL}")], "22004", "null values cannot be formatted as an SQL identifier", None);
        err("text_format", &[t("%*s"), texts("{x,y}")], "22P02", "invalid input syntax for type integer: \"x\"", None);
        err("text_format", &[t("%d"), ints("{1}")], "22023", "unrecognized format() type specifier \"d\"", Some("For a single \"%\" use \"%%\"."));
    }
}
