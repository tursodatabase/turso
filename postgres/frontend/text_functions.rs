//! The string functions of PostgreSQL that write their arguments of type
//! `any` with the output function of the type of each argument. They are
//! ported from `varlena.c`, and get the type name of each argument after the
//! arguments (see `ExternalFunc::receiving_argument_types`).

use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::functions::{pg_scalar_function, quote_literal};
use crate::pg_type::IntegerType;
use crate::text::output_function_call;
use std::sync::Arc;
use turso_core::dialect::ScalarFuncContext;
use turso_core::native_ext::FunctionArity;
use turso_core::{
    array_values_from_any, Connection, ExternalFunc, Numeric, Register, Result, Value,
};
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NULL_VALUE_NOT_ALLOWED,
    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

pub(crate) fn register_text_functions(options: turso_core::OpenOptions) -> turso_core::OpenOptions {
    options
        .extension_function(text_function(
            "concat",
            FunctionArity::AtLeast(1),
            exec_concat,
        ))
        .extension_function(text_function(
            "concat_ws",
            FunctionArity::AtLeast(2),
            exec_concat_ws,
        ))
        .extension_function(text_function(
            "format",
            FunctionArity::AtLeast(1),
            exec_format,
        ))
        .extension_function(text_function(
            "array_to_string",
            FunctionArity::OneOf(&[2, 3]),
            exec_array_to_string,
        ))
}

fn text_function(
    name: &'static str,
    arity: FunctionArity,
    step: fn(&ScalarFuncContext<'_>, &[Register]) -> Result<Option<String>>,
) -> ExternalFunc {
    pg_scalar_function(name, arity, true, step).receiving_argument_types()
}

/// `text_concat`: the arguments joined, with NULL arguments left out.
fn exec_concat(context: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    concat_internal(context.connection, "", 0, args).map(Some)
}

/// `text_concat_ws`: the arguments after the first joined with the first,
/// with NULL arguments left out. NULL when the separator is NULL.
fn exec_concat_ws(context: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    let connection = context.connection;
    let (values, types) = args.split_at(args.len() / 2);
    let Some(separator) = output_function_call(
        connection,
        values[0].get_value(),
        &types[0].get_value().to_string(),
    )?
    else {
        return Ok(None);
    };
    concat_internal(connection, &separator, 1, args).map(Some)
}

/// `concat_internal`: `args` are the values, then the type name of each.
fn concat_internal(
    connection: &Arc<Connection>,
    separator: &str,
    first_argument: usize,
    args: &[Register],
) -> Result<String> {
    let (values, types) = args.split_at(args.len() / 2);
    let mut joined = String::new();
    let mut first = true;
    for (value, type_name) in values.iter().zip(types).skip(first_argument) {
        let Some(text) = output_function_call(
            connection,
            value.get_value(),
            &type_name.get_value().to_string(),
        )?
        else {
            continue;
        };
        if !first {
            joined.push_str(separator);
        }
        first = false;
        joined.push_str(&text);
    }
    Ok(joined)
}

/// `array_to_text` and `array_to_text_null`: the elements of an array, each
/// written with the output function of the element type, joined with a
/// separator. NULL elements are left out, or written as the third argument.
/// NULL when the array or the separator is NULL.
fn exec_array_to_string(
    context: &ScalarFuncContext<'_>,
    args: &[Register],
) -> Result<Option<String>> {
    let connection = context.connection;
    let (values, types) = args.split_at(args.len() / 2);
    let array = values[0].get_value();
    let separator = text_argument(connection, &values[1], &types[1])?;
    let (Some(separator), false) = (separator, matches!(array, Value::Null)) else {
        return Ok(None);
    };
    let null_string = match values.get(2) {
        Some(value) => text_argument(connection, value, &types[2])?,
        None => None,
    };
    let array_type = types[0].get_value().to_string();
    let element_type = array_type.trim_end_matches("[]");
    let written_dimensions = (array_type.len() - element_type.len()) / 2;
    let dimensions = match (written_dimensions, array_type.as_str()) {
        (0, "anyarray") => 1,
        (dimensions, _) => dimensions,
    };
    let mut elements = Vec::new();
    if dimensions == 0 || !flatten_array(array, dimensions, &mut elements) {
        return Err(crate::functions::undefined_function(
            "array_to_string",
            &types
                .iter()
                .map(|ty| ty.get_value().to_string())
                .collect::<Vec<_>>()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
        ));
    }
    let mut joined = String::new();
    let mut printed = false;
    for element in &elements {
        let text = match output_function_call(connection, element, element_type)? {
            Some(text) => text,
            None => match &null_string {
                Some(null_string) => null_string.clone(),
                None => continue,
            },
        };
        if printed {
            joined.push_str(&separator);
        }
        joined.push_str(&text);
        printed = true;
    }
    Ok(Some(joined))
}

/// The text of a `text` argument. None for NULL.
fn text_argument(
    connection: &Arc<Connection>,
    value: &Register,
    type_name: &Register,
) -> Result<Option<String>> {
    output_function_call(
        connection,
        value.get_value(),
        &type_name.get_value().to_string(),
    )
}

/// Appends the elements of `array`, which has `dimensions` dimensions, in
/// storage order. False when `array` is not an array.
fn flatten_array(array: &Value, dimensions: usize, elements: &mut Vec<Value>) -> bool {
    let Some(items) = array_values_from_any(array) else {
        return false;
    };
    for item in items {
        if dimensions > 1 && !matches!(item, Value::Null) {
            if !flatten_array(&item, dimensions - 1, elements) {
                return false;
            }
        } else {
            elements.push(item);
        }
    }
    true
}

fn error(sqlstate: &'static str, message: impl Into<String>) -> turso_core::LimboError {
    sqlstate_error(sqlstate, message, None)
}

const FORMAT_HINT: &str = "For a single \"%\" use \"%%\".";

/// `text_format`: the format string with each `%s`, `%I` and `%L` replaced by
/// an argument written with the output function of its type. NULL when the
/// format string is NULL.
fn exec_format(context: &ScalarFuncContext<'_>, args: &[Register]) -> Result<Option<String>> {
    let connection = context.connection;
    let (values, types) = args.split_at(args.len() / 2);
    let Some(format) = text_argument(connection, &values[0], &types[0])? else {
        return Ok(None);
    };
    let chars: Vec<char> = format.chars().collect();
    let mut formatter = Formatter {
        connection,
        values,
        types,
        chars: &chars,
        position: 0,
        next_argument: 1,
    };
    formatter.run().map(Some)
}

struct Formatter<'a> {
    connection: &'a Arc<Connection>,
    values: &'a [Register],
    types: &'a [Register],
    chars: &'a [char],
    position: usize,
    next_argument: usize,
}

/// What `text_format_parse_format` reads: `argpos` and `widthpos` are -1 when
/// absent, and `widthpos` is 0 for `*` with no position.
struct Specifier {
    argument_position: i64,
    width_position: i64,
    align_left: bool,
    width: i32,
}

impl Formatter<'_> {
    fn run(&mut self) -> Result<String> {
        let mut out = String::new();
        while self.position < self.chars.len() {
            if self.chars[self.position] != '%' {
                out.push(self.chars[self.position]);
                self.position += 1;
                continue;
            }
            self.advance()?;
            if self.chars[self.position] == '%' {
                out.push('%');
                self.position += 1;
                continue;
            }
            let specifier = self.parse_format()?;
            let conversion = self.chars[self.position];
            if !"sIL".contains(conversion) {
                return Err(sqlstate_error_with_hint(
                    SQLSTATE_INVALID_PARAMETER_VALUE,
                    format!("unrecognized format() type specifier \"{conversion}\""),
                    FORMAT_HINT,
                ));
            }
            let mut width = specifier.width;
            if specifier.width_position >= 0 {
                if specifier.width_position > 0 {
                    self.next_argument = specifier.width_position as usize;
                }
                let index = self.take_argument()?;
                width = self.width_of_argument(index)?;
            }
            if specifier.argument_position > 0 {
                self.next_argument = specifier.argument_position as usize;
            }
            let index = self.take_argument()?;
            self.append_conversion(&mut out, conversion, index, specifier.align_left, width)?;
            self.position += 1;
        }
        Ok(out)
    }

    /// `ADVANCE_PARSE_POINTER`.
    fn advance(&mut self) -> Result<()> {
        self.position += 1;
        if self.position >= self.chars.len() {
            return Err(sqlstate_error_with_hint(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                "unterminated format() type specifier",
                FORMAT_HINT,
            ));
        }
        Ok(())
    }

    /// The index of the argument at the next position, which moves on.
    fn take_argument(&mut self) -> Result<usize> {
        let index = self.next_argument;
        if index >= self.values.len() {
            return Err(error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                "too few arguments for format()",
            ));
        }
        self.next_argument += 1;
        Ok(index)
    }

    /// `text_format_parse_digits`.
    fn parse_digits(&mut self) -> Result<Option<i32>> {
        let mut found = false;
        let mut number: i32 = 0;
        while self.chars[self.position].is_ascii_digit() {
            let digit = self.chars[self.position] as i32 - '0' as i32;
            number = number
                .checked_mul(10)
                .and_then(|number| number.checked_add(digit))
                .ok_or_else(|| {
                    error(
                        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                        "number is out of range",
                    )
                })?;
            self.advance()?;
            found = true;
        }
        Ok(found.then_some(number))
    }

    /// `text_format_parse_format`.
    fn parse_format(&mut self) -> Result<Specifier> {
        let mut specifier = Specifier {
            argument_position: -1,
            width_position: -1,
            align_left: false,
            width: 0,
        };
        if let Some(number) = self.parse_digits()? {
            if self.chars[self.position] != '$' {
                specifier.width = number;
                return Ok(specifier);
            }
            specifier.argument_position = i64::from(number);
            refuse_argument_zero(number)?;
            self.advance()?;
        }
        while self.chars[self.position] == '-' {
            specifier.align_left = true;
            self.advance()?;
        }
        if self.chars[self.position] == '*' {
            self.advance()?;
            if let Some(number) = self.parse_digits()? {
                if self.chars[self.position] != '$' {
                    return Err(error(
                        SQLSTATE_INVALID_PARAMETER_VALUE,
                        "width argument position must be ended by \"$\"",
                    ));
                }
                specifier.width_position = i64::from(number);
                refuse_argument_zero(number)?;
                self.advance()?;
            } else {
                specifier.width_position = 0;
            }
        } else if let Some(number) = self.parse_digits()? {
            specifier.width = number;
        }
        Ok(specifier)
    }

    /// The width that the argument at `index` gives: a smallint or integer as
    /// it is, any other type through its text.
    fn width_of_argument(&self, index: usize) -> Result<i32> {
        let value = self.values[index].get_value();
        if matches!(value, Value::Null) {
            return Ok(0);
        }
        let type_name = self.types[index].get_value().to_string();
        if let (Value::Numeric(Numeric::Integer(number)), "integer" | "smallint") =
            (value, type_name.as_str())
        {
            return Ok(*number as i32);
        }
        let text = output_function_call(self.connection, value, &type_name)?
            .expect("a value that is not NULL has a text");
        Ok(IntegerType::Int4.parse(&text)? as i32)
    }

    /// `text_format_string_conversion`.
    fn append_conversion(
        &self,
        out: &mut String,
        conversion: char,
        index: usize,
        align_left: bool,
        width: i32,
    ) -> Result<()> {
        let value = self.values[index].get_value();
        let type_name = self.types[index].get_value().to_string();
        let Some(text) = output_function_call(self.connection, value, &type_name)? else {
            return match conversion {
                's' => append_padded(out, "", align_left, width),
                'L' => append_padded(out, "NULL", align_left, width),
                _ => Err(error(
                    SQLSTATE_NULL_VALUE_NOT_ALLOWED,
                    "null values cannot be formatted as an SQL identifier",
                )),
            };
        };
        match conversion {
            'I' => append_padded(
                out,
                &turso_pg_parser::quote_identifier(&text),
                align_left,
                width,
            ),
            'L' => append_padded(out, &quote_literal(&text), align_left, width),
            _ => append_padded(out, &text, align_left, width),
        }
    }
}

fn refuse_argument_zero(number: i32) -> Result<()> {
    if number == 0 {
        return Err(error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "format specifies argument 0, but arguments are numbered from 1",
        ));
    }
    Ok(())
}

/// `text_format_append_string`: appends `text`, padded to `width` characters.
/// A negative width pads on the right, as the minus flag does.
fn append_padded(out: &mut String, text: &str, align_left: bool, width: i32) -> Result<()> {
    if width == 0 {
        out.push_str(text);
        return Ok(());
    }
    let (align_left, width) = if width < 0 {
        let width = width.checked_neg().ok_or_else(|| {
            error(
                SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                "number is out of range",
            )
        })?;
        (true, width)
    } else {
        (align_left, width)
    };
    let padding = " ".repeat((width as usize).saturating_sub(text.chars().count()));
    if align_left {
        out.push_str(text);
        out.push_str(&padding);
    } else {
        out.push_str(&padding);
        out.push_str(text);
    }
    Ok(())
}
