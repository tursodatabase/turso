//! `to_char` of numbers: the number formats of formatting.c in PostgreSQL
//! (`NUMDesc_prepare`, `NUM_processor`, `numeric_to_char`, `int4_to_char`,
//! `int8_to_char`, `float4_to_char` and `float8_to_char`). The locale is C:
//! the decimal point is `.`, the group separator `,` and the currency symbol
//! a space.

use super::format_parser::{self, index_seq_search};
use crate::error::sqlstate_error;
use crate::functions::{
    pg_scalar_function, pg_stored_value_function, resolved_function, to_char_arguments,
};
use turso_core::native_ext::FunctionArity;
use turso_core::{
    numeric_function, stored_numeric_text, Numeric, NumericFunction, OpenOptions, Register, Result,
    Value,
};
use turso_pg_parser::sqlstate::{
    SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
    SQLSTATE_SYNTAX_ERROR,
};

const F_DECIMAL: u32 = 1 << 1;
const F_LDECIMAL: u32 = 1 << 2;
const F_ZERO: u32 = 1 << 3;
const F_BLANK: u32 = 1 << 4;
const F_FILLMODE: u32 = 1 << 5;
const F_LSIGN: u32 = 1 << 6;
const F_BRACKET: u32 = 1 << 7;
const F_MINUS: u32 = 1 << 8;
const F_PLUS: u32 = 1 << 9;
const F_ROMAN: u32 = 1 << 10;
const F_MULTI: u32 = 1 << 11;
const F_EEEE: u32 = 1 << 14;

const LSIGN_PRE: i32 = -1;
const LSIGN_NONE: i32 = 0;
const LSIGN_POST: i32 = 1;

const FLT_DIG: i32 = 6;
const DBL_DIG: i32 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Key {
    Comma,
    Dec,
    Zero,
    Nine,
    B,
    C,
    D,
    E,
    Fm,
    G,
    L,
    Mi,
    Pl,
    Pr,
    RnUpper,
    Sg,
    Sp,
    S,
    ThUpper,
    V,
    RnLower,
    ThLower,
}

/// `NUM_keywords`, in PostgreSQL's order.
const KEYWORDS: &[(&str, Key)] = &[
    (",", Key::Comma),
    (".", Key::Dec),
    ("0", Key::Zero),
    ("9", Key::Nine),
    ("B", Key::B),
    ("C", Key::C),
    ("D", Key::D),
    ("EEEE", Key::E),
    ("FM", Key::Fm),
    ("G", Key::G),
    ("L", Key::L),
    ("MI", Key::Mi),
    ("PL", Key::Pl),
    ("PR", Key::Pr),
    ("RN", Key::RnUpper),
    ("SG", Key::Sg),
    ("SP", Key::Sp),
    ("S", Key::S),
    ("TH", Key::ThUpper),
    ("V", Key::V),
    ("b", Key::B),
    ("c", Key::C),
    ("d", Key::D),
    ("eeee", Key::E),
    ("fm", Key::Fm),
    ("g", Key::G),
    ("l", Key::L),
    ("mi", Key::Mi),
    ("pl", Key::Pl),
    ("pr", Key::Pr),
    ("rn", Key::RnLower),
    ("sg", Key::Sg),
    ("sp", Key::Sp),
    ("s", Key::S),
    ("th", Key::ThLower),
    ("v", Key::V),
];

type Node = format_parser::Node<Key>;

#[derive(Debug, Default, Clone, Copy)]
struct NumDesc {
    pre: i32,
    post: i32,
    lsign: i32,
    flag: u32,
    pre_lsign_num: i32,
    multi: i32,
    zero_start: i32,
    zero_end: i32,
}

impl NumDesc {
    fn has(&self, flag: u32) -> bool {
        self.flag & flag != 0
    }
}

fn syntax_error(message: &str) -> turso_core::LimboError {
    sqlstate_error(SQLSTATE_SYNTAX_ERROR, message, None)
}

fn syntax_error_with_detail(message: &str, detail: &str) -> turso_core::LimboError {
    sqlstate_error(SQLSTATE_SYNTAX_ERROR, message, Some(detail.to_string()))
}

/// `NUMDesc_prepare`.
fn prepare(num: &mut NumDesc, key: Key) -> Result<()> {
    if num.has(F_EEEE) && key != Key::E {
        return Err(syntax_error("\"EEEE\" must be the last pattern used"));
    }
    match key {
        Key::Nine => {
            if num.has(F_BRACKET) {
                return Err(syntax_error("\"9\" must be ahead of \"PR\""));
            }
            if num.has(F_MULTI) {
                num.multi += 1;
            } else if num.has(F_DECIMAL) {
                num.post += 1;
            } else {
                num.pre += 1;
            }
        }
        Key::Zero => {
            if num.has(F_BRACKET) {
                return Err(syntax_error("\"0\" must be ahead of \"PR\""));
            }
            if !num.has(F_ZERO) && !num.has(F_DECIMAL) {
                num.flag |= F_ZERO;
                num.zero_start = num.pre + 1;
            }
            if !num.has(F_DECIMAL) {
                num.pre += 1;
            } else {
                num.post += 1;
            }
            num.zero_end = num.pre + num.post;
        }
        Key::B => {
            if num.pre == 0 && num.post == 0 && !num.has(F_ZERO) {
                num.flag |= F_BLANK;
            }
        }
        Key::D | Key::Dec => {
            if key == Key::D {
                num.flag |= F_LDECIMAL;
            }
            if num.has(F_DECIMAL) {
                return Err(syntax_error("multiple decimal points"));
            }
            if num.has(F_MULTI) {
                return Err(syntax_error("cannot use \"V\" and decimal point together"));
            }
            num.flag |= F_DECIMAL;
        }
        Key::Fm => num.flag |= F_FILLMODE,
        Key::S => {
            if num.has(F_LSIGN) {
                return Err(syntax_error("cannot use \"S\" twice"));
            }
            if num.has(F_PLUS) || num.has(F_MINUS) || num.has(F_BRACKET) {
                return Err(syntax_error(
                    "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together",
                ));
            }
            if !num.has(F_DECIMAL) {
                num.lsign = LSIGN_PRE;
                num.pre_lsign_num = num.pre;
                num.flag |= F_LSIGN;
            } else if num.lsign == LSIGN_NONE {
                num.lsign = LSIGN_POST;
                num.flag |= F_LSIGN;
            }
        }
        Key::Mi => {
            if num.has(F_LSIGN) {
                return Err(syntax_error("cannot use \"S\" and \"MI\" together"));
            }
            num.flag |= F_MINUS;
        }
        Key::Pl => {
            if num.has(F_LSIGN) {
                return Err(syntax_error("cannot use \"S\" and \"PL\" together"));
            }
            num.flag |= F_PLUS;
        }
        Key::Sg => {
            if num.has(F_LSIGN) {
                return Err(syntax_error("cannot use \"S\" and \"SG\" together"));
            }
            num.flag |= F_MINUS | F_PLUS;
        }
        Key::Pr => {
            if num.has(F_LSIGN) || num.has(F_PLUS) || num.has(F_MINUS) {
                return Err(syntax_error(
                    "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together",
                ));
            }
            num.flag |= F_BRACKET;
        }
        Key::RnLower | Key::RnUpper => {
            if num.has(F_ROMAN) {
                return Err(syntax_error("cannot use \"RN\" twice"));
            }
            num.flag |= F_ROMAN;
        }
        Key::V => {
            if num.has(F_DECIMAL) {
                return Err(syntax_error("cannot use \"V\" and decimal point together"));
            }
            num.flag |= F_MULTI;
        }
        Key::E => {
            if num.has(F_EEEE) {
                return Err(syntax_error("cannot use \"EEEE\" twice"));
            }
            if num.has(F_BLANK)
                || num.has(F_FILLMODE)
                || num.has(F_LSIGN)
                || num.has(F_BRACKET)
                || num.has(F_MINUS)
                || num.has(F_PLUS)
                || num.has(F_ROMAN)
                || num.has(F_MULTI)
            {
                return Err(syntax_error_with_detail(
                    "\"EEEE\" is incompatible with other formats",
                    "\"EEEE\" may only be used together with digit and decimal point patterns.",
                ));
            }
            num.flag |= F_EEEE;
        }
        _ => {}
    }
    if num.has(F_ROMAN) && num.flag & !(F_ROMAN | F_FILLMODE) != 0 {
        return Err(syntax_error_with_detail(
            "\"RN\" is incompatible with other formats",
            "\"RN\" may only be used together with \"FM\".",
        ));
    }
    Ok(())
}

/// `parse_format` with the number keywords.
fn parse_number_format(format: &str) -> Result<(Vec<Node>, NumDesc)> {
    let mut num = NumDesc::default();
    let nodes = format_parser::parse_format(format, |text| {
        match index_seq_search(text, KEYWORDS, |(name, _)| name) {
            Some((name, key)) => {
                prepare(&mut num, *key)?;
                Ok((name.len(), Some(*key)))
            }
            None => Ok((0, None)),
        }
    })?;
    Ok((nodes, num))
}

/// What `to_char` is given.
pub(crate) enum Number {
    Int4(i64),
    Int8(i64),
    Float4(f32),
    Float8(f64),
    /// A stored numeric.
    Numeric(Value),
}

/// `int_to_roman`.
fn int_to_roman(number: i32) -> String {
    const RM1: [&str; 9] = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX"];
    const RM10: [&str; 9] = ["X", "XX", "XXX", "XL", "L", "LX", "LXX", "LXXX", "XC"];
    const RM100: [&str; 9] = ["C", "CC", "CCC", "CD", "D", "DC", "DCC", "DCCC", "CM"];
    if !(1..=3999).contains(&number) {
        return "#".repeat(15);
    }
    let digits = number.to_string();
    let mut result = String::new();
    let mut len = digits.len();
    for digit in digits.bytes() {
        if digit > b'0' {
            let index = usize::from(digit - b'1');
            match len {
                4 => result.push_str(&"M".repeat(index + 1)),
                3 => result.push_str(RM100[index]),
                2 => result.push_str(RM10[index]),
                _ => result.push_str(RM1[index]),
            }
        }
        len -= 1;
    }
    result
}

fn fill_hashes(num: &NumDesc, extra: i32) -> Vec<u8> {
    vec![b'#'; (num.pre + num.post + extra) as usize]
}

fn float_to_roman_input(value: f64) -> i32 {
    let value = value.round_ties_even();
    if !value.is_nan() && value >= f64::from(i32::MIN) && value < -f64::from(i32::MIN) {
        value as i32
    } else {
        i32::MAX
    }
}

fn numeric_to_roman_input(value: &Value) -> Result<i32> {
    let rounded = numeric_function(NumericFunction::Round, value, Some(&Value::from_i64(0)))?;
    let Value::Blob(blob) = &rounded else {
        return Ok(i32::MAX);
    };
    Ok(stored_numeric_text(blob.as_slice())?
        .parse::<i32>()
        .unwrap_or(i32::MAX))
}

/// C's `%+.*e`.
fn c_exponent_format(value: f64, precision: usize) -> String {
    let text = format!("{value:.precision$e}");
    let (mantissa, exponent) = text
        .split_once('e')
        .expect("a float in scientific notation has an exponent");
    let exponent: i32 = exponent.parse().expect("the exponent is an integer");
    let sign = if value.is_sign_negative() { "" } else { "+" };
    format!(
        "{sign}{mantissa}e{}{:02}",
        if exponent < 0 { '-' } else { '+' },
        exponent.abs()
    )
}

/// `numeric_out_sci`: the number with one digit before the point, `scale`
/// digits after it and a power of ten.
fn numeric_out_sci(text: &str, scale: usize) -> String {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let all: Vec<u8> = whole.bytes().chain(fraction.bytes()).collect();
    let first = all.iter().position(|digit| *digit != b'0');
    let (exponent, significant): (i32, Vec<u8>) = match first {
        None => (0, vec![b'0']),
        Some(first) => (whole.len() as i32 - first as i32 - 1, all[first..].to_vec()),
    };
    let mut mantissa: Vec<u8> = significant;
    let keep = scale + 1;
    let round_up = mantissa.get(keep).is_some_and(|digit| *digit >= b'5');
    mantissa.resize(keep, b'0');
    let mut integer_digits = 1;
    if round_up {
        let mut index = keep;
        loop {
            if index == 0 {
                mantissa.insert(0, b'1');
                integer_digits = 2;
                break;
            }
            index -= 1;
            if mantissa[index] == b'9' {
                mantissa[index] = b'0';
            } else {
                mantissa[index] += 1;
                break;
            }
        }
    }
    let mut result = String::new();
    if negative && first.is_some() {
        result.push('-');
    }
    result.push_str(std::str::from_utf8(&mantissa[..integer_digits]).expect("digits are ASCII"));
    if scale > 0 {
        result.push('.');
        result.push_str(
            std::str::from_utf8(&mantissa[integer_digits..integer_digits + scale])
                .expect("digits are ASCII"),
        );
    }
    result.push_str(&format!(
        "e{}{:02}",
        if exponent < 0 { '-' } else { '+' },
        exponent.abs()
    ));
    result
}

fn numeric_text_of(value: &Value) -> Result<String> {
    match value {
        Value::Blob(blob) => stored_numeric_text(blob.as_slice()),
        other => Ok(other.to_string()),
    }
}

/// The `EEEE` form of a number.
fn scientific(value: &Number, num: &NumDesc) -> Result<Vec<u8>> {
    let post = num.post as usize;
    let hashes = |num: &NumDesc| {
        let mut text = fill_hashes(num, 6);
        text[0] = b' ';
        text[(num.pre + 1) as usize] = b'.';
        text
    };
    let with_blank = |text: String| {
        let mut bytes = text.into_bytes();
        if bytes.first() == Some(&b'+') {
            bytes[0] = b' ';
        } else if bytes.first() != Some(&b'-') {
            bytes.insert(0, b' ');
        }
        bytes
    };
    Ok(match value {
        Number::Int4(value) => with_blank(c_exponent_format(*value as f64, post)),
        Number::Int8(value) => with_blank(numeric_out_sci(&value.to_string(), post)),
        Number::Float4(value) if value.is_nan() || value.is_infinite() => hashes(num),
        Number::Float4(value) => with_blank(c_exponent_format(f64::from(*value), post)),
        Number::Float8(value) if value.is_nan() || value.is_infinite() => hashes(num),
        Number::Float8(value) => with_blank(c_exponent_format(*value, post)),
        Number::Numeric(value) => {
            let text = numeric_text_of(value)?;
            if matches!(text.as_str(), "NaN" | "Infinity" | "-Infinity") {
                hashes(num)
            } else {
                with_blank(numeric_out_sci(&text, post))
            }
        }
    })
}

/// `value` times the power of ten that `V` multiplies by, as `int4mul` and
/// `int8mul` compute it. The power of ten is `dtoi4` or `dtoi8` of a double
/// precision, so it fails when it does not fit the type, even for a value of 0.
fn decimal_shift(value: i64, multi: i32, is_int8: bool) -> Result<i64> {
    let (what, limit) = if is_int8 {
        ("bigint", i64::MAX as f64)
    } else {
        ("integer", f64::from(i32::MAX) + 1.0)
    };
    let factor = 10f64.powi(multi).round_ties_even();
    if factor >= limit {
        return Err(out_of_range(what));
    }
    let fits = |product: &i64| is_int8 || i32::try_from(*product).is_ok();
    value
        .checked_mul(factor as i64)
        .filter(fits)
        .ok_or_else(|| out_of_range(what))
}

fn out_of_range(what: &str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
        format!("{what} out of range"),
        None,
    )
}

/// `to_char(number, format)`: an empty format gives an empty text.
pub(crate) fn number_to_char(value: Number, format: &str) -> Result<String> {
    if format.is_empty() {
        return Ok(String::new());
    }
    let (nodes, mut num) = parse_number_format(format)?;
    let is_int8 = matches!(value, Number::Int8(_));
    let mut out_pre_spaces = 0;
    let mut sign = 0u8;
    let numstr: Vec<u8> = if num.has(F_ROMAN) {
        let integer = match &value {
            Number::Int4(value) | Number::Int8(value) => i32::try_from(*value).unwrap_or(i32::MAX),
            Number::Float4(value) => float_to_roman_input(f64::from(*value)),
            Number::Float8(value) => float_to_roman_input(*value),
            Number::Numeric(value) => numeric_to_roman_input(value)?,
        };
        int_to_roman(integer).into_bytes()
    } else if num.has(F_EEEE) {
        scientific(&value, &num)?
    } else {
        let text = match value {
            Number::Int4(value) | Number::Int8(value) => {
                let mut value = value;
                if num.has(F_MULTI) {
                    value = decimal_shift(value, num.multi, is_int8)?;
                    num.pre += num.multi;
                }
                let digits = value.to_string();
                let (is_negative, digits) = match digits.strip_prefix('-') {
                    Some(rest) => (true, rest.to_string()),
                    None => (false, digits),
                };
                sign = if is_negative { b'-' } else { b'+' };
                if num.post > 0 {
                    format!("{digits}.{}", "0".repeat(num.post as usize))
                } else {
                    digits
                }
            }
            Number::Float4(value) => {
                let mut val = f64::from(value);
                if num.has(F_MULTI) {
                    val = f64::from(value * 10f64.powi(num.multi) as f32);
                    num.pre += num.multi;
                }
                let formatted = float_digits(val, FLT_DIG, &mut num);
                split_sign(formatted, &mut sign)
            }
            Number::Float8(value) => {
                let mut val = value;
                if num.has(F_MULTI) {
                    val = value * 10f64.powi(num.multi);
                    num.pre += num.multi;
                }
                let formatted = float_digits(val, DBL_DIG, &mut num);
                split_sign(formatted, &mut sign)
            }
            Number::Numeric(value) => {
                let mut val = value;
                if num.has(F_MULTI) {
                    let factor = numeric_function_power(num.multi)?;
                    val = turso_core::numeric_arithmetic(
                        turso_core::NumericOperator::Multiply,
                        &val,
                        Some(&factor),
                    )?;
                    num.pre += num.multi;
                }
                let rounded = numeric_function(
                    NumericFunction::Round,
                    &val,
                    Some(&Value::from_i64(i64::from(num.post))),
                )?;
                split_sign(numeric_text_of(&rounded)?, &mut sign)
            }
        };
        let pre_len = text.find('.').unwrap_or(text.len()) as i32;
        if pre_len < num.pre {
            out_pre_spaces = num.pre - pre_len;
            text.into_bytes()
        } else if pre_len > num.pre {
            let mut hashes = fill_hashes(&num, 1);
            hashes[num.pre as usize] = b'.';
            hashes
        } else {
            text.into_bytes()
        }
    };
    let mut processor = Processor::new(num, numstr, sign, out_pre_spaces);
    processor.run(&nodes)
}

fn numeric_function_power(multi: i32) -> Result<Value> {
    turso_core::stored_numeric_from_text(&format!("1{}", "0".repeat(multi as usize)))
}

fn split_sign(text: String, sign: &mut u8) -> String {
    match text.strip_prefix('-') {
        Some(rest) => {
            *sign = b'-';
            rest.to_string()
        }
        None => {
            *sign = b'+';
            text
        }
    }
}

/// The digits of a float for `to_char`, with at most `digits` significant digits.
fn float_digits(value: f64, digits: i32, num: &mut NumDesc) -> String {
    let whole = c_fixed(value.abs(), 0);
    let whole_len = whole.len() as i32;
    if whole_len >= digits {
        num.post = 0;
    } else if whole_len + num.post > digits {
        num.post = digits - whole_len;
    }
    c_fixed(value, num.post as usize)
}

/// C's `%.*f`.
fn c_fixed(value: f64, precision: usize) -> String {
    if value.is_nan() {
        "NaN".to_string()
    } else if value.is_infinite() {
        if value < 0.0 { "-Infinity" } else { "Infinity" }.to_string()
    } else {
        format!("{value:.precision$}")
    }
}

/// `NUMProc` and `NUM_processor` for output.
struct Processor {
    num: NumDesc,
    number: Vec<u8>,
    number_p: usize,
    sign: u8,
    sign_wrote: bool,
    num_count: i32,
    num_in: bool,
    num_curr: i32,
    out_pre_spaces: i32,
    last_relevant: Option<usize>,
    out: Vec<u8>,
}

impl Processor {
    fn new(mut num: NumDesc, number: Vec<u8>, sign: u8, out_pre_spaces: i32) -> Self {
        if num.zero_start > 0 {
            num.zero_start -= 1;
        }
        let mut processor = Self {
            num,
            number,
            number_p: 0,
            sign,
            sign_wrote: false,
            num_count: 0,
            num_in: false,
            num_curr: 0,
            out_pre_spaces,
            last_relevant: None,
            out: Vec::new(),
        };
        if processor.num.has(F_EEEE) {
            return processor;
        }
        let num = &mut processor.num;
        if num.has(F_PLUS) || num.has(F_MINUS) {
            processor.sign_wrote = !num.has(F_PLUS) || num.has(F_MINUS);
        } else {
            if sign != b'-' && num.has(F_FILLMODE) {
                num.flag &= !F_BRACKET;
            }
            processor.sign_wrote = sign == b'+' && num.has(F_FILLMODE) && !num.has(F_LSIGN);
            if num.lsign == LSIGN_PRE && num.pre == num.pre_lsign_num {
                num.lsign = LSIGN_POST;
            }
        }
        processor.num_count = processor.num.post + processor.num.pre - 1;
        if processor.num.has(F_FILLMODE) && processor.num.has(F_DECIMAL) {
            processor.last_relevant = last_relevant_decimal(&processor.number);
            if let Some(last_relevant) = processor.last_relevant {
                if processor.num.zero_end > out_pre_spaces {
                    let last_zero_pos = (processor.number.len() as i32 - 1)
                        .min(processor.num.zero_end - out_pre_spaces)
                        as usize;
                    if last_relevant < last_zero_pos {
                        processor.last_relevant = Some(last_zero_pos);
                    }
                }
            }
        }
        if !processor.sign_wrote && out_pre_spaces == 0 {
            processor.num_count += 1;
        }
        processor
    }

    /// `*number_p` with the end of the string as 0.
    fn digit_at(&self, index: usize) -> u8 {
        self.number.get(index).copied().unwrap_or(0)
    }

    fn last_relevant_is_dot(&self) -> bool {
        self.last_relevant
            .is_some_and(|index| self.digit_at(index) == b'.')
    }

    /// `IS_PREDEC_SPACE`.
    fn predecimal_space(&self) -> bool {
        !self.num.has(F_ZERO)
            && self.number_p == 0
            && self.digit_at(0) == b'0'
            && self.num.post != 0
    }

    fn run(&mut self, nodes: &[Node]) -> Result<String> {
        if self.num.has(F_EEEE) {
            return Ok(String::from_utf8_lossy(&self.number).into_owned());
        }
        for node in nodes {
            let key = match node {
                Node::Action(key) => *key,
                Node::Char(text) => {
                    self.out.extend_from_slice(text.as_bytes());
                    continue;
                }
            };
            match key {
                Key::Nine | Key::Zero | Key::Dec | Key::D => self.number_part(key),
                Key::Comma => {
                    if !self.num_in {
                        if self.num.has(F_FILLMODE) {
                            continue;
                        }
                        self.out.push(b' ');
                    } else {
                        self.out.push(b',');
                    }
                }
                Key::G => {
                    if !self.num_in {
                        if self.num.has(F_FILLMODE) {
                            continue;
                        }
                        self.out.push(b' ');
                    } else {
                        self.out.push(b',');
                    }
                }
                Key::L => self.out.push(b' '),
                Key::RnUpper | Key::RnLower => {
                    let text = String::from_utf8_lossy(&self.number[self.number_p..]).into_owned();
                    let text = if key == Key::RnLower {
                        text.to_ascii_lowercase()
                    } else {
                        text
                    };
                    if self.num.has(F_FILLMODE) {
                        self.out.extend_from_slice(text.as_bytes());
                    } else {
                        self.out.extend_from_slice(format!("{text:>15}").as_bytes());
                    }
                }
                Key::ThLower | Key::ThUpper => {
                    if self.num.has(F_ROMAN)
                        || self.digit_at(0) == b'#'
                        || self.sign == b'-'
                        || self.num.has(F_DECIMAL)
                    {
                        continue;
                    }
                    let suffix = ordinal_suffix(&self.number, key == Key::ThUpper)?;
                    self.out.extend_from_slice(suffix.as_bytes());
                }
                Key::Mi => {
                    if self.sign == b'-' {
                        self.out.push(b'-');
                    } else if self.num.has(F_FILLMODE) {
                        continue;
                    } else {
                        self.out.push(b' ');
                    }
                }
                Key::Pl => {
                    if self.sign == b'+' {
                        self.out.push(b'+');
                    } else if self.num.has(F_FILLMODE) {
                        continue;
                    } else {
                        self.out.push(b' ');
                    }
                }
                Key::Sg => self.out.push(self.sign),
                _ => {}
            }
        }
        let end = self
            .out
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(self.out.len());
        Ok(String::from_utf8_lossy(&self.out[..end]).into_owned())
    }

    /// `NUM_numpart_to_char`.
    fn number_part(&mut self, key: Key) {
        if self.num.has(F_ROMAN) {
            return;
        }
        self.num_in = false;
        if !self.sign_wrote
            && (self.num_curr >= self.out_pre_spaces
                || (self.num.has(F_ZERO) && self.num.zero_start == self.num_curr))
            && (!self.predecimal_space() || self.last_relevant_is_dot())
        {
            if self.num.has(F_LSIGN) {
                if self.num.lsign == LSIGN_PRE {
                    self.out.push(if self.sign == b'-' { b'-' } else { b'+' });
                    self.sign_wrote = true;
                }
            } else if self.num.has(F_BRACKET) {
                self.out.push(if self.sign == b'+' { b' ' } else { b'<' });
                self.sign_wrote = true;
            } else if self.sign == b'+' {
                if !self.num.has(F_FILLMODE) {
                    self.out.push(b' ');
                }
                self.sign_wrote = true;
            } else if self.sign == b'-' {
                self.out.push(b'-');
                self.sign_wrote = true;
            }
        }
        if matches!(key, Key::Nine | Key::Zero | Key::D | Key::Dec) {
            if self.num_curr < self.out_pre_spaces
                && (self.num.zero_start > self.num_curr || !self.num.has(F_ZERO))
            {
                if !self.num.has(F_FILLMODE) {
                    self.out.push(b' ');
                }
            } else if self.num.has(F_ZERO)
                && self.num_curr < self.out_pre_spaces
                && self.num.zero_start <= self.num_curr
            {
                self.out.push(b'0');
                self.num_in = true;
            } else {
                if self.digit_at(self.number_p) == b'.' {
                    if !self.last_relevant_is_dot()
                        || (self.num.has(F_FILLMODE) && self.last_relevant_is_dot())
                    {
                        self.out.push(b'.');
                    }
                } else if self.last_relevant.is_some_and(|last| self.number_p > last)
                    && key != Key::Zero
                {
                } else if self.predecimal_space() {
                    if !self.num.has(F_FILLMODE) {
                        self.out.push(b' ');
                    } else if self.last_relevant_is_dot() {
                        self.out.push(b'0');
                    }
                } else {
                    self.out.push(self.digit_at(self.number_p));
                    self.num_in = true;
                }
                if self.digit_at(self.number_p) != 0 {
                    self.number_p += 1;
                }
            }
            let mut end = self.num_count
                + i32::from(self.out_pre_spaces != 0)
                + i32::from(self.num.has(F_DECIMAL));
            if self.last_relevant == Some(self.number_p) {
                end = self.num_curr;
            }
            if self.num_curr + 1 == end {
                if self.sign_wrote && self.num.has(F_BRACKET) {
                    self.out.push(if self.sign == b'+' { b' ' } else { b'>' });
                } else if self.num.has(F_LSIGN) && self.num.lsign == LSIGN_POST {
                    self.out.push(if self.sign == b'-' { b'-' } else { b'+' });
                }
            }
        }
        self.num_curr += 1;
    }
}

/// `get_th`: `ST`, `ND`, `RD` or `TH` for the digits of `number`.
fn ordinal_suffix(number: &[u8], upper: bool) -> Result<&'static str> {
    let last = number.last().copied().unwrap_or(0);
    if !last.is_ascii_digit() {
        return Err(sqlstate_error(
            SQLSTATE_INVALID_TEXT_REPRESENTATION,
            format!("\"{}\" is not a number", String::from_utf8_lossy(number)),
            None,
        ));
    }
    let last = if number.len() > 1 && number[number.len() - 2] == b'1' {
        0
    } else {
        last
    };
    Ok(match (last, upper) {
        (b'1', true) => "ST",
        (b'1', false) => "st",
        (b'2', true) => "ND",
        (b'2', false) => "nd",
        (b'3', true) => "RD",
        (b'3', false) => "rd",
        (_, true) => "TH",
        (_, false) => "th",
    })
}

/// `get_last_relevant_decnum`: the position of the last digit after the
/// point that is not 0, or of the point.
fn last_relevant_decimal(number: &[u8]) -> Option<usize> {
    let point = number.iter().position(|byte| *byte == b'.')?;
    let mut result = point;
    for (index, byte) in number.iter().enumerate().skip(point + 1) {
        if *byte != b'0' {
            result = index;
        }
    }
    Some(result)
}

pub(crate) fn register_number_format_functions(options: OpenOptions) -> OpenOptions {
    options
        .extension_function(resolved_function("to_char", FunctionArity::Exact(2), false))
        .extension_function(pg_scalar_function(
            "int4_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| integer_to_char(args, Number::Int4),
        ))
        .extension_function(pg_scalar_function(
            "int8_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| integer_to_char(args, Number::Int8),
        ))
        .extension_function(pg_scalar_function(
            "float4_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| float_to_char(args, |value| Number::Float4(value as f32)),
        ))
        .extension_function(pg_scalar_function(
            "float8_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| float_to_char(args, Number::Float8),
        ))
        .extension_function(pg_stored_value_function(
            "numeric_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| numeric_to_char(args),
        ))
}

/// `int4_to_char` and `int8_to_char`.
fn integer_to_char(args: &[Register], number: fn(i64) -> Number) -> Result<Option<String>> {
    to_char(args, |value| match value {
        Value::Numeric(Numeric::Integer(value)) => Ok(number(*value)),
        other => Err(not_a(other, "an integer")),
    })
}

/// `float4_to_char` and `float8_to_char`.
fn float_to_char(args: &[Register], number: fn(f64) -> Number) -> Result<Option<String>> {
    to_char(args, |value| match value {
        Value::Numeric(Numeric::Float(value)) => Ok(number(f64::from(*value))),
        other => Err(not_a(other, "a float")),
    })
}

/// `numeric_to_char`.
fn numeric_to_char(args: &[Register]) -> Result<Option<String>> {
    to_char(args, |value| match value {
        Value::Blob(_) | Value::Numeric(_) => Ok(Number::Numeric(value.clone())),
        other => Err(not_a(other, "a number")),
    })
}

/// `to_char` of a number, which `number` reads from the value.
fn to_char(
    args: &[Register],
    number: impl FnOnce(&Value) -> Result<Number>,
) -> Result<Option<String>> {
    let Some((value, format)) = to_char_arguments(args)? else {
        return Ok(None);
    };
    number_to_char(number(value)?, format).map(Some)
}

fn not_a(value: &Value, what: &str) -> turso_core::LimboError {
    turso_core::LimboError::InternalError(format!("to_char got {value}, which is not {what}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(value: Number, format: &str) -> String {
        number_to_char(value, format).unwrap_err().to_string()
    }

    #[test]
    fn v_multiplies_an_integer_by_a_power_of_ten() {
        let result = number_to_char(Number::Int4(5), "99V99999999").unwrap();
        assert_eq!(result, "  500000000");
    }

    #[test]
    fn a_product_that_does_not_fit_the_type_fails() {
        assert!(error(Number::Int4(214_748_365), "9999999999V9").contains("integer out of range"));
        assert!(error(Number::Int8(i64::MAX), "9V9").contains("bigint out of range"));
    }

    #[test]
    fn a_power_of_ten_that_does_not_fit_the_type_fails_for_zero_too() {
        let int4 = format!("9V{}", "9".repeat(10));
        let int8 = format!("9V{}", "9".repeat(19));
        assert!(error(Number::Int4(0), &int4).contains("integer out of range"));
        assert!(error(Number::Int8(0), &int8).contains("bigint out of range"));
    }
}
