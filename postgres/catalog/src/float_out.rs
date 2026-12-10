//! The text that PostgreSQL prints for a `float4` and a `float8`.

/// A float8 in PostgreSQL's text form: the shortest digits that read back as
/// the same number, in scientific notation when the exponent is below -4 or
/// 15 or more, as in `1e+20` and `1e-05`.
pub fn float8_text(value: f64) -> String {
    if let Some(text) = float_special_text(value) {
        return text;
    }
    float_text(&shortest_f64(value), -4..15)
}

/// A float4 in PostgreSQL's text form, like [float8_text] for the digits of a
/// float4, in scientific notation when the exponent is below -4 or 6 or more,
/// as in `1e+06`.
pub fn float4_text(value: f32) -> String {
    if let Some(text) = float_special_text(f64::from(value)) {
        return text;
    }
    float_text(&shortest_f32(value), -4..6)
}

/// A float as the numeric that PostgreSQL's `float8_numeric` and
/// `float4_numeric` make of it: its first `digits` significant digits, written
/// without an exponent and without zeros at the end of the fraction, such as
/// `0.1` for the float4 0.1 with 6 digits.
pub fn float_numeric_text(value: f64, digits: usize) -> String {
    if let Some(text) = float_special_text(value) {
        return text;
    }
    float_text(&format!("{:.*e}", digits - 1, value), -1000..1000)
}

/// A float8 as PostgreSQL's `snprintf` writes it for `%g` with a zero-padded
/// field of `zero_pad_width`: six significant digits, no zeros at the end of the
/// fraction, and scientific notation when the exponent is below -4 or 6 or more.
/// NaN and the infinities are written as in [float8_text] and are not padded.
pub fn printf_g(value: f64, zero_pad_width: usize) -> String {
    if let Some(text) = float_special_text(value) {
        return text;
    }
    let text = float_text(&format!("{value:.5e}"), -4..6);
    let (sign, number) = match text.strip_prefix('-') {
        Some(number) => ("-", number),
        None => ("", text.as_str()),
    };
    let width = zero_pad_width.saturating_sub(sign.len());
    format!("{sign}{number:0>width$}")
}

fn float_special_text(value: f64) -> Option<String> {
    if value.is_nan() {
        return Some("NaN".to_string());
    }
    if value.is_infinite() {
        return Some(if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string());
    }
    None
}

/// The shortest text that reads back as `value`, as PostgreSQL's float output
/// writes it. PostgreSQL uses the Ryu algorithm and does not accept a text
/// that is exactly halfway to the next float, which the algorithm of the `ryu`
/// crate accepts when the float's last bit is zero. So 1e23, which is such a
/// text, is written as 9.999999999999999e+22. When the shortest text is
/// halfway, the next one that is not is used.
macro_rules! shortest_text {
    ($name:ident, $float:ty) => {
        fn $name(value: $float) -> String {
            let ryu_text = ryu::Buffer::new().format_finite(value).to_string();
            let (sign, digits, exponent) = decimal_digits(&ryu_text);
            if digits == "0" || !is_halfway::<$float>(&digits, exponent, value.abs()) {
                return ryu_text;
            }
            for count in digits.len() + 1..=17 {
                let text = format!("{:.*e}", count - 1, value.abs());
                let (_, longer, longer_exponent) = decimal_digits(&text);
                if text.parse::<$float>() == Ok(value.abs())
                    && !is_halfway::<$float>(&longer, longer_exponent, value.abs())
                {
                    return format!("{sign}{text}");
                }
            }
            ryu_text
        }
    };
}

shortest_text!(shortest_f64, f64);
shortest_text!(shortest_f32, f32);

/// Whether the number `digits` (with its first digit at the power of ten
/// `exponent`) only reads back as `value` because a number halfway between two
/// floats goes to the one with an even last bit: a little more or a little
/// less than it reads as another float.
fn is_halfway<F: std::str::FromStr + PartialEq + Copy>(
    digits: &str,
    exponent: i32,
    value: F,
) -> bool {
    let Ok(number) = digits.parse::<u128>() else {
        return false;
    };
    let scale = exponent - (digits.len() as i32 - 1) - 20;
    let above = format!("{number}{}1e{scale}", "0".repeat(19));
    let below = format!("{}{}e{scale}", number - 1, "9".repeat(20));
    above.parse::<F>().ok() != Some(value) || below.parse::<F>().ok() != Some(value)
}

/// The sign, the digits without leading and trailing zeros, and the power of
/// ten of the first digit, of a number written by `ryu` or by `{:e}`.
fn decimal_digits(text: &str) -> (&'static str, String, i32) {
    let (sign, unsigned) = match text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", text),
    };
    let (mantissa, exponent) = match unsigned.split_once('e') {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().expect("a number")),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all_digits = format!("{whole}{fraction}");
    let leading_zeros = all_digits.len() - all_digits.trim_start_matches('0').len();
    let digits = all_digits.trim_start_matches('0').trim_end_matches('0');
    if digits.is_empty() {
        return (sign, "0".to_string(), 0);
    }
    let exponent = whole.len() as i32 - 1 - leading_zeros as i32 + exponent;
    (sign, digits.to_string(), exponent)
}

/// Writes the number in `text` in decimal notation when its exponent is in
/// `plain_exponents` and in scientific notation otherwise.
fn float_text(text: &str, plain_exponents: std::ops::Range<i32>) -> String {
    let (sign, digits, exponent) = decimal_digits(text);
    if digits == "0" {
        return format!("{sign}0");
    }
    if plain_exponents.contains(&exponent) {
        let point = exponent + 1;
        if point <= 0 {
            format!("{sign}0.{}{digits}", "0".repeat(-point as usize))
        } else if digits.len() as i32 <= point {
            format!(
                "{sign}{digits}{}",
                "0".repeat(point as usize - digits.len())
            )
        } else {
            let (whole, fraction) = digits.split_at(point as usize);
            format!("{sign}{whole}.{fraction}")
        }
    } else {
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        let (first, rest) = digits.split_at(1);
        let mantissa = if rest.is_empty() {
            first.to_string()
        } else {
            format!("{first}.{rest}")
        };
        format!("{sign}{mantissa}e{exponent_sign}{:02}", exponent.abs())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn printf_g_is_the_g_conversion_of_postgres_snprintf() {
        for (value, width, text) in [
            (0.0, 2, "00"),
            (-0.0, 2, "-0"),
            (5.0, 2, "05"),
            (5.0, 0, "5"),
            (0.5, 2, "0.5"),
            (1.5, 2, "1.5"),
            (-5.0, 2, "-5"),
            (123456.0, 2, "123456"),
            (1234567.0, 2, "1.23457e+06"),
            (1234565.0, 2, "1.23456e+06"),
            (0.0001, 2, "0.0001"),
            (0.00001, 2, "1e-05"),
            (0.000012345678, 2, "1.23457e-05"),
            (1e30, 2, "1e+30"),
            (59.999999, 2, "60"),
            (999999.5, 2, "1e+06"),
            (f64::NAN, 2, "NaN"),
            (f64::INFINITY, 2, "Infinity"),
            (f64::NEG_INFINITY, 2, "-Infinity"),
        ] {
            assert_eq!(printf_g(value, width), text, "{value:e} in {width}");
        }
    }

    #[test]
    fn float8_text_is_postgres_float8_output() {
        for (value, text) in [
            (f64::NAN, "NaN"),
            (f64::from_bits(0xfff8_0000_0000_0001), "NaN"),
            (f64::from_bits(0x7ff0_0000_0000_0001), "NaN"),
            (1.0, "1"),
            (-0.0, "-0"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e-4, "0.0001"),
            (1.5e-5, "1.5e-05"),
            (123456789012345.0, "123456789012345"),
            (1e15, "1e+15"),
            (1e20, "1e+20"),
            (-1.25e300, "-1.25e+300"),
            (f64::MAX, "1.7976931348623157e+308"),
            (900719925474099.2, "900719925474099.2"),
            (36028797002186752.0, "3.6028797002186752e+16"),
            (1e22, "1e+22"),
            (1e23, "9.999999999999999e+22"),
            (2e23, "1.9999999999999998e+23"),
            (8.41e21, "8.409999999999999e+21"),
            (5e-324, "5e-324"),
        ] {
            assert_eq!(float8_text(value), text, "{value:e}");
        }
    }

    #[test]
    fn float_numeric_text_keeps_the_digits_of_the_type() {
        for (value, digits, text) in [
            (f64::from(0.1_f32), 6, "0.1"),
            (312985.125, 6, "312985"),
            (1.0 / 3.0, 15, "0.333333333333333"),
            (1e20, 15, "100000000000000000000"),
            (1.5e-10, 15, "0.00000000015"),
            (-2.5, 15, "-2.5"),
            (0.0, 15, "0"),
            (f64::NAN, 15, "NaN"),
            (f64::NEG_INFINITY, 15, "-Infinity"),
        ] {
            assert_eq!(float_numeric_text(value, digits), text, "{value:e}");
        }
    }

    #[test]
    fn float4_text_is_postgres_float4_output() {
        for (value, text) in [
            (0.1, "0.1"),
            (-0.0, "-0"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (999999.0, "999999"),
            (1000000.0, "1e+06"),
            (1234567.0, "1.234567e+06"),
            (16777216.0, "1.6777216e+07"),
            (3.4028235e38, "3.4028235e+38"),
            (1e-45, "1e-45"),
        ] {
            assert_eq!(float4_text(value), text, "{value:e}");
        }
    }
}
