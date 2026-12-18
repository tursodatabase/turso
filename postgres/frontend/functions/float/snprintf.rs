//! Port of `pg_strfromd` of `src/port/snprintf.c`, with the `%.*g`
//! conversion of the C library that it calls.

use std::fmt::Write;

/// `pg_strfromd`: appends `value` to `result` as `snprintf` with the format
/// `%.{precision}g` writes it, but a NaN is `NaN` and an infinity is
/// `Infinity`. The precision is bounded to 1..=32.
pub(in crate::functions) fn pg_strfromd(result: &mut String, precision: i32, value: f64) {
    let precision = precision.clamp(1, 32) as usize;

    if value.is_nan() {
        result.push_str("NaN");
        return;
    }
    // A negative zero has the sign too.
    if value.is_sign_negative() {
        result.push('-');
    }
    let value = value.abs();
    if value.is_infinite() {
        result.push_str("Infinity");
        return;
    }

    // `precision` significant digits, correctly rounded, in the form
    // d.ddde[-]x. C's `%e` gives the same digits.
    let mut scientific = Buffer::default();
    write!(scientific, "{:.*e}", precision - 1, value).expect("the number fits in the buffer");
    let scientific = scientific.as_str();
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("an exponent in scientific notation");
    let exponent: i32 = exponent.parse().expect("the exponent is an integer");
    let mut digits = [b'0'; 32];
    let mut count = 0;
    for byte in mantissa.bytes().filter(u8::is_ascii_digit) {
        digits[count] = byte;
        count += 1;
    }
    debug_assert_eq!(count, precision);
    // `%g` removes the zeros at the end of the fraction.
    while count > 1 && digits[count - 1] == b'0' {
        count -= 1;
    }
    let digits = &digits[..count];

    // `%g` uses the style of `%e` when the exponent is less than -4 or not
    // less than the precision, else the style of `%f`.
    if exponent < -4 || exponent >= precision as i32 {
        push_digits(result, &digits[..1]);
        if digits.len() > 1 {
            result.push('.');
            push_digits(result, &digits[1..]);
        }
        result.push('e');
        result.push(if exponent < 0 { '-' } else { '+' });
        // The exponent has two digits or more.
        write!(result, "{:02}", exponent.unsigned_abs()).expect("a write to a String");
    } else if exponent < 0 {
        result.push_str("0.");
        for _ in 0..-exponent - 1 {
            result.push('0');
        }
        push_digits(result, digits);
    } else {
        let whole = exponent as usize + 1;
        if digits.len() <= whole {
            push_digits(result, digits);
            for _ in digits.len()..whole {
                result.push('0');
            }
        } else {
            push_digits(result, &digits[..whole]);
            result.push('.');
            push_digits(result, &digits[whole..]);
        }
    }
}

fn push_digits(result: &mut String, digits: &[u8]) {
    for digit in digits {
        result.push(char::from(*digit));
    }
}

/// A text on the stack. 32 digits, a point and an exponent fit in it.
struct Buffer {
    bytes: [u8; 48],
    length: usize,
}

impl Default for Buffer {
    fn default() -> Self {
        Buffer {
            bytes: [0; 48],
            length: 0,
        }
    }
}

impl Buffer {
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.length]).expect("the buffer has ASCII text")
    }
}

impl Write for Buffer {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let end = self.length + text.len();
        let target = self
            .bytes
            .get_mut(self.length..end)
            .ok_or(std::fmt::Error)?;
        target.copy_from_slice(text.as_bytes());
        self.length = end;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::pg_strfromd;

    /// The expected texts are those of `printf` of Perl in the container of
    /// the reference server, which formats `%g` with the C library that
    /// PostgreSQL uses there.
    #[test]
    fn pg_strfromd_is_printf_g() {
        let format_g = |val: f64, precision: i32| {
            let mut text = String::new();
            pg_strfromd(&mut text, precision, val);
            text
        };
        assert_eq!(format_g(0.0, 15), "0");
        assert_eq!(format_g(-0.0, 15), "-0");
        assert_eq!(format_g(1.0, 15), "1");
        assert_eq!(format_g(0.1, 15), "0.1");
        assert_eq!(format_g(123456.789, 15), "123456.789");
        assert_eq!(format_g(1e15, 15), "1e+15");
        assert_eq!(format_g(1e14, 15), "100000000000000");
        assert_eq!(format_g(0.0001, 15), "0.0001");
        assert_eq!(format_g(0.00001, 15), "1e-05");
        assert_eq!(format_g(1.0 / 3.0, 15), "0.333333333333333");
        assert_eq!(format_g(2.0 / 3.0, 15), "0.666666666666667");
        assert_eq!(format_g(-1.5e300, 15), "-1.5e+300");
        assert_eq!(format_g(5e-324, 15), "4.94065645841247e-324");
        assert_eq!(format_g(999999999999999.9, 15), "1e+15");
        assert_eq!(format_g(f64::from(1.1f32), 6), "1.1");
        assert_eq!(format_g(f64::from(16777216f32), 6), "1.67772e+07");
        assert_eq!(format_g(f64::from(999999.5f32), 6), "1e+06");
    }
}
