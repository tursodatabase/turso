//! `get_th` of formatting.c in PostgreSQL: the ordinal suffix that the `TH`
//! keyword of a number format and of a date and time format writes.

use crate::error::sqlstate_error;
use turso_core::Result;
use turso_pg_parser::sqlstate::SQLSTATE_INVALID_TEXT_REPRESENTATION;

/// `get_th`: `ST`, `ND`, `RD` or `TH` for the digits of `number`.
pub(super) fn ordinal_suffix(number: &[u8], upper: bool) -> Result<&'static str> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_suffix_follows_the_last_digit_except_for_the_teens() {
        for (digits, upper, suffix) in [
            ("1", true, "ST"),
            ("2", false, "nd"),
            ("3", true, "RD"),
            ("4", false, "th"),
            ("11", true, "TH"),
            ("12", false, "th"),
            ("13", true, "TH"),
            ("21", true, "ST"),
            ("112", false, "th"),
        ] {
            assert_eq!(
                ordinal_suffix(digits.as_bytes(), upper).unwrap(),
                suffix,
                "{digits}"
            );
        }
    }

    #[test]
    fn a_text_that_ends_in_no_digit_is_not_a_number() {
        assert!(ordinal_suffix(b"1.", true).is_err());
    }
}
