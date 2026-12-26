//! Numbers: `NUM_processor` writes a number as a format says (`to_char`)
//! and reads a number from a text (`to_number`).
//!
//! The C code walks two C strings with pointers. Here a string is a byte
//! vector and a position in it, and the byte after the end of a vector is
//! the NUL that ends a C string.

use turso_core::Result;

use super::get_th;
use super::parse::{FormatNode, Num, NumDesc, NUM_F_BRACKET, NUM_LSIGN_POST, NUM_LSIGN_PRE};
use crate::functions::error::{
    ereport, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_TEXT_REPRESENTATION,
};
use crate::functions::pg_locale::asc_tolower;
use crate::functions::session::Session;
use crate::functions::varlena::pg_mbcliplen;

/// `NUM_MAX_ITEM_SIZ`: the most bytes that one keyword writes, except the
/// Roman numerals.
pub(super) const NUM_MAX_ITEM_SIZ: usize = 8;

/// `MAX_ROMAN_LEN`: the length of the longest Roman numeral, MMMDCCCLXXXVIII
/// (3888).
const MAX_ROMAN_LEN: usize = 15;

const RM1: [&str; 9] = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX"];
const RM10: [&str; 9] = ["X", "XX", "XXX", "XL", "L", "LX", "LXX", "LXXX", "XC"];
const RM100: [&str; 9] = ["C", "CC", "CCC", "CD", "D", "DC", "DCC", "DCCC", "CM"];

/// The symbols of the locale that a number format can write:
/// `NUM_prepare_locale`.
struct LocaleSymbols {
    negative_sign: &'static str,
    positive_sign: &'static str,
    decimal: &'static str,
    thousands_sep: &'static str,
    currency_symbol: &'static str,
}

/// `NUMProc`: the state of [num_processor].
struct NumProc<'a> {
    is_to_char: bool,
    num: &'a mut NumDesc,
    /// `b'-'` or `b'+'` in `to_char`, 0 in `to_number`.
    sign: u8,
    sign_wrote: bool,
    /// The count of the digit positions that are written.
    num_count: i32,
    /// Whether a digit was written.
    num_in: bool,
    /// The digit position of the format at the current keyword.
    num_curr: i32,
    /// The count of spaces before the first digit.
    out_pre_spaces: i32,
    /// `to_number`: whether the decimal point was read.
    read_dec: bool,
    /// `to_number`: the count of digits read after the decimal point.
    read_post: i32,
    /// `to_number`: the count of digits read before the decimal point.
    read_pre: i32,
    /// `to_char`: the text of the number. `to_number`: the number that is
    /// read, with its sign in the first byte.
    number: Vec<u8>,
    number_p: usize,
    /// `to_char`: the text that is written. It can have a NUL, where the
    /// result ends.
    out: Vec<u8>,
    /// `to_number`: the text that is read, and the position in it.
    input: &'a [u8],
    inout_p: usize,
    /// The last digit of the fraction that fill mode writes.
    last_relevant: Option<usize>,
    locale: LocaleSymbols,
}

impl NumProc<'_> {
    /// The byte of `number` at `at`, or the NUL that ends it.
    fn number_at(&self, at: usize) -> u8 {
        self.number.get(at).copied().unwrap_or(0)
    }

    /// The byte of the text that is read at `at`, or 0 at its end.
    fn input_at(&self, at: usize) -> u8 {
        self.input.get(at).copied().unwrap_or(0)
    }

    /// `OVERLOAD_TEST`: whether all the text that is read was read.
    fn overload(&self) -> bool {
        self.inout_p >= self.input.len()
    }

    /// `AMOUNT_TEST`: whether at least `s` bytes are left to read.
    fn amount(&self, s: usize) -> bool {
        self.inout_p + s <= self.input.len()
    }

    /// Writes `byte` at `at` of `number`, which grows as needed.
    fn set_number(&mut self, at: usize, byte: u8) {
        if at >= self.number.len() {
            self.number.resize(at + 1, 0);
        }
        self.number[at] = byte;
    }

    /// `IS_PREDEC_SPACE`: whether the digit is the 0 before the decimal
    /// point of a number less than 1, which `9.9` writes as a space.
    fn is_predec_space(&self) -> bool {
        !self.num.is_zero() && self.number_p == 0 && self.number_at(0) == b'0' && self.num.post != 0
    }

    /// Whether the last relevant digit is the decimal point.
    fn last_relevant_is_dot(&self) -> bool {
        self.last_relevant
            .is_some_and(|at| self.number_at(at) == b'.')
    }

    /// `NUM_add_locale_symbol`.
    fn add_locale_symbol(&mut self, pattern: &str) {
        let len = pg_mbcliplen(pattern, NUM_MAX_ITEM_SIZ);
        self.out.extend_from_slice(&pattern.as_bytes()[..len]);
    }
}

/// `NUM_processor` for `to_char`: the text of the number `number` in the
/// format `node`. `number` is digits with a decimal point, and the sign is
/// `sign`.
pub(super) fn num_to_char(
    node: &[FormatNode<Num>],
    num: &mut NumDesc,
    number: Vec<u8>,
    out_pre_spaces: i32,
    sign: u8,
    session: &dyn Session,
) -> Result<String> {
    let to_char = ToChar {
        number,
        out_pre_spaces,
        sign,
    };
    let out = num_processor(node, num, Some(to_char), &[], session)?;
    // The text ends at the first NUL, as a C string does.
    let end = out.iter().position(|&b| b == 0).unwrap_or(out.len());
    Ok(String::from_utf8(out[..end].to_vec()).expect("to_char writes UTF-8"))
}

/// `NUM_processor` for `to_number`: the number that the text `input` has
/// in the format `node`, as a text that `numeric_in` reads.
pub(super) fn num_from_char(
    node: &[FormatNode<Num>],
    num: &mut NumDesc,
    input: &[u8],
    session: &dyn Session,
) -> Result<String> {
    let number = num_processor(node, num, None, input, session)?;
    Ok(String::from_utf8(number).expect("to_number reads ASCII digits"))
}

/// The arguments of `NUM_processor` that only `to_char` gives.
struct ToChar {
    number: Vec<u8>,
    out_pre_spaces: i32,
    sign: u8,
}

/// `NUM_processor`: `to_char` when `to_char` is given, else `to_number`
/// of `input`.
fn num_processor(
    node: &[FormatNode<Num>],
    num: &mut NumDesc,
    to_char: Option<ToChar>,
    input: &[u8],
    session: &dyn Session,
) -> Result<Vec<u8>> {
    let is_to_char = to_char.is_some();
    let (number, to_char_out_pre_spaces, sign) = match to_char {
        Some(ToChar {
            number,
            out_pre_spaces,
            sign,
        }) => (number, out_pre_spaces, sign),
        None => (Vec::new(), 0, 0),
    };
    if num.zero_start != 0 {
        num.zero_start -= 1;
    }

    if num.is_eeee() {
        if !is_to_char {
            return Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                "\"EEEE\" not supported for input",
            ));
        }
        return Ok(number);
    }

    let locale = num_prepare_locale(num, session)?;
    let mut np = NumProc {
        is_to_char,
        num,
        sign: 0,
        sign_wrote: false,
        num_count: 0,
        num_in: false,
        num_curr: 0,
        out_pre_spaces: 0,
        read_dec: false,
        read_post: 0,
        read_pre: 0,
        number,
        number_p: 0,
        out: Vec::new(),
        input,
        inout_p: 0,
        last_relevant: None,
        locale,
    };

    if is_to_char {
        np.sign = sign;

        // MI, PL and SG write the sign themselves, not with the number.
        if np.num.is_plus() || np.num.is_minus() {
            // Only PL without MI needs the sign of the number.
            np.sign_wrote = !np.num.is_plus() || np.num.is_minus();
        } else {
            if np.sign != b'-' && np.num.is_fillmode() {
                np.num.flag &= !NUM_F_BRACKET;
            }
            np.sign_wrote = np.sign == b'+' && np.num.is_fillmode() && !np.num.is_lsign();
            if np.num.lsign == NUM_LSIGN_PRE && np.num.pre == np.num.pre_lsign_num {
                np.num.lsign = NUM_LSIGN_POST;
            }
        }
    }

    np.num_count = np.num.post + np.num.pre - 1;

    if is_to_char {
        np.out_pre_spaces = to_char_out_pre_spaces;

        if np.num.is_fillmode() && np.num.is_decimal() {
            np.last_relevant = get_last_relevant_decnum(&np.number);

            // The digits of `0` are not removed. The last relevant digit
            // is not after the end of the number, which can be shorter
            // than the format when the precision limits it.
            if let Some(last_relevant) = np.last_relevant {
                if np.num.zero_end > np.out_pre_spaces {
                    let last_zero_pos = (np.number.len() as i32 - 1)
                        .min(np.num.zero_end - np.out_pre_spaces)
                        as usize;
                    if last_relevant < last_zero_pos {
                        np.last_relevant = Some(last_zero_pos);
                    }
                }
            }
        }

        if !np.sign_wrote && np.out_pre_spaces == 0 {
            np.num_count += 1;
        }
    } else {
        np.out_pre_spaces = 0;
        // The first byte is the place of the sign.
        np.number = vec![b' '];
    }

    np.num_in = false;
    np.num_curr = 0;
    np.number_p = if is_to_char { 0 } else { 1 };

    for n in node {
        if !np.is_to_char && np.overload() {
            break;
        }

        let key = match *n {
            FormatNode::Action { key, .. } => key,
            FormatNode::Char(ch) | FormatNode::Separator(ch) | FormatNode::Space(ch) => {
                // to_char copies a character of the format. to_number skips
                // one character of the text, whatever it is.
                if np.is_to_char {
                    let mut buf = [0; 4];
                    np.out
                        .extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                } else {
                    np.inout_p += pg_mblen_range(np.input, np.inout_p);
                }
                continue;
            }
        };

        // Most keywords of to_number move to the next byte of the text at
        // the end of the loop: `break` in C. A keyword that does not move
        // there is `continue` in C.
        match key.id {
            Num::NINE | Num::ZERO | Num::DEC | Num::D => {
                if np.is_to_char {
                    num_numpart_to_char(&mut np, key.id);
                    continue;
                }
                num_numpart_from_char(&mut np, key.id);
            }

            Num::COMMA => {
                if np.is_to_char {
                    if !np.num_in {
                        if np.num.is_fillmode() {
                            continue;
                        }
                        np.out.push(b' ');
                    } else {
                        np.out.push(b',');
                    }
                    continue;
                }
                if !np.num_in && np.num.is_fillmode() {
                    continue;
                }
                if np.input_at(np.inout_p) != b',' {
                    continue;
                }
            }

            Num::G => {
                let pattern = np.locale.thousands_sep;
                if np.is_to_char {
                    let len = pg_mbcliplen(pattern, NUM_MAX_ITEM_SIZ);
                    if !np.num_in {
                        if np.num.is_fillmode() {
                            continue;
                        }
                        // One space for each character of the symbol.
                        let chars = pattern[..len].chars().count();
                        np.out.extend(std::iter::repeat_n(b' ', chars));
                    } else {
                        np.out.extend_from_slice(&pattern.as_bytes()[..len]);
                    }
                    continue;
                }
                if !np.num_in && np.num.is_fillmode() {
                    continue;
                }
                // The separator is often a data character, '.' or ',', so
                // it is skipped only when the text has it.
                let len = pattern.len();
                if np.amount(len) && np.input[np.inout_p..].starts_with(pattern.as_bytes()) {
                    np.inout_p += len - 1;
                } else {
                    continue;
                }
            }

            Num::L => {
                let pattern = np.locale.currency_symbol;
                if np.is_to_char {
                    let len = pg_mbcliplen(pattern, NUM_MAX_ITEM_SIZ);
                    np.out.extend_from_slice(&pattern.as_bytes()[..len]);
                    continue;
                }
                num_eat_non_data_chars(&mut np, pattern.chars().count());
                continue;
            }

            Num::RN | Num::rn => {
                if np.is_to_char {
                    let end = np.number[np.number_p..]
                        .iter()
                        .position(|&b| b == 0)
                        .map_or(np.number.len(), |end| np.number_p + end);
                    let roman =
                        std::str::from_utf8(&np.number[np.number_p..end]).expect("ASCII numerals");
                    let roman = if key.id == Num::rn {
                        asc_tolower(roman)
                    } else {
                        roman.to_string()
                    };
                    if np.num.is_fillmode() {
                        np.out.extend_from_slice(roman.as_bytes());
                    } else {
                        np.out.extend_from_slice(format!("{roman:>15}").as_bytes());
                    }
                    continue;
                }
                let Some(roman_result) = roman_to_int(&mut np) else {
                    return Err(ereport(
                        ERRCODE_INVALID_TEXT_REPRESENTATION,
                        "invalid Roman numeral",
                    ));
                };
                let digits = roman_result.to_string();
                for byte in digits.bytes() {
                    let at = np.number_p;
                    np.set_number(at, byte);
                    np.number_p += 1;
                }
                np.num.pre = digits.len() as i32;
                np.num.post = 0;
                // roman_to_int read all the numerals.
                continue;
            }

            Num::th | Num::TH => {
                if np.num.is_roman()
                    || np.number_at(0) == b'#'
                    || np.sign == b'-'
                    || np.num.is_decimal()
                {
                    continue;
                }
                if np.is_to_char {
                    let end = np
                        .number
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(np.number.len());
                    let digits = std::str::from_utf8(&np.number[..end]).expect("ASCII digits");
                    let th = get_th(digits, key.id == Num::TH)?;
                    np.out.extend_from_slice(th.as_bytes());
                    continue;
                }
                // Each ordinal ending has 2 characters.
                num_eat_non_data_chars(&mut np, 2);
                continue;
            }

            Num::MI | Num::PL => {
                let mark = if key.id == Num::MI { b'-' } else { b'+' };
                if np.is_to_char {
                    if np.sign == mark {
                        np.out.push(mark);
                    } else if np.num.is_fillmode() {
                        continue;
                    } else {
                        np.out.push(b' ');
                    }
                    continue;
                }
                if np.input_at(np.inout_p) == mark {
                    np.set_number(0, mark);
                } else {
                    num_eat_non_data_chars(&mut np, 1);
                    continue;
                }
            }

            Num::SG => {
                if np.is_to_char {
                    np.out.push(np.sign);
                    continue;
                }
                match np.input_at(np.inout_p) {
                    mark @ (b'-' | b'+') => np.set_number(0, mark),
                    _ => {
                        num_eat_non_data_chars(&mut np, 1);
                        continue;
                    }
                }
            }

            // These keywords set flags of the format, which the digits use.
            Num::B | Num::C | Num::E | Num::FM | Num::PR | Num::S | Num::SP | Num::V => continue,
        }
        np.inout_p += 1;
    }

    if np.is_to_char {
        return Ok(np.out);
    }

    // The number ends at `number_p`, without a decimal point at its end.
    let mut end = np.number_p;
    if np.number_at(end - 1) == b'.' {
        end -= 1;
    }
    np.number.truncate(end);
    // The scale is the count of the digits that were read.
    np.num.post = np.read_post;
    Ok(np.number)
}

/// `NUM_prepare_locale`: the symbols of the locale that the format needs.
fn num_prepare_locale(num: &NumDesc, session: &dyn Session) -> Result<LocaleSymbols> {
    if num.need_locale {
        // FIXME(pg-locale): PostgreSQL reads the symbols from the C library
        // (`PGLC_localeconv`) for the locales of `lc_numeric` and
        // `lc_monetary`. There is no locale data here, so only the locale C
        // has symbols. Its `localeconv` has the decimal point "." and empty
        // texts for the other symbols, for which PostgreSQL uses the
        // defaults below. A table of the symbols of each locale replaces
        // this refusal.
        for name in ["lc_numeric", "lc_monetary"] {
            let setting = session
                .setting(name)
                .expect("the session has the locale settings");
            if setting != "C" && setting != "POSIX" {
                return Err(ereport(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!("number formats of the locale \"{setting}\" are not supported"),
                ));
            }
        }
    }
    // The decimal point of the locale C is ".", and without the keyword D
    // the decimal point is "." in all locales. So the flag
    // NUM_F_LDECIMAL changes nothing here. The thousands separator is ","
    // because the decimal point is not ",".
    Ok(LocaleSymbols {
        negative_sign: "-",
        positive_sign: "+",
        decimal: ".",
        thousands_sep: ",",
        currency_symbol: " ",
    })
}

/// `get_last_relevant_decnum`: the position of the last digit of the
/// fraction that is not 0, or of the decimal point when all are 0. None
/// when the number has no decimal point.
fn get_last_relevant_decnum(num: &[u8]) -> Option<usize> {
    let end = num.iter().position(|&b| b == 0).unwrap_or(num.len());
    let p = num[..end].iter().position(|&b| b == b'.')?;
    let mut result = p;
    for (at, &byte) in num.iter().enumerate().take(end).skip(p + 1) {
        if byte != b'0' {
            result = at;
        }
    }
    Some(result)
}

/// `NUM_numpart_to_char`: writes a digit, a space, a zero or the decimal
/// point, and the sign before or after the number.
fn num_numpart_to_char(np: &mut NumProc<'_>, id: Num) {
    if np.num.is_roman() {
        return;
    }
    np.num_in = false;

    // The sign, when the number starts here. `IS_PREDEC_SPACE` writes
    // "0.1" as " .1" in the format "9.9".
    if !np.sign_wrote
        && (np.num_curr >= np.out_pre_spaces
            || (np.num.is_zero() && np.num.zero_start == np.num_curr))
        && (!np.is_predec_space() || np.last_relevant_is_dot())
    {
        if np.num.is_lsign() {
            if np.num.lsign == NUM_LSIGN_PRE {
                let symbol = if np.sign == b'-' {
                    np.locale.negative_sign
                } else {
                    np.locale.positive_sign
                };
                np.add_locale_symbol(symbol);
                np.sign_wrote = true;
            }
        } else if np.num.is_bracket() {
            np.out.push(if np.sign == b'+' { b' ' } else { b'<' });
            np.sign_wrote = true;
        } else if np.sign == b'+' {
            if !np.num.is_fillmode() {
                np.out.push(b' ');
            }
            np.sign_wrote = true;
        } else if np.sign == b'-' {
            np.out.push(b'-');
            np.sign_wrote = true;
        }
    }

    if matches!(id, Num::NINE | Num::ZERO | Num::D | Num::DEC) {
        if np.num_curr < np.out_pre_spaces && (np.num.zero_start > np.num_curr || !np.num.is_zero())
        {
            // A space before the number.
            if !np.num.is_fillmode() {
                np.out.push(b' ');
            }
        } else if np.num.is_zero()
            && np.num_curr < np.out_pre_spaces
            && np.num.zero_start <= np.num_curr
        {
            // A zero before the number.
            np.out.push(b'0');
            np.num_in = true;
        } else {
            if np.number_at(np.number_p) == b'.' {
                // Fill mode writes "n." for the format FM9.9 too.
                if !np.last_relevant_is_dot() || np.num.is_fillmode() {
                    let decimal = np.locale.decimal;
                    np.add_locale_symbol(decimal);
                }
            } else if np
                .last_relevant
                .is_some_and(|last| np.number_p > last && id != Num::ZERO)
            {
                // A 0 at the end of the fraction that fill mode removes.
            } else if np.is_predec_space() {
                if !np.num.is_fillmode() {
                    np.out.push(b' ');
                } else if np.last_relevant_is_dot() {
                    // "0" in the format FM9.9 is "0.".
                    np.out.push(b'0');
                }
            } else {
                // A digit. At the end of the number this is the NUL that
                // ends the result.
                np.out.push(np.number_at(np.number_p));
                np.num_in = true;
            }
            if np.number_at(np.number_p) != 0 {
                np.number_p += 1;
            }
        }

        let mut end =
            np.num_count + i32::from(np.out_pre_spaces != 0) + i32::from(np.num.is_decimal());
        if np.last_relevant == Some(np.number_p) {
            end = np.num_curr;
        }

        if np.num_curr + 1 == end {
            if np.sign_wrote && np.num.is_bracket() {
                np.out.push(if np.sign == b'+' { b' ' } else { b'>' });
            } else if np.num.is_lsign() && np.num.lsign == NUM_LSIGN_POST {
                let symbol = if np.sign == b'-' {
                    np.locale.negative_sign
                } else {
                    np.locale.positive_sign
                };
                np.add_locale_symbol(symbol);
            }
        }
    }

    np.num_curr += 1;
}

/// `NUM_numpart_from_char`: reads a sign, a digit or the decimal point.
fn num_numpart_from_char(np: &mut NumProc<'_>, id: Num) {
    if np.overload() {
        return;
    }
    if np.input_at(np.inout_p) == b' ' {
        np.inout_p += 1;
    }
    if np.overload() {
        return;
    }

    // The sign before the number.
    if np.number_at(0) == b' '
        && matches!(id, Num::ZERO | Num::NINE)
        && np.read_pre + np.read_post == 0
    {
        if np.num.is_lsign() && np.num.lsign == NUM_LSIGN_PRE {
            let negative = np.locale.negative_sign.as_bytes();
            let positive = np.locale.positive_sign.as_bytes();
            if !negative.is_empty()
                && np.amount(negative.len())
                && np.input[np.inout_p..].starts_with(negative)
            {
                np.inout_p += negative.len();
                np.set_number(0, b'-');
            } else if !positive.is_empty()
                && np.amount(positive.len())
                && np.input[np.inout_p..].starts_with(positive)
            {
                np.inout_p += positive.len();
                np.set_number(0, b'+');
            }
        } else {
            let c = np.input_at(np.inout_p);
            if c == b'-' || (np.num.is_bracket() && c == b'<') {
                np.set_number(0, b'-');
                np.inout_p += 1;
            } else if c == b'+' {
                np.set_number(0, b'+');
                np.inout_p += 1;
            }
        }
    }

    if np.overload() {
        return;
    }

    // A digit or the decimal point.
    let mut isread = false;
    let c = np.input_at(np.inout_p);
    if c.is_ascii_digit() {
        if np.read_dec && np.read_post == np.num.post {
            return;
        }
        let at = np.number_p;
        np.set_number(at, c);
        np.number_p += 1;
        if np.read_dec {
            np.read_post += 1;
        } else {
            np.read_pre += 1;
        }
        isread = true;
    } else if np.num.is_decimal() && !np.read_dec {
        // The decimal point is "." without the keyword D, so the text is
        // always compared with it.
        let decimal = np.locale.decimal.as_bytes();
        if !decimal.is_empty()
            && np.amount(decimal.len())
            && np.input[np.inout_p..].starts_with(decimal)
        {
            np.inout_p += decimal.len() - 1;
            let at = np.number_p;
            np.set_number(at, b'.');
            np.number_p += 1;
            np.read_dec = true;
            isread = true;
        }
    }

    if np.overload() {
        return;
    }

    // The sign after the last digit. Its place is hard to know, as in
    // FM9999.9999999S for "123.001-" or FM9.999999MI for "5.01-".
    if np.number_at(0) == b' ' && np.read_pre + np.read_post > 0 {
        if np.num.is_lsign()
            && isread
            && np.inout_p + 1 < np.input.len()
            && !np.input_at(np.inout_p + 1).is_ascii_digit()
        {
            // The sign of the locale is after the last digit.
            let tmp = np.inout_p;
            np.inout_p += 1;
            let negative = np.locale.negative_sign.as_bytes();
            let positive = np.locale.positive_sign.as_bytes();
            // The loop of NUM_processor moves one byte more.
            if !negative.is_empty()
                && np.amount(negative.len())
                && np.input[np.inout_p..].starts_with(negative)
            {
                np.inout_p += negative.len() - 1;
                np.set_number(0, b'-');
            } else if !positive.is_empty()
                && np.amount(positive.len())
                && np.input[np.inout_p..].starts_with(positive)
            {
                np.inout_p += positive.len() - 1;
                np.set_number(0, b'+');
            }
            if np.number_at(0) == b' ' {
                // No sign was read.
                np.inout_p = tmp;
            }
        } else if !isread && !np.num.is_lsign() && (np.num.is_plus() || np.num.is_minus()) {
            // A sign of MI, PL or SG when the format does not say where it
            // is. The loop of NUM_processor moves past it.
            let c = np.input_at(np.inout_p);
            if c == b'-' || c == b'+' {
                np.set_number(0, c);
            }
        }
    }
}

/// `NUM_eat_non_data_chars`: skips `n` characters of the text, but not a
/// character that can be a part of the number.
fn num_eat_non_data_chars(np: &mut NumProc<'_>, n: usize) {
    for _ in 0..n {
        if np.overload() {
            break;
        }
        if b"0123456789.,+-".contains(&np.input_at(np.inout_p)) {
            break;
        }
        np.inout_p += pg_mblen_range(np.input, np.inout_p);
    }
}

/// `roman_to_int`: the value of the Roman numeral at the position of the
/// text, from 1 to 3999. Moves past the numerals. None when the numeral is
/// not valid.
fn roman_to_int(np: &mut NumProc<'_>) -> Option<i32> {
    /// `ROMAN_VAL`.
    fn roman_val(r: u8) -> i32 {
        match r {
            b'I' => 1,
            b'V' => 5,
            b'X' => 10,
            b'L' => 50,
            b'C' => 100,
            b'D' => 500,
            b'M' => 1000,
            _ => 0,
        }
    }
    /// `IS_VALID_SUB_COMB`.
    fn is_valid_sub_comb(curr: u8, next: u8) -> bool {
        (curr == b'I' && (next == b'V' || next == b'X'))
            || (curr == b'X' && (next == b'L' || next == b'C'))
            || (curr == b'C' && (next == b'D' || next == b'M'))
    }

    while !np.overload() && crate::functions::numutils::isspace(np.input_at(np.inout_p)) {
        np.inout_p += 1;
    }

    // The numerals, at most MAX_ROMAN_LEN of them.
    let mut roman_chars = Vec::with_capacity(MAX_ROMAN_LEN);
    while roman_chars.len() < MAX_ROMAN_LEN && !np.overload() {
        let curr_char = np.input_at(np.inout_p).to_ascii_uppercase();
        if roman_val(curr_char) == 0 {
            break;
        }
        roman_chars.push(curr_char);
        np.inout_p += 1;
    }
    if roman_chars.is_empty() {
        return None;
    }

    let len = roman_chars.len();
    let mut result = 0;
    let mut repeat_count = 1;
    let (mut v_count, mut l_count, mut d_count) = (0, 0, 0);
    let mut subtraction_encountered = false;
    let mut last_subtracted_value = 0;
    // Whether V, L or D, which cannot be repeated or be before a larger
    // numeral, comes before `value`.
    let blocked = |value: i32, v: i32, l: i32, d: i32| {
        (v != 0 && value >= roman_val(b'V'))
            || (l != 0 && value >= roman_val(b'L'))
            || (d != 0 && value >= roman_val(b'D'))
    };
    let mut i = 0;
    while i < len {
        let curr_char = roman_chars[i];
        let curr_value = roman_val(curr_char);

        // After a subtraction, no numeral is as large as the subtracted one.
        if subtraction_encountered && curr_value >= last_subtracted_value {
            return None;
        }
        if blocked(curr_value, v_count, l_count, d_count) {
            return None;
        }
        match curr_char {
            b'V' => v_count += 1,
            b'L' => l_count += 1,
            b'D' => d_count += 1,
            _ => {}
        }

        if i < len - 1 {
            let next_char = roman_chars[i + 1];
            let next_value = roman_val(next_char);
            if curr_value < next_value {
                if !is_valid_sub_comb(curr_char, next_char) {
                    return None;
                }
                // A repeated numeral before a subtraction, as in MCCM.
                if repeat_count > 1 {
                    return None;
                }
                // The checks of the next numeral, which is skipped.
                if blocked(next_value, v_count, l_count, d_count) {
                    return None;
                }
                match next_char {
                    b'V' => v_count += 1,
                    b'L' => l_count += 1,
                    b'D' => d_count += 1,
                    _ => {}
                }
                i += 1;
                repeat_count = 1;
                subtraction_encountered = true;
                last_subtracted_value = curr_value;
                result += next_value - curr_value;
            } else {
                if curr_char == next_char {
                    repeat_count += 1;
                    if repeat_count > 3 {
                        return None;
                    }
                } else {
                    repeat_count = 1;
                }
                result += curr_value;
            }
        } else {
            result += curr_value;
        }
        i += 1;
    }
    Some(result)
}

/// `int_to_roman`: the Roman numeral of `number` in uppercase, or 15 `#`
/// when the number is not from 1 to 3999.
pub(super) fn int_to_roman(number: i32) -> Vec<u8> {
    if !(1..=3999).contains(&number) {
        return vec![b'#'; MAX_ROMAN_LEN];
    }
    let numstr = number.to_string();
    let mut result = String::with_capacity(MAX_ROMAN_LEN);
    let mut len = numstr.len();
    for digit in numstr.bytes() {
        // Zeros write nothing.
        if digit != b'0' {
            let num = usize::from(digit - b'1');
            match len {
                4 => result.extend(std::iter::repeat_n('M', num + 1)),
                3 => result.push_str(RM100[num]),
                2 => result.push_str(RM10[num]),
                1 => result.push_str(RM1[num]),
                _ => unreachable!("a number up to 3999 has 4 digits"),
            }
        }
        len -= 1;
    }
    result.into_bytes()
}

/// `pg_mblen_range`: the length of the UTF-8 character whose first byte is
/// at `at`, but not past the end of `bytes`. A byte that does not start a
/// character is one byte long, as in `pg_utf_mblen`.
fn pg_mblen_range(bytes: &[u8], at: usize) -> usize {
    let first = bytes[at];
    let len = if first & 0x80 == 0 {
        1
    } else if first & 0xe0 == 0xc0 {
        2
    } else if first & 0xf0 == 0xe0 {
        3
    } else if first & 0xf8 == 0xf0 {
        4
    } else {
        1
    };
    len.min(bytes.len() - at)
}
