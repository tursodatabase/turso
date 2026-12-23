//! Port of `src/common/unicode_category.c`: the General Category and the
//! properties of a code point, of the Unicode version of PostgreSQL.

use super::unicode_category_table::{
    UNICODE_ALPHABETIC, UNICODE_CASE_IGNORABLE, UNICODE_CATEGORIES, UNICODE_LOWERCASE,
    UNICODE_OPT_ASCII, UNICODE_UPPERCASE, UNICODE_WHITE_SPACE,
};

// The General Categories: PostgreSQL's `pg_unicode_category`. The numbers
// are those of ICU's `UCharCategory`.
pub(in crate::functions) const PG_U_UNASSIGNED: u8 = 0;
const PG_U_TITLECASE_LETTER: u8 = 3;
const PG_U_DECIMAL_NUMBER: u8 = 9;
const PG_U_SPACE_SEPARATOR: u8 = 12;
const PG_U_CONTROL: u8 = 15;
const PG_U_SURROGATE: u8 = 18;
const PG_U_DASH_PUNCTUATION: u8 = 19;
const PG_U_OPEN_PUNCTUATION: u8 = 20;
const PG_U_CLOSE_PUNCTUATION: u8 = 21;
const PG_U_CONNECTOR_PUNCTUATION: u8 = 22;
const PG_U_OTHER_PUNCTUATION: u8 = 23;
const PG_U_MATH_SYMBOL: u8 = 24;
const PG_U_CURRENCY_SYMBOL: u8 = 25;
const PG_U_MODIFIER_SYMBOL: u8 = 26;
const PG_U_OTHER_SYMBOL: u8 = 27;
const PG_U_INITIAL_PUNCTUATION: u8 = 28;
const PG_U_FINAL_PUNCTUATION: u8 = 29;

const PG_U_PROP_ALPHABETIC: u8 = 1 << 0;
const PG_U_PROP_LOWERCASE: u8 = 1 << 1;
const PG_U_PROP_UPPERCASE: u8 = 1 << 2;
const PG_U_PROP_CASED: u8 = 1 << 3;
const PG_U_PROP_CASE_IGNORABLE: u8 = 1 << 4;
const PG_U_PROP_WHITE_SPACE: u8 = 1 << 5;

const fn mask(category: u8) -> u32 {
    1 << category
}

const PG_U_P_MASK: u32 = mask(PG_U_CONNECTOR_PUNCTUATION)
    | mask(PG_U_DASH_PUNCTUATION)
    | mask(PG_U_OPEN_PUNCTUATION)
    | mask(PG_U_CLOSE_PUNCTUATION)
    | mask(PG_U_INITIAL_PUNCTUATION)
    | mask(PG_U_FINAL_PUNCTUATION)
    | mask(PG_U_OTHER_PUNCTUATION);
const PG_U_S_MASK: u32 = mask(PG_U_MATH_SYMBOL)
    | mask(PG_U_CURRENCY_SYMBOL)
    | mask(PG_U_MODIFIER_SYMBOL)
    | mask(PG_U_OTHER_SYMBOL);

const PG_U_CHARACTER_TAB: u32 = 0x09;

/// The General Category of `code`.
pub(in crate::functions) fn unicode_category(code: u32) -> u8 {
    assert!(code <= 0x10ffff);
    if code < 0x80 {
        return UNICODE_OPT_ASCII[code as usize].0;
    }
    let position = UNICODE_CATEGORIES.partition_point(|&(_, last, _)| last < code);
    match UNICODE_CATEGORIES.get(position) {
        Some(&(first, _, category)) if first <= code => category,
        _ => PG_U_UNASSIGNED,
    }
}

fn pg_u_prop_alphabetic(code: u32) -> bool {
    property(code, PG_U_PROP_ALPHABETIC, &UNICODE_ALPHABETIC)
}

fn pg_u_prop_lowercase(code: u32) -> bool {
    property(code, PG_U_PROP_LOWERCASE, &UNICODE_LOWERCASE)
}

fn pg_u_prop_uppercase(code: u32) -> bool {
    property(code, PG_U_PROP_UPPERCASE, &UNICODE_UPPERCASE)
}

pub(super) fn pg_u_prop_cased(code: u32) -> bool {
    if code < 0x80 {
        return UNICODE_OPT_ASCII[code as usize].1 & PG_U_PROP_CASED != 0;
    }
    unicode_category(code) == PG_U_TITLECASE_LETTER
        || pg_u_prop_lowercase(code)
        || pg_u_prop_uppercase(code)
}

pub(super) fn pg_u_prop_case_ignorable(code: u32) -> bool {
    property(code, PG_U_PROP_CASE_IGNORABLE, &UNICODE_CASE_IGNORABLE)
}

fn pg_u_prop_white_space(code: u32) -> bool {
    property(code, PG_U_PROP_WHITE_SPACE, &UNICODE_WHITE_SPACE)
}

// The functions below are the character classes of a regular expression,
// by the rules of UTS #18 Annex C. With `posix`, a class has the meaning of
// the "POSIX Compatible" column of that annex.

pub(in crate::functions) fn pg_u_isdigit(code: u32, posix: bool) -> bool {
    if posix {
        (0x30..=0x39).contains(&code)
    } else {
        unicode_category(code) == PG_U_DECIMAL_NUMBER
    }
}

pub(in crate::functions) fn pg_u_isalpha(code: u32) -> bool {
    pg_u_prop_alphabetic(code)
}

pub(in crate::functions) fn pg_u_isalnum(code: u32, posix: bool) -> bool {
    pg_u_isalpha(code) || pg_u_isdigit(code, posix)
}

pub(in crate::functions) fn pg_u_isupper(code: u32) -> bool {
    pg_u_prop_uppercase(code)
}

pub(in crate::functions) fn pg_u_islower(code: u32) -> bool {
    pg_u_prop_lowercase(code)
}

fn pg_u_isblank(code: u32) -> bool {
    code == PG_U_CHARACTER_TAB || unicode_category(code) == PG_U_SPACE_SEPARATOR
}

pub(in crate::functions) fn pg_u_isgraph(code: u32) -> bool {
    let excluded = mask(PG_U_CONTROL) | mask(PG_U_SURROGATE) | mask(PG_U_UNASSIGNED);
    mask(unicode_category(code)) & excluded == 0 && !pg_u_isspace(code)
}

pub(in crate::functions) fn pg_u_isprint(code: u32) -> bool {
    if unicode_category(code) == PG_U_CONTROL {
        return false;
    }
    pg_u_isgraph(code) || pg_u_isblank(code)
}

pub(in crate::functions) fn pg_u_ispunct(code: u32, posix: bool) -> bool {
    if posix {
        if pg_u_isalpha(code) {
            return false;
        }
        mask(unicode_category(code)) & (PG_U_P_MASK | PG_U_S_MASK) != 0
    } else {
        mask(unicode_category(code)) & PG_U_P_MASK != 0
    }
}

pub(in crate::functions) fn pg_u_isspace(code: u32) -> bool {
    pg_u_prop_white_space(code)
}

/// Whether `code` has the property with the bit `ascii_bit` in the table of
/// the ASCII code points, and with the ranges `ranges` for the others.
fn property(code: u32, ascii_bit: u8, ranges: &[(u32, u32)]) -> bool {
    if code < 0x80 {
        return UNICODE_OPT_ASCII[code as usize].1 & ascii_bit != 0;
    }
    range_search(ranges, code)
}

/// Whether one of the ranges `tbl`, which are in order, has `code`.
fn range_search(tbl: &[(u32, u32)], code: u32) -> bool {
    assert!(code <= 0x10ffff);
    let position = tbl.partition_point(|&(_, last)| last < code);
    tbl.get(position).is_some_and(|&(first, _)| first <= code)
}
