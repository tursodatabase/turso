//! Port of `src/common/unicode_case.c`: the case mappings of Unicode, of the
//! Unicode version of PostgreSQL.

use super::unicode_case_table::{
    case_index, CASE_MAP_FOLD, CASE_MAP_LOWER, CASE_MAP_SPECIAL, CASE_MAP_TITLE, CASE_MAP_UPPER,
    PG_U_FINAL_SIGMA, SPECIAL_CASE,
};
use super::unicode_category::{pg_u_prop_case_ignorable, pg_u_prop_cased};

/// PostgreSQL's `CaseKind`. The number is the index of the kind in a
/// special mapping.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CaseKind {
    Lower = 0,
    Title = 1,
    Upper = 2,
    Fold = 3,
}

impl CaseKind {
    /// The simple map of the kind.
    fn map(self) -> &'static [u32] {
        match self {
            CaseKind::Lower => &CASE_MAP_LOWER,
            CaseKind::Title => &CASE_MAP_TITLE,
            CaseKind::Upper => &CASE_MAP_UPPER,
            CaseKind::Fold => &CASE_MAP_FOLD,
        }
    }
}

/// The result of [casemap].
enum CaseMapResult {
    /// No mapping: the character stays.
    Itself,
    /// One code point.
    Simple(u32),
    /// Up to three code points, ended by 0.
    Special(&'static [u32; 3]),
}

pub(crate) fn unicode_lowercase_simple(code: u32) -> u32 {
    find_case_map(code, &CASE_MAP_LOWER)
}

pub(crate) fn unicode_uppercase_simple(code: u32) -> u32 {
    find_case_map(code, &CASE_MAP_UPPER)
}

/// `src` in lowercase. With `full`, a character can map to several
/// characters, and a mapping can depend on the characters around it.
pub(super) fn unicode_strlower(src: &str, full: bool) -> String {
    convert_case(src, CaseKind::Lower, full, None)
}

/// `src` in titlecase: the character at each word boundary in titlecase
/// (in uppercase when `full` is false) and the others in lowercase.
///
/// `wbnext` gives the byte offsets of the word boundaries in order: first
/// 0, then the offset of the start of each word and of the character after
/// each word, then the length of `src`.
pub(super) fn unicode_strtitle(src: &str, full: bool, wbnext: &mut dyn FnMut() -> usize) -> String {
    convert_case(src, CaseKind::Title, full, Some(wbnext))
}

/// `src` in uppercase.
pub(super) fn unicode_strupper(src: &str, full: bool) -> String {
    convert_case(src, CaseKind::Upper, full, None)
}

/// `src` with its case folded.
pub(super) fn unicode_strfold(src: &str, full: bool) -> String {
    convert_case(src, CaseKind::Fold, full, None)
}

/// The Default Case Conversion algorithm of Unicode.
///
/// For titlecase, the word boundary does not move to the next cased
/// character, as Unicode says it can: PostgreSQL does not do that.
fn convert_case(
    src: &str,
    str_casekind: CaseKind,
    full: bool,
    mut wbnext: Option<&mut dyn FnMut() -> usize>,
) -> String {
    assert_eq!(str_casekind == CaseKind::Title, wbnext.is_some());
    let mut dst = String::with_capacity(src.len());
    // The kind of a character changes from character to character in
    // titlecase.
    let mut chr_casekind = str_casekind;
    let mut boundary = 0;
    if let Some(wbnext) = wbnext.as_mut() {
        boundary = wbnext();
        assert_eq!(boundary, 0, "the start of the text is a boundary");
    }
    for (srcoff, ch) in src.char_indices() {
        if let Some(wbnext) = wbnext.as_mut() {
            if srcoff == boundary {
                chr_casekind = if full {
                    CaseKind::Title
                } else {
                    CaseKind::Upper
                };
                boundary = wbnext();
            } else {
                chr_casekind = CaseKind::Lower;
            }
        }
        match casemap(ch as u32, chr_casekind, full, src, srcoff) {
            CaseMapResult::Itself => dst.push(ch),
            CaseMapResult::Simple(code) => dst.push(to_char(code)),
            CaseMapResult::Special(codes) => {
                dst.extend(
                    codes
                        .iter()
                        .take_while(|&&code| code != 0)
                        .map(|&code| to_char(code)),
                );
            }
        }
    }
    dst
}

fn to_char(code: u32) -> char {
    char::from_u32(code).expect("a case mapping is a character")
}

/// Whether the character at the byte offset `offset` of `str` is in the
/// context Final_Sigma of Unicode (table 3-17): a cased character is before
/// it and no cased character is after it. Characters that are
/// Case_Ignorable do not count, also when they are cased. The start and the
/// end of the text are not cased characters.
///
/// This is the function of PostgreSQL 18.5 and later. The function of 18.4
/// also said yes when only Case_Ignorable characters were before the
/// character.
fn check_final_sigma(str: &str, offset: usize) -> bool {
    let first_that_counts = |ch: &char| !pg_u_prop_case_ignorable(*ch as u32);
    let cased = |ch: char| pg_u_prop_cased(ch as u32);
    let preceded_by_cased = str[..offset]
        .chars()
        .rev()
        .find(first_that_counts)
        .is_some_and(cased);
    let followed_by_cased = str[offset..]
        .chars()
        .skip(1)
        .find(first_that_counts)
        .is_some_and(cased);
    preceded_by_cased && !followed_by_cased
}

/// Whether the conditions of a special mapping hold for the character at
/// the byte offset `offset` of `str`. Final_Sigma is the only condition
/// that PostgreSQL knows.
fn check_special_conditions(conditions: i16, str: &str, offset: usize) -> bool {
    if conditions == 0 {
        return true;
    }
    assert_eq!(conditions, PG_U_FINAL_SIGMA);
    check_final_sigma(str, offset)
}

/// The mapping of the code point `u1`, which is at the byte offset `srcoff`
/// of `src`, to the case `casekind`. A special mapping is the result only
/// with `full` and when its conditions hold.
fn casemap(u1: u32, casekind: CaseKind, full: bool, src: &str, srcoff: usize) -> CaseMapResult {
    // The first entry of each map is reserved, so the ASCII code points
    // start at index 1.
    if u1 < 0x80 {
        return CaseMapResult::Simple(casekind.map()[u1 as usize + 1]);
    }
    let idx = usize::from(case_index(u1));
    if idx == 0 {
        return CaseMapResult::Itself;
    }
    let special = usize::from(CASE_MAP_SPECIAL[idx]);
    if full
        && special != 0
        && check_special_conditions(SPECIAL_CASE[special].conditions, src, srcoff)
    {
        return CaseMapResult::Special(&SPECIAL_CASE[special].map[casekind as usize]);
    }
    CaseMapResult::Simple(casekind.map()[idx])
}

/// The simple mapping of `ucs` in `map`, or `ucs` when it has none.
fn find_case_map(ucs: u32, map: &[u32]) -> u32 {
    let mapped = if ucs < 0x80 {
        map[ucs as usize + 1]
    } else {
        map[usize::from(case_index(ucs))]
    };
    if mapped != 0 {
        mapped
    } else {
        ucs
    }
}
