//! The format strings of `to_char` and `to_timestamp`, as formatting.c of
//! PostgreSQL reads them: the keywords of date and time formats, the
//! prefixes and suffixes, and `parse_format`.

use super::super::format_parser::{self, index_seq_search};
use super::super::ordinal::ordinal_suffix;
use turso_core::Result;

/// `DCH_poz`: the keywords of a date and time format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Dch {
    AUpperD,
    AUpperM,
    AdUpper,
    AmUpper,
    BUpperC,
    BcUpper,
    Cc,
    DayUpper,
    Ddd,
    Dd,
    DyUpper,
    DayMixed,
    DyMixed,
    D,
    Ff1,
    Ff2,
    Ff3,
    Ff4,
    Ff5,
    Ff6,
    Fx,
    Hh24,
    Hh12,
    Hh,
    Iddd,
    Id,
    Iw,
    Iyyy,
    Iyy,
    Iy,
    I,
    J,
    Mi,
    Mm,
    MonthUpper,
    MonUpper,
    Ms,
    MonthMixed,
    MonMixed,
    Of,
    PUpperM,
    PmUpper,
    Q,
    RmUpper,
    Ssss,
    Ss,
    Tzh,
    Tzm,
    TzUpper,
    Us,
    Ww,
    W,
    YYyy,
    Yyyy,
    Yyy,
    Yy,
    Y,
    ALowerD,
    ALowerM,
    AdLower,
    AmLower,
    BLowerC,
    BcLower,
    DayLower,
    DyLower,
    MonthLower,
    MonLower,
    PLowerM,
    PmLower,
    RmLower,
    TzLower,
}

#[derive(Debug)]
pub(super) struct KeyWord {
    pub(super) name: &'static str,
    pub(super) id: Dch,
}

const fn key(name: &'static str, id: Dch) -> KeyWord {
    KeyWord { name, id }
}

/// `DCH_keywords`, in PostgreSQL's order: of the keywords that start with the
/// same character, the first that the text starts with is the one.
pub(super) const DCH_KEYWORDS: &[KeyWord] = &[
    key("A.D.", Dch::AUpperD),
    key("A.M.", Dch::AUpperM),
    key("AD", Dch::AdUpper),
    key("AM", Dch::AmUpper),
    key("B.C.", Dch::BUpperC),
    key("BC", Dch::BcUpper),
    key("CC", Dch::Cc),
    key("DAY", Dch::DayUpper),
    key("DDD", Dch::Ddd),
    key("DD", Dch::Dd),
    key("DY", Dch::DyUpper),
    key("Day", Dch::DayMixed),
    key("Dy", Dch::DyMixed),
    key("D", Dch::D),
    key("FF1", Dch::Ff1),
    key("FF2", Dch::Ff2),
    key("FF3", Dch::Ff3),
    key("FF4", Dch::Ff4),
    key("FF5", Dch::Ff5),
    key("FF6", Dch::Ff6),
    key("FX", Dch::Fx),
    key("HH24", Dch::Hh24),
    key("HH12", Dch::Hh12),
    key("HH", Dch::Hh),
    key("IDDD", Dch::Iddd),
    key("ID", Dch::Id),
    key("IW", Dch::Iw),
    key("IYYY", Dch::Iyyy),
    key("IYY", Dch::Iyy),
    key("IY", Dch::Iy),
    key("I", Dch::I),
    key("J", Dch::J),
    key("MI", Dch::Mi),
    key("MM", Dch::Mm),
    key("MONTH", Dch::MonthUpper),
    key("MON", Dch::MonUpper),
    key("MS", Dch::Ms),
    key("Month", Dch::MonthMixed),
    key("Mon", Dch::MonMixed),
    key("OF", Dch::Of),
    key("P.M.", Dch::PUpperM),
    key("PM", Dch::PmUpper),
    key("Q", Dch::Q),
    key("RM", Dch::RmUpper),
    key("SSSSS", Dch::Ssss),
    key("SSSS", Dch::Ssss),
    key("SS", Dch::Ss),
    key("TZH", Dch::Tzh),
    key("TZM", Dch::Tzm),
    key("TZ", Dch::TzUpper),
    key("US", Dch::Us),
    key("WW", Dch::Ww),
    key("W", Dch::W),
    key("Y,YYY", Dch::YYyy),
    key("YYYY", Dch::Yyyy),
    key("YYY", Dch::Yyy),
    key("YY", Dch::Yy),
    key("Y", Dch::Y),
    key("a.d.", Dch::ALowerD),
    key("a.m.", Dch::ALowerM),
    key("ad", Dch::AdLower),
    key("am", Dch::AmLower),
    key("b.c.", Dch::BLowerC),
    key("bc", Dch::BcLower),
    key("cc", Dch::Cc),
    key("day", Dch::DayLower),
    key("ddd", Dch::Ddd),
    key("dd", Dch::Dd),
    key("dy", Dch::DyLower),
    key("d", Dch::D),
    key("ff1", Dch::Ff1),
    key("ff2", Dch::Ff2),
    key("ff3", Dch::Ff3),
    key("ff4", Dch::Ff4),
    key("ff5", Dch::Ff5),
    key("ff6", Dch::Ff6),
    key("fx", Dch::Fx),
    key("hh24", Dch::Hh24),
    key("hh12", Dch::Hh12),
    key("hh", Dch::Hh),
    key("iddd", Dch::Iddd),
    key("id", Dch::Id),
    key("iw", Dch::Iw),
    key("iyyy", Dch::Iyyy),
    key("iyy", Dch::Iyy),
    key("iy", Dch::Iy),
    key("i", Dch::I),
    key("j", Dch::J),
    key("mi", Dch::Mi),
    key("mm", Dch::Mm),
    key("month", Dch::MonthLower),
    key("mon", Dch::MonLower),
    key("ms", Dch::Ms),
    key("of", Dch::Of),
    key("p.m.", Dch::PLowerM),
    key("pm", Dch::PmLower),
    key("q", Dch::Q),
    key("rm", Dch::RmLower),
    key("sssss", Dch::Ssss),
    key("ssss", Dch::Ssss),
    key("ss", Dch::Ss),
    key("tzh", Dch::Tzh),
    key("tzm", Dch::Tzm),
    key("tz", Dch::TzLower),
    key("us", Dch::Us),
    key("ww", Dch::Ww),
    key("w", Dch::W),
    key("y,yyy", Dch::YYyy),
    key("yyyy", Dch::Yyyy),
    key("yyy", Dch::Yyy),
    key("yy", Dch::Yy),
    key("y", Dch::Y),
];

pub(super) const SUFFIX_FM: u8 = 0x01;
pub(super) const SUFFIX_TH_UPPER: u8 = 0x02;
pub(super) const SUFFIX_TH_LOWER: u8 = 0x04;
pub(super) const SUFFIX_SP: u8 = 0x08;
pub(super) const SUFFIX_TM: u8 = 0x10;

/// `DCH_suff`: the prefixes `FM` and `TM`, and the postfixes `TH`, `th` and `SP`.
const PREFIXES: &[(&str, u8)] = &[
    ("FM", SUFFIX_FM),
    ("fm", SUFFIX_FM),
    ("TM", SUFFIX_TM),
    ("tm", SUFFIX_TM),
];
const POSTFIXES: &[(&str, u8)] = &[
    ("TH", SUFFIX_TH_UPPER),
    ("th", SUFFIX_TH_LOWER),
    ("SP", SUFFIX_SP),
];

/// What a date and time keyword does: the keyword and its prefix and postfix.
#[derive(Debug)]
pub(super) struct Action {
    pub(super) key: &'static KeyWord,
    pub(super) suffix: u8,
}

pub(super) type Node = format_parser::Node<Action>;

pub(super) fn has_suffix(suffix: u8, flag: u8) -> bool {
    suffix & flag != 0
}

pub(super) fn has_th(suffix: u8) -> bool {
    suffix & (SUFFIX_TH_UPPER | SUFFIX_TH_LOWER) != 0
}

/// `str_numth`: the number with its ordinal suffix.
pub(super) fn with_ordinal(digits: String, suffix: u8) -> Result<String> {
    let th = ordinal_suffix(digits.as_bytes(), suffix & SUFFIX_TH_UPPER != 0)?;
    Ok(digits + th)
}

fn find_suffix(text: &str, table: &[(&str, u8)]) -> Option<(usize, u8)> {
    table
        .iter()
        .find(|(name, _)| text.starts_with(name))
        .map(|(name, flag)| (name.len(), *flag))
}

/// `parse_format` for a date and time format.
pub(super) fn parse_format(format: &str) -> Result<Vec<Node>> {
    format_parser::parse_format(format, |text| {
        let mut read = 0;
        let mut suffix = 0;
        if let Some((length, flag)) = find_suffix(text, PREFIXES) {
            suffix |= flag;
            read += length;
        }
        let Some(key) = index_seq_search(&text[read..], DCH_KEYWORDS, |keyword| keyword.name)
        else {
            return Ok((read, None));
        };
        read += key.name.len();
        if let Some((length, flag)) = find_suffix(&text[read..], POSTFIXES) {
            suffix |= flag;
            read += length;
        }
        Ok((read, Some(Action { key, suffix })))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn describe(format: &str) -> Vec<String> {
        parse_format(format)
            .unwrap()
            .iter()
            .map(|node| match node {
                Node::Action(Action { key, suffix }) => format!("{}:{suffix}", key.name),
                Node::Char(text) => format!("'{text}'"),
            })
            .collect()
    }

    #[test]
    fn keywords_and_separators_are_nodes() {
        assert_eq!(
            describe("YYYY-MM-DD HH24:MI"),
            ["YYYY:0", "'-'", "MM:0", "'-'", "DD:0", "' '", "HH24:0", "':'", "MI:0"]
        );
    }

    #[test]
    fn the_first_keyword_that_the_text_starts_with_is_the_one() {
        assert_eq!(describe("SSSSS"), ["SSSSS:0"]);
        assert_eq!(describe("DDDD"), ["DDD:0", "D:0"]);
        assert_eq!(describe("Month mon"), ["Month:0", "' '", "mon:0"]);
    }

    #[test]
    fn prefixes_and_postfixes_are_the_suffix_of_the_keyword() {
        assert_eq!(
            describe("FMDDth"),
            [format!("DD:{}", SUFFIX_FM | SUFFIX_TH_LOWER)]
        );
        assert_eq!(describe("TMDAY"), [format!("DAY:{SUFFIX_TM}")]);
        assert_eq!(describe("DDSP"), [format!("DD:{SUFFIX_SP}")]);
    }

    #[test]
    fn a_letter_that_is_not_a_keyword_is_text() {
        assert_eq!(describe("Z"), ["'Z'"]);
        assert_eq!(describe(""), Vec::<String>::new());
    }

    #[test]
    fn the_ordinal_suffix_follows_the_postfix() {
        assert_eq!(
            with_ordinal("21".to_string(), SUFFIX_TH_UPPER).unwrap(),
            "21ST"
        );
        assert_eq!(
            with_ordinal("12".to_string(), SUFFIX_TH_LOWER).unwrap(),
            "12th"
        );
    }
}
