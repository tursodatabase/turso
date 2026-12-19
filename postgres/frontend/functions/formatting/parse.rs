//! The parser of a format picture: `parse_format` and the tables of the
//! keywords.
//!
//! A format is a list of nodes. A node is a keyword with its prefix and
//! postfix (`FMDDth`), or one character that is not a part of a keyword.
//! The same parser reads the formats of dates and of numbers. They differ
//! in the table of keywords and in what a character outside a keyword is.

use turso_core::Result;

use crate::functions::error::{
    ereport, Report, ERRCODE_INVALID_DATETIME_FORMAT, ERRCODE_SYNTAX_ERROR,
};
use crate::functions::numutils::isspace;

/// `FromCharDateMode`: the convention of dates that a keyword belongs to.
/// One format cannot have keywords of two conventions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DateMode {
    /// The keyword does not say.
    None,
    /// Day, month and year.
    Gregorian,
    /// The week date of ISO 8601.
    IsoWeek,
}

/// `KeyWord`. A number format does not read `is_digit` and `date_mode`.
#[derive(Debug)]
pub(super) struct KeyWord<I: 'static> {
    pub(super) name: &'static str,
    pub(super) id: I,
    /// Whether the field of the keyword is digits in the text of a date.
    pub(super) is_digit: bool,
    pub(super) date_mode: DateMode,
}

/// `FormatNode`. The end of the list stands for C's node `NODE_TYPE_END`.
#[derive(Debug, Clone, Copy)]
pub(super) enum FormatNode<I: 'static> {
    /// `NODE_TYPE_ACTION`: a keyword, and the `DCH_S_` bits of its prefix
    /// and postfix.
    Action {
        key: &'static KeyWord<I>,
        suffix: u8,
    },
    /// `NODE_TYPE_CHAR`.
    Char(char),
    /// `NODE_TYPE_SEPARATOR`.
    Separator(char),
    /// `NODE_TYPE_SPACE`.
    Space(char),
}

// The suffixes of a keyword of a date format: `FormatNode.suffix` has one
// bit for each.
pub(super) const DCH_S_FM: u8 = 0x01;
pub(super) const DCH_S_TH: u8 = 0x02;
#[allow(non_upper_case_globals)]
pub(super) const DCH_S_th: u8 = 0x04;
const DCH_S_SP: u8 = 0x08;
pub(super) const DCH_S_TM: u8 = 0x10;

/// `TM_SUFFIX_LEN`.
pub(super) const TM_SUFFIX_LEN: usize = 2;

/// `KeySuffix`: a suffix, its bit, and whether it stands before the
/// keyword (`SUFFTYPE_PREFIX`) or after it (`SUFFTYPE_POSTFIX`).
struct KeySuffix {
    name: &'static str,
    id: u8,
    prefix: bool,
}

/// `DCH_suff`.
#[rustfmt::skip]
const DCH_SUFF: [KeySuffix; 7] = [
    KeySuffix { name: "FM", id: DCH_S_FM, prefix: true },
    KeySuffix { name: "fm", id: DCH_S_FM, prefix: true },
    KeySuffix { name: "TM", id: DCH_S_TM, prefix: true },
    KeySuffix { name: "tm", id: DCH_S_TM, prefix: true },
    KeySuffix { name: "TH", id: DCH_S_TH, prefix: false },
    KeySuffix { name: "th", id: DCH_S_th, prefix: false },
    KeySuffix { name: "SP", id: DCH_S_SP, prefix: false },
];

/// `DCH_poz`: the keywords of a date and time format. A keyword in
/// lowercase has its own variant only when it writes something else.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Dch {
    A_D,
    A_M,
    AD,
    AM,
    B_C,
    BC,
    CC,
    DAY,
    DDD,
    DD,
    DY,
    Day,
    Dy,
    D,
    FF1,
    FF2,
    FF3,
    FF4,
    FF5,
    FF6,
    FX,
    HH24,
    HH12,
    HH,
    IDDD,
    ID,
    IW,
    IYYY,
    IYY,
    IY,
    I,
    J,
    MI,
    MM,
    MONTH,
    MON,
    MS,
    Month,
    Mon,
    OF,
    P_M,
    PM,
    Q,
    RM,
    SSSS,
    SS,
    TZH,
    TZM,
    TZ,
    US,
    WW,
    W,
    Y_YYY,
    YYYY,
    YYY,
    YY,
    Y,
    a_d,
    a_m,
    ad,
    am,
    b_c,
    bc,
    day,
    dy,
    month,
    mon,
    p_m,
    pm,
    rm,
    tz,
}

/// `NUM_poz`: the keywords of a number format.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Num {
    COMMA,
    DEC,
    ZERO,
    NINE,
    B,
    C,
    D,
    E,
    FM,
    G,
    L,
    MI,
    PL,
    PR,
    RN,
    SG,
    SP,
    S,
    TH,
    V,
    rn,
    th,
}

/// `DCH_keywords`. The keywords with one first character are together,
/// and a keyword is before the keywords that are the start of it.
#[rustfmt::skip]
const DCH_KEYWORDS: [KeyWord<Dch>; 112] = [
    KeyWord { name: "A.D.", id: Dch::A_D, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "A.M.", id: Dch::A_M, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "AD", id: Dch::AD, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "AM", id: Dch::AM, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "B.C.", id: Dch::B_C, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "BC", id: Dch::BC, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "CC", id: Dch::CC, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "DAY", id: Dch::DAY, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "DDD", id: Dch::DDD, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "DD", id: Dch::DD, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "DY", id: Dch::DY, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "Day", id: Dch::Day, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "Dy", id: Dch::Dy, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "D", id: Dch::D, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "FF1", id: Dch::FF1, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "FF2", id: Dch::FF2, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "FF3", id: Dch::FF3, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "FF4", id: Dch::FF4, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "FF5", id: Dch::FF5, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "FF6", id: Dch::FF6, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "FX", id: Dch::FX, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "HH24", id: Dch::HH24, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "HH12", id: Dch::HH12, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "HH", id: Dch::HH, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "IDDD", id: Dch::IDDD, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "ID", id: Dch::ID, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "IW", id: Dch::IW, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "IYYY", id: Dch::IYYY, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "IYY", id: Dch::IYY, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "IY", id: Dch::IY, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "I", id: Dch::I, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "J", id: Dch::J, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "MI", id: Dch::MI, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "MM", id: Dch::MM, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "MONTH", id: Dch::MONTH, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "MON", id: Dch::MON, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "MS", id: Dch::MS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "Month", id: Dch::Month, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "Mon", id: Dch::Mon, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "OF", id: Dch::OF, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "P.M.", id: Dch::P_M, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "PM", id: Dch::PM, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "Q", id: Dch::Q, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "RM", id: Dch::RM, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "SSSSS", id: Dch::SSSS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "SSSS", id: Dch::SSSS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "SS", id: Dch::SS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "TZH", id: Dch::TZH, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "TZM", id: Dch::TZM, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "TZ", id: Dch::TZ, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "US", id: Dch::US, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "WW", id: Dch::WW, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "W", id: Dch::W, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "Y,YYY", id: Dch::Y_YYY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "YYYY", id: Dch::YYYY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "YYY", id: Dch::YYY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "YY", id: Dch::YY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "Y", id: Dch::Y, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "a.d.", id: Dch::a_d, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "a.m.", id: Dch::a_m, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "ad", id: Dch::ad, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "am", id: Dch::am, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "b.c.", id: Dch::b_c, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "bc", id: Dch::bc, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "cc", id: Dch::CC, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "day", id: Dch::day, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "ddd", id: Dch::DDD, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "dd", id: Dch::DD, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "dy", id: Dch::dy, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "d", id: Dch::D, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "ff1", id: Dch::FF1, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ff2", id: Dch::FF2, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ff3", id: Dch::FF3, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ff4", id: Dch::FF4, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ff5", id: Dch::FF5, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ff6", id: Dch::FF6, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "fx", id: Dch::FX, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "hh24", id: Dch::HH24, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "hh12", id: Dch::HH12, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "hh", id: Dch::HH, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "iddd", id: Dch::IDDD, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "id", id: Dch::ID, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "iw", id: Dch::IW, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "iyyy", id: Dch::IYYY, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "iyy", id: Dch::IYY, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "iy", id: Dch::IY, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "i", id: Dch::I, is_digit: true, date_mode: DateMode::IsoWeek },
    KeyWord { name: "j", id: Dch::J, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "mi", id: Dch::MI, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "mm", id: Dch::MM, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "month", id: Dch::month, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "mon", id: Dch::mon, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "ms", id: Dch::MS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "of", id: Dch::OF, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "p.m.", id: Dch::p_m, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "pm", id: Dch::pm, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "q", id: Dch::Q, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "rm", id: Dch::rm, is_digit: false, date_mode: DateMode::Gregorian },
    KeyWord { name: "sssss", id: Dch::SSSS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ssss", id: Dch::SSSS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ss", id: Dch::SS, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "tzh", id: Dch::TZH, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "tzm", id: Dch::TZM, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "tz", id: Dch::tz, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "us", id: Dch::US, is_digit: true, date_mode: DateMode::None },
    KeyWord { name: "ww", id: Dch::WW, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "w", id: Dch::W, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "y,yyy", id: Dch::Y_YYY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "yyyy", id: Dch::YYYY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "yyy", id: Dch::YYY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "yy", id: Dch::YY, is_digit: true, date_mode: DateMode::Gregorian },
    KeyWord { name: "y", id: Dch::Y, is_digit: true, date_mode: DateMode::Gregorian },
];

/// `NUM_keywords`.
#[rustfmt::skip]
const NUM_KEYWORDS: [KeyWord<Num>; 36] = [
    KeyWord { name: ",", id: Num::COMMA, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: ".", id: Num::DEC, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "0", id: Num::ZERO, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "9", id: Num::NINE, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "B", id: Num::B, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "C", id: Num::C, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "D", id: Num::D, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "EEEE", id: Num::E, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "FM", id: Num::FM, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "G", id: Num::G, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "L", id: Num::L, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "MI", id: Num::MI, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "PL", id: Num::PL, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "PR", id: Num::PR, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "RN", id: Num::RN, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "SG", id: Num::SG, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "SP", id: Num::SP, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "S", id: Num::S, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "TH", id: Num::TH, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "V", id: Num::V, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "b", id: Num::B, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "c", id: Num::C, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "d", id: Num::D, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "eeee", id: Num::E, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "fm", id: Num::FM, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "g", id: Num::G, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "l", id: Num::L, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "mi", id: Num::MI, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "pl", id: Num::PL, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "pr", id: Num::PR, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "rn", id: Num::rn, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "sg", id: Num::SG, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "sp", id: Num::SP, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "s", id: Num::S, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "th", id: Num::th, is_digit: false, date_mode: DateMode::None },
    KeyWord { name: "v", id: Num::V, is_digit: false, date_mode: DateMode::None },
];

/// `KeyWord_INDEX_SIZE`: the printable ASCII characters that can start a
/// keyword, from the one after the space to `}`.
const KEYWORD_INDEX_SIZE: usize = (b'~' - b' ') as usize;

/// The value of an index for a character that starts no keyword.
const NO_KEYWORD: u8 = u8::MAX;

/// `DCH_index`.
const DCH_INDEX: [u8; KEYWORD_INDEX_SIZE] = keyword_index(&DCH_KEYWORDS);

/// `NUM_index`.
const NUM_INDEX: [u8; KEYWORD_INDEX_SIZE] = keyword_index(&NUM_KEYWORDS);

// The flags of a number format: `NUMDesc.flag`.
const NUM_F_DECIMAL: i32 = 1 << 1;
const NUM_F_LDECIMAL: i32 = 1 << 2;
const NUM_F_ZERO: i32 = 1 << 3;
const NUM_F_BLANK: i32 = 1 << 4;
const NUM_F_FILLMODE: i32 = 1 << 5;
const NUM_F_LSIGN: i32 = 1 << 6;
pub(super) const NUM_F_BRACKET: i32 = 1 << 7;
const NUM_F_MINUS: i32 = 1 << 8;
const NUM_F_PLUS: i32 = 1 << 9;
const NUM_F_ROMAN: i32 = 1 << 10;
const NUM_F_MULTI: i32 = 1 << 11;
const NUM_F_PLUS_POST: i32 = 1 << 12;
const NUM_F_MINUS_POST: i32 = 1 << 13;
const NUM_F_EEEE: i32 = 1 << 14;

pub(super) const NUM_LSIGN_PRE: i32 = -1;
pub(super) const NUM_LSIGN_POST: i32 = 1;
const NUM_LSIGN_NONE: i32 = 0;

/// `NUMDesc`: what a number format says as a whole.
#[derive(Debug, Clone, Default)]
pub(super) struct NumDesc {
    /// The count of digit positions before the decimal point.
    pub(super) pre: i32,
    /// The count of digit positions after the decimal point.
    pub(super) post: i32,
    /// Where the sign of the locale (`S`) is: a `NUM_LSIGN_` value.
    pub(super) lsign: i32,
    /// The `NUM_F_` bits.
    pub(super) flag: i32,
    /// The value of `pre` at the `S` that is before the decimal point.
    pub(super) pre_lsign_num: i32,
    /// The count of digit positions after `V`.
    pub(super) multi: i32,
    /// The position of the first `0`, counted from 1.
    pub(super) zero_start: i32,
    /// The position of the last `0`.
    pub(super) zero_end: i32,
    /// Whether the format has a keyword that the locale decides.
    pub(super) need_locale: bool,
}

impl NumDesc {
    pub(super) fn is_decimal(&self) -> bool {
        self.flag & NUM_F_DECIMAL != 0
    }
    pub(super) fn is_zero(&self) -> bool {
        self.flag & NUM_F_ZERO != 0
    }
    fn is_blank(&self) -> bool {
        self.flag & NUM_F_BLANK != 0
    }
    pub(super) fn is_fillmode(&self) -> bool {
        self.flag & NUM_F_FILLMODE != 0
    }
    pub(super) fn is_bracket(&self) -> bool {
        self.flag & NUM_F_BRACKET != 0
    }
    pub(super) fn is_minus(&self) -> bool {
        self.flag & NUM_F_MINUS != 0
    }
    pub(super) fn is_lsign(&self) -> bool {
        self.flag & NUM_F_LSIGN != 0
    }
    pub(super) fn is_plus(&self) -> bool {
        self.flag & NUM_F_PLUS != 0
    }
    pub(super) fn is_roman(&self) -> bool {
        self.flag & NUM_F_ROMAN != 0
    }
    pub(super) fn is_multi(&self) -> bool {
        self.flag & NUM_F_MULTI != 0
    }
    pub(super) fn is_eeee(&self) -> bool {
        self.flag & NUM_F_EEEE != 0
    }
}

/// The nodes of the date and time format `str`: `parse_format` with
/// `DCH_FLAG`, and with `STD_FLAG` when `std` is true. The standard mode
/// allows only the separators of the SQL standard outside a keyword.
pub(super) fn parse_dch_format(str: &str, std: bool) -> Result<Vec<FormatNode<Dch>>> {
    let flags = if std { DCH_FLAG | STD_FLAG } else { DCH_FLAG };
    parse_format(str, &DCH_KEYWORDS, &DCH_INDEX, flags, |_| Ok(()))
}

/// The nodes of the number format `str` and its description:
/// `parse_format` with `NUM_FLAG`.
pub(super) fn parse_num_format(str: &str) -> Result<(Vec<FormatNode<Num>>, NumDesc)> {
    let mut num = NumDesc::default();
    let format = parse_format(str, &NUM_KEYWORDS, &NUM_INDEX, NUM_FLAG, |key| {
        numdesc_prepare(&mut num, key)
    })?;
    Ok((format, num))
}

// The flags of `parse_format`.
const DCH_FLAG: u32 = 0x1;
const NUM_FLAG: u32 = 0x2;
const STD_FLAG: u32 = 0x4;

/// `parse_format`: the nodes of the format `str`. `action` sees each
/// keyword of a number format when the parser finds it.
///
/// PostgreSQL keeps the nodes of the last formats in a cache (`DCHCache`,
/// `NUMCache`). There is no cache here. The parser reads each character of
/// the format once, and the nodes are one allocation, so the search of a
/// cache that some lock or some thread owns costs about what it saves. The
/// cache does not change a result.
fn parse_format<I>(
    str: &str,
    kw: &'static [KeyWord<I>],
    index: &[u8; KEYWORD_INDEX_SIZE],
    flags: u32,
    mut action: impl FnMut(&'static KeyWord<I>) -> Result<()>,
) -> Result<Vec<FormatNode<I>>> {
    let bytes = str.as_bytes();
    // The character at a position, which is always the start of one.
    let char_at = |at: usize| str[at..].chars().next().expect("a character");
    let mut node = Vec::with_capacity(bytes.len());
    let mut at = 0;

    while at < bytes.len() {
        let mut suffix = 0;

        // The prefix.
        if flags & DCH_FLAG != 0 {
            if let Some(s) = suff_search(&bytes[at..], true) {
                suffix |= s.id;
                at += s.name.len();
            }
        }

        if at >= bytes.len() {
            break;
        }
        if let Some(key) = index_seq_search(&bytes[at..], kw, index) {
            at += key.name.len();

            if flags & NUM_FLAG != 0 {
                action(key)?;
            }

            // The postfix.
            if flags & DCH_FLAG != 0 {
                if let Some(s) = suff_search(&bytes[at..], false) {
                    suffix |= s.id;
                    at += s.name.len();
                }
            }
            node.push(FormatNode::Action { key, suffix });
        } else if flags & STD_FLAG != 0 && bytes[at] != b'"' {
            // The standard mode allows only these separators. A text in
            // double quotes is PostgreSQL's addition to the standard mode.
            if !b"-./,':; ".contains(&bytes[at]) {
                return Err(ereport(
                    ERRCODE_INVALID_DATETIME_FORMAT,
                    format!("invalid datetime format separator: \"{}\"", char_at(at)),
                ));
            }
            node.push(if bytes[at] == b' ' {
                FormatNode::Space(' ')
            } else {
                FormatNode::Separator(char::from(bytes[at]))
            });
            at += 1;
        } else if bytes[at] == b'"' {
            // A text in double quotes.
            at += 1;
            while at < bytes.len() {
                if bytes[at] == b'"' {
                    at += 1;
                    break;
                }
                // A backslash quotes the next character, if there is one.
                if bytes[at] == b'\\' && at + 1 < bytes.len() {
                    at += 1;
                }
                let ch = char_at(at);
                node.push(FormatNode::Char(ch));
                at += ch.len_utf8();
            }
        } else {
            // Outside double quotes, a backslash is special only before a
            // double quote.
            if bytes[at] == b'\\' && bytes.get(at + 1) == Some(&b'"') {
                at += 1;
            }
            let ch = char_at(at);
            node.push(if flags & DCH_FLAG != 0 && is_separator_char(bytes[at]) {
                FormatNode::Separator(ch)
            } else if isspace(bytes[at]) {
                FormatNode::Space(ch)
            } else {
                FormatNode::Char(ch)
            });
            at += ch.len_utf8();
        }
    }
    Ok(node)
}

/// `NUMDesc_prepare`: adds what the keyword `key` says to the description
/// of the number format, and refuses a keyword that the keywords before it
/// do not allow.
fn numdesc_prepare(num: &mut NumDesc, key: &'static KeyWord<Num>) -> Result<()> {
    let syntax_error = |message: &str| ereport(ERRCODE_SYNTAX_ERROR, message);

    if num.is_eeee() && key.id != Num::E {
        return Err(syntax_error("\"EEEE\" must be the last pattern used"));
    }

    match key.id {
        Num::NINE => {
            if num.is_bracket() {
                return Err(syntax_error("\"9\" must be ahead of \"PR\""));
            }
            if num.is_multi() {
                num.multi += 1;
            } else if num.is_decimal() {
                num.post += 1;
            } else {
                num.pre += 1;
            }
        }

        Num::ZERO => {
            if num.is_bracket() {
                return Err(syntax_error("\"0\" must be ahead of \"PR\""));
            }
            if !num.is_zero() && !num.is_decimal() {
                num.flag |= NUM_F_ZERO;
                num.zero_start = num.pre + 1;
            }
            if !num.is_decimal() {
                num.pre += 1;
            } else {
                num.post += 1;
            }
            num.zero_end = num.pre + num.post;
        }

        Num::B => {
            if num.pre == 0 && num.post == 0 && !num.is_zero() {
                num.flag |= NUM_F_BLANK;
            }
        }

        Num::D | Num::DEC => {
            if key.id == Num::D {
                num.flag |= NUM_F_LDECIMAL;
                num.need_locale = true;
            }
            if num.is_decimal() {
                return Err(syntax_error("multiple decimal points"));
            }
            if num.is_multi() {
                return Err(syntax_error("cannot use \"V\" and decimal point together"));
            }
            num.flag |= NUM_F_DECIMAL;
        }

        Num::FM => num.flag |= NUM_F_FILLMODE,

        Num::S => {
            if num.is_lsign() {
                return Err(syntax_error("cannot use \"S\" twice"));
            }
            if num.is_plus() || num.is_minus() || num.is_bracket() {
                return Err(syntax_error(
                    "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together",
                ));
            }
            if !num.is_decimal() {
                num.lsign = NUM_LSIGN_PRE;
                num.pre_lsign_num = num.pre;
                num.need_locale = true;
                num.flag |= NUM_F_LSIGN;
            } else if num.lsign == NUM_LSIGN_NONE {
                num.lsign = NUM_LSIGN_POST;
                num.need_locale = true;
                num.flag |= NUM_F_LSIGN;
            }
        }

        Num::MI => {
            if num.is_lsign() {
                return Err(syntax_error("cannot use \"S\" and \"MI\" together"));
            }
            num.flag |= NUM_F_MINUS;
            if num.is_decimal() {
                num.flag |= NUM_F_MINUS_POST;
            }
        }

        Num::PL => {
            if num.is_lsign() {
                return Err(syntax_error("cannot use \"S\" and \"PL\" together"));
            }
            num.flag |= NUM_F_PLUS;
            if num.is_decimal() {
                num.flag |= NUM_F_PLUS_POST;
            }
        }

        Num::SG => {
            if num.is_lsign() {
                return Err(syntax_error("cannot use \"S\" and \"SG\" together"));
            }
            num.flag |= NUM_F_MINUS;
            num.flag |= NUM_F_PLUS;
        }

        Num::PR => {
            if num.is_lsign() || num.is_plus() || num.is_minus() {
                return Err(syntax_error(
                    "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together",
                ));
            }
            num.flag |= NUM_F_BRACKET;
        }

        Num::rn | Num::RN => {
            if num.is_roman() {
                return Err(syntax_error("cannot use \"RN\" twice"));
            }
            num.flag |= NUM_F_ROMAN;
        }

        Num::L | Num::G => num.need_locale = true,

        Num::V => {
            if num.is_decimal() {
                return Err(syntax_error("cannot use \"V\" and decimal point together"));
            }
            num.flag |= NUM_F_MULTI;
        }

        Num::E => {
            if num.is_eeee() {
                return Err(syntax_error("cannot use \"EEEE\" twice"));
            }
            if num.is_blank()
                || num.is_fillmode()
                || num.is_lsign()
                || num.is_bracket()
                || num.is_minus()
                || num.is_plus()
                || num.is_roman()
                || num.is_multi()
            {
                return Err(Report::new(
                    ERRCODE_SYNTAX_ERROR,
                    "\"EEEE\" is incompatible with other formats",
                )
                .detail("\"EEEE\" may only be used together with digit and decimal point patterns.")
                .into());
            }
            num.flag |= NUM_F_EEEE;
        }

        Num::COMMA | Num::C | Num::SP | Num::TH | Num::th => {}
    }

    if num.is_roman() && (num.flag & !(NUM_F_ROMAN | NUM_F_FILLMODE)) != 0 {
        return Err(Report::new(
            ERRCODE_SYNTAX_ERROR,
            "\"RN\" is incompatible with other formats",
        )
        .detail("\"RN\" may only be used together with \"FM\".")
        .into());
    }
    Ok(())
}

/// `index_seq_search`: the keyword that `str` starts with. The index gives
/// the first keyword that starts with the first character of `str`, and
/// the search reads the table from there.
fn index_seq_search<I>(
    str: &[u8],
    kw: &'static [KeyWord<I>],
    index: &[u8; KEYWORD_INDEX_SIZE],
) -> Option<&'static KeyWord<I>> {
    let first = *str.first()?;
    // `KeyWord_INDEX_FILTER`.
    if first <= b' ' || first >= b'~' {
        return None;
    }
    let poz = index[usize::from(first - b' ')];
    if poz == NO_KEYWORD {
        return None;
    }
    kw[usize::from(poz)..]
        .iter()
        .take_while(|k| k.name.as_bytes()[0] == first)
        .find(|k| str.starts_with(k.name.as_bytes()))
}

/// `suff_search`: the suffix of `DCH_suff` that `str` starts with, of the
/// prefixes or of the postfixes.
fn suff_search(str: &[u8], prefix: bool) -> Option<&'static KeySuffix> {
    DCH_SUFF
        .iter()
        .find(|s| s.prefix == prefix && str.starts_with(s.name.as_bytes()))
}

/// `is_separator_char`: a printable ASCII character that is not a letter
/// and not a digit.
pub(super) fn is_separator_char(byte: u8) -> bool {
    byte > 0x20 && byte < 0x7F && !byte.is_ascii_alphanumeric()
}

/// The index of a table of keywords: for each character from the one after
/// the space, the position of the first keyword that starts with it. The
/// keywords with one first character are together in a table.
const fn keyword_index<I, const N: usize>(keywords: &[KeyWord<I>; N]) -> [u8; KEYWORD_INDEX_SIZE] {
    assert!(N < NO_KEYWORD as usize);
    let mut index = [NO_KEYWORD; KEYWORD_INDEX_SIZE];
    let mut position = N;
    while position > 0 {
        position -= 1;
        let first = keywords[position].name.as_bytes()[0];
        index[(first - b' ') as usize] = position as u8;
    }
    index
}
