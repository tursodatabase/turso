//! Port of the parts of `src/common/wchar.c` that find the length of a
//! character and that verify a text, for each encoding.
//!
//! A text here is a slice of bytes. The C functions take a pointer and a
//! length, or a pointer to a text that a zero byte ends.
//!
//! Not here: the conversions to and from `pg_wchar`, the display widths
//! (`*_dsplen`), and the functions of UTF8 that other files of this module
//! have. No port calls them through this table.

use super::encnames::*;

/// One row of `pg_wchar_table`: the functions of one encoding.
pub(super) struct PgWcharTbl {
    /// The number of bytes of the character that starts the text, from its
    /// first byte. The text has one byte or more. The character can have
    /// more bytes than the text.
    pub(super) mblen: fn(&[u8]) -> usize,
    /// The number of bytes of the character that starts the text, or None
    /// when the bytes are not a character of the encoding. The text has one
    /// byte or more. The C functions return -1 for None.
    pub(super) mbverifychar: fn(&[u8]) -> Option<usize>,
    /// The number of bytes at the start of the text that are valid
    /// characters. A zero byte is not valid.
    pub(super) mbverifystr: fn(&[u8]) -> usize,
    /// The most bytes of one character.
    pub(super) maxmblen: i32,
}

/// `pg_wchar_table[encoding]`.
pub(super) fn pg_wchar_table(encoding: i32) -> &'static PgWcharTbl {
    match encoding {
        PG_SQL_ASCII => &ASCII,
        PG_EUC_JP | PG_EUC_JIS_2004 => &EUC_JP,
        PG_EUC_CN => &EUC_CN,
        PG_EUC_KR => &EUC_KR,
        PG_EUC_TW => &EUC_TW,
        PG_UTF8 => &UTF8,
        PG_MULE_INTERNAL => &MULE_INTERNAL,
        PG_LATIN1..=PG_KOI8U => &LATIN1,
        PG_SJIS | PG_SHIFT_JIS_2004 => &SJIS,
        PG_BIG5 => &BIG5,
        PG_GBK => &GBK,
        PG_UHC => &UHC,
        PG_GB18030 => &GB18030,
        PG_JOHAB => &JOHAB,
        _ => panic!("{encoding} is not an encoding"),
    }
}

const ASCII: PgWcharTbl = PgWcharTbl {
    mblen: pg_ascii_mblen,
    mbverifychar: pg_ascii_verifychar,
    mbverifystr: pg_ascii_verifystr,
    maxmblen: 1,
};

const EUC_JP: PgWcharTbl = PgWcharTbl {
    mblen: pg_euc_mblen,
    mbverifychar: pg_eucjp_verifychar,
    mbverifystr: pg_eucjp_verifystr,
    maxmblen: 3,
};

const EUC_CN: PgWcharTbl = PgWcharTbl {
    mblen: pg_euccn_mblen,
    mbverifychar: pg_euckr_verifychar,
    mbverifystr: pg_euckr_verifystr,
    maxmblen: 3,
};

const EUC_KR: PgWcharTbl = PgWcharTbl {
    mblen: pg_euc_mblen,
    mbverifychar: pg_euckr_verifychar,
    mbverifystr: pg_euckr_verifystr,
    maxmblen: 3,
};

const EUC_TW: PgWcharTbl = PgWcharTbl {
    mblen: pg_euctw_mblen,
    mbverifychar: pg_euctw_verifychar,
    mbverifystr: pg_euctw_verifystr,
    maxmblen: 4,
};

const UTF8: PgWcharTbl = PgWcharTbl {
    mblen: pg_utf_mblen,
    mbverifychar: pg_utf8_verifychar,
    mbverifystr: pg_utf8_verifystr,
    maxmblen: 4,
};

const MULE_INTERNAL: PgWcharTbl = PgWcharTbl {
    mblen: pg_mule_mblen,
    mbverifychar: pg_mule_verifychar,
    mbverifystr: pg_mule_verifystr,
    maxmblen: 4,
};

const LATIN1: PgWcharTbl = PgWcharTbl {
    mblen: pg_ascii_mblen,
    mbverifychar: pg_ascii_verifychar,
    mbverifystr: pg_ascii_verifystr,
    maxmblen: 1,
};

const SJIS: PgWcharTbl = PgWcharTbl {
    mblen: pg_sjis_mblen,
    mbverifychar: pg_sjis_verifychar,
    mbverifystr: pg_sjis_verifystr,
    maxmblen: 2,
};

const BIG5: PgWcharTbl = PgWcharTbl {
    mblen: pg_big5_mblen,
    mbverifychar: pg_big5_verifychar,
    mbverifystr: pg_big5_verifystr,
    maxmblen: 2,
};

// `pg_gbk_mblen`, `pg_uhc_mblen` and their verifiers are copies of those of
// Big5 in the C file.
const GBK: PgWcharTbl = BIG5;
const UHC: PgWcharTbl = BIG5;

const GB18030: PgWcharTbl = PgWcharTbl {
    mblen: pg_gb18030_mblen,
    mbverifychar: pg_gb18030_verifychar,
    mbverifystr: pg_gb18030_verifystr,
    maxmblen: 4,
};

const JOHAB: PgWcharTbl = PgWcharTbl {
    mblen: pg_euc_mblen,
    mbverifychar: pg_johab_verifychar,
    mbverifystr: pg_johab_verifystr,
    maxmblen: 3,
};

/// Single shift 2 and single shift 3 of the EUC encodings.
const SS2: u8 = 0x8e;
const SS3: u8 = 0x8f;

/// The two bytes that no encoding but UTF8 has as a character. PostgreSQL
/// puts them where a conversion must give an invalid result.
const NONUTF8_INVALID_BYTE0: u8 = 0x8d;
const NONUTF8_INVALID_BYTE1: u8 = b' ';

/// `IS_HIGHBIT_SET`.
fn is_highbit_set(byte: u8) -> bool {
    byte & 0x80 != 0
}

/// `IS_EUC_RANGE_VALID`.
fn is_euc_range_valid(byte: u8) -> bool {
    (0xa1..=0xfe).contains(&byte)
}

/// `pg_ascii_mblen` and `pg_latin1_mblen`.
fn pg_ascii_mblen(_s: &[u8]) -> usize {
    1
}

/// `pg_euc_mblen`: also `pg_eucjp_mblen`, `pg_euckr_mblen` and
/// `pg_johab_mblen`.
fn pg_euc_mblen(s: &[u8]) -> usize {
    if s[0] == SS2 {
        2
    } else if s[0] == SS3 {
        3
    } else if is_highbit_set(s[0]) {
        2
    } else {
        1
    }
}

fn pg_euccn_mblen(s: &[u8]) -> usize {
    if s[0] == SS2 || s[0] == SS3 {
        3
    } else if is_highbit_set(s[0]) {
        2
    } else {
        1
    }
}

fn pg_euctw_mblen(s: &[u8]) -> usize {
    if s[0] == SS2 {
        4
    } else if s[0] == SS3 {
        3
    } else if is_highbit_set(s[0]) {
        2
    } else {
        1
    }
}

/// The length that the first byte of a UTF8 character gives. A byte that
/// starts no character, or a character of more than four bytes, gives 1.
fn pg_utf_mblen(s: &[u8]) -> usize {
    if s[0] & 0x80 == 0 {
        1
    } else if s[0] & 0xe0 == 0xc0 {
        2
    } else if s[0] & 0xf0 == 0xe0 {
        3
    } else if s[0] & 0xf8 == 0xf0 {
        4
    } else {
        1
    }
}

fn pg_mule_mblen(s: &[u8]) -> usize {
    match s[0] {
        // IS_LC1
        0x81..=0x8d => 2,
        // IS_LCPRV1
        0x9a | 0x9b => 3,
        // IS_LC2
        0x90..=0x99 => 3,
        // IS_LCPRV2
        0x9c | 0x9d => 4,
        // The C code assumes ASCII.
        _ => 1,
    }
}

fn pg_sjis_mblen(s: &[u8]) -> usize {
    if (0xa1..=0xdf).contains(&s[0]) {
        // A kana of one byte.
        1
    } else if is_highbit_set(s[0]) {
        2
    } else {
        1
    }
}

/// `pg_big5_mblen`, `pg_gbk_mblen` and `pg_uhc_mblen`.
fn pg_big5_mblen(s: &[u8]) -> usize {
    if is_highbit_set(s[0]) {
        2
    } else {
        1
    }
}

/// This is the only length function that reads the second byte. With no
/// second byte, the C function reads the zero byte that ends the text.
fn pg_gb18030_mblen(s: &[u8]) -> usize {
    if !is_highbit_set(s[0]) {
        1
    } else if s.get(1).is_some_and(|byte| (0x30..=0x39).contains(byte)) {
        4
    } else {
        2
    }
}

/// `pg_ascii_verifychar` and `pg_latin1_verifychar`.
fn pg_ascii_verifychar(_s: &[u8]) -> Option<usize> {
    Some(1)
}

/// `pg_ascii_verifystr` and `pg_latin1_verifystr`: all bytes before the
/// first zero byte.
fn pg_ascii_verifystr(s: &[u8]) -> usize {
    s.iter().position(|&byte| byte == 0).unwrap_or(s.len())
}

fn pg_eucjp_verifychar(s: &[u8]) -> Option<usize> {
    let len = s.len();
    let c1 = s[0];
    let l;
    match c1 {
        // JIS X 0201
        SS2 => {
            l = 2;
            if l > len {
                return None;
            }
            if !(0xa1..=0xdf).contains(&s[1]) {
                return None;
            }
        }
        // JIS X 0212
        SS3 => {
            l = 3;
            if l > len {
                return None;
            }
            if !is_euc_range_valid(s[1]) || !is_euc_range_valid(s[2]) {
                return None;
            }
        }
        _ => {
            if is_highbit_set(c1) {
                // JIS X 0208?
                l = 2;
                if l > len {
                    return None;
                }
                if !is_euc_range_valid(c1) || !is_euc_range_valid(s[1]) {
                    return None;
                }
            } else {
                l = 1;
            }
        }
    }
    Some(l)
}

fn pg_eucjp_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_eucjp_verifychar)
}

/// `pg_euckr_verifychar` and `pg_euccn_verifychar`.
fn pg_euckr_verifychar(s: &[u8]) -> Option<usize> {
    let c1 = s[0];
    if is_highbit_set(c1) {
        if 2 > s.len() {
            return None;
        }
        if !is_euc_range_valid(c1) || !is_euc_range_valid(s[1]) {
            return None;
        }
        Some(2)
    } else {
        Some(1)
    }
}

fn pg_euckr_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_euckr_verifychar)
}

fn pg_euctw_verifychar(s: &[u8]) -> Option<usize> {
    let len = s.len();
    let c1 = s[0];
    let l;
    match c1 {
        // CNS 11643 Plane 1-7
        SS2 => {
            l = 4;
            if l > len {
                return None;
            }
            if !(0xa1..=0xa7).contains(&s[1]) {
                return None;
            }
            if !is_euc_range_valid(s[2]) || !is_euc_range_valid(s[3]) {
                return None;
            }
        }
        // Not used.
        SS3 => return None,
        _ => {
            if is_highbit_set(c1) {
                // CNS 11643 Plane 1. The C code does not test the first
                // byte.
                l = 2;
                if l > len {
                    return None;
                }
                if !is_euc_range_valid(s[1]) {
                    return None;
                }
            } else {
                l = 1;
            }
        }
    }
    Some(l)
}

fn pg_euctw_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_euctw_verifychar)
}

fn pg_johab_verifychar(s: &[u8]) -> Option<usize> {
    let mbl = pg_euc_mblen(s);
    if s.len() < mbl {
        return None;
    }
    if !is_highbit_set(s[0]) {
        return Some(mbl);
    }
    if !s[1..mbl].iter().all(|&c| is_euc_range_valid(c)) {
        return None;
    }
    Some(mbl)
}

fn pg_johab_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_johab_verifychar)
}

fn pg_mule_verifychar(s: &[u8]) -> Option<usize> {
    let mbl = pg_mule_mblen(s);
    if s.len() < mbl {
        return None;
    }
    if !s[1..mbl].iter().all(|&c| is_highbit_set(c)) {
        return None;
    }
    Some(mbl)
}

fn pg_mule_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_mule_verifychar)
}

fn pg_sjis_verifychar(s: &[u8]) -> Option<usize> {
    let mbl = pg_sjis_mblen(s);
    if s.len() < mbl {
        return None;
    }
    // `pg_sjis_mblen` already verified a character of one byte.
    if mbl == 1 {
        return Some(mbl);
    }
    let (c1, c2) = (s[0], s[1]);
    // ISSJISHEAD and ISSJISTAIL
    let head = matches!(c1, 0x81..=0x9f | 0xe0..=0xfc);
    let tail = matches!(c2, 0x40..=0x7e | 0x80..=0xfc);
    if !head || !tail {
        return None;
    }
    Some(mbl)
}

fn pg_sjis_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_sjis_verifychar)
}

/// `pg_big5_verifychar`, `pg_gbk_verifychar` and `pg_uhc_verifychar`.
fn pg_big5_verifychar(s: &[u8]) -> Option<usize> {
    let mbl = pg_big5_mblen(s);
    if s.len() < mbl {
        return None;
    }
    if mbl == 2 && s[0] == NONUTF8_INVALID_BYTE0 && s[1] == NONUTF8_INVALID_BYTE1 {
        return None;
    }
    if s[1..mbl].contains(&0) {
        return None;
    }
    Some(mbl)
}

fn pg_big5_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_big5_verifychar)
}

fn pg_gb18030_verifychar(s: &[u8]) -> Option<usize> {
    let len = s.len();
    if !is_highbit_set(s[0]) {
        // ASCII
        Some(1)
    } else if len >= 4 && (0x30..=0x39).contains(&s[1]) {
        // This must be a character of four bytes.
        let valid = (0x81..=0xfe).contains(&s[0])
            && (0x81..=0xfe).contains(&s[2])
            && (0x30..=0x39).contains(&s[3]);
        valid.then_some(4)
    } else if len >= 2 && (0x81..=0xfe).contains(&s[0]) {
        // This must be a character of two bytes.
        let valid = (0x40..=0x7e).contains(&s[1]) || (0x80..=0xfe).contains(&s[1]);
        valid.then_some(2)
    } else {
        None
    }
}

fn pg_gb18030_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_gb18030_verifychar)
}

fn pg_utf8_verifychar(s: &[u8]) -> Option<usize> {
    let l = if s[0] & 0x80 == 0 {
        if s[0] == 0 {
            return None;
        }
        return Some(1);
    } else {
        pg_utf_mblen(s)
    };
    if l > s.len() {
        return None;
    }
    if !pg_utf8_islegal(&s[..l]) {
        return None;
    }
    Some(l)
}

/// The C function reads 16 bytes at a time through a state machine, and
/// reads the rest, and the bytes around an error, one character at a time.
/// The result is that of the loop over the characters, which this is.
fn pg_utf8_verifystr(s: &[u8]) -> usize {
    mb_verifystr(s, pg_utf8_verifychar)
}

/// Whether `source`, with the length that its first byte gives, is one
/// character of UTF8. This follows the Unicode standard: no overlong form,
/// no surrogate, nothing above U+10FFFF.
fn pg_utf8_islegal(source: &[u8]) -> bool {
    let length = source.len();
    let continuation = |a: u8| (0x80..=0xbf).contains(&a);
    if !(1..=4).contains(&length) {
        return false;
    }
    if length >= 4 && !continuation(source[3]) {
        return false;
    }
    if length >= 3 && !continuation(source[2]) {
        return false;
    }
    if length >= 2 {
        let a = source[1];
        let valid = match source[0] {
            0xe0 => (0xa0..=0xbf).contains(&a),
            0xed => (0x80..=0x9f).contains(&a),
            0xf0 => (0x90..=0xbf).contains(&a),
            0xf4 => (0x80..=0x8f).contains(&a),
            _ => continuation(a),
        };
        if !valid {
            return false;
        }
    }
    let a = source[0];
    if (0x80..0xc2).contains(&a) {
        return false;
    }
    a <= 0xf4
}

/// The loop that each `*_verifystr` function of a multibyte encoding has
/// in the C file: the number of bytes at the start of `s` that are valid
/// characters by `verifychar`.
fn mb_verifystr(s: &[u8], verifychar: fn(&[u8]) -> Option<usize>) -> usize {
    let mut at = 0;
    while at < s.len() {
        let l = if !is_highbit_set(s[at]) {
            if s[at] == 0 {
                break;
            }
            1
        } else {
            match verifychar(&s[at..]) {
                Some(l) => l,
                None => break,
            }
        };
        at += l;
    }
    at
}
