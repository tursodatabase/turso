//! Port of `src/common/encnames.c` and of the list of encodings of
//! `src/include/mb/pg_wchar.h`: the numbers and the names of the character
//! set encodings.
//!
//! The number of an encoding is a value of the C enum `pg_enc`. The server
//! can store text in the encodings up to `PG_KOI8U`
//! (`PG_ENCODING_BE_LAST`). The others are encodings of a client only.
//!
//! Not here: `pg_enc2gettext_tbl`, `pg_enc2icu_tbl` and their functions,
//! and `PG_VALID_BE_ENCODING`, `pg_valid_client_encoding`,
//! `pg_valid_server_encoding` and `pg_valid_server_encoding_id`. No port
//! calls them.

use crate::functions::varlena::NAMEDATALEN;

pub(super) const PG_SQL_ASCII: i32 = 0;
pub(super) const PG_EUC_JP: i32 = 1;
pub(super) const PG_EUC_CN: i32 = 2;
pub(super) const PG_EUC_KR: i32 = 3;
pub(super) const PG_EUC_TW: i32 = 4;
pub(super) const PG_EUC_JIS_2004: i32 = 5;
pub(super) const PG_UTF8: i32 = 6;
pub(super) const PG_MULE_INTERNAL: i32 = 7;
pub(in crate::functions) const PG_LATIN1: i32 = 8;
pub(in crate::functions) const PG_LATIN2: i32 = 9;
const PG_LATIN3: i32 = 10;
const PG_LATIN4: i32 = 11;
const PG_LATIN5: i32 = 12;
const PG_LATIN6: i32 = 13;
const PG_LATIN7: i32 = 14;
const PG_LATIN8: i32 = 15;
pub(in crate::functions) const PG_LATIN9: i32 = 16;
const PG_LATIN10: i32 = 17;
const PG_WIN1256: i32 = 18;
const PG_WIN1258: i32 = 19;
const PG_WIN866: i32 = 20;
const PG_WIN874: i32 = 21;
const PG_KOI8R: i32 = 22;
const PG_WIN1251: i32 = 23;
const PG_WIN1252: i32 = 24;
const PG_ISO_8859_5: i32 = 25;
const PG_ISO_8859_6: i32 = 26;
const PG_ISO_8859_7: i32 = 27;
const PG_ISO_8859_8: i32 = 28;
pub(in crate::functions) const PG_WIN1250: i32 = 29;
const PG_WIN1253: i32 = 30;
const PG_WIN1254: i32 = 31;
const PG_WIN1255: i32 = 32;
const PG_WIN1257: i32 = 33;
pub(super) const PG_KOI8U: i32 = 34;
pub(super) const PG_SJIS: i32 = 35;
pub(super) const PG_BIG5: i32 = 36;
pub(super) const PG_GBK: i32 = 37;
pub(super) const PG_UHC: i32 = 38;
pub(super) const PG_GB18030: i32 = 39;
pub(super) const PG_JOHAB: i32 = 40;
pub(super) const PG_SHIFT_JIS_2004: i32 = 41;

/// `_PG_LAST_ENCODING_`: the count of encodings.
const PG_LAST_ENCODING: i32 = 42;

/// `PG_VALID_ENCODING`.
pub(in crate::functions) fn pg_valid_encoding(enc: i32) -> bool {
    (0..PG_LAST_ENCODING).contains(&enc)
}

/// `pg_enc2name_tbl`: the official name of each encoding.
const PG_ENC2NAME_TBL: [&str; PG_LAST_ENCODING as usize] = [
    "SQL_ASCII",
    "EUC_JP",
    "EUC_CN",
    "EUC_KR",
    "EUC_TW",
    "EUC_JIS_2004",
    "UTF8",
    "MULE_INTERNAL",
    "LATIN1",
    "LATIN2",
    "LATIN3",
    "LATIN4",
    "LATIN5",
    "LATIN6",
    "LATIN7",
    "LATIN8",
    "LATIN9",
    "LATIN10",
    "WIN1256",
    "WIN1258",
    "WIN866",
    "WIN874",
    "KOI8R",
    "WIN1251",
    "WIN1252",
    "ISO_8859_5",
    "ISO_8859_6",
    "ISO_8859_7",
    "ISO_8859_8",
    "WIN1250",
    "WIN1253",
    "WIN1254",
    "WIN1255",
    "WIN1257",
    "KOI8U",
    "SJIS",
    "BIG5",
    "GBK",
    "UHC",
    "GB18030",
    "JOHAB",
    "SHIFT_JIS_2004",
];

/// `pg_encname_tbl`: each name and alias of an encoding, in the order of
/// their bytes. A name here has only digits and lowercase letters:
/// `ISO-8859-1`, `iso_8859-1` and `Iso8859_1` are all `iso88591`.
const PG_ENCNAME_TBL: [(&str, i32); 81] = [
    ("abc", PG_WIN1258),
    ("alt", PG_WIN866),
    ("big5", PG_BIG5),
    ("euccn", PG_EUC_CN),
    ("eucjis2004", PG_EUC_JIS_2004),
    ("eucjp", PG_EUC_JP),
    ("euckr", PG_EUC_KR),
    ("euctw", PG_EUC_TW),
    ("gb18030", PG_GB18030),
    ("gbk", PG_GBK),
    ("iso88591", PG_LATIN1),
    ("iso885910", PG_LATIN6),
    ("iso885913", PG_LATIN7),
    ("iso885914", PG_LATIN8),
    ("iso885915", PG_LATIN9),
    ("iso885916", PG_LATIN10),
    ("iso88592", PG_LATIN2),
    ("iso88593", PG_LATIN3),
    ("iso88594", PG_LATIN4),
    ("iso88595", PG_ISO_8859_5),
    ("iso88596", PG_ISO_8859_6),
    ("iso88597", PG_ISO_8859_7),
    ("iso88598", PG_ISO_8859_8),
    ("iso88599", PG_LATIN5),
    ("johab", PG_JOHAB),
    ("koi8", PG_KOI8R),
    ("koi8r", PG_KOI8R),
    ("koi8u", PG_KOI8U),
    ("latin1", PG_LATIN1),
    ("latin10", PG_LATIN10),
    ("latin2", PG_LATIN2),
    ("latin3", PG_LATIN3),
    ("latin4", PG_LATIN4),
    ("latin5", PG_LATIN5),
    ("latin6", PG_LATIN6),
    ("latin7", PG_LATIN7),
    ("latin8", PG_LATIN8),
    ("latin9", PG_LATIN9),
    ("mskanji", PG_SJIS),
    ("muleinternal", PG_MULE_INTERNAL),
    ("shiftjis", PG_SJIS),
    ("shiftjis2004", PG_SHIFT_JIS_2004),
    ("sjis", PG_SJIS),
    ("sqlascii", PG_SQL_ASCII),
    ("tcvn", PG_WIN1258),
    ("tcvn5712", PG_WIN1258),
    ("uhc", PG_UHC),
    ("unicode", PG_UTF8),
    ("utf8", PG_UTF8),
    ("vscii", PG_WIN1258),
    ("win", PG_WIN1251),
    ("win1250", PG_WIN1250),
    ("win1251", PG_WIN1251),
    ("win1252", PG_WIN1252),
    ("win1253", PG_WIN1253),
    ("win1254", PG_WIN1254),
    ("win1255", PG_WIN1255),
    ("win1256", PG_WIN1256),
    ("win1257", PG_WIN1257),
    ("win1258", PG_WIN1258),
    ("win866", PG_WIN866),
    ("win874", PG_WIN874),
    ("win932", PG_SJIS),
    ("win936", PG_GBK),
    ("win949", PG_UHC),
    ("win950", PG_BIG5),
    ("windows1250", PG_WIN1250),
    ("windows1251", PG_WIN1251),
    ("windows1252", PG_WIN1252),
    ("windows1253", PG_WIN1253),
    ("windows1254", PG_WIN1254),
    ("windows1255", PG_WIN1255),
    ("windows1256", PG_WIN1256),
    ("windows1257", PG_WIN1257),
    ("windows1258", PG_WIN1258),
    ("windows866", PG_WIN866),
    ("windows874", PG_WIN874),
    ("windows932", PG_SJIS),
    ("windows936", PG_GBK),
    ("windows949", PG_UHC),
    ("windows950", PG_BIG5),
];

/// The number of the encoding with the name or alias `name`, or -1 when no
/// encoding has it.
pub(in crate::functions) fn pg_char_to_encoding(name: &str) -> i32 {
    if name.is_empty() || name.len() >= NAMEDATALEN {
        return -1;
    }
    let mut buff = [0; NAMEDATALEN];
    let key = clean_encoding_name(name, &mut buff);
    match PG_ENCNAME_TBL.binary_search_by(|(name, _)| name.as_bytes().cmp(key)) {
        Ok(position) => PG_ENCNAME_TBL[position].1,
        Err(_) => -1,
    }
}

/// The bytes of `key` that are letters or digits of ASCII, with the
/// letters in lowercase. `newkey` holds them.
fn clean_encoding_name<'a>(key: &str, newkey: &'a mut [u8; NAMEDATALEN]) -> &'a [u8] {
    let mut np = 0;
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() {
            newkey[np] = byte.to_ascii_lowercase();
            np += 1;
        }
    }
    &newkey[..np]
}

/// The official name of the encoding with the number `encoding`, or an
/// empty text when no encoding has the number.
pub(in crate::functions) fn pg_encoding_to_char(encoding: i32) -> &'static str {
    if pg_valid_encoding(encoding) {
        PG_ENC2NAME_TBL[encoding as usize]
    } else {
        ""
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The search needs the order of the table.
    #[test]
    fn the_names_are_in_order() {
        assert!(PG_ENCNAME_TBL
            .windows(2)
            .all(|pair| pair[0].0.as_bytes() < pair[1].0.as_bytes()));
    }
}
