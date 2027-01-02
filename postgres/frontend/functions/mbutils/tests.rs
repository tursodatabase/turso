//! Tests of the ports of `mbutils.c`. Each expected value is the answer of
//! the reference server.

use super::*;
use crate::error::PgError;
use crate::functions::call::{oid_function_call, Site};
use crate::functions::session::FixedSession;
use crate::functions::tests::{call, i, row_of, run};

fn name(value: &str) -> Value {
    datum::text(value)
}

fn hex(digits: &str) -> Vec<u8> {
    assert!(digits.len() % 2 == 0);
    (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
        .collect()
}

/// The result of a call in the form of the tables here: `OK` and the
/// value, or the SQLSTATE and the message.
fn outcome(symbol: &str, args: &[Value], show: impl Fn(Value) -> String) -> String {
    match call(symbol, args) {
        Ok(value) => format!("OK {}", show(value)),
        Err(error) => {
            let error = PgError::expect(&error);
            format!("{} {}", error.code, error.message)
        }
    }
}

fn show_bytea(value: Value) -> String {
    let digits: String = datum::get_bytea(&value)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("\\x{digits}")
}

fn show_text(value: Value) -> String {
    datum::get_text(&value).to_string()
}

/// `select i, pg_encoding_to_char(i), pg_encoding_max_length(i)`.
const ENCODINGS: &[(i32, &str, Option<i32>)] = &[
    (-2, "", None),
    (-1, "", None),
    (0, "SQL_ASCII", Some(1)),
    (1, "EUC_JP", Some(3)),
    (2, "EUC_CN", Some(3)),
    (3, "EUC_KR", Some(3)),
    (4, "EUC_TW", Some(4)),
    (5, "EUC_JIS_2004", Some(3)),
    (6, "UTF8", Some(4)),
    (7, "MULE_INTERNAL", Some(4)),
    (8, "LATIN1", Some(1)),
    (9, "LATIN2", Some(1)),
    (10, "LATIN3", Some(1)),
    (11, "LATIN4", Some(1)),
    (12, "LATIN5", Some(1)),
    (13, "LATIN6", Some(1)),
    (14, "LATIN7", Some(1)),
    (15, "LATIN8", Some(1)),
    (16, "LATIN9", Some(1)),
    (17, "LATIN10", Some(1)),
    (18, "WIN1256", Some(1)),
    (19, "WIN1258", Some(1)),
    (20, "WIN866", Some(1)),
    (21, "WIN874", Some(1)),
    (22, "KOI8R", Some(1)),
    (23, "WIN1251", Some(1)),
    (24, "WIN1252", Some(1)),
    (25, "ISO_8859_5", Some(1)),
    (26, "ISO_8859_6", Some(1)),
    (27, "ISO_8859_7", Some(1)),
    (28, "ISO_8859_8", Some(1)),
    (29, "WIN1250", Some(1)),
    (30, "WIN1253", Some(1)),
    (31, "WIN1254", Some(1)),
    (32, "WIN1255", Some(1)),
    (33, "WIN1257", Some(1)),
    (34, "KOI8U", Some(1)),
    (35, "SJIS", Some(2)),
    (36, "BIG5", Some(2)),
    (37, "GBK", Some(2)),
    (38, "UHC", Some(2)),
    (39, "GB18030", Some(4)),
    (40, "JOHAB", Some(3)),
    (41, "SHIFT_JIS_2004", Some(2)),
    (42, "", None),
    (43, "", None),
];

#[test]
fn the_names_and_the_lengths_of_the_encodings() {
    for (encoding, encoding_name, max_length) in ENCODINGS {
        assert_eq!(
            run("PG_encoding_to_char", &[i(*encoding)]),
            name(encoding_name),
            "{encoding}"
        );
        assert_eq!(
            run("pg_encoding_max_length_sql", &[i(*encoding)]),
            max_length.map_or(Value::Null, i),
            "{encoding}"
        );
        if !encoding_name.is_empty() {
            assert_eq!(
                run("PG_char_to_encoding", &[name(encoding_name)]),
                i(*encoding),
                "{encoding_name}"
            );
        }
    }
}

/// `select pg_char_to_encoding(s)`.
const NAMES: &[(&str, i32)] = &[
    ("UTF8", 6),
    ("utf8", 6),
    ("utf-8", 6),
    ("UTF 8", 6),
    ("Unicode", 6),
    ("SQL_ASCII", 0),
    ("sql-ascii", 0),
    ("ISO-8859-1", 8),
    ("iso_8859-1", 8),
    ("Iso8859_1", 8),
    ("LATIN1", 8),
    ("latin 1", 8),
    ("l a t i n 9", 16),
    ("ISO_8859_5", 25),
    ("iso88595", 25),
    ("KOI8", 22),
    ("koi8-r", 22),
    ("KOI8U", 34),
    ("WIN", 23),
    ("win1252", 24),
    ("windows-1252", 24),
    ("Windows_950", 36),
    ("windows949", 38),
    ("windows936", 37),
    ("windows874", 21),
    ("windows866", 20),
    ("ABC", 19),
    ("alt", 20),
    ("tcvn", 19),
    ("TCVN-5712", 19),
    ("vscii", 19),
    ("mskanji", 35),
    ("Shift_JIS", 35),
    ("ShiftJIS2004", 41),
    ("SHIFT_JIS_2004", 41),
    ("sjis", 35),
    ("big5", 36),
    ("gbk", 37),
    ("gb18030", 39),
    ("uhc", 38),
    ("johab", 40),
    ("EUC_JP", 1),
    ("euc-jp", 1),
    ("EUC_JIS_2004", 5),
    ("euccn", 2),
    ("euckr", 3),
    ("euctw", 4),
    ("MULE_INTERNAL", 7),
    ("latin10", 17),
    ("latin11", -1),
    ("iso885916", 17),
    ("iso885917", -1),
    ("", -1),
    ("x", -1),
    ("utf", -1),
    ("utf88", -1),
    ("8", -1),
    ("_", -1),
    ("--", -1),
    ("ütf8", -1),
    ("UTF8!", 6),
    ("win1250", 29),
    ("win1251", 23),
    ("win1253", 30),
    ("win1254", 31),
    ("win1255", 32),
    ("win1256", 18),
    ("win1257", 33),
    ("win1258", 19),
    ("win866", 20),
    ("win874", 21),
    ("win932", 35),
    ("win936", 37),
    ("win949", 38),
    ("win950", 36),
    ("windows1250", 29),
    ("latin2", 9),
    ("latin3", 10),
    ("latin4", 11),
    ("latin5", 12),
    ("latin6", 13),
    ("latin7", 14),
    ("latin8", 15),
];

/// `select pg_char_to_encoding(s)` for each name of `pg_encname_tbl`.
const ALIASES: &[(&str, i32)] = &[
    ("abc", 19),
    ("alt", 20),
    ("big5", 36),
    ("euccn", 2),
    ("eucjis2004", 5),
    ("eucjp", 1),
    ("euckr", 3),
    ("euctw", 4),
    ("gb18030", 39),
    ("gbk", 37),
    ("iso88591", 8),
    ("iso885910", 13),
    ("iso885913", 14),
    ("iso885914", 15),
    ("iso885915", 16),
    ("iso885916", 17),
    ("iso88592", 9),
    ("iso88593", 10),
    ("iso88594", 11),
    ("iso88595", 25),
    ("iso88596", 26),
    ("iso88597", 27),
    ("iso88598", 28),
    ("iso88599", 12),
    ("johab", 40),
    ("koi8", 22),
    ("koi8r", 22),
    ("koi8u", 34),
    ("latin1", 8),
    ("latin10", 17),
    ("latin2", 9),
    ("latin3", 10),
    ("latin4", 11),
    ("latin5", 12),
    ("latin6", 13),
    ("latin7", 14),
    ("latin8", 15),
    ("latin9", 16),
    ("mskanji", 35),
    ("muleinternal", 7),
    ("shiftjis", 35),
    ("shiftjis2004", 41),
    ("sjis", 35),
    ("sqlascii", 0),
    ("tcvn", 19),
    ("tcvn5712", 19),
    ("uhc", 38),
    ("unicode", 6),
    ("utf8", 6),
    ("vscii", 19),
    ("win", 23),
    ("win1250", 29),
    ("win1251", 23),
    ("win1252", 24),
    ("win1253", 30),
    ("win1254", 31),
    ("win1255", 32),
    ("win1256", 18),
    ("win1257", 33),
    ("win1258", 19),
    ("win866", 20),
    ("win874", 21),
    ("win932", 35),
    ("win936", 37),
    ("win949", 38),
    ("win950", 36),
    ("windows1250", 29),
    ("windows1251", 23),
    ("windows1252", 24),
    ("windows1253", 30),
    ("windows1254", 31),
    ("windows1255", 32),
    ("windows1256", 18),
    ("windows1257", 33),
    ("windows1258", 19),
    ("windows866", 20),
    ("windows874", 21),
    ("windows932", 35),
    ("windows936", 37),
    ("windows949", 38),
    ("windows950", 36),
];

#[test]
fn the_encoding_of_a_name() {
    for (encoding_name, encoding) in NAMES.iter().chain(ALIASES) {
        assert_eq!(
            run("PG_char_to_encoding", &[name(encoding_name)]),
            i(*encoding),
            "{encoding_name:?}"
        );
    }
}

/// `select getdatabaseencoding(), pg_client_encoding()`, and the second
/// after `set client_encoding`.
#[test]
fn the_encodings_of_the_database_and_the_client() {
    assert_eq!(run("getdatabaseencoding", &[]), name("UTF8"));
    assert_eq!(run("pg_client_encoding", &[]), name("UTF8"));
    for (setting, encoding_name) in [
        ("UTF8", "UTF8"),
        ("latin1", "LATIN1"),
        ("iso-8859-15", "LATIN9"),
        ("SQL_ASCII", "SQL_ASCII"),
        ("sjis", "SJIS"),
    ] {
        let session = FixedSession::default().set("client_encoding", setting);
        let function = row_of("pg_client_encoding").oid;
        assert_eq!(
            oid_function_call(function, &Site::DIRECT, &session, &[]).unwrap(),
            name(encoding_name),
            "{setting}"
        );
    }
}

/// The encodings of the columns of [LENGTH]: one for each set of functions
/// of `pg_wchar_table`, and each encoding that shares a set with another
/// and is not an encoding of single bytes.
const LENGTH_ENCODINGS: [&str; 16] = [
    "SQL_ASCII",
    "EUC_JP",
    "EUC_CN",
    "EUC_KR",
    "EUC_TW",
    "EUC_JIS_2004",
    "UTF8",
    "MULE_INTERNAL",
    "LATIN1",
    "SJIS",
    "BIG5",
    "GBK",
    "UHC",
    "GB18030",
    "JOHAB",
    "SHIFT_JIS_2004",
];

/// `select length(b, encoding)`. The first column has the bytes. Each
/// other column has the count of characters, or `E:` and the bytes that
/// the message of SQLSTATE 22021 shows.
const LENGTH: &str = "\
|0|0|0|0|0|0|0|0|0|0|0|0|0|0|0|0
00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00
0061|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00
61|1|1|1|1|1|1|1|1|1|1|1|1|1|1|1|1
6100|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00
616263646566676869|9|9|9|9|9|9|9|9|9|9|9|9|9|9|9|9
6162a1|3|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|3|3|3|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|3
61c3a962|4|3|3|3|3|3|3|4|4|4|3|3|3|3|3|4
80|1|E:0x80|E:0x80|E:0x80|E:0x80|E:0x80|E:0x80|1|1|E:0x80|E:0x80|E:0x80|E:0x80|E:0x80|E:0x80|E:0x80
81|1|E:0x81|E:0x81|E:0x81|E:0x81|E:0x81|E:0x81|E:0x81|1|E:0x81|E:0x81|E:0x81|E:0x81|E:0x81|E:0x81|E:0x81
8130|2|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81|E:0x81 0x30|2|E:0x81 0x30|1|1|1|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30
81308130|4|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81|E:0x81 0x30|4|E:0x81 0x30|2|2|2|1|E:0x81 0x30|E:0x81 0x30
81308139|4|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81|E:0x81 0x30|4|E:0x81 0x30|2|2|2|1|E:0x81 0x30|E:0x81 0x30
81308140|4|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81 0x30|E:0x81|E:0x81 0x30|4|E:0x81 0x30|2|2|2|E:0x81 0x30 0x81 0x40|E:0x81 0x30|E:0x81 0x30
8139|2|E:0x81 0x39|E:0x81 0x39|E:0x81 0x39|E:0x81 0x39|E:0x81 0x39|E:0x81|E:0x81 0x39|2|E:0x81 0x39|1|1|1|E:0x81 0x39|E:0x81 0x39|E:0x81 0x39
8140|2|E:0x81 0x40|E:0x81 0x40|E:0x81 0x40|E:0x81 0x40|E:0x81 0x40|E:0x81|E:0x81 0x40|2|1|1|1|1|1|E:0x81 0x40|1
817f|2|E:0x81 0x7f|E:0x81 0x7f|E:0x81 0x7f|E:0x81 0x7f|E:0x81 0x7f|E:0x81|E:0x81 0x7f|2|E:0x81 0x7f|1|1|1|E:0x81 0x7f|E:0x81 0x7f|E:0x81 0x7f
8180|2|E:0x81 0x80|E:0x81 0x80|E:0x81 0x80|E:0x81 0x80|E:0x81 0x80|E:0x81|1|2|1|1|1|1|1|E:0x81 0x80|1
81a1|2|E:0x81 0xa1|E:0x81 0xa1|E:0x81 0xa1|1|E:0x81 0xa1|E:0x81|1|2|1|1|1|1|1|1|1
81ff|2|E:0x81 0xff|E:0x81 0xff|E:0x81 0xff|E:0x81 0xff|E:0x81 0xff|E:0x81|1|2|E:0x81 0xff|1|1|1|E:0x81 0xff|E:0x81 0xff|E:0x81 0xff
82|1|E:0x82|E:0x82|E:0x82|E:0x82|E:0x82|E:0x82|E:0x82|1|E:0x82|E:0x82|E:0x82|E:0x82|E:0x82|E:0x82|E:0x82
8200|E:0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00|E:0x82|E:0x82 0x00|E:0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00|E:0x82 0x00
8d20|2|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20|E:0x8d|E:0x8d 0x20|2|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20|E:0x8d 0x20
8d21|2|E:0x8d 0x21|E:0x8d 0x21|E:0x8d 0x21|E:0x8d 0x21|E:0x8d 0x21|E:0x8d|E:0x8d 0x21|2|E:0x8d 0x21|1|1|1|E:0x8d 0x21|E:0x8d 0x21|E:0x8d 0x21
8e|1|E:0x8e|E:0x8e|E:0x8e|E:0x8e|E:0x8e|E:0x8e|1|1|E:0x8e|E:0x8e|E:0x8e|E:0x8e|E:0x8e|E:0x8e|E:0x8e
8ea1|2|1|E:0x8e 0xa1|E:0x8e 0xa1|E:0x8e 0xa1|1|E:0x8e|2|2|1|1|1|1|1|1|1
8ea1a1|3|E:0xa1|E:0x8e 0xa1 0xa1|E:0x8e 0xa1|E:0x8e 0xa1 0xa1|E:0xa1|E:0x8e|3|3|2|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|2
8ea1a1a1|4|2|E:0x8e 0xa1 0xa1|E:0x8e 0xa1|1|2|E:0x8e|4|4|3|2|2|2|2|2|3
8ea1a1a161|5|3|E:0x8e 0xa1 0xa1|E:0x8e 0xa1|2|3|E:0x8e|5|5|4|3|3|3|3|3|4
8ea8a1a1|4|2|E:0x8e 0xa8 0xa1|E:0x8e 0xa8|E:0x8e 0xa8 0xa1 0xa1|2|E:0x8e|4|4|3|2|2|2|2|2|3
8ee0|2|E:0x8e 0xe0|E:0x8e 0xe0|E:0x8e 0xe0|E:0x8e 0xe0|E:0x8e 0xe0|E:0x8e|2|2|1|1|1|1|1|1|1
8f|1|E:0x8f|E:0x8f|E:0x8f|E:0x8f|E:0x8f|E:0x8f|1|1|E:0x8f|E:0x8f|E:0x8f|E:0x8f|E:0x8f|E:0x8f|E:0x8f
8fa1|2|E:0x8f 0xa1|E:0x8f 0xa1|E:0x8f 0xa1|E:0x8f 0xa1|E:0x8f 0xa1|E:0x8f|2|2|1|1|1|1|1|E:0x8f 0xa1|1
8fa140|3|E:0x8f 0xa1 0x40|E:0x8f 0xa1 0x40|E:0x8f 0xa1 0x40|E:0x8f 0xa1 0x40|E:0x8f 0xa1 0x40|E:0x8f|3|3|2|2|2|2|2|E:0x8f 0xa1 0x40|2
8fa1a1|3|1|E:0x8f 0xa1 0xa1|E:0x8f 0xa1 0xa1|E:0x8f 0xa1 0xa1|1|E:0x8f|3|3|2|E:0xa1|E:0xa1|E:0xa1|E:0xa1|1|2
90a1|2|E:0x90 0xa1|E:0x90 0xa1|E:0x90 0xa1|1|E:0x90 0xa1|E:0x90|E:0x90 0xa1|2|1|1|1|1|1|1|1
90a1a1|3|E:0x90 0xa1|E:0x90 0xa1|E:0x90 0xa1|E:0xa1|E:0x90 0xa1|E:0x90|1|3|2|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|2
9a|1|E:0x9a|E:0x9a|E:0x9a|E:0x9a|E:0x9a|E:0x9a|E:0x9a|1|E:0x9a|E:0x9a|E:0x9a|E:0x9a|E:0x9a|E:0x9a|E:0x9a
9a41a1|3|E:0x9a 0x41|E:0x9a 0x41|E:0x9a 0x41|E:0x9a 0x41|E:0x9a 0x41|E:0x9a|E:0x9a 0x41 0xa1|3|2|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0x9a 0x41|2
9aa1|2|E:0x9a 0xa1|E:0x9a 0xa1|E:0x9a 0xa1|1|E:0x9a 0xa1|E:0x9a|E:0x9a 0xa1|2|1|1|1|1|1|1|1
9aa1a1|3|E:0x9a 0xa1|E:0x9a 0xa1|E:0x9a 0xa1|E:0xa1|E:0x9a 0xa1|E:0x9a|1|3|2|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|2
9ca1a1|3|E:0x9c 0xa1|E:0x9c 0xa1|E:0x9c 0xa1|E:0xa1|E:0x9c 0xa1|E:0x9c|E:0x9c 0xa1 0xa1|3|2|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|2
9ca1a1a1|4|E:0x9c 0xa1|E:0x9c 0xa1|E:0x9c 0xa1|2|E:0x9c 0xa1|E:0x9c|1|4|3|2|2|2|2|2|3
9d8080806180|6|E:0x9d 0x80|E:0x9d 0x80|E:0x9d 0x80|E:0x9d 0x80|E:0x9d 0x80|E:0x9d|3|6|E:0x80 0x80|E:0x80|E:0x80|E:0x80|E:0x80 0x80|E:0x9d 0x80|E:0x80 0x80
a0|1|E:0xa0|E:0xa0|E:0xa0|E:0xa0|E:0xa0|E:0xa0|1|1|E:0xa0|E:0xa0|E:0xa0|E:0xa0|E:0xa0|E:0xa0|E:0xa0
a1|1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|1|1|1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|1
a140|2|E:0xa1 0x40|E:0xa1 0x40|E:0xa1 0x40|E:0xa1 0x40|E:0xa1 0x40|E:0xa1|2|2|2|1|1|1|1|E:0xa1 0x40|2
a1a1|2|1|1|1|1|1|E:0xa1|2|2|2|1|1|1|1|1|2
a1a100|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0xa1|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00|E:0x00
a1a1a1|3|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|3|3|3|E:0xa1|E:0xa1|E:0xa1|E:0xa1|E:0xa1|3
a1ff|2|E:0xa1 0xff|E:0xa1 0xff|E:0xa1 0xff|E:0xa1 0xff|E:0xa1 0xff|E:0xa1|2|2|E:0xff|1|1|1|E:0xa1 0xff|E:0xa1 0xff|E:0xff
c0af|2|1|1|1|1|1|E:0xc0 0xaf|2|2|2|1|1|1|1|1|2
c1bf|2|1|1|1|1|1|E:0xc1 0xbf|2|2|2|1|1|1|1|1|2
c280|2|E:0xc2 0x80|E:0xc2 0x80|E:0xc2 0x80|E:0xc2 0x80|E:0xc2 0x80|1|2|2|E:0x80|1|1|1|1|E:0xc2 0x80|E:0x80
c3|1|E:0xc3|E:0xc3|E:0xc3|E:0xc3|E:0xc3|E:0xc3|1|1|1|E:0xc3|E:0xc3|E:0xc3|E:0xc3|E:0xc3|1
c3a9|2|1|1|1|1|1|1|2|2|2|1|1|1|1|1|2
df|1|E:0xdf|E:0xdf|E:0xdf|E:0xdf|E:0xdf|E:0xdf|1|1|1|E:0xdf|E:0xdf|E:0xdf|E:0xdf|E:0xdf|1
e0|1|E:0xe0|E:0xe0|E:0xe0|E:0xe0|E:0xe0|E:0xe0|1|1|E:0xe0|E:0xe0|E:0xe0|E:0xe0|E:0xe0|E:0xe0|E:0xe0
e040|2|E:0xe0 0x40|E:0xe0 0x40|E:0xe0 0x40|E:0xe0 0x40|E:0xe0 0x40|E:0xe0 0x40|2|2|1|1|1|1|1|E:0xe0 0x40|1
e28282|3|E:0xe2 0x82|E:0xe2 0x82|E:0xe2 0x82|E:0xe2 0x82|E:0xe2 0x82|1|2|3|E:0x82|E:0x82|E:0x82|E:0x82|E:0x82|E:0xe2 0x82|E:0x82
e38182e38184|6|E:0xe3 0x81|E:0xe3 0x81|E:0xe3 0x81|E:0xe3 0x81|E:0xe3 0x81|2|4|6|3|3|3|3|3|E:0xe3 0x81|3
ed9fbf|3|E:0xed 0x9f|E:0xed 0x9f|E:0xed 0x9f|E:0xed 0x9f|E:0xed 0x9f|1|3|3|2|E:0xbf|E:0xbf|E:0xbf|E:0xbf|E:0xed 0x9f|2
eda080|3|E:0xed 0xa0|E:0xed 0xa0|E:0xed 0xa0|E:0xed 0xa0|E:0xed 0xa0|E:0xed 0xa0 0x80|3|3|E:0x80|E:0x80|E:0x80|E:0x80|E:0x80|E:0xed 0xa0|E:0x80
f0908080|4|E:0xf0 0x90|E:0xf0 0x90|E:0xf0 0x90|E:0xf0 0x90|E:0xf0 0x90|1|2|4|E:0x80 0x80|2|2|2|E:0x80 0x80|E:0xf0 0x90|E:0x80 0x80
f48fbfbf|4|E:0xf4 0x8f|E:0xf4 0x8f|E:0xf4 0x8f|E:0xf4 0x8f|E:0xf4 0x8f|1|4|4|3|2|2|2|2|E:0xf4 0x8f|3
f4908080|4|E:0xf4 0x90|E:0xf4 0x90|E:0xf4 0x90|E:0xf4 0x90|E:0xf4 0x90|E:0xf4 0x90 0x80 0x80|2|4|E:0x80 0x80|2|2|2|E:0x80 0x80|E:0xf4 0x90|E:0x80 0x80
f8888080|4|E:0xf8 0x88|E:0xf8 0x88|E:0xf8 0x88|E:0xf8 0x88|E:0xf8 0x88|E:0xf8|3|4|E:0x80 0x80|2|2|2|E:0x80 0x80|E:0xf8 0x88|E:0x80 0x80
fc40|2|E:0xfc 0x40|E:0xfc 0x40|E:0xfc 0x40|E:0xfc 0x40|E:0xfc 0x40|E:0xfc|2|2|1|1|1|1|1|E:0xfc 0x40|1
fd40|2|E:0xfd 0x40|E:0xfd 0x40|E:0xfd 0x40|E:0xfd 0x40|E:0xfd 0x40|E:0xfd|2|2|E:0xfd 0x40|1|1|1|1|E:0xfd 0x40|E:0xfd 0x40
fe39fe39|4|E:0xfe 0x39|E:0xfe 0x39|E:0xfe 0x39|E:0xfe 0x39|E:0xfe 0x39|E:0xfe|4|4|E:0xfe 0x39|2|2|2|1|E:0xfe 0x39|E:0xfe 0x39
fea1|2|1|1|1|1|1|E:0xfe|2|2|E:0xfe 0xa1|1|1|1|1|1|E:0xfe 0xa1
ff30|2|E:0xff 0x30|E:0xff 0x30|E:0xff 0x30|E:0xff 0x30|E:0xff 0x30|E:0xff|2|2|E:0xff 0x30|1|1|1|E:0xff 0x30|E:0xff 0x30|E:0xff 0x30
ffa1|2|E:0xff 0xa1|E:0xff 0xa1|E:0xff 0xa1|1|E:0xff 0xa1|E:0xff|2|2|E:0xff 0xa1|1|1|1|E:0xff 0xa1|1|E:0xff 0xa1";

#[test]
fn the_length_in_each_encoding() {
    for line in LENGTH.lines() {
        let columns: Vec<&str> = line.split('|').collect();
        let bytes = hex(columns[0]);
        for (encoding_name, expected) in LENGTH_ENCODINGS.iter().zip(&columns[1..]) {
            let expected = match expected.strip_prefix("E:") {
                None => format!("OK {expected}"),
                Some(shown) => {
                    format!("22021 invalid byte sequence for encoding \"{encoding_name}\": {shown}")
                }
            };
            let args = [datum::bytea(bytes.clone()), name(encoding_name)];
            let actual = outcome("length_in_encoding", &args, |value| {
                datum::get_int32(&value).to_string()
            });
            assert_eq!(actual, expected, "{} in {encoding_name}", columns[0]);
        }
    }
}

/// Each encoding of single bytes has the functions of LATIN1.
#[test]
fn the_length_in_the_encodings_of_single_bytes() {
    for encoding in PG_LATIN1..=PG_KOI8U {
        let encoding_name = pg_encoding_to_char(encoding);
        let args = [datum::bytea(hex("6180ff")), name(encoding_name)];
        assert_eq!(run("length_in_encoding", &args), i(3), "{encoding_name}");
    }
}

#[test]
fn the_length_needs_the_name_of_an_encoding() {
    let args = [datum::bytea(vec![0x61]), name("nope")];
    assert_eq!(
        outcome("length_in_encoding", &args, show_text),
        "22023 invalid encoding name \"nope\""
    );
    let args = [datum::bytea(vec![0x61]), name("koi8-r")];
    assert_eq!(run("length_in_encoding", &args), i(1));
}

/// What this port gives where the server calls a conversion function:
/// the refusal. The server calls one when the two encodings differ, none
/// of them is SQL_ASCII, the text is not empty, and it answers with a
/// result or with a character that has no equivalent (SQLSTATE 22P05).
fn expected_of_port(input: &[u8], src: &str, dest: &str, server: &str) -> String {
    let src_encoding = pg_char_to_encoding(src);
    let dest_encoding = pg_char_to_encoding(dest);
    let converts = (server.starts_with("OK ") || server.starts_with("22P05 "))
        && !input.is_empty()
        && src_encoding != dest_encoding
        && src_encoding != PG_SQL_ASCII
        && dest_encoding != PG_SQL_ASCII;
    if converts {
        format!(
            "0A000 conversion from encoding \"{}\" to \"{}\" is not supported",
            pg_encoding_to_char(src_encoding),
            pg_encoding_to_char(dest_encoding)
        )
    } else {
        server.to_string()
    }
}

/// `select convert(b, src, dest)`: the bytes, the two names, the answer.
const CONVERT: &[(&str, &str, &str, &str)] = &[
    ("61c3a9", "UTF8", "UTF8", "OK \\x61c3a9"),
    (
        "61ff",
        "UTF8",
        "UTF8",
        "22021 invalid byte sequence for encoding \"UTF8\": 0xff",
    ),
    (
        "6100",
        "UTF8",
        "UTF8",
        "22021 invalid byte sequence for encoding \"UTF8\": 0x00",
    ),
    ("", "UTF8", "UTF8", "OK \\x"),
    ("61c3a9", "utf-8", "unicode", "OK \\x61c3a9"),
    ("61c3a9", "SQL_ASCII", "UTF8", "OK \\x61c3a9"),
    (
        "61ff",
        "SQL_ASCII",
        "UTF8",
        "22021 invalid byte sequence for encoding \"UTF8\": 0xff",
    ),
    (
        "6100",
        "SQL_ASCII",
        "UTF8",
        "22021 invalid byte sequence for encoding \"SQL_ASCII\": 0x00",
    ),
    ("", "SQL_ASCII", "UTF8", "OK \\x"),
    ("61c3a9", "UTF8", "SQL_ASCII", "OK \\x61c3a9"),
    (
        "61ff",
        "UTF8",
        "SQL_ASCII",
        "22021 invalid byte sequence for encoding \"UTF8\": 0xff",
    ),
    ("61ff", "LATIN1", "SQL_ASCII", "OK \\x61ff"),
    ("61ff", "SQL_ASCII", "LATIN1", "OK \\x61ff"),
    (
        "6100",
        "SQL_ASCII",
        "LATIN1",
        "22021 invalid byte sequence for encoding \"SQL_ASCII\": 0x00",
    ),
    ("61ff", "SQL_ASCII", "SQL_ASCII", "OK \\x61ff"),
    (
        "00",
        "SQL_ASCII",
        "SQL_ASCII",
        "22021 invalid byte sequence for encoding \"SQL_ASCII\": 0x00",
    ),
    ("61ff", "LATIN1", "LATIN1", "OK \\x61ff"),
    (
        "00",
        "LATIN1",
        "LATIN1",
        "22021 invalid byte sequence for encoding \"LATIN1\": 0x00",
    ),
    (
        "a1",
        "SQL_ASCII",
        "EUC_JP",
        "22021 invalid byte sequence for encoding \"EUC_JP\": 0xa1",
    ),
    ("a1a1", "SQL_ASCII", "EUC_JP", "OK \\xa1a1"),
    (
        "a1",
        "EUC_JP",
        "SQL_ASCII",
        "22021 invalid byte sequence for encoding \"EUC_JP\": 0xa1",
    ),
    ("a1a1", "EUC_JP", "EUC_JP", "OK \\xa1a1"),
    ("", "LATIN1", "UTF8", "OK \\x"),
    ("", "LATIN1", "LATIN2", "OK \\x"),
    ("", "EUC_JP", "SJIS", "OK \\x"),
    ("e9", "LATIN1", "UTF8", "OK \\xc3a9"),
    ("c3a9", "UTF8", "LATIN1", "OK \\xe9"),
    ("61", "LATIN1", "UTF8", "OK \\x61"),
    ("61", "UTF8", "LATIN1", "OK \\x61"),
    (
        "e9",
        "LATIN1",
        "LATIN2",
        "42883 default conversion function for encoding \"LATIN1\" to \"LATIN2\" does not exist",
    ),
    (
        "61",
        "LATIN1",
        "LATIN2",
        "42883 default conversion function for encoding \"LATIN1\" to \"LATIN2\" does not exist",
    ),
    (
        "61",
        "SJIS",
        "BIG5",
        "42883 default conversion function for encoding \"SJIS\" to \"BIG5\" does not exist",
    ),
    ("61", "EUC_JP", "SJIS", "OK \\x61"),
    (
        "a1",
        "EUC_JP",
        "SJIS",
        "22021 invalid byte sequence for encoding \"EUC_JP\": 0xa1",
    ),
    ("61", "GB18030", "UTF8", "OK \\x61"),
    ("61", "UTF8", "GB18030", "OK \\x61"),
    ("61", "LATIN1", "MULE_INTERNAL", "OK \\x61"),
    ("61", "MULE_INTERNAL", "LATIN1", "OK \\x61"),
    (
        "61",
        "WIN1252",
        "LATIN1",
        "42883 default conversion function for encoding \"WIN1252\" to \"LATIN1\" does not exist",
    ),
    ("61", "KOI8R", "WIN1251", "OK \\x61"),
    (
        "61",
        "nope",
        "UTF8",
        "22023 invalid source encoding name \"nope\"",
    ),
    (
        "61",
        "UTF8",
        "nope",
        "22023 invalid destination encoding name \"nope\"",
    ),
    (
        "61",
        "nope",
        "nope2",
        "22023 invalid source encoding name \"nope\"",
    ),
    ("61", "", "UTF8", "22023 invalid source encoding name \"\""),
    (
        "ff",
        "nope",
        "UTF8",
        "22023 invalid source encoding name \"nope\"",
    ),
    (
        "ff",
        "UTF8",
        "nope",
        "22023 invalid destination encoding name \"nope\"",
    ),
];

#[test]
fn convert() {
    let mut refused = 0;
    for (digits, src, dest, server) in CONVERT {
        let input = hex(digits);
        let expected = expected_of_port(&input, src, dest, server);
        refused += usize::from(&expected != server);
        let args = [datum::bytea(input), name(src), name(dest)];
        assert_eq!(
            outcome("pg_convert", &args, show_bytea),
            expected,
            "{digits} {src} {dest}"
        );
    }
    // The rows where the server converts and this port refuses.
    assert_eq!(refused, 10);
}

/// `select convert_from(b, src)`.
const CONVERT_FROM: &[(&str, &str, &str)] = &[
    ("61c3a9", "UTF8", "OK aé"),
    ("61ff", "UTF8", "22021 invalid byte sequence for encoding \"UTF8\": 0xff"),
    ("6100", "UTF8", "22021 invalid byte sequence for encoding \"UTF8\": 0x00"),
    ("", "UTF8", "OK "),
    ("61c3a9", "SQL_ASCII", "OK aé"),
    ("61ff", "SQL_ASCII", "22021 invalid byte sequence for encoding \"UTF8\": 0xff"),
    ("6100", "SQL_ASCII", "22021 invalid byte sequence for encoding \"SQL_ASCII\": 0x00"),
    ("e9", "LATIN1", "OK é"),
    ("61", "LATIN1", "OK a"),
    ("", "LATIN1", "OK "),
    ("61", "nope", "22023 invalid source encoding name \"nope\""),
    ("a1", "EUC_JP", "22021 invalid byte sequence for encoding \"EUC_JP\": 0xa1"),
    ("61", "MULE_INTERNAL", "42883 default conversion function for encoding \"MULE_INTERNAL\" to \"UTF8\" does not exist"),
];

#[test]
fn convert_from() {
    let mut refused = 0;
    for (digits, src, server) in CONVERT_FROM {
        let input = hex(digits);
        let expected = expected_of_port(&input, src, "UTF8", server);
        refused += usize::from(&expected != server);
        let args = [datum::bytea(input), name(src)];
        assert_eq!(
            outcome("pg_convert_from", &args, show_text),
            expected,
            "{digits} {src}"
        );
    }
    assert_eq!(refused, 2);
}

/// `select convert_to(s, dest)`.
const CONVERT_TO: &[(&str, &str, &str)] = &[
    ("aé", "UTF8", "OK \\x61c3a9"),
    ("aé", "unicode", "OK \\x61c3a9"),
    ("aé", "SQL_ASCII", "OK \\x61c3a9"),
    ("aé", "LATIN1", "OK \\x61e9"),
    ("a", "LATIN1", "OK \\x61"),
    ("", "LATIN1", "OK \\x"),
    ("a", "nope", "22023 invalid destination encoding name \"nope\""),
    ("aé", "GB18030", "OK \\x61a8a6"),
    ("€", "LATIN1", "22P05 character with byte sequence 0xe2 0x82 0xac in encoding \"UTF8\" has no equivalent in encoding \"LATIN1\""),
];

#[test]
fn convert_to() {
    let mut refused = 0;
    for (text, dest, server) in CONVERT_TO {
        let expected = expected_of_port(text.as_bytes(), "UTF8", dest, server);
        refused += usize::from(&expected != server);
        let args = [datum::text(*text), name(dest)];
        assert_eq!(
            outcome("pg_convert_to", &args, show_bytea),
            expected,
            "{text} {dest}"
        );
    }
    assert_eq!(refused, 4);
}
