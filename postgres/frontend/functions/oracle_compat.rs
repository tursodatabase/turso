//! Ports of `src/backend/utils/adt/oracle_compat.c`: `lower`, `upper`,
//! `initcap`, `casefold`, `lpad`, `rpad`, the trim functions, `translate`,
//! `ascii`, `chr` and `repeat`.
//!
//! The case functions use the collation layer of [crate::functions::pg_locale]. They
//! refuse a collation of the libc or ICU provider, because the layer does
//! not have the case rules of those providers.

use turso_core::{LimboError, Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::pg_locale::{str_casefold, str_initcap, str_tolower, str_toupper};
use crate::functions::varlena::{pg_mbcharcliplen, text_length, MAX_ALLOC_SIZE};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    lower, upper, initcap, casefold, lpad, rpad, btrim, btrim1, byteatrim, bytealtrim, byteartrim,
    ltrim, ltrim1, rtrim, rtrim1, translate, ascii, chr, repeat,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `pg_database_encoding_max_length()` for UTF8, which PostgreSQL uses to
/// find the most bytes that a result can have.
const MAX_BYTES_OF_CHARACTER: i32 = 4;

/// PostgreSQL's `VARHDRSZ`, which the limits of the lengths count.
const VARHDRSZ: i32 = 4;

/// `lower(text)`.
fn lower(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(str_tolower(call.text(0), call.collation())?))
}

/// `upper(text)`.
fn upper(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(str_toupper(call.text(0), call.collation())?))
}

/// `initcap(text)`.
fn initcap(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(str_initcap(call.text(0), call.collation())?))
}

/// `casefold(text)`.
fn casefold(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(str_casefold(call.text(0), call.collation())?))
}

/// `lpad(text, int4, text)`: the first text with characters of the third
/// before it, up to the length of the second argument in characters. A
/// longer text is cut at its end.
fn lpad(call: &Call<'_>) -> Result<Value> {
    let (string1, fill) = pad_parts(call)?;
    Ok(datum::text([fill.as_str(), string1].concat()))
}

/// `rpad(text, int4, text)`: [lpad] with the characters after the text.
fn rpad(call: &Call<'_>) -> Result<Value> {
    let (string1, fill) = pad_parts(call)?;
    Ok(datum::text([string1, fill.as_str()].concat()))
}

/// `btrim(text, text)`: the first text without the characters at its start
/// and at its end that are in the second.
fn btrim(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(dotrim(call.text(0), call.text(1), true, true)))
}

/// `btrim(text)`: without the spaces at the start and at the end.
fn btrim1(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(dotrim(call.text(0), " ", true, true)))
}

/// `btrim(bytea, bytea)`.
fn byteatrim(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(
        dobyteatrim(call.bytea(0), call.bytea(1), true, true).to_vec(),
    ))
}

/// `ltrim(bytea, bytea)`.
fn bytealtrim(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(
        dobyteatrim(call.bytea(0), call.bytea(1), true, false).to_vec(),
    ))
}

/// `rtrim(bytea, bytea)`.
fn byteartrim(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(
        dobyteatrim(call.bytea(0), call.bytea(1), false, true).to_vec(),
    ))
}

/// `ltrim(text, text)`.
fn ltrim(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(dotrim(call.text(0), call.text(1), true, false)))
}

/// `ltrim(text)`.
fn ltrim1(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(dotrim(call.text(0), " ", true, false)))
}

/// `rtrim(text, text)`.
fn rtrim(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(dotrim(call.text(0), call.text(1), false, true)))
}

/// `rtrim(text)`, and the cast of a `bpchar` to a `text`.
fn rtrim1(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(dotrim(call.text(0), " ", false, true)))
}

/// `translate(text, text, text)`: the first text with each character of
/// the second as the character at the same place in the third. A character
/// of the second that has no character at its place in the third is
/// removed.
fn translate(call: &Call<'_>) -> Result<Value> {
    let string = call.text(0);
    let from = call.text(1);
    let to = call.text(2);
    if string.is_empty() {
        return Ok(call.datum(0).clone());
    }
    // PostgreSQL allocates the most bytes that the result can have.
    check_length(i32::try_from(string.len()).ok(), MAX_BYTES_OF_CHARACTER)?;
    let mut result = String::with_capacity(string.len());
    for source in string.chars() {
        match from.chars().position(|ch| ch == source) {
            Some(from_index) => result.extend(to.chars().nth(from_index)),
            None => result.push(source),
        }
    }
    Ok(datum::text(result))
}

/// `ascii(text)`: the code point of the first character, or 0 for an
/// empty text.
fn ascii(call: &Call<'_>) -> Result<Value> {
    let code = call.text(0).chars().next().map_or(0, u32::from);
    Ok(datum::int32(code as i32))
}

/// `chr(int4)`: the character with the code point.
fn chr(call: &Call<'_>) -> Result<Value> {
    let arg = call.int32(0);
    if arg < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "character number must be positive",
        ));
    }
    if arg == 0 {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            "null character not permitted",
        ));
    }
    let cvalue = arg as u32;
    if cvalue > 0x0010_ffff {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!("requested character too large for encoding: {cvalue}"),
        ));
    }
    // A surrogate is not a character of UTF8.
    let Some(ch) = char::from_u32(cvalue) else {
        return Err(ereport(
            ERRCODE_PROGRAM_LIMIT_EXCEEDED,
            format!("requested character not valid for encoding: {cvalue}"),
        ));
    };
    Ok(datum::text(ch.to_string()))
}

/// `repeat(text, int4)`.
fn repeat(call: &Call<'_>) -> Result<Value> {
    let string = call.text(0);
    let count = call.int32(1).max(0);
    check_length(i32::try_from(string.len()).ok(), count)?;
    Ok(datum::text(string.repeat(count as usize)))
}

/// The two parts of the result of `lpad` and `rpad`: the start of the
/// first text that is not longer than the length, and the characters that
/// fill the rest.
fn pad_parts<'a>(call: &Call<'a>) -> Result<(&'a str, String)> {
    let string1 = call.text(0);
    let mut len = call.int32(1).max(0);
    let string2 = call.text(2);
    let s1len = text_length(string1).min(len);
    // Nothing to fill with: the result is the first text or its start.
    if string2.is_empty() {
        len = s1len;
    }
    // PostgreSQL allocates the most bytes that the result can have.
    check_length(Some(len), MAX_BYTES_OF_CHARACTER)?;
    let fill: String = string2
        .chars()
        .cycle()
        .take((len - s1len) as usize)
        .collect();
    Ok((&string1[..pg_mbcharcliplen(string1, s1len)], fill))
}

/// Refuses a result of `count` parts of `len` bytes that is too long for
/// one value. `len` is None when it is too large for an `int4`.
fn check_length(len: Option<i32>, count: i32) -> Result<()> {
    let bytelen = len
        .and_then(|len| len.checked_mul(count))
        .and_then(|bytelen| bytelen.checked_add(VARHDRSZ));
    match bytelen {
        Some(bytelen) if bytelen as usize <= MAX_ALLOC_SIZE => Ok(()),
        _ => Err(requested_length_too_large()),
    }
}

fn requested_length_too_large() -> LimboError {
    ereport(ERRCODE_PROGRAM_LIMIT_EXCEEDED, "requested length too large")
}

/// `dotrim`: `string` without the characters of `set` at its start (when
/// `doltrim`) and at its end (when `dortrim`).
fn dotrim<'a>(string: &'a str, set: &str, doltrim: bool, dortrim: bool) -> &'a str {
    let mut string = string;
    if doltrim {
        string = string.trim_start_matches(|ch| set.contains(ch));
    }
    if dortrim {
        string = string.trim_end_matches(|ch| set.contains(ch));
    }
    string
}

/// `dobyteatrim`: [dotrim] for the bytes of a `bytea`.
fn dobyteatrim<'a>(string: &'a [u8], set: &[u8], doltrim: bool, dortrim: bool) -> &'a [u8] {
    let mut string = string;
    if doltrim {
        while let [first, rest @ ..] = string {
            if !set.contains(first) {
                break;
            }
            string = rest;
        }
    }
    if dortrim {
        while let [rest @ .., last] = string {
            if !set.contains(last) {
                break;
            }
            string = rest;
        }
    }
    string
}

#[cfg(test)]
mod tests {
    use crate::functions::varlena::testing::*;

    #[test]
    #[rustfmt::skip]
    fn case_functions() {
        ok("lower", C, &[t("")], t(""));
        ok("lower", C, &[t("abc")], t("abc"));
        ok("lower", C, &[t("ABC")], t("abc"));
        ok("lower", C, &[t("Hello World")], t("hello world"));
        ok("lower", C, &[t("hELLO wORLD")], t("hello world"));
        ok("lower", C, &[t("éTÉ")], t("étÉ"));
        ok("lower", C, &[t("À la carte")], t("À la carte"));
        ok("lower", C, &[t("straße")], t("straße"));
        ok("lower", C, &[t("STRASSE")], t("strasse"));
        ok("lower", C, &[t("ǅ")], t("ǅ"));
        ok("lower", C, &[t("İstanbul")], t("İstanbul"));
        ok("lower", C, &[t("i\u{307}")], t("i\u{307}"));
        ok("lower", C, &[t("ΣΑΣ")], t("ΣΑΣ"));
        ok("lower", C, &[t("σας")], t("σας"));
        ok("lower", C, &[t("o'neil mc-donald")], t("o'neil mc-donald"));
        ok("lower", C, &[t("foo_bar 123abc x1y")], t("foo_bar 123abc x1y"));
        ok("lower", C, &[t("\u{fb01}sh")], t("\u{fb01}sh"));
        ok("lower", C, &[t("ẞ")], t("ẞ"));
        ok("lower", C, &[t("a\u{308}b")], t("a\u{308}b"));
        ok("lower", C, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("lower", C, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10428}"));
        ok("lower", C, &[t("ŉ")], t("ŉ"));
        ok("lower", C, &[t("1st 2ND")], t("1st 2nd"));
        ok("lower", C, &[t("tab\tsep\nline")], t("tab\tsep\nline"));
        ok("lower", C, &[t("µ")], t("µ"));
        ok("lower", C, &[t("\u{212a}")], t("\u{212a}"));
        ok("lower", C, &[t("ßß")], t("ßß"));
        ok("lower", C, &[t("x\u{345}")], t("x\u{345}"));
        ok("lower", C, &[t("ᾈ")], t("ᾈ"));
        ok("lower", C, &[t("Σ")], t("Σ"));
        ok("lower", C, &[t("aΣ")], t("aΣ"));
        ok("lower", C, &[t("Σa")], t("Σa"));
        ok("lower", C, &[t("aΣ b")], t("aΣ b"));
        ok("lower", C, &[t("a.Σ")], t("a.Σ"));
        ok("lower", C, &[t("ΐ")], t("ΐ"));
        ok("lower", C, &[t("ÿ")], t("ÿ"));
        ok("lower", C, &[t("Ÿ")], t("Ÿ"));
        ok("lower", C, &[t("ʼn")], t("ʼn"));
        ok("upper", C, &[t("")], t(""));
        ok("upper", C, &[t("abc")], t("ABC"));
        ok("upper", C, &[t("ABC")], t("ABC"));
        ok("upper", C, &[t("Hello World")], t("HELLO WORLD"));
        ok("upper", C, &[t("hELLO wORLD")], t("HELLO WORLD"));
        ok("upper", C, &[t("éTÉ")], t("éTÉ"));
        ok("upper", C, &[t("À la carte")], t("À LA CARTE"));
        ok("upper", C, &[t("straße")], t("STRAßE"));
        ok("upper", C, &[t("STRASSE")], t("STRASSE"));
        ok("upper", C, &[t("ǅ")], t("ǅ"));
        ok("upper", C, &[t("İstanbul")], t("İSTANBUL"));
        ok("upper", C, &[t("i\u{307}")], t("I\u{307}"));
        ok("upper", C, &[t("ΣΑΣ")], t("ΣΑΣ"));
        ok("upper", C, &[t("σας")], t("σας"));
        ok("upper", C, &[t("o'neil mc-donald")], t("O'NEIL MC-DONALD"));
        ok("upper", C, &[t("foo_bar 123abc x1y")], t("FOO_BAR 123ABC X1Y"));
        ok("upper", C, &[t("\u{fb01}sh")], t("\u{fb01}SH"));
        ok("upper", C, &[t("ẞ")], t("ẞ"));
        ok("upper", C, &[t("a\u{308}b")], t("A\u{308}B"));
        ok("upper", C, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("upper", C, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10428}"));
        ok("upper", C, &[t("ŉ")], t("ŉ"));
        ok("upper", C, &[t("1st 2ND")], t("1ST 2ND"));
        ok("upper", C, &[t("tab\tsep\nline")], t("TAB\tSEP\nLINE"));
        ok("upper", C, &[t("µ")], t("µ"));
        ok("upper", C, &[t("\u{212a}")], t("\u{212a}"));
        ok("upper", C, &[t("ßß")], t("ßß"));
        ok("upper", C, &[t("x\u{345}")], t("X\u{345}"));
        ok("upper", C, &[t("ᾈ")], t("ᾈ"));
        ok("upper", C, &[t("Σ")], t("Σ"));
        ok("upper", C, &[t("aΣ")], t("AΣ"));
        ok("upper", C, &[t("Σa")], t("ΣA"));
        ok("upper", C, &[t("aΣ b")], t("AΣ B"));
        ok("upper", C, &[t("a.Σ")], t("A.Σ"));
        ok("upper", C, &[t("ΐ")], t("ΐ"));
        ok("upper", C, &[t("ÿ")], t("ÿ"));
        ok("upper", C, &[t("Ÿ")], t("Ÿ"));
        ok("upper", C, &[t("ʼn")], t("ʼN"));
        ok("initcap", C, &[t("")], t(""));
        ok("initcap", C, &[t("abc")], t("Abc"));
        ok("initcap", C, &[t("ABC")], t("Abc"));
        ok("initcap", C, &[t("Hello World")], t("Hello World"));
        ok("initcap", C, &[t("hELLO wORLD")], t("Hello World"));
        ok("initcap", C, &[t("éTÉ")], t("éTÉ"));
        ok("initcap", C, &[t("À la carte")], t("À La Carte"));
        ok("initcap", C, &[t("straße")], t("StraßE"));
        ok("initcap", C, &[t("STRASSE")], t("Strasse"));
        ok("initcap", C, &[t("ǅ")], t("ǅ"));
        ok("initcap", C, &[t("İstanbul")], t("İStanbul"));
        ok("initcap", C, &[t("i\u{307}")], t("I\u{307}"));
        ok("initcap", C, &[t("ΣΑΣ")], t("ΣΑΣ"));
        ok("initcap", C, &[t("σας")], t("σας"));
        ok("initcap", C, &[t("o'neil mc-donald")], t("O'Neil Mc-Donald"));
        ok("initcap", C, &[t("foo_bar 123abc x1y")], t("Foo_Bar 123abc X1y"));
        ok("initcap", C, &[t("\u{fb01}sh")], t("\u{fb01}Sh"));
        ok("initcap", C, &[t("ẞ")], t("ẞ"));
        ok("initcap", C, &[t("a\u{308}b")], t("A\u{308}B"));
        ok("initcap", C, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("initcap", C, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10428}"));
        ok("initcap", C, &[t("ŉ")], t("ŉ"));
        ok("initcap", C, &[t("1st 2ND")], t("1st 2nd"));
        ok("initcap", C, &[t("tab\tsep\nline")], t("Tab\tSep\nLine"));
        ok("initcap", C, &[t("µ")], t("µ"));
        ok("initcap", C, &[t("\u{212a}")], t("\u{212a}"));
        ok("initcap", C, &[t("ßß")], t("ßß"));
        ok("initcap", C, &[t("x\u{345}")], t("X\u{345}"));
        ok("initcap", C, &[t("ᾈ")], t("ᾈ"));
        ok("initcap", C, &[t("Σ")], t("Σ"));
        ok("initcap", C, &[t("aΣ")], t("AΣ"));
        ok("initcap", C, &[t("Σa")], t("ΣA"));
        ok("initcap", C, &[t("aΣ b")], t("AΣ B"));
        ok("initcap", C, &[t("a.Σ")], t("A.Σ"));
        ok("initcap", C, &[t("ΐ")], t("ΐ"));
        ok("initcap", C, &[t("ÿ")], t("ÿ"));
        ok("initcap", C, &[t("Ÿ")], t("Ÿ"));
        ok("initcap", C, &[t("ʼn")], t("ʼN"));
        ok("casefold", C, &[t("")], t(""));
        ok("casefold", C, &[t("abc")], t("abc"));
        ok("casefold", C, &[t("ABC")], t("abc"));
        ok("casefold", C, &[t("Hello World")], t("hello world"));
        ok("casefold", C, &[t("hELLO wORLD")], t("hello world"));
        ok("casefold", C, &[t("éTÉ")], t("étÉ"));
        ok("casefold", C, &[t("À la carte")], t("À la carte"));
        ok("casefold", C, &[t("straße")], t("straße"));
        ok("casefold", C, &[t("STRASSE")], t("strasse"));
        ok("casefold", C, &[t("ǅ")], t("ǅ"));
        ok("casefold", C, &[t("İstanbul")], t("İstanbul"));
        ok("casefold", C, &[t("i\u{307}")], t("i\u{307}"));
        ok("casefold", C, &[t("ΣΑΣ")], t("ΣΑΣ"));
        ok("casefold", C, &[t("σας")], t("σας"));
        ok("casefold", C, &[t("o'neil mc-donald")], t("o'neil mc-donald"));
        ok("casefold", C, &[t("foo_bar 123abc x1y")], t("foo_bar 123abc x1y"));
        ok("casefold", C, &[t("\u{fb01}sh")], t("\u{fb01}sh"));
        ok("casefold", C, &[t("ẞ")], t("ẞ"));
        ok("casefold", C, &[t("a\u{308}b")], t("a\u{308}b"));
        ok("casefold", C, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("casefold", C, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10428}"));
        ok("casefold", C, &[t("ŉ")], t("ŉ"));
        ok("casefold", C, &[t("1st 2ND")], t("1st 2nd"));
        ok("casefold", C, &[t("tab\tsep\nline")], t("tab\tsep\nline"));
        ok("casefold", C, &[t("µ")], t("µ"));
        ok("casefold", C, &[t("\u{212a}")], t("\u{212a}"));
        ok("casefold", C, &[t("ßß")], t("ßß"));
        ok("casefold", C, &[t("x\u{345}")], t("x\u{345}"));
        ok("casefold", C, &[t("ᾈ")], t("ᾈ"));
        ok("casefold", C, &[t("Σ")], t("Σ"));
        ok("casefold", C, &[t("aΣ")], t("aΣ"));
        ok("casefold", C, &[t("Σa")], t("Σa"));
        ok("casefold", C, &[t("aΣ b")], t("aΣ b"));
        ok("casefold", C, &[t("a.Σ")], t("a.Σ"));
        ok("casefold", C, &[t("ΐ")], t("ΐ"));
        ok("casefold", C, &[t("ÿ")], t("ÿ"));
        ok("casefold", C, &[t("Ÿ")], t("Ÿ"));
        ok("casefold", C, &[t("ʼn")], t("ʼn"));
        ok("lower", POSIX, &[t("")], t(""));
        ok("lower", POSIX, &[t("abc")], t("abc"));
        ok("lower", POSIX, &[t("ABC")], t("abc"));
        ok("lower", POSIX, &[t("Hello World")], t("hello world"));
        ok("lower", POSIX, &[t("hELLO wORLD")], t("hello world"));
        ok("lower", POSIX, &[t("éTÉ")], t("étÉ"));
        ok("lower", POSIX, &[t("À la carte")], t("À la carte"));
        ok("lower", POSIX, &[t("straße")], t("straße"));
        ok("upper", POSIX, &[t("")], t(""));
        ok("upper", POSIX, &[t("abc")], t("ABC"));
        ok("upper", POSIX, &[t("ABC")], t("ABC"));
        ok("upper", POSIX, &[t("Hello World")], t("HELLO WORLD"));
        ok("upper", POSIX, &[t("hELLO wORLD")], t("HELLO WORLD"));
        ok("upper", POSIX, &[t("éTÉ")], t("éTÉ"));
        ok("upper", POSIX, &[t("À la carte")], t("À LA CARTE"));
        ok("upper", POSIX, &[t("straße")], t("STRAßE"));
        ok("initcap", POSIX, &[t("")], t(""));
        ok("initcap", POSIX, &[t("abc")], t("Abc"));
        ok("initcap", POSIX, &[t("ABC")], t("Abc"));
        ok("initcap", POSIX, &[t("Hello World")], t("Hello World"));
        ok("initcap", POSIX, &[t("hELLO wORLD")], t("Hello World"));
        ok("initcap", POSIX, &[t("éTÉ")], t("éTÉ"));
        ok("initcap", POSIX, &[t("À la carte")], t("À La Carte"));
        ok("initcap", POSIX, &[t("straße")], t("StraßE"));
        ok("casefold", POSIX, &[t("")], t(""));
        ok("casefold", POSIX, &[t("abc")], t("abc"));
        ok("casefold", POSIX, &[t("ABC")], t("abc"));
        ok("casefold", POSIX, &[t("Hello World")], t("hello world"));
        ok("casefold", POSIX, &[t("hELLO wORLD")], t("hello world"));
        ok("casefold", POSIX, &[t("éTÉ")], t("étÉ"));
        ok("casefold", POSIX, &[t("À la carte")], t("À la carte"));
        ok("casefold", POSIX, &[t("straße")], t("straße"));
        ok("lower", UCS_BASIC, &[t("")], t(""));
        ok("lower", UCS_BASIC, &[t("abc")], t("abc"));
        ok("lower", UCS_BASIC, &[t("ABC")], t("abc"));
        ok("lower", UCS_BASIC, &[t("Hello World")], t("hello world"));
        ok("lower", UCS_BASIC, &[t("hELLO wORLD")], t("hello world"));
        ok("lower", UCS_BASIC, &[t("éTÉ")], t("étÉ"));
        ok("lower", UCS_BASIC, &[t("À la carte")], t("À la carte"));
        ok("lower", UCS_BASIC, &[t("straße")], t("straße"));
        ok("upper", UCS_BASIC, &[t("")], t(""));
        ok("upper", UCS_BASIC, &[t("abc")], t("ABC"));
        ok("upper", UCS_BASIC, &[t("ABC")], t("ABC"));
        ok("upper", UCS_BASIC, &[t("Hello World")], t("HELLO WORLD"));
        ok("upper", UCS_BASIC, &[t("hELLO wORLD")], t("HELLO WORLD"));
        ok("upper", UCS_BASIC, &[t("éTÉ")], t("éTÉ"));
        ok("upper", UCS_BASIC, &[t("À la carte")], t("À LA CARTE"));
        ok("upper", UCS_BASIC, &[t("straße")], t("STRAßE"));
        ok("initcap", UCS_BASIC, &[t("")], t(""));
        ok("initcap", UCS_BASIC, &[t("abc")], t("Abc"));
        ok("initcap", UCS_BASIC, &[t("ABC")], t("Abc"));
        ok("initcap", UCS_BASIC, &[t("Hello World")], t("Hello World"));
        ok("initcap", UCS_BASIC, &[t("hELLO wORLD")], t("Hello World"));
        ok("initcap", UCS_BASIC, &[t("éTÉ")], t("éTÉ"));
        ok("initcap", UCS_BASIC, &[t("À la carte")], t("À La Carte"));
        ok("initcap", UCS_BASIC, &[t("straße")], t("StraßE"));
        ok("casefold", UCS_BASIC, &[t("")], t(""));
        ok("casefold", UCS_BASIC, &[t("abc")], t("abc"));
        ok("casefold", UCS_BASIC, &[t("ABC")], t("abc"));
        ok("casefold", UCS_BASIC, &[t("Hello World")], t("hello world"));
        ok("casefold", UCS_BASIC, &[t("hELLO wORLD")], t("hello world"));
        ok("casefold", UCS_BASIC, &[t("éTÉ")], t("étÉ"));
        ok("casefold", UCS_BASIC, &[t("À la carte")], t("À la carte"));
        ok("casefold", UCS_BASIC, &[t("straße")], t("straße"));
        ok("lower", PG_C_UTF8, &[t("")], t(""));
        ok("lower", PG_C_UTF8, &[t("abc")], t("abc"));
        ok("lower", PG_C_UTF8, &[t("ABC")], t("abc"));
        ok("lower", PG_C_UTF8, &[t("Hello World")], t("hello world"));
        ok("lower", PG_C_UTF8, &[t("hELLO wORLD")], t("hello world"));
        ok("lower", PG_C_UTF8, &[t("éTÉ")], t("été"));
        ok("lower", PG_C_UTF8, &[t("À la carte")], t("à la carte"));
        ok("lower", PG_C_UTF8, &[t("straße")], t("straße"));
        ok("lower", PG_C_UTF8, &[t("STRASSE")], t("strasse"));
        ok("lower", PG_C_UTF8, &[t("ǅ")], t("ǆ"));
        ok("lower", PG_C_UTF8, &[t("İstanbul")], t("istanbul"));
        ok("lower", PG_C_UTF8, &[t("i\u{307}")], t("i\u{307}"));
        ok("lower", PG_C_UTF8, &[t("ΣΑΣ")], t("σασ"));
        ok("lower", PG_C_UTF8, &[t("σας")], t("σας"));
        ok("lower", PG_C_UTF8, &[t("o'neil mc-donald")], t("o'neil mc-donald"));
        ok("lower", PG_C_UTF8, &[t("foo_bar 123abc x1y")], t("foo_bar 123abc x1y"));
        ok("lower", PG_C_UTF8, &[t("\u{fb01}sh")], t("\u{fb01}sh"));
        ok("lower", PG_C_UTF8, &[t("ẞ")], t("ß"));
        ok("lower", PG_C_UTF8, &[t("a\u{308}b")], t("a\u{308}b"));
        ok("lower", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("lower", PG_C_UTF8, &[t("\u{10400}\u{10428}")], t("\u{10428}\u{10428}"));
        ok("lower", PG_C_UTF8, &[t("ŉ")], t("ŉ"));
        ok("lower", PG_C_UTF8, &[t("1st 2ND")], t("1st 2nd"));
        ok("lower", PG_C_UTF8, &[t("tab\tsep\nline")], t("tab\tsep\nline"));
        ok("lower", PG_C_UTF8, &[t("µ")], t("µ"));
        ok("lower", PG_C_UTF8, &[t("\u{212a}")], t("k"));
        ok("lower", PG_C_UTF8, &[t("ßß")], t("ßß"));
        ok("lower", PG_C_UTF8, &[t("x\u{345}")], t("x\u{345}"));
        ok("lower", PG_C_UTF8, &[t("ᾈ")], t("ᾀ"));
        ok("lower", PG_C_UTF8, &[t("Σ")], t("σ"));
        ok("lower", PG_C_UTF8, &[t("aΣ")], t("aσ"));
        ok("lower", PG_C_UTF8, &[t("Σa")], t("σa"));
        ok("lower", PG_C_UTF8, &[t("aΣ b")], t("aσ b"));
        ok("lower", PG_C_UTF8, &[t("a.Σ")], t("a.σ"));
        ok("lower", PG_C_UTF8, &[t("ΐ")], t("ΐ"));
        ok("lower", PG_C_UTF8, &[t("ÿ")], t("ÿ"));
        ok("lower", PG_C_UTF8, &[t("Ÿ")], t("ÿ"));
        ok("lower", PG_C_UTF8, &[t("ʼn")], t("ʼn"));
        ok("upper", PG_C_UTF8, &[t("")], t(""));
        ok("upper", PG_C_UTF8, &[t("abc")], t("ABC"));
        ok("upper", PG_C_UTF8, &[t("ABC")], t("ABC"));
        ok("upper", PG_C_UTF8, &[t("Hello World")], t("HELLO WORLD"));
        ok("upper", PG_C_UTF8, &[t("hELLO wORLD")], t("HELLO WORLD"));
        ok("upper", PG_C_UTF8, &[t("éTÉ")], t("ÉTÉ"));
        ok("upper", PG_C_UTF8, &[t("À la carte")], t("À LA CARTE"));
        ok("upper", PG_C_UTF8, &[t("straße")], t("STRAßE"));
        ok("upper", PG_C_UTF8, &[t("STRASSE")], t("STRASSE"));
        ok("upper", PG_C_UTF8, &[t("ǅ")], t("Ǆ"));
        ok("upper", PG_C_UTF8, &[t("İstanbul")], t("İSTANBUL"));
        ok("upper", PG_C_UTF8, &[t("i\u{307}")], t("I\u{307}"));
        ok("upper", PG_C_UTF8, &[t("ΣΑΣ")], t("ΣΑΣ"));
        ok("upper", PG_C_UTF8, &[t("σας")], t("ΣΑΣ"));
        ok("upper", PG_C_UTF8, &[t("o'neil mc-donald")], t("O'NEIL MC-DONALD"));
        ok("upper", PG_C_UTF8, &[t("foo_bar 123abc x1y")], t("FOO_BAR 123ABC X1Y"));
        ok("upper", PG_C_UTF8, &[t("\u{fb01}sh")], t("\u{fb01}SH"));
        ok("upper", PG_C_UTF8, &[t("ẞ")], t("ẞ"));
        ok("upper", PG_C_UTF8, &[t("a\u{308}b")], t("A\u{308}B"));
        ok("upper", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("upper", PG_C_UTF8, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10400}"));
        ok("upper", PG_C_UTF8, &[t("ŉ")], t("ŉ"));
        ok("upper", PG_C_UTF8, &[t("1st 2ND")], t("1ST 2ND"));
        ok("upper", PG_C_UTF8, &[t("tab\tsep\nline")], t("TAB\tSEP\nLINE"));
        ok("upper", PG_C_UTF8, &[t("µ")], t("Μ"));
        ok("upper", PG_C_UTF8, &[t("\u{212a}")], t("\u{212a}"));
        ok("upper", PG_C_UTF8, &[t("ßß")], t("ßß"));
        ok("upper", PG_C_UTF8, &[t("x\u{345}")], t("XΙ"));
        ok("upper", PG_C_UTF8, &[t("ᾈ")], t("ᾈ"));
        ok("upper", PG_C_UTF8, &[t("Σ")], t("Σ"));
        ok("upper", PG_C_UTF8, &[t("aΣ")], t("AΣ"));
        ok("upper", PG_C_UTF8, &[t("Σa")], t("ΣA"));
        ok("upper", PG_C_UTF8, &[t("aΣ b")], t("AΣ B"));
        ok("upper", PG_C_UTF8, &[t("a.Σ")], t("A.Σ"));
        ok("upper", PG_C_UTF8, &[t("ΐ")], t("ΐ"));
        ok("upper", PG_C_UTF8, &[t("ÿ")], t("Ÿ"));
        ok("upper", PG_C_UTF8, &[t("Ÿ")], t("Ÿ"));
        ok("upper", PG_C_UTF8, &[t("ʼn")], t("ʼN"));
        ok("initcap", PG_C_UTF8, &[t("")], t(""));
        ok("initcap", PG_C_UTF8, &[t("abc")], t("Abc"));
        ok("initcap", PG_C_UTF8, &[t("ABC")], t("Abc"));
        ok("initcap", PG_C_UTF8, &[t("Hello World")], t("Hello World"));
        ok("initcap", PG_C_UTF8, &[t("hELLO wORLD")], t("Hello World"));
        ok("initcap", PG_C_UTF8, &[t("éTÉ")], t("Été"));
        ok("initcap", PG_C_UTF8, &[t("À la carte")], t("À La Carte"));
        ok("initcap", PG_C_UTF8, &[t("straße")], t("Straße"));
        ok("initcap", PG_C_UTF8, &[t("STRASSE")], t("Strasse"));
        ok("initcap", PG_C_UTF8, &[t("ǅ")], t("Ǆ"));
        ok("initcap", PG_C_UTF8, &[t("İstanbul")], t("İstanbul"));
        ok("initcap", PG_C_UTF8, &[t("i\u{307}")], t("I\u{307}"));
        ok("initcap", PG_C_UTF8, &[t("ΣΑΣ")], t("Σασ"));
        ok("initcap", PG_C_UTF8, &[t("σας")], t("Σας"));
        ok("initcap", PG_C_UTF8, &[t("o'neil mc-donald")], t("O'Neil Mc-Donald"));
        ok("initcap", PG_C_UTF8, &[t("foo_bar 123abc x1y")], t("Foo_Bar 123abc X1y"));
        ok("initcap", PG_C_UTF8, &[t("\u{fb01}sh")], t("\u{fb01}sh"));
        ok("initcap", PG_C_UTF8, &[t("ẞ")], t("ẞ"));
        ok("initcap", PG_C_UTF8, &[t("a\u{308}b")], t("A\u{308}B"));
        ok("initcap", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("initcap", PG_C_UTF8, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10428}"));
        ok("initcap", PG_C_UTF8, &[t("ŉ")], t("ŉ"));
        ok("initcap", PG_C_UTF8, &[t("1st 2ND")], t("1st 2nd"));
        ok("initcap", PG_C_UTF8, &[t("tab\tsep\nline")], t("Tab\tSep\nLine"));
        ok("initcap", PG_C_UTF8, &[t("µ")], t("Μ"));
        ok("initcap", PG_C_UTF8, &[t("\u{212a}")], t("\u{212a}"));
        ok("initcap", PG_C_UTF8, &[t("ßß")], t("ßß"));
        ok("initcap", PG_C_UTF8, &[t("x\u{345}")], t("X\u{345}"));
        ok("initcap", PG_C_UTF8, &[t("ᾈ")], t("ᾈ"));
        ok("initcap", PG_C_UTF8, &[t("Σ")], t("Σ"));
        ok("initcap", PG_C_UTF8, &[t("aΣ")], t("Aσ"));
        ok("initcap", PG_C_UTF8, &[t("Σa")], t("Σa"));
        ok("initcap", PG_C_UTF8, &[t("aΣ b")], t("Aσ B"));
        ok("initcap", PG_C_UTF8, &[t("a.Σ")], t("A.Σ"));
        ok("initcap", PG_C_UTF8, &[t("ΐ")], t("ΐ"));
        ok("initcap", PG_C_UTF8, &[t("ÿ")], t("Ÿ"));
        ok("initcap", PG_C_UTF8, &[t("Ÿ")], t("Ÿ"));
        ok("initcap", PG_C_UTF8, &[t("ʼn")], t("ʼn"));
        ok("casefold", PG_C_UTF8, &[t("")], t(""));
        ok("casefold", PG_C_UTF8, &[t("abc")], t("abc"));
        ok("casefold", PG_C_UTF8, &[t("ABC")], t("abc"));
        ok("casefold", PG_C_UTF8, &[t("Hello World")], t("hello world"));
        ok("casefold", PG_C_UTF8, &[t("hELLO wORLD")], t("hello world"));
        ok("casefold", PG_C_UTF8, &[t("éTÉ")], t("été"));
        ok("casefold", PG_C_UTF8, &[t("À la carte")], t("à la carte"));
        ok("casefold", PG_C_UTF8, &[t("straße")], t("straße"));
        ok("casefold", PG_C_UTF8, &[t("STRASSE")], t("strasse"));
        ok("casefold", PG_C_UTF8, &[t("ǅ")], t("ǆ"));
        ok("casefold", PG_C_UTF8, &[t("İstanbul")], t("İstanbul"));
        ok("casefold", PG_C_UTF8, &[t("i\u{307}")], t("i\u{307}"));
        ok("casefold", PG_C_UTF8, &[t("ΣΑΣ")], t("σασ"));
        ok("casefold", PG_C_UTF8, &[t("σας")], t("σασ"));
        ok("casefold", PG_C_UTF8, &[t("o'neil mc-donald")], t("o'neil mc-donald"));
        ok("casefold", PG_C_UTF8, &[t("foo_bar 123abc x1y")], t("foo_bar 123abc x1y"));
        ok("casefold", PG_C_UTF8, &[t("\u{fb01}sh")], t("\u{fb01}sh"));
        ok("casefold", PG_C_UTF8, &[t("ẞ")], t("ß"));
        ok("casefold", PG_C_UTF8, &[t("a\u{308}b")], t("a\u{308}b"));
        ok("casefold", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("casefold", PG_C_UTF8, &[t("\u{10400}\u{10428}")], t("\u{10428}\u{10428}"));
        ok("casefold", PG_C_UTF8, &[t("ŉ")], t("ŉ"));
        ok("casefold", PG_C_UTF8, &[t("1st 2ND")], t("1st 2nd"));
        ok("casefold", PG_C_UTF8, &[t("tab\tsep\nline")], t("tab\tsep\nline"));
        ok("casefold", PG_C_UTF8, &[t("µ")], t("μ"));
        ok("casefold", PG_C_UTF8, &[t("\u{212a}")], t("k"));
        ok("casefold", PG_C_UTF8, &[t("ßß")], t("ßß"));
        ok("casefold", PG_C_UTF8, &[t("x\u{345}")], t("xι"));
        ok("casefold", PG_C_UTF8, &[t("ᾈ")], t("ᾀ"));
        ok("casefold", PG_C_UTF8, &[t("Σ")], t("σ"));
        ok("casefold", PG_C_UTF8, &[t("aΣ")], t("aσ"));
        ok("casefold", PG_C_UTF8, &[t("Σa")], t("σa"));
        ok("casefold", PG_C_UTF8, &[t("aΣ b")], t("aσ b"));
        ok("casefold", PG_C_UTF8, &[t("a.Σ")], t("a.σ"));
        ok("casefold", PG_C_UTF8, &[t("ΐ")], t("ΐ"));
        ok("casefold", PG_C_UTF8, &[t("ÿ")], t("ÿ"));
        ok("casefold", PG_C_UTF8, &[t("Ÿ")], t("ÿ"));
        ok("casefold", PG_C_UTF8, &[t("ʼn")], t("ʼn"));
        ok("lower", PG_UNICODE_FAST, &[t("")], t(""));
        ok("lower", PG_UNICODE_FAST, &[t("abc")], t("abc"));
        ok("lower", PG_UNICODE_FAST, &[t("ABC")], t("abc"));
        ok("lower", PG_UNICODE_FAST, &[t("Hello World")], t("hello world"));
        ok("lower", PG_UNICODE_FAST, &[t("hELLO wORLD")], t("hello world"));
        ok("lower", PG_UNICODE_FAST, &[t("éTÉ")], t("été"));
        ok("lower", PG_UNICODE_FAST, &[t("À la carte")], t("à la carte"));
        ok("lower", PG_UNICODE_FAST, &[t("straße")], t("straße"));
        ok("lower", PG_UNICODE_FAST, &[t("STRASSE")], t("strasse"));
        ok("lower", PG_UNICODE_FAST, &[t("ǅ")], t("ǆ"));
        ok("lower", PG_UNICODE_FAST, &[t("İstanbul")], t("i\u{307}stanbul"));
        ok("lower", PG_UNICODE_FAST, &[t("i\u{307}")], t("i\u{307}"));
        ok("lower", PG_UNICODE_FAST, &[t("ΣΑΣ")], t("σας"));
        ok("lower", PG_UNICODE_FAST, &[t("σας")], t("σας"));
        ok("lower", PG_UNICODE_FAST, &[t("o'neil mc-donald")], t("o'neil mc-donald"));
        ok("lower", PG_UNICODE_FAST, &[t("foo_bar 123abc x1y")], t("foo_bar 123abc x1y"));
        ok("lower", PG_UNICODE_FAST, &[t("\u{fb01}sh")], t("\u{fb01}sh"));
        ok("lower", PG_UNICODE_FAST, &[t("ẞ")], t("ß"));
        ok("lower", PG_UNICODE_FAST, &[t("a\u{308}b")], t("a\u{308}b"));
        ok("lower", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("lower", PG_UNICODE_FAST, &[t("\u{10400}\u{10428}")], t("\u{10428}\u{10428}"));
        ok("lower", PG_UNICODE_FAST, &[t("ŉ")], t("ŉ"));
        ok("lower", PG_UNICODE_FAST, &[t("1st 2ND")], t("1st 2nd"));
        ok("lower", PG_UNICODE_FAST, &[t("tab\tsep\nline")], t("tab\tsep\nline"));
        ok("lower", PG_UNICODE_FAST, &[t("µ")], t("µ"));
        ok("lower", PG_UNICODE_FAST, &[t("\u{212a}")], t("k"));
        ok("lower", PG_UNICODE_FAST, &[t("ßß")], t("ßß"));
        ok("lower", PG_UNICODE_FAST, &[t("x\u{345}")], t("x\u{345}"));
        ok("lower", PG_UNICODE_FAST, &[t("ᾈ")], t("ᾀ"));
        ok("lower", PG_UNICODE_FAST, &[t("Σ")], t("σ"));
        ok("lower", PG_UNICODE_FAST, &[t("aΣ")], t("aς"));
        ok("lower", PG_UNICODE_FAST, &[t("Σa")], t("σa"));
        ok("lower", PG_UNICODE_FAST, &[t("aΣ b")], t("aς b"));
        ok("lower", PG_UNICODE_FAST, &[t("a.Σ")], t("a.ς"));
        ok("lower", PG_UNICODE_FAST, &[t("ΐ")], t("ΐ"));
        ok("lower", PG_UNICODE_FAST, &[t("ÿ")], t("ÿ"));
        ok("lower", PG_UNICODE_FAST, &[t("Ÿ")], t("ÿ"));
        ok("lower", PG_UNICODE_FAST, &[t("ʼn")], t("ʼn"));
        ok("upper", PG_UNICODE_FAST, &[t("")], t(""));
        ok("upper", PG_UNICODE_FAST, &[t("abc")], t("ABC"));
        ok("upper", PG_UNICODE_FAST, &[t("ABC")], t("ABC"));
        ok("upper", PG_UNICODE_FAST, &[t("Hello World")], t("HELLO WORLD"));
        ok("upper", PG_UNICODE_FAST, &[t("hELLO wORLD")], t("HELLO WORLD"));
        ok("upper", PG_UNICODE_FAST, &[t("éTÉ")], t("ÉTÉ"));
        ok("upper", PG_UNICODE_FAST, &[t("À la carte")], t("À LA CARTE"));
        ok("upper", PG_UNICODE_FAST, &[t("straße")], t("STRASSE"));
        ok("upper", PG_UNICODE_FAST, &[t("STRASSE")], t("STRASSE"));
        ok("upper", PG_UNICODE_FAST, &[t("ǅ")], t("Ǆ"));
        ok("upper", PG_UNICODE_FAST, &[t("İstanbul")], t("İSTANBUL"));
        ok("upper", PG_UNICODE_FAST, &[t("i\u{307}")], t("I\u{307}"));
        ok("upper", PG_UNICODE_FAST, &[t("ΣΑΣ")], t("ΣΑΣ"));
        ok("upper", PG_UNICODE_FAST, &[t("σας")], t("ΣΑΣ"));
        ok("upper", PG_UNICODE_FAST, &[t("o'neil mc-donald")], t("O'NEIL MC-DONALD"));
        ok("upper", PG_UNICODE_FAST, &[t("foo_bar 123abc x1y")], t("FOO_BAR 123ABC X1Y"));
        ok("upper", PG_UNICODE_FAST, &[t("\u{fb01}sh")], t("FISH"));
        ok("upper", PG_UNICODE_FAST, &[t("ẞ")], t("ẞ"));
        ok("upper", PG_UNICODE_FAST, &[t("a\u{308}b")], t("A\u{308}B"));
        ok("upper", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("upper", PG_UNICODE_FAST, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10400}"));
        ok("upper", PG_UNICODE_FAST, &[t("ŉ")], t("ʼN"));
        ok("upper", PG_UNICODE_FAST, &[t("1st 2ND")], t("1ST 2ND"));
        ok("upper", PG_UNICODE_FAST, &[t("tab\tsep\nline")], t("TAB\tSEP\nLINE"));
        ok("upper", PG_UNICODE_FAST, &[t("µ")], t("Μ"));
        ok("upper", PG_UNICODE_FAST, &[t("\u{212a}")], t("\u{212a}"));
        ok("upper", PG_UNICODE_FAST, &[t("ßß")], t("SSSS"));
        ok("upper", PG_UNICODE_FAST, &[t("x\u{345}")], t("XΙ"));
        ok("upper", PG_UNICODE_FAST, &[t("ᾈ")], t("ἈΙ"));
        ok("upper", PG_UNICODE_FAST, &[t("Σ")], t("Σ"));
        ok("upper", PG_UNICODE_FAST, &[t("aΣ")], t("AΣ"));
        ok("upper", PG_UNICODE_FAST, &[t("Σa")], t("ΣA"));
        ok("upper", PG_UNICODE_FAST, &[t("aΣ b")], t("AΣ B"));
        ok("upper", PG_UNICODE_FAST, &[t("a.Σ")], t("A.Σ"));
        ok("upper", PG_UNICODE_FAST, &[t("ΐ")], t("Ι\u{308}\u{301}"));
        ok("upper", PG_UNICODE_FAST, &[t("ÿ")], t("Ÿ"));
        ok("upper", PG_UNICODE_FAST, &[t("Ÿ")], t("Ÿ"));
        ok("upper", PG_UNICODE_FAST, &[t("ʼn")], t("ʼN"));
        ok("initcap", PG_UNICODE_FAST, &[t("")], t(""));
        ok("initcap", PG_UNICODE_FAST, &[t("abc")], t("Abc"));
        ok("initcap", PG_UNICODE_FAST, &[t("ABC")], t("Abc"));
        ok("initcap", PG_UNICODE_FAST, &[t("Hello World")], t("Hello World"));
        ok("initcap", PG_UNICODE_FAST, &[t("hELLO wORLD")], t("Hello World"));
        ok("initcap", PG_UNICODE_FAST, &[t("éTÉ")], t("Été"));
        ok("initcap", PG_UNICODE_FAST, &[t("À la carte")], t("À La Carte"));
        ok("initcap", PG_UNICODE_FAST, &[t("straße")], t("Straße"));
        ok("initcap", PG_UNICODE_FAST, &[t("STRASSE")], t("Strasse"));
        ok("initcap", PG_UNICODE_FAST, &[t("ǅ")], t("ǅ"));
        ok("initcap", PG_UNICODE_FAST, &[t("İstanbul")], t("İstanbul"));
        ok("initcap", PG_UNICODE_FAST, &[t("i\u{307}")], t("I\u{307}"));
        ok("initcap", PG_UNICODE_FAST, &[t("ΣΑΣ")], t("Σας"));
        ok("initcap", PG_UNICODE_FAST, &[t("σας")], t("Σας"));
        ok("initcap", PG_UNICODE_FAST, &[t("o'neil mc-donald")], t("O'Neil Mc-Donald"));
        ok("initcap", PG_UNICODE_FAST, &[t("foo_bar 123abc x1y")], t("Foo_Bar 123abc X1y"));
        ok("initcap", PG_UNICODE_FAST, &[t("\u{fb01}sh")], t("Fish"));
        ok("initcap", PG_UNICODE_FAST, &[t("ẞ")], t("ẞ"));
        ok("initcap", PG_UNICODE_FAST, &[t("a\u{308}b")], t("A\u{308}B"));
        ok("initcap", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("initcap", PG_UNICODE_FAST, &[t("\u{10400}\u{10428}")], t("\u{10400}\u{10428}"));
        ok("initcap", PG_UNICODE_FAST, &[t("ŉ")], t("ʼN"));
        ok("initcap", PG_UNICODE_FAST, &[t("1st 2ND")], t("1st 2nd"));
        ok("initcap", PG_UNICODE_FAST, &[t("tab\tsep\nline")], t("Tab\tSep\nLine"));
        ok("initcap", PG_UNICODE_FAST, &[t("µ")], t("Μ"));
        ok("initcap", PG_UNICODE_FAST, &[t("\u{212a}")], t("\u{212a}"));
        ok("initcap", PG_UNICODE_FAST, &[t("ßß")], t("Ssß"));
        ok("initcap", PG_UNICODE_FAST, &[t("x\u{345}")], t("X\u{345}"));
        ok("initcap", PG_UNICODE_FAST, &[t("ᾈ")], t("ᾈ"));
        ok("initcap", PG_UNICODE_FAST, &[t("Σ")], t("Σ"));
        ok("initcap", PG_UNICODE_FAST, &[t("aΣ")], t("Aς"));
        ok("initcap", PG_UNICODE_FAST, &[t("Σa")], t("Σa"));
        ok("initcap", PG_UNICODE_FAST, &[t("aΣ b")], t("Aς B"));
        ok("initcap", PG_UNICODE_FAST, &[t("a.Σ")], t("A.Σ"));
        ok("initcap", PG_UNICODE_FAST, &[t("ΐ")], t("Ι\u{308}\u{301}"));
        ok("initcap", PG_UNICODE_FAST, &[t("ÿ")], t("Ÿ"));
        ok("initcap", PG_UNICODE_FAST, &[t("Ÿ")], t("Ÿ"));
        ok("initcap", PG_UNICODE_FAST, &[t("ʼn")], t("ʼn"));
        ok("casefold", PG_UNICODE_FAST, &[t("")], t(""));
        ok("casefold", PG_UNICODE_FAST, &[t("abc")], t("abc"));
        ok("casefold", PG_UNICODE_FAST, &[t("ABC")], t("abc"));
        ok("casefold", PG_UNICODE_FAST, &[t("Hello World")], t("hello world"));
        ok("casefold", PG_UNICODE_FAST, &[t("hELLO wORLD")], t("hello world"));
        ok("casefold", PG_UNICODE_FAST, &[t("éTÉ")], t("été"));
        ok("casefold", PG_UNICODE_FAST, &[t("À la carte")], t("à la carte"));
        ok("casefold", PG_UNICODE_FAST, &[t("straße")], t("strasse"));
        ok("casefold", PG_UNICODE_FAST, &[t("STRASSE")], t("strasse"));
        ok("casefold", PG_UNICODE_FAST, &[t("ǅ")], t("ǆ"));
        ok("casefold", PG_UNICODE_FAST, &[t("İstanbul")], t("i\u{307}stanbul"));
        ok("casefold", PG_UNICODE_FAST, &[t("i\u{307}")], t("i\u{307}"));
        ok("casefold", PG_UNICODE_FAST, &[t("ΣΑΣ")], t("σασ"));
        ok("casefold", PG_UNICODE_FAST, &[t("σας")], t("σασ"));
        ok("casefold", PG_UNICODE_FAST, &[t("o'neil mc-donald")], t("o'neil mc-donald"));
        ok("casefold", PG_UNICODE_FAST, &[t("foo_bar 123abc x1y")], t("foo_bar 123abc x1y"));
        ok("casefold", PG_UNICODE_FAST, &[t("\u{fb01}sh")], t("fish"));
        ok("casefold", PG_UNICODE_FAST, &[t("ẞ")], t("ss"));
        ok("casefold", PG_UNICODE_FAST, &[t("a\u{308}b")], t("a\u{308}b"));
        ok("casefold", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}"));
        ok("casefold", PG_UNICODE_FAST, &[t("\u{10400}\u{10428}")], t("\u{10428}\u{10428}"));
        ok("casefold", PG_UNICODE_FAST, &[t("ŉ")], t("ʼn"));
        ok("casefold", PG_UNICODE_FAST, &[t("1st 2ND")], t("1st 2nd"));
        ok("casefold", PG_UNICODE_FAST, &[t("tab\tsep\nline")], t("tab\tsep\nline"));
        ok("casefold", PG_UNICODE_FAST, &[t("µ")], t("μ"));
        ok("casefold", PG_UNICODE_FAST, &[t("\u{212a}")], t("k"));
        ok("casefold", PG_UNICODE_FAST, &[t("ßß")], t("ssss"));
        ok("casefold", PG_UNICODE_FAST, &[t("x\u{345}")], t("xι"));
        ok("casefold", PG_UNICODE_FAST, &[t("ᾈ")], t("ἀι"));
        ok("casefold", PG_UNICODE_FAST, &[t("Σ")], t("σ"));
        ok("casefold", PG_UNICODE_FAST, &[t("aΣ")], t("aσ"));
        ok("casefold", PG_UNICODE_FAST, &[t("Σa")], t("σa"));
        ok("casefold", PG_UNICODE_FAST, &[t("aΣ b")], t("aσ b"));
        ok("casefold", PG_UNICODE_FAST, &[t("a.Σ")], t("a.σ"));
        ok("casefold", PG_UNICODE_FAST, &[t("ΐ")], t("ι\u{308}\u{301}"));
        ok("casefold", PG_UNICODE_FAST, &[t("ÿ")], t("ÿ"));
        ok("casefold", PG_UNICODE_FAST, &[t("Ÿ")], t("ÿ"));
        ok("casefold", PG_UNICODE_FAST, &[t("ʼn")], t("ʼn"));
    }

    #[test]
    #[rustfmt::skip]
    fn pad_and_trim() {
        ok("lpad", DEFAULT, &[t("abc"), i(0), t("xy")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(1), t("xy")], t("a"));
        ok("lpad", DEFAULT, &[t("abc"), i(2), t("xy")], t("ab"));
        ok("lpad", DEFAULT, &[t("abc"), i(3), t("xy")], t("abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(4), t("xy")], t("xabc"));
        ok("lpad", DEFAULT, &[t("abc"), i(5), t("xy")], t("xyabc"));
        ok("lpad", DEFAULT, &[t("abc"), i(8), t("xy")], t("xyxyxabc"));
        ok("lpad", DEFAULT, &[t("abc"), i(20), t("xy")], t("xyxyxyxyxyxyxyxyxabc"));
        ok("lpad", DEFAULT, &[t("abc"), i(-1), t("xy")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(-2147483648), t("xy")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(0), t("")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(1), t("")], t("a"));
        ok("lpad", DEFAULT, &[t("abc"), i(2), t("")], t("ab"));
        ok("lpad", DEFAULT, &[t("abc"), i(3), t("")], t("abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(4), t("")], t("abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(5), t("")], t("abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(8), t("")], t("abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(20), t("")], t("abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(-1), t("")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(-2147483648), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(0), t("xy")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(1), t("xy")], t("x"));
        ok("lpad", DEFAULT, &[t(""), i(2), t("xy")], t("xy"));
        ok("lpad", DEFAULT, &[t(""), i(3), t("xy")], t("xyx"));
        ok("lpad", DEFAULT, &[t(""), i(4), t("xy")], t("xyxy"));
        ok("lpad", DEFAULT, &[t(""), i(5), t("xy")], t("xyxyx"));
        ok("lpad", DEFAULT, &[t(""), i(8), t("xy")], t("xyxyxyxy"));
        ok("lpad", DEFAULT, &[t(""), i(20), t("xy")], t("xyxyxyxyxyxyxyxyxyxy"));
        ok("lpad", DEFAULT, &[t(""), i(-1), t("xy")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(-2147483648), t("xy")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(0), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(1), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(2), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(3), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(4), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(5), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(8), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(20), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(-1), t("")], t(""));
        ok("lpad", DEFAULT, &[t(""), i(-2147483648), t("")], t(""));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(0), t("\u{65e5}\u{672c}\u{8a9e}")], t(""));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(1), t("\u{65e5}\u{672c}\u{8a9e}")], t("h"));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(2), t("\u{65e5}\u{672c}\u{8a9e}")], t("hé"));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(3), t("\u{65e5}\u{672c}\u{8a9e}")], t("hél"));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(4), t("\u{65e5}\u{672c}\u{8a9e}")], t("héll"));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(5), t("\u{65e5}\u{672c}\u{8a9e}")], t("héllo"));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(8), t("\u{65e5}\u{672c}\u{8a9e}")], t("héllo wö"));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(20), t("\u{65e5}\u{672c}\u{8a9e}")], t("\u{65e5}\u{672c}\u{8a9e}\u{65e5}\u{672c}\u{8a9e}\u{65e5}\u{672c}\u{8a9e}héllo wörld"));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(-1), t("\u{65e5}\u{672c}\u{8a9e}")], t(""));
        ok("lpad", DEFAULT, &[t("héllo wörld"), i(-2147483648), t("\u{65e5}\u{672c}\u{8a9e}")], t(""));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(0), t("\u{1f600}")], t(""));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(1), t("\u{1f600}")], t("a"));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(2), t("\u{1f600}")], t("a\u{1f600}"));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(3), t("\u{1f600}")], t("a\u{1f600}b"));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(4), t("\u{1f600}")], t("\u{1f600}a\u{1f600}b"));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(5), t("\u{1f600}")], t("\u{1f600}\u{1f600}a\u{1f600}b"));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(8), t("\u{1f600}")], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}a\u{1f600}b"));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(20), t("\u{1f600}")], t("\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}a\u{1f600}b"));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(-1), t("\u{1f600}")], t(""));
        ok("lpad", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648), t("\u{1f600}")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(0), t(" ")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(1), t(" ")], t("a"));
        ok("lpad", DEFAULT, &[t("abc"), i(2), t(" ")], t("ab"));
        ok("lpad", DEFAULT, &[t("abc"), i(3), t(" ")], t("abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(4), t(" ")], t(" abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(5), t(" ")], t("  abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(8), t(" ")], t("     abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(20), t(" ")], t("                 abc"));
        ok("lpad", DEFAULT, &[t("abc"), i(-1), t(" ")], t(""));
        ok("lpad", DEFAULT, &[t("abc"), i(-2147483648), t(" ")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(0), t("xy")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(1), t("xy")], t("a"));
        ok("rpad", DEFAULT, &[t("abc"), i(2), t("xy")], t("ab"));
        ok("rpad", DEFAULT, &[t("abc"), i(3), t("xy")], t("abc"));
        ok("rpad", DEFAULT, &[t("abc"), i(4), t("xy")], t("abcx"));
        ok("rpad", DEFAULT, &[t("abc"), i(5), t("xy")], t("abcxy"));
        ok("rpad", DEFAULT, &[t("abc"), i(8), t("xy")], t("abcxyxyx"));
        ok("rpad", DEFAULT, &[t("abc"), i(20), t("xy")], t("abcxyxyxyxyxyxyxyxyx"));
        ok("rpad", DEFAULT, &[t("abc"), i(-1), t("xy")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(-2147483648), t("xy")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(0), t("")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(1), t("")], t("a"));
        ok("rpad", DEFAULT, &[t("abc"), i(2), t("")], t("ab"));
        ok("rpad", DEFAULT, &[t("abc"), i(3), t("")], t("abc"));
        ok("rpad", DEFAULT, &[t("abc"), i(4), t("")], t("abc"));
        ok("rpad", DEFAULT, &[t("abc"), i(5), t("")], t("abc"));
        ok("rpad", DEFAULT, &[t("abc"), i(8), t("")], t("abc"));
        ok("rpad", DEFAULT, &[t("abc"), i(20), t("")], t("abc"));
        ok("rpad", DEFAULT, &[t("abc"), i(-1), t("")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(-2147483648), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(0), t("xy")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(1), t("xy")], t("x"));
        ok("rpad", DEFAULT, &[t(""), i(2), t("xy")], t("xy"));
        ok("rpad", DEFAULT, &[t(""), i(3), t("xy")], t("xyx"));
        ok("rpad", DEFAULT, &[t(""), i(4), t("xy")], t("xyxy"));
        ok("rpad", DEFAULT, &[t(""), i(5), t("xy")], t("xyxyx"));
        ok("rpad", DEFAULT, &[t(""), i(8), t("xy")], t("xyxyxyxy"));
        ok("rpad", DEFAULT, &[t(""), i(20), t("xy")], t("xyxyxyxyxyxyxyxyxyxy"));
        ok("rpad", DEFAULT, &[t(""), i(-1), t("xy")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(-2147483648), t("xy")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(0), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(1), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(2), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(3), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(4), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(5), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(8), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(20), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(-1), t("")], t(""));
        ok("rpad", DEFAULT, &[t(""), i(-2147483648), t("")], t(""));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(0), t("\u{65e5}\u{672c}\u{8a9e}")], t(""));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(1), t("\u{65e5}\u{672c}\u{8a9e}")], t("h"));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(2), t("\u{65e5}\u{672c}\u{8a9e}")], t("hé"));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(3), t("\u{65e5}\u{672c}\u{8a9e}")], t("hél"));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(4), t("\u{65e5}\u{672c}\u{8a9e}")], t("héll"));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(5), t("\u{65e5}\u{672c}\u{8a9e}")], t("héllo"));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(8), t("\u{65e5}\u{672c}\u{8a9e}")], t("héllo wö"));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(20), t("\u{65e5}\u{672c}\u{8a9e}")], t("héllo wörld\u{65e5}\u{672c}\u{8a9e}\u{65e5}\u{672c}\u{8a9e}\u{65e5}\u{672c}\u{8a9e}"));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(-1), t("\u{65e5}\u{672c}\u{8a9e}")], t(""));
        ok("rpad", DEFAULT, &[t("héllo wörld"), i(-2147483648), t("\u{65e5}\u{672c}\u{8a9e}")], t(""));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(0), t("\u{1f600}")], t(""));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(1), t("\u{1f600}")], t("a"));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(2), t("\u{1f600}")], t("a\u{1f600}"));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(3), t("\u{1f600}")], t("a\u{1f600}b"));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(4), t("\u{1f600}")], t("a\u{1f600}b\u{1f600}"));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(5), t("\u{1f600}")], t("a\u{1f600}b\u{1f600}\u{1f600}"));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(8), t("\u{1f600}")], t("a\u{1f600}b\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(20), t("\u{1f600}")], t("a\u{1f600}b\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}\u{1f600}"));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(-1), t("\u{1f600}")], t(""));
        ok("rpad", DEFAULT, &[t("a\u{1f600}b"), i(-2147483648), t("\u{1f600}")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(0), t(" ")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(1), t(" ")], t("a"));
        ok("rpad", DEFAULT, &[t("abc"), i(2), t(" ")], t("ab"));
        ok("rpad", DEFAULT, &[t("abc"), i(3), t(" ")], t("abc"));
        ok("rpad", DEFAULT, &[t("abc"), i(4), t(" ")], t("abc "));
        ok("rpad", DEFAULT, &[t("abc"), i(5), t(" ")], t("abc  "));
        ok("rpad", DEFAULT, &[t("abc"), i(8), t(" ")], t("abc     "));
        ok("rpad", DEFAULT, &[t("abc"), i(20), t(" ")], t("abc                 "));
        ok("rpad", DEFAULT, &[t("abc"), i(-1), t(" ")], t(""));
        ok("rpad", DEFAULT, &[t("abc"), i(-2147483648), t(" ")], t(""));
        err("lpad", DEFAULT, &[t("abc"), i(2147483647), t("x")], "54000", "requested length too large");
        err("lpad", DEFAULT, &[t("abc"), i(268435455), t("x")], "54000", "requested length too large");
        ok("lpad", DEFAULT, &[t("abc"), i(2147483647), t("")], t("abc"));
        ok("lpad", DEFAULT, &[t(""), i(2147483647), t("")], t(""));
        err("lpad", DEFAULT, &[t(""), i(268435455), t("x")], "54000", "requested length too large");
        err("lpad", DEFAULT, &[t("abc"), i(1073741823), t("x")], "54000", "requested length too large");
        err("rpad", DEFAULT, &[t("abc"), i(2147483647), t("x")], "54000", "requested length too large");
        err("rpad", DEFAULT, &[t("abc"), i(268435455), t("x")], "54000", "requested length too large");
        ok("rpad", DEFAULT, &[t("abc"), i(2147483647), t("")], t("abc"));
        ok("rpad", DEFAULT, &[t(""), i(2147483647), t("")], t(""));
        err("rpad", DEFAULT, &[t(""), i(268435455), t("x")], "54000", "requested length too large");
        err("rpad", DEFAULT, &[t("abc"), i(1073741823), t("x")], "54000", "requested length too large");
        ok("btrim", DEFAULT, &[t("  abc  "), t(" ")], t("abc"));
        ok("btrim", DEFAULT, &[t("xxabcxx"), t("x")], t("abc"));
        ok("btrim", DEFAULT, &[t("xyabcyx"), t("xy")], t("abc"));
        ok("btrim", DEFAULT, &[t("abc"), t("")], t("abc"));
        ok("btrim", DEFAULT, &[t(""), t("x")], t(""));
        ok("btrim", DEFAULT, &[t(""), t("")], t(""));
        ok("btrim", DEFAULT, &[t("xxx"), t("x")], t(""));
        ok("btrim", DEFAULT, &[t("abc"), t("abc")], t(""));
        ok("btrim", DEFAULT, &[t("abc"), t("cba")], t(""));
        ok("btrim", DEFAULT, &[t("éaé"), t("é")], t("a"));
        ok("btrim", DEFAULT, &[t("éaé"), t("e")], t("éaé"));
        ok("btrim", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}\u{8a9e}")], t("\u{672c}"));
        ok("btrim", DEFAULT, &[t("a\u{1f600}b"), t("ab")], t("\u{1f600}"));
        ok("btrim", DEFAULT, &[t("aéb"), t("abÃ")], t("é"));
        ok("btrim", DEFAULT, &[t("\t abc \n"), t(" \t\n")], t("abc"));
        ok("btrim", DEFAULT, &[t("abcabc"), t("ab")], t("cabc"));
        ok("btrim", DEFAULT, &[t("aXa"), t("A")], t("aXa"));
        ok("ltrim", DEFAULT, &[t("  abc  "), t(" ")], t("abc  "));
        ok("ltrim", DEFAULT, &[t("xxabcxx"), t("x")], t("abcxx"));
        ok("ltrim", DEFAULT, &[t("xyabcyx"), t("xy")], t("abcyx"));
        ok("ltrim", DEFAULT, &[t("abc"), t("")], t("abc"));
        ok("ltrim", DEFAULT, &[t(""), t("x")], t(""));
        ok("ltrim", DEFAULT, &[t(""), t("")], t(""));
        ok("ltrim", DEFAULT, &[t("xxx"), t("x")], t(""));
        ok("ltrim", DEFAULT, &[t("abc"), t("abc")], t(""));
        ok("ltrim", DEFAULT, &[t("abc"), t("cba")], t(""));
        ok("ltrim", DEFAULT, &[t("éaé"), t("é")], t("aé"));
        ok("ltrim", DEFAULT, &[t("éaé"), t("e")], t("éaé"));
        ok("ltrim", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}\u{8a9e}")], t("\u{672c}\u{8a9e}"));
        ok("ltrim", DEFAULT, &[t("a\u{1f600}b"), t("ab")], t("\u{1f600}b"));
        ok("ltrim", DEFAULT, &[t("aéb"), t("abÃ")], t("éb"));
        ok("ltrim", DEFAULT, &[t("\t abc \n"), t(" \t\n")], t("abc \n"));
        ok("ltrim", DEFAULT, &[t("abcabc"), t("ab")], t("cabc"));
        ok("ltrim", DEFAULT, &[t("aXa"), t("A")], t("aXa"));
        ok("rtrim", DEFAULT, &[t("  abc  "), t(" ")], t("  abc"));
        ok("rtrim", DEFAULT, &[t("xxabcxx"), t("x")], t("xxabc"));
        ok("rtrim", DEFAULT, &[t("xyabcyx"), t("xy")], t("xyabc"));
        ok("rtrim", DEFAULT, &[t("abc"), t("")], t("abc"));
        ok("rtrim", DEFAULT, &[t(""), t("x")], t(""));
        ok("rtrim", DEFAULT, &[t(""), t("")], t(""));
        ok("rtrim", DEFAULT, &[t("xxx"), t("x")], t(""));
        ok("rtrim", DEFAULT, &[t("abc"), t("abc")], t(""));
        ok("rtrim", DEFAULT, &[t("abc"), t("cba")], t(""));
        ok("rtrim", DEFAULT, &[t("éaé"), t("é")], t("éa"));
        ok("rtrim", DEFAULT, &[t("éaé"), t("e")], t("éaé"));
        ok("rtrim", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}\u{8a9e}")], t("\u{65e5}\u{672c}"));
        ok("rtrim", DEFAULT, &[t("a\u{1f600}b"), t("ab")], t("a\u{1f600}"));
        ok("rtrim", DEFAULT, &[t("aéb"), t("abÃ")], t("aé"));
        ok("rtrim", DEFAULT, &[t("\t abc \n"), t(" \t\n")], t("\t abc"));
        ok("rtrim", DEFAULT, &[t("abcabc"), t("ab")], t("abcabc"));
        ok("rtrim", DEFAULT, &[t("aXa"), t("A")], t("aXa"));
        ok("btrim1", DEFAULT, &[t("")], t(""));
        ok("btrim1", DEFAULT, &[t("abc")], t("abc"));
        ok("btrim1", DEFAULT, &[t("  abc  ")], t("abc"));
        ok("btrim1", DEFAULT, &[t("   ")], t(""));
        ok("btrim1", DEFAULT, &[t(" a b ")], t("a b"));
        ok("btrim1", DEFAULT, &[t("\t abc \t")], t("\t abc \t"));
        ok("btrim1", DEFAULT, &[t("\u{a0}abc\u{a0}")], t("\u{a0}abc\u{a0}"));
        ok("btrim1", DEFAULT, &[t(" héllo wörld ")], t("héllo wörld"));
        ok("ltrim1", DEFAULT, &[t("")], t(""));
        ok("ltrim1", DEFAULT, &[t("abc")], t("abc"));
        ok("ltrim1", DEFAULT, &[t("  abc  ")], t("abc  "));
        ok("ltrim1", DEFAULT, &[t("   ")], t(""));
        ok("ltrim1", DEFAULT, &[t(" a b ")], t("a b "));
        ok("ltrim1", DEFAULT, &[t("\t abc \t")], t("\t abc \t"));
        ok("ltrim1", DEFAULT, &[t("\u{a0}abc\u{a0}")], t("\u{a0}abc\u{a0}"));
        ok("ltrim1", DEFAULT, &[t(" héllo wörld ")], t("héllo wörld "));
        ok("rtrim1", DEFAULT, &[t("")], t(""));
        ok("rtrim1", DEFAULT, &[t("abc")], t("abc"));
        ok("rtrim1", DEFAULT, &[t("  abc  ")], t("  abc"));
        ok("rtrim1", DEFAULT, &[t("   ")], t(""));
        ok("rtrim1", DEFAULT, &[t(" a b ")], t(" a b"));
        ok("rtrim1", DEFAULT, &[t("\t abc \t")], t("\t abc \t"));
        ok("rtrim1", DEFAULT, &[t("\u{a0}abc\u{a0}")], t("\u{a0}abc\u{a0}"));
        ok("rtrim1", DEFAULT, &[t(" héllo wörld ")], t(" héllo wörld"));
        ok("byteatrim", DEFAULT, &[bx("0001027f80ff0001"), bx("00")], bx("01027f80ff0001"));
        ok("byteatrim", DEFAULT, &[bx("0001027f80ff0001"), bx("0001")], bx("027f80ff"));
        ok("byteatrim", DEFAULT, &[bx("0001027f80ff0001"), bx("010002")], bx("7f80ff"));
        ok("byteatrim", DEFAULT, &[bx("0001027f80ff0001"), bx("")], bx("0001027f80ff0001"));
        ok("byteatrim", DEFAULT, &[bx(""), bx("00")], bx(""));
        ok("byteatrim", DEFAULT, &[bx(""), bx("")], bx(""));
        ok("byteatrim", DEFAULT, &[bx("616161"), bx("61")], bx(""));
        ok("byteatrim", DEFAULT, &[bx("616263"), bx("78")], bx("616263"));
        ok("byteatrim", DEFAULT, &[bx("0001027f80ff0001"), bx("0001027f80ff0001")], bx(""));
        ok("byteatrim", DEFAULT, &[bx("7878617878"), bx("78")], bx("61"));
        ok("byteatrim", DEFAULT, &[bx("ff00ff"), bx("ff")], bx("00"));
        ok("bytealtrim", DEFAULT, &[bx("0001027f80ff0001"), bx("00")], bx("01027f80ff0001"));
        ok("bytealtrim", DEFAULT, &[bx("0001027f80ff0001"), bx("0001")], bx("027f80ff0001"));
        ok("bytealtrim", DEFAULT, &[bx("0001027f80ff0001"), bx("010002")], bx("7f80ff0001"));
        ok("bytealtrim", DEFAULT, &[bx("0001027f80ff0001"), bx("")], bx("0001027f80ff0001"));
        ok("bytealtrim", DEFAULT, &[bx(""), bx("00")], bx(""));
        ok("bytealtrim", DEFAULT, &[bx(""), bx("")], bx(""));
        ok("bytealtrim", DEFAULT, &[bx("616161"), bx("61")], bx(""));
        ok("bytealtrim", DEFAULT, &[bx("616263"), bx("78")], bx("616263"));
        ok("bytealtrim", DEFAULT, &[bx("0001027f80ff0001"), bx("0001027f80ff0001")], bx(""));
        ok("bytealtrim", DEFAULT, &[bx("7878617878"), bx("78")], bx("617878"));
        ok("bytealtrim", DEFAULT, &[bx("ff00ff"), bx("ff")], bx("00ff"));
        ok("byteartrim", DEFAULT, &[bx("0001027f80ff0001"), bx("00")], bx("0001027f80ff0001"));
        ok("byteartrim", DEFAULT, &[bx("0001027f80ff0001"), bx("0001")], bx("0001027f80ff"));
        ok("byteartrim", DEFAULT, &[bx("0001027f80ff0001"), bx("010002")], bx("0001027f80ff"));
        ok("byteartrim", DEFAULT, &[bx("0001027f80ff0001"), bx("")], bx("0001027f80ff0001"));
        ok("byteartrim", DEFAULT, &[bx(""), bx("00")], bx(""));
        ok("byteartrim", DEFAULT, &[bx(""), bx("")], bx(""));
        ok("byteartrim", DEFAULT, &[bx("616161"), bx("61")], bx(""));
        ok("byteartrim", DEFAULT, &[bx("616263"), bx("78")], bx("616263"));
        ok("byteartrim", DEFAULT, &[bx("0001027f80ff0001"), bx("0001027f80ff0001")], bx(""));
        ok("byteartrim", DEFAULT, &[bx("7878617878"), bx("78")], bx("787861"));
        ok("byteartrim", DEFAULT, &[bx("ff00ff"), bx("ff")], bx("ff00"));
    }

    #[test]
    #[rustfmt::skip]
    fn translate_ascii_chr_and_repeat() {
        ok("translate", DEFAULT, &[t(""), t("a"), t("b")], t(""));
        ok("translate", DEFAULT, &[t("abc"), t(""), t("")], t("abc"));
        ok("translate", DEFAULT, &[t("abc"), t("a"), t("")], t("bc"));
        ok("translate", DEFAULT, &[t("abc"), t(""), t("x")], t("abc"));
        ok("translate", DEFAULT, &[t("abcabc"), t("ab"), t("xy")], t("xycxyc"));
        ok("translate", DEFAULT, &[t("abcabc"), t("abc"), t("x")], t("xx"));
        ok("translate", DEFAULT, &[t("abcabc"), t("a"), t("xyz")], t("xbcxbc"));
        ok("translate", DEFAULT, &[t("abcabc"), t("aa"), t("xy")], t("xbcxbc"));
        ok("translate", DEFAULT, &[t("abcabc"), t("aba"), t("xyz")], t("xycxyc"));
        ok("translate", DEFAULT, &[t("12345"), t("143"), t("ax")], t("a2x5"));
        ok("translate", DEFAULT, &[t("héllo wörld"), t("éö"), t("eo")], t("hello world"));
        ok("translate", DEFAULT, &[t("héllo wörld"), t("eo"), t("éö")], t("héllö wörld"));
        ok("translate", DEFAULT, &[t("héllo wörld"), t("lo"), t("\u{65e5}\u{672c}\u{8a9e}")], t("hé\u{65e5}\u{65e5}\u{672c} wör\u{65e5}d"));
        ok("translate", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}\u{672c}\u{8a9e}"), t("abc")], t("abc"));
        ok("translate", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}"), t("")], t("\u{65e5}\u{8a9e}"));
        ok("translate", DEFAULT, &[t("a\u{1f600}b"), t("\u{1f600}"), t("!")], t("a!b"));
        ok("translate", DEFAULT, &[t("a\u{1f600}b"), t("ab"), t("\u{1f600}")], t("\u{1f600}\u{1f600}"));
        ok("translate", DEFAULT, &[t("abc"), t("abc"), t("abc")], t("abc"));
        ok("translate", DEFAULT, &[t("abc"), t("cba"), t("abc")], t("cba"));
        ok("translate", DEFAULT, &[t("hello"), t("l"), t("L")], t("heLLo"));
        ok("translate", DEFAULT, &[t("a b c"), t(" "), t("")], t("abc"));
        ok("translate", DEFAULT, &[t("abc"), t("xyz"), t("123")], t("abc"));
        ok("ascii", DEFAULT, &[t("")], i(0));
        ok("ascii", DEFAULT, &[t("a")], i(97));
        ok("ascii", DEFAULT, &[t("A")], i(65));
        ok("ascii", DEFAULT, &[t(" ")], i(32));
        ok("ascii", DEFAULT, &[t("abc")], i(97));
        ok("ascii", DEFAULT, &[t("é")], i(233));
        ok("ascii", DEFAULT, &[t("éa")], i(233));
        ok("ascii", DEFAULT, &[t("\u{65e5}")], i(26085));
        ok("ascii", DEFAULT, &[t("\u{1f600}")], i(128512));
        ok("ascii", DEFAULT, &[t("\u{10ffff}")], i(1114111));
        ok("ascii", DEFAULT, &[t("\u{7f}")], i(127));
        ok("ascii", DEFAULT, &[t("\u{80}")], i(128));
        ok("ascii", DEFAULT, &[t("߿")], i(2047));
        ok("ascii", DEFAULT, &[t("ࠀ")], i(2048));
        ok("ascii", DEFAULT, &[t("\u{ffff}")], i(65535));
        ok("ascii", DEFAULT, &[t("\u{10000}")], i(65536));
        ok("ascii", DEFAULT, &[t("\u{1}")], i(1));
        ok("ascii", DEFAULT, &[t("~")], i(126));
        ok("chr", DEFAULT, &[i(1)], t("\u{1}"));
        ok("chr", DEFAULT, &[i(9)], t("\t"));
        ok("chr", DEFAULT, &[i(10)], t("\n"));
        ok("chr", DEFAULT, &[i(32)], t(" "));
        ok("chr", DEFAULT, &[i(65)], t("A"));
        ok("chr", DEFAULT, &[i(97)], t("a"));
        ok("chr", DEFAULT, &[i(126)], t("~"));
        ok("chr", DEFAULT, &[i(127)], t("\u{7f}"));
        ok("chr", DEFAULT, &[i(128)], t("\u{80}"));
        ok("chr", DEFAULT, &[i(233)], t("é"));
        ok("chr", DEFAULT, &[i(255)], t("ÿ"));
        ok("chr", DEFAULT, &[i(256)], t("Ā"));
        ok("chr", DEFAULT, &[i(2047)], t("߿"));
        ok("chr", DEFAULT, &[i(2048)], t("ࠀ"));
        ok("chr", DEFAULT, &[i(26085)], t("\u{65e5}"));
        ok("chr", DEFAULT, &[i(55295)], t("\u{d7ff}"));
        err("chr", DEFAULT, &[i(55296)], "54000", "requested character not valid for encoding: 55296");
        err("chr", DEFAULT, &[i(56319)], "54000", "requested character not valid for encoding: 56319");
        err("chr", DEFAULT, &[i(56320)], "54000", "requested character not valid for encoding: 56320");
        err("chr", DEFAULT, &[i(57343)], "54000", "requested character not valid for encoding: 57343");
        ok("chr", DEFAULT, &[i(57344)], t("\u{e000}"));
        ok("chr", DEFAULT, &[i(65533)], t("\u{fffd}"));
        ok("chr", DEFAULT, &[i(65534)], t("\u{fffe}"));
        ok("chr", DEFAULT, &[i(65535)], t("\u{ffff}"));
        ok("chr", DEFAULT, &[i(65536)], t("\u{10000}"));
        ok("chr", DEFAULT, &[i(128512)], t("\u{1f600}"));
        ok("chr", DEFAULT, &[i(1114111)], t("\u{10ffff}"));
        err("chr", DEFAULT, &[i(1114112)], "54000", "requested character too large for encoding: 1114112");
        err("chr", DEFAULT, &[i(2147483647)], "54000", "requested character too large for encoding: 2147483647");
        err("chr", DEFAULT, &[i(0)], "54000", "null character not permitted");
        err("chr", DEFAULT, &[i(-1)], "22023", "character number must be positive");
        err("chr", DEFAULT, &[i(-2147483648)], "22023", "character number must be positive");
        ok("repeat", DEFAULT, &[t("ab"), i(0)], t(""));
        ok("repeat", DEFAULT, &[t("ab"), i(1)], t("ab"));
        ok("repeat", DEFAULT, &[t("ab"), i(3)], t("ababab"));
        ok("repeat", DEFAULT, &[t(""), i(5)], t(""));
        ok("repeat", DEFAULT, &[t(""), i(2147483647)], t(""));
        ok("repeat", DEFAULT, &[t("ab"), i(-1)], t(""));
        ok("repeat", DEFAULT, &[t("ab"), i(-2147483648)], t(""));
        ok("repeat", DEFAULT, &[t("héllo wörld"), i(2)], t("héllo wörldhéllo wörld"));
        ok("repeat", DEFAULT, &[t("a\u{1f600}b"), i(3)], t("a\u{1f600}ba\u{1f600}ba\u{1f600}b"));
        err("repeat", DEFAULT, &[t("ab"), i(2147483647)], "54000", "requested length too large");
        err("repeat", DEFAULT, &[t("ab"), i(536870910)], "54000", "requested length too large");
        err("repeat", DEFAULT, &[t("abc"), i(357913941)], "54000", "requested length too large");
        err("repeat", DEFAULT, &[t("a"), i(1073741820)], "54000", "requested length too large");
        err("repeat", DEFAULT, &[t("abcd"), i(268435455)], "54000", "requested length too large");
        err("repeat", DEFAULT, &[t("abcd"), i(1073741824)], "54000", "requested length too large");
        err("repeat", DEFAULT, &[t("ab"), i(1073741824)], "54000", "requested length too large");
    }

    /// The locale of the database is the builtin `C.UTF-8`. The values are
    /// those of the reference server for the collation `pg_c_utf8`, which
    /// has the same locale.
    #[test]
    fn the_default_collation_maps_the_case_as_the_builtin_locale() {
        ok("lower", DEFAULT, &[t("ÀÉ İ ΑΣ")], t("àé i ασ"));
        ok("upper", DEFAULT, &[t("àé ß")], t("ÀÉ ß"));
        ok("initcap", DEFAULT, &[t("hello wORLD")], t("Hello World"));
    }

    /// For a collation of libc or of ICU, the reference server maps the
    /// case with the locale of glibc or with ICU. The port has neither, so
    /// it refuses. The messages for no
    /// collation are those of the reference server for a text of two
    /// columns with the collations "C" and "POSIX".
    #[test]
    fn a_case_function_needs_a_collation_that_the_layer_has() {
        let hint = Some("Use the COLLATE clause to set the collation explicitly.");
        for (symbol, function) in [
            ("lower", "lower"),
            ("upper", "upper"),
            ("initcap", "initcap"),
            // PostgreSQL's message for casefold() names lower().
            ("casefold", "lower"),
        ] {
            let message =
                format!("could not determine which collation to use for {function}() function");
            err_full(symbol, 0, &[t("Ab")], "42P22", &message, None, hint);
            for collation in [EN_US, UND_X_ICU] {
                let result = call(symbol, collation, &[t("Ab")]);
                assert!(
                    matches!(result, Err(turso_core::LimboError::Dialect(error)) if error.code == "0A000")
                );
            }
        }
    }
}
