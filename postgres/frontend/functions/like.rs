//! Ports of `src/backend/utils/adt/like.c` and `like_match.c`: `textlike`,
//! `textnlike`, `texticlike`, `texticnlike`, `namelike`, `namenlike`,
//! `nameiclike`, `nameicnlike`, `bytealike`, `byteanlike`, `like_escape` and
//! `like_escape_bytea`.
//!
//! PostgreSQL compiles `like_match.c` four times. Two of the copies of
//! `MatchText` are here: `UTF8_MatchText` for a text and `SB_MatchText` for
//! a bytea. `MB_MatchText` and `SB_IMatchText` are for a database whose
//! encoding is not UTF8, and tursopg has UTF8 only.
//!
//! `MatchText` calls itself for each `%` that a literal follows, and
//! PostgreSQL raises `stack depth limit exceeded` (54001) when the calls
//! are too deep for its stack. On the reference server 20000 calls are not
//! too deep and 30000 calls are. [match_text] keeps the calls that wait in
//! a vector, so it has no such limit.
//!
//! ILIKE makes the two texts lowercase with `lower()`, so it refuses the
//! collations that `lower()` refuses: those of the libc and ICU providers.
//!
//! LIKE under a nondeterministic collation compares with `pg_strncoll`,
//! which refuses each collation that needs it. No built-in collation is
//! nondeterministic, so that part of [match_text] cannot run today.

use std::borrow::Cow;
use std::cmp::Ordering;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INDETERMINATE_COLLATION,
    ERRCODE_INVALID_ESCAPE_SEQUENCE,
};
use crate::functions::pg_locale::{
    pg_newlocale_from_collation, pg_strncoll, str_tolower, PgLocale,
};
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    namelike,
    namenlike,
    textlike,
    textnlike,
    bytealike,
    byteanlike,
    nameiclike,
    nameicnlike,
    texticlike,
    texticnlike,
    like_escape,
    like_escape_bytea,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `name LIKE text`.
fn namelike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_match_text(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched == Match::True))
}

/// `name NOT LIKE text`.
fn namenlike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_match_text(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched != Match::True))
}

/// `text LIKE text`.
fn textlike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_match_text(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched == Match::True))
}

/// `text NOT LIKE text`.
fn textnlike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_match_text(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched != Match::True))
}

/// `bytea LIKE bytea`.
fn bytealike(call: &Call<'_>) -> Result<Value> {
    let matched = match_text(call.bytea(0), call.bytea(1), None, Width::Byte)?;
    Ok(datum::bool(matched == Match::True))
}

/// `bytea NOT LIKE bytea`.
fn byteanlike(call: &Call<'_>) -> Result<Value> {
    let matched = match_text(call.bytea(0), call.bytea(1), None, Width::Byte)?;
    Ok(datum::bool(matched != Match::True))
}

/// `name ILIKE text`.
fn nameiclike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_text_ic_like(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched == Match::True))
}

/// `name NOT ILIKE text`.
fn nameicnlike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_text_ic_like(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched != Match::True))
}

/// `text ILIKE text`.
fn texticlike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_text_ic_like(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched == Match::True))
}

/// `text NOT ILIKE text`.
fn texticnlike(call: &Call<'_>) -> Result<Value> {
    let matched = generic_text_ic_like(call.text(0), call.text(1), call.collation())?;
    Ok(datum::bool(matched != Match::True))
}

/// `like_escape(text, text)`: the pattern with the escape character of the
/// second argument changed to a backslash, which is the escape character
/// of the match functions.
fn like_escape(call: &Call<'_>) -> Result<Value> {
    let result: String = do_like_escape(call.text(0).chars(), call.text(1).chars(), '\\')?;
    Ok(datum::text(result))
}

/// `like_escape(bytea, bytea)`.
fn like_escape_bytea(call: &Call<'_>) -> Result<Value> {
    let pat = call.bytea(0).iter().copied();
    let esc = call.bytea(1).iter().copied();
    let result: Vec<u8> = do_like_escape(pat, esc, b'\\')?;
    Ok(datum::bytea(result))
}

/// `GenericMatchText`: matches a text under a collation.
fn generic_match_text(s: &str, p: &str, collation: Oid) -> Result<Match> {
    if collation == crate::functions::INVALID_OID {
        return Err(indeterminate_collation("LIKE"));
    }
    let locale = pg_newlocale_from_collation(collation)?;
    match_text(s.as_bytes(), p.as_bytes(), Some(&locale), Width::Utf8)
}

/// `Generic_Text_IC_like`: matches a text under a collation without a
/// difference between uppercase and lowercase.
fn generic_text_ic_like(str: &str, pat: &str, collation: Oid) -> Result<Match> {
    if collation == crate::functions::INVALID_OID {
        return Err(indeterminate_collation("ILIKE"));
    }
    let locale = pg_newlocale_from_collation(collation)?;
    if !locale.deterministic {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "nondeterministic collations are not supported for ILIKE",
        ));
    }
    // PostgreSQL does this for an encoding of more than one byte for each
    // character, and UTF8 is one.
    let pat = str_tolower(pat, collation)?;
    let str = str_tolower(str, collation)?;
    match_text(str.as_bytes(), pat.as_bytes(), None, Width::Utf8)
}

fn indeterminate_collation(operator: &str) -> LimboError {
    Report::new(
        ERRCODE_INDETERMINATE_COLLATION,
        format!("could not determine which collation to use for {operator}"),
    )
    .hint("Use the COLLATE clause to set the collation explicitly.")
    .into()
}

/// The result of `MatchText`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Match {
    /// `LIKE_TRUE`.
    True,
    /// `LIKE_FALSE`: this start of the text does not match. A later start
    /// can match.
    False,
    /// `LIKE_ABORT`: the text ended before the pattern did, so no later
    /// start can match.
    Abort,
}

/// What `NextChar` steps over in the text.
#[derive(Clone, Copy)]
enum Width {
    /// One byte: `SB_MatchText`.
    Byte,
    /// One character of UTF8: `UTF8_MatchText`.
    Utf8,
}

/// A call of the C `MatchText` that waits for the result of a call that it
/// made.
enum Frame<'a> {
    /// The loop after a `%`, which tries the pattern `p` at `t` and then at
    /// each later character of `t`. `p` starts with the byte `firstpat`,
    /// or with a backslash and that byte.
    Percent {
        t: &'a [u8],
        p: &'a [u8],
        firstpat: u8,
    },
    /// The loop of a nondeterministic collation. The start of `t`, up to
    /// `t1`, is equal to `subpat` in the collation. The loop tries the
    /// pattern `p1` at `t1`, and then makes the start longer.
    Nondeterministic {
        t: &'a [u8],
        t1: &'a [u8],
        p1: &'a [u8],
        subpat: Cow<'a, [u8]>,
    },
}

/// What a call of the C `MatchText` does next.
enum Step<'a> {
    Return(Match),
    /// Call `MatchText(t, p)` and give the result to `frame`.
    Call {
        frame: Frame<'a>,
        t: &'a [u8],
        p: &'a [u8],
    },
}

/// `MatchText`: whether the text `t` matches the pattern `p`.
///
/// `locale` is `None` when the caller has no collation: a bytea, or a text
/// that ILIKE made lowercase.
fn match_text<'a>(
    t: &'a [u8],
    p: &'a [u8],
    locale: Option<&PgLocale>,
    width: Width,
) -> Result<Match> {
    let locale = locale.filter(|locale| !locale.deterministic);
    let mut waiting = Vec::new();
    let mut step = match_start(t, p, locale, width)?;
    loop {
        step = match step {
            Step::Call { frame, t, p } => {
                waiting.push(frame);
                match_start(t, p, locale, width)?
            }
            Step::Return(matched) => match waiting.pop() {
                None => return Ok(matched),
                Some(Frame::Percent { t, p, firstpat }) => {
                    if matched != Match::False {
                        // A match, or the end of the text.
                        Step::Return(matched)
                    } else {
                        percent_loop(next_char(t, width), p, firstpat, locale.is_some(), width)
                    }
                }
                Some(Frame::Nondeterministic { t, t1, p1, subpat }) => {
                    if matched == Match::True {
                        Step::Return(matched)
                    } else if t1.is_empty() {
                        // No more of the text is left to try.
                        Step::Return(Match::False)
                    } else {
                        let locale = locale.expect("the frame of a nondeterministic collation");
                        let t1 = next_char(t1, width);
                        nondeterministic_loop(t, t1, p1, subpat, locale, width)?
                    }
                }
            },
        };
    }
}

/// The body of the C `MatchText` up to its first call of itself.
///
/// `locale` is the collation when it is nondeterministic.
fn match_start<'a>(
    mut t: &'a [u8],
    mut p: &'a [u8],
    locale: Option<&PgLocale>,
    width: Width,
) -> Result<Step<'a>> {
    // A pattern that matches every text is common, so it has a fast path.
    if p == b"%" {
        return Ok(Step::Return(Match::True));
    }
    while !t.is_empty() && !p.is_empty() {
        if p[0] == b'\\' {
            // The next byte of the pattern must match the text exactly.
            p = &p[1..];
            if p.is_empty() {
                return Err(pattern_ends_with_escape());
            }
            if p[0] != t[0] {
                return Ok(Step::Return(Match::False));
            }
        } else if p[0] == b'%' {
            // A `%` and each `%` or `_` after it. A `_` takes one character
            // of the text.
            p = &p[1..];
            while !p.is_empty() {
                if p[0] == b'%' {
                    p = &p[1..];
                } else if p[0] == b'_' {
                    if t.is_empty() {
                        return Ok(Step::Return(Match::Abort));
                    }
                    t = next_char(t, width);
                    p = &p[1..];
                } else {
                    break;
                }
            }
            // A `%` at the end of the pattern matches the rest of the text.
            if p.is_empty() {
                return Ok(Step::Return(Match::True));
            }
            // The rest of the pattern can match only where the text has
            // the first byte of that rest.
            let firstpat = if p[0] == b'\\' {
                if p.len() < 2 {
                    return Err(pattern_ends_with_escape());
                }
                p[1]
            } else {
                p[0]
            };
            return Ok(percent_loop(t, p, firstpat, locale.is_some(), width));
        } else if p[0] == b'_' {
            t = next_char(t, width);
            p = &p[1..];
            continue;
        } else if let Some(locale) = locale {
            return nondeterministic_literal(t, p, locale, width);
        } else if p[0] != t[0] {
            return Ok(Step::Return(Match::False));
        }
        // A character of more than one byte matches byte by byte.
        t = &t[1..];
        p = &p[1..];
    }
    if !t.is_empty() {
        // The pattern ended before the text did.
        return Ok(Step::Return(Match::False));
    }
    // The text ended. The pattern matches if only `%` is left of it.
    while !p.is_empty() && p[0] == b'%' {
        p = &p[1..];
    }
    Ok(Step::Return(if p.is_empty() {
        Match::True
    } else {
        Match::Abort
    }))
}

/// The loop after a `%`: finds the next character of `t` where `p` can
/// match, and asks for the match there.
fn percent_loop<'a>(
    mut t: &'a [u8],
    p: &'a [u8],
    firstpat: u8,
    nondeterministic: bool,
    width: Width,
) -> Step<'a> {
    while !t.is_empty() {
        // In a nondeterministic collation, a different byte can be equal.
        if t[0] == firstpat || nondeterministic {
            return Step::Call {
                frame: Frame::Percent { t, p, firstpat },
                t,
                p,
            };
        }
        t = next_char(t, width);
    }
    // The text ended before the pattern did.
    Step::Return(Match::Abort)
}

/// The part of `MatchText` for a literal under a nondeterministic
/// collation. Such a collation can say that texts of different lengths are
/// equal, so this compares the literal with each start of the text.
fn nondeterministic_literal<'a>(
    t: &'a [u8],
    p: &'a [u8],
    locale: &PgLocale,
    width: Width,
) -> Result<Step<'a>> {
    // The literal is the pattern up to the next wildcard.
    let mut p1 = p;
    let mut found_escape = false;
    while !p1.is_empty() {
        if p1[0] == b'\\' {
            found_escape = true;
            p1 = &p1[1..];
            if p1.is_empty() {
                return Err(pattern_ends_with_escape());
            }
        } else if p1[0] == b'_' || p1[0] == b'%' {
            break;
        }
        p1 = &p1[1..];
    }
    let literal = &p[..p.len() - p1.len()];
    let subpat = if found_escape {
        // As in PostgreSQL, this removes each backslash, also one that a
        // backslash escapes.
        Cow::Owned(literal.iter().copied().filter(|&c| c != b'\\').collect())
    } else {
        Cow::Borrowed(literal)
    };
    if p1.is_empty() {
        // The literal is the end of the pattern, so it must be equal to
        // the rest of the text.
        let cmp = pg_strncoll(&subpat, t, locale)?;
        return Ok(Step::Return(if cmp == Ordering::Equal {
            Match::True
        } else {
            Match::False
        }));
    }
    nondeterministic_loop(t, t, p1, subpat, locale, width)
}

/// The loop of [nondeterministic_literal]: finds the next start of `t`,
/// which ends at `t1`, that is equal to `subpat`, and asks for the match of
/// the rest of the pattern after it.
fn nondeterministic_loop<'a>(
    t: &'a [u8],
    mut t1: &'a [u8],
    p1: &'a [u8],
    subpat: Cow<'a, [u8]>,
    locale: &PgLocale,
    width: Width,
) -> Result<Step<'a>> {
    loop {
        let cmp = pg_strncoll(&subpat, &t[..t.len() - t1.len()], locale)?;
        if cmp == Ordering::Equal {
            let frame = Frame::Nondeterministic { t, t1, p1, subpat };
            return Ok(Step::Call {
                frame,
                t: t1,
                p: p1,
            });
        }
        if t1.is_empty() {
            return Ok(Step::Return(Match::False));
        }
        t1 = next_char(t1, width);
    }
}

/// `NextChar`: `s` without its first character. `s` is not empty.
fn next_char(s: &[u8], width: Width) -> &[u8] {
    match width {
        Width::Byte => &s[1..],
        Width::Utf8 => {
            let mut len = 1;
            while len < s.len() && s[len] & 0xC0 == 0x80 {
                len += 1;
            }
            &s[len..]
        }
    }
}

fn pattern_ends_with_escape() -> LimboError {
    ereport(
        ERRCODE_INVALID_ESCAPE_SEQUENCE,
        "LIKE pattern must not end with escape character",
    )
}

/// `do_like_escape`: the pattern `pat`, which has `esc` as its escape
/// character, as a pattern that has `backslash`. `T` is a character of a
/// text or a byte of a bytea.
fn do_like_escape<T, R>(
    pat: impl Iterator<Item = T>,
    mut esc: impl Iterator<Item = T>,
    backslash: T,
) -> Result<R>
where
    T: Copy + PartialEq,
    R: Default + Extend<T>,
{
    let mut result = R::default();
    let Some(e) = esc.next() else {
        // No escape character: each backslash of the pattern is a literal.
        for c in pat {
            if c == backslash {
                result.extend([backslash]);
            }
            result.extend([c]);
        }
        return Ok(result);
    };
    if esc.next().is_some() {
        return Err(
            Report::new(ERRCODE_INVALID_ESCAPE_SEQUENCE, "invalid escape string")
                .hint("Escape string must be empty or one character.")
                .into(),
        );
    }
    if e == backslash {
        result.extend(pat);
        return Ok(result);
    }
    // A backslash of the pattern is a literal, so it gets a backslash
    // before it, unless the escape character is before it.
    let mut afterescape = false;
    for c in pat {
        if c == e && !afterescape {
            result.extend([backslash]);
            afterescape = true;
        } else if c == backslash {
            result.extend([backslash]);
            if !afterescape {
                result.extend([backslash]);
            }
            afterescape = false;
        } else {
            result.extend([c]);
            afterescape = false;
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use crate::functions::varlena::testing::*;

    #[test]
    #[rustfmt::skip]
    fn like_of_texts() {
        ok("textlike", DEFAULT, &[t(""), t("")], bo(true));
        ok("textlike", DEFAULT, &[t(""), t("%")], bo(true));
        ok("textlike", DEFAULT, &[t(""), t("%%")], bo(true));
        ok("textlike", DEFAULT, &[t(""), t("_")], bo(false));
        ok("textlike", DEFAULT, &[t(""), t("a")], bo(false));
        ok("textlike", DEFAULT, &[t("a"), t("")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("abc")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("abd")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("ab")], bo(false));
        ok("textlike", DEFAULT, &[t("ab"), t("abc")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("a%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%b%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("a%c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("a_c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("___")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("____")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("__")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("_%_")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%_%_%_%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%_%_%_%_%")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("a%b%c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("a%d")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("%d")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("%a")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("c%")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("%bc")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("ab%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("abc%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%abc")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%abc%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("abcd%")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("a%bcd")], bo(false));
        ok("textlike", DEFAULT, &[t("abcabc"), t("%abc")], bo(true));
        ok("textlike", DEFAULT, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("textlike", DEFAULT, &[t("abcabc"), t("a%c")], bo(true));
        ok("textlike", DEFAULT, &[t("abcabc"), t("%b%b%")], bo(true));
        ok("textlike", DEFAULT, &[t("abcabc"), t("%b%b%b%")], bo(false));
        ok("textlike", DEFAULT, &[t("abcabd"), t("%abd")], bo(true));
        ok("textlike", DEFAULT, &[t("aaa"), t("%a%a%a")], bo(true));
        ok("textlike", DEFAULT, &[t("aaa"), t("%a%a%a%a")], bo(false));
        ok("textlike", DEFAULT, &[t("aab"), t("%ab")], bo(true));
        ok("textlike", DEFAULT, &[t("aab"), t("a%ab")], bo(true));
        ok("textlike", DEFAULT, &[t("mississippi"), t("%iss%ip%")], bo(true));
        ok("textlike", DEFAULT, &[t("mississippi"), t("m%i%s%p%i")], bo(true));
        ok("textlike", DEFAULT, &[t("mississippi"), t("%ss%ss%ss%")], bo(false));
        ok("textlike", DEFAULT, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("textlike", DEFAULT, &[t("a%c"), t("a\\%c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("a\\%c")], bo(false));
        ok("textlike", DEFAULT, &[t("a_c"), t("a\\_c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("a\\_c")], bo(false));
        ok("textlike", DEFAULT, &[t("a\\c"), t("a\\\\c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("a\\bc")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("\\a\\b\\c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("abc\\")], bo(false));
        ok("textlike", DEFAULT, &[t("ab"), t("abc\\")], bo(false));
        err("textlike", DEFAULT, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", DEFAULT, &[t("ab"), t("ab\\")], bo(false));
        err("textlike", DEFAULT, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", DEFAULT, &[t(""), t("\\")], bo(false));
        err("textlike", DEFAULT, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", DEFAULT, &[t("abc"), t("%\\c")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%\\b%")], bo(true));
        ok("textlike", DEFAULT, &[t("abc"), t("%\\d")], bo(false));
        ok("textlike", DEFAULT, &[t("a%"), t("a\\%")], bo(true));
        ok("textlike", DEFAULT, &[t("a%"), t("%\\%")], bo(true));
        ok("textlike", DEFAULT, &[t("100%"), t("100\\%")], bo(true));
        ok("textlike", DEFAULT, &[t("100% sure"), t("%\\%%")], bo(true));
        ok("textlike", DEFAULT, &[t("\\"), t("\\\\")], bo(true));
        err("textlike", DEFAULT, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", DEFAULT, &[t("a"), t("_\\")], bo(false));
        err("textlike", DEFAULT, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textlike", DEFAULT, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textlike", DEFAULT, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", DEFAULT, &[t("a"), t("a%\\")], bo(false));
        ok("textlike", DEFAULT, &[t("a\\"), t("a%\\\\")], bo(true));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("h_llo%")], bo(true));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("h__llo%")], bo(false));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("%örld")], bo(true));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("hé%")], bo(true));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("hÉ%")], bo(false));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("___________")], bo(true));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("____________")], bo(false));
        ok("textlike", DEFAULT, &[t("héllo wörld"), t("_____________")], bo(false));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(false));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(false));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(true));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(true));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(true));
        ok("textlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(true));
        ok("textlike", DEFAULT, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("textlike", DEFAULT, &[t("a\u{1f600}b"), t("a__b")], bo(false));
        ok("textlike", DEFAULT, &[t("a\u{1f600}b"), t("a%b")], bo(true));
        ok("textlike", DEFAULT, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(true));
        ok("textlike", DEFAULT, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("textlike", DEFAULT, &[t("é"), t("_")], bo(true));
        ok("textlike", DEFAULT, &[t("é"), t("__")], bo(false));
        ok("textlike", DEFAULT, &[t("é"), t("%_")], bo(true));
        ok("textlike", DEFAULT, &[t("é"), t("%__")], bo(false));
        ok("textlike", DEFAULT, &[t("éè"), t("%è")], bo(true));
        ok("textlike", DEFAULT, &[t("éè"), t("%_è")], bo(true));
        ok("textlike", DEFAULT, &[t("èé"), t("%é")], bo(true));
        ok("textlike", DEFAULT, &[t("aé"), t("%è")], bo(false));
        ok("textlike", DEFAULT, &[t("é"), t("\\é")], bo(true));
        ok("textlike", DEFAULT, &[t("é"), t("%\\é")], bo(true));
        ok("textlike", DEFAULT, &[t("Ã©"), t("%é")], bo(false));
        ok("textlike", DEFAULT, &[t("ABC"), t("abc")], bo(false));
        ok("textlike", DEFAULT, &[t("abc"), t("ABC")], bo(false));
        ok("textlike", DEFAULT, &[t("AbC"), t("aBc")], bo(false));
        ok("textlike", DEFAULT, &[t("ABC"), t("a%")], bo(false));
        ok("textlike", DEFAULT, &[t("ABC"), t("%C")], bo(true));
        ok("textlike", DEFAULT, &[t("ABC"), t("_b_")], bo(false));
        ok("textlike", DEFAULT, &[t("ABC"), t("%b%")], bo(false));
        ok("textlike", DEFAULT, &[t("ÉTÉ"), t("été")], bo(false));
        ok("textlike", DEFAULT, &[t("été"), t("ÉTÉ")], bo(false));
        ok("textlike", DEFAULT, &[t("ÉTÉ"), t("%é")], bo(false));
        ok("textlike", DEFAULT, &[t("STRASSE"), t("straße")], bo(false));
        ok("textlike", DEFAULT, &[t("straße"), t("STRAẞE")], bo(false));
        ok("textlike", DEFAULT, &[t("İ"), t("i%")], bo(false));
        ok("textlike", DEFAULT, &[t("İ"), t("i\u{307}")], bo(false));
        ok("textlike", DEFAULT, &[t("ΣΑΣ"), t("σας")], bo(false));
        ok("textlike", DEFAULT, &[t("ΣΑΣ"), t("σασ")], bo(false));
        ok("textlike", DEFAULT, &[t("\u{212a}"), t("k")], bo(false));
        ok("textlike", DEFAULT, &[t("A%C"), t("a\\%c")], bo(false));
        ok("textlike", DEFAULT, &[t("ABC"), t("a\\Bc")], bo(false));
        ok("textlike", DEFAULT, &[t("ABC"), t("ab\\")], bo(false));
        ok("textlike", DEFAULT, &[t("AB"), t("ab\\")], bo(false));
        ok("textlike", C, &[t(""), t("")], bo(true));
        ok("textlike", C, &[t(""), t("%")], bo(true));
        ok("textlike", C, &[t(""), t("%%")], bo(true));
        ok("textlike", C, &[t(""), t("_")], bo(false));
        ok("textlike", C, &[t(""), t("a")], bo(false));
        ok("textlike", C, &[t("a"), t("")], bo(false));
        ok("textlike", C, &[t("abc"), t("abc")], bo(true));
        ok("textlike", C, &[t("abc"), t("abd")], bo(false));
        ok("textlike", C, &[t("abc"), t("ab")], bo(false));
        ok("textlike", C, &[t("ab"), t("abc")], bo(false));
        ok("textlike", C, &[t("abc"), t("%")], bo(true));
        ok("textlike", C, &[t("abc"), t("%%")], bo(true));
        ok("textlike", C, &[t("abc"), t("a%")], bo(true));
        ok("textlike", C, &[t("abc"), t("%c")], bo(true));
        ok("textlike", C, &[t("abc"), t("%b%")], bo(true));
        ok("textlike", C, &[t("abc"), t("a%c")], bo(true));
        ok("textlike", C, &[t("abc"), t("a_c")], bo(true));
        ok("textlike", C, &[t("abc"), t("___")], bo(true));
        ok("textlike", C, &[t("abc"), t("____")], bo(false));
        ok("textlike", C, &[t("abc"), t("__")], bo(false));
        ok("textlike", C, &[t("abc"), t("_%_")], bo(true));
        ok("textlike", C, &[t("abc"), t("%_%_%_%")], bo(true));
        ok("textlike", C, &[t("abc"), t("%_%_%_%_%")], bo(false));
        ok("textlike", C, &[t("abc"), t("a%b%c")], bo(true));
        ok("textlike", C, &[t("abc"), t("a%d")], bo(false));
        ok("textlike", C, &[t("abc"), t("%d")], bo(false));
        ok("textlike", C, &[t("abc"), t("%a")], bo(false));
        ok("textlike", C, &[t("abc"), t("c%")], bo(false));
        ok("textlike", C, &[t("abc"), t("%bc")], bo(true));
        ok("textlike", C, &[t("abc"), t("ab%")], bo(true));
        ok("textlike", C, &[t("abc"), t("abc%")], bo(true));
        ok("textlike", C, &[t("abc"), t("%abc")], bo(true));
        ok("textlike", C, &[t("abc"), t("%abc%")], bo(true));
        ok("textlike", C, &[t("abc"), t("abcd%")], bo(false));
        ok("textlike", C, &[t("abc"), t("a%bcd")], bo(false));
        ok("textlike", C, &[t("abcabc"), t("%abc")], bo(true));
        ok("textlike", C, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("textlike", C, &[t("abcabc"), t("a%c")], bo(true));
        ok("textlike", C, &[t("abcabc"), t("%b%b%")], bo(true));
        ok("textlike", C, &[t("abcabc"), t("%b%b%b%")], bo(false));
        ok("textlike", C, &[t("abcabd"), t("%abd")], bo(true));
        ok("textlike", C, &[t("aaa"), t("%a%a%a")], bo(true));
        ok("textlike", C, &[t("aaa"), t("%a%a%a%a")], bo(false));
        ok("textlike", C, &[t("aab"), t("%ab")], bo(true));
        ok("textlike", C, &[t("aab"), t("a%ab")], bo(true));
        ok("textlike", C, &[t("mississippi"), t("%iss%ip%")], bo(true));
        ok("textlike", C, &[t("mississippi"), t("m%i%s%p%i")], bo(true));
        ok("textlike", C, &[t("mississippi"), t("%ss%ss%ss%")], bo(false));
        ok("textlike", C, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("textlike", C, &[t("a%c"), t("a\\%c")], bo(true));
        ok("textlike", C, &[t("abc"), t("a\\%c")], bo(false));
        ok("textlike", C, &[t("a_c"), t("a\\_c")], bo(true));
        ok("textlike", C, &[t("abc"), t("a\\_c")], bo(false));
        ok("textlike", C, &[t("a\\c"), t("a\\\\c")], bo(true));
        ok("textlike", C, &[t("abc"), t("a\\bc")], bo(true));
        ok("textlike", C, &[t("abc"), t("\\a\\b\\c")], bo(true));
        ok("textlike", C, &[t("abc"), t("abc\\")], bo(false));
        ok("textlike", C, &[t("ab"), t("abc\\")], bo(false));
        err("textlike", C, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", C, &[t("ab"), t("ab\\")], bo(false));
        err("textlike", C, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", C, &[t(""), t("\\")], bo(false));
        err("textlike", C, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", C, &[t("abc"), t("%\\c")], bo(true));
        ok("textlike", C, &[t("abc"), t("%\\b%")], bo(true));
        ok("textlike", C, &[t("abc"), t("%\\d")], bo(false));
        ok("textlike", C, &[t("a%"), t("a\\%")], bo(true));
        ok("textlike", C, &[t("a%"), t("%\\%")], bo(true));
        ok("textlike", C, &[t("100%"), t("100\\%")], bo(true));
        ok("textlike", C, &[t("100% sure"), t("%\\%%")], bo(true));
        ok("textlike", C, &[t("\\"), t("\\\\")], bo(true));
        err("textlike", C, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", C, &[t("a"), t("_\\")], bo(false));
        err("textlike", C, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textlike", C, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textlike", C, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", C, &[t("a"), t("a%\\")], bo(false));
        ok("textlike", C, &[t("a\\"), t("a%\\\\")], bo(true));
        ok("textlike", C, &[t("héllo wörld"), t("h_llo%")], bo(true));
        ok("textlike", C, &[t("héllo wörld"), t("h__llo%")], bo(false));
        ok("textlike", C, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("textlike", C, &[t("héllo wörld"), t("%örld")], bo(true));
        ok("textlike", C, &[t("héllo wörld"), t("hé%")], bo(true));
        ok("textlike", C, &[t("héllo wörld"), t("hÉ%")], bo(false));
        ok("textlike", C, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("textlike", C, &[t("héllo wörld"), t("___________")], bo(true));
        ok("textlike", C, &[t("héllo wörld"), t("____________")], bo(false));
        ok("textlike", C, &[t("héllo wörld"), t("_____________")], bo(false));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(false));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(false));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(true));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(true));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(true));
        ok("textlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(true));
        ok("textlike", C, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("textlike", C, &[t("a\u{1f600}b"), t("a__b")], bo(false));
        ok("textlike", C, &[t("a\u{1f600}b"), t("a%b")], bo(true));
        ok("textlike", C, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(true));
        ok("textlike", C, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("textlike", C, &[t("é"), t("_")], bo(true));
        ok("textlike", C, &[t("é"), t("__")], bo(false));
        ok("textlike", C, &[t("é"), t("%_")], bo(true));
        ok("textlike", C, &[t("é"), t("%__")], bo(false));
        ok("textlike", C, &[t("éè"), t("%è")], bo(true));
        ok("textlike", C, &[t("éè"), t("%_è")], bo(true));
        ok("textlike", C, &[t("èé"), t("%é")], bo(true));
        ok("textlike", C, &[t("aé"), t("%è")], bo(false));
        ok("textlike", C, &[t("é"), t("\\é")], bo(true));
        ok("textlike", C, &[t("é"), t("%\\é")], bo(true));
        ok("textlike", C, &[t("Ã©"), t("%é")], bo(false));
        ok("textlike", C, &[t("ABC"), t("abc")], bo(false));
        ok("textlike", C, &[t("abc"), t("ABC")], bo(false));
        ok("textlike", C, &[t("AbC"), t("aBc")], bo(false));
        ok("textlike", C, &[t("ABC"), t("a%")], bo(false));
        ok("textlike", C, &[t("ABC"), t("%C")], bo(true));
        ok("textlike", C, &[t("ABC"), t("_b_")], bo(false));
        ok("textlike", C, &[t("ABC"), t("%b%")], bo(false));
        ok("textlike", C, &[t("ÉTÉ"), t("été")], bo(false));
        ok("textlike", C, &[t("été"), t("ÉTÉ")], bo(false));
        ok("textlike", C, &[t("ÉTÉ"), t("%é")], bo(false));
        ok("textlike", C, &[t("STRASSE"), t("straße")], bo(false));
        ok("textlike", C, &[t("straße"), t("STRAẞE")], bo(false));
        ok("textlike", C, &[t("İ"), t("i%")], bo(false));
        ok("textlike", C, &[t("İ"), t("i\u{307}")], bo(false));
        ok("textlike", C, &[t("ΣΑΣ"), t("σας")], bo(false));
        ok("textlike", C, &[t("ΣΑΣ"), t("σασ")], bo(false));
        ok("textlike", C, &[t("\u{212a}"), t("k")], bo(false));
        ok("textlike", C, &[t("A%C"), t("a\\%c")], bo(false));
        ok("textlike", C, &[t("ABC"), t("a\\Bc")], bo(false));
        ok("textlike", C, &[t("ABC"), t("ab\\")], bo(false));
        ok("textlike", C, &[t("AB"), t("ab\\")], bo(false));
        ok("textlike", EN_US, &[t(""), t("")], bo(true));
        ok("textlike", EN_US, &[t(""), t("a")], bo(false));
        ok("textlike", EN_US, &[t("abc"), t("ab")], bo(false));
        ok("textlike", EN_US, &[t("abc"), t("a%")], bo(true));
        ok("textlike", EN_US, &[t("abc"), t("a_c")], bo(true));
        ok("textlike", EN_US, &[t("abc"), t("_%_")], bo(true));
        ok("textlike", EN_US, &[t("abc"), t("a%d")], bo(false));
        ok("textlike", EN_US, &[t("abc"), t("%bc")], bo(true));
        ok("textlike", EN_US, &[t("abc"), t("%abc%")], bo(true));
        ok("textlike", EN_US, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("textlike", EN_US, &[t("abcabd"), t("%abd")], bo(true));
        ok("textlike", EN_US, &[t("aab"), t("a%ab")], bo(true));
        ok("textlike", EN_US, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("textlike", EN_US, &[t("abc"), t("a\\_c")], bo(false));
        ok("textlike", EN_US, &[t("abc"), t("abc\\")], bo(false));
        err("textlike", EN_US, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", EN_US, &[t("abc"), t("%\\b%")], bo(true));
        ok("textlike", EN_US, &[t("100%"), t("100\\%")], bo(true));
        ok("textlike", EN_US, &[t("a"), t("_\\")], bo(false));
        ok("textlike", EN_US, &[t("a"), t("a%\\")], bo(false));
        ok("textlike", EN_US, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("textlike", EN_US, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("textlike", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("textlike", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("textlike", EN_US, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("textlike", EN_US, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("textlike", EN_US, &[t("é"), t("%__")], bo(false));
        ok("textlike", EN_US, &[t("aé"), t("%è")], bo(false));
        ok("textlike", EN_US, &[t("ABC"), t("abc")], bo(false));
        ok("textlike", EN_US, &[t("ABC"), t("%C")], bo(true));
        ok("textlike", EN_US, &[t("été"), t("ÉTÉ")], bo(false));
        ok("textlike", EN_US, &[t("İ"), t("i%")], bo(false));
        ok("textlike", EN_US, &[t("\u{212a}"), t("k")], bo(false));
        ok("textlike", EN_US, &[t("AB"), t("ab\\")], bo(false));
        ok("textlike", UND_X_ICU, &[t(""), t("")], bo(true));
        ok("textlike", UND_X_ICU, &[t(""), t("a")], bo(false));
        ok("textlike", UND_X_ICU, &[t("abc"), t("ab")], bo(false));
        ok("textlike", UND_X_ICU, &[t("abc"), t("a%")], bo(true));
        ok("textlike", UND_X_ICU, &[t("abc"), t("a_c")], bo(true));
        ok("textlike", UND_X_ICU, &[t("abc"), t("_%_")], bo(true));
        ok("textlike", UND_X_ICU, &[t("abc"), t("a%d")], bo(false));
        ok("textlike", UND_X_ICU, &[t("abc"), t("%bc")], bo(true));
        ok("textlike", UND_X_ICU, &[t("abc"), t("%abc%")], bo(true));
        ok("textlike", UND_X_ICU, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("textlike", UND_X_ICU, &[t("abcabd"), t("%abd")], bo(true));
        ok("textlike", UND_X_ICU, &[t("aab"), t("a%ab")], bo(true));
        ok("textlike", UND_X_ICU, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("textlike", UND_X_ICU, &[t("abc"), t("a\\_c")], bo(false));
        ok("textlike", UND_X_ICU, &[t("abc"), t("abc\\")], bo(false));
        err("textlike", UND_X_ICU, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", UND_X_ICU, &[t("abc"), t("%\\b%")], bo(true));
        ok("textlike", UND_X_ICU, &[t("100%"), t("100\\%")], bo(true));
        ok("textlike", UND_X_ICU, &[t("a"), t("_\\")], bo(false));
        ok("textlike", UND_X_ICU, &[t("a"), t("a%\\")], bo(false));
        ok("textlike", UND_X_ICU, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("textlike", UND_X_ICU, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("textlike", UND_X_ICU, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("textlike", UND_X_ICU, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("textlike", UND_X_ICU, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("textlike", UND_X_ICU, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("textlike", UND_X_ICU, &[t("é"), t("%__")], bo(false));
        ok("textlike", UND_X_ICU, &[t("aé"), t("%è")], bo(false));
        ok("textlike", UND_X_ICU, &[t("ABC"), t("abc")], bo(false));
        ok("textlike", UND_X_ICU, &[t("ABC"), t("%C")], bo(true));
        ok("textlike", UND_X_ICU, &[t("été"), t("ÉTÉ")], bo(false));
        ok("textlike", UND_X_ICU, &[t("İ"), t("i%")], bo(false));
        ok("textlike", UND_X_ICU, &[t("\u{212a}"), t("k")], bo(false));
        ok("textlike", UND_X_ICU, &[t("AB"), t("ab\\")], bo(false));
        ok("textlike", PG_C_UTF8, &[t(""), t("")], bo(true));
        ok("textlike", PG_C_UTF8, &[t(""), t("a")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("ab")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("a%")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("a_c")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("_%_")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("a%d")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("%bc")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("%abc%")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("abcabd"), t("%abd")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("aab"), t("a%ab")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("a\\_c")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("abc"), t("abc\\")], bo(false));
        err("textlike", PG_C_UTF8, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textlike", PG_C_UTF8, &[t("abc"), t("%\\b%")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("100%"), t("100\\%")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("a"), t("_\\")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("a"), t("a%\\")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("é"), t("%__")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("aé"), t("%è")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("ABC"), t("abc")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("ABC"), t("%C")], bo(true));
        ok("textlike", PG_C_UTF8, &[t("été"), t("ÉTÉ")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("İ"), t("i%")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("\u{212a}"), t("k")], bo(false));
        ok("textlike", PG_C_UTF8, &[t("AB"), t("ab\\")], bo(false));
        ok("textnlike", DEFAULT, &[t(""), t("")], bo(false));
        ok("textnlike", DEFAULT, &[t(""), t("%")], bo(false));
        ok("textnlike", DEFAULT, &[t(""), t("%%")], bo(false));
        ok("textnlike", DEFAULT, &[t(""), t("_")], bo(true));
        ok("textnlike", DEFAULT, &[t(""), t("a")], bo(true));
        ok("textnlike", DEFAULT, &[t("a"), t("")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("abc")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("abd")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("ab")], bo(true));
        ok("textnlike", DEFAULT, &[t("ab"), t("abc")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("a%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%b%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("a%c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("a_c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("___")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("____")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("__")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("_%_")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%_%_%_%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%_%_%_%_%")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("a%b%c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("a%d")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("%d")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("%a")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("c%")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("%bc")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("ab%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("abc%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%abc")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%abc%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("abcd%")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("a%bcd")], bo(true));
        ok("textnlike", DEFAULT, &[t("abcabc"), t("%abc")], bo(false));
        ok("textnlike", DEFAULT, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("textnlike", DEFAULT, &[t("abcabc"), t("a%c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abcabc"), t("%b%b%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abcabc"), t("%b%b%b%")], bo(true));
        ok("textnlike", DEFAULT, &[t("abcabd"), t("%abd")], bo(false));
        ok("textnlike", DEFAULT, &[t("aaa"), t("%a%a%a")], bo(false));
        ok("textnlike", DEFAULT, &[t("aaa"), t("%a%a%a%a")], bo(true));
        ok("textnlike", DEFAULT, &[t("aab"), t("%ab")], bo(false));
        ok("textnlike", DEFAULT, &[t("aab"), t("a%ab")], bo(false));
        ok("textnlike", DEFAULT, &[t("mississippi"), t("%iss%ip%")], bo(false));
        ok("textnlike", DEFAULT, &[t("mississippi"), t("m%i%s%p%i")], bo(false));
        ok("textnlike", DEFAULT, &[t("mississippi"), t("%ss%ss%ss%")], bo(true));
        ok("textnlike", DEFAULT, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("textnlike", DEFAULT, &[t("a%c"), t("a\\%c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("a\\%c")], bo(true));
        ok("textnlike", DEFAULT, &[t("a_c"), t("a\\_c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("a\\_c")], bo(true));
        ok("textnlike", DEFAULT, &[t("a\\c"), t("a\\\\c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("a\\bc")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("\\a\\b\\c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("abc\\")], bo(true));
        ok("textnlike", DEFAULT, &[t("ab"), t("abc\\")], bo(true));
        err("textnlike", DEFAULT, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", DEFAULT, &[t("ab"), t("ab\\")], bo(true));
        err("textnlike", DEFAULT, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", DEFAULT, &[t(""), t("\\")], bo(true));
        err("textnlike", DEFAULT, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", DEFAULT, &[t("abc"), t("%\\c")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%\\b%")], bo(false));
        ok("textnlike", DEFAULT, &[t("abc"), t("%\\d")], bo(true));
        ok("textnlike", DEFAULT, &[t("a%"), t("a\\%")], bo(false));
        ok("textnlike", DEFAULT, &[t("a%"), t("%\\%")], bo(false));
        ok("textnlike", DEFAULT, &[t("100%"), t("100\\%")], bo(false));
        ok("textnlike", DEFAULT, &[t("100% sure"), t("%\\%%")], bo(false));
        ok("textnlike", DEFAULT, &[t("\\"), t("\\\\")], bo(false));
        err("textnlike", DEFAULT, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", DEFAULT, &[t("a"), t("_\\")], bo(true));
        err("textnlike", DEFAULT, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textnlike", DEFAULT, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textnlike", DEFAULT, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", DEFAULT, &[t("a"), t("a%\\")], bo(true));
        ok("textnlike", DEFAULT, &[t("a\\"), t("a%\\\\")], bo(false));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("h_llo%")], bo(false));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("h__llo%")], bo(true));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("%örld")], bo(false));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("hé%")], bo(false));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("hÉ%")], bo(true));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("___________")], bo(false));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("____________")], bo(true));
        ok("textnlike", DEFAULT, &[t("héllo wörld"), t("_____________")], bo(true));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(true));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(true));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(false));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(false));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(false));
        ok("textnlike", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(false));
        ok("textnlike", DEFAULT, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("textnlike", DEFAULT, &[t("a\u{1f600}b"), t("a__b")], bo(true));
        ok("textnlike", DEFAULT, &[t("a\u{1f600}b"), t("a%b")], bo(false));
        ok("textnlike", DEFAULT, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(false));
        ok("textnlike", DEFAULT, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("textnlike", DEFAULT, &[t("é"), t("_")], bo(false));
        ok("textnlike", DEFAULT, &[t("é"), t("__")], bo(true));
        ok("textnlike", DEFAULT, &[t("é"), t("%_")], bo(false));
        ok("textnlike", DEFAULT, &[t("é"), t("%__")], bo(true));
        ok("textnlike", DEFAULT, &[t("éè"), t("%è")], bo(false));
        ok("textnlike", DEFAULT, &[t("éè"), t("%_è")], bo(false));
        ok("textnlike", DEFAULT, &[t("èé"), t("%é")], bo(false));
        ok("textnlike", DEFAULT, &[t("aé"), t("%è")], bo(true));
        ok("textnlike", DEFAULT, &[t("é"), t("\\é")], bo(false));
        ok("textnlike", DEFAULT, &[t("é"), t("%\\é")], bo(false));
        ok("textnlike", DEFAULT, &[t("Ã©"), t("%é")], bo(true));
        ok("textnlike", DEFAULT, &[t("ABC"), t("abc")], bo(true));
        ok("textnlike", DEFAULT, &[t("abc"), t("ABC")], bo(true));
        ok("textnlike", DEFAULT, &[t("AbC"), t("aBc")], bo(true));
        ok("textnlike", DEFAULT, &[t("ABC"), t("a%")], bo(true));
        ok("textnlike", DEFAULT, &[t("ABC"), t("%C")], bo(false));
        ok("textnlike", DEFAULT, &[t("ABC"), t("_b_")], bo(true));
        ok("textnlike", DEFAULT, &[t("ABC"), t("%b%")], bo(true));
        ok("textnlike", DEFAULT, &[t("ÉTÉ"), t("été")], bo(true));
        ok("textnlike", DEFAULT, &[t("été"), t("ÉTÉ")], bo(true));
        ok("textnlike", DEFAULT, &[t("ÉTÉ"), t("%é")], bo(true));
        ok("textnlike", DEFAULT, &[t("STRASSE"), t("straße")], bo(true));
        ok("textnlike", DEFAULT, &[t("straße"), t("STRAẞE")], bo(true));
        ok("textnlike", DEFAULT, &[t("İ"), t("i%")], bo(true));
        ok("textnlike", DEFAULT, &[t("İ"), t("i\u{307}")], bo(true));
        ok("textnlike", DEFAULT, &[t("ΣΑΣ"), t("σας")], bo(true));
        ok("textnlike", DEFAULT, &[t("ΣΑΣ"), t("σασ")], bo(true));
        ok("textnlike", DEFAULT, &[t("\u{212a}"), t("k")], bo(true));
        ok("textnlike", DEFAULT, &[t("A%C"), t("a\\%c")], bo(true));
        ok("textnlike", DEFAULT, &[t("ABC"), t("a\\Bc")], bo(true));
        ok("textnlike", DEFAULT, &[t("ABC"), t("ab\\")], bo(true));
        ok("textnlike", DEFAULT, &[t("AB"), t("ab\\")], bo(true));
        ok("textnlike", C, &[t(""), t("")], bo(false));
        ok("textnlike", C, &[t(""), t("%")], bo(false));
        ok("textnlike", C, &[t(""), t("%%")], bo(false));
        ok("textnlike", C, &[t(""), t("_")], bo(true));
        ok("textnlike", C, &[t(""), t("a")], bo(true));
        ok("textnlike", C, &[t("a"), t("")], bo(true));
        ok("textnlike", C, &[t("abc"), t("abc")], bo(false));
        ok("textnlike", C, &[t("abc"), t("abd")], bo(true));
        ok("textnlike", C, &[t("abc"), t("ab")], bo(true));
        ok("textnlike", C, &[t("ab"), t("abc")], bo(true));
        ok("textnlike", C, &[t("abc"), t("%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("a%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%b%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("a%c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("a_c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("___")], bo(false));
        ok("textnlike", C, &[t("abc"), t("____")], bo(true));
        ok("textnlike", C, &[t("abc"), t("__")], bo(true));
        ok("textnlike", C, &[t("abc"), t("_%_")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%_%_%_%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%_%_%_%_%")], bo(true));
        ok("textnlike", C, &[t("abc"), t("a%b%c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("a%d")], bo(true));
        ok("textnlike", C, &[t("abc"), t("%d")], bo(true));
        ok("textnlike", C, &[t("abc"), t("%a")], bo(true));
        ok("textnlike", C, &[t("abc"), t("c%")], bo(true));
        ok("textnlike", C, &[t("abc"), t("%bc")], bo(false));
        ok("textnlike", C, &[t("abc"), t("ab%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("abc%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%abc")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%abc%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("abcd%")], bo(true));
        ok("textnlike", C, &[t("abc"), t("a%bcd")], bo(true));
        ok("textnlike", C, &[t("abcabc"), t("%abc")], bo(false));
        ok("textnlike", C, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("textnlike", C, &[t("abcabc"), t("a%c")], bo(false));
        ok("textnlike", C, &[t("abcabc"), t("%b%b%")], bo(false));
        ok("textnlike", C, &[t("abcabc"), t("%b%b%b%")], bo(true));
        ok("textnlike", C, &[t("abcabd"), t("%abd")], bo(false));
        ok("textnlike", C, &[t("aaa"), t("%a%a%a")], bo(false));
        ok("textnlike", C, &[t("aaa"), t("%a%a%a%a")], bo(true));
        ok("textnlike", C, &[t("aab"), t("%ab")], bo(false));
        ok("textnlike", C, &[t("aab"), t("a%ab")], bo(false));
        ok("textnlike", C, &[t("mississippi"), t("%iss%ip%")], bo(false));
        ok("textnlike", C, &[t("mississippi"), t("m%i%s%p%i")], bo(false));
        ok("textnlike", C, &[t("mississippi"), t("%ss%ss%ss%")], bo(true));
        ok("textnlike", C, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("textnlike", C, &[t("a%c"), t("a\\%c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("a\\%c")], bo(true));
        ok("textnlike", C, &[t("a_c"), t("a\\_c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("a\\_c")], bo(true));
        ok("textnlike", C, &[t("a\\c"), t("a\\\\c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("a\\bc")], bo(false));
        ok("textnlike", C, &[t("abc"), t("\\a\\b\\c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("abc\\")], bo(true));
        ok("textnlike", C, &[t("ab"), t("abc\\")], bo(true));
        err("textnlike", C, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", C, &[t("ab"), t("ab\\")], bo(true));
        err("textnlike", C, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", C, &[t(""), t("\\")], bo(true));
        err("textnlike", C, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", C, &[t("abc"), t("%\\c")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%\\b%")], bo(false));
        ok("textnlike", C, &[t("abc"), t("%\\d")], bo(true));
        ok("textnlike", C, &[t("a%"), t("a\\%")], bo(false));
        ok("textnlike", C, &[t("a%"), t("%\\%")], bo(false));
        ok("textnlike", C, &[t("100%"), t("100\\%")], bo(false));
        ok("textnlike", C, &[t("100% sure"), t("%\\%%")], bo(false));
        ok("textnlike", C, &[t("\\"), t("\\\\")], bo(false));
        err("textnlike", C, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", C, &[t("a"), t("_\\")], bo(true));
        err("textnlike", C, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textnlike", C, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("textnlike", C, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", C, &[t("a"), t("a%\\")], bo(true));
        ok("textnlike", C, &[t("a\\"), t("a%\\\\")], bo(false));
        ok("textnlike", C, &[t("héllo wörld"), t("h_llo%")], bo(false));
        ok("textnlike", C, &[t("héllo wörld"), t("h__llo%")], bo(true));
        ok("textnlike", C, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("textnlike", C, &[t("héllo wörld"), t("%örld")], bo(false));
        ok("textnlike", C, &[t("héllo wörld"), t("hé%")], bo(false));
        ok("textnlike", C, &[t("héllo wörld"), t("hÉ%")], bo(true));
        ok("textnlike", C, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("textnlike", C, &[t("héllo wörld"), t("___________")], bo(false));
        ok("textnlike", C, &[t("héllo wörld"), t("____________")], bo(true));
        ok("textnlike", C, &[t("héllo wörld"), t("_____________")], bo(true));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(true));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(true));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(false));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(false));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(false));
        ok("textnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(false));
        ok("textnlike", C, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("textnlike", C, &[t("a\u{1f600}b"), t("a__b")], bo(true));
        ok("textnlike", C, &[t("a\u{1f600}b"), t("a%b")], bo(false));
        ok("textnlike", C, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(false));
        ok("textnlike", C, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("textnlike", C, &[t("é"), t("_")], bo(false));
        ok("textnlike", C, &[t("é"), t("__")], bo(true));
        ok("textnlike", C, &[t("é"), t("%_")], bo(false));
        ok("textnlike", C, &[t("é"), t("%__")], bo(true));
        ok("textnlike", C, &[t("éè"), t("%è")], bo(false));
        ok("textnlike", C, &[t("éè"), t("%_è")], bo(false));
        ok("textnlike", C, &[t("èé"), t("%é")], bo(false));
        ok("textnlike", C, &[t("aé"), t("%è")], bo(true));
        ok("textnlike", C, &[t("é"), t("\\é")], bo(false));
        ok("textnlike", C, &[t("é"), t("%\\é")], bo(false));
        ok("textnlike", C, &[t("Ã©"), t("%é")], bo(true));
        ok("textnlike", C, &[t("ABC"), t("abc")], bo(true));
        ok("textnlike", C, &[t("abc"), t("ABC")], bo(true));
        ok("textnlike", C, &[t("AbC"), t("aBc")], bo(true));
        ok("textnlike", C, &[t("ABC"), t("a%")], bo(true));
        ok("textnlike", C, &[t("ABC"), t("%C")], bo(false));
        ok("textnlike", C, &[t("ABC"), t("_b_")], bo(true));
        ok("textnlike", C, &[t("ABC"), t("%b%")], bo(true));
        ok("textnlike", C, &[t("ÉTÉ"), t("été")], bo(true));
        ok("textnlike", C, &[t("été"), t("ÉTÉ")], bo(true));
        ok("textnlike", C, &[t("ÉTÉ"), t("%é")], bo(true));
        ok("textnlike", C, &[t("STRASSE"), t("straße")], bo(true));
        ok("textnlike", C, &[t("straße"), t("STRAẞE")], bo(true));
        ok("textnlike", C, &[t("İ"), t("i%")], bo(true));
        ok("textnlike", C, &[t("İ"), t("i\u{307}")], bo(true));
        ok("textnlike", C, &[t("ΣΑΣ"), t("σας")], bo(true));
        ok("textnlike", C, &[t("ΣΑΣ"), t("σασ")], bo(true));
        ok("textnlike", C, &[t("\u{212a}"), t("k")], bo(true));
        ok("textnlike", C, &[t("A%C"), t("a\\%c")], bo(true));
        ok("textnlike", C, &[t("ABC"), t("a\\Bc")], bo(true));
        ok("textnlike", C, &[t("ABC"), t("ab\\")], bo(true));
        ok("textnlike", C, &[t("AB"), t("ab\\")], bo(true));
        ok("textnlike", EN_US, &[t(""), t("")], bo(false));
        ok("textnlike", EN_US, &[t(""), t("a")], bo(true));
        ok("textnlike", EN_US, &[t("abc"), t("ab")], bo(true));
        ok("textnlike", EN_US, &[t("abc"), t("a%")], bo(false));
        ok("textnlike", EN_US, &[t("abc"), t("a_c")], bo(false));
        ok("textnlike", EN_US, &[t("abc"), t("_%_")], bo(false));
        ok("textnlike", EN_US, &[t("abc"), t("a%d")], bo(true));
        ok("textnlike", EN_US, &[t("abc"), t("%bc")], bo(false));
        ok("textnlike", EN_US, &[t("abc"), t("%abc%")], bo(false));
        ok("textnlike", EN_US, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("textnlike", EN_US, &[t("abcabd"), t("%abd")], bo(false));
        ok("textnlike", EN_US, &[t("aab"), t("a%ab")], bo(false));
        ok("textnlike", EN_US, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("textnlike", EN_US, &[t("abc"), t("a\\_c")], bo(true));
        ok("textnlike", EN_US, &[t("abc"), t("abc\\")], bo(true));
        err("textnlike", EN_US, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", EN_US, &[t("abc"), t("%\\b%")], bo(false));
        ok("textnlike", EN_US, &[t("100%"), t("100\\%")], bo(false));
        ok("textnlike", EN_US, &[t("a"), t("_\\")], bo(true));
        ok("textnlike", EN_US, &[t("a"), t("a%\\")], bo(true));
        ok("textnlike", EN_US, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("textnlike", EN_US, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("textnlike", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("textnlike", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("textnlike", EN_US, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("textnlike", EN_US, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("textnlike", EN_US, &[t("é"), t("%__")], bo(true));
        ok("textnlike", EN_US, &[t("aé"), t("%è")], bo(true));
        ok("textnlike", EN_US, &[t("ABC"), t("abc")], bo(true));
        ok("textnlike", EN_US, &[t("ABC"), t("%C")], bo(false));
        ok("textnlike", EN_US, &[t("été"), t("ÉTÉ")], bo(true));
        ok("textnlike", EN_US, &[t("İ"), t("i%")], bo(true));
        ok("textnlike", EN_US, &[t("\u{212a}"), t("k")], bo(true));
        ok("textnlike", EN_US, &[t("AB"), t("ab\\")], bo(true));
        ok("textnlike", UND_X_ICU, &[t(""), t("")], bo(false));
        ok("textnlike", UND_X_ICU, &[t(""), t("a")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("ab")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("a%")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("a_c")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("_%_")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("a%d")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("%bc")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("%abc%")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("abcabd"), t("%abd")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("aab"), t("a%ab")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("a\\_c")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("abc"), t("abc\\")], bo(true));
        err("textnlike", UND_X_ICU, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", UND_X_ICU, &[t("abc"), t("%\\b%")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("100%"), t("100\\%")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("a"), t("_\\")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("a"), t("a%\\")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("é"), t("%__")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("aé"), t("%è")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("ABC"), t("abc")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("ABC"), t("%C")], bo(false));
        ok("textnlike", UND_X_ICU, &[t("été"), t("ÉTÉ")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("İ"), t("i%")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("\u{212a}"), t("k")], bo(true));
        ok("textnlike", UND_X_ICU, &[t("AB"), t("ab\\")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t(""), t("")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t(""), t("a")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("ab")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("a%")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("a_c")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("_%_")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("a%d")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("%bc")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("%abc%")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("abcabd"), t("%abd")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("aab"), t("a%ab")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("a\\_c")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("abc\\")], bo(true));
        err("textnlike", PG_C_UTF8, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("textnlike", PG_C_UTF8, &[t("abc"), t("%\\b%")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("100%"), t("100\\%")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("a"), t("_\\")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("a"), t("a%\\")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("é"), t("%__")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("aé"), t("%è")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("ABC"), t("abc")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("ABC"), t("%C")], bo(false));
        ok("textnlike", PG_C_UTF8, &[t("été"), t("ÉTÉ")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("İ"), t("i%")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("\u{212a}"), t("k")], bo(true));
        ok("textnlike", PG_C_UTF8, &[t("AB"), t("ab\\")], bo(true));
    }

    #[test]
    #[rustfmt::skip]
    fn ilike_of_texts() {
        ok("texticlike", C, &[t(""), t("")], bo(true));
        ok("texticlike", C, &[t(""), t("%")], bo(true));
        ok("texticlike", C, &[t(""), t("%%")], bo(true));
        ok("texticlike", C, &[t(""), t("_")], bo(false));
        ok("texticlike", C, &[t(""), t("a")], bo(false));
        ok("texticlike", C, &[t("a"), t("")], bo(false));
        ok("texticlike", C, &[t("abc"), t("abc")], bo(true));
        ok("texticlike", C, &[t("abc"), t("abd")], bo(false));
        ok("texticlike", C, &[t("abc"), t("ab")], bo(false));
        ok("texticlike", C, &[t("ab"), t("abc")], bo(false));
        ok("texticlike", C, &[t("abc"), t("%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("a%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%b%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("a%c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("a_c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("___")], bo(true));
        ok("texticlike", C, &[t("abc"), t("____")], bo(false));
        ok("texticlike", C, &[t("abc"), t("__")], bo(false));
        ok("texticlike", C, &[t("abc"), t("_%_")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%_%_%_%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%_%_%_%_%")], bo(false));
        ok("texticlike", C, &[t("abc"), t("a%b%c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("a%d")], bo(false));
        ok("texticlike", C, &[t("abc"), t("%d")], bo(false));
        ok("texticlike", C, &[t("abc"), t("%a")], bo(false));
        ok("texticlike", C, &[t("abc"), t("c%")], bo(false));
        ok("texticlike", C, &[t("abc"), t("%bc")], bo(true));
        ok("texticlike", C, &[t("abc"), t("ab%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("abc%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%abc")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%abc%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("abcd%")], bo(false));
        ok("texticlike", C, &[t("abc"), t("a%bcd")], bo(false));
        ok("texticlike", C, &[t("abcabc"), t("%abc")], bo(true));
        ok("texticlike", C, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("texticlike", C, &[t("abcabc"), t("a%c")], bo(true));
        ok("texticlike", C, &[t("abcabc"), t("%b%b%")], bo(true));
        ok("texticlike", C, &[t("abcabc"), t("%b%b%b%")], bo(false));
        ok("texticlike", C, &[t("abcabd"), t("%abd")], bo(true));
        ok("texticlike", C, &[t("aaa"), t("%a%a%a")], bo(true));
        ok("texticlike", C, &[t("aaa"), t("%a%a%a%a")], bo(false));
        ok("texticlike", C, &[t("aab"), t("%ab")], bo(true));
        ok("texticlike", C, &[t("aab"), t("a%ab")], bo(true));
        ok("texticlike", C, &[t("mississippi"), t("%iss%ip%")], bo(true));
        ok("texticlike", C, &[t("mississippi"), t("m%i%s%p%i")], bo(true));
        ok("texticlike", C, &[t("mississippi"), t("%ss%ss%ss%")], bo(false));
        ok("texticlike", C, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("texticlike", C, &[t("a%c"), t("a\\%c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("a\\%c")], bo(false));
        ok("texticlike", C, &[t("a_c"), t("a\\_c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("a\\_c")], bo(false));
        ok("texticlike", C, &[t("a\\c"), t("a\\\\c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("a\\bc")], bo(true));
        ok("texticlike", C, &[t("abc"), t("\\a\\b\\c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("abc\\")], bo(false));
        ok("texticlike", C, &[t("ab"), t("abc\\")], bo(false));
        err("texticlike", C, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", C, &[t("ab"), t("ab\\")], bo(false));
        err("texticlike", C, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", C, &[t(""), t("\\")], bo(false));
        err("texticlike", C, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", C, &[t("abc"), t("%\\c")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%\\b%")], bo(true));
        ok("texticlike", C, &[t("abc"), t("%\\d")], bo(false));
        ok("texticlike", C, &[t("a%"), t("a\\%")], bo(true));
        ok("texticlike", C, &[t("a%"), t("%\\%")], bo(true));
        ok("texticlike", C, &[t("100%"), t("100\\%")], bo(true));
        ok("texticlike", C, &[t("100% sure"), t("%\\%%")], bo(true));
        ok("texticlike", C, &[t("\\"), t("\\\\")], bo(true));
        err("texticlike", C, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", C, &[t("a"), t("_\\")], bo(false));
        err("texticlike", C, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticlike", C, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticlike", C, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", C, &[t("a"), t("a%\\")], bo(false));
        ok("texticlike", C, &[t("a\\"), t("a%\\\\")], bo(true));
        ok("texticlike", C, &[t("héllo wörld"), t("h_llo%")], bo(true));
        ok("texticlike", C, &[t("héllo wörld"), t("h__llo%")], bo(false));
        ok("texticlike", C, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("texticlike", C, &[t("héllo wörld"), t("%örld")], bo(true));
        ok("texticlike", C, &[t("héllo wörld"), t("hé%")], bo(true));
        ok("texticlike", C, &[t("héllo wörld"), t("hÉ%")], bo(false));
        ok("texticlike", C, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("texticlike", C, &[t("héllo wörld"), t("___________")], bo(true));
        ok("texticlike", C, &[t("héllo wörld"), t("____________")], bo(false));
        ok("texticlike", C, &[t("héllo wörld"), t("_____________")], bo(false));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(false));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(false));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(true));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(true));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(true));
        ok("texticlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(true));
        ok("texticlike", C, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("texticlike", C, &[t("a\u{1f600}b"), t("a__b")], bo(false));
        ok("texticlike", C, &[t("a\u{1f600}b"), t("a%b")], bo(true));
        ok("texticlike", C, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(true));
        ok("texticlike", C, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("texticlike", C, &[t("é"), t("_")], bo(true));
        ok("texticlike", C, &[t("é"), t("__")], bo(false));
        ok("texticlike", C, &[t("é"), t("%_")], bo(true));
        ok("texticlike", C, &[t("é"), t("%__")], bo(false));
        ok("texticlike", C, &[t("éè"), t("%è")], bo(true));
        ok("texticlike", C, &[t("éè"), t("%_è")], bo(true));
        ok("texticlike", C, &[t("èé"), t("%é")], bo(true));
        ok("texticlike", C, &[t("aé"), t("%è")], bo(false));
        ok("texticlike", C, &[t("é"), t("\\é")], bo(true));
        ok("texticlike", C, &[t("é"), t("%\\é")], bo(true));
        ok("texticlike", C, &[t("Ã©"), t("%é")], bo(false));
        ok("texticlike", C, &[t("ABC"), t("abc")], bo(true));
        ok("texticlike", C, &[t("abc"), t("ABC")], bo(true));
        ok("texticlike", C, &[t("AbC"), t("aBc")], bo(true));
        ok("texticlike", C, &[t("ABC"), t("a%")], bo(true));
        ok("texticlike", C, &[t("ABC"), t("%C")], bo(true));
        ok("texticlike", C, &[t("ABC"), t("_b_")], bo(true));
        ok("texticlike", C, &[t("ABC"), t("%b%")], bo(true));
        ok("texticlike", C, &[t("ÉTÉ"), t("été")], bo(false));
        ok("texticlike", C, &[t("été"), t("ÉTÉ")], bo(false));
        ok("texticlike", C, &[t("ÉTÉ"), t("%é")], bo(false));
        ok("texticlike", C, &[t("STRASSE"), t("straße")], bo(false));
        ok("texticlike", C, &[t("straße"), t("STRAẞE")], bo(false));
        ok("texticlike", C, &[t("İ"), t("i%")], bo(false));
        ok("texticlike", C, &[t("İ"), t("i\u{307}")], bo(false));
        ok("texticlike", C, &[t("ΣΑΣ"), t("σας")], bo(false));
        ok("texticlike", C, &[t("ΣΑΣ"), t("σασ")], bo(false));
        ok("texticlike", C, &[t("\u{212a}"), t("k")], bo(false));
        ok("texticlike", C, &[t("A%C"), t("a\\%c")], bo(true));
        ok("texticlike", C, &[t("ABC"), t("a\\Bc")], bo(true));
        err("texticlike", C, &[t("ABC"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", C, &[t("AB"), t("ab\\")], bo(false));
        ok("texticlike", POSIX, &[t(""), t("")], bo(true));
        ok("texticlike", POSIX, &[t(""), t("a")], bo(false));
        ok("texticlike", POSIX, &[t("abc"), t("ab")], bo(false));
        ok("texticlike", POSIX, &[t("abc"), t("a%")], bo(true));
        ok("texticlike", POSIX, &[t("abc"), t("a_c")], bo(true));
        ok("texticlike", POSIX, &[t("abc"), t("_%_")], bo(true));
        ok("texticlike", POSIX, &[t("abc"), t("a%d")], bo(false));
        ok("texticlike", POSIX, &[t("abc"), t("%bc")], bo(true));
        ok("texticlike", POSIX, &[t("abc"), t("%abc%")], bo(true));
        ok("texticlike", POSIX, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("texticlike", POSIX, &[t("abcabd"), t("%abd")], bo(true));
        ok("texticlike", POSIX, &[t("aab"), t("a%ab")], bo(true));
        ok("texticlike", POSIX, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("texticlike", POSIX, &[t("abc"), t("a\\_c")], bo(false));
        ok("texticlike", POSIX, &[t("abc"), t("abc\\")], bo(false));
        err("texticlike", POSIX, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", POSIX, &[t("abc"), t("%\\b%")], bo(true));
        ok("texticlike", POSIX, &[t("100%"), t("100\\%")], bo(true));
        ok("texticlike", POSIX, &[t("a"), t("_\\")], bo(false));
        ok("texticlike", POSIX, &[t("a"), t("a%\\")], bo(false));
        ok("texticlike", POSIX, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("texticlike", POSIX, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("texticlike", POSIX, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("texticlike", POSIX, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("texticlike", POSIX, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("texticlike", POSIX, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("texticlike", POSIX, &[t("é"), t("%__")], bo(false));
        ok("texticlike", POSIX, &[t("aé"), t("%è")], bo(false));
        ok("texticlike", POSIX, &[t("ABC"), t("abc")], bo(true));
        ok("texticlike", POSIX, &[t("ABC"), t("%C")], bo(true));
        ok("texticlike", POSIX, &[t("été"), t("ÉTÉ")], bo(false));
        ok("texticlike", POSIX, &[t("İ"), t("i%")], bo(false));
        ok("texticlike", POSIX, &[t("\u{212a}"), t("k")], bo(false));
        ok("texticlike", POSIX, &[t("AB"), t("ab\\")], bo(false));
        ok("texticlike", UCS_BASIC, &[t(""), t("")], bo(true));
        ok("texticlike", UCS_BASIC, &[t(""), t("a")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("ab")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("a%")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("a_c")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("_%_")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("a%d")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("%bc")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("%abc%")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("abcabd"), t("%abd")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("aab"), t("a%ab")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("a\\_c")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("abc"), t("abc\\")], bo(false));
        err("texticlike", UCS_BASIC, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", UCS_BASIC, &[t("abc"), t("%\\b%")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("100%"), t("100\\%")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("a"), t("_\\")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("a"), t("a%\\")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("é"), t("%__")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("aé"), t("%è")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("ABC"), t("abc")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("ABC"), t("%C")], bo(true));
        ok("texticlike", UCS_BASIC, &[t("été"), t("ÉTÉ")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("İ"), t("i%")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("\u{212a}"), t("k")], bo(false));
        ok("texticlike", UCS_BASIC, &[t("AB"), t("ab\\")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t(""), t("")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t(""), t("%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t(""), t("%%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t(""), t("_")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t(""), t("a")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("a"), t("")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("abc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("abd")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("ab")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("ab"), t("abc")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%b%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a%c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a_c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("___")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("____")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("__")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("_%_")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%_%_%_%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%_%_%_%_%")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a%b%c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a%d")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%d")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%a")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("c%")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%bc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("ab%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("abc%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%abc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%abc%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("abcd%")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a%bcd")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abcabc"), t("%abc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abcabc"), t("a%c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abcabc"), t("%b%b%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abcabc"), t("%b%b%b%")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("abcabd"), t("%abd")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("aaa"), t("%a%a%a")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("aaa"), t("%a%a%a%a")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("aab"), t("%ab")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("aab"), t("a%ab")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("mississippi"), t("%iss%ip%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("mississippi"), t("m%i%s%p%i")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("mississippi"), t("%ss%ss%ss%")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("a%c"), t("a\\%c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a\\%c")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("a_c"), t("a\\_c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a\\_c")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("a\\c"), t("a\\\\c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("a\\bc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("\\a\\b\\c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("abc\\")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("ab"), t("abc\\")], bo(false));
        err("texticlike", PG_C_UTF8, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_C_UTF8, &[t("ab"), t("ab\\")], bo(false));
        err("texticlike", PG_C_UTF8, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_C_UTF8, &[t(""), t("\\")], bo(false));
        err("texticlike", PG_C_UTF8, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%\\c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%\\b%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("%\\d")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("a%"), t("a\\%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("a%"), t("%\\%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("100%"), t("100\\%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("100% sure"), t("%\\%%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("\\"), t("\\\\")], bo(true));
        err("texticlike", PG_C_UTF8, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_C_UTF8, &[t("a"), t("_\\")], bo(false));
        err("texticlike", PG_C_UTF8, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticlike", PG_C_UTF8, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticlike", PG_C_UTF8, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_C_UTF8, &[t("a"), t("a%\\")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("a\\"), t("a%\\\\")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("h_llo%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("h__llo%")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("%örld")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("hé%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("hÉ%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("___________")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("____________")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("héllo wörld"), t("_____________")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a__b")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a%b")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("é"), t("_")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("é"), t("__")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("é"), t("%_")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("é"), t("%__")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("éè"), t("%è")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("éè"), t("%_è")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("èé"), t("%é")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("aé"), t("%è")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("é"), t("\\é")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("é"), t("%\\é")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("Ã©"), t("%é")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("ABC"), t("abc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("abc"), t("ABC")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("AbC"), t("aBc")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("ABC"), t("a%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("ABC"), t("%C")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("ABC"), t("_b_")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("ABC"), t("%b%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("ÉTÉ"), t("été")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("été"), t("ÉTÉ")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("ÉTÉ"), t("%é")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("STRASSE"), t("straße")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("straße"), t("STRAẞE")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("İ"), t("i%")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("İ"), t("i\u{307}")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("ΣΑΣ"), t("σας")], bo(false));
        ok("texticlike", PG_C_UTF8, &[t("ΣΑΣ"), t("σασ")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("\u{212a}"), t("k")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("A%C"), t("a\\%c")], bo(true));
        ok("texticlike", PG_C_UTF8, &[t("ABC"), t("a\\Bc")], bo(true));
        err("texticlike", PG_C_UTF8, &[t("ABC"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_C_UTF8, &[t("AB"), t("ab\\")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t(""), t("")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t(""), t("%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t(""), t("%%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t(""), t("_")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t(""), t("a")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("a"), t("")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("abc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("abd")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("ab"), t("abc")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%b%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a%c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a_c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("___")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("____")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("__")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("_%_")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%_%_%_%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%_%_%_%_%")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a%b%c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a%d")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%d")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%a")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("c%")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%bc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("ab%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("abc%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%abc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%abc%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("abcd%")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a%bcd")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abcabc"), t("%abc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abcabc"), t("a%c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abcabc"), t("%b%b%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abcabc"), t("%b%b%b%")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("abcabd"), t("%abd")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("aaa"), t("%a%a%a")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("aaa"), t("%a%a%a%a")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("aab"), t("%ab")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("aab"), t("a%ab")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("mississippi"), t("%iss%ip%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("mississippi"), t("m%i%s%p%i")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("mississippi"), t("%ss%ss%ss%")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("a%c"), t("a\\%c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a\\%c")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("a_c"), t("a\\_c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a\\_c")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("a\\c"), t("a\\\\c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("a\\bc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("\\a\\b\\c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("abc\\")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("ab"), t("abc\\")], bo(false));
        err("texticlike", PG_UNICODE_FAST, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_UNICODE_FAST, &[t("ab"), t("ab\\")], bo(false));
        err("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_UNICODE_FAST, &[t(""), t("\\")], bo(false));
        err("texticlike", PG_UNICODE_FAST, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%\\c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%\\b%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("%\\d")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("a%"), t("a\\%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("a%"), t("%\\%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("100%"), t("100\\%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("100% sure"), t("%\\%%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("\\"), t("\\\\")], bo(true));
        err("texticlike", PG_UNICODE_FAST, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_UNICODE_FAST, &[t("a"), t("_\\")], bo(false));
        err("texticlike", PG_UNICODE_FAST, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticlike", PG_UNICODE_FAST, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticlike", PG_UNICODE_FAST, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_UNICODE_FAST, &[t("a"), t("a%\\")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("a\\"), t("a%\\\\")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("h_llo%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("h__llo%")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("%örld")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("hé%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("hÉ%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("___________")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("____________")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("_____________")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("a__b")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("a%b")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("é"), t("_")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("é"), t("__")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("é"), t("%_")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("é"), t("%__")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("éè"), t("%è")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("éè"), t("%_è")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("èé"), t("%é")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("aé"), t("%è")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("é"), t("\\é")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("é"), t("%\\é")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("Ã©"), t("%é")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("ABC"), t("abc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("abc"), t("ABC")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("AbC"), t("aBc")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ABC"), t("a%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ABC"), t("%C")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ABC"), t("_b_")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ABC"), t("%b%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ÉTÉ"), t("été")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("été"), t("ÉTÉ")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ÉTÉ"), t("%é")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("STRASSE"), t("straße")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("straße"), t("STRAẞE")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("İ"), t("i%")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("İ"), t("i\u{307}")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ΣΑΣ"), t("σας")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ΣΑΣ"), t("σασ")], bo(false));
        ok("texticlike", PG_UNICODE_FAST, &[t("\u{212a}"), t("k")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("A%C"), t("a\\%c")], bo(true));
        ok("texticlike", PG_UNICODE_FAST, &[t("ABC"), t("a\\Bc")], bo(true));
        err("texticlike", PG_UNICODE_FAST, &[t("ABC"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticlike", PG_UNICODE_FAST, &[t("AB"), t("ab\\")], bo(false));
        ok("texticnlike", C, &[t(""), t("")], bo(false));
        ok("texticnlike", C, &[t(""), t("%")], bo(false));
        ok("texticnlike", C, &[t(""), t("%%")], bo(false));
        ok("texticnlike", C, &[t(""), t("_")], bo(true));
        ok("texticnlike", C, &[t(""), t("a")], bo(true));
        ok("texticnlike", C, &[t("a"), t("")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("abc")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("abd")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("ab")], bo(true));
        ok("texticnlike", C, &[t("ab"), t("abc")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("a%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%b%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("a%c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("a_c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("___")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("____")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("__")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("_%_")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%_%_%_%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%_%_%_%_%")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("a%b%c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("a%d")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("%d")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("%a")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("c%")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("%bc")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("ab%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("abc%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%abc")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%abc%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("abcd%")], bo(true));
        ok("texticnlike", C, &[t("abc"), t("a%bcd")], bo(true));
        ok("texticnlike", C, &[t("abcabc"), t("%abc")], bo(false));
        ok("texticnlike", C, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("texticnlike", C, &[t("abcabc"), t("a%c")], bo(false));
        ok("texticnlike", C, &[t("abcabc"), t("%b%b%")], bo(false));
        ok("texticnlike", C, &[t("abcabc"), t("%b%b%b%")], bo(true));
        ok("texticnlike", C, &[t("abcabd"), t("%abd")], bo(false));
        ok("texticnlike", C, &[t("aaa"), t("%a%a%a")], bo(false));
        ok("texticnlike", C, &[t("aaa"), t("%a%a%a%a")], bo(true));
        ok("texticnlike", C, &[t("aab"), t("%ab")], bo(false));
        ok("texticnlike", C, &[t("aab"), t("a%ab")], bo(false));
        ok("texticnlike", C, &[t("mississippi"), t("%iss%ip%")], bo(false));
        ok("texticnlike", C, &[t("mississippi"), t("m%i%s%p%i")], bo(false));
        ok("texticnlike", C, &[t("mississippi"), t("%ss%ss%ss%")], bo(true));
        ok("texticnlike", C, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("texticnlike", C, &[t("a%c"), t("a\\%c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("a\\%c")], bo(true));
        ok("texticnlike", C, &[t("a_c"), t("a\\_c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("a\\_c")], bo(true));
        ok("texticnlike", C, &[t("a\\c"), t("a\\\\c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("a\\bc")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("\\a\\b\\c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("abc\\")], bo(true));
        ok("texticnlike", C, &[t("ab"), t("abc\\")], bo(true));
        err("texticnlike", C, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", C, &[t("ab"), t("ab\\")], bo(true));
        err("texticnlike", C, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", C, &[t(""), t("\\")], bo(true));
        err("texticnlike", C, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", C, &[t("abc"), t("%\\c")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%\\b%")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("%\\d")], bo(true));
        ok("texticnlike", C, &[t("a%"), t("a\\%")], bo(false));
        ok("texticnlike", C, &[t("a%"), t("%\\%")], bo(false));
        ok("texticnlike", C, &[t("100%"), t("100\\%")], bo(false));
        ok("texticnlike", C, &[t("100% sure"), t("%\\%%")], bo(false));
        ok("texticnlike", C, &[t("\\"), t("\\\\")], bo(false));
        err("texticnlike", C, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", C, &[t("a"), t("_\\")], bo(true));
        err("texticnlike", C, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticnlike", C, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticnlike", C, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", C, &[t("a"), t("a%\\")], bo(true));
        ok("texticnlike", C, &[t("a\\"), t("a%\\\\")], bo(false));
        ok("texticnlike", C, &[t("héllo wörld"), t("h_llo%")], bo(false));
        ok("texticnlike", C, &[t("héllo wörld"), t("h__llo%")], bo(true));
        ok("texticnlike", C, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("texticnlike", C, &[t("héllo wörld"), t("%örld")], bo(false));
        ok("texticnlike", C, &[t("héllo wörld"), t("hé%")], bo(false));
        ok("texticnlike", C, &[t("héllo wörld"), t("hÉ%")], bo(true));
        ok("texticnlike", C, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("texticnlike", C, &[t("héllo wörld"), t("___________")], bo(false));
        ok("texticnlike", C, &[t("héllo wörld"), t("____________")], bo(true));
        ok("texticnlike", C, &[t("héllo wörld"), t("_____________")], bo(true));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(true));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(true));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(false));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(false));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(false));
        ok("texticnlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(false));
        ok("texticnlike", C, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("texticnlike", C, &[t("a\u{1f600}b"), t("a__b")], bo(true));
        ok("texticnlike", C, &[t("a\u{1f600}b"), t("a%b")], bo(false));
        ok("texticnlike", C, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(false));
        ok("texticnlike", C, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("texticnlike", C, &[t("é"), t("_")], bo(false));
        ok("texticnlike", C, &[t("é"), t("__")], bo(true));
        ok("texticnlike", C, &[t("é"), t("%_")], bo(false));
        ok("texticnlike", C, &[t("é"), t("%__")], bo(true));
        ok("texticnlike", C, &[t("éè"), t("%è")], bo(false));
        ok("texticnlike", C, &[t("éè"), t("%_è")], bo(false));
        ok("texticnlike", C, &[t("èé"), t("%é")], bo(false));
        ok("texticnlike", C, &[t("aé"), t("%è")], bo(true));
        ok("texticnlike", C, &[t("é"), t("\\é")], bo(false));
        ok("texticnlike", C, &[t("é"), t("%\\é")], bo(false));
        ok("texticnlike", C, &[t("Ã©"), t("%é")], bo(true));
        ok("texticnlike", C, &[t("ABC"), t("abc")], bo(false));
        ok("texticnlike", C, &[t("abc"), t("ABC")], bo(false));
        ok("texticnlike", C, &[t("AbC"), t("aBc")], bo(false));
        ok("texticnlike", C, &[t("ABC"), t("a%")], bo(false));
        ok("texticnlike", C, &[t("ABC"), t("%C")], bo(false));
        ok("texticnlike", C, &[t("ABC"), t("_b_")], bo(false));
        ok("texticnlike", C, &[t("ABC"), t("%b%")], bo(false));
        ok("texticnlike", C, &[t("ÉTÉ"), t("été")], bo(true));
        ok("texticnlike", C, &[t("été"), t("ÉTÉ")], bo(true));
        ok("texticnlike", C, &[t("ÉTÉ"), t("%é")], bo(true));
        ok("texticnlike", C, &[t("STRASSE"), t("straße")], bo(true));
        ok("texticnlike", C, &[t("straße"), t("STRAẞE")], bo(true));
        ok("texticnlike", C, &[t("İ"), t("i%")], bo(true));
        ok("texticnlike", C, &[t("İ"), t("i\u{307}")], bo(true));
        ok("texticnlike", C, &[t("ΣΑΣ"), t("σας")], bo(true));
        ok("texticnlike", C, &[t("ΣΑΣ"), t("σασ")], bo(true));
        ok("texticnlike", C, &[t("\u{212a}"), t("k")], bo(true));
        ok("texticnlike", C, &[t("A%C"), t("a\\%c")], bo(false));
        ok("texticnlike", C, &[t("ABC"), t("a\\Bc")], bo(false));
        err("texticnlike", C, &[t("ABC"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", C, &[t("AB"), t("ab\\")], bo(true));
        ok("texticnlike", POSIX, &[t(""), t("")], bo(false));
        ok("texticnlike", POSIX, &[t(""), t("a")], bo(true));
        ok("texticnlike", POSIX, &[t("abc"), t("ab")], bo(true));
        ok("texticnlike", POSIX, &[t("abc"), t("a%")], bo(false));
        ok("texticnlike", POSIX, &[t("abc"), t("a_c")], bo(false));
        ok("texticnlike", POSIX, &[t("abc"), t("_%_")], bo(false));
        ok("texticnlike", POSIX, &[t("abc"), t("a%d")], bo(true));
        ok("texticnlike", POSIX, &[t("abc"), t("%bc")], bo(false));
        ok("texticnlike", POSIX, &[t("abc"), t("%abc%")], bo(false));
        ok("texticnlike", POSIX, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("texticnlike", POSIX, &[t("abcabd"), t("%abd")], bo(false));
        ok("texticnlike", POSIX, &[t("aab"), t("a%ab")], bo(false));
        ok("texticnlike", POSIX, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("texticnlike", POSIX, &[t("abc"), t("a\\_c")], bo(true));
        ok("texticnlike", POSIX, &[t("abc"), t("abc\\")], bo(true));
        err("texticnlike", POSIX, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", POSIX, &[t("abc"), t("%\\b%")], bo(false));
        ok("texticnlike", POSIX, &[t("100%"), t("100\\%")], bo(false));
        ok("texticnlike", POSIX, &[t("a"), t("_\\")], bo(true));
        ok("texticnlike", POSIX, &[t("a"), t("a%\\")], bo(true));
        ok("texticnlike", POSIX, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("texticnlike", POSIX, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("texticnlike", POSIX, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("texticnlike", POSIX, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("texticnlike", POSIX, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("texticnlike", POSIX, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("texticnlike", POSIX, &[t("é"), t("%__")], bo(true));
        ok("texticnlike", POSIX, &[t("aé"), t("%è")], bo(true));
        ok("texticnlike", POSIX, &[t("ABC"), t("abc")], bo(false));
        ok("texticnlike", POSIX, &[t("ABC"), t("%C")], bo(false));
        ok("texticnlike", POSIX, &[t("été"), t("ÉTÉ")], bo(true));
        ok("texticnlike", POSIX, &[t("İ"), t("i%")], bo(true));
        ok("texticnlike", POSIX, &[t("\u{212a}"), t("k")], bo(true));
        ok("texticnlike", POSIX, &[t("AB"), t("ab\\")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t(""), t("")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t(""), t("a")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("ab")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("a%")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("a_c")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("_%_")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("a%d")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("%bc")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("%abc%")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("abcabd"), t("%abd")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("aab"), t("a%ab")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("a\\_c")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("abc\\")], bo(true));
        err("texticnlike", UCS_BASIC, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", UCS_BASIC, &[t("abc"), t("%\\b%")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("100%"), t("100\\%")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("a"), t("_\\")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("a"), t("a%\\")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("é"), t("%__")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("aé"), t("%è")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("ABC"), t("abc")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("ABC"), t("%C")], bo(false));
        ok("texticnlike", UCS_BASIC, &[t("été"), t("ÉTÉ")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("İ"), t("i%")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("\u{212a}"), t("k")], bo(true));
        ok("texticnlike", UCS_BASIC, &[t("AB"), t("ab\\")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t(""), t("")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t(""), t("%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t(""), t("%%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t(""), t("_")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t(""), t("a")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("a"), t("")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("abc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("abd")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("ab")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("ab"), t("abc")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%b%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a%c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a_c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("___")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("____")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("__")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("_%_")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%_%_%_%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%_%_%_%_%")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a%b%c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a%d")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%d")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%a")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("c%")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%bc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("ab%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("abc%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%abc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%abc%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("abcd%")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a%bcd")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abcabc"), t("%abc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abcabc"), t("a%c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abcabc"), t("%b%b%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abcabc"), t("%b%b%b%")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("abcabd"), t("%abd")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("aaa"), t("%a%a%a")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("aaa"), t("%a%a%a%a")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("aab"), t("%ab")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("aab"), t("a%ab")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("mississippi"), t("%iss%ip%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("mississippi"), t("m%i%s%p%i")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("mississippi"), t("%ss%ss%ss%")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("a%c"), t("a\\%c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a\\%c")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("a_c"), t("a\\_c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a\\_c")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("a\\c"), t("a\\\\c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("a\\bc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("\\a\\b\\c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("abc\\")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("ab"), t("abc\\")], bo(true));
        err("texticnlike", PG_C_UTF8, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_C_UTF8, &[t("ab"), t("ab\\")], bo(true));
        err("texticnlike", PG_C_UTF8, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_C_UTF8, &[t(""), t("\\")], bo(true));
        err("texticnlike", PG_C_UTF8, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%\\c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%\\b%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("%\\d")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("a%"), t("a\\%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("a%"), t("%\\%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("100%"), t("100\\%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("100% sure"), t("%\\%%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("\\"), t("\\\\")], bo(false));
        err("texticnlike", PG_C_UTF8, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_C_UTF8, &[t("a"), t("_\\")], bo(true));
        err("texticnlike", PG_C_UTF8, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticnlike", PG_C_UTF8, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticnlike", PG_C_UTF8, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_C_UTF8, &[t("a"), t("a%\\")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("a\\"), t("a%\\\\")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("h_llo%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("h__llo%")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("%örld")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("hé%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("hÉ%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("___________")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("____________")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("héllo wörld"), t("_____________")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a__b")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a%b")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("é"), t("_")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("é"), t("__")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("é"), t("%_")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("é"), t("%__")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("éè"), t("%è")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("éè"), t("%_è")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("èé"), t("%é")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("aé"), t("%è")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("é"), t("\\é")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("é"), t("%\\é")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("Ã©"), t("%é")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("ABC"), t("abc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("abc"), t("ABC")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("AbC"), t("aBc")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("ABC"), t("a%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("ABC"), t("%C")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("ABC"), t("_b_")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("ABC"), t("%b%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("ÉTÉ"), t("été")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("été"), t("ÉTÉ")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("ÉTÉ"), t("%é")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("STRASSE"), t("straße")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("straße"), t("STRAẞE")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("İ"), t("i%")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("İ"), t("i\u{307}")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("ΣΑΣ"), t("σας")], bo(true));
        ok("texticnlike", PG_C_UTF8, &[t("ΣΑΣ"), t("σασ")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("\u{212a}"), t("k")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("A%C"), t("a\\%c")], bo(false));
        ok("texticnlike", PG_C_UTF8, &[t("ABC"), t("a\\Bc")], bo(false));
        err("texticnlike", PG_C_UTF8, &[t("ABC"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_C_UTF8, &[t("AB"), t("ab\\")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t(""), t("")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t(""), t("%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t(""), t("%%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t(""), t("_")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t(""), t("a")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a"), t("")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("abc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("abd")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("ab")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ab"), t("abc")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%b%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a%c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a_c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("___")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("____")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("__")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("_%_")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%_%_%_%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%_%_%_%_%")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a%b%c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a%d")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%d")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%a")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("c%")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%bc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("ab%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("abc%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%abc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%abc%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("abcd%")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a%bcd")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abcabc"), t("%abc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abcabc"), t("a%c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abcabc"), t("%b%b%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abcabc"), t("%b%b%b%")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abcabd"), t("%abd")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("aaa"), t("%a%a%a")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("aaa"), t("%a%a%a%a")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("aab"), t("%ab")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("aab"), t("a%ab")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("mississippi"), t("%iss%ip%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("mississippi"), t("m%i%s%p%i")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("mississippi"), t("%ss%ss%ss%")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a%c"), t("a\\%c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a\\%c")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a_c"), t("a\\_c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a\\_c")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a\\c"), t("a\\\\c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("a\\bc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("\\a\\b\\c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("abc\\")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ab"), t("abc\\")], bo(true));
        err("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_UNICODE_FAST, &[t("ab"), t("ab\\")], bo(true));
        err("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_UNICODE_FAST, &[t(""), t("\\")], bo(true));
        err("texticnlike", PG_UNICODE_FAST, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%\\c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%\\b%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("%\\d")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a%"), t("a\\%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a%"), t("%\\%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("100%"), t("100\\%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("100% sure"), t("%\\%%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\\"), t("\\\\")], bo(false));
        err("texticnlike", PG_UNICODE_FAST, &[t("\\"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_UNICODE_FAST, &[t("a"), t("_\\")], bo(true));
        err("texticnlike", PG_UNICODE_FAST, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticnlike", PG_UNICODE_FAST, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        err("texticnlike", PG_UNICODE_FAST, &[t("ab"), t("a%\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_UNICODE_FAST, &[t("a"), t("a%\\")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a\\"), t("a%\\\\")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("h_llo%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("h__llo%")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("%örld")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("hé%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("hÉ%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("___________")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("____________")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("héllo wörld"), t("_____________")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("__")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("_\u{672c}_")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("a__b")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("a%b")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("_\u{1f600}_")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("é"), t("_")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("é"), t("__")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("é"), t("%_")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("é"), t("%__")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("éè"), t("%è")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("éè"), t("%_è")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("èé"), t("%é")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("aé"), t("%è")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("é"), t("\\é")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("é"), t("%\\é")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("Ã©"), t("%é")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ABC"), t("abc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("abc"), t("ABC")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("AbC"), t("aBc")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ABC"), t("a%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ABC"), t("%C")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ABC"), t("_b_")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ABC"), t("%b%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ÉTÉ"), t("été")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("été"), t("ÉTÉ")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ÉTÉ"), t("%é")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("STRASSE"), t("straße")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("straße"), t("STRAẞE")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("İ"), t("i%")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("İ"), t("i\u{307}")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ΣΑΣ"), t("σας")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ΣΑΣ"), t("σασ")], bo(true));
        ok("texticnlike", PG_UNICODE_FAST, &[t("\u{212a}"), t("k")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("A%C"), t("a\\%c")], bo(false));
        ok("texticnlike", PG_UNICODE_FAST, &[t("ABC"), t("a\\Bc")], bo(false));
        err("texticnlike", PG_UNICODE_FAST, &[t("ABC"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        ok("texticnlike", PG_UNICODE_FAST, &[t("AB"), t("ab\\")], bo(true));
    }

    #[test]
    #[rustfmt::skip]
    fn like_of_names_and_byteas() {
        ok("namelike", C, &[t(""), t("")], bo(true));
        ok("namelike", C, &[t(""), t("%%")], bo(true));
        ok("namelike", C, &[t(""), t("a")], bo(false));
        ok("namelike", C, &[t("abc"), t("abc")], bo(true));
        ok("namelike", C, &[t("abc"), t("ab")], bo(false));
        ok("namelike", C, &[t("abc"), t("%")], bo(true));
        ok("namelike", C, &[t("abc"), t("a%")], bo(true));
        ok("namelike", C, &[t("abc"), t("%b%")], bo(true));
        ok("namelike", C, &[t("abc"), t("a_c")], bo(true));
        ok("namelike", C, &[t("abc"), t("____")], bo(false));
        ok("namelike", C, &[t("abc"), t("_%_")], bo(true));
        ok("namelike", C, &[t("abc"), t("%_%_%_%_%")], bo(false));
        ok("namelike", C, &[t("abc"), t("a%d")], bo(false));
        ok("namelike", C, &[t("abc"), t("%a")], bo(false));
        ok("namelike", C, &[t("abc"), t("%bc")], bo(true));
        ok("namelike", C, &[t("abc"), t("abc%")], bo(true));
        ok("namelike", C, &[t("abc"), t("%abc%")], bo(true));
        ok("namelike", C, &[t("abc"), t("a%bcd")], bo(false));
        ok("namelike", C, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("namelike", C, &[t("abcabc"), t("%b%b%")], bo(true));
        ok("namelike", C, &[t("abcabd"), t("%abd")], bo(true));
        ok("namelike", C, &[t("aaa"), t("%a%a%a%a")], bo(false));
        ok("namelike", C, &[t("aab"), t("a%ab")], bo(true));
        ok("namelike", C, &[t("mississippi"), t("m%i%s%p%i")], bo(true));
        ok("namelike", C, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("namelike", C, &[t("abc"), t("a\\%c")], bo(false));
        ok("namelike", C, &[t("abc"), t("a\\_c")], bo(false));
        ok("namelike", C, &[t("abc"), t("a\\bc")], bo(true));
        ok("namelike", C, &[t("abc"), t("abc\\")], bo(false));
        err("namelike", C, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        err("namelike", C, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        err("namelike", C, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("namelike", C, &[t("abc"), t("%\\b%")], bo(true));
        ok("namelike", C, &[t("a%"), t("a\\%")], bo(true));
        ok("namelike", C, &[t("100%"), t("100\\%")], bo(true));
        ok("namelike", C, &[t("\\"), t("\\\\")], bo(true));
        ok("namelike", C, &[t("a"), t("_\\")], bo(false));
        err("namelike", C, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        ok("namelike", C, &[t("a"), t("a%\\")], bo(false));
        ok("namelike", C, &[t("héllo wörld"), t("h_llo%")], bo(true));
        ok("namelike", C, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("namelike", C, &[t("héllo wörld"), t("hé%")], bo(true));
        ok("namelike", C, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("namelike", C, &[t("héllo wörld"), t("____________")], bo(false));
        ok("namelike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("namelike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(false));
        ok("namelike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("namelike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(true));
        ok("namelike", C, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("namelike", C, &[t("a\u{1f600}b"), t("a%b")], bo(true));
        ok("namelike", C, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("namelike", C, &[t("é"), t("__")], bo(false));
        ok("namelike", C, &[t("é"), t("%__")], bo(false));
        ok("namelike", C, &[t("éè"), t("%_è")], bo(true));
        ok("namelike", C, &[t("aé"), t("%è")], bo(false));
        ok("namelike", C, &[t("é"), t("%\\é")], bo(true));
        ok("namelike", C, &[t("ABC"), t("abc")], bo(false));
        ok("namelike", C, &[t("AbC"), t("aBc")], bo(false));
        ok("namelike", C, &[t("ABC"), t("%C")], bo(true));
        ok("namelike", C, &[t("ABC"), t("%b%")], bo(false));
        ok("namelike", C, &[t("été"), t("ÉTÉ")], bo(false));
        ok("namelike", C, &[t("STRASSE"), t("straße")], bo(false));
        ok("namelike", C, &[t("İ"), t("i%")], bo(false));
        ok("namelike", C, &[t("ΣΑΣ"), t("σας")], bo(false));
        ok("namelike", C, &[t("\u{212a}"), t("k")], bo(false));
        ok("namelike", C, &[t("ABC"), t("a\\Bc")], bo(false));
        ok("namelike", C, &[t("AB"), t("ab\\")], bo(false));
        ok("namenlike", C, &[t(""), t("")], bo(false));
        ok("namenlike", C, &[t(""), t("%%")], bo(false));
        ok("namenlike", C, &[t(""), t("a")], bo(true));
        ok("namenlike", C, &[t("abc"), t("abc")], bo(false));
        ok("namenlike", C, &[t("abc"), t("ab")], bo(true));
        ok("namenlike", C, &[t("abc"), t("%")], bo(false));
        ok("namenlike", C, &[t("abc"), t("a%")], bo(false));
        ok("namenlike", C, &[t("abc"), t("%b%")], bo(false));
        ok("namenlike", C, &[t("abc"), t("a_c")], bo(false));
        ok("namenlike", C, &[t("abc"), t("____")], bo(true));
        ok("namenlike", C, &[t("abc"), t("_%_")], bo(false));
        ok("namenlike", C, &[t("abc"), t("%_%_%_%_%")], bo(true));
        ok("namenlike", C, &[t("abc"), t("a%d")], bo(true));
        ok("namenlike", C, &[t("abc"), t("%a")], bo(true));
        ok("namenlike", C, &[t("abc"), t("%bc")], bo(false));
        ok("namenlike", C, &[t("abc"), t("abc%")], bo(false));
        ok("namenlike", C, &[t("abc"), t("%abc%")], bo(false));
        ok("namenlike", C, &[t("abc"), t("a%bcd")], bo(true));
        ok("namenlike", C, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("namenlike", C, &[t("abcabc"), t("%b%b%")], bo(false));
        ok("namenlike", C, &[t("abcabd"), t("%abd")], bo(false));
        ok("namenlike", C, &[t("aaa"), t("%a%a%a%a")], bo(true));
        ok("namenlike", C, &[t("aab"), t("a%ab")], bo(false));
        ok("namenlike", C, &[t("mississippi"), t("m%i%s%p%i")], bo(false));
        ok("namenlike", C, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("namenlike", C, &[t("abc"), t("a\\%c")], bo(true));
        ok("namenlike", C, &[t("abc"), t("a\\_c")], bo(true));
        ok("namenlike", C, &[t("abc"), t("a\\bc")], bo(false));
        ok("namenlike", C, &[t("abc"), t("abc\\")], bo(true));
        err("namenlike", C, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        err("namenlike", C, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        err("namenlike", C, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("namenlike", C, &[t("abc"), t("%\\b%")], bo(false));
        ok("namenlike", C, &[t("a%"), t("a\\%")], bo(false));
        ok("namenlike", C, &[t("100%"), t("100\\%")], bo(false));
        ok("namenlike", C, &[t("\\"), t("\\\\")], bo(false));
        ok("namenlike", C, &[t("a"), t("_\\")], bo(true));
        err("namenlike", C, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        ok("namenlike", C, &[t("a"), t("a%\\")], bo(true));
        ok("namenlike", C, &[t("héllo wörld"), t("h_llo%")], bo(false));
        ok("namenlike", C, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("namenlike", C, &[t("héllo wörld"), t("hé%")], bo(false));
        ok("namenlike", C, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("namenlike", C, &[t("héllo wörld"), t("____________")], bo(true));
        ok("namenlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("namenlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(true));
        ok("namenlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("namenlike", C, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(false));
        ok("namenlike", C, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("namenlike", C, &[t("a\u{1f600}b"), t("a%b")], bo(false));
        ok("namenlike", C, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("namenlike", C, &[t("é"), t("__")], bo(true));
        ok("namenlike", C, &[t("é"), t("%__")], bo(true));
        ok("namenlike", C, &[t("éè"), t("%_è")], bo(false));
        ok("namenlike", C, &[t("aé"), t("%è")], bo(true));
        ok("namenlike", C, &[t("é"), t("%\\é")], bo(false));
        ok("namenlike", C, &[t("ABC"), t("abc")], bo(true));
        ok("namenlike", C, &[t("AbC"), t("aBc")], bo(true));
        ok("namenlike", C, &[t("ABC"), t("%C")], bo(false));
        ok("namenlike", C, &[t("ABC"), t("%b%")], bo(true));
        ok("namenlike", C, &[t("été"), t("ÉTÉ")], bo(true));
        ok("namenlike", C, &[t("STRASSE"), t("straße")], bo(true));
        ok("namenlike", C, &[t("İ"), t("i%")], bo(true));
        ok("namenlike", C, &[t("ΣΑΣ"), t("σας")], bo(true));
        ok("namenlike", C, &[t("\u{212a}"), t("k")], bo(true));
        ok("namenlike", C, &[t("ABC"), t("a\\Bc")], bo(true));
        ok("namenlike", C, &[t("AB"), t("ab\\")], bo(true));
        ok("namelike", EN_US, &[t(""), t("%")], bo(true));
        ok("namelike", EN_US, &[t("abc"), t("abd")], bo(false));
        ok("namelike", EN_US, &[t("abc"), t("%c")], bo(true));
        ok("namelike", EN_US, &[t("abc"), t("__")], bo(false));
        ok("namelike", EN_US, &[t("abc"), t("%d")], bo(false));
        ok("namelike", EN_US, &[t("abc"), t("%abc")], bo(true));
        ok("namelike", EN_US, &[t("abcabc"), t("a%c")], bo(true));
        ok("namelike", EN_US, &[t("aab"), t("%ab")], bo(true));
        ok("namelike", EN_US, &[t("a%c"), t("a\\%c")], bo(true));
        ok("namelike", EN_US, &[t("abc"), t("\\a\\b\\c")], bo(true));
        ok("namelike", EN_US, &[t(""), t("\\")], bo(false));
        ok("namelike", EN_US, &[t("a%"), t("%\\%")], bo(true));
        err("namelike", EN_US, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        ok("namelike", EN_US, &[t("héllo wörld"), t("h__llo%")], bo(false));
        ok("namelike", EN_US, &[t("héllo wörld"), t("___________")], bo(true));
        ok("namelike", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(true));
        ok("namelike", EN_US, &[t("a\u{1f600}b"), t("a__b")], bo(false));
        ok("namelike", EN_US, &[t("é"), t("%_")], bo(true));
        ok("namelike", EN_US, &[t("é"), t("\\é")], bo(true));
        ok("namelike", EN_US, &[t("ABC"), t("a%")], bo(false));
        ok("namelike", EN_US, &[t("ÉTÉ"), t("%é")], bo(false));
        ok("namelike", EN_US, &[t("ΣΑΣ"), t("σασ")], bo(false));
        ok("namenlike", EN_US, &[t(""), t("%")], bo(false));
        ok("namenlike", EN_US, &[t("abc"), t("abd")], bo(true));
        ok("namenlike", EN_US, &[t("abc"), t("%c")], bo(false));
        ok("namenlike", EN_US, &[t("abc"), t("__")], bo(true));
        ok("namenlike", EN_US, &[t("abc"), t("%d")], bo(true));
        ok("namenlike", EN_US, &[t("abc"), t("%abc")], bo(false));
        ok("namenlike", EN_US, &[t("abcabc"), t("a%c")], bo(false));
        ok("namenlike", EN_US, &[t("aab"), t("%ab")], bo(false));
        ok("namenlike", EN_US, &[t("a%c"), t("a\\%c")], bo(false));
        ok("namenlike", EN_US, &[t("abc"), t("\\a\\b\\c")], bo(false));
        ok("namenlike", EN_US, &[t(""), t("\\")], bo(true));
        ok("namenlike", EN_US, &[t("a%"), t("%\\%")], bo(false));
        err("namenlike", EN_US, &[t("ab"), t("_\\")], "22025", "LIKE pattern must not end with escape character");
        ok("namenlike", EN_US, &[t("héllo wörld"), t("h__llo%")], bo(true));
        ok("namenlike", EN_US, &[t("héllo wörld"), t("___________")], bo(false));
        ok("namenlike", EN_US, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{672c}%")], bo(false));
        ok("namenlike", EN_US, &[t("a\u{1f600}b"), t("a__b")], bo(true));
        ok("namenlike", EN_US, &[t("é"), t("%_")], bo(false));
        ok("namenlike", EN_US, &[t("é"), t("\\é")], bo(false));
        ok("namenlike", EN_US, &[t("ABC"), t("a%")], bo(true));
        ok("namenlike", EN_US, &[t("ÉTÉ"), t("%é")], bo(true));
        ok("namenlike", EN_US, &[t("ΣΑΣ"), t("σασ")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t(""), t("")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t(""), t("%%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t(""), t("a")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("abc")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("ab")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("a%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("%b%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("a_c")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("____")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("_%_")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("%_%_%_%_%")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("a%d")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("%a")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("%bc")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("abc%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("%abc%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("a%bcd")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abcabc"), t("abc%abc")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abcabc"), t("%b%b%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abcabd"), t("%abd")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("aaa"), t("%a%a%a%a")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("aab"), t("a%ab")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("mississippi"), t("m%i%s%p%i")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("mississippi"), t("mis_iss_ppi")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("a\\%c")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("a\\_c")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("a\\bc")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("abc\\")], bo(false));
        err("nameiclike", PG_C_UTF8, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        err("nameiclike", PG_C_UTF8, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        err("nameiclike", PG_C_UTF8, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("nameiclike", PG_C_UTF8, &[t("abc"), t("%\\b%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("a%"), t("a\\%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("100%"), t("100\\%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("\\"), t("\\\\")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("a"), t("_\\")], bo(false));
        err("nameiclike", PG_C_UTF8, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        ok("nameiclike", PG_C_UTF8, &[t("a"), t("a%\\")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("héllo wörld"), t("h_llo%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("héllo wörld"), t("%ö%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("héllo wörld"), t("hé%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("héllo wörld"), t("_é_________")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("héllo wörld"), t("____________")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a_b")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a%b")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("é"), t("__")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("é"), t("%__")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("éè"), t("%_è")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("aé"), t("%è")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("é"), t("%\\é")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("ABC"), t("abc")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("AbC"), t("aBc")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("ABC"), t("%C")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("ABC"), t("%b%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("été"), t("ÉTÉ")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("STRASSE"), t("straße")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("İ"), t("i%")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("ΣΑΣ"), t("σας")], bo(false));
        ok("nameiclike", PG_C_UTF8, &[t("\u{212a}"), t("k")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("ABC"), t("a\\Bc")], bo(true));
        ok("nameiclike", PG_C_UTF8, &[t("AB"), t("ab\\")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t(""), t("")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t(""), t("%%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t(""), t("a")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("abc")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("ab")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("a%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("%b%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("a_c")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("____")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("_%_")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("%_%_%_%_%")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("a%d")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("%a")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("%bc")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("abc%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("%abc%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("a%bcd")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abcabc"), t("abc%abc")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abcabc"), t("%b%b%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abcabd"), t("%abd")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("aaa"), t("%a%a%a%a")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("aab"), t("a%ab")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("mississippi"), t("m%i%s%p%i")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("mississippi"), t("mis_iss_ppi")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("a\\%c")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("a\\_c")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("a\\bc")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("abc\\")], bo(true));
        err("nameicnlike", PG_C_UTF8, &[t("abc"), t("ab\\")], "22025", "LIKE pattern must not end with escape character");
        err("nameicnlike", PG_C_UTF8, &[t("abc"), t("%\\")], "22025", "LIKE pattern must not end with escape character");
        err("nameicnlike", PG_C_UTF8, &[t("a"), t("\\")], "22025", "LIKE pattern must not end with escape character");
        ok("nameicnlike", PG_C_UTF8, &[t("abc"), t("%\\b%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("a%"), t("a\\%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("100%"), t("100\\%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("\\"), t("\\\\")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("a"), t("_\\")], bo(true));
        err("nameicnlike", PG_C_UTF8, &[t("ab"), t("%_\\")], "22025", "LIKE pattern must not end with escape character");
        ok("nameicnlike", PG_C_UTF8, &[t("a"), t("a%\\")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("héllo wörld"), t("h_llo%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("héllo wörld"), t("%ö%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("héllo wörld"), t("hé%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("héllo wörld"), t("_é_________")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("héllo wörld"), t("____________")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("___")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("____")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}_\u{8a9e}")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("%\u{8a9e}")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a_b")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("a%b")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("a\u{1f600}b"), t("%\u{1f600}")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("é"), t("__")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("é"), t("%__")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("éè"), t("%_è")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("aé"), t("%è")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("é"), t("%\\é")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("ABC"), t("abc")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("AbC"), t("aBc")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("ABC"), t("%C")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("ABC"), t("%b%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("été"), t("ÉTÉ")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("STRASSE"), t("straße")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("İ"), t("i%")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("ΣΑΣ"), t("σας")], bo(true));
        ok("nameicnlike", PG_C_UTF8, &[t("\u{212a}"), t("k")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("ABC"), t("a\\Bc")], bo(false));
        ok("nameicnlike", PG_C_UTF8, &[t("AB"), t("ab\\")], bo(true));
        ok("bytealike", DEFAULT, &[bx(""), bx("")], bo(true));
        ok("bytealike", DEFAULT, &[bx(""), bx("25")], bo(true));
        ok("bytealike", DEFAULT, &[bx(""), bx("2525")], bo(true));
        ok("bytealike", DEFAULT, &[bx(""), bx("5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx(""), bx("61")], bo(false));
        ok("bytealike", DEFAULT, &[bx("61"), bx("")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("616263")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("616264")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("6162")], bo(false));
        ok("bytealike", DEFAULT, &[bx("6162"), bx("616263")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("25")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("2525")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("6125")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("2563")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("256225")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("612563")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("615f63")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("5f5f5f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("5f5f5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("5f255f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("255f255f255f25")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("255f255f255f255f25")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("6125622563")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("612564")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("2564")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("2561")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("6325")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("256263")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("616225")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("61626325")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("25616263")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("2561626325")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("6162636425")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("6125626364")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263616263"), bx("25616263")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263616263"), bx("61626325616263")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263616263"), bx("612563")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263616263"), bx("2562256225")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263616263"), bx("25622562256225")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263616264"), bx("25616264")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616161"), bx("256125612561")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616161"), bx("2561256125612561")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616162"), bx("256162")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616162"), bx("61256162")], bo(true));
        ok("bytealike", DEFAULT, &[bx("6d69737369737369707069"), bx("2569737325697025")], bo(true));
        ok("bytealike", DEFAULT, &[bx("6d69737369737369707069"), bx("6d2569257325702569")], bo(true));
        ok("bytealike", DEFAULT, &[bx("6d69737369737369707069"), bx("25737325737325737325")], bo(false));
        ok("bytealike", DEFAULT, &[bx("6d69737369737369707069"), bx("6d69735f6973735f707069")], bo(true));
        ok("bytealike", DEFAULT, &[bx("612563"), bx("615c2563")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("615c2563")], bo(false));
        ok("bytealike", DEFAULT, &[bx("615f63"), bx("615c5f63")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("615c5f63")], bo(false));
        ok("bytealike", DEFAULT, &[bx("615c63"), bx("615c5c63")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("615c6263")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("5c615c625c63")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("6162635c")], bo(false));
        ok("bytealike", DEFAULT, &[bx("6162"), bx("6162635c")], bo(false));
        err("bytealike", DEFAULT, &[bx("616263"), bx("61625c")], "22025", "LIKE pattern must not end with escape character");
        ok("bytealike", DEFAULT, &[bx("6162"), bx("61625c")], bo(false));
        err("bytealike", DEFAULT, &[bx("616263"), bx("255c")], "22025", "LIKE pattern must not end with escape character");
        ok("bytealike", DEFAULT, &[bx(""), bx("5c")], bo(false));
        err("bytealike", DEFAULT, &[bx("61"), bx("5c")], "22025", "LIKE pattern must not end with escape character");
        ok("bytealike", DEFAULT, &[bx("616263"), bx("255c63")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("255c6225")], bo(true));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("255c64")], bo(false));
        ok("bytealike", DEFAULT, &[bx("6125"), bx("615c25")], bo(true));
        ok("bytealike", DEFAULT, &[bx("6125"), bx("255c25")], bo(true));
        ok("bytealike", DEFAULT, &[bx("31303025"), bx("3130305c25")], bo(true));
        ok("bytealike", DEFAULT, &[bx("313030252073757265"), bx("255c2525")], bo(true));
        ok("bytealike", DEFAULT, &[bx("5c"), bx("5c5c")], bo(true));
        err("bytealike", DEFAULT, &[bx("5c"), bx("5c")], "22025", "LIKE pattern must not end with escape character");
        ok("bytealike", DEFAULT, &[bx("61"), bx("5f5c")], bo(false));
        err("bytealike", DEFAULT, &[bx("6162"), bx("5f5c")], "22025", "LIKE pattern must not end with escape character");
        err("bytealike", DEFAULT, &[bx("6162"), bx("255f5c")], "22025", "LIKE pattern must not end with escape character");
        err("bytealike", DEFAULT, &[bx("6162"), bx("61255c")], "22025", "LIKE pattern must not end with escape character");
        ok("bytealike", DEFAULT, &[bx("61"), bx("61255c")], bo(false));
        ok("bytealike", DEFAULT, &[bx("615c"), bx("61255c5c")], bo(true));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("685f6c6c6f25")], bo(false));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("685f5f6c6c6f25")], bo(true));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("25c3b625")], bo(true));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("25c3b6726c64")], bo(true));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("68c3a925")], bo(true));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("68c38925")], bo(false));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5fc3a95f5f5f5f5f5f5f5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5f5f5f5f5f5f5f5f5f5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5f5f5f5f5f5f5f5f5f5f5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5f5f5f5f5f5f5f5f5f5f5f5f5f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5f5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5f5f5f5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("25e69cac25")], bo(true));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("e697a55fe8aa9e")], bo(false));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("e697a525")], bo(true));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("25e8aa9e")], bo(true));
        ok("bytealike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5fe69cac5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("61f09f988062"), bx("615f62")], bo(false));
        ok("bytealike", DEFAULT, &[bx("61f09f988062"), bx("615f5f62")], bo(false));
        ok("bytealike", DEFAULT, &[bx("61f09f988062"), bx("612562")], bo(true));
        ok("bytealike", DEFAULT, &[bx("61f09f988062"), bx("5ff09f98805f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("61f09f988062"), bx("25f09f9880")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("5f5f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("255f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("255f5f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9c3a8"), bx("25c3a8")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9c3a8"), bx("255fc3a8")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a8c3a9"), bx("25c3a9")], bo(true));
        ok("bytealike", DEFAULT, &[bx("61c3a9"), bx("25c3a8")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("5cc3a9")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("255cc3a9")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c383c2a9"), bx("25c3a9")], bo(false));
        ok("bytealike", DEFAULT, &[bx("414243"), bx("616263")], bo(false));
        ok("bytealike", DEFAULT, &[bx("616263"), bx("414243")], bo(false));
        ok("bytealike", DEFAULT, &[bx("416243"), bx("614263")], bo(false));
        ok("bytealike", DEFAULT, &[bx("414243"), bx("6125")], bo(false));
        ok("bytealike", DEFAULT, &[bx("414243"), bx("2543")], bo(true));
        ok("bytealike", DEFAULT, &[bx("414243"), bx("5f625f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("414243"), bx("256225")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c38954c389"), bx("c3a974c3a9")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c3a974c3a9"), bx("c38954c389")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c38954c389"), bx("25c3a9")], bo(false));
        ok("bytealike", DEFAULT, &[bx("53545241535345"), bx("73747261c39f65")], bo(false));
        ok("bytealike", DEFAULT, &[bx("73747261c39f65"), bx("53545241e1ba9e45")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c4b0"), bx("6925")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c4b0"), bx("69cc87")], bo(false));
        ok("bytealike", DEFAULT, &[bx("cea3ce91cea3"), bx("cf83ceb1cf82")], bo(false));
        ok("bytealike", DEFAULT, &[bx("cea3ce91cea3"), bx("cf83ceb1cf83")], bo(false));
        ok("bytealike", DEFAULT, &[bx("e284aa"), bx("6b")], bo(false));
        ok("bytealike", DEFAULT, &[bx("412543"), bx("615c2563")], bo(false));
        ok("bytealike", DEFAULT, &[bx("414243"), bx("615c4263")], bo(false));
        ok("bytealike", DEFAULT, &[bx("414243"), bx("61625c")], bo(false));
        ok("bytealike", DEFAULT, &[bx("4142"), bx("61625c")], bo(false));
        ok("byteanlike", DEFAULT, &[bx(""), bx("")], bo(false));
        ok("byteanlike", DEFAULT, &[bx(""), bx("25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx(""), bx("2525")], bo(false));
        ok("byteanlike", DEFAULT, &[bx(""), bx("5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx(""), bx("61")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("61"), bx("")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("616263")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("616264")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("6162")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("6162"), bx("616263")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("2525")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("6125")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("2563")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("256225")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("612563")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("615f63")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("5f5f5f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("5f5f5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("5f255f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("255f255f255f25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("255f255f255f255f25")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("6125622563")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("612564")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("2564")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("2561")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("6325")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("256263")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("616225")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("61626325")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("25616263")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("2561626325")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("6162636425")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("6125626364")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263616263"), bx("25616263")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263616263"), bx("61626325616263")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263616263"), bx("612563")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263616263"), bx("2562256225")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263616263"), bx("25622562256225")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263616264"), bx("25616264")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616161"), bx("256125612561")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616161"), bx("2561256125612561")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616162"), bx("256162")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616162"), bx("61256162")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("6d69737369737369707069"), bx("2569737325697025")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("6d69737369737369707069"), bx("6d2569257325702569")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("6d69737369737369707069"), bx("25737325737325737325")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("6d69737369737369707069"), bx("6d69735f6973735f707069")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("612563"), bx("615c2563")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("615c2563")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("615f63"), bx("615c5f63")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("615c5f63")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("615c63"), bx("615c5c63")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("615c6263")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("5c615c625c63")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("6162635c")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("6162"), bx("6162635c")], bo(true));
        err("byteanlike", DEFAULT, &[bx("616263"), bx("61625c")], "22025", "LIKE pattern must not end with escape character");
        ok("byteanlike", DEFAULT, &[bx("6162"), bx("61625c")], bo(true));
        err("byteanlike", DEFAULT, &[bx("616263"), bx("255c")], "22025", "LIKE pattern must not end with escape character");
        ok("byteanlike", DEFAULT, &[bx(""), bx("5c")], bo(true));
        err("byteanlike", DEFAULT, &[bx("61"), bx("5c")], "22025", "LIKE pattern must not end with escape character");
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("255c63")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("255c6225")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("255c64")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("6125"), bx("615c25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("6125"), bx("255c25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("31303025"), bx("3130305c25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("313030252073757265"), bx("255c2525")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("5c"), bx("5c5c")], bo(false));
        err("byteanlike", DEFAULT, &[bx("5c"), bx("5c")], "22025", "LIKE pattern must not end with escape character");
        ok("byteanlike", DEFAULT, &[bx("61"), bx("5f5c")], bo(true));
        err("byteanlike", DEFAULT, &[bx("6162"), bx("5f5c")], "22025", "LIKE pattern must not end with escape character");
        err("byteanlike", DEFAULT, &[bx("6162"), bx("255f5c")], "22025", "LIKE pattern must not end with escape character");
        err("byteanlike", DEFAULT, &[bx("6162"), bx("61255c")], "22025", "LIKE pattern must not end with escape character");
        ok("byteanlike", DEFAULT, &[bx("61"), bx("61255c")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("615c"), bx("61255c5c")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("685f6c6c6f25")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("685f5f6c6c6f25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("25c3b625")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("25c3b6726c64")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("68c3a925")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("68c38925")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5fc3a95f5f5f5f5f5f5f5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5f5f5f5f5f5f5f5f5f5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5f5f5f5f5f5f5f5f5f5f5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("5f5f5f5f5f5f5f5f5f5f5f5f5f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5f5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5f5f5f5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("25e69cac25")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("e697a55fe8aa9e")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("e697a525")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("25e8aa9e")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("5fe69cac5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("61f09f988062"), bx("615f62")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("61f09f988062"), bx("615f5f62")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("61f09f988062"), bx("612562")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("61f09f988062"), bx("5ff09f98805f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("61f09f988062"), bx("25f09f9880")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("5f5f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("255f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("255f5f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9c3a8"), bx("25c3a8")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9c3a8"), bx("255fc3a8")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a8c3a9"), bx("25c3a9")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("61c3a9"), bx("25c3a8")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("5cc3a9")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("255cc3a9")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c383c2a9"), bx("25c3a9")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("414243"), bx("616263")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("616263"), bx("414243")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("416243"), bx("614263")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("414243"), bx("6125")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("414243"), bx("2543")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("414243"), bx("5f625f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("414243"), bx("256225")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c38954c389"), bx("c3a974c3a9")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c3a974c3a9"), bx("c38954c389")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c38954c389"), bx("25c3a9")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("53545241535345"), bx("73747261c39f65")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("73747261c39f65"), bx("53545241e1ba9e45")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c4b0"), bx("6925")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c4b0"), bx("69cc87")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("cea3ce91cea3"), bx("cf83ceb1cf82")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("cea3ce91cea3"), bx("cf83ceb1cf83")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("e284aa"), bx("6b")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("412543"), bx("615c2563")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("414243"), bx("615c4263")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("414243"), bx("61625c")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("4142"), bx("61625c")], bo(true));
        ok("bytealike", DEFAULT, &[bx("000102"), bx("0025")], bo(true));
        ok("bytealike", DEFAULT, &[bx("000102"), bx("5f015f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("000102"), bx("2502")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("5f5f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("25a9")], bo(true));
        ok("bytealike", DEFAULT, &[bx("c3a9"), bx("c35f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("fffe"), bx("ff5cfe")], bo(true));
        err("bytealike", DEFAULT, &[bx("fffe"), bx("255c")], "22025", "LIKE pattern must not end with escape character");
        ok("bytealike", DEFAULT, &[bx("80"), bx("5f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("610062"), bx("615f62")], bo(true));
        ok("bytealike", DEFAULT, &[bx("e697a5"), bx("5f5f5f")], bo(true));
        ok("bytealike", DEFAULT, &[bx("e697a5"), bx("5f")], bo(false));
        ok("bytealike", DEFAULT, &[bx("e697a5"), bx("259725")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("000102"), bx("0025")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("000102"), bx("5f015f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("000102"), bx("2502")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("5f5f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("25a9")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("c3a9"), bx("c35f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("fffe"), bx("ff5cfe")], bo(false));
        err("byteanlike", DEFAULT, &[bx("fffe"), bx("255c")], "22025", "LIKE pattern must not end with escape character");
        ok("byteanlike", DEFAULT, &[bx("80"), bx("5f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("610062"), bx("615f62")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("e697a5"), bx("5f5f5f")], bo(false));
        ok("byteanlike", DEFAULT, &[bx("e697a5"), bx("5f")], bo(true));
        ok("byteanlike", DEFAULT, &[bx("e697a5"), bx("259725")], bo(false));
    }

    #[test]
    #[rustfmt::skip]
    fn escape_characters() {
        ok("like_escape", DEFAULT, &[t("abc"), t("")], t("abc"));
        ok("like_escape", DEFAULT, &[t("a\\bc"), t("")], t("a\\\\bc"));
        ok("like_escape", DEFAULT, &[t("\\"), t("")], t("\\\\"));
        ok("like_escape", DEFAULT, &[t(""), t("")], t(""));
        ok("like_escape", DEFAULT, &[t("a\\\\b"), t("")], t("a\\\\\\\\b"));
        ok("like_escape", DEFAULT, &[t("abc"), t("\\")], t("abc"));
        ok("like_escape", DEFAULT, &[t("a\\%c"), t("\\")], t("a\\%c"));
        ok("like_escape", DEFAULT, &[t(""), t("\\")], t(""));
        ok("like_escape", DEFAULT, &[t(""), t("x")], t(""));
        ok("like_escape", DEFAULT, &[t("abc"), t("x")], t("abc"));
        ok("like_escape", DEFAULT, &[t("axbc"), t("x")], t("a\\bc"));
        ok("like_escape", DEFAULT, &[t("axxbc"), t("x")], t("a\\xbc"));
        ok("like_escape", DEFAULT, &[t("ax%c"), t("x")], t("a\\%c"));
        ok("like_escape", DEFAULT, &[t("ax_c"), t("x")], t("a\\_c"));
        ok("like_escape", DEFAULT, &[t("a\\bc"), t("x")], t("a\\\\bc"));
        ok("like_escape", DEFAULT, &[t("ax\\bc"), t("x")], t("a\\\\bc"));
        ok("like_escape", DEFAULT, &[t("abcx"), t("x")], t("abc\\"));
        ok("like_escape", DEFAULT, &[t("x"), t("x")], t("\\"));
        ok("like_escape", DEFAULT, &[t("xx"), t("x")], t("\\x"));
        ok("like_escape", DEFAULT, &[t("xxx"), t("x")], t("\\x\\"));
        ok("like_escape", DEFAULT, &[t("a\\"), t("x")], t("a\\\\"));
        ok("like_escape", DEFAULT, &[t("ax\\"), t("x")], t("a\\\\"));
        ok("like_escape", DEFAULT, &[t("a\\xb"), t("x")], t("a\\\\\\b"));
        ok("like_escape", DEFAULT, &[t("a%b_c"), t("%")], t("a\\b_c"));
        ok("like_escape", DEFAULT, &[t("a%%b"), t("%")], t("a\\%b"));
        ok("like_escape", DEFAULT, &[t("a__b"), t("_")], t("a\\_b"));
        err_full("like_escape", DEFAULT, &[t("abc"), t("ab")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape", DEFAULT, &[t("abc"), t("\\\\")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape", DEFAULT, &[t("abc"), t("xy")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        ok("like_escape", DEFAULT, &[t("héllo wörld"), t("é")], t("h\\llo wörld"));
        ok("like_escape", DEFAULT, &[t("héllo wörld"), t("ö")], t("héllo w\\rld"));
        ok("like_escape", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{672c}")], t("\u{65e5}\\\u{8a9e}"));
        err_full("like_escape", DEFAULT, &[t("\u{65e5}\u{672c}\u{8a9e}"), t("\u{65e5}\u{672c}")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        ok("like_escape", DEFAULT, &[t("a\u{1f600}b"), t("\u{1f600}")], t("a\\b"));
        ok("like_escape", DEFAULT, &[t("aé%b"), t("é")], t("a\\%b"));
        ok("like_escape", DEFAULT, &[t("aééb"), t("é")], t("a\\éb"));
        ok("like_escape", DEFAULT, &[t("é\\é"), t("é")], t("\\\\\\"));
        ok("like_escape", DEFAULT, &[t("aéb"), t("Ã")], t("aéb"));
        err_full("like_escape", DEFAULT, &[t("abc"), t("éé")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        ok("like_escape", DEFAULT, &[t("abc"), t(" ")], t("abc"));
        ok("like_escape", DEFAULT, &[t("a b"), t(" ")], t("a\\b"));
        ok("like_escape", DEFAULT, &[t("a!%b!_c!!d"), t("!")], t("a\\%b\\_c\\!d"));
        ok("like_escape", DEFAULT, &[t("!"), t("!")], t("\\"));
        ok("like_escape", DEFAULT, &[t("a!"), t("!")], t("a\\"));
        ok("like_escape_bytea", DEFAULT, &[bx("616263"), bx("")], bx("616263"));
        ok("like_escape_bytea", DEFAULT, &[bx("615c6263"), bx("")], bx("615c5c6263"));
        ok("like_escape_bytea", DEFAULT, &[bx("5c"), bx("")], bx("5c5c"));
        ok("like_escape_bytea", DEFAULT, &[bx(""), bx("")], bx(""));
        ok("like_escape_bytea", DEFAULT, &[bx("615c5c62"), bx("")], bx("615c5c5c5c62"));
        ok("like_escape_bytea", DEFAULT, &[bx("616263"), bx("5c")], bx("616263"));
        ok("like_escape_bytea", DEFAULT, &[bx("615c2563"), bx("5c")], bx("615c2563"));
        ok("like_escape_bytea", DEFAULT, &[bx(""), bx("5c")], bx(""));
        ok("like_escape_bytea", DEFAULT, &[bx(""), bx("78")], bx(""));
        ok("like_escape_bytea", DEFAULT, &[bx("616263"), bx("78")], bx("616263"));
        ok("like_escape_bytea", DEFAULT, &[bx("61786263"), bx("78")], bx("615c6263"));
        ok("like_escape_bytea", DEFAULT, &[bx("6178786263"), bx("78")], bx("615c786263"));
        ok("like_escape_bytea", DEFAULT, &[bx("61782563"), bx("78")], bx("615c2563"));
        ok("like_escape_bytea", DEFAULT, &[bx("61785f63"), bx("78")], bx("615c5f63"));
        ok("like_escape_bytea", DEFAULT, &[bx("615c6263"), bx("78")], bx("615c5c6263"));
        ok("like_escape_bytea", DEFAULT, &[bx("61785c6263"), bx("78")], bx("615c5c6263"));
        ok("like_escape_bytea", DEFAULT, &[bx("61626378"), bx("78")], bx("6162635c"));
        ok("like_escape_bytea", DEFAULT, &[bx("78"), bx("78")], bx("5c"));
        ok("like_escape_bytea", DEFAULT, &[bx("7878"), bx("78")], bx("5c78"));
        ok("like_escape_bytea", DEFAULT, &[bx("787878"), bx("78")], bx("5c785c"));
        ok("like_escape_bytea", DEFAULT, &[bx("615c"), bx("78")], bx("615c5c"));
        ok("like_escape_bytea", DEFAULT, &[bx("61785c"), bx("78")], bx("615c5c"));
        ok("like_escape_bytea", DEFAULT, &[bx("615c7862"), bx("78")], bx("615c5c5c62"));
        ok("like_escape_bytea", DEFAULT, &[bx("6125625f63"), bx("25")], bx("615c625f63"));
        ok("like_escape_bytea", DEFAULT, &[bx("61252562"), bx("25")], bx("615c2562"));
        ok("like_escape_bytea", DEFAULT, &[bx("615f5f62"), bx("5f")], bx("615c5f62"));
        err_full("like_escape_bytea", DEFAULT, &[bx("616263"), bx("6162")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("616263"), bx("5c5c")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("616263"), bx("7879")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("c3a9")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("68c3a96c6c6f2077c3b6726c64"), bx("c3b6")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("e69cac")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("e697a5e69cace8aa9e"), bx("e697a5e69cac")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("61f09f988062"), bx("f09f9880")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("61c3a92562"), bx("c3a9")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("61c3a9c3a962"), bx("c3a9")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("c3a95cc3a9"), bx("c3a9")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("61c3a962"), bx("c383")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        err_full("like_escape_bytea", DEFAULT, &[bx("616263"), bx("c3a9c3a9")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        ok("like_escape_bytea", DEFAULT, &[bx("616263"), bx("20")], bx("616263"));
        ok("like_escape_bytea", DEFAULT, &[bx("612062"), bx("20")], bx("615c62"));
        ok("like_escape_bytea", DEFAULT, &[bx("61212562215f63212164"), bx("21")], bx("615c25625c5f635c2164"));
        ok("like_escape_bytea", DEFAULT, &[bx("21"), bx("21")], bx("5c"));
        ok("like_escape_bytea", DEFAULT, &[bx("6121"), bx("21")], bx("615c"));
        ok("like_escape_bytea", DEFAULT, &[bx("000100"), bx("00")], bx("5c015c"));
        ok("like_escape_bytea", DEFAULT, &[bx("c3a9"), bx("c3")], bx("5ca9"));
        ok("like_escape_bytea", DEFAULT, &[bx("c3a9c3"), bx("a9")], bx("c35cc3"));
        ok("like_escape_bytea", DEFAULT, &[bx("ff5cff"), bx("ff")], bx("5c5c5c"));
        err_full("like_escape_bytea", DEFAULT, &[bx("616263"), bx("c3a9")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
        ok("like_escape_bytea", DEFAULT, &[bx("615c62"), bx("00")], bx("615c5c62"));
        err_full("like_escape_bytea", DEFAULT, &[bx("00"), bx("0000")], "22025", "invalid escape string", None, Some("Escape string must be empty or one character."));
    }

    /// PostgreSQL raises the error 54001 for this pattern, because its
    /// calls are too deep for the stack. The port has no limit.
    #[test]
    fn a_pattern_with_many_percents() {
        let text = "a".repeat(30000);
        let pattern = "%a".repeat(30000);
        ok("textlike", C, &[t(&text), t(&pattern)], bo(true));
        ok("textlike", C, &[t(&text[1..]), t(&pattern)], bo(false));
        ok("texticlike", C, &[t(&text), t(&pattern)], bo(true));
    }

    /// The locale of the database is the builtin `C.UTF-8`. The values are
    /// those of the reference server for the collation `pg_c_utf8`, which
    /// has the same locale.
    #[test]
    fn the_default_collation_matches_as_the_builtin_locale() {
        ok("textlike", DEFAULT, &[t("a"), t("A")], bo(false));
        ok("texticlike", DEFAULT, &[t("a"), t("A")], bo(true));
        ok("texticlike", DEFAULT, &[t("É"), t("é")], bo(true));
    }

    /// The messages for no collation are those of the reference server
    /// for a text of two columns with the collations "C" and "POSIX".
    /// ILIKE under a collation of libc or ICU works in PostgreSQL. The port
    /// refuses it, as `lower()` does.
    #[test]
    fn a_match_needs_a_collation() {
        let hint = Some("Use the COLLATE clause to set the collation explicitly.");
        for symbol in ["textlike", "textnlike", "namelike", "namenlike"] {
            let message = "could not determine which collation to use for LIKE";
            err_full(symbol, 0, &[t("a"), t("a")], "42P22", message, None, hint);
        }
        for symbol in ["texticlike", "texticnlike", "nameiclike", "nameicnlike"] {
            let message = "could not determine which collation to use for ILIKE";
            err_full(symbol, 0, &[t("a"), t("A")], "42P22", message, None, hint);
            for collation in [EN_US, UND_X_ICU] {
                let result = call(symbol, collation, &[t("a"), t("A")]);
                assert!(
                    matches!(result, Err(turso_core::LimboError::Dialect(error)) if error.code == "0A000")
                );
            }
        }
    }
}
