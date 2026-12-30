//! Ports of `src/backend/utils/adt/regexp.c`: the SQL functions and operators
//! that use the regular expression engine ([crate::functions::regex]).
//!
//! `replace_text_regexp`, `check_replace_text_has_escape`,
//! `appendStringInfoRegexpSubstr` and `charlen_to_bytelen` are from
//! `varlena.c`. They are here because only the functions of this file call
//! them.
//!
//! The engine counts characters, and a text value is UTF-8. Each function
//! converts its subject to characters once (`pg_mb2wchar_with_len`), as the C
//! function does.
//!
//! Not here:
//! - `regexp_fixed_prefix`, which only PostgreSQL's planner calls
//!   (`like_support.c`). It has no pg_proc row.

use std::cell::RefCell;
use std::rc::Rc;

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::{accum_array_result, construct_md_array, make_array_result};
use crate::functions::arrayutils::MAX_ALLOC_SIZE;
use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_INVALID_ESCAPE_SEQUENCE, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_REGULAR_EXPRESSION, ERRCODE_INVALID_USE_OF_ESCAPE_CHARACTER,
    ERRCODE_PROGRAM_LIMIT_EXCEEDED,
};
use crate::functions::lsyscache::TEXTOID;
use crate::functions::regex::locale::pg_set_regex_collation;
use crate::functions::regex::{
    pg_regcomp, pg_regerror, pg_regexec, Chr, RegMatch, RegexT, REG_ADVANCED, REG_EXPANDED,
    REG_EXTENDED, REG_ICASE, REG_NEWLINE, REG_NLANCH, REG_NLSTOP, REG_NOMATCH, REG_NOSUB, REG_OKAY,
    REG_QUOTE,
};
use crate::functions::varlena::{pg_mbcharcliplen, pg_mblen};
use crate::functions::{ports, Port, Rows};

#[cfg(test)]
mod tests;

pub(super) const PORTS: &[Port] = ports![
    nameregexeq,
    nameregexne,
    textregexeq,
    textregexne,
    nameicregexeq,
    nameicregexne,
    texticregexeq,
    texticregexne,
    textregexsubstr,
    textregexreplace_noopt,
    textregexreplace,
    textregexreplace_extended,
    textregexreplace_extended_no_n,
    textregexreplace_extended_no_flags,
    similar_to_escape_2,
    similar_to_escape_1,
    similar_escape,
    regexp_count,
    regexp_count_no_start,
    regexp_count_no_flags,
    regexp_instr,
    regexp_instr_no_start,
    regexp_instr_no_n,
    regexp_instr_no_endoption,
    regexp_instr_no_flags,
    regexp_instr_no_subexpr,
    regexp_like,
    regexp_like_no_flags,
    regexp_match,
    regexp_match_no_flags,
    regexp_split_to_array,
    regexp_split_to_array_no_flags,
    regexp_substr,
    regexp_substr_no_start,
    regexp_substr_no_n,
    regexp_substr_no_flags,
    regexp_substr_no_subexpr,
    ; set:
    regexp_matches,
    regexp_matches_no_flags,
    regexp_split_to_table,
    regexp_split_to_table_no_flags,
];

fn nameregexeq(call: &Call<'_>) -> Result<Value> {
    textregexeq(call)
}

fn nameregexne(call: &Call<'_>) -> Result<Value> {
    textregexne(call)
}

/// The operator `~`. The C function of `name` reads the same bytes as the C
/// function of `text`, because a `name` is stored as text here.
fn textregexeq(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);
    let matched = re_compile_and_execute(p, s, REG_ADVANCED, call.collation(), &mut [])?;
    Ok(datum::bool(matched))
}

fn textregexne(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);
    let matched = re_compile_and_execute(p, s, REG_ADVANCED, call.collation(), &mut [])?;
    Ok(datum::bool(!matched))
}

fn nameicregexeq(call: &Call<'_>) -> Result<Value> {
    texticregexeq(call)
}

fn nameicregexne(call: &Call<'_>) -> Result<Value> {
    texticregexne(call)
}

/// The operator `~*`.
fn texticregexeq(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);
    let cflags = REG_ADVANCED | REG_ICASE;
    let matched = re_compile_and_execute(p, s, cflags, call.collation(), &mut [])?;
    Ok(datum::bool(matched))
}

fn texticregexne(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);
    let cflags = REG_ADVANCED | REG_ICASE;
    let matched = re_compile_and_execute(p, s, cflags, call.collation(), &mut [])?;
    Ok(datum::bool(!matched))
}

/// `substring(string from pattern)`: the substring that a regular expression
/// matches.
fn textregexsubstr(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);

    let re = re_compile_and_cache(p, REG_ADVANCED, call.collation())?;

    // The first entry is the whole match. The second is the match of the
    // first parenthesized subexpression, if the pattern has one.
    let mut pmatch = [RegMatch::UNSET; 2];
    let data = mb2wchar(s);
    if !re_wchar_execute(&re, &data, 0, &mut pmatch)? {
        return Ok(Value::Null);
    }

    let RegMatch {
        rm_so: so,
        rm_eo: eo,
    } = if re.re_nsub > 0 { pmatch[1] } else { pmatch[0] };

    // The whole pattern can match while the subexpression does not: 'foo(bar)?'
    // matches 'foo'.
    if so < 0 || eo < 0 {
        return Ok(Value::Null);
    }

    // C calls `text_substr(s, so + 1, eo - so)`, which gives these characters.
    Ok(datum::text(wchar2mb(&data[so as usize..eo as usize])))
}

/// `regexp_replace(string, pattern, replacement)`: replaces the first match,
/// and case matters.
fn textregexreplace_noopt(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);
    let r = call.text(2);
    let result = replace_text_regexp(s, p, r, REG_ADVANCED, call.collation(), 0, 1)?;
    Ok(datum::text(result))
}

/// `regexp_replace(string, pattern, replacement, flags)`.
fn textregexreplace(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);
    let r = call.text(2);
    let opt = call.text(3);

    // PostgreSQL chooses this function for four arguments when the fourth
    // has the type `unknown`. The user perhaps wanted
    // `textregexreplace_extended_no_n`. Flags that start with a digit get the
    // error of `parse_re_flags` with a hint.
    if let Some(first) = opt.chars().next() {
        if first.is_ascii_digit() {
            return Err(Report::new(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("invalid regular expression option: \"{first}\""),
            )
            .hint(
                "If you meant to use regexp_replace() with a start parameter, \
                 cast the fourth argument to integer explicitly.",
            )
            .into());
        }
    }

    let flags = parse_re_flags(Some(opt))?;
    let n = if flags.glob { 0 } else { 1 };
    let result = replace_text_regexp(s, p, r, flags.cflags, call.collation(), 0, n)?;
    Ok(datum::text(result))
}

/// `regexp_replace(string, pattern, replacement, start [, n [, flags]])`:
/// starts the search at the character `start` and replaces the match number
/// `n` (0 means every match).
fn textregexreplace_extended(call: &Call<'_>) -> Result<Value> {
    let s = call.text(0);
    let p = call.text(1);
    let r = call.text(2);
    let mut start = 1;
    let mut n = 1;
    let flags = text_if_exists(call, 5);

    if call.nargs() > 3 {
        start = call.int32(3);
        if start <= 0 {
            return Err(invalid_parameter("start", start));
        }
    }
    if call.nargs() > 4 {
        n = call.int32(4);
        if n < 0 {
            return Err(invalid_parameter("n", n));
        }
    }

    let re_flags = parse_re_flags(flags)?;

    // Without the argument `n`, the flag 'g' decides it.
    if call.nargs() <= 4 {
        n = if re_flags.glob { 0 } else { 1 };
    }

    let search_start = (start - 1) as usize;
    let result = replace_text_regexp(s, p, r, re_flags.cflags, call.collation(), search_start, n)?;
    Ok(datum::text(result))
}

fn textregexreplace_extended_no_n(call: &Call<'_>) -> Result<Value> {
    textregexreplace_extended(call)
}

fn textregexreplace_extended_no_flags(call: &Call<'_>) -> Result<Value> {
    textregexreplace_extended(call)
}

/// `similar_to_escape(pattern, escape)`.
fn similar_to_escape_2(call: &Call<'_>) -> Result<Value> {
    let pat_text = call.text(0);
    let esc_text = call.text(1);
    Ok(datum::text(similar_escape_internal(
        pat_text,
        Some(esc_text),
    )?))
}

/// `similar_to_escape(pattern)`: the escape character is the backslash.
fn similar_to_escape_1(call: &Call<'_>) -> Result<Value> {
    let pat_text = call.text(0);
    Ok(datum::text(similar_escape_internal(pat_text, None)?))
}

/// `similar_escape(pattern, escape)`: the function of views that a version
/// before 13 stored. It is not strict: a NULL escape means the backslash.
fn similar_escape(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        return Ok(Value::Null);
    }
    let pat_text = call.text(0);
    let esc_text = (!call.is_null(1)).then(|| call.text(1));
    Ok(datum::text(similar_escape_internal(pat_text, esc_text)?))
}

/// `regexp_count(string, pattern [, start [, flags]])`: the number of
/// matches of a pattern in a string.
fn regexp_count(call: &Call<'_>) -> Result<Value> {
    let str = call.text(0);
    let pattern = call.text(1);
    let mut start = 1;
    let flags = text_if_exists(call, 3);

    if call.nargs() > 2 {
        start = call.int32(2);
        if start <= 0 {
            return Err(invalid_parameter("start", start));
        }
    }

    let mut re_flags = parse_re_flags(flags)?;
    if re_flags.glob {
        return Err(no_global_option("regexp_count()"));
    }
    // The function finds all the matches anyway.
    re_flags.glob = true;

    let matchctx = setup_regexp_matches(
        str,
        pattern,
        &re_flags,
        (start - 1) as usize,
        call.collation(),
        false,
        false,
    )?;

    Ok(datum::int32(int32_of(matchctx.nmatches as isize)))
}

fn regexp_count_no_start(call: &Call<'_>) -> Result<Value> {
    regexp_count(call)
}

fn regexp_count_no_flags(call: &Call<'_>) -> Result<Value> {
    regexp_count(call)
}

/// `regexp_instr(string, pattern [, start [, n [, endoption [, flags
/// [, subexpr]]]]])`: the position of a match in the string.
fn regexp_instr(call: &Call<'_>) -> Result<Value> {
    let str = call.text(0);
    let pattern = call.text(1);
    let mut start = 1;
    let mut n = 1;
    let mut endoption = 0;
    let flags = text_if_exists(call, 5);
    let mut subexpr = 0;

    if call.nargs() > 2 {
        start = call.int32(2);
        if start <= 0 {
            return Err(invalid_parameter("start", start));
        }
    }
    if call.nargs() > 3 {
        n = call.int32(3);
        if n <= 0 {
            return Err(invalid_parameter("n", n));
        }
    }
    if call.nargs() > 4 {
        endoption = call.int32(4);
        if endoption != 0 && endoption != 1 {
            return Err(invalid_parameter("endoption", endoption));
        }
    }
    if call.nargs() > 6 {
        subexpr = call.int32(6);
        if subexpr < 0 {
            return Err(invalid_parameter("subexpr", subexpr));
        }
    }

    let mut re_flags = parse_re_flags(flags)?;
    if re_flags.glob {
        return Err(no_global_option("regexp_instr()"));
    }
    // The function finds all the matches anyway.
    re_flags.glob = true;

    let matchctx = setup_regexp_matches(
        str,
        pattern,
        &re_flags,
        (start - 1) as usize,
        call.collation(),
        subexpr > 0,
        false,
    )?;
    let n = n as usize;
    let subexpr = subexpr as usize;

    // Fewer than `n` matches, which includes no match.
    if n > matchctx.nmatches {
        return Ok(datum::int32(0));
    }

    // The pattern has fewer than `subexpr` subexpressions.
    if subexpr > matchctx.npatterns {
        return Ok(datum::int32(0));
    }

    let mut pos = (n - 1) * matchctx.npatterns;
    if subexpr > 0 {
        pos += subexpr - 1;
    }
    pos *= 2;
    if endoption == 1 {
        pos += 1;
    }

    let loc = matchctx.match_locs[pos];
    if loc >= 0 {
        Ok(datum::int32(int32_of(loc + 1)))
    } else {
        // The subexpression did not match.
        Ok(datum::int32(0))
    }
}

fn regexp_instr_no_start(call: &Call<'_>) -> Result<Value> {
    regexp_instr(call)
}

fn regexp_instr_no_n(call: &Call<'_>) -> Result<Value> {
    regexp_instr(call)
}

fn regexp_instr_no_endoption(call: &Call<'_>) -> Result<Value> {
    regexp_instr(call)
}

fn regexp_instr_no_flags(call: &Call<'_>) -> Result<Value> {
    regexp_instr(call)
}

fn regexp_instr_no_subexpr(call: &Call<'_>) -> Result<Value> {
    regexp_instr(call)
}

/// `regexp_like(string, pattern [, flags])`: whether the pattern matches in
/// the string.
fn regexp_like(call: &Call<'_>) -> Result<Value> {
    let str = call.text(0);
    let pattern = call.text(1);
    let flags = text_if_exists(call, 2);

    let re_flags = parse_re_flags(flags)?;
    if re_flags.glob {
        return Err(no_global_option("regexp_like()"));
    }

    let matched = re_compile_and_execute(pattern, str, re_flags.cflags, call.collation(), &mut [])?;
    Ok(datum::bool(matched))
}

fn regexp_like_no_flags(call: &Call<'_>) -> Result<Value> {
    regexp_like(call)
}

/// `regexp_match(string, pattern [, flags])`: the substrings of the first
/// match of a pattern in a string.
fn regexp_match(call: &Call<'_>) -> Result<Value> {
    let orig_str = call.text(0);
    let pattern = call.text(1);
    let flags = text_if_exists(call, 2);

    let re_flags = parse_re_flags(flags)?;
    if re_flags.glob {
        return Err(Report::new(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "regexp_match() does not support the \"global\" option",
        )
        .hint("Use the regexp_matches function instead.")
        .into());
    }

    let matchctx = setup_regexp_matches(
        orig_str,
        pattern,
        &re_flags,
        0,
        call.collation(),
        true,
        false,
    )?;

    if matchctx.nmatches == 0 {
        return Ok(Value::Null);
    }
    assert_eq!(matchctx.nmatches, 1);

    build_regexp_match_result(&matchctx)
}

fn regexp_match_no_flags(call: &Call<'_>) -> Result<Value> {
    regexp_match(call)
}

/// `regexp_matches(string, pattern [, flags])`: one row for each match of a
/// pattern in a string. The matching is done before the first row, as in C.
/// Each array is made when its row is read.
fn regexp_matches(call: &Call<'_>) -> Result<Rows> {
    let pattern = call.text(1);
    let flags = text_if_exists(call, 2);

    let re_flags = parse_re_flags(flags)?;

    let mut matchctx = setup_regexp_matches(
        call.text(0),
        pattern,
        &re_flags,
        0,
        call.collation(),
        true,
        false,
    )?;

    Ok(Box::new(std::iter::from_fn(move || {
        if matchctx.next_match >= matchctx.nmatches {
            return None;
        }
        let result_ary = build_regexp_match_result(&matchctx);
        matchctx.next_match += 1;
        Some(result_ary.map(|result_ary| vec![result_ary]))
    })))
}

fn regexp_matches_no_flags(call: &Call<'_>) -> Result<Rows> {
    regexp_matches(call)
}

/// `regexp_split_to_table(string, pattern [, flags])`: the substrings
/// between the matches of the pattern, one in each row.
fn regexp_split_to_table(call: &Call<'_>) -> Result<Rows> {
    let pieces = regexp_split_pieces(call, "regexp_split_to_table()")?;
    Ok(Box::new(pieces.map(|piece| Ok(vec![piece]))))
}

fn regexp_split_to_table_no_flags(call: &Call<'_>) -> Result<Rows> {
    regexp_split_to_table(call)
}

/// `regexp_split_to_array(string, pattern [, flags])`: the substrings
/// between the matches of the pattern, in an array.
fn regexp_split_to_array(call: &Call<'_>) -> Result<Value> {
    let mut astate = None;
    for piece in regexp_split_pieces(call, "regexp_split_to_array()")? {
        astate = Some(accum_array_result(astate, piece, TEXTOID)?);
    }
    make_array_result(&astate.expect("a split gives at least one piece"))
}

fn regexp_split_to_array_no_flags(call: &Call<'_>) -> Result<Value> {
    regexp_split_to_array(call)
}

/// `regexp_substr(string, pattern [, start [, n [, flags [, subexpr]]]])`:
/// the substring that matches a pattern.
fn regexp_substr(call: &Call<'_>) -> Result<Value> {
    let str = call.text(0);
    let pattern = call.text(1);
    let mut start = 1;
    let mut n = 1;
    let flags = text_if_exists(call, 4);
    let mut subexpr = 0;

    if call.nargs() > 2 {
        start = call.int32(2);
        if start <= 0 {
            return Err(invalid_parameter("start", start));
        }
    }
    if call.nargs() > 3 {
        n = call.int32(3);
        if n <= 0 {
            return Err(invalid_parameter("n", n));
        }
    }
    if call.nargs() > 5 {
        subexpr = call.int32(5);
        if subexpr < 0 {
            return Err(invalid_parameter("subexpr", subexpr));
        }
    }

    let mut re_flags = parse_re_flags(flags)?;
    if re_flags.glob {
        return Err(no_global_option("regexp_substr()"));
    }
    // The function finds all the matches anyway.
    re_flags.glob = true;

    let matchctx = setup_regexp_matches(
        str,
        pattern,
        &re_flags,
        (start - 1) as usize,
        call.collation(),
        subexpr > 0,
        false,
    )?;
    let n = n as usize;
    let subexpr = subexpr as usize;

    // Fewer than `n` matches, which includes no match.
    if n > matchctx.nmatches {
        return Ok(Value::Null);
    }

    // The pattern has fewer than `subexpr` subexpressions.
    if subexpr > matchctx.npatterns {
        return Ok(Value::Null);
    }

    let mut pos = (n - 1) * matchctx.npatterns;
    if subexpr > 0 {
        pos += subexpr - 1;
    }
    pos *= 2;
    let so = matchctx.match_locs[pos];
    let eo = matchctx.match_locs[pos + 1];

    // The subexpression did not match.
    if so < 0 || eo < 0 {
        return Ok(Value::Null);
    }

    // C calls `text_substr(str, so + 1, eo - so)`, which gives these
    // characters.
    Ok(datum::text(wchar2mb(
        &matchctx.wide_str[so as usize..eo as usize],
    )))
}

fn regexp_substr_no_start(call: &Call<'_>) -> Result<Value> {
    regexp_substr(call)
}

fn regexp_substr_no_n(call: &Call<'_>) -> Result<Value> {
    regexp_substr(call)
}

fn regexp_substr_no_flags(call: &Call<'_>) -> Result<Value> {
    regexp_substr(call)
}

fn regexp_substr_no_subexpr(call: &Call<'_>) -> Result<Value> {
    regexp_substr(call)
}

/// The pieces of `regexp_split_to_table` and `regexp_split_to_array`, in
/// order. `function` is the name of the function in the error for the flag
/// 'g'.
fn regexp_split_pieces(
    call: &Call<'_>,
    function: &str,
) -> Result<impl Iterator<Item = Value> + 'static> {
    let pattern = call.text(1);
    let flags = text_if_exists(call, 2);

    let mut re_flags = parse_re_flags(flags)?;
    if re_flags.glob {
        return Err(no_global_option(function));
    }
    // The function finds all the matches anyway.
    re_flags.glob = true;

    let mut splitctx = setup_regexp_matches(
        call.text(0),
        pattern,
        &re_flags,
        0,
        call.collation(),
        false,
        true,
    )?;

    Ok(std::iter::from_fn(move || {
        if splitctx.next_match <= splitctx.nmatches {
            let result = build_regexp_split_result(&splitctx);
            splitctx.next_match += 1;
            Some(result)
        } else {
            None
        }
    }))
}

/// `PG_GETARG_TEXT_PP_IF_EXISTS`: the text argument `n`, or None when the
/// pg_proc row of the call has fewer arguments.
fn text_if_exists<'a>(call: &Call<'a>, n: usize) -> Option<&'a str> {
    (call.nargs() > n).then(|| call.text(n))
}

/// The error of an argument that is out of its range.
fn invalid_parameter(name: &str, value: i32) -> turso_core::LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("invalid value for parameter \"{name}\": {value}"),
    )
}

/// The error of the flag 'g' in a function that does not take it.
fn no_global_option(function: &str) -> turso_core::LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("{function} does not support the \"global\" option"),
    )
}

/// A count or a position in a text value, as an `int4`. A text value has
/// less than 2^30 bytes.
fn int32_of(value: isize) -> i32 {
    i32::try_from(value).expect("a position in a text value is an int4")
}

/// `pg_re_flags`: the options of the regular expression functions.
struct PgReFlags {
    /// The compile flags of the engine.
    cflags: i32,
    /// Whether the function works on every match ('g').
    glob: bool,
}

/// Parses the options argument of `regexp_match` and the functions like it.
/// None gives the defaults. It accepts every option of every caller. A
/// caller that does not want one refuses it afterward.
fn parse_re_flags(opts: Option<&str>) -> Result<PgReFlags> {
    let mut flags = PgReFlags {
        cflags: REG_ADVANCED,
        glob: false,
    };

    for opt in opts.unwrap_or_default().chars() {
        match opt {
            'g' => flags.glob = true,
            // Basic regular expressions.
            'b' => flags.cflags &= !(REG_ADVANCED | REG_EXTENDED | REG_QUOTE),
            // Case matters.
            'c' => flags.cflags &= !REG_ICASE,
            // Extended regular expressions.
            'e' => {
                flags.cflags |= REG_EXTENDED;
                flags.cflags &= !(REG_ADVANCED | REG_QUOTE);
            }
            'i' => flags.cflags |= REG_ICASE,
            // A newline changes `^`, `$`, `.` and `[^`.
            'm' | 'n' => flags.cflags |= REG_NEWLINE,
            // A newline changes `.` and `[^`.
            'p' => {
                flags.cflags |= REG_NLSTOP;
                flags.cflags &= !REG_NLANCH;
            }
            // The pattern is a literal string.
            'q' => {
                flags.cflags |= REG_QUOTE;
                flags.cflags &= !(REG_ADVANCED | REG_EXTENDED);
            }
            // A newline is an ordinary character.
            's' => flags.cflags &= !REG_NEWLINE,
            // Tight syntax.
            't' => flags.cflags &= !REG_EXPANDED,
            // A newline changes `^` and `$` only.
            'w' => {
                flags.cflags &= !REG_NLSTOP;
                flags.cflags |= REG_NLANCH;
            }
            // Expanded syntax.
            'x' => flags.cflags |= REG_EXPANDED,
            _ => {
                return Err(ereport(
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    format!("invalid regular expression option: \"{opt}\""),
                ));
            }
        }
    }
    Ok(flags)
}

/// `similar_escape_internal`: converts the pattern of SQL's `SIMILAR TO` to
/// a pattern of the engine. `esc_text` is the escape character: None for the
/// backslash, and an empty string for no escape character.
fn similar_escape_internal(pat_text: &str, esc_text: Option<&str>) -> Result<String> {
    let mut afterescape = false;
    let mut nquotes = 0;
    // The nesting level of square brackets.
    let mut bracket_depth = 0;
    // The position in a character class, when `bracket_depth` is not 0:
    // 1 after the opening '[', 2 after a '^' after the opening '[', and 3 or
    // more further inside. A ']' ends the class only from 3.
    let mut charclass_pos = 0;

    let bytes = pat_text.as_bytes();
    // The place in the pattern.
    let mut p = 0;
    let e: Option<&[u8]> = match esc_text {
        None => Some(b"\\"),
        Some("") => None,
        Some(esc_text) => {
            if esc_text.chars().nth(1).is_some() {
                return Err(
                    Report::new(ERRCODE_INVALID_ESCAPE_SEQUENCE, "invalid escape string")
                        .hint("Escape string must be empty or one character.")
                        .into(),
                );
            }
            Some(esc_text.as_bytes())
        }
    };
    let elen = e.map_or(0, <[u8]>::len);

    // The result is
    //     ^(?: ... )$
    // "^" and "$" make the pattern match the whole string, as SQL says. The
    // parentheses keep a "|" of the pattern inside, and they do not capture,
    // so that they do not count for SUBSTRING.
    //
    // When escape-double-quotes divide the pattern into three parts, the
    // result is
    //     ^(?:part1){1,1}?(part2){1,1}(?:part3)$
    // "{1,1}?" makes part1 match the least text. The parentheses of part2
    // capture: that part is the result of SUBSTRING. "{1,1}" makes part2
    // match the most text, so part3 matches the least.
    //
    // At most three output bytes come from one input byte.
    let mut r: Vec<u8> = Vec::with_capacity(23 + 3 * bytes.len());
    r.extend_from_slice(b"^(?:");

    while let Some(&pchar) = bytes.get(p) {
        // When the escape character and the current character both have
        // several bytes, compare the whole characters. Otherwise one byte at
        // a time is correct, because a byte of a character of several bytes
        // is never an ASCII byte.
        if elen > 1 {
            let mblen = pg_mblen(pat_text, p);
            if mblen > 1 {
                if afterescape {
                    r.push(b'\\');
                    r.extend_from_slice(&bytes[p..p + mblen]);
                    afterescape = false;
                } else if e == Some(&bytes[p..p + mblen]) {
                    // The escape character does not go to the output.
                    afterescape = true;
                } else {
                    r.extend_from_slice(&bytes[p..p + mblen]);
                }
                p += mblen;
                continue;
            }
        }

        if afterescape {
            if pchar == b'"' && bracket_depth < 1 {
                // An escape-double-quote: emit the part separator.
                if nquotes == 0 {
                    r.extend_from_slice(b"){1,1}?(");
                } else if nquotes == 1 {
                    r.extend_from_slice(b"){1,1}(?:");
                } else {
                    return Err(ereport(
                        ERRCODE_INVALID_USE_OF_ESCAPE_CHARACTER,
                        "SQL regular expression may not contain more than two \
                         escape-double-quote separators",
                    ));
                }
                nquotes += 1;
            } else {
                // Any character can be escaped. That gives access to the
                // class escapes of the engine, such as "\d".
                r.push(b'\\');
                r.push(pchar);
                // An escaped character in a character class is not at its
                // start.
                charclass_pos = 3;
            }
            afterescape = false;
        } else if e.is_some_and(|e| pchar == e[0]) {
            // The escape character does not go to the output.
            afterescape = true;
        } else if bracket_depth > 0 {
            // Inside a character class.
            if pchar == b'\\' {
                // The backslash is not the escape character here, so it is a
                // literal element of the class. The engine wants it doubled.
                r.push(b'\\');
            }
            r.push(pchar);

            // Find the ']' that ends the class.
            if pchar == b']' && charclass_pos > 2 {
                bracket_depth -= 1;
                // This can be an inner bracket, so `charclass_pos` stays.
            } else if pchar == b'[' {
                // A nested pair of brackets is a collating element, not a
                // class of its own.
                bracket_depth += 1;
                charclass_pos = 3;
            } else if pchar == b'^' {
                // A '^' after the opening bracket negates the class, and a
                // ']' after it is still a literal character.
                charclass_pos += 1;
            } else {
                charclass_pos = 3;
            }
        } else if pchar == b'[' {
            r.push(pchar);
            bracket_depth = 1;
            charclass_pos = 1;
        } else if pchar == b'%' {
            r.extend_from_slice(b".*");
        } else if pchar == b'_' {
            r.push(b'.');
        } else if pchar == b'(' {
            // Parentheses do not capture.
            r.extend_from_slice(b"(?:");
        } else if matches!(pchar, b'\\' | b'.' | b'^' | b'$') {
            r.push(b'\\');
            r.push(pchar);
        } else {
            r.push(pchar);
        }
        p += 1;
    }

    r.extend_from_slice(b")$");

    // Only whole characters of the pattern and ASCII bytes went to the
    // output, in the order of the pattern.
    Ok(String::from_utf8(r).expect("the converted pattern is UTF-8"))
}

/// `regexp_matches_ctx`: the matches of a pattern in a string, for
/// `regexp_match`, `regexp_split_to_table` and the functions like them.
struct RegexpMatchesCtx {
    /// The number of places where the pattern matched.
    nmatches: usize,
    /// The number of subexpressions whose places are kept, or 1 for the
    /// whole match.
    npatterns: usize,
    /// The start and the end (the index after the last character) of each
    /// kept place: `nmatches * npatterns * 2` character indexes that count
    /// from 0, and then the length of the string. A subexpression that did
    /// not match has -1.
    match_locs: Vec<isize>,
    /// The match that the next row is for.
    next_match: usize,
    /// The characters of the string.
    wide_str: Vec<Chr>,
}

/// Does all the matching of `regexp_match`, `regexp_split_to_table` and the
/// functions like them, and returns the places of the matches.
///
/// `start_search` is the character at which the search starts. The places
/// count from the start of the string anyway. `use_subpatterns` keeps the
/// places of the parenthesized subexpressions and not of the whole match.
/// `ignore_degenerate` ignores a match of length zero at the start or the
/// end of the string, or right after the match before it.
///
/// The C function has the argument `fetching_unmatched`. It only sets the
/// size of a conversion buffer, which Rust does not need.
fn setup_regexp_matches(
    orig_str: &str,
    pattern: &str,
    re_flags: &PgReFlags,
    mut start_search: usize,
    collation: Oid,
    mut use_subpatterns: bool,
    ignore_degenerate: bool,
) -> Result<RegexpMatchesCtx> {
    let wide_str = mb2wchar(orig_str);
    let wide_len = wide_str.len() as isize;

    let mut cflags = re_flags.cflags;
    if !use_subpatterns {
        cflags |= REG_NOSUB;
    }
    let cpattern = re_compile_and_cache(pattern, cflags, collation)?;

    let npatterns;
    let pmatch_len;
    if use_subpatterns && cpattern.re_nsub > 0 {
        npatterns = cpattern.re_nsub;
        pmatch_len = cpattern.re_nsub + 1;
    } else {
        use_subpatterns = false;
        npatterns = 1;
        pmatch_len = 1;
    }

    let mut pmatch = vec![RegMatch::UNSET; pmatch_len];

    // The size that the C array of places has. C doubles it at need, and
    // fails when it is larger than an allocation can be. The values are
    // 2^n-1, so that the limit is reached at 2^28-1.
    let mut array_len: usize = if re_flags.glob { 255 } else { 31 };
    let mut match_locs: Vec<isize> = Vec::new();
    let mut nmatches = 0;

    let mut prev_match_end = 0;
    while re_wchar_execute(&cpattern, &wide_str, start_search, &mut pmatch)? {
        if !ignore_degenerate || (pmatch[0].rm_so < wide_len && pmatch[0].rm_eo > prev_match_end) {
            while match_locs.len() + npatterns * 2 + 1 > array_len {
                array_len = 2 * array_len + 1;
                if array_len > MAX_ALLOC_SIZE / size_of::<i32>() {
                    return Err(ereport(
                        ERRCODE_PROGRAM_LIMIT_EXCEEDED,
                        "too many regular expression matches",
                    ));
                }
            }

            if use_subpatterns {
                for place in &pmatch[1..=npatterns] {
                    match_locs.push(place.rm_so);
                    match_locs.push(place.rm_eo);
                }
            } else {
                match_locs.push(pmatch[0].rm_so);
                match_locs.push(pmatch[0].rm_eo);
            }
            nmatches += 1;
        }
        prev_match_end = pmatch[0].rm_eo;

        if !re_flags.glob {
            break;
        }

        // The next search starts at the end of this match. After a match of
        // length zero it starts one character later, or it would find the
        // same match again.
        start_search = prev_match_end as usize;
        if pmatch[0].rm_so == pmatch[0].rm_eo {
            start_search += 1;
        }
        if start_search > wide_str.len() {
            break;
        }
    }

    // The end of the string, for the code that splits.
    match_locs.push(wide_len);

    Ok(RegexpMatchesCtx {
        nmatches,
        npatterns,
        match_locs,
        next_match: 0,
        wide_str,
    })
}

/// The `text[]` value of the match `next_match`: one element for each kept
/// subexpression, NULL when it did not match.
fn build_regexp_match_result(matchctx: &RegexpMatchesCtx) -> Result<Value> {
    let loc = matchctx.next_match * matchctx.npatterns * 2;
    let elems: Vec<Value> = matchctx.match_locs[loc..loc + matchctx.npatterns * 2]
        .chunks_exact(2)
        .map(|place| {
            let (so, eo) = (place[0], place[1]);
            if so < 0 || eo < 0 {
                Value::Null
            } else {
                datum::text(wchar2mb(&matchctx.wide_str[so as usize..eo as usize]))
            }
        })
        .collect();
    construct_md_array(&elems, &[matchctx.npatterns as i32], &[1], TEXTOID)
}

/// The string between the match `next_match` and the match before it, or
/// the string after the last match when `next_match` is `nmatches`.
fn build_regexp_split_result(splitctx: &RegexpMatchesCtx) -> Value {
    let startpos = if splitctx.next_match > 0 {
        splitctx.match_locs[splitctx.next_match * 2 - 1]
    } else {
        0
    };
    assert!(startpos >= 0, "invalid match ending position");

    let endpos = splitctx.match_locs[splitctx.next_match * 2];
    assert!(endpos >= startpos, "invalid match starting position");

    datum::text(wchar2mb(
        &splitctx.wide_str[startpos as usize..endpos as usize],
    ))
}

/// Replaces the substrings of `src_text` that match the pattern with
/// `replace_text`. PostgreSQL has this function in `varlena.c`. It is here
/// because it runs the engine, and only `regexp_replace` calls it.
///
/// The replacement can have backslash markers that stand for parts of the
/// matched text.
///
/// `search_start` is the character of `src_text` at which the search starts.
/// `n` is the number of the match to replace, or 0 to replace every match.
fn replace_text_regexp(
    src_text: &str,
    pattern_text: &str,
    replace_text: &str,
    mut cflags: i32,
    collation: Oid,
    mut search_start: usize,
    n: i32,
) -> Result<String> {
    let mut nmatches = 0;
    let mut buf = String::new();
    // The whole match, and \1 to \9.
    let mut pmatch = [RegMatch::UNSET; 10];
    let mut nmatch = pmatch.len();

    let data = mb2wchar(src_text);
    let data_len = data.len();

    let escape_status = check_replace_text_has_escape(replace_text);

    // Without a marker of a subexpression, only the place of the whole match
    // is needed.
    if escape_status < 2 {
        cflags |= REG_NOSUB;
        nmatch = 1;
    }
    let pmatch = &mut pmatch[..nmatch];

    let re = re_compile_and_cache(pattern_text, cflags, collation)?;

    // `start_ptr` is the byte of the character `data_pos` of `src_text`.
    let mut start_ptr = 0;
    let mut data_pos = 0;

    while search_start <= data_len {
        let regexec_result = pg_regexec(&re, &data, search_start, None, pmatch, 0);

        if regexec_result == REG_NOMATCH {
            break;
        }

        if regexec_result != REG_OKAY {
            return Err(regexp_failed(regexec_result));
        }
        let so = pmatch[0].rm_so as usize;
        let eo = pmatch[0].rm_eo as usize;

        // Count the match, and decide whether to replace it.
        nmatches += 1;
        if n > 0 && nmatches != n {
            // Move `search_start` but not `start_ptr` and `data_pos`: the
            // matched text is copied later like text that did not match.
            search_start = eo;
            if so == eo {
                search_start += 1;
            }
            continue;
        }

        // Copy the text to the left of the match.
        if so > data_pos {
            let chunk_len = charlen_to_bytelen(&src_text[start_ptr..], so - data_pos);
            buf.push_str(&src_text[start_ptr..start_ptr + chunk_len]);

            // Move `start_ptr` over that text, so that several back
            // references do not scan it again.
            start_ptr += chunk_len;
            data_pos = so;
        }

        // Copy the replacement.
        if escape_status > 0 {
            append_string_info_regexp_substr(
                &mut buf,
                replace_text,
                pmatch,
                &src_text[start_ptr..],
                data_pos,
            );
        } else {
            buf.push_str(replace_text);
        }

        // Move over the matched text.
        start_ptr += charlen_to_bytelen(&src_text[start_ptr..], eo - data_pos);
        data_pos = eo;

        // Only one match is replaced.
        if n > 0 {
            break;
        }

        // The next search starts at the end of this match. After a match of
        // length zero it starts one character later, or it would find the
        // same match again.
        search_start = data_pos;
        if so == eo {
            search_start += 1;
        }
    }

    // Copy the text to the right of the last match.
    if data_pos < data_len {
        buf.push_str(&src_text[start_ptr..]);
    }

    Ok(buf)
}

/// What the backslashes of a replacement need: 0 when none needs
/// processing, 1 when some do but none marks a subexpression, and 2 when one
/// marks a subexpression (`\1` to `\9`).
fn check_replace_text_has_escape(replace_text: &str) -> i32 {
    let mut result = 0;
    let mut p = replace_text.as_bytes();

    while let Some(escape) = p.iter().position(|&byte| byte == b'\\') {
        p = &p[escape + 1..];
        // A backslash at the end needs no processing.
        if let Some(&next) = p.first() {
            if next.is_ascii_digit() && next != b'0' {
                return 2;
            }
            result = 1;
            p = &p[1..];
        }
    }
    result
}

/// `appendStringInfoRegexpSubstr`: appends `replace_text` to `str`, and puts
/// the text of a match in the place of each `\n` and `\&` marker. `start` is
/// the source string from the start of the match on, which is the character
/// `data_pos` of the whole source string.
fn append_string_info_regexp_substr(
    str: &mut String,
    replace_text: &str,
    pmatch: &[RegMatch],
    start: &str,
    data_pos: usize,
) {
    let bytes = replace_text.as_bytes();
    let p_end = bytes.len();
    let mut p = 0;

    while p < p_end {
        let chunk_start = p;

        // Find the next backslash, and copy the text before it. A backslash
        // is one byte, so both sides are whole characters.
        p = bytes[p..]
            .iter()
            .position(|&byte| byte == b'\\')
            .map_or(p_end, |escape| p + escape);
        str.push_str(&replace_text[chunk_start..p]);

        if p >= p_end {
            break;
        }
        p += 1;

        if p >= p_end {
            // A backslash at the very end is ordinary data.
            str.push('\\');
            break;
        }

        let place = if bytes[p].is_ascii_digit() && bytes[p] != b'0' {
            // The match of a subexpression.
            let idx = usize::from(bytes[p] - b'0');
            p += 1;
            pmatch[idx]
        } else if bytes[p] == b'&' {
            // The whole match.
            p += 1;
            pmatch[0]
        } else if bytes[p] == b'\\' {
            // `\\` gives one backslash.
            str.push('\\');
            p += 1;
            continue;
        } else {
            // A backslash before another character is ordinary data.
            str.push('\\');
            continue;
        };

        if place.rm_so >= 0 && place.rm_eo >= 0 {
            let so = place.rm_so as usize;
            let eo = place.rm_eo as usize;
            assert!(so >= data_pos);
            let chunk = &start[charlen_to_bytelen(start, so - data_pos)..];
            str.push_str(&chunk[..charlen_to_bytelen(chunk, eo - so)]);
        }
    }
}

/// The number of bytes of the first `n` characters of `p`.
fn charlen_to_bytelen(p: &str, n: usize) -> usize {
    pg_mbcharcliplen(p, int32_of(n as isize))
}

/// `RE_compile_and_execute`: compiles the pattern `text_re` and matches it
/// against `dat`. Returns whether it matches. `pmatch` gets the places of
/// the match and of the subexpressions.
fn re_compile_and_execute(
    text_re: &str,
    dat: &str,
    mut cflags: i32,
    collation: Oid,
    pmatch: &mut [RegMatch],
) -> Result<bool> {
    // The caller does not want the places of subexpressions.
    if pmatch.len() < 2 {
        cflags |= REG_NOSUB;
    }

    let re = re_compile_and_cache(text_re, cflags, collation)?;

    // `RE_execute`.
    let data = mb2wchar(dat);
    re_wchar_execute(&re, &data, 0, pmatch)
}

/// `RE_wchar_execute`: matches the compiled pattern `re` against the
/// characters `data`, and starts the search at `start_search`. Returns
/// whether it matches.
fn re_wchar_execute(
    re: &RegexT,
    data: &[Chr],
    start_search: usize,
    pmatch: &mut [RegMatch],
) -> Result<bool> {
    let regexec_result = pg_regexec(re, data, start_search, None, pmatch, 0);

    if regexec_result != REG_OKAY && regexec_result != REG_NOMATCH {
        return Err(regexp_failed(regexec_result));
    }

    Ok(regexec_result == REG_OKAY)
}

/// The error of a failure of the engine while it matches.
fn regexp_failed(regexec_result: i32) -> turso_core::LimboError {
    ereport(
        ERRCODE_INVALID_REGULAR_EXPRESSION,
        format!("regular expression failed: {}", pg_regerror(regexec_result)),
    )
}

/// `MAX_CACHED_RES`: the number of compiled regular expressions that a
/// thread keeps.
const MAX_CACHED_RES: usize = 32;

/// `cached_re_str`: one cached regular expression.
struct CachedRe {
    /// The pattern.
    cre_pat: Box<str>,
    /// The compile flags.
    cre_flags: i32,
    /// The collation.
    cre_collation: Oid,
    /// The compiled regular expression.
    cre_re: Rc<RegexT>,
}

// A compiled pattern depends only on the pattern, the flags and the
// collation, and the cache finds it by all three.
// ast-grep-ignore: no-thread-local
thread_local! {
    /// The cache of compiled regular expressions: PostgreSQL's `re_array`,
    /// which a backend has. The entry used last is first.
    static RE_ARRAY: RefCell<Vec<CachedRe>> = const { RefCell::new(Vec::new()) };
}

/// `RE_compile_and_cache`: the compiled form of the pattern `text_re` with
/// the compile flags `cflags` and the collation `collation`.
///
/// The cache is a list that puts an entry at the front each time the entry
/// is used. A new entry goes to the front, and the last entry leaves a full
/// list. So a pattern stays in the cache while it is used at least once in
/// every `MAX_CACHED_RES` uses.
fn re_compile_and_cache(text_re: &str, cflags: i32, collation: Oid) -> Result<Rc<RegexT>> {
    RE_ARRAY.with_borrow_mut(|re_array| {
        let found = re_array.iter().position(|entry| {
            entry.cre_flags == cflags
                && entry.cre_collation == collation
                && *entry.cre_pat == *text_re
        });
        if let Some(i) = found {
            re_array[..=i].rotate_right(1);
            return Ok(Rc::clone(&re_array[0].cre_re));
        }

        let pattern = mb2wchar(text_re);

        // C sets the collation at the start of `pg_regcomp`.
        let locale = pg_set_regex_collation(collation)?;
        let re = pg_regcomp(&pattern, cflags, locale).map_err(|regcomp_result| {
            ereport(
                ERRCODE_INVALID_REGULAR_EXPRESSION,
                format!(
                    "invalid regular expression: {}",
                    pg_regerror(regcomp_result)
                ),
            )
        })?;

        if re_array.len() >= MAX_CACHED_RES {
            re_array.pop();
        }
        re_array.insert(
            0,
            CachedRe {
                cre_pat: text_re.into(),
                cre_flags: cflags,
                cre_collation: collation,
                cre_re: Rc::new(re),
            },
        );
        Ok(Rc::clone(&re_array[0].cre_re))
    })
}

/// `pg_mb2wchar_with_len`: the characters of a text value.
fn mb2wchar(text: &str) -> Vec<Chr> {
    text.chars().map(Chr::from).collect()
}

/// `pg_wchar2mb_with_len`: the text of characters that came from a text
/// value.
fn wchar2mb(chars: &[Chr]) -> String {
    chars
        .iter()
        .map(|&chr| char::from_u32(chr).expect("a character of a text datum"))
        .collect()
}
