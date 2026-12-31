//! PostgreSQL's regular expression engine: a port of `src/backend/regex/`
//! (Henry Spencer's library, as PostgreSQL 18 has it).
//!
//! The functions and constants have the names of `src/include/regex/regex.h`.
//! A character (`chr`, `pg_wchar`) is a code point in a `u32`. A pattern and
//! a subject are slices of characters, and every offset counts characters.
//!
//! Each submodule is the port of the C file that its documentation names.
//!
//! Not here:
//! - `regexport.c`: only the extension `pg_trgm` reads the compiled automaton.
//! - `regfree.c`: Rust drops a compiled expression.
//! - `REG_CANCEL` and the checks for a query cancel: the engine has no
//!   interrupt to poll.
//! - The debugging flags `REG_DUMP`, `REG_PROGRESS`, `REG_FTRACE` and
//!   `REG_MTRACE` are accepted and print nothing.

pub(super) mod locale;
mod regc_color;
mod regc_cvec;
mod regc_lex;
mod regc_locale;
mod regc_nfa;
mod regcomp;
mod rege_dfa;
mod regexec;
mod regguts;
#[cfg(test)]
mod test_regex;

use locale::RegexLocale;
use regguts::Guts;

/// `chr`: one character of a pattern or of a subject.
pub(super) type Chr = u32;

// The `re_info` bits of a compiled expression.
/// The expression has a back reference.
const REG_UBACKREF: i32 = 0o000001;
/// The expression has a lookahead or lookbehind constraint.
const REG_ULOOKAROUND: i32 = 0o000002;
/// The expression has a bounded quantifier (`{m,n}`).
const REG_UBOUNDS: i32 = 0o000004;
/// The expression has a `{` that does not begin a quantifier.
const REG_UBRACES: i32 = 0o000010;
/// The expression has a backslash before an alphanumeric character, and is
/// not an ARE.
const REG_UBSALNUM: i32 = 0o000020;
/// The expression has an unmatched right parenthesis in an ERE.
const REG_UPBOTCH: i32 = 0o000040;
/// The expression has a backslash in a bracket expression.
const REG_UBBS: i32 = 0o000100;
/// The expression has a construct that extends POSIX.
const REG_UNONPOSIX: i32 = 0o000200;
/// The expression has a case that POSIX does not define.
const REG_UUNSPEC: i32 = 0o000400;
/// The expression depends on the numeric code of a character.
const REG_UUNPORT: i32 = 0o001000;
/// The expression depends on the locale.
const REG_ULOCALE: i32 = 0o002000;
/// The expression can match a string of length zero.
const REG_UEMPTYMATCH: i32 = 0o004000;
/// The expression cannot match anything.
const REG_UIMPOSSIBLE: i32 = 0o010000;
/// The expression has a non-greedy quantifier.
const REG_USHORTEST: i32 = 0o020000;

// Compilation flags.
/// Extended regular expressions.
pub(super) const REG_EXTENDED: i32 = 0o000001;
/// Advanced features in extended regular expressions.
const REG_ADVF: i32 = 0o000002;
/// Advanced regular expressions.
pub(super) const REG_ADVANCED: i32 = 0o000003;
/// No character is special.
pub(super) const REG_QUOTE: i32 = 0o000004;
/// Ignore case.
pub(super) const REG_ICASE: i32 = 0o000010;
/// The caller does not need the matches of subexpressions.
pub(super) const REG_NOSUB: i32 = 0o000020;
/// Expanded format: white space and comments.
pub(super) const REG_EXPANDED: i32 = 0o000040;
/// A newline does not match `.` or `[^ ]`.
pub(super) const REG_NLSTOP: i32 = 0o000100;
/// `^` matches after a newline and `$` before one.
pub(super) const REG_NLANCH: i32 = 0o000200;
/// Newlines end lines.
pub(super) const REG_NEWLINE: i32 = 0o000300;
/// Report details on partial matches in [RmDetail].
const REG_EXPECT: i32 = 0o001000;
/// The match must start at the start of the subject.
const REG_BOSONLY: i32 = 0o002000;
/// Debugging: print the automata. Prints nothing here.
#[cfg(test)]
const REG_DUMP: i32 = 0o004000;
/// Parse only: do not build the automata.
const REG_FAKE: i32 = 0o010000;
/// Debugging: print the progress. Prints nothing here.
#[cfg(test)]
const REG_PROGRESS: i32 = 0o020000;

// Execution flags.
/// The start of the subject is not the start of a line.
const REG_NOTBOL: i32 = 0o0001;
/// The end of the subject is not the end of a line.
const REG_NOTEOL: i32 = 0o0002;
/// Debugging. No effect here.
#[cfg(test)]
const REG_FTRACE: i32 = 0o0010;
/// Debugging. No effect here.
#[cfg(test)]
const REG_MTRACE: i32 = 0o0020;
/// Use small caches of DFA states, to test the cache.
const REG_SMALL: i32 = 0o0040;

// Result codes.
pub(super) const REG_OKAY: i32 = 0;
pub(super) const REG_NOMATCH: i32 = 1;
const REG_BADPAT: i32 = 2;
const REG_ECOLLATE: i32 = 3;
const REG_ECTYPE: i32 = 4;
const REG_EESCAPE: i32 = 5;
const REG_ESUBREG: i32 = 6;
const REG_EBRACK: i32 = 7;
const REG_EPAREN: i32 = 8;
const REG_EBRACE: i32 = 9;
const REG_BADBR: i32 = 10;
const REG_ERANGE: i32 = 11;
const REG_ESPACE: i32 = 12;
const REG_BADRPT: i32 = 13;
const REG_ASSERT: i32 = 15;
const REG_INVARG: i32 = 16;
const REG_MIXED: i32 = 17;
const REG_BADOPT: i32 = 18;
const REG_ETOOBIG: i32 = 19;
const REG_ECOLORS: i32 = 20;

/// `regex_t`: a compiled regular expression.
pub(super) struct RegexT {
    /// The number of parenthesized subexpressions that capture.
    pub(super) re_nsub: usize,
    /// The `REG_U` bits that describe the expression.
    // Only the tests of the engine read it. PostgreSQL shows it in the
    // test module `test_regex`.
    #[cfg_attr(not(test), allow(dead_code))]
    re_info: i32,
    /// `re_guts`: the compiled form.
    guts: Guts,
}

/// `regmatch_t`: the place of one match, in characters. Both offsets are -1
/// when the subexpression did not match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RegMatch {
    pub(super) rm_so: isize,
    pub(super) rm_eo: isize,
}

impl RegMatch {
    pub(super) const UNSET: RegMatch = RegMatch {
        rm_so: -1,
        rm_eo: -1,
    };
}

/// `rm_detail_t`: what `REG_EXPECT` reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RmDetail {
    rm_extend: RegMatch,
}

/// Compiles the regular expression `string` with the flags `flags` for the
/// characters of `locale`. The error is a `REG_` code: [pg_regerror] gives
/// its text.
///
/// C sets the collation inside `pg_regcomp` (`pg_set_regex_collation`). Here
/// the caller makes the locale with [locale::pg_set_regex_collation], because
/// that step has errors of its own.
pub(super) fn pg_regcomp(string: &[Chr], flags: i32, locale: RegexLocale) -> Result<RegexT, i32> {
    let guts = regcomp::pg_regcomp(string, flags, locale)?;
    Ok(RegexT {
        re_nsub: guts.nsub,
        re_info: guts.info,
        guts,
    })
}

/// Matches the compiled expression `re` against `string`, and starts the
/// search at the character `search_start`. Returns `REG_OKAY`,
/// `REG_NOMATCH` or an error code. `pmatch[0]` gets the place of the match
/// and `pmatch[n]` the place of the subexpression `n`. An entry beyond the
/// number of subexpressions is unset.
pub(super) fn pg_regexec(
    re: &RegexT,
    string: &[Chr],
    search_start: usize,
    details: Option<&mut RmDetail>,
    pmatch: &mut [RegMatch],
    flags: i32,
) -> i32 {
    regexec::pg_regexec(&re.guts, string, search_start, details, pmatch, flags)
}

/// The message of the result code `errcode`: `pg_regerror`.
pub(super) fn pg_regerror(errcode: i32) -> &'static str {
    // The texts of `src/include/regex/regerrs.h`.
    match errcode {
        REG_OKAY => "no errors detected",
        REG_NOMATCH => "failed to match",
        REG_BADPAT => "invalid regexp (reg version 0.8)",
        REG_ECOLLATE => "invalid collating element",
        REG_ECTYPE => "invalid character class",
        REG_EESCAPE => "invalid escape \\ sequence",
        REG_ESUBREG => "invalid backreference number",
        REG_EBRACK => "brackets [] not balanced",
        REG_EPAREN => "parentheses () not balanced",
        REG_EBRACE => "braces {} not balanced",
        REG_BADBR => "invalid repetition count(s)",
        REG_ERANGE => "invalid character range",
        REG_ESPACE => "out of memory",
        REG_BADRPT => "quantifier operand invalid",
        REG_ASSERT => "\"cannot happen\" -- you found a bug",
        REG_INVARG => "invalid argument to regex function",
        REG_MIXED => "character widths of regex and string differ",
        REG_BADOPT => "invalid embedded option",
        REG_ETOOBIG => "regular expression is too complex",
        REG_ECOLORS => "too many colors",
        // `regerror.c` gives this text, with the number of the code, for a
        // code that it does not know. No function here returns such a code.
        _ => "*** unknown regex error code ***",
    }
}
