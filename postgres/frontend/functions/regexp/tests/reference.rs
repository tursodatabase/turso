//! The answers of PostgreSQL 18 for the functions of `regexp.c`, with
//! `COLLATE "C"` on the arguments.
//!
//! A script made this file from the answers of the reference server.

use super::*;

/// regex.sql: simple quantified back references.
#[test]
fn regex_simple_quantified_backrefs() {
    eq_bool("textregexeq", &[t("bbbbb"), t(r"^([bc])\1*$")], true);
    eq_bool("textregexeq", &[t("ccc"), t(r"^([bc])\1*$")], true);
    eq_bool("textregexeq", &[t("xxx"), t(r"^([bc])\1*$")], false);
    eq_bool("textregexeq", &[t("bbc"), t(r"^([bc])\1*$")], false);
    eq_bool("textregexeq", &[t("b"), t(r"^([bc])\1*$")], true);
}

/// regex.sql: a quantified back reference within a larger expression.
#[test]
fn regex_quantified_backref_in_larger_expression() {
    eq_bool(
        "textregexeq",
        &[t("abc abc abc"), t(r"^(\w+)( \1)+$")],
        true,
    );
    eq_bool(
        "textregexeq",
        &[t("abc abd abc"), t(r"^(\w+)( \1)+$")],
        false,
    );
    eq_bool(
        "textregexeq",
        &[t("abc abc abd"), t(r"^(\w+)( \1)+$")],
        false,
    );
    eq_bool("textregexeq", &[t("abc abc abc"), t(r"^(.+)( \1)+$")], true);
    eq_bool(
        "textregexeq",
        &[t("abc abd abc"), t(r"^(.+)( \1)+$")],
        false,
    );
    eq_bool(
        "textregexeq",
        &[t("abc abc abd"), t(r"^(.+)( \1)+$")],
        false,
    );
}

/// regex.sql: cases that overran the pmatch array in 9.2beta1.
#[test]
fn regex_pmatch_overrun() {
    eq_text(
        "textregexsubstr",
        &[t("asd TO foo"), t(r#" TO (([a-z0-9._]+|"([^"]+|"")+")+)"#)],
        "foo",
    );
    eq_text("textregexsubstr", &[t("a"), t("((a))+")], "a");
    eq_text("textregexsubstr", &[t("a"), t("((a)+)")], "a");
}

/// regex.sql: regexp_match().
#[test]
fn regex_regexp_match() {
    eq_array("regexp_match_no_flags", &[t("abc"), t("")], &[Some("")]);
    eq_array("regexp_match_no_flags", &[t("abc"), t("bc")], &[Some("bc")]);
    eq_array_null("regexp_match_no_flags", &[t("abc"), t("d")]);
    eq_array(
        "regexp_match",
        &[t("abc"), t("(B)(c)"), t("i")],
        &[Some("b"), Some("c")],
    );
    eq_array_error_hint(
        "regexp_match",
        &[t("abc"), t("Bd"), t("ig")],
        "22023",
        r#"regexp_match() does not support the "global" option"#,
        "Use the regexp_matches function instead.",
    );
}

/// regex.sql: lookahead constraints.
#[test]
fn regex_lookahead_constraints() {
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("ab"), t("a(?=b)b*")],
        &[&[Some("ab")]],
    );
    eq_arrays("regexp_matches_no_flags", &[t("a"), t("a(?=b)b*")], &[]);
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("abc"), t("a(?=b)b*(?=c)c*")],
        &[&[Some("abc")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("ab"), t("a(?=b)b*(?=c)c*")],
        &[],
    );
    eq_arrays("regexp_matches_no_flags", &[t("ab"), t("a(?!b)b*")], &[]);
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("a"), t("a(?!b)b*")],
        &[&[Some("a")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("b"), t("(?=b)b")],
        &[&[Some("b")]],
    );
    eq_arrays("regexp_matches_no_flags", &[t("a"), t("(?=b)b")], &[]);
}

/// regex.sql: lookbehind constraints.
#[test]
fn regex_lookbehind_constraints() {
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("abb"), t("(?<=a)b*")],
        &[&[Some("bb")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("a"), t("a(?<=a)b*")],
        &[&[Some("a")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("abc"), t("a(?<=a)b*(?<=b)c*")],
        &[&[Some("abc")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("ab"), t("a(?<=a)b*(?<=b)c*")],
        &[&[Some("ab")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("ab"), t("a*(?<!a)b*")],
        &[&[Some("")]],
    );
    eq_arrays("regexp_matches_no_flags", &[t("ab"), t("a*(?<!a)b+")], &[]);
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("b"), t("a*(?<!a)b+")],
        &[&[Some("b")]],
    );
    eq_arrays("regexp_matches_no_flags", &[t("a"), t("a(?<!a)b*")], &[]);
    eq_arrays("regexp_matches_no_flags", &[t("b"), t("(?<=b)b")], &[]);
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobar"), t("(?<=f)b+")],
        &[],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobar"), t("(?<=foo)b+")],
        &[&[Some("b")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobar"), t("(?<=oo)b+")],
        &[&[Some("b")]],
    );
}

/// regex.sql: lookaround constraints of one character or bracket expression.
#[test]
fn regex_single_chr_lookaround() {
    eq_bool("textregexeq", &[t("xz"), t("x(?=[xy])")], false);
    eq_bool("textregexeq", &[t("xy"), t("x(?=[xy])")], true);
    eq_bool("textregexeq", &[t("xz"), t("x(?![xy])")], true);
    eq_bool("textregexeq", &[t("xy"), t("x(?![xy])")], false);
    eq_bool("textregexeq", &[t("x"), t("x(?![xy])")], true);
    eq_bool("textregexeq", &[t("xyy"), t("(?<=[xy])yy+")], true);
    eq_bool("textregexeq", &[t("zyy"), t("(?<=[xy])yy+")], false);
    eq_bool("textregexeq", &[t("xyy"), t("(?<![xy])yy+")], false);
    eq_bool("textregexeq", &[t("zyy"), t("(?<![xy])yy+")], true);
}

/// regex.sql: the infinite loops in pullback() (CVE-2007-4772).
#[test]
fn regex_pullback_loops() {
    eq_bool("textregexeq", &[t("a"), t("($|^)*")], true);
    eq_bool("textregexeq", &[t("a"), t("(^)+^")], true);
    eq_bool("textregexeq", &[t("a"), t("$($$)+")], true);
    eq_bool("textregexeq", &[t("a"), t("($^)+")], false);
    eq_bool("textregexeq", &[t("a"), t("(^$)*")], true);
    eq_bool("textregexeq", &[t("aa bb cc"), t("(^(?!aa))+")], false);
    eq_bool(
        "textregexeq",
        &[t("aa x"), t("(^(?!aa)(?!bb)(?!cc))+")],
        false,
    );
    eq_bool(
        "textregexeq",
        &[t("bb x"), t("(^(?!aa)(?!bb)(?!cc))+")],
        false,
    );
    eq_bool(
        "textregexeq",
        &[t("cc x"), t("(^(?!aa)(?!bb)(?!cc))+")],
        false,
    );
    eq_bool(
        "textregexeq",
        &[t("dd x"), t("(^(?!aa)(?!bb)(?!cc))+")],
        true,
    );
}

/// regex.sql: the infinite loops in fixempties().
#[test]
fn regex_fixempties_loops() {
    eq_bool("textregexeq", &[t("a"), t("((((((a)*)*)*)*)*)*")], true);
    eq_bool(
        "textregexeq",
        &[t("a"), t("((((((a+|)+|)+|)+|)+|)+|)")],
        true,
    );
}

/// regex.sql: cases that gave too-many-states failures.
#[test]
fn regex_too_many_states() {
    eq_bool("textregexeq", &[t("x"), t(r"abcd(\m)+xyz")], false);
    eq_bool(
        "textregexeq",
        &[t("a"), t("^abcd*(((((^(a c(e?d)a+|)+|)+|)+|)+|a)+|)")],
        false,
    );
    eq_bool(
        "textregexeq",
        &[t("x"), t("a^(^)bcd*xy(((((($a+|)+|)+|)+$|)+|)+|)^$")],
        false,
    );
    eq_bool("textregexeq", &[t("x"), t(r"xyz(\Y\Y)+")], false);
    eq_bool("textregexeq", &[t("x"), t(r"x|(?:\M)+")], true);
    // O(N) states but O(N^2) arcs.
    eq_error(
        "textregexeq",
        &[t("x"), t(&"x*y*z*".repeat(1000))],
        "2201B",
        "invalid regular expression: regular expression is too complex",
    );
}

/// regex.sql: a back reference with a non-greedy quantifier, and non-greedy iteration.
#[test]
fn regex_backref_with_non_greedy_quantifier() {
    eq_bool("textregexeq", &[t("Programmer"), t(r"(\w).*?\1")], true);
    eq_arrays(
        "regexp_matches",
        &[t("Programmer"), t(r"(\w)(.*?\1)"), t("g")],
        &[&[Some("r"), Some("ogr")], &[Some("m"), Some("m")]],
    );
    eq_arrays(
        "regexp_matches",
        &[
            t("foo/bar/baz"),
            t("^([^/]+?)(?:/([^/]+?))(?:/([^/]+?))?$"),
            t(""),
        ],
        &[&[Some("foo"), Some("bar"), Some("baz")]],
    );
}

/// regex.sql: an outer quantifier overrides the greediness.
#[test]
fn regex_outer_quantifier_overrides_greediness() {
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*)(.*)(f*)$")],
        &[&[Some("ll"), Some("mmmfff"), Some("")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*){1,1}(.*)(f*)$")],
        &[&[Some("ll"), Some("mmmfff"), Some("")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*){1,1}?(.*)(f*)$")],
        &[&[Some(""), Some("llmmmfff"), Some("")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*){1,1}?(.*){1,1}?(f*)$")],
        &[&[Some(""), Some("llmmm"), Some("fff")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*?)(.*)(f*)$")],
        &[&[Some(""), Some("llmmmfff"), Some("")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*?){1,1}(.*)(f*)$")],
        &[&[Some("ll"), Some("mmmfff"), Some("")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*?){1,1}?(.*)(f*)$")],
        &[&[Some(""), Some("llmmmfff"), Some("")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("llmmmfff"), t("^(l*?){1,1}?(.*){1,1}?(f*)$")],
        &[&[Some(""), Some("llmmm"), Some("fff")]],
    );
}

/// regex.sql: the infinite loop in cfindloop, capture groups in {0}, and zaptreesubs.
#[test]
fn regex_cfindloop_zero_length() {
    eq_bool("textregexeq", &[t("a"), t(r"$()|^\1")], false);
    eq_bool("textregexeq", &[t("a"), t(r".. ()|\1")], false);
    eq_bool("textregexeq", &[t("a"), t(r"()*\1")], true);
    eq_bool("textregexeq", &[t("a"), t(r"()+\1")], true);
    eq_bool("textregexeq", &[t("xxx"), t(r"(.){0}(\1)")], false);
    eq_bool("textregexeq", &[t("xxx"), t(r"((.)){0}(\2)")], false);
    eq_bool("textregexeq", &[t("xyz"), t(r"((.)){0}(\2){0}")], true);
    eq_bool("textregexeq", &[t("abcdef"), t(r"^(.)\1|\1.")], false);
    eq_bool("textregexeq", &[t("abadef"), t(r"^((.)\2|..)\2")], false);
}

/// regex.sql: cases of checkmatchall.
#[test]
fn regex_checkmatchall() {
    eq_array(
        "regexp_match_no_flags",
        &[t("xy"), t(".|...")],
        &[Some("x")],
    );
    eq_array(
        "regexp_match_no_flags",
        &[t("xyz"), t(".|...")],
        &[Some("xyz")],
    );
    eq_array("regexp_match_no_flags", &[t("xy"), t(".*")], &[Some("xy")]);
    eq_array(
        "regexp_match_no_flags",
        &[t("fooba"), t("(?:..)*")],
        &[Some("foob")],
    );
    eq_array_null("regexp_match_no_flags", &[t("xyz"), t(&".".repeat(260))]);
    eq_array(
        "regexp_match_no_flags",
        &[t("foo"), t("(?:.|){99}")],
        &[Some("foo")],
    );
}

/// regex.sql: error conditions.
#[test]
fn regex_error_conditions() {
    // No back references in lookaround constraints.
    eq_error(
        "textregexeq",
        &[t("xyz"), t(r"x(\w)(?=\1)")],
        "2201B",
        "invalid regular expression: invalid backreference number",
    );
    eq_error(
        "textregexeq",
        &[t("xyz"), t(r"x(\w)(?=(\1))")],
        "2201B",
        "invalid regular expression: invalid backreference number",
    );
    // An invalid character code.
    eq_error(
        "textregexeq",
        &[t("a"), t(r"\x7fffffff")],
        "2201B",
        r"invalid regular expression: invalid escape \ sequence",
    );
}

/// strings.sql: T581 regular expression substring.
#[test]
fn strings_substring_similar() {
    substring_similar("abcdefg", r#"a#"(b_d)#"%"#, Some("#"), Some("bcd"));
    // No match.
    substring_similar("abcdefg", r#"#"(b_d)#"%"#, Some("#"), None);
    // The first and last parts are not greedy.
    substring_similar("abcdefg", r#"a#"%#"g"#, Some("#"), Some("bcdef"));
    substring_similar("abcdefg", r#"a*#"%#"g*"#, Some("#"), Some("abcdefg"));
    // A vertical bar affects only its part.
    substring_similar("abcdefg", r#"a|b#"%#"g"#, Some("#"), Some("bcdef"));
    substring_similar("abcdefg", r#"a#"%#"x|g"#, Some("#"), Some("bcdef"));
    substring_similar("abcdefg", r#"a#"%|ab#"g"#, Some("#"), Some("bcdef"));
    // More than two part separators.
    eq_error(
        "similar_to_escape_2",
        &[t(r#"a*#"%#"g*#"x"#), t("#")],
        "2200C",
        "SQL regular expression may not contain more than two escape-double-quote separators",
    );
    // With 0 or 1 separator, parts 1 and 3 are empty.
    substring_similar("abcdefg", r#"a#"%g"#, Some("#"), Some("bcdefg"));
    substring_similar("abcdefg", "a%g", Some("#"), Some("abcdefg"));
    // Two arguments: a POSIX pattern.
    eq_text("textregexsubstr", &[t("abcdefg"), t("c.e")], "cde");
    eq_text("textregexsubstr", &[t("abcdefg"), t("b(.*)f")], "cde");
    // A match, but not of the subexpression.
    eq_null("textregexsubstr", &[t("foo"), t("foo(bar)?")]);
}

/// strings.sql: SIMILAR TO.
#[test]
fn strings_similar_to() {
    similar_to("abcdefg", "_bcd%", None, true);
    similar_to("abcdefg", "bcd%", None, false);
    similar_to("abcdefg", "_bcd#%", Some("#"), false);
    similar_to("abcd%", "_bcd#%", Some("#"), true);
    // The default escape character is the backslash.
    similar_to("abcdefg", r"_bcd\%", None, false);
    // An empty string means no escape character.
    similar_to(r"abcd\efg", r"_bcd\%", Some(""), true);
    eq_error_hint(
        "similar_to_escape_2",
        &[t("_bcd#%"), t("##")],
        "22025",
        "invalid escape string",
        "Escape string must be empty or one character.",
    );
}

/// strings.sql: characters that the conversion leaves alone in character classes.
#[test]
fn strings_similar_to_escape_in_character_classes() {
    eq_text(
        "similar_to_escape_1",
        &[t("_[_[:alpha:]_]_")],
        "^(?:.[_[:alpha:]_].)$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t("%[%[:alnum:]%]%")],
        "^(?:.*[%[:alnum:]%].*)$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t(".[.[:alnum:].].")],
        r"^(?:\.[.[:alnum:].]\.)$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t("$[$[:alnum:]$]$")],
        r"^(?:\$[$[:alnum:]$]\$)$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t("()[([:alnum:](]()")],
        "^(?:(?:)[([:alnum:](](?:))$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t(r"^[^[:alnum:]^[^^][[^^]][\^][[\^]]\^]^")],
        r"^(?:\^[^[:alnum:]^[^^][[^^]][\^][[\^]]\^]\^)$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t("[]%][^]%][^%]%")],
        "^(?:[]%][^]%][^%].*)$",
    );
    eq_text("similar_to_escape_1", &[t("[^^]^")], r"^(?:[^^]\^)$");
    eq_text(
        "similar_to_escape_2",
        &[t("[|a]%"), t("|")],
        r"^(?:[\a].*)$",
    );
}

/// strings.sql: regexp_replace.
#[test]
fn strings_regexp_replace() {
    eq_text(
        "textregexreplace_noopt",
        &[
            t("1112223333"),
            t(r"(\d{3})(\d{3})(\d{4})"),
            t(r"(\1) \2-\3"),
        ],
        "(111) 222-3333",
    );
    eq_text(
        "textregexreplace",
        &[t("foobarrbazz"), t(r"(.)\1"), t(r"X\&Y"), t("g")],
        "fXooYbaXrrYbaXzzY",
    );
    eq_text(
        "textregexreplace",
        &[t("foobarrbazz"), t(r"(.)\1"), t(r"X\\Y"), t("g")],
        r"fX\YbaX\YbaX\Y",
    );
    // A backslash at the end and one before an ordinary character.
    eq_text(
        "textregexreplace_noopt",
        &[t("foobarrbazz"), t(r"(.)\1"), t(r"X\Y\1Z\")],
        r"fX\YoZ\barrbazz",
    );
    eq_text(
        "textregexreplace",
        &[t("AAA   BBB   CCC   "), t(r"\s+"), t(" "), t("g")],
        "AAA BBB CCC ",
    );
    eq_text(
        "textregexreplace",
        &[t("AAA"), t("^|$"), t("Z"), t("g")],
        "ZAAAZ",
    );
    eq_text(
        "textregexreplace",
        &[t("AAA aaa"), t("A+"), t("Z"), t("gi")],
        "Z Z",
    );
    // An invalid option.
    eq_error(
        "textregexreplace",
        &[t("AAA aaa"), t("A+"), t("Z"), t("z")],
        "22023",
        r#"invalid regular expression option: "z""#,
    );
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("A PostgreSQL function"), t("A|e|i|o|u"), t("X"), i(1)],
        "X PostgreSQL function",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[
            t("A PostgreSQL function"),
            t("A|e|i|o|u"),
            t("X"),
            i(1),
            i(2),
        ],
        "A PXstgreSQL function",
    );
    eq_text(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(1),
            i(0),
            t("i"),
        ],
        "X PXstgrXSQL fXnctXXn",
    );
    eq_text(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(1),
            i(1),
            t("i"),
        ],
        "X PostgreSQL function",
    );
    eq_text(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(1),
            i(2),
            t("i"),
        ],
        "A PXstgreSQL function",
    );
    eq_text(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(1),
            i(3),
            t("i"),
        ],
        "A PostgrXSQL function",
    );
    eq_text(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(1),
            i(9),
            t("i"),
        ],
        "A PostgreSQL function",
    );
    eq_text(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("A|e|i|o|u"),
            t("X"),
            i(7),
            i(0),
            t("i"),
        ],
        "A PostgrXSQL fXnctXXn",
    );
    // 'g' with an explicit n is ignored.
    eq_text(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(1),
            i(1),
            t("g"),
        ],
        "A PXstgreSQL function",
    );
    eq_error(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(-1),
            i(0),
            t("i"),
        ],
        "22023",
        r#"invalid value for parameter "start": -1"#,
    );
    eq_error(
        "textregexreplace_extended",
        &[
            t("A PostgreSQL function"),
            t("a|e|i|o|u"),
            t("X"),
            i(1),
            i(-1),
            t("i"),
        ],
        "22023",
        r#"invalid value for parameter "n": -1"#,
    );
    // Flags that look like the start parameter.
    eq_error_hint(
        "textregexreplace",
        &[t("A PostgreSQL function"), t("a|e|i|o|u"), t("X"), t("1")],
        "22023",
        r#"invalid regular expression option: "1""#,
        "If you meant to use regexp_replace() with a start parameter, cast the fourth argument to integer explicitly.",
    );
}

/// strings.sql: regexp_count.
#[test]
fn strings_regexp_count() {
    eq_int(
        "regexp_count_no_start",
        &[t("123123123123123"), t("(12)3")],
        5,
    );
    eq_int(
        "regexp_count_no_flags",
        &[t("123123123123"), t("123"), i(1)],
        4,
    );
    eq_int(
        "regexp_count_no_flags",
        &[t("123123123123"), t("123"), i(3)],
        3,
    );
    eq_int(
        "regexp_count_no_flags",
        &[t("123123123123"), t("123"), i(33)],
        0,
    );
    eq_int(
        "regexp_count",
        &[t("ABCABCABCABC"), t("Abc"), i(1), t("")],
        0,
    );
    eq_int(
        "regexp_count",
        &[t("ABCABCABCABC"), t("Abc"), i(1), t("i")],
        4,
    );
    eq_error(
        "regexp_count_no_flags",
        &[t("123123123123"), t("123"), i(0)],
        "22023",
        r#"invalid value for parameter "start": 0"#,
    );
    eq_error(
        "regexp_count_no_flags",
        &[t("123123123123"), t("123"), i(-3)],
        "22023",
        r#"invalid value for parameter "start": -3"#,
    );
}

/// strings.sql: regexp_like.
#[test]
fn strings_regexp_like() {
    eq_bool(
        "regexp_like_no_flags",
        &[t("Steven"), t("^Ste(v|ph)en$")],
        true,
    );
    eq_bool("regexp_like", &[t("a\nd"), t("a.d"), t("n")], false);
    eq_bool("regexp_like", &[t("a\nd"), t("a.d"), t("s")], true);
    eq_bool("regexp_like", &[t("abc"), t(" a . c "), t("x")], true);
    eq_error(
        "regexp_like",
        &[t("abc"), t("a.c"), t("g")],
        "22023",
        r#"regexp_like() does not support the "global" option"#,
    );
}

/// strings.sql: regexp_instr.
#[test]
fn strings_regexp_instr() {
    eq_int("regexp_instr_no_start", &[t("abcdefghi"), t("d.f")], 4);
    eq_int("regexp_instr_no_start", &[t("abcdefghi"), t("d.q")], 0);
    eq_int("regexp_instr_no_start", &[t("abcabcabc"), t("a.c")], 1);
    eq_int("regexp_instr_no_n", &[t("abcabcabc"), t("a.c"), i(2)], 4);
    eq_int(
        "regexp_instr_no_endoption",
        &[t("abcabcabc"), t("a.c"), i(1), i(3)],
        7,
    );
    eq_int(
        "regexp_instr_no_endoption",
        &[t("abcabcabc"), t("a.c"), i(1), i(4)],
        0,
    );
    eq_int(
        "regexp_instr_no_subexpr",
        &[t("abcabcabc"), t("A.C"), i(1), i(2), i(0), t("i")],
        4,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(0),
            t("i"),
            i(0),
        ],
        1,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(0),
            t("i"),
            i(1),
        ],
        1,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(0),
            t("i"),
            i(2),
        ],
        4,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(0),
            t("i"),
            i(3),
        ],
        5,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(0),
            t("i"),
            i(4),
        ],
        7,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(0),
            t("i"),
            i(5),
        ],
        0,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(1),
            t("i"),
            i(0),
        ],
        9,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(1),
            t("i"),
            i(1),
        ],
        4,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(1),
            t("i"),
            i(2),
        ],
        9,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(1),
            t("i"),
            i(3),
        ],
        7,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(1),
            t("i"),
            i(4),
        ],
        9,
    );
    eq_int(
        "regexp_instr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            i(1),
            t("i"),
            i(5),
        ],
        0,
    );
    eq_int(
        "regexp_instr",
        &[t("foo"), t("foo(bar)?"), i(1), i(1), i(0), t(""), i(1)],
        0,
    );
    eq_error(
        "regexp_instr_no_endoption",
        &[t("abcabcabc"), t("a.c"), i(0), i(1)],
        "22023",
        r#"invalid value for parameter "start": 0"#,
    );
    eq_error(
        "regexp_instr_no_endoption",
        &[t("abcabcabc"), t("a.c"), i(1), i(0)],
        "22023",
        r#"invalid value for parameter "n": 0"#,
    );
    eq_error(
        "regexp_instr_no_flags",
        &[t("abcabcabc"), t("a.c"), i(1), i(1), i(-1)],
        "22023",
        r#"invalid value for parameter "endoption": -1"#,
    );
    eq_error(
        "regexp_instr_no_flags",
        &[t("abcabcabc"), t("a.c"), i(1), i(1), i(2)],
        "22023",
        r#"invalid value for parameter "endoption": 2"#,
    );
    eq_error(
        "regexp_instr_no_subexpr",
        &[t("abcabcabc"), t("a.c"), i(1), i(1), i(0), t("g")],
        "22023",
        r#"regexp_instr() does not support the "global" option"#,
    );
    eq_error(
        "regexp_instr",
        &[t("abcabcabc"), t("a.c"), i(1), i(1), i(0), t(""), i(-1)],
        "22023",
        r#"invalid value for parameter "subexpr": -1"#,
    );
}

/// strings.sql: regexp_substr.
#[test]
fn strings_regexp_substr() {
    eq_text("regexp_substr_no_start", &[t("abcdefghi"), t("d.f")], "def");
    eq_null("regexp_substr_no_start", &[t("abcdefghi"), t("d.q")]);
    eq_text("regexp_substr_no_start", &[t("abcabcabc"), t("a.c")], "abc");
    eq_text(
        "regexp_substr_no_n",
        &[t("abcabcabc"), t("a.c"), i(2)],
        "abc",
    );
    eq_text(
        "regexp_substr_no_flags",
        &[t("abcabcabc"), t("a.c"), i(1), i(3)],
        "abc",
    );
    eq_null(
        "regexp_substr_no_flags",
        &[t("abcabcabc"), t("a.c"), i(1), i(4)],
    );
    eq_text(
        "regexp_substr_no_subexpr",
        &[t("abcabcabc"), t("A.C"), i(1), i(2), t("i")],
        "abc",
    );
    eq_text(
        "regexp_substr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            t("i"),
            i(0),
        ],
        "12345678",
    );
    eq_text(
        "regexp_substr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            t("i"),
            i(1),
        ],
        "123",
    );
    eq_text(
        "regexp_substr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            t("i"),
            i(2),
        ],
        "45678",
    );
    eq_text(
        "regexp_substr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            t("i"),
            i(3),
        ],
        "56",
    );
    eq_text(
        "regexp_substr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            t("i"),
            i(4),
        ],
        "78",
    );
    eq_null(
        "regexp_substr",
        &[
            t("1234567890"),
            t("(123)(4(56)(78))"),
            i(1),
            i(1),
            t("i"),
            i(5),
        ],
    );
    eq_null(
        "regexp_substr",
        &[t("foo"), t("foo(bar)?"), i(1), i(1), t(""), i(1)],
    );
    eq_error(
        "regexp_substr_no_flags",
        &[t("abcabcabc"), t("a.c"), i(0), i(1)],
        "22023",
        r#"invalid value for parameter "start": 0"#,
    );
    eq_error(
        "regexp_substr_no_flags",
        &[t("abcabcabc"), t("a.c"), i(1), i(0)],
        "22023",
        r#"invalid value for parameter "n": 0"#,
    );
    eq_error(
        "regexp_substr_no_subexpr",
        &[t("abcabcabc"), t("a.c"), i(1), i(1), t("g")],
        "22023",
        r#"regexp_substr() does not support the "global" option"#,
    );
    eq_error(
        "regexp_substr",
        &[t("abcabcabc"), t("a.c"), i(1), i(1), t(""), i(-1)],
        "22023",
        r#"invalid value for parameter "subexpr": -1"#,
    );
}

/// strings.sql: regexp_matches.
#[test]
fn strings_regexp_matches() {
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobarbequebaz"), t("(bar)(beque)")],
        &[&[Some("bar"), Some("beque")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("foObARbEqUEbAz"), t("(bar)(beque)"), t("i")],
        &[&[Some("bAR"), Some("bEqUE")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("foobarbequebazilbarfbonk"), t("(b[^b]+)(b[^b]+)"), t("g")],
        &[
            &[Some("bar"), Some("beque")],
            &[Some("bazil"), Some("barf")],
        ],
    );
    // An empty capture group.
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobarbequebaz"), t("(bar)(.*)(beque)")],
        &[&[Some("bar"), Some(""), Some("beque")]],
    );
    // No match.
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobarbequebaz"), t("(bar)(.+)(beque)")],
        &[],
    );
    // An optional capture group that did not match.
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobarbequebaz"), t("(bar)(.+)?(beque)")],
        &[&[Some("bar"), None, Some("beque")]],
    );
    // No capture groups.
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("foobarbequebaz"), t("barbeque")],
        &[&[Some("barbeque")]],
    );
    // Matches of the start and the end of a line have length zero.
    eq_arrays(
        "regexp_matches",
        &[t("foo\nbar\nbequq\nbaz"), t("^"), t("mg")],
        &[&[Some("")], &[Some("")], &[Some("")], &[Some("")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("foo\nbar\nbequq\nbaz"), t("$"), t("mg")],
        &[&[Some("")], &[Some("")], &[Some("")], &[Some("")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("1\n2\n3\n4\n"), t("^.?"), t("mg")],
        &[
            &[Some("1")],
            &[Some("2")],
            &[Some("3")],
            &[Some("4")],
            &[Some("")],
        ],
    );
    eq_arrays(
        "regexp_matches",
        &[t("\n1\n2\n3\n4\n"), t(".?$"), t("mg")],
        &[
            &[Some("")],
            &[Some("1")],
            &[Some("")],
            &[Some("2")],
            &[Some("")],
            &[Some("3")],
            &[Some("")],
            &[Some("4")],
            &[Some("")],
            &[Some("")],
        ],
    );
    eq_arrays(
        "regexp_matches",
        &[t("\n1\n2\n3\n4"), t(".?$"), t("mg")],
        &[
            &[Some("")],
            &[Some("1")],
            &[Some("")],
            &[Some("2")],
            &[Some("")],
            &[Some("3")],
            &[Some("")],
            &[Some("4")],
            &[Some("")],
        ],
    );
    eq_arrays_error(
        "regexp_matches",
        &[t("foobarbequebaz"), t("(bar)(beque)"), t("gz")],
        "22023",
        r#"invalid regular expression option: "z""#,
    );
    eq_arrays_error(
        "regexp_matches_no_flags",
        &[t("foobarbequebaz"), t("(barbeque")],
        "2201B",
        "invalid regular expression: parentheses () not balanced",
    );
    eq_arrays_error(
        "regexp_matches_no_flags",
        &[t("foobarbequebaz"), t("(bar)(beque){2,1}")],
        "2201B",
        "invalid regular expression: invalid repetition count(s)",
    );
}

/// strings.sql: regexp_split_to_table and regexp_split_to_array.
#[test]
fn strings_regexp_split() {
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("the quick brown fox jumps over the lazy dog"), t(r"\s+")],
        &[
            "the", "quick", "brown", "fox", "jumps", "over", "the", "lazy", "dog",
        ],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("the quick brown fox jumps over the lazy dog"), t(r"\s+")],
        &[
            Some("the"),
            Some("quick"),
            Some("brown"),
            Some("fox"),
            Some("jumps"),
            Some("over"),
            Some("the"),
            Some("lazy"),
            Some("dog"),
        ],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("the quick brown fox jumps over the lazy dog"), t(r"\s*")],
        &[
            "t", "h", "e", "q", "u", "i", "c", "k", "b", "r", "o", "w", "n", "f", "o", "x", "j",
            "u", "m", "p", "s", "o", "v", "e", "r", "t", "h", "e", "l", "a", "z", "y", "d", "o",
            "g",
        ],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("the quick brown fox jumps over the lazy dog"), t(r"\s*")],
        &[
            Some("t"),
            Some("h"),
            Some("e"),
            Some("q"),
            Some("u"),
            Some("i"),
            Some("c"),
            Some("k"),
            Some("b"),
            Some("r"),
            Some("o"),
            Some("w"),
            Some("n"),
            Some("f"),
            Some("o"),
            Some("x"),
            Some("j"),
            Some("u"),
            Some("m"),
            Some("p"),
            Some("s"),
            Some("o"),
            Some("v"),
            Some("e"),
            Some("r"),
            Some("t"),
            Some("h"),
            Some("e"),
            Some("l"),
            Some("a"),
            Some("z"),
            Some("y"),
            Some("d"),
            Some("o"),
            Some("g"),
        ],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("the quick brown fox jumps over the lazy dog"), t("")],
        &[
            "t", "h", "e", " ", "q", "u", "i", "c", "k", " ", "b", "r", "o", "w", "n", " ", "f",
            "o", "x", " ", "j", "u", "m", "p", "s", " ", "o", "v", "e", "r", " ", "t", "h", "e",
            " ", "l", "a", "z", "y", " ", "d", "o", "g",
        ],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("the quick brown fox jumps over the lazy dog"), t("")],
        &[
            Some("t"),
            Some("h"),
            Some("e"),
            Some(" "),
            Some("q"),
            Some("u"),
            Some("i"),
            Some("c"),
            Some("k"),
            Some(" "),
            Some("b"),
            Some("r"),
            Some("o"),
            Some("w"),
            Some("n"),
            Some(" "),
            Some("f"),
            Some("o"),
            Some("x"),
            Some(" "),
            Some("j"),
            Some("u"),
            Some("m"),
            Some("p"),
            Some("s"),
            Some(" "),
            Some("o"),
            Some("v"),
            Some("e"),
            Some("r"),
            Some(" "),
            Some("t"),
            Some("h"),
            Some("e"),
            Some(" "),
            Some("l"),
            Some("a"),
            Some("z"),
            Some("y"),
            Some(" "),
            Some("d"),
            Some("o"),
            Some("g"),
        ],
    );
    eq_rows(
        "regexp_split_to_table",
        &[
            t("thE QUick bROWn FOx jUMPs ovEr The lazy dOG"),
            t("e"),
            t("i"),
        ],
        &["th", " QUick bROWn FOx jUMPs ov", "r Th", " lazy dOG"],
    );
    eq_array(
        "regexp_split_to_array",
        &[
            t("thE QUick bROWn FOx jUMPs ovEr The lazy dOG"),
            t("e"),
            t("i"),
        ],
        &[
            Some("th"),
            Some(" QUick bROWn FOx jUMPs ov"),
            Some("r Th"),
            Some(" lazy dOG"),
        ],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[
            t("the quick brown fox jumps over the lazy dog"),
            t("nomatch"),
        ],
        &["the quick brown fox jumps over the lazy dog"],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[
            t("the quick brown fox jumps over the lazy dog"),
            t("nomatch"),
        ],
        &[Some("the quick brown fox jumps over the lazy dog")],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("123456"), t("1")],
        &[Some(""), Some("23456")],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("123456"), t("6")],
        &[Some("12345"), Some("")],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("123456"), t(".")],
        &[
            Some(""),
            Some(""),
            Some(""),
            Some(""),
            Some(""),
            Some(""),
            Some(""),
        ],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("123456"), t("")],
        &[
            Some("1"),
            Some("2"),
            Some("3"),
            Some("4"),
            Some("5"),
            Some("6"),
        ],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("123456"), t("(?:)")],
        &[
            Some("1"),
            Some("2"),
            Some("3"),
            Some("4"),
            Some("5"),
            Some("6"),
        ],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("1"), t("")],
        &[Some("1")],
    );
    eq_rows_error(
        "regexp_split_to_table",
        &[
            t("thE QUick bROWn FOx jUMPs ovEr The lazy dOG"),
            t("e"),
            t("zippy"),
        ],
        "22023",
        r#"invalid regular expression option: "z""#,
    );
    eq_array_error(
        "regexp_split_to_array",
        &[
            t("thE QUick bROWn FOx jUMPs ovEr The lazy dOG"),
            t("e"),
            t("iz"),
        ],
        "22023",
        r#"invalid regular expression option: "z""#,
    );
    eq_rows_error(
        "regexp_split_to_table",
        &[
            t("thE QUick bROWn FOx jUMPs ovEr The lazy dOG"),
            t("e"),
            t("g"),
        ],
        "22023",
        r#"regexp_split_to_table() does not support the "global" option"#,
    );
    eq_array_error(
        "regexp_split_to_array",
        &[
            t("thE QUick bROWn FOx jUMPs ovEr The lazy dOG"),
            t("e"),
            t("g"),
        ],
        "22023",
        r#"regexp_split_to_array() does not support the "global" option"#,
    );
}

/// The operators of text, name and bpchar.
#[test]
fn operators() {
    eq_bool("textregexeq", &[t("abc"), t("b")], true);
    eq_bool("textregexne", &[t("abc"), t("b")], false);
    eq_bool("textregexeq", &[t("abc"), t("B")], false);
    eq_bool("textregexne", &[t("abc"), t("B")], true);
    eq_bool("texticregexeq", &[t("abc"), t("B")], true);
    eq_bool("texticregexne", &[t("abc"), t("B")], false);
    eq_bool("texticregexeq", &[t("ABC"), t("^abc$")], true);
    eq_bool("texticregexeq", &[t("abc"), t("d")], false);
    eq_bool("texticregexne", &[t("abc"), t("d")], true);
    eq_bool("textregexeq", &[t(""), t("")], true);
    eq_bool("textregexeq", &[t(""), t("^$")], true);
    eq_bool("textregexeq", &[t(""), t(".")], false);
    eq_bool("nameregexeq", &[t("pg_class"), t("^pg_")], true);
    eq_bool("nameregexne", &[t("pg_class"), t("^pg_")], false);
    eq_bool("nameregexeq", &[t("pg_class"), t("^PG_")], false);
    eq_bool("nameicregexeq", &[t("pg_class"), t("^PG_")], true);
    eq_bool("nameicregexne", &[t("pg_class"), t("^PG_")], false);
    eq_bool("nameicregexne", &[t("pg_class"), t("^xx")], true);
    eq_bool("textregexeq", &[t("ab   "), t("b $")], false);
    eq_bool("textregexne", &[t("ab   "), t("b $")], true);
    eq_bool("texticregexeq", &[t("ab   "), t("B $")], false);
    eq_bool("texticregexne", &[t("ab   "), t("B $")], true);
}

/// A pattern that does not compile.
#[test]
fn invalid_patterns() {
    eq_error(
        "textregexeq",
        &[t("a"), t("(")],
        "2201B",
        "invalid regular expression: parentheses () not balanced",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t("a{2,1}")],
        "2201B",
        "invalid regular expression: invalid repetition count(s)",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t("[a")],
        "2201B",
        "invalid regular expression: brackets [] not balanced",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t("*")],
        "2201B",
        "invalid regular expression: quantifier operand invalid",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t(r"\1")],
        "2201B",
        "invalid regular expression: invalid backreference number",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t("[[:foo:]]")],
        "2201B",
        "invalid regular expression: invalid character class",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t("a{1")],
        "2201B",
        "invalid regular expression: braces {} not balanced",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t("[b-a]")],
        "2201B",
        "invalid regular expression: invalid character range",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t("(?z)a")],
        "2201B",
        "invalid regular expression: invalid embedded option",
    );
    eq_error(
        "textregexeq",
        &[t("a"), t(r"a\")],
        "2201B",
        r"invalid regular expression: invalid escape \ sequence",
    );
    eq_error(
        "textregexsubstr",
        &[t("a"), t("(a")],
        "2201B",
        "invalid regular expression: parentheses () not balanced",
    );
    eq_error(
        "textregexreplace_noopt",
        &[t("a"), t("(a"), t("b")],
        "2201B",
        "invalid regular expression: parentheses () not balanced",
    );
    eq_error(
        "regexp_count_no_start",
        &[t("a"), t("(a")],
        "2201B",
        "invalid regular expression: parentheses () not balanced",
    );
    eq_rows_error(
        "regexp_split_to_table_no_flags",
        &[t("a"), t("(a")],
        "2201B",
        "invalid regular expression: parentheses () not balanced",
    );
}

/// The options of parse_re_flags.
#[test]
fn flags() {
    // 'b': a basic regular expression.
    eq_bool("regexp_like", &[t("abc"), t("a.c"), t("b")], true);
    eq_bool("regexp_like", &[t("a+c"), t("a+c"), t("b")], true);
    eq_bool("regexp_like", &[t("aac"), t("a+c"), t("b")], false);
    eq_bool("regexp_like", &[t("aac"), t(r"a\{2\}c"), t("b")], true);
    // 'e': an extended regular expression.
    eq_bool("regexp_like", &[t("aac"), t("a+c"), t("e")], false);
    eq_bool("regexp_like", &[t("a1"), t(r"a\d"), t("e")], false);
    eq_bool("regexp_like", &[t("ad"), t(r"a\d"), t("e")], true);
    eq_bool("regexp_like", &[t("a1"), t(r"a\d"), t("")], true);
    eq_bool("regexp_like", &[t("ABC"), t("abc"), t("i")], true);
    // 'c' after 'i': case matters.
    eq_bool("regexp_like", &[t("ABC"), t("abc"), t("ic")], false);
    eq_bool("regexp_like", &[t("ABC"), t("abc"), t("ci")], true);
    // 'q': a literal string.
    eq_bool("regexp_like", &[t("a.c"), t("a.c"), t("q")], true);
    eq_bool("regexp_like", &[t("abc"), t("a.c"), t("q")], false);
    eq_bool("regexp_like", &[t("A.C"), t("a.c"), t("qi")], true);
    // A later flavor replaces 'q'.
    eq_bool("regexp_like", &[t("abc"), t("a.c"), t("qe")], true);
    eq_bool("regexp_like", &[t("abc"), t("a.c"), t("eq")], false);
    eq_bool("regexp_like", &[t("abc"), t("a.c"), t("qb")], true);
    // 'm' and 'n': newline-sensitive.
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("m")], true);
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("n")], true);
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("")], false);
    eq_bool("regexp_like", &[t("a\nb"), t("a.b"), t("n")], false);
    // 'p': a newline changes . and [^ only.
    eq_bool("regexp_like", &[t("a\nb"), t("a.b"), t("p")], false);
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("p")], false);
    eq_bool("regexp_like", &[t("a\nb"), t("a[^x]b"), t("p")], false);
    // 'w': a newline changes ^ and $ only.
    eq_bool("regexp_like", &[t("a\nb"), t("a.b"), t("w")], true);
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("w")], true);
    eq_bool("regexp_like", &[t("a\nb"), t("^b"), t("w")], true);
    // 's' after 'n': a newline is ordinary.
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("ns")], false);
    eq_bool("regexp_like", &[t("a\nb"), t("a.b"), t("ns")], true);
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("pw")], true);
    eq_bool("regexp_like", &[t("a\nb"), t("a.b"), t("pw")], true);
    eq_bool("regexp_like", &[t("a\nb"), t("a$"), t("wp")], false);
    eq_bool("regexp_like", &[t("a\nb"), t("a.b"), t("wp")], false);
    // 'x': expanded syntax.
    eq_bool(
        "regexp_like",
        &[t("abc"), t("a b c # comment"), t("x")],
        true,
    );
    // 't' after 'x': tight syntax.
    eq_bool("regexp_like", &[t("abc"), t("a b c"), t("xt")], false);
    eq_bool("regexp_like", &[t("a b c"), t("a b c"), t("xt")], true);
    eq_bool("regexp_like", &[t("abc"), t("a b c"), t("tx")], true);
    eq_error(
        "regexp_like",
        &[t("abc"), t("abc"), t("z")],
        "22023",
        r#"invalid regular expression option: "z""#,
    );
    eq_error(
        "regexp_like",
        &[t("abc"), t("abc"), t("iZ")],
        "22023",
        r#"invalid regular expression option: "Z""#,
    );
    // An option of several bytes.
    eq_error(
        "regexp_like",
        &[t("abc"), t("abc"), t("é")],
        "22023",
        r#"invalid regular expression option: "é""#,
    );
    eq_error(
        "regexp_like",
        &[t("abc"), t("abc"), t("i€x")],
        "22023",
        r#"invalid regular expression option: "€""#,
    );
    eq_error(
        "regexp_like",
        &[t("abc"), t("abc"), t(" ")],
        "22023",
        r#"invalid regular expression option: " ""#,
    );
    eq_error(
        "regexp_like",
        &[t("abc"), t("abc"), t("G")],
        "22023",
        r#"invalid regular expression option: "G""#,
    );
    eq_error_hint(
        "textregexreplace",
        &[t("abc"), t("b"), t("X"), t("9x")],
        "22023",
        r#"invalid regular expression option: "9""#,
        "If you meant to use regexp_replace() with a start parameter, cast the fourth argument to integer explicitly.",
    );
    eq_error_hint(
        "textregexreplace",
        &[t("abc"), t("b"), t("X"), t("0")],
        "22023",
        r#"invalid regular expression option: "0""#,
        "If you meant to use regexp_replace() with a start parameter, cast the fourth argument to integer explicitly.",
    );
    // A digit that is not first has no hint.
    eq_error(
        "textregexreplace",
        &[t("abc"), t("b"), t("X"), t("x1")],
        "22023",
        r#"invalid regular expression option: "1""#,
    );
    eq_text(
        "textregexreplace",
        &[t("abc"), t("b"), t("X"), t("")],
        "aXc",
    );
    eq_error(
        "textregexreplace_extended",
        &[t("abc"), t("b"), t("X"), i(1), i(1), t("1")],
        "22023",
        r#"invalid regular expression option: "1""#,
    );
    eq_error(
        "regexp_count",
        &[t("abc"), t("b"), i(1), t("g")],
        "22023",
        r#"regexp_count() does not support the "global" option"#,
    );
    eq_error(
        "regexp_count",
        &[t("abc"), t("b"), i(1), t("y")],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
    eq_error(
        "regexp_substr_no_subexpr",
        &[t("abc"), t("b"), i(1), i(1), t("y")],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
    eq_error(
        "regexp_instr_no_subexpr",
        &[t("abc"), t("b"), i(1), i(1), i(0), t("y")],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
    eq_array_error(
        "regexp_match",
        &[t("abc"), t("b"), t("y")],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
    eq_array_error_hint(
        "regexp_match",
        &[t("abc"), t("b"), t("g")],
        "22023",
        r#"regexp_match() does not support the "global" option"#,
        "Use the regexp_matches function instead.",
    );
    eq_array_error(
        "regexp_split_to_array",
        &[t("abc"), t("b"), t("y")],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
    eq_rows_error(
        "regexp_split_to_table",
        &[t("abc"), t("b"), t("y")],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
}

/// Options and directors in the pattern.
#[test]
fn embedded_options_and_directors() {
    eq_bool("textregexeq", &[t("ABC"), t("(?i)abc")], true);
    eq_bool("texticregexeq", &[t("ABC"), t("(?c)abc")], false);
    eq_bool("textregexeq", &[t("a.c"), t("***=a.c")], true);
    eq_bool("textregexeq", &[t("abc"), t("***=a.c")], false);
    eq_bool("textregexeq", &[t("abc"), t("***:a.c")], true);
    eq_bool("textregexeq", &[t("abc"), t("(?q)a.c")], false);
    eq_bool("textregexeq", &[t("a+"), t("(?b)a+")], true);
    eq_bool("textregexeq", &[t("a\nb"), t("(?n)a$")], true);
    eq_bool("regexp_like", &[t("abc"), t("(?i)ABC"), t("c")], true);
    eq_bool("regexp_like", &[t("a.c"), t("***=a.c"), t("i")], true);
}

/// The markers of the replacement of regexp_replace.
#[test]
fn regexp_replace_escapes() {
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("b"), t(r"[\&]")],
        "a[b]c",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("(b)"), t(r"[\1\1]")],
        "a[bb]c",
    );
    // A subexpression that the pattern lacks.
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("b"), t(r"[\1]")],
        "a[]c",
    );
    // A subexpression that did not match.
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("(x)?b"), t(r"[\1]")],
        "a[]c",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("b"), t(r"\\")],
        r"a\c",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("b"), t(r"\")],
        r"a\c",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("b"), t(r"\x")],
        r"a\xc",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("b"), t(r"\0")],
        r"a\0c",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("b"), t(r"\\1")],
        r"a\1c",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("(b)"), t(r"\\\1")],
        r"a\bc",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("(b)"), t(r"\é\1")],
        r"a\ébc",
    );
    eq_text(
        "textregexreplace_noopt",
        &[
            t("abcdefghijkl"),
            t("(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)"),
            t(r"\9\8\7\6\5\4\3\2\1\10"),
        ],
        "ihgfedcbaa0kl",
    );
    eq_text("textregexreplace_noopt", &[t("abc"), t(""), t("-")], "-abc");
    eq_text(
        "textregexreplace",
        &[t("abc"), t(""), t("-"), t("g")],
        "-a-b-c-",
    );
    eq_text(
        "textregexreplace",
        &[t("abc"), t("x*"), t("-"), t("g")],
        "-a-b-c-",
    );
    eq_text(
        "textregexreplace",
        &[t("abc"), t("b*"), t("-"), t("g")],
        "-a--c-",
    );
    eq_text("textregexreplace", &[t(""), t(""), t("-"), t("g")], "-");
    eq_text("textregexreplace_noopt", &[t(""), t("^"), t("-")], "-");
    eq_text(
        "textregexreplace_noopt",
        &[t("abc"), t("$"), t("-")],
        "abc-",
    );
    eq_text(
        "textregexreplace",
        &[t("aaa"), t("a"), t("b"), t("g")],
        "bbb",
    );
    eq_text("textregexreplace_noopt", &[t("aaa"), t("a"), t("")], "aa");
    eq_text("textregexreplace", &[t("aaa"), t("a"), t(""), t("g")], "");
    eq_text(
        "textregexreplace",
        &[t("abcabc"), t("(a)(b)(c)"), t(r"\3\2\1"), t("g")],
        "cbacba",
    );
    eq_text(
        "textregexreplace",
        &[t("abcabc"), t("(?:a)(b)"), t(r"<\1>"), t("g")],
        "<b>c<b>c",
    );
}

/// regexp_replace with a start and a match number.
#[test]
fn regexp_replace_extended() {
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("abcabc"), t("b"), t("X"), i(1)],
        "aXcabc",
    );
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("abcabc"), t("b"), t("X"), i(3)],
        "abcaXc",
    );
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("abcabc"), t("b"), t("X"), i(6)],
        "abcabc",
    );
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("abcabc"), t("b"), t("X"), i(7)],
        "abcabc",
    );
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("abcabc"), t("b"), t("X"), i(100)],
        "abcabc",
    );
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("abcabc"), t("$"), t("X"), i(7)],
        "abcabcX",
    );
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("abcabc"), t("$"), t("X"), i(8)],
        "abcabc",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abcabc"), t("b"), t("X"), i(1), i(0)],
        "aXcaXc",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abcabc"), t("b"), t("X"), i(1), i(2)],
        "abcaXc",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abcabc"), t("b"), t("X"), i(1), i(3)],
        "abcabc",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abcabc"), t("b"), t("X"), i(2147483647), i(2147483647)],
        "abcabc",
    );
    eq_text(
        "textregexreplace_extended",
        &[t("abcabc"), t("B"), t("X"), i(1), i(2), t("i")],
        "abcaXc",
    );
    eq_text(
        "textregexreplace_extended",
        &[t("abcabc"), t("B"), t("X"), i(1), i(0), t("c")],
        "abcabc",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abcabc"), t("(b)(c)"), t(r"\2\1"), i(2), i(2)],
        "abcacb",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t(""), t("-"), i(1), i(0)],
        "-a-b-c-",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t(""), t("-"), i(1), i(2)],
        "a-bc",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t(""), t("-"), i(1), i(4)],
        "abc-",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t(""), t("-"), i(1), i(5)],
        "abc",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t(""), t("-"), i(2), i(0)],
        "a-b-c-",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t(""), t("-"), i(4), i(0)],
        "abc-",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t("x*"), t("-"), i(2), i(2)],
        "ab-c",
    );
    eq_error(
        "textregexreplace_extended_no_n",
        &[t("abc"), t("b"), t("X"), i(0)],
        "22023",
        r#"invalid value for parameter "start": 0"#,
    );
    eq_error(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t("b"), t("X"), i(0), i(0)],
        "22023",
        r#"invalid value for parameter "start": 0"#,
    );
    eq_error(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t("b"), t("X"), i(1), i(-1)],
        "22023",
        r#"invalid value for parameter "n": -1"#,
    );
    // The start is checked first.
    eq_error(
        "textregexreplace_extended_no_flags",
        &[t("abc"), t("b"), t("X"), i(0), i(-1)],
        "22023",
        r#"invalid value for parameter "start": 0"#,
    );
    eq_error(
        "textregexreplace_extended",
        &[t("abc"), t("b"), t("X"), i(-2147483648), i(1), t("y")],
        "22023",
        r#"invalid value for parameter "start": -2147483648"#,
    );
    eq_text(
        "textregexreplace_extended",
        &[t("abc"), t("b"), t("X"), i(1), i(1), t("g")],
        "aXc",
    );
    eq_text(
        "textregexreplace_extended",
        &[t("abcabc"), t("b"), t("X"), i(1), i(0), t("g")],
        "aXcaXc",
    );
}

/// Characters of several bytes: positions count characters.
#[test]
fn multibyte() {
    eq_bool("textregexeq", &[t("héllo"), t("^h.llo$")], true);
    eq_bool("textregexeq", &[t("日本語"), t("^...$")], true);
    eq_bool("textregexeq", &[t("日本語"), t("本")], true);
    eq_bool("textregexeq", &[t("日本語"), t("^[日本語]+$")], true);
    eq_bool("textregexeq", &[t("😀a"), t("^.a$")], true);
    eq_text(
        "textregexsubstr",
        &[t("héllo wörld"), t("l+o w.")],
        "llo wö",
    );
    eq_text(
        "textregexsubstr",
        &[t("日本語テキスト"), t("語(.*)ス")],
        "テキ",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("héllo wörld"), t("(ö)"), t(r"[\1]")],
        "héllo w[ö]rld",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("héllo wörld"), t("ö"), t(r"<\&\&>")],
        "héllo w<öö>rld",
    );
    eq_text(
        "textregexreplace",
        &[t("äöü"), t(""), t("-"), t("g")],
        "-ä-ö-ü-",
    );
    eq_text("textregexreplace_noopt", &[t("äöü"), t("ö"), t("é")], "äéü");
    eq_text(
        "textregexreplace_extended_no_n",
        &[t("äöüäöü"), t("ö"), t("o"), i(3)],
        "äöüäoü",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("äöüäöü"), t("(ö)(ü)"), t(r"\2\1"), i(1), i(2)],
        "äöüäüö",
    );
    eq_text(
        "textregexreplace_extended_no_flags",
        &[t("äöüäöü"), t("ö"), t("😀"), i(1), i(0)],
        "ä😀üä😀ü",
    );
    eq_text(
        "textregexreplace",
        &[t("日本語日本語"), t("(本)"), t(r"\1\1"), t("g")],
        "日本本語日本本語",
    );
    eq_text(
        "textregexreplace",
        &[t("😀a😀b"), t("(.)"), t(r"\1\1"), t("g")],
        "😀😀aa😀😀bb",
    );
    eq_int("regexp_count_no_start", &[t("äöüäöü"), t("ö")], 2);
    eq_int("regexp_count_no_flags", &[t("äöüäöü"), t("ö"), i(3)], 1);
    eq_int("regexp_count_no_flags", &[t("äöüäöü"), t("ö"), i(6)], 0);
    eq_int("regexp_instr_no_start", &[t("äöüäöü"), t("ö")], 2);
    eq_int("regexp_instr_no_n", &[t("äöüäöü"), t("ö"), i(3)], 5);
    eq_int(
        "regexp_instr_no_flags",
        &[t("äöüäöü"), t("ö"), i(1), i(2), i(1)],
        6,
    );
    eq_int(
        "regexp_instr",
        &[t("日本語"), t("(本)(語)"), i(1), i(1), i(0), t(""), i(2)],
        3,
    );
    eq_text("regexp_substr_no_start", &[t("äöüäöü"), t("ö.")], "öü");
    eq_text("regexp_substr_no_n", &[t("äöüäöü"), t("ö."), i(3)], "öü");
    eq_text(
        "regexp_substr",
        &[t("日本語"), t("(本)(語)"), i(1), i(1), t(""), i(2)],
        "語",
    );
    eq_array(
        "regexp_match_no_flags",
        &[t("日本語"), t("(本)(語)?(x)?")],
        &[Some("本"), Some("語"), None],
    );
    eq_arrays(
        "regexp_matches",
        &[t("äöüäöü"), t("(ö)(ü)"), t("g")],
        &[&[Some("ö"), Some("ü")], &[Some("ö"), Some("ü")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("äöü"), t(""), t("g")],
        &[&[Some("")], &[Some("")], &[Some("")], &[Some("")]],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("äöüäöü"), t("ö")],
        &["ä", "üä", "ü"],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("äöü"), t("")],
        &["ä", "ö", "ü"],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("日本語"), t("本")],
        &[Some("日"), Some("語")],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("😀a😀b"), t("a")],
        &[Some("😀"), Some("😀b")],
    );
}

/// regexp_count: the start and matches of length zero.
#[test]
fn regexp_count_more() {
    eq_int("regexp_count_no_start", &[t("abc"), t("")], 4);
    eq_int("regexp_count_no_flags", &[t("abc"), t(""), i(1)], 4);
    eq_int("regexp_count_no_flags", &[t("abc"), t(""), i(2)], 3);
    eq_int("regexp_count_no_flags", &[t("abc"), t(""), i(4)], 1);
    eq_int("regexp_count_no_flags", &[t("abc"), t(""), i(5)], 0);
    eq_int("regexp_count_no_start", &[t(""), t("")], 1);
    eq_int("regexp_count_no_flags", &[t(""), t(""), i(1)], 1);
    eq_int("regexp_count_no_flags", &[t(""), t(""), i(2)], 0);
    eq_int("regexp_count_no_start", &[t(""), t("x")], 0);
    eq_int("regexp_count_no_start", &[t("aaa"), t("a*")], 2);
    eq_int("regexp_count_no_start", &[t("abab"), t("(a)(b)")], 2);
    eq_int(
        "regexp_count_no_flags",
        &[t("abc"), t("b"), i(2147483647)],
        0,
    );
    eq_int("regexp_count", &[t("abc"), t("B"), i(1), t("i")], 1);
    eq_int("regexp_count", &[t("a\nb\nc"), t("^."), i(1), t("n")], 3);
    eq_error(
        "regexp_count_no_flags",
        &[t("abc"), t("b"), i(-2147483648)],
        "22023",
        r#"invalid value for parameter "start": -2147483648"#,
    );
}

/// regexp_instr: subexpressions, the end option and the limits.
#[test]
fn regexp_instr_more() {
    eq_int("regexp_instr_no_start", &[t("abc"), t("")], 1);
    eq_int(
        "regexp_instr_no_endoption",
        &[t("abc"), t(""), i(1), i(2)],
        2,
    );
    eq_int(
        "regexp_instr_no_endoption",
        &[t("abc"), t(""), i(1), i(4)],
        4,
    );
    eq_int(
        "regexp_instr_no_flags",
        &[t("abc"), t(""), i(1), i(4), i(1)],
        4,
    );
    eq_int(
        "regexp_instr_no_endoption",
        &[t("abc"), t(""), i(1), i(5)],
        0,
    );
    eq_int("regexp_instr_no_start", &[t("abc"), t("$")], 4);
    eq_int(
        "regexp_instr_no_flags",
        &[t("abc"), t("$"), i(1), i(1), i(1)],
        4,
    );
    eq_int("regexp_instr_no_n", &[t("abc"), t("c"), i(4)], 0);
    eq_int("regexp_instr_no_n", &[t("abc"), t("c"), i(2147483647)], 0);
    eq_int(
        "regexp_instr",
        &[t("abcabc"), t("(b)(c)"), i(1), i(2), i(0), t(""), i(2)],
        6,
    );
    eq_int(
        "regexp_instr",
        &[t("abcabc"), t("(b)(c)"), i(1), i(2), i(1), t(""), i(2)],
        7,
    );
    eq_int(
        "regexp_instr",
        &[t("abcabc"), t("(b)(c)"), i(1), i(2), i(1), t(""), i(3)],
        0,
    );
    // No subexpression in the pattern.
    eq_int(
        "regexp_instr",
        &[t("abcabc"), t("bc"), i(1), i(1), i(0), t(""), i(1)],
        2,
    );
    eq_int(
        "regexp_instr",
        &[t("abcabc"), t("bc"), i(1), i(1), i(0), t(""), i(2)],
        0,
    );
    eq_int(
        "regexp_instr",
        &[t("abcabc"), t("b(x)?c"), i(1), i(1), i(1), t(""), i(1)],
        0,
    );
    eq_int(
        "regexp_instr",
        &[t("abcabc"), t("(?:b)(c)"), i(1), i(2), i(0), t(""), i(1)],
        6,
    );
    eq_int(
        "regexp_instr_no_flags",
        &[t("abc"), t("b"), i(1), i(1), i(1)],
        3,
    );
    eq_int(
        "regexp_instr_no_endoption",
        &[t("abc"), t("b"), i(1), i(2147483647)],
        0,
    );
    eq_int(
        "regexp_instr",
        &[t("abc"), t("b"), i(1), i(1), i(0), t(""), i(2147483647)],
        0,
    );
    eq_error(
        "regexp_instr_no_endoption",
        &[t("abc"), t("b"), i(1), i(-1)],
        "22023",
        r#"invalid value for parameter "n": -1"#,
    );
    // The start is checked first.
    eq_error(
        "regexp_instr",
        &[t("abc"), t("b"), i(-1), i(-1), i(5), t("g"), i(-1)],
        "22023",
        r#"invalid value for parameter "start": -1"#,
    );
    eq_error(
        "regexp_instr",
        &[t("abc"), t("b"), i(1), i(-1), i(5), t("g"), i(-1)],
        "22023",
        r#"invalid value for parameter "n": -1"#,
    );
    eq_error(
        "regexp_instr",
        &[t("abc"), t("b"), i(1), i(1), i(5), t("g"), i(-1)],
        "22023",
        r#"invalid value for parameter "endoption": 5"#,
    );
    eq_error(
        "regexp_instr",
        &[t("abc"), t("b"), i(1), i(1), i(1), t("g"), i(-1)],
        "22023",
        r#"invalid value for parameter "subexpr": -1"#,
    );
    eq_error(
        "regexp_instr",
        &[t("abc"), t("b"), i(1), i(1), i(1), t("y"), i(1)],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
}

/// regexp_substr: subexpressions and the limits.
#[test]
fn regexp_substr_more() {
    eq_text("regexp_substr_no_start", &[t("abc"), t("")], "");
    eq_text("regexp_substr_no_n", &[t("abc"), t(""), i(4)], "");
    eq_null("regexp_substr_no_n", &[t("abc"), t(""), i(5)]);
    eq_text("regexp_substr_no_n", &[t("abc"), t("c"), i(3)], "c");
    eq_null("regexp_substr_no_n", &[t("abc"), t("c"), i(4)]);
    eq_text(
        "regexp_substr",
        &[t("abcabc"), t("(b)(c)"), i(1), i(2), t(""), i(2)],
        "c",
    );
    eq_null(
        "regexp_substr",
        &[t("abcabc"), t("(b)(c)"), i(1), i(2), t(""), i(3)],
    );
    eq_text(
        "regexp_substr",
        &[t("abcabc"), t("bc"), i(1), i(1), t(""), i(1)],
        "bc",
    );
    eq_null(
        "regexp_substr",
        &[t("abcabc"), t("bc"), i(1), i(1), t(""), i(2)],
    );
    eq_null(
        "regexp_substr",
        &[t("abcabc"), t("b(x)?c"), i(1), i(1), t(""), i(1)],
    );
    eq_text(
        "regexp_substr",
        &[t("abcabc"), t("b(x*)c"), i(1), i(1), t(""), i(1)],
        "",
    );
    eq_text(
        "regexp_substr_no_subexpr",
        &[t("ABC"), t("b"), i(1), i(1), t("i")],
        "B",
    );
    eq_null(
        "regexp_substr_no_flags",
        &[t("abc"), t("b"), i(1), i(2147483647)],
    );
    eq_null("regexp_substr_no_n", &[t("abc"), t("b"), i(2147483647)]);
    // The start is checked first.
    eq_error(
        "regexp_substr",
        &[t("abc"), t("b"), i(-1), i(-1), t("g"), i(-1)],
        "22023",
        r#"invalid value for parameter "start": -1"#,
    );
    eq_error(
        "regexp_substr",
        &[t("abc"), t("b"), i(1), i(-1), t("g"), i(-1)],
        "22023",
        r#"invalid value for parameter "n": -1"#,
    );
    eq_error(
        "regexp_substr",
        &[t("abc"), t("b"), i(1), i(1), t("g"), i(-1)],
        "22023",
        r#"invalid value for parameter "subexpr": -1"#,
    );
    eq_error(
        "regexp_substr",
        &[t("abc"), t("b"), i(1), i(1), t("y"), i(1)],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
}

/// regexp_match and regexp_matches: more cases.
#[test]
fn regexp_match_more() {
    eq_array(
        "regexp_match_no_flags",
        &[t("abc"), t("(a)|(b)")],
        &[Some("a"), None],
    );
    eq_array(
        "regexp_match_no_flags",
        &[t("abc"), t("(x)?(b)(c)")],
        &[None, Some("b"), Some("c")],
    );
    eq_array("regexp_match", &[t("abc"), t("B"), t("i")], &[Some("b")]);
    eq_array(
        "regexp_match_no_flags",
        &[t("abc"), t("(?:b)")],
        &[Some("b")],
    );
    eq_array("regexp_match_no_flags", &[t(""), t("")], &[Some("")]);
    eq_array("regexp_match_no_flags", &[t(""), t("()")], &[Some("")]);
    eq_array_error(
        "regexp_match_no_flags",
        &[t("abc"), t("(")],
        "2201B",
        "invalid regular expression: parentheses () not balanced",
    );
    eq_arrays(
        "regexp_matches",
        &[t("abc"), t(""), t("g")],
        &[&[Some("")], &[Some("")], &[Some("")], &[Some("")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("abc"), t("x*"), t("g")],
        &[&[Some("")], &[Some("")], &[Some("")], &[Some("")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("abcabc"), t("b"), t("g")],
        &[&[Some("b")], &[Some("b")]],
    );
    eq_arrays(
        "regexp_matches_no_flags",
        &[t("abcabc"), t("b")],
        &[&[Some("b")]],
    );
    eq_arrays(
        "regexp_matches",
        &[t("abcabc"), t("(a)|(b)"), t("g")],
        &[
            &[Some("a"), None],
            &[None, Some("b")],
            &[Some("a"), None],
            &[None, Some("b")],
        ],
    );
    eq_arrays(
        "regexp_matches",
        &[t("aXbxc"), t("x"), t("gi")],
        &[&[Some("X")], &[Some("x")]],
    );
    eq_arrays("regexp_matches", &[t(""), t(""), t("g")], &[&[Some("")]]);
    eq_arrays("regexp_matches", &[t("abc"), t("d"), t("g")], &[]);
    eq_arrays_error(
        "regexp_matches",
        &[t("abc"), t("b"), t("y")],
        "22023",
        r#"invalid regular expression option: "y""#,
    );
}

/// regexp_split_to_table: degenerate matches.
#[test]
fn regexp_split_more() {
    eq_rows("regexp_split_to_table_no_flags", &[t(""), t("")], &[""]);
    eq_rows("regexp_split_to_table_no_flags", &[t(""), t("x")], &[""]);
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("abc"), t("^")],
        &["abc"],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("abc"), t("$")],
        &["abc"],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("abc"), t("a")],
        &["", "bc"],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("abc"), t("c")],
        &["ab", ""],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("abc"), t("abc")],
        &["", ""],
    );
    eq_rows(
        "regexp_split_to_table",
        &[t("aXbxc"), t("x"), t("i")],
        &["a", "b", "c"],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("a,b,,c"), t(",")],
        &["a", "b", "", "c"],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("a1b22c"), t(r"\d*")],
        &["a", "b", "c"],
    );
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("abc"), t("b*")],
        &["a", "c"],
    );
    eq_rows(
        "regexp_split_to_table",
        &[t("a\nb"), t("^"), t("n")],
        &["a\n", "b"],
    );
    eq_rows_error(
        "regexp_split_to_table",
        &[t("abc"), t("b"), t("g")],
        "22023",
        r#"regexp_split_to_table() does not support the "global" option"#,
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t(""), t("")],
        &[Some("")],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("a,b,,c"), t(",")],
        &[Some("a"), Some("b"), Some(""), Some("c")],
    );
    eq_array(
        "regexp_split_to_array_no_flags",
        &[t("abc"), t("abc")],
        &[Some(""), Some("")],
    );
}

/// similar_to_escape and similar_escape: more cases.
#[test]
fn similar_to_escape_more() {
    eq_text("similar_to_escape_1", &[t("")], "^(?:)$");
    eq_text("similar_to_escape_1", &[t("abc")], "^(?:abc)$");
    eq_text("similar_to_escape_1", &[t("a|b")], "^(?:a|b)$");
    eq_text(
        "similar_to_escape_1",
        &[t(r"a.b^c$d\\e")],
        r"^(?:a\.b\^c\$d\\e)$",
    );
    eq_text("similar_to_escape_1", &[t(r"a\.b")], r"^(?:a\.b)$");
    eq_text("similar_to_escape_1", &[t(r"a\\b")], r"^(?:a\\b)$");
    eq_text("similar_to_escape_1", &[t(r"a\")], "^(?:a)$");
    eq_text("similar_to_escape_2", &[t(r"a\"), t("")], r"^(?:a\\)$");
    eq_text("similar_to_escape_2", &[t(r"a\b"), t("")], r"^(?:a\\b)$");
    eq_text(
        "similar_to_escape_2",
        &[t(r"[a\b]"), t("")],
        r"^(?:[a\\b])$",
    );
    eq_text("similar_to_escape_1", &[t(r"[a\]b]")], r"^(?:[a\]b])$");
    eq_text("similar_to_escape_1", &[t(r"[\]b]")], r"^(?:[\]b])$");
    eq_text("similar_to_escape_1", &[t("[]]_")], "^(?:[]].)$");
    eq_text("similar_to_escape_1", &[t("[^]]_")], "^(?:[^]].)$");
    eq_text("similar_to_escape_1", &[t("[a]]_")], "^(?:[a]].)$");
    eq_text(
        "similar_to_escape_1",
        &[t("[[:alpha:]]_")],
        "^(?:[[:alpha:]].)$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t("[_%(.]_%(")],
        "^(?:[_%(.]..*(?:)$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t("(a|b)*c+d?e{2}")],
        "^(?:(?:a|b)*c+d?e{2})$",
    );
    eq_text(
        "similar_to_escape_1",
        &[t(r#"a\"b\"c"#)],
        "^(?:a){1,1}?(b){1,1}(?:c)$",
    );
    eq_text("similar_to_escape_1", &[t(r#"a\"b"#)], "^(?:a){1,1}?(b)$");
    eq_text(
        "similar_to_escape_1",
        &[t(r#"\"\""#)],
        "^(?:){1,1}?(){1,1}(?:)$",
    );
    eq_error(
        "similar_to_escape_1",
        &[t(r#"a\"b\"c\"d"#)],
        "2200C",
        "SQL regular expression may not contain more than two escape-double-quote separators",
    );
    // An escape-double-quote in a bracket is literal.
    eq_text(
        "similar_to_escape_1",
        &[t(r#"[a\"b]\"c"#)],
        r#"^(?:[a\"b]){1,1}?(c)$"#,
    );
    eq_text(
        "similar_to_escape_1",
        &[t(r#"[\"][\"][\"]"#)],
        r#"^(?:[\"][\"][\"])$"#,
    );
    eq_text(
        "similar_to_escape_2",
        &[t(r#"a#"b#"c"#), t("#")],
        "^(?:a){1,1}?(b){1,1}(?:c)$",
    );
    eq_text("similar_to_escape_2", &[t("a##b"), t("#")], r"^(?:a\#b)$");
    eq_text(
        "similar_to_escape_2",
        &[t("a#%b#_c"), t("#")],
        r"^(?:a\%b\_c)$",
    );
    eq_text("similar_to_escape_2", &[t(r"a\b"), t("#")], r"^(?:a\\b)$");
    // The escape character wins over its other meaning.
    eq_text("similar_to_escape_2", &[t("a%b"), t("%")], r"^(?:a\b)$");
    eq_text("similar_to_escape_2", &[t("a_b"), t("_")], r"^(?:a\b)$");
    eq_text("similar_to_escape_2", &[t("a[b"), t("[")], r"^(?:a\b)$");
    // An escape character of several bytes.
    eq_text("similar_to_escape_2", &[t("aéb"), t("é")], r"^(?:a\b)$");
    eq_text(
        "similar_to_escape_2",
        &[t(r#"aé"bé"c"#), t("é")],
        "^(?:a){1,1}?(b){1,1}(?:c)$",
    );
    eq_text(
        "similar_to_escape_2",
        &[t("aééb€é€"), t("é")],
        r"^(?:a\éb€\€)$",
    );
    eq_text(
        "similar_to_escape_2",
        &[t("[é]]é%_"), t("é")],
        r"^(?:[\]]\%.)$",
    );
    eq_text("similar_to_escape_2", &[t("aé"), t("é")], "^(?:a)$");
    eq_text(
        "similar_to_escape_2",
        &[t("日本%語_"), t("本")],
        r"^(?:日\%語.)$",
    );
    eq_text(
        "similar_to_escape_2",
        &[t("日本%語_"), t("#")],
        "^(?:日本.*語.)$",
    );
    eq_text(
        "similar_to_escape_2",
        &[t("日#本%語_"), t("#")],
        r"^(?:日\本.*語.)$",
    );
    eq_error_hint(
        "similar_to_escape_2",
        &[t("a"), t("ab")],
        "22025",
        "invalid escape string",
        "Escape string must be empty or one character.",
    );
    eq_error_hint(
        "similar_to_escape_2",
        &[t("a"), t("éé")],
        "22025",
        "invalid escape string",
        "Escape string must be empty or one character.",
    );
    eq_text("similar_to_escape_2", &[t("a"), t("é")], "^(?:a)$");
    eq_error_hint(
        "similar_to_escape_2",
        &[t("a"), t(r"\\")],
        "22025",
        "invalid escape string",
        "Escape string must be empty or one character.",
    );
    eq_text("similar_escape", &[t("a%b_c"), t("#")], "^(?:a.*b.c)$");
    eq_text("similar_escape", &[t("a#%b"), t("#")], r"^(?:a\%b)$");
    // A NULL escape means the backslash.
    eq_text("similar_escape", &[t(r"a\%b"), Value::Null], r"^(?:a\%b)$");
    eq_null("similar_escape", &[Value::Null, t("#")]);
    eq_null("similar_escape", &[Value::Null, Value::Null]);
    eq_error_hint(
        "similar_escape",
        &[t("a"), t("##")],
        "22025",
        "invalid escape string",
        "Escape string must be empty or one character.",
    );
    eq_text("similar_escape", &[t("a%"), t("")], "^(?:a.*)$");
}

/// SIMILAR TO: more cases.
#[test]
fn similar_to_more() {
    similar_to("abc", "abc", None, true);
    similar_to("abc", "a", None, false);
    similar_to("abc", "(b|c)%", None, false);
    similar_to("abc", "%(b|d)%", None, true);
    similar_to("a.c", "a.c", None, true);
    // A dot is literal.
    similar_to("abc", "a.c", None, false);
    similar_to("a^c$", "a^c$", None, true);
    similar_to("abc", "[a-c]{3}", None, true);
    similar_to("abc", "a_c|x", None, true);
    similar_to("x", "a_c|x", None, true);
    similar_to("ac", "a_c|x", None, false);
    similar_to("a%c", r"a\%c", None, true);
    similar_to("abc", r"a\%c", None, false);
    // The class escapes of the engine work.
    similar_to("a1c", r"a\dc", None, true);
    similar_to("日本語", "日_語", None, true);
    similar_to("日本語", "日%", None, true);
    similar_to("日本語", "日é_語", Some("é"), false);
    similar_to("日_語", "日é_語", Some("é"), true);
    substring_similar(
        "日本語テキスト",
        r#"日#"%#"スト"#,
        Some("#"),
        Some("本語テキ"),
    );
    substring_similar("abcdefg", r#"é"a%é"%"#, Some("é"), Some("abcdefg"));
}

/// Classes and case with ASCII characters.
#[test]
fn character_classes_ascii() {
    eq_bool("textregexeq", &[t("a1_ "), t(r"^\w\d\w\s$")], true);
    eq_bool(
        "textregexeq",
        &[
            t("a1_ "),
            t("^[[:alpha:]][[:digit:]][[:punct:]][[:space:]]$"),
        ],
        true,
    );
    eq_bool(
        "textregexeq",
        &[t("aB"), t("^[[:lower:]][[:upper:]]$")],
        true,
    );
    eq_bool(
        "texticregexeq",
        &[t("AB"), t("^[[:lower:]][[:lower:]]$")],
        true,
    );
    eq_bool("texticregexeq", &[t("ab"), t("^[A-Z]+$")], true);
    eq_text(
        "textregexreplace",
        &[t("Hello World"), t("[[:upper:]]"), t("x"), t("g")],
        "xello xorld",
    );
    eq_text(
        "textregexreplace",
        &[t("Hello World"), t(r"\W"), t(""), t("g")],
        "HelloWorld",
    );
    eq_text(
        "textregexreplace_noopt",
        &[t("hello world"), t(r"\mw"), t("W")],
        "hello World",
    );
}

/// Classes and case with characters that are not ASCII. The C locale knows none of them.
#[test]
fn character_classes_not_ascii() {
    eq_bool("textregexeq", &[t("é"), t(r"^\w$")], false);
    eq_bool("textregexeq", &[t("é"), t(r"^\W$")], true);
    eq_bool("textregexeq", &[t("é"), t("^[[:alpha:]]$")], false);
    eq_bool("textregexeq", &[t("é"), t("^[[:lower:]]$")], false);
    eq_bool("textregexeq", &[t("É"), t("^[[:upper:]]$")], false);
    eq_bool("textregexeq", &[t("é"), t("^[[:alnum:]]$")], false);
    eq_bool("textregexeq", &[t("é"), t("^[[:punct:]]$")], false);
    eq_bool("textregexeq", &[t("é"), t("^[[:graph:]]$")], false);
    eq_bool("textregexeq", &[t("é"), t("^[[:print:]]$")], false);
    eq_bool("texticregexeq", &[t("É"), t("é")], false);
    eq_bool("texticregexeq", &[t("é"), t("É")], false);
    eq_bool("texticregexne", &[t("É"), t("é")], true);
    eq_bool("texticregexeq", &[t("ÉCOLE"), t("^école$")], false);
    eq_bool("texticregexeq", &[t("école"), t("^[É]COLE$")], false);
    eq_bool("texticregexeq", &[t("Σ"), t("σ")], false);
    eq_bool("texticregexeq", &[t("я"), t("Я")], false);
    eq_bool("texticregexeq", &[t("ǅ"), t("ǆ")], false);
    eq_bool("texticregexeq", &[t("ß"), t("SS")], false);
    eq_bool("texticregexeq", &[t("İ"), t("i")], false);
    eq_bool("texticregexeq", &[t("ı"), t("I")], false);
    // ARABIC-INDIC DIGIT THREE.
    eq_bool("textregexeq", &[t("٣"), t(r"^\d$")], false);
    eq_bool("textregexeq", &[t("٣"), t("^[[:digit:]]$")], false);
    eq_bool("textregexeq", &[t("٣"), t(r"^\w$")], false);
    // NO-BREAK SPACE.
    eq_bool("textregexeq", &[t(" "), t(r"^\s$")], false);
    // EM SPACE.
    eq_bool("textregexeq", &[t(" "), t(r"^\s$")], false);
    eq_bool("textregexeq", &[t(" "), t("^[[:space:]]$")], false);
    eq_bool("textregexeq", &[t("日"), t(r"^\w$")], false);
    eq_bool("textregexeq", &[t("日"), t("^[[:alpha:]]$")], false);
    // EM DASH.
    eq_bool("textregexeq", &[t("—"), t("^[[:punct:]]$")], false);
    eq_bool("textregexeq", &[t("€"), t("^[[:punct:]]$")], false);
    eq_bool("textregexeq", &[t("😀"), t(r"^\w$")], false);
    eq_bool("textregexeq", &[t("😀"), t("^[[:graph:]]$")], false);
    eq_bool("textregexeq", &[t("déjà vu"), t(r"^\w+\s\w+$")], false);
    eq_bool("textregexeq", &[t("déjà"), t(r"\mdéjà\M")], false);
    eq_bool("textregexeq", &[t("xdéjàx"), t(r"\mdéjà\M")], false);
    eq_bool("textregexeq", &[t("édéjàé"), t(r"\mdéjà\M")], false);
    eq_bool("textregexeq", &[t("é"), t(r"\y")], false);
    eq_bool("textregexeq", &[t("aé"), t(r"a\M")], true);
    eq_bool("textregexeq", &[t("aé"), t(r"a\Y")], false);
    eq_text(
        "textregexreplace",
        &[t("ÀB àb"), t("[[:lower:]]"), t("x"), t("g")],
        "ÀB àx",
    );
    eq_text(
        "textregexreplace",
        &[t("ÀB àb"), t("[[:upper:]]"), t("x"), t("g")],
        "Àx àb",
    );
    eq_text(
        "textregexreplace",
        &[t("ÀB àb"), t("à"), t("x"), t("gi")],
        "ÀB xb",
    );
    eq_text(
        "textregexreplace",
        &[t("Ünïcödé text"), t(r"\w+"), t(r"<\&>"), t("g")],
        "Ü<n>ï<c>ö<d>é <text>",
    );
    eq_text(
        "textregexreplace",
        &[t("naïve café"), t(r"\W+"), t("_"), t("g")],
        "na_ve_caf_",
    );
    eq_int("regexp_count_no_start", &[t("été à côté"), t(r"\w+")], 3);
    eq_int("regexp_count", &[t("ÉTÉ été"), t("é"), i(1), t("i")], 2);
    eq_null(
        "regexp_substr_no_flags",
        &[t("prix: 12€ ou ١٢"), t(r"\d+"), i(1), i(2)],
    );
    eq_int("regexp_instr_no_start", &[t("aé b"), t(r"\M")], 2);
    eq_bool("regexp_like", &[t("ÉTÉ"), t("^été$"), t("i")], false);
    eq_rows(
        "regexp_split_to_table_no_flags",
        &[t("aéb"), t(r"\W")],
        &["a", "b"],
    );
    eq_rows(
        "regexp_split_to_table",
        &[t("aÉbéc"), t("é"), t("i")],
        &["aÉb", "c"],
    );
    eq_arrays(
        "regexp_matches",
        &[t("été ÉTÉ"), t("(é)t(é)"), t("gi")],
        &[&[Some("é"), Some("é")]],
    );
    eq_array_null("regexp_match_no_flags", &[t("École"), t(r"^(\w)(\W)?")]);
    similar_to("É", "[[:upper:]]", None, false);
    similar_to("é", "[[:alpha:]]", None, false);
    // The collation of the type name is "C".
    eq_bool("nameregexeq", &[t("é"), t(r"^\w$")], false);
    eq_bool("nameicregexeq", &[t("É"), t("é")], false);
}
