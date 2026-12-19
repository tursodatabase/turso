//! The answers of PostgreSQL 18 for the functions of `regexp.c` under the
//! two locales of the builtin provider: `COLLATE pg_c_utf8` and
//! `COLLATE pg_unicode_fast` on the arguments.
//!
//! The database of tursopg has the locale of `pg_c_utf8`, so a test of that
//! locale runs with the default collation too.
//!
//! A script made this file from the answers of the reference server.

use super::*;

/// The cases of `reference.rs` that have a character that is not ASCII.
#[test]
fn non_ascii() {
    under(C_UTF8, || {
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
        eq_text(
            "textregexreplace_noopt",
            &[t("abc"), t("(b)"), t(r"\é\1")],
            r"a\ébc",
        );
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
            &[t("a"), t("éé")],
            "22025",
            "invalid escape string",
            "Escape string must be empty or one character.",
        );
        eq_text("similar_to_escape_2", &[t("a"), t("é")], "^(?:a)$");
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
        eq_bool("textregexeq", &[t("é"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:lower:]]$")], true);
        eq_bool("textregexeq", &[t("É"), t("^[[:upper:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:print:]]$")], true);
        eq_bool("texticregexeq", &[t("É"), t("é")], true);
        eq_bool("texticregexeq", &[t("é"), t("É")], true);
        eq_bool("texticregexne", &[t("É"), t("é")], false);
        eq_bool("texticregexeq", &[t("ÉCOLE"), t("^école$")], true);
        eq_bool("texticregexeq", &[t("école"), t("^[É]COLE$")], true);
        eq_bool("texticregexeq", &[t("Σ"), t("σ")], true);
        eq_bool("texticregexeq", &[t("я"), t("Я")], true);
        eq_bool("texticregexeq", &[t("ǅ"), t("ǆ")], false);
        eq_bool("texticregexeq", &[t("ß"), t("SS")], false);
        eq_bool("texticregexeq", &[t("İ"), t("i")], false);
        eq_bool("texticregexeq", &[t("ı"), t("I")], false);
        // ARABIC-INDIC DIGIT THREE.
        eq_bool("textregexeq", &[t("٣"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t(r"^\w$")], false);
        // NO-BREAK SPACE.
        eq_bool("textregexeq", &[t("\u{a0}"), t(r"^\s$")], true);
        // EM SPACE.
        eq_bool("textregexeq", &[t("\u{2003}"), t(r"^\s$")], true);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:space:]]$")], true);
        eq_bool("textregexeq", &[t("日"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("日"), t("^[[:alpha:]]$")], true);
        // EM DASH.
        eq_bool("textregexeq", &[t("—"), t("^[[:punct:]]$")], true);
        eq_bool("textregexeq", &[t("€"), t("^[[:punct:]]$")], true);
        eq_bool("textregexeq", &[t("😀"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("déjà vu"), t(r"^\w+\s\w+$")], true);
        eq_bool("textregexeq", &[t("déjà"), t(r"\mdéjà\M")], true);
        eq_bool("textregexeq", &[t("xdéjàx"), t(r"\mdéjà\M")], false);
        eq_bool("textregexeq", &[t("édéjàé"), t(r"\mdéjà\M")], false);
        eq_bool("textregexeq", &[t("é"), t(r"\y")], true);
        eq_bool("textregexeq", &[t("aé"), t(r"a\M")], false);
        eq_bool("textregexeq", &[t("aé"), t(r"a\Y")], true);
        eq_text(
            "textregexreplace",
            &[t("ÀB àb"), t("[[:lower:]]"), t("x"), t("g")],
            "ÀB xx",
        );
        eq_text(
            "textregexreplace",
            &[t("ÀB àb"), t("[[:upper:]]"), t("x"), t("g")],
            "xx àb",
        );
        eq_text(
            "textregexreplace",
            &[t("ÀB àb"), t("à"), t("x"), t("gi")],
            "xB xb",
        );
        eq_text(
            "textregexreplace",
            &[t("Ünïcödé text"), t(r"\w+"), t(r"<\&>"), t("g")],
            "<Ünïcödé> <text>",
        );
        eq_text(
            "textregexreplace",
            &[t("naïve café"), t(r"\W+"), t("_"), t("g")],
            "naïve_café",
        );
        eq_int("regexp_count_no_start", &[t("été à côté"), t(r"\w+")], 3);
        eq_int("regexp_count", &[t("ÉTÉ été"), t("é"), i(1), t("i")], 4);
        eq_null(
            "regexp_substr_no_flags",
            &[t("prix: 12€ ou ١٢"), t(r"\d+"), i(1), i(2)],
        );
        eq_int("regexp_instr_no_start", &[t("aé b"), t(r"\M")], 3);
        eq_bool("regexp_like", &[t("ÉTÉ"), t("^été$"), t("i")], true);
        eq_rows(
            "regexp_split_to_table_no_flags",
            &[t("aéb"), t(r"\W")],
            &["aéb"],
        );
        eq_rows(
            "regexp_split_to_table",
            &[t("aÉbéc"), t("é"), t("i")],
            &["a", "b", "c"],
        );
        eq_arrays(
            "regexp_matches",
            &[t("été ÉTÉ"), t("(é)t(é)"), t("gi")],
            &[&[Some("é"), Some("é")], &[Some("É"), Some("É")]],
        );
        eq_array(
            "regexp_match_no_flags",
            &[t("École"), t(r"^(\w)(\W)?")],
            &[Some("É"), None],
        );
        similar_to("É", "[[:upper:]]", None, true);
        similar_to("é", "[[:alpha:]]", None, true);
        // The collation of the type name is "C".
        eq_bool("nameregexeq", &[t("é"), t(r"^\w$")], true);
        eq_bool("nameicregexeq", &[t("É"), t("é")], true);
    });
}

/// The classes of some characters.
#[test]
fn classes() {
    under(C_UTF8, || {
        // U+00E9: LATIN SMALL LETTER E WITH ACUTE.
        eq_bool("textregexeq", &[t("é"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:lower:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("^[[:ascii:]]$")], false);
        // U+00C9: its capital.
        eq_bool("textregexeq", &[t("É"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("É"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("É"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("É"), t("^[[:upper:]]$")], true);
        eq_bool("textregexeq", &[t("É"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("É"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("É"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("É"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("É"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("É"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("É"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("É"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("É"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("É"), t("^[[:ascii:]]$")], false);
        // U+01C5: a titlecase letter.
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t("^[[:ascii:]]$")], false);
        // U+00AA: FEMININE ORDINAL INDICATOR.
        eq_bool("textregexeq", &[t("ª"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("ª"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("ª"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("ª"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("ª"), t("^[[:lower:]]$")], true);
        eq_bool("textregexeq", &[t("ª"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("ª"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("ª"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("ª"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("ª"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("ª"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("ª"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("ª"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("ª"), t("^[[:ascii:]]$")], false);
        // U+02B0: a modifier letter.
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:lower:]]$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t("^[[:ascii:]]$")], false);
        // U+65E5: a letter without case.
        eq_bool("textregexeq", &[t("日"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("日"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("日"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("日"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("日"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("日"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("日"), t("^[[:ascii:]]$")], false);
        // U+0301: COMBINING ACUTE ACCENT.
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t("^[[:ascii:]]$")], false);
        // U+0345: COMBINING GREEK YPOGEGRAMMENI.
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:lower:]]$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t("^[[:ascii:]]$")], false);
        // U+2167: ROMAN NUMERAL EIGHT.
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:upper:]]$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t("^[[:ascii:]]$")], false);
        // U+00BD: VULGAR FRACTION ONE HALF.
        eq_bool("textregexeq", &[t("½"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("½"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("½"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("½"), t("^[[:ascii:]]$")], false);
        // U+00B2: SUPERSCRIPT TWO.
        eq_bool("textregexeq", &[t("²"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("²"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("²"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("²"), t("^[[:ascii:]]$")], false);
        // U+0663: ARABIC-INDIC DIGIT THREE.
        eq_bool("textregexeq", &[t("٣"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("٣"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("٣"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t("^[[:ascii:]]$")], false);
        // U+1D7D7: MATHEMATICAL BOLD DIGIT NINE.
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:ascii:]]$")], false);
        // U+203F: UNDERTIE.
        eq_bool("textregexeq", &[t("‿"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("‿"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("‿"), t("^[[:punct:]]$")], true);
        eq_bool("textregexeq", &[t("‿"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("‿"), t("^[[:ascii:]]$")], false);
        // U+2014: EM DASH.
        eq_bool("textregexeq", &[t("—"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("—"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("—"), t("^[[:punct:]]$")], true);
        eq_bool("textregexeq", &[t("—"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("—"), t("^[[:ascii:]]$")], false);
        // U+20AC: EURO SIGN.
        eq_bool("textregexeq", &[t("€"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("€"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("€"), t("^[[:punct:]]$")], true);
        eq_bool("textregexeq", &[t("€"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("€"), t("^[[:ascii:]]$")], false);
        // U+002B: PLUS SIGN.
        eq_bool("textregexeq", &[t("+"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("+"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("+"), t("^[[:punct:]]$")], true);
        eq_bool("textregexeq", &[t("+"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:ascii:]]$")], true);
        // U+00A0: NO-BREAK SPACE.
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:graph:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:space:]]$")], true);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t("^[[:ascii:]]$")], false);
        // U+2003: EM SPACE.
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:graph:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:space:]]$")], true);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t("^[[:ascii:]]$")], false);
        // U+2028: LINE SEPARATOR.
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:graph:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:print:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:space:]]$")], true);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t("^[[:ascii:]]$")], false);
        // U+0085: NEXT LINE.
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:graph:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:print:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:space:]]$")], true);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:cntrl:]]$")], true);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t("^[[:ascii:]]$")], false);
        // U+200D: ZERO WIDTH JOINER.
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t("^[[:ascii:]]$")], false);
        // U+00AD: SOFT HYPHEN.
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t("^[[:ascii:]]$")], false);
        // U+E000: private use.
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t("^[[:ascii:]]$")], false);
        // U+0378: not assigned.
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:graph:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:print:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t("^[[:ascii:]]$")], false);
        // U+1F600: an emoji.
        eq_bool("textregexeq", &[t("😀"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("😀"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("😀"), t("^[[:punct:]]$")], true);
        eq_bool("textregexeq", &[t("😀"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:ascii:]]$")], false);
        // U+10428: DESERET SMALL LETTER LONG I.
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:alpha:]]$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:lower:]]$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:graph:]]$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:print:]]$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:blank:]]$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:xdigit:]]$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t("^[[:ascii:]]$")], false);
        // U+10FFFF: the last code point.
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:alpha:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:digit:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:alnum:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:upper:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:lower:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:graph:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:print:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:space:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:word:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:cntrl:]]$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:blank:]]$")], false);
        eq_bool(
            "textregexeq",
            &[t("\u{10ffff}"), t("^[[:xdigit:]]$")],
            false,
        );
        eq_bool("textregexeq", &[t("\u{10ffff}"), t("^[[:ascii:]]$")], false);
    });
}

/// The class escapes.
#[test]
fn escapes() {
    under(C_UTF8, || {
        eq_bool("textregexeq", &[t("é"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("é"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("é"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("É"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("É"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("É"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("É"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("É"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("É"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("ǅ"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("ǅ"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("ª"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("ª"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("ª"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("ª"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("ª"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("ª"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("ʰ"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("ʰ"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("日"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("日"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("日"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("日"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("日"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("日"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{301}"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("\u{301}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{301}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("\u{345}"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("\u{345}"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("Ⅷ"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("Ⅷ"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("½"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("½"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("½"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("½"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("½"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("½"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("²"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("²"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("²"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("²"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("²"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("²"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("٣"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("٣"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("٣"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("٣"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("٣"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("٣"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("‿"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("‿"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("‿"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("‿"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("‿"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("‿"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("—"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("—"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("—"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("—"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("—"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("—"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("€"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("€"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("€"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("€"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("€"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("€"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("+"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("+"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("+"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("+"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("+"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("+"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{a0}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{a0}"), t(r"^\s$")], true);
        eq_bool("textregexeq", &[t("\u{a0}"), t(r"^\S$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{a0}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{2003}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{2003}"), t(r"^\s$")], true);
        eq_bool("textregexeq", &[t("\u{2003}"), t(r"^\S$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{2003}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{2028}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{2028}"), t(r"^\s$")], true);
        eq_bool("textregexeq", &[t("\u{2028}"), t(r"^\S$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{2028}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{85}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{85}"), t(r"^\s$")], true);
        eq_bool("textregexeq", &[t("\u{85}"), t(r"^\S$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{85}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{200d}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{200d}"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("\u{200d}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{200d}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{ad}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{ad}"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("\u{ad}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{ad}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{e000}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{e000}"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("\u{e000}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{e000}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("\u{378}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{378}"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("\u{378}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{378}"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("😀"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("😀"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("😀"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("😀"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("😀"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("😀"), t(r"^\W$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("𐐨"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("𐐨"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t(r"^\d$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t(r"^\D$")], true);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t(r"^\s$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t(r"^\S$")], true);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t(r"^\w$")], false);
        eq_bool("textregexeq", &[t("\u{10ffff}"), t(r"^\W$")], true);
    });
}

/// Pairs of letters that are the same letter in some other rule.
#[test]
fn icase_pairs() {
    under(C_UTF8, || {
        eq_bool("texticregexeq", &[t("Σ"), t("σ")], true);
        eq_bool("texticregexeq", &[t("Σ"), t("ς")], true);
        eq_bool("texticregexeq", &[t("σ"), t("Σ")], true);
        eq_bool("texticregexeq", &[t("σ"), t("ς")], false);
        eq_bool("texticregexeq", &[t("ς"), t("Σ")], false);
        eq_bool("texticregexeq", &[t("ς"), t("σ")], false);
        eq_bool("texticregexeq", &[t("İ"), t("ı")], false);
        eq_bool("texticregexeq", &[t("İ"), t("I")], false);
        eq_bool("texticregexeq", &[t("İ"), t("i")], false);
        eq_bool("texticregexeq", &[t("ı"), t("İ")], false);
        eq_bool("texticregexeq", &[t("ı"), t("I")], false);
        eq_bool("texticregexeq", &[t("ı"), t("i")], false);
        eq_bool("texticregexeq", &[t("I"), t("İ")], false);
        eq_bool("texticregexeq", &[t("I"), t("ı")], true);
        eq_bool("texticregexeq", &[t("I"), t("i")], true);
        eq_bool("texticregexeq", &[t("i"), t("İ")], true);
        eq_bool("texticregexeq", &[t("i"), t("ı")], false);
        eq_bool("texticregexeq", &[t("i"), t("I")], true);
        eq_bool("texticregexeq", &[t("ß"), t("ẞ")], true);
        eq_bool("texticregexeq", &[t("ẞ"), t("ß")], false);
        eq_bool("texticregexeq", &[t("Ǆ"), t("ǅ")], true);
        eq_bool("texticregexeq", &[t("Ǆ"), t("ǆ")], true);
        eq_bool("texticregexeq", &[t("Ǆ"), t("D")], false);
        eq_bool("texticregexeq", &[t("Ǆ"), t("d")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("Ǆ")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("ǆ")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("D")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("d")], false);
        eq_bool("texticregexeq", &[t("ǆ"), t("Ǆ")], true);
        eq_bool("texticregexeq", &[t("ǆ"), t("ǅ")], true);
        eq_bool("texticregexeq", &[t("ǆ"), t("D")], false);
        eq_bool("texticregexeq", &[t("ǆ"), t("d")], false);
        eq_bool("texticregexeq", &[t("D"), t("Ǆ")], false);
        eq_bool("texticregexeq", &[t("D"), t("ǅ")], false);
        eq_bool("texticregexeq", &[t("D"), t("ǆ")], false);
        eq_bool("texticregexeq", &[t("D"), t("d")], true);
        eq_bool("texticregexeq", &[t("d"), t("Ǆ")], false);
        eq_bool("texticregexeq", &[t("d"), t("ǅ")], false);
        eq_bool("texticregexeq", &[t("d"), t("ǆ")], false);
        eq_bool("texticregexeq", &[t("d"), t("D")], true);
        eq_bool("texticregexeq", &[t("K"), t("k")], true);
        eq_bool("texticregexeq", &[t("k"), t("K")], true);
        eq_bool("texticregexeq", &[t("k"), t("K")], true);
        eq_bool("texticregexeq", &[t("K"), t("k")], true);
        eq_bool("texticregexeq", &[t("ſ"), t("s")], false);
        eq_bool("texticregexeq", &[t("ſ"), t("S")], false);
        eq_bool("texticregexeq", &[t("s"), t("ſ")], false);
        eq_bool("texticregexeq", &[t("s"), t("S")], true);
        eq_bool("texticregexeq", &[t("S"), t("ſ")], true);
        eq_bool("texticregexeq", &[t("S"), t("s")], true);
        eq_bool("texticregexeq", &[t("Å"), t("å")], true);
        eq_bool("texticregexeq", &[t("Å"), t("å")], true);
        eq_bool("texticregexeq", &[t("å"), t("Å")], true);
        eq_bool("texticregexeq", &[t("å"), t("Å")], true);
        eq_bool("texticregexeq", &[t("µ"), t("μ")], false);
        eq_bool("texticregexeq", &[t("µ"), t("Μ")], false);
        eq_bool("texticregexeq", &[t("μ"), t("µ")], false);
        eq_bool("texticregexeq", &[t("μ"), t("Μ")], true);
        eq_bool("texticregexeq", &[t("Μ"), t("µ")], true);
        eq_bool("texticregexeq", &[t("Μ"), t("μ")], true);
        eq_bool("texticregexeq", &[t("θ"), t("ϑ")], false);
        eq_bool("texticregexeq", &[t("θ"), t("Θ")], true);
        eq_bool("texticregexeq", &[t("θ"), t("ϴ")], true);
        eq_bool("texticregexeq", &[t("ϑ"), t("θ")], false);
        eq_bool("texticregexeq", &[t("ϑ"), t("Θ")], false);
        eq_bool("texticregexeq", &[t("ϑ"), t("ϴ")], false);
        eq_bool("texticregexeq", &[t("Θ"), t("θ")], true);
        eq_bool("texticregexeq", &[t("Θ"), t("ϑ")], true);
        eq_bool("texticregexeq", &[t("Θ"), t("ϴ")], false);
        eq_bool("texticregexeq", &[t("ϴ"), t("θ")], false);
        eq_bool("texticregexeq", &[t("ϴ"), t("ϑ")], false);
        eq_bool("texticregexeq", &[t("ϴ"), t("Θ")], false);
        eq_bool("texticregexeq", &[t("ᾳ"), t("ᾼ")], true);
        eq_bool("texticregexeq", &[t("ᾼ"), t("ᾳ")], true);
        eq_bool("texticregexeq", &[t("ა"), t("Ა")], true);
        eq_bool("texticregexeq", &[t("Ა"), t("ა")], true);
        eq_bool("texticregexeq", &[t("ꭰ"), t("Ꭰ")], true);
        eq_bool("texticregexeq", &[t("Ꭰ"), t("ꭰ")], true);
        eq_bool("texticregexeq", &[t("𐐨"), t("𐐀")], true);
        eq_bool("texticregexeq", &[t("𐐀"), t("𐐨")], true);
        eq_bool("texticregexeq", &[t("ÿ"), t("Ÿ")], true);
        eq_bool("texticregexeq", &[t("Ÿ"), t("ÿ")], true);
        eq_bool("texticregexeq", &[t("ﬅ"), t("ﬆ")], false);
        eq_bool("texticregexeq", &[t("ﬆ"), t("ﬅ")], false);
        eq_bool("texticregexeq", &[t("ß"), t("SS")], false);
        eq_bool("texticregexeq", &[t("SS"), t("ß")], false);
        eq_bool("texticregexeq", &[t("ﬁ"), t("fi")], false);
        eq_bool("texticregexeq", &[t("ΌΣΟΣ"), t("^όσος$")], true);
        eq_bool("texticregexeq", &[t("ΌΣΟΣ"), t("^όσοσ$")], true);
        eq_bool("texticregexeq", &[t("όσος"), t("^ΌΣΟΣ$")], false);
        eq_bool("texticregexeq", &[t("ЁЖИК"), t("ёжик")], true);
        eq_bool("texticregexeq", &[t("ÀÉÎÕÜ"), t("^àéîõü$")], true);
        eq_bool("textregexeq", &[t("àéîõü"), t("^ÀÉÎÕÜ$")], false);
        eq_bool("texticregexeq", &[t("ԱՐԵՒ"), t("արեւ")], true);
    });
}

/// Brackets, ranges, classes and back references where case does not matter.
#[test]
fn icase_sets() {
    under(C_UTF8, || {
        eq_bool("texticregexeq", &[t("É"), t("^[à-ï]$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[À-Ï]$")], true);
        eq_bool("texticregexeq", &[t("÷"), t("^[À-Þ]$")], false);
        eq_bool("texticregexeq", &[t("ÿ"), t("^[À-Þ]$")], false);
        eq_bool("texticregexeq", &[t("Ÿ"), t("^[ø-ÿ]$")], true);
        eq_bool("texticregexeq", &[t("É"), t("^[^é]$")], false);
        eq_bool("texticregexeq", &[t("É"), t("^[^à-ï]$")], false);
        eq_bool("texticregexeq", &[t("Я"), t("^[а-я]$")], true);
        eq_bool("texticregexeq", &[t("ё"), t("^[А-Я]$")], false);
        eq_bool("texticregexeq", &[t("ς"), t("^[Α-Ω]$")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[Ǆ]$")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[ǆ]$")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[[:upper:]]$")], true);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[[:lower:]]$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[[:upper:]]$")], true);
        eq_bool("texticregexeq", &[t("É"), t("^[[:lower:]]$")], true);
        eq_bool("texticregexeq", &[t("日"), t("^[[:upper:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:upper:]]$")], false);
        eq_bool("texticregexeq", &[t("K"), t("^[a-z]$")], true);
        eq_bool("texticregexeq", &[t("ſ"), t("^[a-z]$")], false);
        eq_bool("texticregexeq", &[t("ı"), t("^[a-z]$")], false);
        eq_bool("texticregexeq", &[t("k"), t(r"^[\u2100-\u214f]$")], true);
        eq_bool("texticregexeq", &[t("éÉ"), t(r"^(.)\1$")], true);
        eq_bool("textregexeq", &[t("éÉ"), t(r"^(.)\1$")], false);
        eq_bool("texticregexeq", &[t("σς"), t(r"^(.)\1$")], false);
        eq_bool("texticregexeq", &[t("Σσ"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("ǅǆ"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("Iı"), t(r"^(.)\1$")], false);
        eq_bool("texticregexeq", &[t("İi"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("iİ"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("Kk"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("kK"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[[=É=]]$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[[.É.]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[=É=]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("(?i)É")], true);
        eq_bool("texticregexeq", &[t("é"), t("(?c)É")], false);
        eq_bool("textregexeq", &[t("É"), t(r"^\u00c9$")], true);
        eq_bool("texticregexeq", &[t("é"), t(r"^\u00c9$")], true);
        eq_bool("texticregexeq", &[t("𐐨"), t(r"^\U00010400$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[^a-z]$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^[\w]$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^[^\w]$")], false);
        eq_bool("textregexeq", &[t("é_"), t(r"^[\w]+$")], true);
        eq_bool("textregexeq", &[t("é-"), t(r"^[^\s\d]+$")], true);
        eq_bool("textregexeq", &[t("a"), t(r"^\U7FFFFFFE$")], false);
        eq_bool("texticregexeq", &[t("a"), t(r"^\U7FFFFFFE$")], false);
        eq_bool("texticregexeq", &[t("é"), t(r"^[b-\U7FFFFFFE]$")], true);
        eq_bool("texticregexeq", &[t("A"), t(r"^[b-\U7FFFFFFE]$")], false);
    });
}

/// Word boundaries and whole words.
#[test]
fn words() {
    under(C_UTF8, || {
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\w+"),
                t(r"<\&>"),
                t("g"),
            ],
            "<L>'<été>, <à> <Orléans>: <3>½ <m>² <ou> ١٢ €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\W+"),
                t("_"),
                t("g"),
            ],
            "L_été_à_Orléans_3_m_ou_",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\m"),
                t("|"),
                t("g"),
            ],
            "|L'|été, |à |Orléans: |3½ |m² |ou ١٢ €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\M"),
                t("|"),
                t("g"),
            ],
            "L|'été|, à| Orléans|: 3|½ m|² ou| ١٢ €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\y"),
                t("|"),
                t("g"),
            ],
            "|L|'|été|, |à| |Orléans|: |3|½ |m|² |ou| ١٢ €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\Y"),
                t("|"),
                t("g"),
            ],
            "L'é|t|é,| à O|r|l|é|a|n|s:| 3½| m²| o|u |١|٢| |€|",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\d"),
                t("#"),
                t("g"),
            ],
            "L'été, à Orléans: #½ m² ou ١٢ €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t("[[:punct:]]"),
                t("#"),
                t("g"),
            ],
            "L#été# à Orléans# 3½ m² ou ١٢ #",
        );
        eq_text(
            "textregexreplace",
            &[
                t("Привет, мир! Γειά σου Κόσμε."),
                t("[[:upper:]]"),
                t(r"<\&>"),
                t("g"),
            ],
            "<П>ривет, мир! <Γ>ειά σου <Κ>όσμε.",
        );
        eq_text(
            "textregexreplace",
            &[
                t("Привет, мир! Γειά σου Κόσμε."),
                t("[[:lower:]]+"),
                t(r"<\&>"),
                t("g"),
            ],
            "П<ривет>, <мир>! Γ<ειά> <σου> Κ<όσμε>.",
        );
        eq_text(
            "textregexreplace",
            &[t("東京 2020 東京"), t(r"\w+"), t(r"<\&>"), t("g")],
            "<東京> <2020> <東京>",
        );
        eq_rows(
            "regexp_split_to_table_no_flags",
            &[t("un\u{a0}deux\u{2003}trois quatre"), t(r"\s+")],
            &["un", "deux", "trois", "quatre"],
        );
        eq_array(
            "regexp_match_no_flags",
            &[t("jürgen@exämple.com"), t(r"(\w+)@(\w+)\.com")],
            &[Some("jürgen"), Some("exämple")],
        );
        eq_arrays(
            "regexp_matches",
            &[t("Élan élan ÉLAN"), t(r"\m(é)(LAN)\M"), t("gi")],
            &[
                &[Some("É"), Some("lan")],
                &[Some("é"), Some("lan")],
                &[Some("É"), Some("LAN")],
            ],
        );
        eq_text(
            "regexp_substr_no_start",
            &[t("a-Ünïcödé-b"), t(r"\w{2,}")],
            "Ünïcödé",
        );
        eq_int(
            "regexp_count",
            &[t("École école ÉCOLE"), t("école"), i(1), t("i")],
            3,
        );
        eq_int(
            "regexp_instr_no_subexpr",
            &[t("xx École"), t("é"), i(1), i(1), i(0), t("i")],
            4,
        );
        substring_similar(
            "Élan vital",
            r#"[[:upper:]]#"%#" [[:alpha:]]+"#,
            Some("#"),
            Some("lan"),
        );
    });
}

/// The cases of the other tests whose answer is different under
/// `pg_unicode_fast`.
#[test]
fn unicode_fast() {
    under(UNICODE_FAST, || {
        eq_bool("textregexeq", &[t("٣"), t(r"^\d$")], true);
        eq_bool("textregexeq", &[t("٣"), t("^[[:digit:]]$")], true);
        eq_bool("textregexeq", &[t("٣"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("€"), t("^[[:punct:]]$")], false);
        eq_text(
            "regexp_substr_no_flags",
            &[t("prix: 12€ ou ١٢"), t(r"\d+"), i(1), i(2)],
            "١٢",
        );
        eq_bool("textregexeq", &[t("٣"), t("^[[:digit:]]$")], true);
        eq_bool("textregexeq", &[t("٣"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("٣"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:digit:]]$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:alnum:]]$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t("^[[:word:]]$")], true);
        eq_bool("textregexeq", &[t("€"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("+"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("😀"), t("^[[:punct:]]$")], false);
        eq_bool("textregexeq", &[t("٣"), t(r"^\d$")], true);
        eq_bool("textregexeq", &[t("٣"), t(r"^\D$")], false);
        eq_bool("textregexeq", &[t("٣"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("٣"), t(r"^\W$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\d$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\D$")], false);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\w$")], true);
        eq_bool("textregexeq", &[t("𝟗"), t(r"^\W$")], false);
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\w+"),
                t(r"<\&>"),
                t("g"),
            ],
            "<L>'<été>, <à> <Orléans>: <3>½ <m>² <ou> <١٢> €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\W+"),
                t("_"),
                t("g"),
            ],
            "L_été_à_Orléans_3_m_ou_١٢_",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\m"),
                t("|"),
                t("g"),
            ],
            "|L'|été, |à |Orléans: |3½ |m² |ou |١٢ €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\M"),
                t("|"),
                t("g"),
            ],
            "L|'été|, à| Orléans|: 3|½ m|² ou| ١٢| €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\y"),
                t("|"),
                t("g"),
            ],
            "|L|'|été|, |à| |Orléans|: |3|½ |m|² |ou| |١٢| €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\Y"),
                t("|"),
                t("g"),
            ],
            "L'é|t|é,| à O|r|l|é|a|n|s:| 3½| m²| o|u ١|٢ |€|",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t(r"\d"),
                t("#"),
                t("g"),
            ],
            "L'été, à Orléans: #½ m² ou ## €",
        );
        eq_text(
            "textregexreplace",
            &[
                t("L'été, à Orléans: 3½ m² ou ١٢ €"),
                t("[[:punct:]]"),
                t("#"),
                t("g"),
            ],
            "L#été# à Orléans# 3½ m² ou ١٢ €",
        );
    });
}

/// Cases whose answer is the same under both locales.
#[test]
fn unicode_fast_icase() {
    under(UNICODE_FAST, || {
        eq_bool("texticregexeq", &[t("É"), t("^[à-ï]$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[À-Ï]$")], true);
        eq_bool("texticregexeq", &[t("÷"), t("^[À-Þ]$")], false);
        eq_bool("texticregexeq", &[t("ÿ"), t("^[À-Þ]$")], false);
        eq_bool("texticregexeq", &[t("Ÿ"), t("^[ø-ÿ]$")], true);
        eq_bool("texticregexeq", &[t("É"), t("^[^é]$")], false);
        eq_bool("texticregexeq", &[t("É"), t("^[^à-ï]$")], false);
        eq_bool("texticregexeq", &[t("Я"), t("^[а-я]$")], true);
        eq_bool("texticregexeq", &[t("ё"), t("^[А-Я]$")], false);
        eq_bool("texticregexeq", &[t("ς"), t("^[Α-Ω]$")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[Ǆ]$")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[ǆ]$")], false);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[[:upper:]]$")], true);
        eq_bool("texticregexeq", &[t("ǅ"), t("^[[:lower:]]$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[[:upper:]]$")], true);
        eq_bool("texticregexeq", &[t("É"), t("^[[:lower:]]$")], true);
        eq_bool("texticregexeq", &[t("日"), t("^[[:upper:]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[:upper:]]$")], false);
        eq_bool("texticregexeq", &[t("K"), t("^[a-z]$")], true);
        eq_bool("texticregexeq", &[t("ſ"), t("^[a-z]$")], false);
        eq_bool("texticregexeq", &[t("ı"), t("^[a-z]$")], false);
        eq_bool("texticregexeq", &[t("k"), t(r"^[\u2100-\u214f]$")], true);
        eq_bool("texticregexeq", &[t("éÉ"), t(r"^(.)\1$")], true);
        eq_bool("textregexeq", &[t("éÉ"), t(r"^(.)\1$")], false);
        eq_bool("texticregexeq", &[t("σς"), t(r"^(.)\1$")], false);
        eq_bool("texticregexeq", &[t("Σσ"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("ǅǆ"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("Iı"), t(r"^(.)\1$")], false);
        eq_bool("texticregexeq", &[t("İi"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("iİ"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("Kk"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("kK"), t(r"^(.)\1$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[[=É=]]$")], true);
        eq_bool("texticregexeq", &[t("é"), t("^[[.É.]]$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[[=É=]]$")], false);
        eq_bool("textregexeq", &[t("é"), t("(?i)É")], true);
        eq_bool("texticregexeq", &[t("é"), t("(?c)É")], false);
        eq_bool("textregexeq", &[t("É"), t(r"^\u00c9$")], true);
        eq_bool("texticregexeq", &[t("é"), t(r"^\u00c9$")], true);
        eq_bool("texticregexeq", &[t("𐐨"), t(r"^\U00010400$")], true);
        eq_bool("textregexeq", &[t("é"), t("^[^a-z]$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^[\w]$")], true);
        eq_bool("textregexeq", &[t("é"), t(r"^[^\w]$")], false);
        eq_bool("textregexeq", &[t("é_"), t(r"^[\w]+$")], true);
        eq_bool("textregexeq", &[t("é-"), t(r"^[^\s\d]+$")], true);
        eq_bool("textregexeq", &[t("a"), t(r"^\U7FFFFFFE$")], false);
        eq_bool("texticregexeq", &[t("a"), t(r"^\U7FFFFFFE$")], false);
        eq_bool("texticregexeq", &[t("é"), t(r"^[b-\U7FFFFFFE]$")], true);
        eq_bool("texticregexeq", &[t("A"), t(r"^[b-\U7FFFFFFE]$")], false);
    });
}

/// The sets that some patterns match, over every character of Unicode.
#[test]
fn every_character() {
    let patterns = [
        ("[^[:alpha:]]+", "g", 142759, -7145103891205533680),
        ("[^[:digit:]]+", "g", 10, -3778403198889400811),
        ("[^[:alnum:]]+", "g", 142769, 7105410815723468071),
        ("[^[:upper:]]+", "g", 1978, -7269089560867615609),
        ("[^[:lower:]]+", "g", 2569, -696237283394407882),
        ("[^[:graph:]]+", "g", 292447, 7640100383997741848),
        ("[^[:print:]]+", "g", 292464, -2173447636212093077),
        ("[^[:punct:]]+", "g", 9239, -2205026351947863107),
        ("[^[:space:]]+", "g", 25, -8201943230043869995),
        ("[^[:word:]]+", "g", 142770, 1478552542785192979),
        ("[^[:cntrl:]]+", "g", 64, -2286431062535694083),
        ("[^[:blank:]]+", "g", 2, -1721610194342818996),
        ("[^[:xdigit:]]+", "g", 22, 2864431068274175880),
        ("[^[:ascii:]]+", "g", 127, 7779949005461727129),
        (r"\W+", "g", 142770, 1478552542785192979),
        (r"\D+", "g", 10, -3778403198889400811),
        (r"\S+", "g", 25, -8201943230043869995),
        ("[^[:upper:]]+", "gi", 142759, -7145103891205533680),
        (r"[^\u0041-\u005a]+", "gi", 52, 3525781208022116977),
        (r"[^\u0061-\u007a]+", "gi", 52, 3525781208022116977),
        (r"[^\u00c0-\u00ff]+", "gi", 65, 6024032128280701213),
        (r"[^\u0100-\u017f]+", "gi", 132, -5854103892483374810),
        (r"[^\u0180-\u024f]+", "gi", 234, 1821671579675466193),
        (r"[^\u0250-\u02af]+", "gi", 134, -2493332162431000547),
        (r"[^\u0370-\u03ff]+", "gi", 144, 1141332350218626998),
        (r"[^\u0400-\u052f]+", "gi", 304, -3036239567220733614),
        (r"[^\u0531-\u0587]+", "gi", 87, -3417856566271004336),
        (r"[^\u10a0-\u10ff]+", "gi", 182, 5636714971598032723),
        (r"[^\u13a0-\u13ff]+", "gi", 176, -6510696069758304231),
        (r"[^\u1c80-\u1cbf]+", "gi", 118, 4741405830213550157),
        (r"[^\u1d00-\u1dbf]+", "gi", 195, -4419956924936487442),
        (r"[^\u1e00-\u1eff]+", "gi", 257, 8312681416462499080),
        (r"[^\u1f00-\u1fff]+", "gi", 257, -2631729600716415474),
        (r"[^\u2100-\u218f]+", "gi", 147, 6266590763648631644),
        (r"[^\u24b0-\u24e9]+", "gi", 58, -1640914923038675726),
        (r"[^\u2c00-\u2cff]+", "gi", 267, 1425244369003335082),
        (r"[^\u2d00-\u2d2f]+", "gi", 88, -1922233736110068860),
        (r"[^\ua640-\ua69f]+", "gi", 96, 6218127811500960696),
        (r"[^\ua720-\ua7ff]+", "gi", 239, -7494116774554084612),
        (r"[^\uab30-\uabbf]+", "gi", 225, 4868425033164059486),
        (r"[^\uff21-\uff5a]+", "gi", 58, 3483949513447243748),
        (r"[^\U00010400-\U0001044f]+", "gi", 80, -3547065430615820320),
        (r"[^\U000104b0-\U000104fb]+", "gi", 76, -8009324360128297047),
        (r"[^\U00010570-\U000105bf]+", "gi", 80, -1374649715616866868),
        (r"[^\U00010c80-\U00010cf2]+", "gi", 115, 5614372967615326911),
        (r"[^\U000118a0-\U000118df]+", "gi", 64, 1722260916760085455),
        (r"[^\U00016e40-\U00016e7f]+", "gi", 64, 3584953272552509350),
        (r"[^\U0001e900-\U0001e943]+", "gi", 68, 9116121378259309746),
    ];
    every_character_matches(&[PG_C_UTF8], &patterns);
}

/// The sets that some patterns match, over every character of Unicode.
#[test]
fn every_character_unicode_fast() {
    let patterns = [
        ("[^[:alpha:]]+", "g", 142759, -7145103891205533680),
        ("[^[:digit:]]+", "g", 760, -5819137023371048029),
        ("[^[:alnum:]]+", "g", 143519, 814375230016689113),
        ("[^[:upper:]]+", "g", 1978, -7269089560867615609),
        ("[^[:lower:]]+", "g", 2569, -696237283394407882),
        ("[^[:graph:]]+", "g", 292447, 7640100383997741848),
        ("[^[:print:]]+", "g", 292464, -2173447636212093077),
        ("[^[:punct:]]+", "g", 855, -9143077145396220781),
        ("[^[:space:]]+", "g", 25, -8201943230043869995),
        ("[^[:word:]]+", "g", 143520, 4520920863786732088),
        ("[^[:cntrl:]]+", "g", 64, -2286431062535694083),
        ("[^[:blank:]]+", "g", 2, -1721610194342818996),
        ("[^[:xdigit:]]+", "g", 22, 2864431068274175880),
        ("[^[:ascii:]]+", "g", 127, 7779949005461727129),
        (r"\W+", "g", 143520, 4520920863786732088),
        (r"\D+", "g", 760, -5819137023371048029),
        (r"\S+", "g", 25, -8201943230043869995),
        ("[^[:upper:]]+", "gi", 142759, -7145103891205533680),
        (r"[^\u0041-\u005a]+", "gi", 52, 3525781208022116977),
        (r"[^\u0061-\u007a]+", "gi", 52, 3525781208022116977),
        (r"[^\u00c0-\u00ff]+", "gi", 65, 6024032128280701213),
        (r"[^\u0100-\u017f]+", "gi", 132, -5854103892483374810),
        (r"[^\u0180-\u024f]+", "gi", 234, 1821671579675466193),
        (r"[^\u0250-\u02af]+", "gi", 134, -2493332162431000547),
        (r"[^\u0370-\u03ff]+", "gi", 144, 1141332350218626998),
        (r"[^\u0400-\u052f]+", "gi", 304, -3036239567220733614),
        (r"[^\u0531-\u0587]+", "gi", 87, -3417856566271004336),
        (r"[^\u10a0-\u10ff]+", "gi", 182, 5636714971598032723),
        (r"[^\u13a0-\u13ff]+", "gi", 176, -6510696069758304231),
        (r"[^\u1c80-\u1cbf]+", "gi", 118, 4741405830213550157),
        (r"[^\u1d00-\u1dbf]+", "gi", 195, -4419956924936487442),
        (r"[^\u1e00-\u1eff]+", "gi", 257, 8312681416462499080),
        (r"[^\u1f00-\u1fff]+", "gi", 257, -2631729600716415474),
        (r"[^\u2100-\u218f]+", "gi", 147, 6266590763648631644),
        (r"[^\u24b0-\u24e9]+", "gi", 58, -1640914923038675726),
        (r"[^\u2c00-\u2cff]+", "gi", 267, 1425244369003335082),
        (r"[^\u2d00-\u2d2f]+", "gi", 88, -1922233736110068860),
        (r"[^\ua640-\ua69f]+", "gi", 96, 6218127811500960696),
        (r"[^\ua720-\ua7ff]+", "gi", 239, -7494116774554084612),
        (r"[^\uab30-\uabbf]+", "gi", 225, 4868425033164059486),
        (r"[^\uff21-\uff5a]+", "gi", 58, 3483949513447243748),
        (r"[^\U00010400-\U0001044f]+", "gi", 80, -3547065430615820320),
        (r"[^\U000104b0-\U000104fb]+", "gi", 76, -8009324360128297047),
        (r"[^\U00010570-\U000105bf]+", "gi", 80, -1374649715616866868),
        (r"[^\U00010c80-\U00010cf2]+", "gi", 115, 5614372967615326911),
        (r"[^\U000118a0-\U000118df]+", "gi", 64, 1722260916760085455),
        (r"[^\U00016e40-\U00016e7f]+", "gi", 64, 3584953272552509350),
        (r"[^\U0001e900-\U0001e943]+", "gi", 68, 9116121378259309746),
    ];
    every_character_matches(UNICODE_FAST, &patterns);
}
