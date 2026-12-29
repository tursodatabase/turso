//! Ports of the functions of `src/backend/utils/adt/pg_locale.c` that other ports call.
//!
//! This is the collation layer: every port that compares text or maps its
//! case goes through it, and nothing else decides what a collation means.
//!
//! - [pg_newlocale_from_collation] gives the [PgLocale] of a collation oid.
//! - [pg_strncoll] compares two texts under a locale whose order is not
//!   the order of the bytes. `varlena::varstr_cmp` is the comparison that
//!   ports call: it tests `collate_is_c` first, as in PostgreSQL.
//! - [str_tolower], [str_toupper], [str_initcap] and [str_casefold] map the
//!   case of a text under a collation (they are in PostgreSQL's
//!   `formatting.c`, and are here because the locale decides them).
//! - [unicode_category] has the character classes and [unicode_norm] the
//!   normalization forms.
//!
//! # What is supported
//!
//! | Collation | Order | Case mapping |
//! |-----------|-------|--------------|
//! | `"C"`, `"POSIX"` (libc provider, locale C) | bytes | ASCII letters only |
//! | `ucs_basic` (builtin provider, locale `C`) | bytes | ASCII letters only |
//! | `pg_c_utf8` (builtin, `C.UTF-8`) | bytes | Unicode simple mappings |
//! | `pg_unicode_fast` (builtin, `PG_UNICODE_FAST`) | bytes | Unicode full mappings |
//! | `default` | that of the database's locale | that of the database's locale |
//! | other libc collations, ICU collations | SQLSTATE 0A000 | SQLSTATE 0A000 |
//!
//! A collation of the libc provider or of the ICU provider needs the locale
//! data of glibc or of ICU, which this module does not have. The lookup of
//! such a collation works, because equality under a deterministic collation
//! is the equality of the bytes and needs no locale data. A comparison of
//! order and a case mapping fail with SQLSTATE 0A000.
//!
//! The Unicode tables are those of PostgreSQL (`src/include/common`), not
//! those of the Rust toolchain, which can be of another Unicode version.
//! `pg_locale/generate_unicode_tables.py` writes them.

mod unicode_case;
#[rustfmt::skip]
mod unicode_case_table;
pub(super) mod unicode_category;
#[rustfmt::skip]
mod unicode_category_table;
pub(super) mod unicode_norm;
#[rustfmt::skip]
mod unicode_norm_table;

use std::cmp::Ordering;

use turso_core::{LimboError, Result};
use turso_pg_catalog::{Oid, PgCollation, PgDatabase, MY_DATABASE_ID};

use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INDETERMINATE_COLLATION,
};
use unicode_category::pg_u_isalnum;

pub(crate) use unicode_case::{unicode_lowercase_simple, unicode_uppercase_simple};

/// The collation `default`: the collation of the database.
pub(crate) const DEFAULT_COLLATION_OID: Oid = 100;
/// The collation `"C"`.
pub(crate) const C_COLLATION_OID: Oid = 950;

/// `PG_UNICODE_VERSION`: the Unicode version of the tables.
pub(super) const PG_UNICODE_VERSION: &str = "16.0";

/// The provider of a locale: `pg_collation.collprovider` without `d`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Provider {
    /// `b`. With `casemap_full`, the case mappings are the full mappings
    /// of Unicode (`PG_UNICODE_FAST`). Without it they are the simple
    /// mappings.
    Builtin { casemap_full: bool },
    /// `i`.
    Icu,
    /// `c`.
    Libc,
}

/// PostgreSQL's `pg_locale_t`: what a collation means.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PgLocale {
    pub(super) provider: Provider,
    /// Whether two texts are equal only when their bytes are equal.
    pub(super) deterministic: bool,
    /// Whether the order of the collation is the order of the bytes.
    pub(crate) collate_is_c: bool,
    /// Whether the character classes and the case mappings are those of
    /// the C locale: ASCII only.
    pub(super) ctype_is_c: bool,
    /// Whether this is the locale of the database.
    is_default: bool,
    /// The name of the collation, for a message.
    collname: &'static str,
    /// The name of the locale in its provider, for a message.
    locale: &'static str,
}

/// The locale of the collation `collid`.
///
/// `collid` is not `InvalidOid`: a caller tests for that first and raises
/// its own error, as in PostgreSQL.
pub(crate) fn pg_newlocale_from_collation(collid: Oid) -> Result<PgLocale> {
    if collid == DEFAULT_COLLATION_OID {
        return Ok(default_locale());
    }
    if collid == C_COLLATION_OID {
        return Ok(C_LOCALE);
    }
    assert_ne!(collid, 0, "cache lookup failed for collation 0");
    // FIXME(pg-catalog): this knows the built-in rows of pg_collation only.
    // PostgreSQL reads the row from the catalog, so it also finds a
    // collation that CREATE COLLATION made. A lookup of the row through the
    // session replaces this refusal.
    let Some(row) = PgCollation::by_oid(collid) else {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("collation with OID {collid} is not supported"),
        ));
    };
    Ok(match row.collprovider {
        'b' => {
            let locale = row.colllocale.expect("a builtin collation has a locale");
            create_pg_locale_builtin(row.collname, locale)
        }
        'i' => PgLocale {
            provider: Provider::Icu,
            deterministic: row.collisdeterministic,
            collate_is_c: false,
            ctype_is_c: false,
            is_default: false,
            collname: row.collname,
            locale: row.colllocale.expect("an ICU collation has a locale"),
        },
        'c' => create_pg_locale_libc(
            row.collname,
            row.collcollate.expect("a libc collation has a collate"),
            row.collctype.expect("a libc collation has a ctype"),
        ),
        other => panic!("unsupported collprovider: {other}"),
    })
}

/// `pg_strncoll`: the order of `arg1` and `arg2` under `locale`, whose
/// order is not the order of the bytes (`collate_is_c` is false). A caller
/// breaks a tie itself when the collation is deterministic.
pub(super) fn pg_strncoll(_arg1: &[u8], _arg2: &[u8], locale: &PgLocale) -> Result<Ordering> {
    assert!(!locale.collate_is_c);
    // FIXME(pg-collation): PostgreSQL calls strcoll_l of the C library for
    // a libc collation and ucol_strcollUTF8 for an ICU collation. This
    // module has the locale data of neither. A port of the collation
    // algorithm with that data replaces this refusal.
    Err(collation_not_supported(locale))
}

/// `pg_strnxfrm`: a key of `src` whose byte order is the order of `locale`,
/// whose order is not the order of the bytes.
pub(super) fn pg_strnxfrm(_src: &[u8], locale: &PgLocale) -> Result<Vec<u8>> {
    assert!(!locale.collate_is_c);
    // FIXME(pg-collation): PostgreSQL calls strxfrm_l or ucol_getSortKey.
    // See pg_strncoll.
    Err(collation_not_supported(locale))
}

/// `pg_strlower`: `src` in lowercase by the rules of `locale`, whose
/// character rules are not those of the C locale (`ctype_is_c` is false).
pub(super) fn pg_strlower(src: &str, locale: &PgLocale) -> Result<String> {
    match locale.provider {
        Provider::Builtin { casemap_full } => Ok(unicode_case::unicode_strlower(src, casemap_full)),
        Provider::Icu | Provider::Libc => Err(ctype_not_supported(locale)),
    }
}

/// `pg_strtitle`: `src` with the first character of each word in titlecase
/// and the others in lowercase.
fn pg_strtitle(src: &str, locale: &PgLocale) -> Result<String> {
    match locale.provider {
        Provider::Builtin { casemap_full } => Ok(strtitle_builtin(src, casemap_full)),
        Provider::Icu | Provider::Libc => Err(ctype_not_supported(locale)),
    }
}

/// `pg_strupper`.
pub(super) fn pg_strupper(src: &str, locale: &PgLocale) -> Result<String> {
    match locale.provider {
        Provider::Builtin { casemap_full } => Ok(unicode_case::unicode_strupper(src, casemap_full)),
        Provider::Icu | Provider::Libc => Err(ctype_not_supported(locale)),
    }
}

/// `pg_strfold`: `src` with its case folded.
fn pg_strfold(src: &str, locale: &PgLocale) -> Result<String> {
    match locale.provider {
        Provider::Builtin { casemap_full } => Ok(unicode_case::unicode_strfold(src, casemap_full)),
        Provider::Icu | Provider::Libc => Err(ctype_not_supported(locale)),
    }
}

/// `str_tolower` of `formatting.c`: `buff` in lowercase under the
/// collation `collid`.
pub(super) fn str_tolower(buff: &str, collid: Oid) -> Result<String> {
    let mylocale = locale_for_function(collid, "lower()")?;
    // A C locale maps the ASCII letters only.
    if mylocale.ctype_is_c {
        return Ok(asc_tolower(buff));
    }
    pg_strlower(buff, &mylocale)
}

/// `str_toupper` of `formatting.c`.
pub(super) fn str_toupper(buff: &str, collid: Oid) -> Result<String> {
    let mylocale = locale_for_function(collid, "upper()")?;
    if mylocale.ctype_is_c {
        return Ok(asc_toupper(buff));
    }
    pg_strupper(buff, &mylocale)
}

/// `str_initcap` of `formatting.c`.
pub(super) fn str_initcap(buff: &str, collid: Oid) -> Result<String> {
    let mylocale = locale_for_function(collid, "initcap()")?;
    if mylocale.ctype_is_c {
        return Ok(asc_initcap(buff));
    }
    pg_strtitle(buff, &mylocale)
}

/// `str_casefold` of `formatting.c`.
pub(super) fn str_casefold(buff: &str, collid: Oid) -> Result<String> {
    // PostgreSQL's message names lower() here too.
    let mylocale = locale_for_function(collid, "lower()")?;
    if mylocale.ctype_is_c {
        return Ok(asc_tolower(buff));
    }
    pg_strfold(buff, &mylocale)
}

/// `asc_tolower` of `formatting.c`: `buff` with the ASCII letters in
/// lowercase.
pub(super) fn asc_tolower(buff: &str) -> String {
    buff.to_ascii_lowercase()
}

/// `asc_toupper` of `formatting.c`.
pub(super) fn asc_toupper(buff: &str) -> String {
    buff.to_ascii_uppercase()
}

/// `asc_initcap` of `formatting.c`: an ASCII letter after a character that
/// is not an ASCII letter or digit in uppercase, and the other ASCII
/// letters in lowercase.
fn asc_initcap(buff: &str) -> String {
    let mut result = String::with_capacity(buff.len());
    let mut wasalnum = false;
    for ch in buff.chars() {
        let ch = if wasalnum {
            ch.to_ascii_lowercase()
        } else {
            ch.to_ascii_uppercase()
        };
        wasalnum = ch.is_ascii_alphanumeric();
        result.push(ch);
    }
    result
}

/// The locale of `collid` for the function with the name `function`, which
/// maps the case of a text.
fn locale_for_function(collid: Oid, function: &str) -> Result<PgLocale> {
    if collid == 0 {
        // The parser could not decide between two implicit collations.
        return Err(Report::new(
            ERRCODE_INDETERMINATE_COLLATION,
            format!("could not determine which collation to use for {function} function"),
        )
        .hint("Use the COLLATE clause to set the collation explicitly.")
        .into());
    }
    pg_newlocale_from_collation(collid)
}

/// `strtitle_builtin`. A word boundary is each place where
/// `pg_u_isalnum` changes.
fn strtitle_builtin(src: &str, casemap_full: bool) -> String {
    // `initcap_wbnext`.
    let posix = !casemap_full;
    let mut chars = src.char_indices();
    let mut init = false;
    let mut prev_alnum = false;
    let mut wbnext = || {
        for (offset, ch) in chars.by_ref() {
            let curr_alnum = pg_u_isalnum(ch as u32, posix);
            if !init || curr_alnum != prev_alnum {
                init = true;
                prev_alnum = curr_alnum;
                return offset;
            }
        }
        src.len()
    };
    unicode_case::unicode_strtitle(src, casemap_full, &mut wbnext)
}

/// `init_database_collation`: the locale of the collation `default`, from
/// the pg_database row of the database. The database of every session is
/// the row [`MY_DATABASE_ID`], and only its name is not the built-in one.
fn default_locale() -> PgLocale {
    let row = PgDatabase::by_oid(MY_DATABASE_ID).expect("pg_database has the row of the database");
    let mut locale = match row.datlocprovider {
        'b' => {
            let locale = row.datlocale.expect("a builtin database has a locale");
            create_pg_locale_builtin("default", locale)
        }
        'i' => PgLocale {
            provider: Provider::Icu,
            // The collation of a database is always deterministic.
            deterministic: true,
            collate_is_c: false,
            ctype_is_c: false,
            is_default: true,
            collname: "default",
            locale: row.datlocale.expect("an ICU database has a locale"),
        },
        'c' => create_pg_locale_libc("default", row.datcollate, row.datctype),
        other => panic!("unsupported collprovider: {other}"),
    };
    locale.is_default = true;
    locale
}

/// `c_locale`: the locale of the collation `"C"`, which needs no catalog.
const C_LOCALE: PgLocale = PgLocale {
    provider: Provider::Libc,
    deterministic: true,
    collate_is_c: true,
    ctype_is_c: true,
    is_default: false,
    collname: "C",
    locale: "C",
};

/// `create_pg_locale_builtin`, for the locale `locstr` of the builtin
/// provider.
fn create_pg_locale_builtin(collname: &'static str, locstr: &'static str) -> PgLocale {
    // `builtin_validate_locale`. A row of the catalog has a valid name.
    assert!(
        matches!(locstr, "C" | "C.UTF-8" | "PG_UNICODE_FAST"),
        "invalid locale name \"{locstr}\" for builtin provider"
    );
    PgLocale {
        provider: Provider::Builtin {
            casemap_full: locstr == "PG_UNICODE_FAST",
        },
        deterministic: true,
        collate_is_c: true,
        ctype_is_c: locstr == "C",
        is_default: false,
        collname,
        locale: locstr,
    }
}

/// `create_pg_locale_libc`, for the locales `collate` and `ctype` of the C
/// library.
fn create_pg_locale_libc(
    collname: &'static str,
    collate: &'static str,
    ctype: &'static str,
) -> PgLocale {
    let collate_is_c = collate == "C" || collate == "POSIX";
    PgLocale {
        provider: Provider::Libc,
        deterministic: true,
        collate_is_c,
        ctype_is_c: ctype == "C" || ctype == "POSIX",
        is_default: false,
        collname,
        // The message of a refusal names the part that is not C.
        locale: if collate_is_c { ctype } else { collate },
    }
}

/// The refusal of a comparison under a locale of a provider that has no
/// data here.
fn collation_not_supported(locale: &PgLocale) -> LimboError {
    Report::new(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("collation \"{}\" is not supported", locale.collname),
    )
    .detail(format!(
        "The collation orders text by the locale \"{}\" of the {} provider, which is not available.",
        locale.locale,
        provider_name(locale.provider),
    ))
    .into()
}

/// The refusal of a case mapping or a character class under a locale of a
/// provider that has no data here.
// FIXME(pg-collation): PostgreSQL calls towlower_l and the functions like it
// of the C library for a libc collation, and u_strToLower and the functions
// like it for an ICU collation. A port of those rules with the locale data
// replaces this refusal.
fn ctype_not_supported(locale: &PgLocale) -> LimboError {
    Report::new(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("collation \"{}\" is not supported", locale.collname),
    )
    .detail(format!(
        "The collation classifies characters by the locale \"{}\" of the {} provider, which is not available.",
        locale.locale,
        provider_name(locale.provider),
    ))
    .into()
}

fn provider_name(provider: Provider) -> &'static str {
    match provider {
        Provider::Builtin { .. } => "builtin",
        Provider::Icu => "icu",
        Provider::Libc => "libc",
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use turso_core::LimboError;

    pub(crate) const UCS_BASIC: Oid = 962;
    pub(crate) const PG_C_UTF8: Oid = 811;
    pub(crate) const PG_UNICODE_FAST: Oid = 6411;
    pub(crate) const POSIX: Oid = 951;
    pub(crate) const EN_US: Oid = 12361;
    pub(crate) const UND_X_ICU: Oid = 12362;

    fn error(result: Result<String>) -> (&'static str, String, Option<String>) {
        match result.unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message, error.hint),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_locale_of_each_kind_of_collation() {
        let c = pg_newlocale_from_collation(C_COLLATION_OID).unwrap();
        assert!(c.collate_is_c && c.ctype_is_c && c.deterministic);
        let posix = pg_newlocale_from_collation(POSIX).unwrap();
        assert!(posix.collate_is_c && posix.ctype_is_c);
        let ucs = pg_newlocale_from_collation(UCS_BASIC).unwrap();
        assert!(ucs.collate_is_c && ucs.ctype_is_c);
        let utf8 = pg_newlocale_from_collation(PG_C_UTF8).unwrap();
        assert!(utf8.collate_is_c && !utf8.ctype_is_c);
        assert_eq!(
            utf8.provider,
            Provider::Builtin {
                casemap_full: false
            }
        );
        let fast = pg_newlocale_from_collation(PG_UNICODE_FAST).unwrap();
        assert_eq!(fast.provider, Provider::Builtin { casemap_full: true });
        let en_us = pg_newlocale_from_collation(EN_US).unwrap();
        assert!(!en_us.collate_is_c && !en_us.ctype_is_c && en_us.deterministic);
        let icu = pg_newlocale_from_collation(UND_X_ICU).unwrap();
        assert!(!icu.collate_is_c && icu.deterministic);
        // The database's locale is C.UTF-8 of the builtin provider.
        let default = pg_newlocale_from_collation(DEFAULT_COLLATION_OID).unwrap();
        assert!(default.is_default && default.collate_is_c && !default.ctype_is_c);
        assert_eq!(
            default.provider,
            Provider::Builtin {
                casemap_full: false
            }
        );
    }

    #[test]
    fn lower_by_the_rules_of_each_provider() {
        let lower = |collid| move |s: &str| -> String { str_tolower(s, collid).unwrap() };
        let s = "ÀÉ İ ΑΣ ΌΣΟΣ ß ǅ ABC";
        assert_eq!(lower(C_COLLATION_OID)(s), "ÀÉ İ ΑΣ ΌΣΟΣ ß ǅ abc");
        assert_eq!(lower(UCS_BASIC)(s), "ÀÉ İ ΑΣ ΌΣΟΣ ß ǅ abc");
        assert_eq!(lower(PG_C_UTF8)(s), "àé i ασ όσοσ ß ǆ abc");
        assert_eq!(lower(PG_UNICODE_FAST)(s), "àé i\u{307} ας όσος ß ǆ abc");
        // The final sigma: a cased character is before it, and none after.
        let fast = lower(PG_UNICODE_FAST);
        assert_eq!(fast("ΑΣ."), "ας.");
        assert_eq!(fast("Σ"), "σ");
        assert_eq!(fast("Α'Σ"), "α'ς");
        assert_eq!(fast("'Σ"), "'σ");
        assert_eq!(fast(".Σ"), ".σ");
        assert_eq!(fast("a.Σ"), "a.ς");
        assert_eq!(fast("ΑΣΑ"), "ασα");
        assert_eq!(fast("ΑΣ'Α"), "ασ'α");
    }

    #[test]
    fn upper_initcap_and_casefold() {
        let s = "àé ı ß ŉ ǆ ﬁ abc ΐ";
        assert_eq!(
            str_toupper(s, C_COLLATION_OID).unwrap(),
            "àé ı ß ŉ ǆ ﬁ ABC ΐ"
        );
        assert_eq!(str_toupper(s, PG_C_UTF8).unwrap(), "ÀÉ I ß ŉ Ǆ ﬁ ABC ΐ");
        assert_eq!(
            str_toupper(s, PG_UNICODE_FAST).unwrap(),
            "ÀÉ I SS ʼN Ǆ FI ABC \u{399}\u{308}\u{301}"
        );
        let s = "hello wORLD ǆx 123abc ßa éa ﬁx o'neil a_b";
        assert_eq!(
            str_initcap(s, C_COLLATION_OID).unwrap(),
            "Hello World ǆX 123abc ßA éA ﬁX O'Neil A_B"
        );
        assert_eq!(
            str_initcap(s, UCS_BASIC).unwrap(),
            "Hello World ǆX 123abc ßA éA ﬁX O'Neil A_B"
        );
        assert_eq!(
            str_initcap(s, PG_C_UTF8).unwrap(),
            "Hello World Ǆx 123abc ßa Éa ﬁx O'Neil A_B"
        );
        assert_eq!(
            str_initcap(s, PG_UNICODE_FAST).unwrap(),
            "Hello World ǅx 123abc Ssa Éa Fix O'Neil A_B"
        );
        // A digit of another script is alphanumeric only with the full
        // mappings.
        assert_eq!(str_initcap("١a ٢B", PG_C_UTF8).unwrap(), "١A ٢B");
        assert_eq!(str_initcap("١a ٢B", PG_UNICODE_FAST).unwrap(), "١a ٢b");
        let s = "ΑΣ ß İ ABC ﬁ";
        assert_eq!(str_casefold(s, C_COLLATION_OID).unwrap(), "ΑΣ ß İ abc ﬁ");
        assert_eq!(str_casefold(s, PG_C_UTF8).unwrap(), "ασ ß İ abc ﬁ");
        assert_eq!(
            str_casefold(s, PG_UNICODE_FAST).unwrap(),
            "ασ ss i\u{307} abc fi"
        );
    }

    /// Every character that a text can have.
    fn code_points() -> impl Iterator<Item = char> {
        (1..=0x10ffff).filter_map(char::from_u32)
    }

    /// A sum over the characters of `s` that changes when a character or
    /// its place changes. The reference server computes the same sum:
    /// `sum(ascii(ch) * ordinality)`.
    fn weight(chars: impl Iterator<Item = u32>) -> u128 {
        chars
            .enumerate()
            .map(|(place, code)| u128::from(code) * (place as u128 + 1))
            .sum()
    }

    /// The reference server gives the expected sums: the sum over every
    /// code point `i` of `i` times the weight of the mapping of `chr(i)`.
    #[test]
    fn case_mappings_of_every_code_point() {
        let sum = |map: fn(&str, Oid) -> Result<String>, collid: Oid| -> u128 {
            code_points()
                .map(|ch| {
                    let mapped = map(ch.encode_utf8(&mut [0; 4]), collid).unwrap();
                    ch as u128 * weight(mapped.chars().map(u32::from))
                })
                .sum()
        };
        assert_eq!(sum(str_tolower, PG_C_UTF8), 460955060361032256);
        assert_eq!(sum(str_tolower, PG_UNICODE_FAST), 460955060361503456);
        assert_eq!(sum(str_toupper, PG_C_UTF8), 460954929673552172);
        assert_eq!(sum(str_toupper, PG_UNICODE_FAST), 460954881009652502);
        assert_eq!(sum(str_initcap, PG_C_UTF8), 460954929673552172);
        assert_eq!(sum(str_initcap, PG_UNICODE_FAST), 460954880056249723);
        assert_eq!(sum(str_casefold, PG_C_UTF8), 460954907760056174);
        assert_eq!(sum(str_casefold, PG_UNICODE_FAST), 460954859357888786);
    }

    #[test]
    fn normalization_of_every_code_point() {
        use unicode_norm::UnicodeNormalizationForm::{Nfc, Nfd, Nfkc, Nfkd};
        use unicode_norm::{unicode_is_normalized_quickcheck, unicode_normalize};
        let sum = |form| -> u128 {
            code_points()
                .map(|ch| {
                    let normalized = unicode_normalize(form, &[ch as u32]).unwrap();
                    ch as u128 * weight(normalized.into_iter())
                })
                .sum()
        };
        assert_eq!(sum(Nfc), 460939517324356902);
        assert_eq!(sum(Nfd), 460927014534988886);
        assert_eq!(sum(Nfkc), 460915337830672038);
        assert_eq!(sum(Nfkd), 460902860126753539);
        // The sum of the code points that are in the form already: the
        // quick check says so, or the normalization gives the same text.
        let normalized = |form| -> u128 {
            use unicode_norm::UnicodeNormalizationQC::{Maybe, No, Yes};
            code_points()
                .filter(|&ch| {
                    let input = [ch as u32];
                    match unicode_is_normalized_quickcheck(form, &input) {
                        Yes => true,
                        No => false,
                        Maybe => unicode_normalize(form, &input).unwrap() == input,
                    }
                })
                .map(|ch| ch as u128)
                .sum()
        };
        assert_eq!(normalized(Nfc), 620367755482);
        assert_eq!(normalized(Nfkc), 620112952950);
        assert_eq!(normalized(Nfd), 619805828703);
        assert_eq!(normalized(Nfkd), 619551102068);
    }

    /// The reference server gives the sums, with `unicode_assigned` and
    /// with the character classes of a regular expression under the
    /// collations `pg_c_utf8` (POSIX classes) and `pg_unicode_fast`.
    #[test]
    fn classes_of_every_code_point() {
        use unicode_category::*;
        let sum = |class: &dyn Fn(u32) -> bool| -> u128 {
            code_points()
                .map(u32::from)
                .filter(|&code| class(code))
                .map(u128::from)
                .sum()
        };
        assert_eq!(
            sum(&|c| unicode_category(c) != PG_U_UNASSIGNED),
            154231857734
        );
        assert_eq!(sum(&pg_u_isalpha), 15314421907);
        assert_eq!(sum(&|c| pg_u_isalnum(c, true)), 15314422432);
        assert_eq!(sum(&|c| pg_u_isalnum(c, false)), 15354313357);
        assert_eq!(sum(&|c| pg_u_isdigit(c, true)), 525);
        assert_eq!(sum(&|c| pg_u_isdigit(c, false)), 39891450);
        assert_eq!(sum(&pg_u_isupper), 97237165);
        assert_eq!(sum(&pg_u_islower), 117919901);
        assert_eq!(sum(&pg_u_isspace), 141586);
        assert_eq!(sum(&|c| pg_u_ispunct(c, true)), 638584133);
        assert_eq!(sum(&|c| pg_u_ispunct(c, false)), 28835015);
        assert_eq!(sum(&pg_u_isprint), 154231836054);
        assert_eq!(sum(&pg_u_isgraph), 154231711121);
    }

    #[test]
    fn no_collation_and_collations_without_data() {
        assert_eq!(
            error(str_tolower("A", 0)),
            (
                "42P22",
                "could not determine which collation to use for lower() function".to_string(),
                Some("Use the COLLATE clause to set the collation explicitly.".to_string())
            )
        );
        assert_eq!(
            error(str_toupper("A", 0)).1,
            "could not determine which collation to use for upper() function"
        );
        assert_eq!(
            error(str_initcap("A", 0)).1,
            "could not determine which collation to use for initcap() function"
        );
        assert_eq!(
            error(str_casefold("A", 0)).1,
            "could not determine which collation to use for lower() function"
        );
        // PostgreSQL gives "abc" for these. They need the data of glibc
        // and of ICU.
        assert_eq!(
            error(str_tolower("ABC", EN_US)),
            (
                "0A000",
                "collation \"en_US\" is not supported".to_string(),
                None
            )
        );
        assert_eq!(
            error(str_tolower("ABC", UND_X_ICU)),
            (
                "0A000",
                "collation \"und-x-icu\" is not supported".to_string(),
                None
            )
        );
        // The database has the builtin locale.
        assert_eq!(
            str_tolower("ABC É", DEFAULT_COLLATION_OID).unwrap(),
            "abc é"
        );
        assert_eq!(
            error(str_tolower("ABC", 99999)),
            (
                "0A000",
                "collation with OID 99999 is not supported".to_string(),
                None
            )
        );
    }
}
