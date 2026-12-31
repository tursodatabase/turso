//! The character classes and case conversions of the engine: a port of
//! `src/backend/regex/regc_pg_locale.c`.
//!
//! The engine asks every question about a character through [RegexLocale],
//! which is the locale of the collation of the call. C keeps the locale in
//! static variables that `pg_set_regex_collation` sets. Here the compiled
//! expression keeps the [RegexLocale] that it was compiled with.

use std::sync::OnceLock;

use turso_core::Result;
use turso_pg_catalog::{Oid, PgCollation};

use super::regc_cvec::Cvec;
use super::regguts::MAX_SIMPLE_CHR;
use super::Chr;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INDETERMINATE_COLLATION,
};
use crate::functions::pg_locale::unicode_category::{
    pg_u_isalnum, pg_u_isalpha, pg_u_isdigit, pg_u_isgraph, pg_u_islower, pg_u_isprint,
    pg_u_ispunct, pg_u_isspace, pg_u_isupper,
};
use crate::functions::pg_locale::{
    pg_newlocale_from_collation, unicode_lowercase_simple, unicode_uppercase_simple, Provider,
    C_COLLATION_OID,
};

/// The locale that a regular expression is compiled and run with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::functions) struct RegexLocale {
    strategy: Strategy,
}

/// `PG_Locale_Strategy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Strategy {
    /// `PG_REGEX_STRATEGY_C`: the C locale. Only ASCII characters have
    /// classes and cases.
    C,
    /// `PG_REGEX_STRATEGY_BUILTIN`: the Unicode rules of the builtin
    /// provider. The case counterparts are the simple mappings of Unicode
    /// for both locales of the provider. Without `casemap_full` (the locale
    /// `C.UTF-8`), the classes `digit`, `alnum` and `punct` have their
    /// "POSIX Compatible" meaning. With it (`PG_UNICODE_FAST`), they have
    /// their "Standard" meaning.
    Builtin { casemap_full: bool },
}

impl RegexLocale {
    /// The locale of the collation `"C"`.
    pub(super) const C: RegexLocale = RegexLocale {
        strategy: Strategy::C,
    };

    /// The number of this locale in the cache of [pg_ctype_get_cache].
    ///
    /// [pg_ctype_get_cache]: RegexLocale::pg_ctype_get_cache
    fn cache_index(self) -> usize {
        match self.strategy {
            Strategy::C => 0,
            Strategy::Builtin {
                casemap_full: false,
            } => 1,
            Strategy::Builtin { casemap_full: true } => 2,
        }
    }
}

/// How many locales [RegexLocale::cache_index] can give.
const N_LOCALES: usize = 3;

/// The locale of the collation `collation`: `pg_set_regex_collation`.
pub(in crate::functions) fn pg_set_regex_collation(collation: Oid) -> Result<RegexLocale> {
    if collation == 0 {
        // This typically means that the parser could not resolve a conflict
        // of implicit collations, so report it that way.
        return Err(Report::new(
            ERRCODE_INDETERMINATE_COLLATION,
            "could not determine which collation to use for regular expression",
        )
        .hint("Use the COLLATE clause to set the collation explicitly.")
        .into());
    }
    if collation == C_COLLATION_OID {
        return Ok(RegexLocale::C);
    }
    let locale = pg_newlocale_from_collation(collation)?;
    if !locale.deterministic {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "nondeterministic collations are not supported for regular expressions",
        ));
    }
    if locale.ctype_is_c {
        // The collations with the character classes of C use this path.
        return Ok(RegexLocale::C);
    }
    match locale.provider {
        Provider::Builtin { casemap_full } => Ok(RegexLocale {
            strategy: Strategy::Builtin { casemap_full },
        }),
        // FIXME(pg-collation): PostgreSQL has the strategies
        // PG_REGEX_STRATEGY_LIBC_WIDE (iswalpha_l, towlower_l and the
        // functions like them of the C library) and PG_REGEX_STRATEGY_ICU
        // (u_isalpha, u_tolower and the functions like them). This module has
        // the locale data of neither library. A port of those rules with the
        // locale data adds the strategies to [Strategy] and replaces this
        // refusal.
        Provider::Libc | Provider::Icu => {
            let name = PgCollation::by_oid(collation)
                .expect("pg_newlocale_from_collation found the row")
                .collname;
            Err(ereport(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("regular expressions are not supported with the collation \"{name}\""),
            ))
        }
    }
}

// The properties of the characters of the C locale.
const PG_ISDIGIT: u8 = 0x01;
const PG_ISALPHA: u8 = 0x02;
const PG_ISALNUM: u8 = PG_ISDIGIT | PG_ISALPHA;
const PG_ISUPPER: u8 = 0x04;
const PG_ISLOWER: u8 = 0x08;
const PG_ISGRAPH: u8 = 0x10;
const PG_ISPRINT: u8 = 0x20;
const PG_ISPUNCT: u8 = 0x40;
const PG_ISSPACE: u8 = 0x80;

/// `pg_char_properties`.
const PG_CHAR_PROPERTIES: [u8; 128] = pg_char_properties();

const fn pg_char_properties() -> [u8; 128] {
    let mut table = [0u8; 128];
    let mut c = 0;
    while c < 128 {
        let byte = c as u8;
        table[c] = match byte {
            b'\t' | b'\n' | 0x0b | 0x0c | b'\r' => PG_ISSPACE,
            b' ' => PG_ISPRINT | PG_ISSPACE,
            b'0'..=b'9' => PG_ISDIGIT | PG_ISGRAPH | PG_ISPRINT,
            b'A'..=b'Z' => PG_ISALPHA | PG_ISUPPER | PG_ISGRAPH | PG_ISPRINT,
            b'a'..=b'z' => PG_ISALPHA | PG_ISLOWER | PG_ISGRAPH | PG_ISPRINT,
            b'!'..=b'/' | b':'..=b'@' | b'['..=b'`' | b'{'..=b'~' => {
                PG_ISGRAPH | PG_ISPRINT | PG_ISPUNCT
            }
            _ => 0,
        };
        c += 1;
    }
    table
}

/// `pg_wc_probefunc`: a class that the locale defines. C has a function
/// pointer for each class. A name is the key of the cache here, because the
/// address of a function is not a safe key in Rust.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Probe {
    Digit,
    Alpha,
    Alnum,
    Word,
    Upper,
    Lower,
    Graph,
    Print,
    Punct,
    Space,
}

/// How many classes [Probe] has.
const N_PROBES: usize = 10;

/// The largest code point of Unicode. The tables of Unicode have no
/// character above it. A pattern can have a larger character (`\U7FFFFFFE`),
/// which is in no class and has no case counterpart.
const MAX_UNICODE: Chr = 0x10ffff;

impl RegexLocale {
    /// Whether `c` is in the class `probe`: the call of a `pg_wc_probefunc`.
    pub(super) fn probe(self, probe: Probe, c: Chr) -> bool {
        match probe {
            Probe::Digit => self.pg_wc_isdigit(c),
            Probe::Alpha => self.pg_wc_isalpha(c),
            Probe::Alnum => self.pg_wc_isalnum(c),
            Probe::Word => self.pg_wc_isword(c),
            Probe::Upper => self.pg_wc_isupper(c),
            Probe::Lower => self.pg_wc_islower(c),
            Probe::Graph => self.pg_wc_isgraph(c),
            Probe::Print => self.pg_wc_isprint(c),
            Probe::Punct => self.pg_wc_ispunct(c),
            Probe::Space => self.pg_wc_isspace(c),
        }
    }

    fn c_property(c: Chr, property: u8) -> bool {
        c <= 127 && PG_CHAR_PROPERTIES[c as usize] & property != 0
    }

    pub(super) fn pg_wc_isdigit(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISDIGIT),
            Strategy::Builtin { casemap_full } => {
                c <= MAX_UNICODE && pg_u_isdigit(c, !casemap_full)
            }
        }
    }

    pub(super) fn pg_wc_isalpha(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISALPHA),
            Strategy::Builtin { .. } => c <= MAX_UNICODE && pg_u_isalpha(c),
        }
    }

    pub(super) fn pg_wc_isalnum(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISALNUM),
            Strategy::Builtin { casemap_full } => {
                c <= MAX_UNICODE && pg_u_isalnum(c, !casemap_full)
            }
        }
    }

    /// A word character is an alphanumeric character or an underscore.
    fn pg_wc_isword(self, c: Chr) -> bool {
        c == Chr::from(b'_') || self.pg_wc_isalnum(c)
    }

    fn pg_wc_isupper(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISUPPER),
            Strategy::Builtin { .. } => c <= MAX_UNICODE && pg_u_isupper(c),
        }
    }

    fn pg_wc_islower(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISLOWER),
            Strategy::Builtin { .. } => c <= MAX_UNICODE && pg_u_islower(c),
        }
    }

    fn pg_wc_isgraph(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISGRAPH),
            Strategy::Builtin { .. } => c <= MAX_UNICODE && pg_u_isgraph(c),
        }
    }

    fn pg_wc_isprint(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISPRINT),
            Strategy::Builtin { .. } => c <= MAX_UNICODE && pg_u_isprint(c),
        }
    }

    fn pg_wc_ispunct(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISPUNCT),
            Strategy::Builtin { casemap_full } => {
                c <= MAX_UNICODE && pg_u_ispunct(c, !casemap_full)
            }
        }
    }

    pub(super) fn pg_wc_isspace(self, c: Chr) -> bool {
        match self.strategy {
            Strategy::C => Self::c_property(c, PG_ISSPACE),
            Strategy::Builtin { .. } => c <= MAX_UNICODE && pg_u_isspace(c),
        }
    }

    pub(super) fn pg_wc_toupper(self, c: Chr) -> Chr {
        match self.strategy {
            // `pg_ascii_toupper`.
            Strategy::C => match u8::try_from(c) {
                Ok(byte) => Chr::from(byte.to_ascii_uppercase()),
                Err(_) => c,
            },
            Strategy::Builtin { .. } if c <= MAX_UNICODE => unicode_uppercase_simple(c),
            Strategy::Builtin { .. } => c,
        }
    }

    pub(super) fn pg_wc_tolower(self, c: Chr) -> Chr {
        match self.strategy {
            // `pg_ascii_tolower`.
            Strategy::C => match u8::try_from(c) {
                Ok(byte) => Chr::from(byte.to_ascii_lowercase()),
                Err(_) => c,
            },
            Strategy::Builtin { .. } if c <= MAX_UNICODE => unicode_lowercase_simple(c),
            Strategy::Builtin { .. } => c,
        }
    }

    /// The largest character that [RegexLocale::pg_wc_toupper] or
    /// [RegexLocale::pg_wc_tolower] can change. C has no such function: its
    /// loop over a range of characters asks about each one. The answers
    /// above this character are known, so the loop can stop there.
    pub(super) fn max_cased_chr(self) -> Chr {
        match self.strategy {
            Strategy::C => 127,
            Strategy::Builtin { .. } => MAX_UNICODE,
        }
    }

    /// `pg_ctype_get_cache`: the characters up to [MAX_SIMPLE_CHR] that are
    /// in the class `probe`. The result names the class `cclasscode` when
    /// characters above the scanned ones can be in the class, so that the
    /// color map asks the locale about them when it runs.
    ///
    /// As in C, the scan runs once for each locale and class, and the
    /// result stays for the life of the process. C keeps the results in a
    /// list. Here the locales and the classes are few and known, so the
    /// cache is a table with a place for each pair.
    pub(super) fn pg_ctype_get_cache(self, probe: Probe, cclasscode: usize) -> &'static Cvec {
        static CACHE: [[OnceLock<Cvec>; N_PROBES]; N_LOCALES] =
            [const { [const { OnceLock::new() }; N_PROBES] }; N_LOCALES];
        let cv = CACHE[self.cache_index()][probe as usize]
            .get_or_init(|| self.scan_class(probe, cclasscode));
        // A class has one code, so the cached result names the same class.
        assert!(cv.cclasscode.is_none_or(|cached| cached == cclasscode));
        cv
    }

    /// The scan of [RegexLocale::pg_ctype_get_cache].
    fn scan_class(self, probe: Probe, cclasscode: usize) -> Cvec {
        let mut cv = Cvec::new(0, 0);
        // In general the scan does not go past MAX_SIMPLE_CHR: the high
        // color map handles the characters above that when the expression
        // runs. In the C locale no character above 127 is in a class, so
        // the result does not depend on the locale when the expression
        // runs.
        const _: () = assert!(MAX_SIMPLE_CHR >= 127);
        let (max_chr, depends_on_locale): (Chr, bool) = match self.strategy {
            Strategy::C => (127, false),
            Strategy::Builtin { .. } => (MAX_SIMPLE_CHR, true),
        };
        cv.cclasscode = depends_on_locale.then_some(cclasscode);

        // The number of consecutive matches.
        let mut nmatches: Chr = 0;
        let mut cur_chr: Chr = 0;
        while cur_chr <= max_chr {
            if self.probe(probe, cur_chr) {
                nmatches += 1;
            } else if nmatches > 0 {
                store_match(&mut cv, cur_chr - nmatches, nmatches);
                nmatches = 0;
            }
            cur_chr += 1;
        }
        if nmatches > 0 {
            store_match(&mut cv, cur_chr - nmatches, nmatches);
        }
        cv
    }
}

/// `store_match`: adds a character or a range to `cv`.
fn store_match(cv: &mut Cvec, chr1: Chr, nchrs: Chr) {
    if nchrs > 1 {
        cv.ranges.push((chr1, chr1 + nchrs - 1));
    } else {
        assert!(nchrs == 1);
        cv.chrs.push(chr1);
        cv.chrspace = cv.chrs.len();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso_core::LimboError;

    fn error_of(collation: Oid) -> (&'static str, String, Option<String>) {
        match pg_set_regex_collation(collation).unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message, error.hint),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn collations() {
        // "C", "POSIX" and ucs_basic have the character classes of C.
        for collation in [950, 951, 962] {
            assert_eq!(pg_set_regex_collation(collation).unwrap(), RegexLocale::C);
        }
        // The database has the locale C.UTF-8 of the builtin provider, as
        // pg_c_utf8 has.
        for collation in [100, 811] {
            assert_eq!(
                pg_set_regex_collation(collation).unwrap().strategy,
                Strategy::Builtin {
                    casemap_full: false
                }
            );
        }
        // pg_unicode_fast.
        assert_eq!(
            pg_set_regex_collation(6411).unwrap().strategy,
            Strategy::Builtin { casemap_full: true }
        );
        assert_eq!(
            error_of(0),
            (
                "42P22",
                "could not determine which collation to use for regular expression".to_string(),
                Some("Use the COLLATE clause to set the collation explicitly.".to_string())
            )
        );
        // The ICU collation "unicode" and the libc collation "en_US" need
        // the data of their libraries.
        assert_eq!(
            error_of(963),
            (
                "0A000",
                "regular expressions are not supported with the collation \"unicode\"".to_string(),
                None
            )
        );
        assert_eq!(
            error_of(crate::functions::pg_locale::tests::EN_US),
            (
                "0A000",
                "regular expressions are not supported with the collation \"en_US\"".to_string(),
                None
            )
        );
        assert_eq!(
            error_of(99999),
            (
                "0A000",
                "collation with OID 99999 is not supported".to_string(),
                None
            )
        );
    }

    /// The table of C, row by row.
    #[test]
    fn c_properties() {
        let locale = RegexLocale::C;
        let members = |probe: Probe| -> String {
            (0..=300u32)
                .filter(|&c| locale.probe(probe, c))
                .map(|c| char::from_u32(c).unwrap())
                .collect()
        };
        assert_eq!(members(Probe::Digit), "0123456789");
        assert_eq!(members(Probe::Upper), "ABCDEFGHIJKLMNOPQRSTUVWXYZ");
        assert_eq!(members(Probe::Lower), "abcdefghijklmnopqrstuvwxyz");
        assert_eq!(members(Probe::Space), "\t\n\u{b}\u{c}\r ");
        assert_eq!(members(Probe::Punct), "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~");
        assert_eq!(members(Probe::Print).len(), 95);
        assert_eq!(members(Probe::Graph).len(), 94);
        assert_eq!(members(Probe::Alnum).len(), 62);
        assert_eq!(members(Probe::Word).len(), 63);
        assert_eq!(locale.pg_wc_toupper(u32::from(b'a')), u32::from(b'A'));
        assert_eq!(locale.pg_wc_tolower(u32::from(b'Z')), u32::from(b'z'));
        assert_eq!(locale.pg_wc_toupper(0xe9), 0xe9);
        assert_eq!(locale.pg_wc_tolower(0xc9), 0xc9);
    }
}
