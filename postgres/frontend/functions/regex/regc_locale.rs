//! The names of characters and classes, and the sets of characters that a
//! bracket expression asks for: a port of
//! `src/backend/regex/regc_locale.c`.

use std::borrow::Cow;

use super::locale::{Probe, RegexLocale};
use super::regc_cvec::Cvec;
use super::regcomp::Vars;
use super::regguts::{
    ColorMap, RegResult, CC_ALNUM, CC_ALPHA, CC_ASCII, CC_BLANK, CC_CNTRL, CC_DIGIT, CC_GRAPH,
    CC_LOWER, CC_PRINT, CC_PUNCT, CC_SPACE, CC_UPPER, CC_WORD, CC_XDIGIT, MAX_SIMPLE_CHR,
};
use super::{Chr, REG_ECOLLATE, REG_ECTYPE, REG_ERANGE, REG_ETOOBIG, REG_FAKE, REG_ULOCALE};

/// `cnames`: the names of the ASCII characters.
const CNAMES: &[(&str, u8)] = &[
    ("NUL", 0o000),
    ("SOH", 0o001),
    ("STX", 0o002),
    ("ETX", 0o003),
    ("EOT", 0o004),
    ("ENQ", 0o005),
    ("ACK", 0o006),
    ("BEL", 0o007),
    ("alert", 0o007),
    ("BS", 0o010),
    ("backspace", 0o010),
    ("HT", 0o011),
    ("tab", b'\t'),
    ("LF", 0o012),
    ("newline", b'\n'),
    ("VT", 0o013),
    ("vertical-tab", 0o013),
    ("FF", 0o014),
    ("form-feed", 0o014),
    ("CR", 0o015),
    ("carriage-return", b'\r'),
    ("SO", 0o016),
    ("SI", 0o017),
    ("DLE", 0o020),
    ("DC1", 0o021),
    ("DC2", 0o022),
    ("DC3", 0o023),
    ("DC4", 0o024),
    ("NAK", 0o025),
    ("SYN", 0o026),
    ("ETB", 0o027),
    ("CAN", 0o030),
    ("EM", 0o031),
    ("SUB", 0o032),
    ("ESC", 0o033),
    ("IS4", 0o034),
    ("FS", 0o034),
    ("IS3", 0o035),
    ("GS", 0o035),
    ("IS2", 0o036),
    ("RS", 0o036),
    ("IS1", 0o037),
    ("US", 0o037),
    ("space", b' '),
    ("exclamation-mark", b'!'),
    ("quotation-mark", b'"'),
    ("number-sign", b'#'),
    ("dollar-sign", b'$'),
    ("percent-sign", b'%'),
    ("ampersand", b'&'),
    ("apostrophe", b'\''),
    ("left-parenthesis", b'('),
    ("right-parenthesis", b')'),
    ("asterisk", b'*'),
    ("plus-sign", b'+'),
    ("comma", b','),
    ("hyphen", b'-'),
    ("hyphen-minus", b'-'),
    ("period", b'.'),
    ("full-stop", b'.'),
    ("slash", b'/'),
    ("solidus", b'/'),
    ("zero", b'0'),
    ("one", b'1'),
    ("two", b'2'),
    ("three", b'3'),
    ("four", b'4'),
    ("five", b'5'),
    ("six", b'6'),
    ("seven", b'7'),
    ("eight", b'8'),
    ("nine", b'9'),
    ("colon", b':'),
    ("semicolon", b';'),
    ("less-than-sign", b'<'),
    ("equals-sign", b'='),
    ("greater-than-sign", b'>'),
    ("question-mark", b'?'),
    ("commercial-at", b'@'),
    ("left-square-bracket", b'['),
    ("backslash", b'\\'),
    ("reverse-solidus", b'\\'),
    ("right-square-bracket", b']'),
    ("circumflex", b'^'),
    ("circumflex-accent", b'^'),
    ("underscore", b'_'),
    ("low-line", b'_'),
    ("grave-accent", b'`'),
    ("left-brace", b'{'),
    ("left-curly-bracket", b'{'),
    ("vertical-line", b'|'),
    ("right-brace", b'}'),
    ("right-curly-bracket", b'}'),
    ("tilde", b'~'),
    ("DEL", 0o177),
];

/// `classNames`: the names of the character classes, in the order of the
/// `CC_` constants.
const CLASS_NAMES: [&str; 14] = [
    "alnum", "alpha", "ascii", "blank", "cntrl", "digit", "graph", "lower", "print", "punct",
    "space", "upper", "xdigit", "word",
];

/// `pg_char_and_wchar_strncmp` for equality: whether the characters `name`
/// spell the ASCII string `ascii`.
fn spells(name: &[Chr], ascii: &str) -> bool {
    name.len() == ascii.len()
        && name
            .iter()
            .zip(ascii.bytes())
            .all(|(&c, byte)| c == Chr::from(byte))
}

impl Vars<'_> {
    /// `element`: the character that the name of a collating element
    /// stands for.
    pub(super) fn element(&mut self, name: &[Chr]) -> RegResult<Chr> {
        // A name of one character stands for the character.
        assert!(!name.is_empty());
        if name.len() == 1 {
            return Ok(name[0]);
        }

        self.note(REG_ULOCALE);

        CNAMES
            .iter()
            .find(|(cname, _)| spells(name, cname))
            .map(|&(_, code)| Chr::from(code))
            .ok_or(REG_ECOLLATE)
    }

    /// `range`: the set of the characters from `a` to `b`, after the check
    /// that the range is legal. With `cases`, the set also has the case
    /// counterparts of its characters.
    pub(super) fn range(&mut self, a: Chr, b: Chr, cases: bool) -> RegResult<Cvec> {
        if a != b && !before(a, b) {
            return Err(REG_ERANGE);
        }

        if !cases {
            let mut cv = Cvec::new(0, 1);
            cv.addrange(a, b);
            return Ok(cv);
        }

        // With case independence it is hard to decide when ranges are
        // usable. The set has a range for the characters as written, and a
        // single character for each case counterpart outside that range.
        //
        // To stay sane with a very large range, the set has room for
        // 100000 characters (arbitrary), and the loop fails when it needs
        // more.
        let mut nchrs = b.wrapping_sub(a).wrapping_add(1) as i32;
        if nchrs <= 0 || nchrs > 100000 {
            nchrs = 100000;
        }

        let mut cv = Cvec::new(nchrs as usize, 1);
        cv.addrange(a, b);

        // No character above `max_cased_chr` has a counterpart.
        let last = b.min(self.locale.max_cased_chr());
        let mut c = a;
        while c <= last {
            let cc = self.locale.pg_wc_tolower(c);
            if cc != c && (before(cc, a) || before(b, cc)) {
                if cv.chrs.len() >= cv.chrspace {
                    return Err(REG_ETOOBIG);
                }
                cv.addchr(cc);
            }
            let cc = self.locale.pg_wc_toupper(c);
            if cc != c && (before(cc, a) || before(b, cc)) {
                if cv.chrs.len() >= cv.chrspace {
                    return Err(REG_ETOOBIG);
                }
                cv.addchr(cc);
            }
            c += 1;
        }

        Ok(cv)
    }

    /// `eclass`: the set of the characters of an equivalence class. With
    /// `cases`, the set also has the case counterparts.
    pub(super) fn eclass(&mut self, c: Chr, cases: bool) -> Cvec {
        // A crude fake equivalence class for testing.
        if self.cflags & REG_FAKE != 0 && c == Chr::from(b'x') {
            let mut cv = Cvec::new(4, 0);
            cv.addchr(Chr::from(b'x'));
            cv.addchr(Chr::from(b'y'));
            if cases {
                cv.addchr(Chr::from(b'X'));
                cv.addchr(Chr::from(b'Y'));
            }
            return cv;
        }

        // Otherwise the class has only the character.
        if cases {
            return self.allcases(c);
        }
        let mut cv = Cvec::new(1, 0);
        cv.addchr(c);
        cv
    }

    /// `cclasscvec`: the set of the characters of a character class. With
    /// `cases`, the set also has the case counterparts.
    pub(super) fn cclasscvec(&mut self, mut cclasscode: usize, cases: bool) -> Cow<'static, Cvec> {
        // "lower" and "upper" are "alpha" when case does not matter.
        if cases && (cclasscode == CC_LOWER || cclasscode == CC_UPPER) {
            cclasscode = CC_ALPHA;
        }

        // A class that a function of the locale defines comes from
        // `pg_ctype_get_cache`. The other classes have meanings that are
        // fixed here.
        //
        // Keep this in step with `cclass_column_index`.
        let locale = self.locale;
        match cclasscode {
            CC_PRINT => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Print, cclasscode)),
            CC_ALNUM => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Alnum, cclasscode)),
            CC_ALPHA => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Alpha, cclasscode)),
            CC_WORD => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Word, cclasscode)),
            CC_ASCII => {
                let mut cv = Cvec::new(0, 1);
                cv.addrange(0, 0x7f);
                Cow::Owned(cv)
            }
            CC_BLANK => {
                let mut cv = Cvec::new(2, 0);
                cv.addchr(Chr::from(b'\t'));
                cv.addchr(Chr::from(b' '));
                Cow::Owned(cv)
            }
            CC_CNTRL => {
                let mut cv = Cvec::new(0, 2);
                cv.addrange(0x0, 0x1f);
                cv.addrange(0x7f, 0x9f);
                Cow::Owned(cv)
            }
            CC_DIGIT => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Digit, cclasscode)),
            CC_PUNCT => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Punct, cclasscode)),
            CC_XDIGIT => {
                // It is not clear how to define this in non-western
                // locales, so the meaning is fixed.
                let mut cv = Cvec::new(0, 3);
                cv.addrange(Chr::from(b'0'), Chr::from(b'9'));
                cv.addrange(Chr::from(b'a'), Chr::from(b'f'));
                cv.addrange(Chr::from(b'A'), Chr::from(b'F'));
                Cow::Owned(cv)
            }
            CC_SPACE => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Space, cclasscode)),
            CC_LOWER => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Lower, cclasscode)),
            CC_UPPER => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Upper, cclasscode)),
            CC_GRAPH => Cow::Borrowed(locale.pg_ctype_get_cache(Probe::Graph, cclasscode)),
            other => unreachable!("character class {other}"),
        }
    }

    /// `allcases`: the set of the case counterparts of a character, with
    /// the character.
    pub(super) fn allcases(&mut self, c: Chr) -> Cvec {
        let lc = self.locale.pg_wc_tolower(c);
        let uc = self.locale.pg_wc_toupper(c);

        let mut cv = Cvec::new(2, 0);
        cv.addchr(lc);
        if lc != uc {
            cv.addchr(uc);
        }
        cv
    }
}

/// `lookupcclass`: the character class with the name `name`.
pub(super) fn lookupcclass(name: &[Chr]) -> RegResult<usize> {
    CLASS_NAMES
        .iter()
        .position(|class| spells(name, class))
        .ok_or(REG_ECTYPE)
}

/// `before`: whether `x` is before `y`, for the legality of a range.
fn before(x: Chr, y: Chr) -> bool {
    x < y
}

/// `cclass_column_index`: the column of the high color map for the
/// character `c`, from the classes of the locale that it is in.
pub(super) fn cclass_column_index(cm: &ColorMap, locale: RegexLocale, c: Chr) -> usize {
    let mut colnum = 0;

    // A simple character does not come here.
    assert!(c > MAX_SIMPLE_CHR);

    // Only the classes that `cclasscvec` takes from the locale can have a
    // bit.
    let classes: [(usize, Probe); 10] = [
        (CC_PRINT, Probe::Print),
        (CC_ALNUM, Probe::Alnum),
        (CC_ALPHA, Probe::Alpha),
        (CC_WORD, Probe::Word),
        (CC_DIGIT, Probe::Digit),
        (CC_PUNCT, Probe::Punct),
        (CC_SPACE, Probe::Space),
        (CC_LOWER, Probe::Lower),
        (CC_UPPER, Probe::Upper),
        (CC_GRAPH, Probe::Graph),
    ];
    for (class, probe) in classes {
        if cm.classbits[class] != 0 && locale.probe(probe, c) {
            colnum |= cm.classbits[class];
        }
    }
    assert!(cm.classbits[CC_ASCII] == 0);
    assert!(cm.classbits[CC_BLANK] == 0);
    assert!(cm.classbits[CC_CNTRL] == 0);
    assert!(cm.classbits[CC_XDIGIT] == 0);

    colnum
}

/// `cmp` and `casecmp`: whether two strings of the same length are equal.
/// With `icase`, the case of a character does not matter. A back reference
/// compares its match with this.
pub(super) fn equal_chrs(x: &[Chr], y: &[Chr], icase: bool, locale: RegexLocale) -> bool {
    if !icase {
        return x == y;
    }
    x.iter()
        .zip(y)
        .all(|(&x, &y)| x == y || locale.pg_wc_tolower(x) == locale.pg_wc_tolower(y))
}
