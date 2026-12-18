//! The lexer: a port of `src/backend/regex/regc_lex.c`.

use super::regcomp::{
    Vars, BACKREF, CCLASS, CCLASSC, CCLASSS, COLLEL, DIGIT, ECLASS, EMPTY, END, EOS, LACON, NWBDRY,
    PLAIN, RANGE, SBEGIN, SEND, WBDRY,
};
use super::regguts::{
    chr_is_in_range, RegResult, CC_DIGIT, CC_SPACE, CC_WORD, LATYPE_AHEAD_NEG, LATYPE_AHEAD_POS,
    LATYPE_BEHIND_NEG, LATYPE_BEHIND_POS,
};
use super::{
    Chr, REG_ADVANCED, REG_ADVF, REG_BADBR, REG_BADOPT, REG_BADPAT, REG_BADRPT, REG_BOSONLY,
    REG_EBRACE, REG_EBRACK, REG_EESCAPE, REG_EXPANDED, REG_EXTENDED, REG_ICASE, REG_NEWLINE,
    REG_NLANCH, REG_NLSTOP, REG_QUOTE, REG_UBACKREF, REG_UBBS, REG_UBOUNDS, REG_UBRACES,
    REG_UBSALNUM, REG_ULOCALE, REG_ULOOKAROUND, REG_UNONPOSIX, REG_UUNPORT, REG_UUNSPEC,
};

// The lexical contexts.
/// The main line of an ERE or an ARE.
const L_ERE: u8 = 1;
/// The main line of a BRE.
const L_BRE: u8 = 2;
/// `REG_QUOTE`: a literal string.
const L_Q: u8 = 3;
/// A bound of an ERE or an ARE.
const L_EBND: u8 = 4;
/// A bound of a BRE.
const L_BBND: u8 = 5;
/// A bracket expression.
const L_BRACK: u8 = 6;
/// A collating element.
const L_CEL: u8 = 7;
/// An equivalence class.
const L_ECL: u8 = 8;
/// A character class.
const L_CCL: u8 = 9;

/// `CHR`: the character of an ASCII byte.
const fn chr(byte: u8) -> Chr {
    byte as Chr
}

impl Vars<'_> {
    /// `ATEOS`.
    fn ateos(&self) -> bool {
        self.now >= self.pattern.len()
    }

    /// `HAVE`.
    fn have(&self, n: usize) -> bool {
        self.pattern.len() - self.now >= n
    }

    /// `NEXT1`.
    fn next1(&self, c: u8) -> bool {
        !self.ateos() && self.pattern[self.now] == chr(c)
    }

    /// `NEXT2`.
    fn next2(&self, a: u8, b: u8) -> bool {
        self.have(2) && self.pattern[self.now] == chr(a) && self.pattern[self.now + 1] == chr(b)
    }

    /// `NEXT3`.
    fn next3(&self, a: u8, b: u8, c: u8) -> bool {
        self.have(3)
            && self.pattern[self.now] == chr(a)
            && self.pattern[self.now + 1] == chr(b)
            && self.pattern[self.now + 2] == chr(c)
    }

    /// `RET`: the next token is `c`.
    fn ret(&mut self, c: u8) -> RegResult<()> {
        self.nexttype = c;
        Ok(())
    }

    /// `RETV`: the next token is `c` with the value `n`.
    fn retv(&mut self, c: u8, n: Chr) -> RegResult<()> {
        self.nexttype = c;
        self.nextvalue = n;
        Ok(())
    }

    /// `lexstart`: sets up the lexer and reads the leading options.
    pub(super) fn lexstart(&mut self) -> RegResult<()> {
        // This may turn on new type bits.
        self.prefixes()?;

        if self.cflags & REG_QUOTE != 0 {
            assert!(self.cflags & (REG_ADVANCED | REG_EXPANDED | REG_NEWLINE) == 0);
            self.lexcon = L_Q;
        } else if self.cflags & REG_EXTENDED != 0 {
            assert!(self.cflags & REG_QUOTE == 0);
            self.lexcon = L_ERE;
        } else {
            assert!(self.cflags & (REG_QUOTE | REG_ADVF) == 0);
            self.lexcon = L_BRE;
        }

        // Remember that the lexer is at the start.
        self.nexttype = EMPTY;
        self.next()
    }

    /// `prefixes`: the special prefixes of an expression.
    fn prefixes(&mut self) -> RegResult<()> {
        // A literal string does not get any of this.
        if self.cflags & REG_QUOTE != 0 {
            return Ok(());
        }

        // An initial "***" gets special things.
        if self.have(4) && self.next3(b'*', b'*', b'*') {
            match self.pattern[self.now + 3] {
                // "***?" is an error whose message shows the version.
                c if c == chr(b'?') => return Err(REG_BADPAT),
                // "***=" shifts to a literal string.
                c if c == chr(b'=') => {
                    self.note(REG_UNONPOSIX);
                    self.cflags |= REG_QUOTE;
                    self.cflags &= !(REG_ADVANCED | REG_EXPANDED | REG_NEWLINE);
                    self.now += 4;
                    // There can be no more prefixes.
                    return Ok(());
                }
                // "***:" shifts to AREs.
                c if c == chr(b':') => {
                    self.note(REG_UNONPOSIX);
                    self.cflags |= REG_ADVANCED;
                    self.now += 4;
                }
                // Otherwise *** is just an error.
                _ => return Err(REG_BADRPT),
            }
        }

        // BREs and EREs do not get embedded options.
        if self.cflags & REG_ADVANCED != REG_ADVANCED {
            return Ok(());
        }

        // Embedded options (AREs only).
        if self.have(3)
            && self.next2(b'(', b'?')
            && self.locale.pg_wc_isalpha(self.pattern[self.now + 2])
        {
            self.note(REG_UNONPOSIX);
            self.now += 2;
            while !self.ateos() && self.locale.pg_wc_isalpha(self.pattern[self.now]) {
                match u8::try_from(self.pattern[self.now]).unwrap_or(0) {
                    // BREs (but why?).
                    b'b' => self.cflags &= !(REG_ADVANCED | REG_QUOTE),
                    // Case sensitive.
                    b'c' => self.cflags &= !REG_ICASE,
                    // Plain EREs.
                    b'e' => {
                        self.cflags |= REG_EXTENDED;
                        self.cflags &= !(REG_ADVF | REG_QUOTE);
                    }
                    // Case insensitive.
                    b'i' => self.cflags |= REG_ICASE,
                    // A newline affects ^ $ . [^ ('m' is a synonym of 'n').
                    b'm' | b'n' => self.cflags |= REG_NEWLINE,
                    // A newline affects . [^ only.
                    b'p' => {
                        self.cflags |= REG_NLSTOP;
                        self.cflags &= !REG_NLANCH;
                    }
                    // A literal string.
                    b'q' => {
                        self.cflags |= REG_QUOTE;
                        self.cflags &= !REG_ADVANCED;
                    }
                    // A single line: a newline is ordinary.
                    b's' => self.cflags &= !REG_NEWLINE,
                    // Tight syntax.
                    b't' => self.cflags &= !REG_EXPANDED,
                    // A newline affects ^ $ only.
                    b'w' => {
                        self.cflags &= !REG_NLSTOP;
                        self.cflags |= REG_NLANCH;
                    }
                    // Expanded syntax.
                    b'x' => self.cflags |= REG_EXPANDED,
                    _ => return Err(REG_BADOPT),
                }
                self.now += 1;
            }
            if !self.next1(b')') {
                return Err(REG_BADOPT);
            }
            self.now += 1;
            if self.cflags & REG_QUOTE != 0 {
                self.cflags &= !(REG_EXPANDED | REG_NEWLINE);
            }
        }
        Ok(())
    }

    /// `next`: reads the next token.
    pub(super) fn next(&mut self) -> RegResult<()> {
        // The loop runs again after a comment.
        loop {
            // Remember the type of the last token.
            self.lasttype = self.nexttype;

            // At the start of a REG_BOSONLY expression: the same as \A.
            if self.nexttype == EMPTY && self.cflags & REG_BOSONLY != 0 {
                return self.retv(SBEGIN, 0);
            }

            // Skip white space if appropriate (not in a literal or in []).
            if self.cflags & REG_EXPANDED != 0
                && matches!(self.lexcon, L_ERE | L_BRE | L_EBND | L_BBND)
            {
                self.skip();
            }

            // The end of the string, by context.
            if self.ateos() {
                return match self.lexcon {
                    L_ERE | L_BRE | L_Q => self.ret(EOS),
                    L_EBND | L_BBND => Err(REG_EBRACE),
                    L_BRACK | L_CEL | L_ECL | L_CCL => Err(REG_EBRACK),
                    context => unreachable!("lexical context {context}"),
                };
            }

            // Time to get a character.
            let mut c = self.pattern[self.now];
            self.now += 1;

            // Deal with the easy contexts. EREs are below.
            match self.lexcon {
                L_BRE => return self.brenext(c),
                L_ERE => {}
                L_Q => return self.retv(PLAIN, c),
                L_BBND | L_EBND => return self.next_in_bound(c),
                L_BRACK => return self.next_in_bracket(c),
                L_CEL => {
                    return if c == chr(b'.') && self.next1(b']') {
                        self.now += 1;
                        self.lexcon = L_BRACK;
                        self.retv(END, chr(b'.'))
                    } else {
                        self.retv(PLAIN, c)
                    };
                }
                L_ECL => {
                    return if c == chr(b'=') && self.next1(b']') {
                        self.now += 1;
                        self.lexcon = L_BRACK;
                        self.retv(END, chr(b'='))
                    } else {
                        self.retv(PLAIN, c)
                    };
                }
                L_CCL => {
                    return if c == chr(b':') && self.next1(b']') {
                        self.now += 1;
                        self.lexcon = L_BRACK;
                        self.retv(END, chr(b':'))
                    } else {
                        self.retv(PLAIN, c)
                    };
                }
                context => unreachable!("lexical context {context}"),
            }

            // That got rid of everything except EREs and AREs.
            assert!(self.lexcon == L_ERE);

            // Deal with EREs and AREs, except for backslashes.
            match u8::try_from(c).unwrap_or(0) {
                b'|' => return self.ret(b'|'),
                quantifier @ (b'*' | b'+' | b'?') => {
                    if self.cflags & REG_ADVF != 0 && self.next1(b'?') {
                        self.now += 1;
                        self.note(REG_UNONPOSIX);
                        return self.retv(quantifier, 0);
                    }
                    return self.retv(quantifier, 1);
                }
                // The start of a bound, or a plain character.
                b'{' => {
                    if self.cflags & REG_EXPANDED != 0 {
                        self.skip();
                    }
                    if self.ateos() || !self.locale.pg_wc_isdigit(self.pattern[self.now]) {
                        self.note(REG_UBRACES);
                        self.note(REG_UUNSPEC);
                        return self.retv(PLAIN, c);
                    }
                    self.note(REG_UBOUNDS);
                    self.lexcon = L_EBND;
                    return self.ret(b'{');
                }
                // A parenthesis, or an advanced extension.
                b'(' => {
                    if self.cflags & REG_ADVF != 0 && self.next1(b'?') {
                        self.note(REG_UNONPOSIX);
                        self.now += 1;
                        if self.ateos() {
                            return Err(REG_BADRPT);
                        }
                        let extension = self.pattern[self.now];
                        self.now += 1;
                        match u8::try_from(extension).unwrap_or(0) {
                            // A parenthesis that does not capture.
                            b':' => return self.retv(b'(', 0),
                            // A comment.
                            b'#' => {
                                while !self.ateos() && self.pattern[self.now] != chr(b')') {
                                    self.now += 1;
                                }
                                if !self.ateos() {
                                    self.now += 1;
                                }
                                assert!(self.nexttype == self.lasttype);
                                continue;
                            }
                            // A positive lookahead.
                            b'=' => {
                                self.note(REG_ULOOKAROUND);
                                return self.retv(LACON, LATYPE_AHEAD_POS as Chr);
                            }
                            // A negative lookahead.
                            b'!' => {
                                self.note(REG_ULOOKAROUND);
                                return self.retv(LACON, LATYPE_AHEAD_NEG as Chr);
                            }
                            b'<' => {
                                if self.ateos() {
                                    return Err(REG_BADRPT);
                                }
                                let direction = self.pattern[self.now];
                                self.now += 1;
                                return match u8::try_from(direction).unwrap_or(0) {
                                    // A positive lookbehind.
                                    b'=' => {
                                        self.note(REG_ULOOKAROUND);
                                        self.retv(LACON, LATYPE_BEHIND_POS as Chr)
                                    }
                                    // A negative lookbehind.
                                    b'!' => {
                                        self.note(REG_ULOOKAROUND);
                                        self.retv(LACON, LATYPE_BEHIND_NEG as Chr)
                                    }
                                    _ => Err(REG_BADRPT),
                                };
                            }
                            _ => return Err(REG_BADRPT),
                        }
                    }
                    return self.retv(b'(', 1);
                }
                b')' => {
                    if self.lasttype == b'(' {
                        self.note(REG_UUNSPEC);
                    }
                    return self.retv(b')', c);
                }
                // Easy except for [[:<:]] and [[:>:]].
                b'[' => return self.open_bracket(),
                b'.' => return self.ret(b'.'),
                b'^' => return self.ret(b'^'),
                b'$' => return self.ret(b'$'),
                // The code below reads the escape.
                b'\\' => {
                    if self.ateos() {
                        return Err(REG_EESCAPE);
                    }
                }
                // An ordinary character.
                _ => return self.retv(PLAIN, c),
            }

            // The backslash of an ERE or an ARE, already eaten.
            assert!(!self.ateos());
            if self.cflags & REG_ADVF == 0 {
                // Only AREs have escapes that are not trivial.
                c = self.pattern[self.now];
                if self.locale.pg_wc_isalnum(c) {
                    self.note(REG_UBSALNUM);
                    self.note(REG_UUNSPEC);
                }
                self.now += 1;
                return self.retv(PLAIN, c);
            }
            return self.lexescape();
        }
    }

    /// The part of `next` for a `[` in the main line of an expression:
    /// `[[:<:]]`, `[[:>:]]` or the start of a bracket expression.
    fn open_bracket(&mut self) -> RegResult<()> {
        if self.have(6)
            && self.pattern[self.now] == chr(b'[')
            && self.pattern[self.now + 1] == chr(b':')
            && (self.pattern[self.now + 2] == chr(b'<') || self.pattern[self.now + 2] == chr(b'>'))
            && self.pattern[self.now + 3] == chr(b':')
            && self.pattern[self.now + 4] == chr(b']')
            && self.pattern[self.now + 5] == chr(b']')
        {
            let c = self.pattern[self.now + 2];
            self.now += 6;
            self.note(REG_UNONPOSIX);
            return self.ret(if c == chr(b'<') { b'<' } else { b'>' });
        }
        self.lexcon = L_BRACK;
        if self.next1(b'^') {
            self.now += 1;
            return self.retv(b'[', 0);
        }
        self.retv(b'[', 1)
    }

    /// The part of `next` for a character in a bound.
    fn next_in_bound(&mut self, c: Chr) -> RegResult<()> {
        match u8::try_from(c).unwrap_or(0) {
            digit @ b'0'..=b'9' => self.retv(DIGIT, Chr::from(digit - b'0')),
            b',' => self.ret(b','),
            // The bound of an ERE ends with }.
            b'}' => {
                if self.lexcon == L_EBND {
                    self.lexcon = L_ERE;
                    if self.cflags & REG_ADVF != 0 && self.next1(b'?') {
                        self.now += 1;
                        self.note(REG_UNONPOSIX);
                        return self.retv(b'}', 0);
                    }
                    self.retv(b'}', 1)
                } else {
                    Err(REG_BADBR)
                }
            }
            // The bound of a BRE ends with \}.
            b'\\' => {
                if self.lexcon == L_BBND && self.next1(b'}') {
                    self.now += 1;
                    self.lexcon = L_BRE;
                    self.retv(b'}', 1)
                } else {
                    Err(REG_BADBR)
                }
            }
            _ => Err(REG_BADBR),
        }
    }

    /// The part of `next` for a character in a bracket expression.
    fn next_in_bracket(&mut self, c: Chr) -> RegResult<()> {
        match u8::try_from(c).unwrap_or(0) {
            b']' => {
                if self.lasttype == b'[' {
                    self.retv(PLAIN, c)
                } else {
                    self.lexcon = if self.cflags & REG_EXTENDED != 0 {
                        L_ERE
                    } else {
                        L_BRE
                    };
                    self.ret(b']')
                }
            }
            b'\\' => {
                self.note(REG_UBBS);
                if self.cflags & REG_ADVF == 0 {
                    return self.retv(PLAIN, c);
                }
                self.note(REG_UNONPOSIX);
                if self.ateos() {
                    return Err(REG_EESCAPE);
                }
                self.lexescape()?;
                // Not all escapes are okay here.
                match self.nexttype {
                    PLAIN | CCLASSS | CCLASSC => Ok(()),
                    _ => Err(REG_EESCAPE),
                }
            }
            b'-' => {
                if self.lasttype == b'[' || self.next1(b']') {
                    self.retv(PLAIN, c)
                } else {
                    self.retv(RANGE, c)
                }
            }
            b'[' => {
                if self.ateos() {
                    return Err(REG_EBRACK);
                }
                let kind = self.pattern[self.now];
                self.now += 1;
                match u8::try_from(kind).unwrap_or(0) {
                    b'.' => {
                        self.lexcon = L_CEL;
                        // This might or might not depend on the locale.
                        self.ret(COLLEL)
                    }
                    b'=' => {
                        self.lexcon = L_ECL;
                        self.note(REG_ULOCALE);
                        self.ret(ECLASS)
                    }
                    b':' => {
                        self.lexcon = L_CCL;
                        self.note(REG_ULOCALE);
                        self.ret(CCLASS)
                    }
                    _ => {
                        self.now -= 1;
                        self.retv(PLAIN, c)
                    }
                }
            }
            _ => self.retv(PLAIN, c),
        }
    }

    /// `lexescape`: reads the escape of an ARE after its backslash.
    ///
    /// An ARE has escapes in the main line and in a bracket expression. Not
    /// all are allowed in a bracket expression: the caller refuses those.
    fn lexescape(&mut self) -> RegResult<()> {
        const ALERT: [Chr; 5] = [chr(b'a'), chr(b'l'), chr(b'e'), chr(b'r'), chr(b't')];
        const ESC: [Chr; 3] = [chr(b'E'), chr(b'S'), chr(b'C')];

        assert!(self.cflags & REG_ADVF != 0);
        assert!(!self.ateos());
        let mut c = self.pattern[self.now];
        self.now += 1;

        // A character that is not an ASCII letter or digit is plain.
        let ascii = u8::try_from(c).unwrap_or(0);
        if !ascii.is_ascii_alphanumeric() {
            return self.retv(PLAIN, c);
        }

        self.note(REG_UNONPOSIX);
        match ascii {
            b'a' => {
                let value = self.chrnamed(&ALERT, 0o007);
                self.retv(PLAIN, value)
            }
            b'A' => self.retv(SBEGIN, 0),
            b'b' => self.retv(PLAIN, 0x08),
            b'B' => self.retv(PLAIN, chr(b'\\')),
            b'c' => {
                self.note(REG_UUNPORT);
                if self.ateos() {
                    return Err(REG_EESCAPE);
                }
                let value = self.pattern[self.now] & 0o37;
                self.now += 1;
                self.retv(PLAIN, value)
            }
            b'd' => {
                self.note(REG_ULOCALE);
                self.retv(CCLASSS, CC_DIGIT as Chr)
            }
            b'D' => {
                self.note(REG_ULOCALE);
                self.retv(CCLASSC, CC_DIGIT as Chr)
            }
            b'e' => {
                self.note(REG_UUNPORT);
                let value = self.chrnamed(&ESC, 0o033);
                self.retv(PLAIN, value)
            }
            b'f' => self.retv(PLAIN, 0x0c),
            b'm' => self.ret(b'<'),
            b'M' => self.ret(b'>'),
            b'n' => self.retv(PLAIN, chr(b'\n')),
            b'r' => self.retv(PLAIN, chr(b'\r')),
            b's' => {
                self.note(REG_ULOCALE);
                self.retv(CCLASSS, CC_SPACE as Chr)
            }
            b'S' => {
                self.note(REG_ULOCALE);
                self.retv(CCLASSC, CC_SPACE as Chr)
            }
            b't' => self.retv(PLAIN, chr(b'\t')),
            b'u' => {
                c = self.lexdigits(16, 4, 4)?;
                if !chr_is_in_range(c) {
                    return Err(REG_EESCAPE);
                }
                self.retv(PLAIN, c)
            }
            b'U' => {
                c = self.lexdigits(16, 8, 8)?;
                if !chr_is_in_range(c) {
                    return Err(REG_EESCAPE);
                }
                self.retv(PLAIN, c)
            }
            b'v' => self.retv(PLAIN, 0x0b),
            b'w' => {
                self.note(REG_ULOCALE);
                self.retv(CCLASSS, CC_WORD as Chr)
            }
            b'W' => {
                self.note(REG_ULOCALE);
                self.retv(CCLASSC, CC_WORD as Chr)
            }
            b'x' => {
                self.note(REG_UUNPORT);
                // An expression longer than 255 is outside the specification.
                c = self.lexdigits(16, 1, 255)?;
                if !chr_is_in_range(c) {
                    return Err(REG_EESCAPE);
                }
                self.retv(PLAIN, c)
            }
            b'y' => {
                self.note(REG_ULOCALE);
                self.retv(WBDRY, 0)
            }
            b'Y' => {
                self.note(REG_ULOCALE);
                self.retv(NWBDRY, 0)
            }
            b'Z' => self.retv(SEND, 0),
            b'1'..=b'9' => {
                let save = self.now;
                // Put the first digit back.
                self.now -= 1;
                c = self.lexdigits(10, 1, 255)?;
                // An ugly heuristic. The first test is "exactly 1 digit?".
                if self.now == save || ((c as i32) > 0 && (c as i32) <= self.nsubexp) {
                    self.note(REG_UBACKREF);
                    return self.retv(BACKREF, c);
                }
                // It does not look like a back reference after all: it is
                // an octal number.
                self.now = save;
                self.lex_octal()
            }
            b'0' => self.lex_octal(),
            // An ASCII letter that is no escape is an error, which reserves
            // the letter for later use.
            _ => Err(REG_EESCAPE),
        }
    }

    /// The part of `lexescape` for an octal number whose first digit was
    /// just read.
    fn lex_octal(&mut self) -> RegResult<()> {
        self.note(REG_UUNPORT);
        // Put the first digit back.
        self.now -= 1;
        let mut c = self.lexdigits(8, 1, 3)?;
        if c > 0xff {
            // Out of range, so one digit too many was handled.
            self.now -= 1;
            c >>= 3;
        }
        self.retv(PLAIN, c)
    }

    /// `lexdigits`: reads digits and returns their value.
    ///
    /// The value wraps on overflow, as in C. A caller checks the range of
    /// the result when `maxlen` allows an overflow.
    fn lexdigits(&mut self, base: u32, minlen: usize, maxlen: usize) -> RegResult<Chr> {
        let mut n: u32 = 0;
        let mut len = 0;
        while len < maxlen && !self.ateos() {
            let c = self.pattern[self.now];
            let digit = char::from_u32(c).and_then(|c| c.to_digit(16));
            // A character that is no digit of the base ends the number.
            let Some(digit) = digit.filter(|&digit| digit < base) else {
                break;
            };
            self.now += 1;
            n = n.wrapping_mul(base).wrapping_add(digit);
            len += 1;
        }
        if len < minlen {
            return Err(REG_EESCAPE);
        }
        Ok(n)
    }

    /// `brenext`: reads the next token of a BRE.
    ///
    /// This is much like EREs except for the backslashes and for the
    /// dependence of some things on the context.
    fn brenext(&mut self, c: Chr) -> RegResult<()> {
        match u8::try_from(c).unwrap_or(0) {
            b'*' => {
                if self.lasttype == EMPTY || self.lasttype == b'(' || self.lasttype == b'^' {
                    return self.retv(PLAIN, c);
                }
                return self.retv(b'*', 1);
            }
            b'[' => return self.open_bracket(),
            b'.' => return self.ret(b'.'),
            b'^' => {
                if self.lasttype == EMPTY {
                    return self.ret(b'^');
                }
                if self.lasttype == b'(' {
                    self.note(REG_UUNSPEC);
                    return self.ret(b'^');
                }
                return self.retv(PLAIN, c);
            }
            b'$' => {
                if self.cflags & REG_EXPANDED != 0 {
                    self.skip();
                }
                if self.ateos() {
                    return self.ret(b'$');
                }
                if self.next2(b'\\', b')') {
                    self.note(REG_UUNSPEC);
                    return self.ret(b'$');
                }
                return self.retv(PLAIN, c);
            }
            // See below.
            b'\\' => {}
            _ => return self.retv(PLAIN, c),
        }

        assert!(c == chr(b'\\'));

        if self.ateos() {
            return Err(REG_EESCAPE);
        }

        let c = self.pattern[self.now];
        self.now += 1;
        match u8::try_from(c).unwrap_or(0) {
            b'{' => {
                self.lexcon = L_BBND;
                self.note(REG_UBOUNDS);
                self.ret(b'{')
            }
            b'(' => self.retv(b'(', 1),
            b')' => self.retv(b')', c),
            b'<' => {
                self.note(REG_UNONPOSIX);
                self.ret(b'<')
            }
            b'>' => {
                self.note(REG_UNONPOSIX);
                self.ret(b'>')
            }
            digit @ b'1'..=b'9' => {
                self.note(REG_UBACKREF);
                self.retv(BACKREF, Chr::from(digit - b'0'))
            }
            _ => {
                if self.locale.pg_wc_isalnum(c) {
                    self.note(REG_UBSALNUM);
                    self.note(REG_UUNSPEC);
                }
                self.retv(PLAIN, c)
            }
        }
    }

    /// `skip`: skips white space and comments in the expanded form.
    fn skip(&mut self) {
        let start = self.now;

        assert!(self.cflags & REG_EXPANDED != 0);

        loop {
            while !self.ateos() && self.locale.pg_wc_isspace(self.pattern[self.now]) {
                self.now += 1;
            }
            if self.ateos() || self.pattern[self.now] != chr(b'#') {
                break;
            }
            while !self.ateos() && self.pattern[self.now] != chr(b'\n') {
                self.now += 1;
            }
            // The loop above for white space picks up the newline.
        }

        if self.now != start {
            self.note(REG_UNONPOSIX);
        }
    }

    /// `chrnamed`: the character with the name `name`, or `lastresort` when
    /// the lookup of the name fails.
    fn chrnamed(&mut self, name: &[Chr], lastresort: Chr) -> Chr {
        let Ok(c) = self.element(name) else {
            return lastresort;
        };
        match self.range(c, c, false) {
            Ok(cv) => cv.chrs.first().copied().unwrap_or(lastresort),
            Err(_) => lastresort,
        }
    }
}

/// `newline`: the character of a newline.
pub(super) fn newline() -> Chr {
    chr(b'\n')
}
