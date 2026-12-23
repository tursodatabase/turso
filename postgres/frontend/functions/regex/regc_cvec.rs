//! Sets of characters: a port of `src/backend/regex/regc_cvec.c`.

use super::Chr;

/// `struct cvec`: a set of characters, as single characters and as ranges.
///
/// When the set is a character class of the locale (`[[:alpha:]]`), the
/// characters and ranges have only the members up to `MAX_SIMPLE_CHR`, and
/// `cclasscode` names the class.
#[derive(Debug, Clone)]
pub(super) struct Cvec {
    pub(super) chrs: Vec<Chr>,
    /// How many characters the caller asked room for. C fails with
    /// `REG_ETOOBIG` when a range with case counterparts needs more.
    pub(super) chrspace: usize,
    /// Each range is its first and its last character.
    pub(super) ranges: Vec<(Chr, Chr)>,
    pub(super) cclasscode: Option<usize>,
}

impl Cvec {
    /// `getcvec`: an empty set with room for `nchrs` characters and
    /// `nranges` ranges. C recycles one transient set. Here each call makes
    /// a set, which the caller drops.
    pub(super) fn new(nchrs: usize, nranges: usize) -> Self {
        Self {
            chrs: Vec::with_capacity(nchrs),
            chrspace: nchrs,
            ranges: Vec::with_capacity(nranges),
            cclasscode: None,
        }
    }

    /// `addchr`.
    pub(super) fn addchr(&mut self, c: Chr) {
        assert!(self.chrs.len() < self.chrspace);
        self.chrs.push(c);
    }

    /// `addrange`.
    pub(super) fn addrange(&mut self, from: Chr, to: Chr) {
        self.ranges.push((from, to));
    }
}
