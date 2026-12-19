//! The color map: a port of `src/backend/regex/regc_color.c`.
//!
//! `src/backend/regex/README` explains colors, subcolors and the two parts
//! of the map.

use super::locale::RegexLocale;
use super::regc_cvec::Cvec;
use super::regc_locale::cclass_column_index;
use super::regc_nfa::findarc;
use super::regcomp::{Vars, AHEAD, BEHIND, CANTMATCH, PLAIN};
use super::regguts::{
    ArcId, Color, ColorDesc, ColorMap, ColorMapRange, NfaId, RegResult, StateId, COLMARK,
    COLORLESS, FREECOL, HASCANTMATCH, MAX_COLOR, MAX_SIMPLE_CHR, NIL, NOSUB, NUM_CCLASSES, PSEUDO,
    RAINBOW, WHITE,
};
use super::{Chr, REG_ECOLORS};

impl ColorMap {
    /// `initcm`: a new color map, in which every character is white.
    pub(super) fn new() -> Self {
        let white = ColorDesc {
            nschrs: MAX_SIMPLE_CHR as i32 + 1,
            nuchrs: 1,
            sub: NOSUB,
            arcs: NIL,
            firstchr: 0,
            flags: 0,
        };
        Self {
            cd: vec![white],
            max: 0,
            free: 0,
            locolormap: vec![WHITE; MAX_SIMPLE_CHR as usize + 1],
            classbits: [0; NUM_CCLASSES],
            cmranges: Vec::new(),
            // The row of all other characters is white.
            hicolormap: vec![WHITE],
            hiarrayrows: 1,
            hiarraycols: 1,
        }
    }

    /// `GETCOLOR`: the color of the character `c`.
    #[inline]
    pub(super) fn getcolor(&self, c: Chr, locale: RegexLocale) -> Color {
        if c <= MAX_SIMPLE_CHR {
            self.locolormap[c as usize]
        } else {
            self.pg_reg_getcolor(c, locale)
        }
    }

    /// `pg_reg_getcolor`: the color of a character above [MAX_SIMPLE_CHR].
    fn pg_reg_getcolor(&self, c: Chr, locale: RegexLocale) -> Color {
        assert!(c > MAX_SIMPLE_CHR);

        // Find the row of the character. The ranges are in order. A
        // character in no range is in the row zero.
        let rownum = self
            .cmranges
            .binary_search_by(|cmr| {
                if c < cmr.cmin {
                    std::cmp::Ordering::Greater
                } else if c > cmr.cmax {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .map_or(0, |found| self.cmranges[found].rownum);

        // Find the column of the character, which depends on the locale.
        if self.hiarraycols > 1 {
            let colnum = cclass_column_index(self, locale, c);
            self.hicolormap[rownum * self.hiarraycols + colnum]
        } else {
            // No character class of the locale is in use.
            self.hicolormap[rownum]
        }
    }

    /// `maxcolor`: the largest color in use.
    pub(super) fn maxcolor(&self) -> Color {
        self.max as Color
    }

    /// `newcolor`: a new color, which the caller must assign at once.
    fn newcolor(&mut self) -> RegResult<Color> {
        let co = if self.free != 0 {
            assert!(self.free > 0);
            let co = self.free as usize;
            assert!(self.cd[co].unused());
            assert!(self.cd[co].arcs == NIL);
            self.free = self.cd[co].sub;
            co
        } else {
            if self.max as i32 == MAX_COLOR {
                return Err(REG_ECOLORS);
            }
            self.max += 1;
            if self.cd.len() <= self.max {
                let template = self.cd[0].clone();
                self.cd.push(template);
            }
            self.max
        };

        self.cd[co] = ColorDesc {
            nschrs: 0,
            nuchrs: 0,
            sub: NOSUB,
            arcs: NIL,
            // In case nothing sets it.
            firstchr: 0,
            flags: 0,
        };
        Ok(co as Color)
    }

    /// `freecolor`: frees a color, which must have no arcs and no subcolor.
    fn freecolor(&mut self, co: Color) {
        assert!(co >= 0);
        if co == WHITE {
            return;
        }
        let index = co as usize;

        assert!(self.cd[index].arcs == NIL);
        assert!(self.cd[index].sub == NOSUB);
        assert!(self.cd[index].nschrs == 0);
        assert!(self.cd[index].nuchrs == 0);
        self.cd[index].flags = FREECOL;

        if index == self.max {
            while self.max > WHITE as usize && self.cd[self.max].unused() {
                self.max -= 1;
            }
            assert!(self.free >= 0);
            // Take the colors above the new maximum out of the free chain.
            while self.free as usize > self.max {
                self.free = self.cd[self.free as usize].sub;
            }
            if self.free > 0 {
                assert!((self.free as usize) < self.max);
                let mut pco = self.free;
                let mut nco = self.cd[pco as usize].sub;
                while nco > 0 {
                    if nco as usize > self.max {
                        // Take this one out of the free chain.
                        nco = self.cd[nco as usize].sub;
                        self.cd[pco as usize].sub = nco;
                    } else {
                        assert!((nco as usize) < self.max);
                        pco = nco;
                        nco = self.cd[pco as usize].sub;
                    }
                }
            }
        } else {
            self.cd[index].sub = self.free;
            self.free = co;
        }
    }

    /// `pseudocolor`: a color that no character has. Other code manages it.
    pub(super) fn pseudocolor(&mut self) -> RegResult<Color> {
        let co = self.newcolor()?;
        let cd = &mut self.cd[co as usize];
        cd.nschrs = 0;
        // Pretend that it is in the high map.
        cd.nuchrs = 1;
        cd.sub = NOSUB;
        cd.arcs = NIL;
        cd.firstchr = 0;
        cd.flags = PSEUDO;
        Ok(co)
    }

    /// `subcolor`: gives the simple character `c` the subcolor of its
    /// color, and makes that subcolor when the color has none.
    pub(super) fn subcolor(&mut self, c: Chr) -> RegResult<Color> {
        assert!(c <= MAX_SIMPLE_CHR);

        let co = self.locolormap[c as usize];
        let sco = self.newsub(co)?;
        assert!(sco != COLORLESS);

        // The character is already in an open subcolor.
        if co == sco {
            return Ok(co);
        }
        self.cd[co as usize].nschrs -= 1;
        if self.cd[sco as usize].nschrs == 0 {
            self.cd[sco as usize].firstchr = c;
        }
        self.cd[sco as usize].nschrs += 1;
        self.locolormap[c as usize] = sco;
        Ok(sco)
    }

    /// `subcolorhi`: [ColorMap::subcolor] for the entry `index` of the high
    /// color map, which can stand for more than one character.
    fn subcolorhi(&mut self, index: usize) -> RegResult<Color> {
        let co = self.hicolormap[index];
        let sco = self.newsub(co)?;
        assert!(sco != COLORLESS);

        // The entry is already in an open subcolor.
        if co == sco {
            return Ok(co);
        }
        self.cd[co as usize].nuchrs -= 1;
        self.cd[sco as usize].nuchrs += 1;
        self.hicolormap[index] = sco;
        Ok(sco)
    }

    /// `newsub`: the subcolor of the color `co`, made when the color has
    /// none.
    fn newsub(&mut self, co: Color) -> RegResult<Color> {
        let mut sco = self.cd[co as usize].sub;
        if sco == NOSUB {
            // A color with one member needs no subcolor.
            if self.cd[co as usize].nschrs + self.cd[co as usize].nuchrs == 1 {
                return Ok(co);
            }
            sco = self.newcolor()?;
            self.cd[co as usize].sub = sco;
            // An open subcolor points to itself.
            self.cd[sco as usize].sub = sco;
        }
        assert!(sco != NOSUB);
        Ok(sco)
    }

    /// `newhicolorrow`: a new row of the high color map, which is a copy of
    /// the row `oldrow`.
    fn newhicolorrow(&mut self, oldrow: usize) -> usize {
        let newrow = self.hiarrayrows;
        self.hiarrayrows += 1;

        // Copy the old row.
        let cols = self.hiarraycols;
        self.hicolormap
            .extend_from_within(oldrow * cols..(oldrow + 1) * cols);

        // The colors of the new entries have one more reference each.
        for i in 0..cols {
            let co = self.hicolormap[newrow * cols + i];
            self.cd[co as usize].nuchrs += 1;
        }

        newrow
    }

    /// `newhicolorcols`: extends the high color map to the right with a
    /// copy of itself.
    fn newhicolorcols(&mut self) {
        let cols = self.hiarraycols;
        let mut newarray = Vec::with_capacity(self.hicolormap.len() * 2);
        for r in 0..self.hiarrayrows {
            let row = &self.hicolormap[r * cols..(r + 1) * cols];
            newarray.extend_from_slice(row);
            newarray.extend_from_slice(row);
            for &co in row {
                self.cd[co as usize].nuchrs += 1;
            }
        }
        self.hicolormap = newarray;
        self.hiarraycols *= 2;
    }
}

impl Vars<'_> {
    /// `subcolorcvec`: gives a new subcolor to each member of `cv` and
    /// makes the arcs.
    ///
    /// For each character `c` of the set, this is
    /// `newarc(nfa, PLAIN, subcolor(cm, c), lp, rp)`. Many of the subcolors
    /// are the same, so `lastsubcolor` avoids most of the repeated calls.
    pub(super) fn subcolorcvec(&mut self, cv: &Cvec, lp: StateId, rp: StateId) -> RegResult<()> {
        let mut lastsubcolor = COLORLESS;

        // Ordinary characters.
        for &ch in &cv.chrs {
            self.subcoloronechr(ch, lp, rp, &mut lastsubcolor)?;
        }

        // And the ranges.
        for &(mut from, to) in &cv.ranges {
            if from <= MAX_SIMPLE_CHR {
                // Deal with simple characters one at a time.
                let lim = to.min(MAX_SIMPLE_CHR);
                while from <= lim {
                    let sco = self.cm.subcolor(from)?;
                    if sco != lastsubcolor {
                        self.newarc(self.nfa, PLAIN, sco, lp, rp)?;
                        lastsubcolor = sco;
                    }
                    from += 1;
                }
            }
            // Deal with the part of the range above MAX_SIMPLE_CHR.
            if from < to {
                self.subcoloronerange(from, to, lp, rp, &mut lastsubcolor)?;
            } else if from == to {
                self.subcoloronechr(from, lp, rp, &mut lastsubcolor)?;
            }
        }

        // And the character class of the locale, if any.
        if let Some(cclasscode) = cv.cclasscode {
            // Add columns when the class has no column bit yet.
            if self.cm.classbits[cclasscode] == 0 {
                self.cm.classbits[cclasscode] = self.cm.hiarraycols;
                self.cm.newhicolorcols();
            }

            // Give a subcolor to each entry of the columns of the class.
            let classbit = self.cm.classbits[cclasscode];
            for r in 0..self.cm.hiarrayrows {
                for c in 0..self.cm.hiarraycols {
                    if c & classbit != 0 {
                        let sco = self.cm.subcolorhi(r * self.cm.hiarraycols + c)?;
                        if sco != lastsubcolor {
                            self.newarc(self.nfa, PLAIN, sco, lp, rp)?;
                            lastsubcolor = sco;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// `subcoloronechr`: the work of `subcolorcvec` for one character,
    /// simple or high.
    pub(super) fn subcoloronechr(
        &mut self,
        ch: Chr,
        lp: StateId,
        rp: StateId,
        lastsubcolor: &mut Color,
    ) -> RegResult<()> {
        // The easy case: a simple character.
        if ch <= MAX_SIMPLE_CHR {
            let sco = self.cm.subcolor(ch)?;
            if sco != *lastsubcolor {
                self.newarc(self.nfa, PLAIN, sco, lp, rp)?;
                *lastsubcolor = sco;
            }
            return Ok(());
        }

        // The character can be in the middle of a range, which then
        // becomes three ranges.
        let oldranges = std::mem::take(&mut self.cm.cmranges);
        let mut newranges = Vec::with_capacity(oldranges.len() + 2);
        let mut old = 0;

        // The ranges before the character do not change.
        while old < oldranges.len() && oldranges[old].cmax < ch {
            newranges.push(oldranges[old]);
            old += 1;
        }

        // Match the character against the current range.
        let newrow;
        if old >= oldranges.len() || oldranges[old].cmin > ch {
            // The character is in no range: make one, whose row is a copy
            // of the row of all other characters.
            newrow = self.cm.newhicolorrow(0);
            newranges.push(ColorMapRange {
                cmin: ch,
                cmax: ch,
                rownum: newrow,
            });
        } else if oldranges[old].cmin == oldranges[old].cmax {
            // A range of one character matches the character.
            newranges.push(oldranges[old]);
            newrow = oldranges[old].rownum;
            old += 1;
        } else {
            // The character is in this range, which must be split.
            let oldrange = oldranges[old];
            if ch > oldrange.cmin {
                // The part of the old range before the character.
                newranges.push(ColorMapRange {
                    cmin: oldrange.cmin,
                    cmax: ch - 1,
                    rownum: oldrange.rownum,
                });
            }
            // The character alone, with a copy of the row of the range.
            newrow = self.cm.newhicolorrow(oldrange.rownum);
            newranges.push(ColorMapRange {
                cmin: ch,
                cmax: ch,
                rownum: newrow,
            });
            if ch < oldrange.cmax {
                // The part of the old range after the character. It needs
                // a copy of the row when the old range became two ranges.
                let rownum = if ch > oldrange.cmin {
                    self.cm.newhicolorrow(oldrange.rownum)
                } else {
                    oldrange.rownum
                };
                newranges.push(ColorMapRange {
                    cmin: ch + 1,
                    cmax: oldrange.cmax,
                    rownum,
                });
            }
            old += 1;
        }

        // Update the colors of the new row and make the arcs.
        let result = self.subcoloronerow(newrow, lp, rp, lastsubcolor);

        // The ranges after the character do not change.
        newranges.extend_from_slice(&oldranges[old..]);
        self.cm.cmranges = newranges;
        result
    }

    /// `subcoloronerange`: the work of `subcolorcvec` for a range of high
    /// characters.
    fn subcoloronerange(
        &mut self,
        mut from: Chr,
        to: Chr,
        lp: StateId,
        rp: StateId,
        lastsubcolor: &mut Color,
    ) -> RegResult<()> {
        assert!(from > MAX_SIMPLE_CHR);
        assert!(from < to);

        let oldranges = std::mem::take(&mut self.cm.cmranges);
        let mut newranges = Vec::with_capacity(oldranges.len() * 2 + 1);
        let mut old = 0;
        let mut result = Ok(());

        // The ranges before the target do not change.
        while old < oldranges.len() && oldranges[old].cmax < from {
            newranges.push(oldranges[old]);
            old += 1;
        }

        // Deal with the ranges that overlap the target. After each one,
        // `from` moves past the characters that are done.
        while old < oldranges.len() && oldranges[old].cmin <= to && result.is_ok() {
            let oldrange = oldranges[old];
            let mut newrow;
            if from < oldrange.cmin {
                // The part of the new range that is in no old range. Its
                // row is a copy of the row of all other characters.
                newrow = self.cm.newhicolorrow(0);
                newranges.push(ColorMapRange {
                    cmin: from,
                    cmax: oldrange.cmin - 1,
                    rownum: newrow,
                });
                result = self.subcoloronerow(newrow, lp, rp, lastsubcolor);
                if result.is_err() {
                    break;
                }
                from = oldrange.cmin;
            }

            if from <= oldrange.cmin && to >= oldrange.cmax {
                // The old range is inside the new one: process it in place.
                newranges.push(oldrange);
                newrow = oldrange.rownum;
                from = oldrange.cmax + 1;
            } else {
                // A part of the old range is outside the new range.
                if from > oldrange.cmin {
                    // The part of the old range before the new range.
                    newranges.push(ColorMapRange {
                        cmin: oldrange.cmin,
                        cmax: from - 1,
                        rownum: oldrange.rownum,
                    });
                }
                // The common part, with a copy of the row of the old range.
                newrow = self.cm.newhicolorrow(oldrange.rownum);
                newranges.push(ColorMapRange {
                    cmin: from,
                    cmax: to.min(oldrange.cmax),
                    rownum: newrow,
                });
                if to < oldrange.cmax {
                    // The part of the old range after the new range. It
                    // needs a copy of the row when the old range became
                    // two ranges.
                    let rownum = if from > oldrange.cmin {
                        self.cm.newhicolorrow(oldrange.rownum)
                    } else {
                        oldrange.rownum
                    };
                    newranges.push(ColorMapRange {
                        cmin: to + 1,
                        cmax: oldrange.cmax,
                        rownum,
                    });
                }
                from = oldrange.cmax + 1;
            }
            result = self.subcoloronerow(newrow, lp, rp, lastsubcolor);
            old += 1;
        }

        if result.is_ok() && from <= to {
            // The part of the new range that is in no old range.
            let newrow = self.cm.newhicolorrow(0);
            newranges.push(ColorMapRange {
                cmin: from,
                cmax: to,
                rownum: newrow,
            });
            result = self.subcoloronerow(newrow, lp, rp, lastsubcolor);
        }

        // The ranges after the target do not change.
        newranges.extend_from_slice(&oldranges[old..]);
        self.cm.cmranges = newranges;
        result
    }

    /// `subcoloronerow`: the work of `subcolorcvec` for one new row of the
    /// high color map.
    fn subcoloronerow(
        &mut self,
        rownum: usize,
        lp: StateId,
        rp: StateId,
        lastsubcolor: &mut Color,
    ) -> RegResult<()> {
        for i in 0..self.cm.hiarraycols {
            let sco = self.cm.subcolorhi(rownum * self.cm.hiarraycols + i)?;
            if sco != *lastsubcolor {
                self.newarc(self.nfa, PLAIN, sco, lp, rp)?;
                *lastsubcolor = sco;
            }
        }
        Ok(())
    }

    /// `okcolors`: promotes the subcolors to full colors.
    pub(super) fn okcolors(&mut self, nfa: NfaId) -> RegResult<()> {
        for co in 0..=self.cm.max {
            let cd = &self.cm.cd[co];
            let sco = cd.sub;
            if cd.unused() || sco == NOSUB {
                // The color has no subcolor: nothing to do.
            } else if sco as usize == co {
                // The color is a subcolor: its parent deals with it.
            } else if cd.nschrs == 0 && cd.nuchrs == 0 {
                // The parent is empty now. Give its arcs to the subcolor
                // and free the parent.
                //
                // This relies on the assumption that a bracket expression
                // cannot make arcs of both a color and its subcolor between
                // its end states, or the arcs could become duplicates.
                self.cm.cd[co].sub = NOSUB;
                let scd = &mut self.cm.cd[sco as usize];
                assert!(scd.nschrs > 0 || scd.nuchrs > 0);
                assert!(scd.sub == sco);
                scd.sub = NOSUB;
                loop {
                    let a = self.cm.cd[co].arcs;
                    if a == NIL {
                        break;
                    }
                    assert!(self.arcs[a as usize].co as usize == co);
                    self.uncolorchain(a);
                    self.arcs[a as usize].co = sco;
                    self.colorchain(a);
                }
                self.cm.freecolor(co as Color);
            } else {
                // Each arc of the parent gets a parallel arc of the
                // subcolor.
                self.cm.cd[co].sub = NOSUB;
                let scd = &mut self.cm.cd[sco as usize];
                assert!(scd.nschrs > 0 || scd.nuchrs > 0);
                assert!(scd.sub == sco);
                scd.sub = NOSUB;
                let mut a = self.cm.cd[co].arcs;
                while a != NIL {
                    let arc = &self.arcs[a as usize];
                    assert!(arc.co as usize == co);
                    let (type_, from, to) = (arc.type_, arc.from, arc.to);
                    self.newarc(nfa, type_, sco, from, to)?;
                    a = self.arcs[a as usize].colorchain;
                }
            }
        }
        Ok(())
    }

    /// `colorchain`: adds the arc to the chain of its color.
    pub(super) fn colorchain(&mut self, a: ArcId) {
        let co = self.arcs[a as usize].co;
        assert!(co >= 0);
        let head = self.cm.cd[co as usize].arcs;
        if head != NIL {
            self.arcs[head as usize].colorchain_rev = a;
        }
        self.arcs[a as usize].colorchain = head;
        self.arcs[a as usize].colorchain_rev = NIL;
        self.cm.cd[co as usize].arcs = a;
    }

    /// `uncolorchain`: takes the arc out of the chain of its color.
    pub(super) fn uncolorchain(&mut self, a: ArcId) {
        let co = self.arcs[a as usize].co;
        assert!(co >= 0);
        let aa = self.arcs[a as usize].colorchain_rev;
        let next = self.arcs[a as usize].colorchain;
        if aa == NIL {
            assert!(self.cm.cd[co as usize].arcs == a);
            self.cm.cd[co as usize].arcs = next;
        } else {
            assert!(self.arcs[aa as usize].colorchain == a);
            self.arcs[aa as usize].colorchain = next;
        }
        if next != NIL {
            self.arcs[next as usize].colorchain_rev = aa;
        }
        self.arcs[a as usize].colorchain = NIL;
        self.arcs[a as usize].colorchain_rev = NIL;
    }

    /// `rainbow`: adds arcs of all full colors but one between two states.
    ///
    /// With no exception color this is one arc of the color [RAINBOW].
    pub(super) fn rainbow(
        &mut self,
        nfa: NfaId,
        type_: u8,
        but: Color,
        from: StateId,
        to: StateId,
    ) -> RegResult<()> {
        if but == COLORLESS {
            return self.newarc(nfa, type_, RAINBOW, from, to);
        }

        // The hard way. Skip subcolors, pseudocolors and `but`.
        for co in 0..=self.cm.max {
            let cd = &self.cm.cd[co];
            if !cd.unused() && cd.sub as usize != co && co != but as usize && cd.flags & PSEUDO == 0
            {
                self.newarc(nfa, type_, co as Color, from, to)?;
            }
        }
        Ok(())
    }

    /// `colorcomplement`: adds arcs of the complementary colors.
    ///
    /// The arcs have all colors that are not pseudocolors and that no
    /// PLAIN out arc of the state `of` has.
    pub(super) fn colorcomplement(
        &mut self,
        nfa: NfaId,
        type_: u8,
        of: StateId,
        from: StateId,
        to: StateId,
    ) -> RegResult<()> {
        assert!(of != from);

        // A RAINBOW arc matches all colors, so the complement is empty.
        // Making no arc would leave the NFA disconnected, which would
        // break a later `delsub`. Make a CANTMATCH arc, and set the flag
        // that says to clean it up when the optimization of the NFA starts.
        if findarc(&self.states, &self.arcs, of, PLAIN, RAINBOW) != NIL {
            self.newarc(nfa, CANTMATCH, 0, from, to)?;
            self.nfas[nfa].flags |= HASCANTMATCH;
            return Ok(());
        }

        // Mark the colors of the out arcs of `of`.
        let mut a = self.states[of as usize].outs;
        while a != NIL {
            let arc = &self.arcs[a as usize];
            if arc.type_ == PLAIN {
                assert!(arc.co >= 0);
                let cd = &mut self.cm.cd[arc.co as usize];
                assert!(!cd.unused());
                cd.flags |= COLMARK;
            }
            // No syntax complements a color set again, so there is no
            // CANTMATCH arc here.
            assert!(arc.type_ != CANTMATCH);
            a = arc.outchain;
        }

        // Clear the marks, and add an arc for each color with no mark.
        let mut result = Ok(());
        for co in 0..=self.cm.max {
            let cd = &mut self.cm.cd[co];
            if cd.flags & COLMARK != 0 {
                cd.flags &= !COLMARK;
            } else if result.is_ok() && !cd.unused() && cd.flags & PSEUDO == 0 {
                result = self.newarc(nfa, type_, co as Color, from, to);
            }
        }
        debug_assert!(matches!(type_, PLAIN | AHEAD | BEHIND));
        result
    }
}
