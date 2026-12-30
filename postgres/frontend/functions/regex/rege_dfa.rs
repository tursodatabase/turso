//! The DFA that runs a compact NFA: a port of
//! `src/backend/regex/rege_dfa.c`.
//!
//! The DFA is lazy. A state of the DFA is a set of states of the NFA. The
//! sets are made when the text needs them, and they stay in a cache of a
//! fixed size, in which a new set replaces an old one.
//!
//! A place in the text is an index, and `None` is the null pointer of C.
//! `None` is less than any place, as the null pointer is in C.

use super::regc_locale::equal_chrs;
use super::regexec::{Arcp, Dfa, Sset, Vars, LOCKED, NOPROGRESS, NOSS, POSTSTATE, STARTER};
use super::regguts::{
    latype_is_ahead, latype_is_pos, Cnfa, Color, RegResult, CNFA_NOPROGRESS, DUPINF, HASLACONS,
    MATCHALL, PSEUDO, RAINBOW, WHITE,
};
use super::{REG_ASSERT, REG_ETOOBIG, REG_ICASE, REG_NOTBOL, REG_NOTEOL, REG_SMALL};

/// `UBITS`: the bits of a word of a set of states.
const UBITS: usize = u32::BITS as usize;

impl<'a> Vars<'a> {
    /// `longest`: the engine that prefers the longest match.
    ///
    /// The match starts at `start` and ends at or before `stop`. The result
    /// is the end of the match, or `None`. `hitstop` says whether the
    /// engine saw the end of the text.
    pub(super) fn longest(
        &mut self,
        d: &mut Dfa<'a>,
        start: usize,
        stop: usize,
        hitstop: &mut bool,
    ) -> RegResult<Option<usize>> {
        let realstop = if stop == self.stop { stop } else { stop + 1 };
        let cnfa = d.cnfa;
        *hitstop = false;

        // A back reference to a string that is known just matches against
        // that string.
        if let Some(backno) = d.backno {
            assert!(backno < self.pmatch.len());
            if self.pmatch[backno].rm_so >= 0 {
                let cp = self.dfa_backref(d, start, start, stop, false);
                if cp == Some(self.stop) && stop == self.stop {
                    *hitstop = true;
                }
                return Ok(cp);
            }
        }

        // The fast path for an NFA that matches all strings.
        if cnfa.flags & MATCHALL != 0 {
            let nchr = stop - start;
            let maxmatchall = cnfa.maxmatchall as usize;

            if nchr < cnfa.minmatchall as usize {
                return Ok(None);
            }
            if cnfa.maxmatchall == DUPINF {
                if stop == self.stop {
                    *hitstop = true;
                }
            } else {
                if stop == self.stop && nchr <= maxmatchall + 1 {
                    *hitstop = true;
                }
                if nchr > maxmatchall {
                    return Ok(Some(start + maxmatchall));
                }
            }
            return Ok(Some(stop));
        }

        // Initialize.
        let css = self.initialize(d, start)?;
        let mut cp = start;

        // Startup.
        let co = if cp == 0 {
            cnfa.bos[usize::from(self.eflags & REG_NOTBOL == 0)]
        } else {
            self.color(self.string[cp - 1])
        };
        let Some(mut css) = self.miss(d, css, co, cp, start)? else {
            return Ok(None);
        };
        d.ssets[css].lastseen = Some(cp);

        // The main loop over the text.
        while cp < realstop {
            let co = self.color(self.string[cp]);
            let mut ss = d.out(css, co);
            if ss == NOSS {
                match self.miss(d, css, co, cp + 1, start)? {
                    Some(next) => ss = next as u32,
                    None => break,
                }
            }
            cp += 1;
            css = ss as usize;
            d.ssets[css].lastseen = Some(cp);
        }

        // Shutdown.
        if cp == self.stop && stop == self.stop {
            *hitstop = true;
            let co = cnfa.eos[usize::from(self.eflags & REG_NOTEOL == 0)];
            if let Some(ss) = self.miss(d, css, co, cp, start)? {
                // A special case: the match ended at the end of the line.
                if d.ssets[ss].flags & POSTSTATE != 0 {
                    return Ok(Some(cp));
                }
                // To be tidy.
                d.ssets[ss].lastseen = Some(cp);
            }
        }

        // Find the last match, if any.
        let mut post = d.lastpost;
        for ss in &d.ssets {
            if ss.flags & POSTSTATE != 0 && post < ss.lastseen {
                post = ss.lastseen;
            }
        }
        // The set was entered after the character that completed the match.
        Ok(post.map(|post| post - 1))
    }

    /// `shortest`: the engine that prefers the shortest match.
    ///
    /// The match starts at `start` and ends between `min` and `max`. The
    /// result is the end of the match, or `None`. `coldp`, if it is there,
    /// gets the last place at which no progress was made. `hitstop` says
    /// whether the engine saw the end of the text.
    pub(super) fn shortest(
        &mut self,
        d: &mut Dfa<'a>,
        start: usize,
        mut min: usize,
        max: usize,
        mut coldp: Option<&mut Option<usize>>,
        hitstop: &mut bool,
    ) -> RegResult<Option<usize>> {
        let realmin = if min == self.stop { min } else { min + 1 };
        let realmax = if max == self.stop { max } else { max + 1 };
        let cnfa = d.cnfa;

        if let Some(coldp) = coldp.as_deref_mut() {
            *coldp = None;
        }
        *hitstop = false;

        // A back reference to a string that is known just matches against
        // that string.
        if let Some(backno) = d.backno {
            assert!(backno < self.pmatch.len());
            if self.pmatch[backno].rm_so >= 0 {
                let cp = self.dfa_backref(d, start, min, max, true);
                if cp.is_some() {
                    if let Some(coldp) = coldp {
                        *coldp = Some(start);
                    }
                }
                // In no case does the engine see the end of the text.
                return Ok(cp);
            }
        }

        // The fast path for an NFA that matches all strings.
        if cnfa.flags & MATCHALL != 0 {
            let nchr = min - start;

            if cnfa.maxmatchall != DUPINF && nchr > cnfa.maxmatchall as usize {
                return Ok(None);
            }
            if max - start < cnfa.minmatchall as usize {
                return Ok(None);
            }
            if nchr < cnfa.minmatchall as usize {
                min = start + cnfa.minmatchall as usize;
            }
            if let Some(coldp) = coldp {
                *coldp = Some(start);
            }
            // In no case does the engine see the end of the text.
            return Ok(Some(min));
        }

        // Initialize.
        let css = self.initialize(d, start)?;
        let mut cp = start;

        // Startup.
        let co = if cp == 0 {
            cnfa.bos[usize::from(self.eflags & REG_NOTBOL == 0)]
        } else {
            self.color(self.string[cp - 1])
        };
        let Some(mut css) = self.miss(d, css, co, cp, start)? else {
            return Ok(None);
        };
        d.ssets[css].lastseen = Some(cp);
        let mut ss = Some(css);

        // The main loop over the text.
        while cp < realmax {
            let co = self.color(self.string[cp]);
            let mut next = d.out(css, co);
            if next == NOSS {
                match self.miss(d, css, co, cp + 1, start)? {
                    Some(missed) => next = missed as u32,
                    None => {
                        ss = None;
                        break;
                    }
                }
            }
            cp += 1;
            css = next as usize;
            ss = Some(css);
            d.ssets[css].lastseen = Some(cp);
            if d.ssets[css].flags & POSTSTATE != 0 && cp >= realmin {
                break;
            }
        }

        let Some(mut ss) = ss else {
            return Ok(None);
        };

        // Report the last set with no progress, if any.
        if let Some(coldp) = coldp {
            *coldp = Some(self.lastcold(d));
        }

        if d.ssets[ss].flags & POSTSTATE != 0 && cp > min {
            assert!(cp >= realmin);
            cp -= 1;
        } else if cp == self.stop && max == self.stop {
            let co = cnfa.eos[usize::from(self.eflags & REG_NOTEOL == 0)];
            let next = self.miss(d, css, co, cp, start)?;
            // The match can end at the end of the line.
            match next {
                Some(next) if d.ssets[next].flags & POSTSTATE != 0 => ss = next,
                _ => {
                    *hitstop = true;
                    return Ok(None);
                }
            }
        }

        if d.ssets[ss].flags & POSTSTATE == 0 {
            return Ok(None);
        }

        Ok(Some(cp))
    }

    /// `matchuntil`: the incremental engine.
    ///
    /// This is for a search NFA: the expression acts as if `.*` were in
    /// front of it. The result says whether a match starts at the start of
    /// the text and ends at `probe`. A series of calls takes time in
    /// proportion to the text if the probes do not decrease. `lastcss` and
    /// `lastcp` keep the state between calls, and are `None` before the
    /// first one.
    fn matchuntil(
        &mut self,
        d: &mut Dfa<'a>,
        probe: usize,
        lastcss: &mut Option<usize>,
        lastcp: &mut Option<usize>,
    ) -> RegResult<bool> {
        let cnfa = d.cnfa;

        // The fast path for an NFA that matches all strings.
        if cnfa.flags & MATCHALL != 0 {
            if probe < cnfa.minmatchall as usize {
                return Ok(false);
            }
            // The longest match is always infinite: see `makesearch`.
            assert!(cnfa.maxmatchall == DUPINF);
            return Ok(true);
        }

        // Initialize and start, or start again, if necessary.
        let (mut cp, mut css) = match (*lastcp, *lastcss) {
            (Some(cp), css) if cp <= probe => {
                // An earlier call found that no match is possible beyond
                // `lastcp`.
                let Some(css) = css else {
                    return Ok(false);
                };
                (cp, css)
            }
            _ => {
                let cp = 0;
                let css = self.initialize(d, cp)?;
                let co = cnfa.bos[usize::from(self.eflags & REG_NOTBOL == 0)];
                let Some(css) = self.miss(d, css, co, cp, 0)? else {
                    return Ok(false);
                };
                d.ssets[css].lastseen = Some(cp);
                (cp, css)
            }
        };
        let mut ss = Some(css);

        // The main loop over the text.
        while cp < probe {
            let co = self.color(self.string[cp]);
            let mut next = d.out(css, co);
            if next == NOSS {
                match self.miss(d, css, co, cp + 1, 0)? {
                    Some(missed) => next = missed as u32,
                    None => {
                        ss = None;
                        break;
                    }
                }
            }
            cp += 1;
            css = next as usize;
            ss = Some(css);
            d.ssets[css].lastseen = Some(cp);
        }

        *lastcss = ss;
        *lastcp = Some(cp);

        if ss.is_none() {
            // The match is impossible.
            return Ok(false);
        }

        // One more character, or the end of the text, decides the match.
        let next = if cp < self.stop {
            let co = self.color(self.string[cp]);
            match d.out(css, co) {
                NOSS => self.miss(d, css, co, cp + 1, 0)?,
                next => Some(next as usize),
            }
        } else {
            assert!(cp == self.stop);
            let co = cnfa.eos[usize::from(self.eflags & REG_NOTEOL == 0)];
            self.miss(d, css, co, cp, 0)?
        };

        Ok(next.is_some_and(|next| d.ssets[next].flags & POSTSTATE != 0))
    }

    /// `dfa_backref`: the best match length for a back reference to a
    /// string that is known.
    ///
    /// When the string that the back reference refers to is available, this
    /// gives an exact answer with much less work than the NFA of the back
    /// reference node.
    ///
    /// The result is the end of the longest or the shortest valid repeated
    /// match, or `None`.
    ///
    /// This must agree with `cbrdissect`, which has the different task of
    /// checking a match to a given section of the text.
    fn dfa_backref(
        &self,
        d: &Dfa<'a>,
        start: usize,
        min: usize,
        max: usize,
        shortest: bool,
    ) -> Option<usize> {
        let n = d.backno.expect("the DFA of a back reference");
        let backmin = d.backmin as usize;

        // Get the string that the back reference refers to. The caller
        // checked that it is there.
        if self.pmatch[n].rm_so == -1 {
            return None;
        }
        let brstring = self.pmatch[n].rm_so as usize;
        let brlen = (self.pmatch[n].rm_eo - self.pmatch[n].rm_so) as usize;

        // A back reference of length zero is a special case, so that the
        // code below does not divide by zero.
        if brlen == 0 {
            // It matches only a string of length zero, but with any number
            // of repetitions.
            if min == start && d.backmin <= d.backmax {
                return Some(start);
            }
            return None;
        }

        // Convert `min` and `max` to numbers of repetitions of the string.
        let mut minreps = if min <= start {
            0
        } else {
            (min - start - 1) / brlen + 1
        };
        let mut maxreps = (max - start) / brlen;

        // Apply the bounds, then see if a match length is allowed.
        if minreps < backmin {
            minreps = backmin;
        }
        if d.backmax != DUPINF && maxreps > d.backmax as usize {
            maxreps = d.backmax as usize;
        }
        if maxreps < minreps {
            return None;
        }

        // A quick exit if a match of zero repetitions is valid and
        // preferred.
        if shortest && minreps == 0 {
            return Some(start);
        }

        // Compare the contents of the strings.
        let icase = self.g.cflags & REG_ICASE != 0;
        let mut p = start;
        let mut numreps = 0;
        while numreps < maxreps {
            if !equal_chrs(
                &self.string[brstring..brstring + brlen],
                &self.string[p..p + brlen],
                icase,
                self.g.locale,
            ) {
                break;
            }
            p += brlen;
            numreps += 1;
            if shortest && numreps >= minreps {
                break;
            }
        }

        (numreps >= minreps).then_some(p)
    }

    /// `lastcold`: the last place at which no progress was made.
    fn lastcold(&self, d: &Dfa<'a>) -> usize {
        let mut nopr = Some(d.lastnopr.unwrap_or(0));
        for ss in &d.ssets {
            if ss.flags & NOPROGRESS != 0 && nopr < ss.lastseen {
                nopr = ss.lastseen;
            }
        }
        nopr.expect("it starts as a place")
    }

    /// `newdfa`: sets up a fresh DFA for the compact NFA `cnfa`.
    ///
    /// C has the arrays of a small DFA on the stack and allocates those of
    /// a large one whole. Here each array grows when a set of states comes
    /// into use.
    pub(super) fn newdfa(&self, cnfa: &'a Cnfa) -> RegResult<Dfa<'a>> {
        assert!(cnfa.nstates != 0);
        let nss = cnfa.nstates * 2;
        let wordsper = cnfa.nstates.div_ceil(UBITS);
        let ncolors = cnfa.ncolors as usize;

        // C restricts the numbers of states and of colors so that its
        // arrays have no more than INT_MAX members.
        const INT_MAX: usize = i32::MAX as usize;
        if wordsper >= INT_MAX / (nss + 1) || ncolors >= INT_MAX / nss {
            return Err(REG_ETOOBIG);
        }

        Ok(Dfa {
            nssets: if self.eflags & REG_SMALL != 0 { 7 } else { nss },
            nstates: cnfa.nstates,
            ncolors,
            wordsper,
            ssets: Vec::new(),
            statesarea: Vec::new(),
            work: vec![0; wordsper],
            outsarea: Vec::new(),
            incarea: Vec::new(),
            cnfa,
            lastpost: None,
            lastnopr: None,
            search: 0,
            // The caller sets these for a back reference.
            backno: None,
            backmin: 0,
            backmax: 0,
        })
    }

    /// `initialize`: makes the cache entry of the start by hand, or gets
    /// ready with the one that is there. The result is that entry.
    fn initialize(&mut self, d: &mut Dfa<'a>, start: usize) -> RegResult<usize> {
        // Is the entry of an earlier run still there?
        let ss = if !d.ssets.is_empty() && d.ssets[0].flags & STARTER != 0 {
            0
        } else {
            // No, build it.
            let ss = self.getvacant(d, start, start)?;
            let pre = d.cnfa.pre as usize;
            let states = d.states_mut(ss);
            states.fill(0);
            states[pre / UBITS] |= 1 << (pre % UBITS);
            d.ssets[ss].hash = hash(d.states(ss));
            assert!(d.cnfa.pre != d.cnfa.post);
            d.ssets[ss].flags = STARTER | LOCKED | NOPROGRESS;
            ss
        };

        for sset in &mut d.ssets {
            sset.lastseen = None;
        }
        // Perhaps not true, but harmless.
        d.ssets[ss].lastseen = Some(start);
        d.lastpost = None;
        d.lastnopr = None;
        Ok(ss)
    }

    /// `miss`: handles a miss of the cache of sets of states.
    ///
    /// `css` is the current set and `co` the color of the current
    /// character. `cp` is the place after that character, where the
    /// lookaround constraints are tested. `start` has no effect on the
    /// match: `pickss` uses it to choose the cache entry to replace.
    ///
    /// The result is the set after the character, or `None` if no state of
    /// the NFA remains, which is a certain failure of the match.
    fn miss(
        &mut self,
        d: &mut Dfa<'a>,
        css: usize,
        co: Color,
        cp: usize,
        start: usize,
    ) -> RegResult<Option<usize>> {
        let cnfa = d.cnfa;

        // For convenience, the caller can call this when it is no miss.
        let hit = d.out(css, co);
        if hit != NOSS {
            return Ok(Some(hit as usize));
        }

        // Which set of states follows the character of the color `co`?
        // First the PLAIN arcs consume the character. Then the LACON arcs
        // can be crossed after it.
        d.work.fill(0);
        let ispseudocolor = self.g.cmap.cd[co as usize].flags & PSEUDO != 0;
        let mut ispost = false;
        let mut noprogress = true;
        let mut gotstate = false;
        for i in 0..d.nstates {
            if !isbset(d.states(css), i) {
                continue;
            }
            for ca in cnfa.outarcs(i) {
                if ca.co == co || (ca.co == RAINBOW && !ispseudocolor) {
                    bset(&mut d.work, ca.to as usize);
                    gotstate = true;
                    if ca.to == cnfa.post {
                        ispost = true;
                    }
                    if cnfa.stflags[ca.to as usize] & CNFA_NOPROGRESS == 0 {
                        noprogress = false;
                    }
                }
            }
        }
        if !gotstate {
            // The character cannot reach any new state.
            return Ok(None);
        }
        let mut dolacons = cnfa.flags & HASLACONS != 0;
        let mut sawlacons = false;
        // The outer loop makes the transitive closure of the states that
        // LACON arcs reach.
        while dolacons {
            dolacons = false;
            for i in 0..d.nstates {
                if !isbset(&d.work, i) {
                    continue;
                }
                for ca in cnfa.outarcs(i) {
                    if i32::from(ca.co) < cnfa.ncolors {
                        // Not a LACON arc.
                        continue;
                    }
                    if isbset(&d.work, ca.to as usize) {
                        // The arc would change nothing.
                        continue;
                    }
                    // This constraint affects the result.
                    sawlacons = true;
                    if !self.lacon(cnfa, cp, ca.co)? {
                        // The LACON arc cannot be crossed.
                        continue;
                    }
                    bset(&mut d.work, ca.to as usize);
                    dolacons = true;
                    if ca.to == cnfa.post {
                        ispost = true;
                    }
                    if cnfa.stflags[ca.to as usize] & CNFA_NOPROGRESS == 0 {
                        noprogress = false;
                    }
                }
            }
        }
        let h = hash(&d.work);

        // Is this set in the cache already?
        let cached = (0..d.ssets.len()).find(|&p| d.ssets[p].hash == h && d.states(p) == d.work);
        let p = match cached {
            Some(p) => p,
            None => {
                // No: a new cache entry is needed.
                let p = self.getvacant(d, cp, start)?;
                assert!(p != css);
                let wordsper = d.wordsper;
                let (work, statesarea) = (&d.work, &mut d.statesarea);
                statesarea[p * wordsper..(p + 1) * wordsper].copy_from_slice(work);
                d.ssets[p].hash = h;
                d.ssets[p].flags = if ispost { POSTSTATE } else { 0 };
                if noprogress {
                    d.ssets[p].flags |= NOPROGRESS;
                }
                // The caller deals with `lastseen`.
                p
            }
        };

        // Link the new set to the old one, unless a lookaround constraint
        // affected the result. With no link, the next crossing of this arc
        // (the same set and the same color) comes here again, and the
        // constraint is checked again in its new context.
        if !sawlacons {
            let index = css * d.ncolors + co as usize;
            d.outsarea[index] = p as u32;
            d.incarea[index] = d.ssets[p].ins;
            d.ssets[p].ins = Arcp { ss: css as u32, co };
        }
        Ok(Some(p))
    }

    /// `lacon`: checks a lookaround constraint for `miss`. `pcnfa` is the
    /// compact NFA that has the arc, and `co` is the color of the arc.
    fn lacon(&mut self, pcnfa: &Cnfa, cp: usize, co: Color) -> RegResult<bool> {
        // This is recursive, so it could overflow the stack.
        if self.stack_too_deep() {
            return Err(REG_ETOOBIG);
        }

        let n = (i32::from(co) - pcnfa.ncolors) as usize;
        let g = self.g;
        assert!(n > 0 && n < g.lacons.len());
        let sub = &g.lacons[n];
        // `getladfa`: the DFA of the constraint is made once for each
        // execution.
        let mut d = match self.ladfas[n].take() {
            Some(d) => d,
            None => self.newdfa(&sub.cnfa)?,
        };
        let satisfied = if latype_is_ahead(sub.latype) {
            // `longest` did this once, but `shortest` can be much cheaper.
            let mut hitstop = false;
            let end = self.shortest(&mut d, cp, cp, self.stop, None, &mut hitstop)?;
            end.is_some() == latype_is_pos(sub.latype)
        } else {
            // A lookbehind constraint that is tested many times in a text
            // of N characters would do work in proportion to N*N.
            // `matchuntil` keeps the state of the DFA across the calls. It
            // starts again only if the probe point decreases, which is not
            // common. The NFA is a search NFA, so it scans over what is
            // before the match.
            let (mut lastcss, mut lastcp) = (self.lblastcss[n], self.lblastcp[n]);
            let matched = self.matchuntil(&mut d, cp, &mut lastcss, &mut lastcp)?;
            self.lblastcss[n] = lastcss;
            self.lblastcp[n] = lastcp;
            matched == latype_is_pos(sub.latype)
        };
        self.ladfas[n] = Some(d);
        Ok(satisfied)
    }

    /// `getvacant`: a vacant set of states.
    ///
    /// This clears the in arcs and the out arcs of the set. The caller
    /// clears the rest.
    fn getvacant(&mut self, d: &mut Dfa<'a>, cp: usize, start: usize) -> RegResult<usize> {
        let ss = self.pickss(d, cp, start)?;
        assert!(d.ssets[ss].flags & LOCKED == 0);
        let ncolors = d.ncolors;

        // Clear out its in arcs, including those from itself.
        let mut ap = d.ssets[ss].ins;
        while ap.ss != NOSS {
            let index = ap.ss as usize * ncolors + ap.co as usize;
            d.outsarea[index] = NOSS;
            ap = d.incarea[index];
            d.incarea[index].ss = NOSS;
        }
        d.ssets[ss].ins.ss = NOSS;

        // Take it off the in arc chains of the sets that its out arcs
        // reach.
        for i in 0..ncolors {
            let p = d.outsarea[ss * ncolors + i];
            // No out arc goes to the set itself now.
            assert!(p != ss as u32);
            if p == NOSS {
                continue;
            }
            let p = p as usize;
            let own = d.incarea[ss * ncolors + i];
            if d.ssets[p].ins.ss == ss as u32 && d.ssets[p].ins.co as usize == i {
                d.ssets[p].ins = own;
            } else {
                assert!(d.ssets[p].ins.ss != NOSS);
                let mut lastap = d.ssets[p].ins;
                let mut ap = d.ssets[p].ins;
                while ap.ss != NOSS && !(ap.ss == ss as u32 && ap.co as usize == i) {
                    lastap = ap;
                    ap = d.incarea[ap.ss as usize * ncolors + ap.co as usize];
                }
                assert!(ap.ss != NOSS);
                d.incarea[lastap.ss as usize * ncolors + lastap.co as usize] = own;
            }
            d.outsarea[ss * ncolors + i] = NOSS;
            d.incarea[ss * ncolors + i].ss = NOSS;
        }

        // If the set was a success state, remember the place.
        let sset = &d.ssets[ss];
        if sset.flags & POSTSTATE != 0 && d.lastpost < sset.lastseen {
            d.lastpost = sset.lastseen;
        }

        // Likewise for a state with no progress.
        if sset.flags & NOPROGRESS != 0 && d.lastnopr < sset.lastseen {
            d.lastnopr = sset.lastseen;
        }

        Ok(ss)
    }

    /// `pickss`: picks the next set of states to use.
    fn pickss(&mut self, d: &mut Dfa<'a>, cp: usize, start: usize) -> RegResult<usize> {
        // The shortcut for a cache that is not full.
        if d.ssets.len() < d.nssets {
            let ss = d.ssets.len();
            d.ssets.push(Sset {
                hash: 0,
                flags: 0,
                ins: Arcp {
                    ss: NOSS,
                    co: WHITE,
                },
                lastseen: None,
            });
            d.statesarea.resize((ss + 1) * d.wordsper, 0);
            d.outsarea.resize((ss + 1) * d.ncolors, NOSS);
            d.incarea.resize(
                (ss + 1) * d.ncolors,
                Arcp {
                    ss: NOSS,
                    co: WHITE,
                },
            );
            return Ok(ss);
        }

        // Look for the oldest set, or one that is old enough anyway. The
        // oldest third of the sets are expendable.
        let ancient = if cp - start > d.nssets * 2 / 3 {
            cp - d.nssets * 2 / 3
        } else {
            start
        };
        let expendable = |ss: &Sset| ss.lastseen < Some(ancient) && ss.flags & LOCKED == 0;
        let found = (d.search..d.nssets)
            .chain(0..d.search)
            .find(|&ss| expendable(&d.ssets[ss]));
        match found {
            Some(ss) => {
                d.search = ss + 1;
                Ok(ss)
            }
            // Nobody is old enough? Something is really wrong.
            None => Err(REG_ASSERT),
        }
    }
}

impl Dfa<'_> {
    /// The set that the out arc of the color `co` of the set `ss` leads to,
    /// or NOSS.
    #[inline]
    fn out(&self, ss: usize, co: Color) -> u32 {
        self.outsarea[ss * self.ncolors + co as usize]
    }

    /// The states of the NFA that are in the set `ss`, as a bit vector.
    fn states(&self, ss: usize) -> &[u32] {
        &self.statesarea[ss * self.wordsper..(ss + 1) * self.wordsper]
    }

    fn states_mut(&mut self, ss: usize) -> &mut [u32] {
        &mut self.statesarea[ss * self.wordsper..(ss + 1) * self.wordsper]
    }
}

/// `HASH`: the hash code of a bit vector. There are probably better ways,
/// but they cost more.
fn hash(uv: &[u32]) -> u32 {
    uv.iter().fold(0, |h, word| h ^ word)
}

/// `BSET`.
fn bset(uv: &mut [u32], sn: usize) {
    uv[sn / UBITS] |= 1 << (sn % UBITS);
}

/// `ISBSET`.
fn isbset(uv: &[u32], sn: usize) -> bool {
    uv[sn / UBITS] & (1 << (sn % UBITS)) != 0
}
