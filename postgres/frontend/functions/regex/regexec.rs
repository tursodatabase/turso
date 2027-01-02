//! The executor of regular expressions: a port of
//! `src/backend/regex/regexec.c`.
//!
//! A place in the text is an index into the text, where C has a pointer.

use super::regc_locale::equal_chrs;
use super::regguts::{Cnfa, Color, Guts, RegResult, BACKR, DUPINF, NIL, SHORTER};
use super::{
    Chr, RegMatch, RmDetail, REG_ASSERT, REG_ETOOBIG, REG_EXPECT, REG_ICASE, REG_INVARG,
    REG_NOMATCH, REG_NOSUB, REG_OKAY, REG_UBACKREF, REG_UIMPOSSIBLE,
};
use crate::functions::stack_depth::{stack_address, STACK_DEPTH_LIMIT};

/// No set of states: the null pointer of C in a link between sets.
pub(super) const NOSS: u32 = u32::MAX;

/// `struct arcp`: a "pointer" to an out arc of a set of states.
#[derive(Debug, Clone, Copy)]
pub(super) struct Arcp {
    pub(super) ss: u32,
    pub(super) co: Color,
}

// The flags of a set of states.
/// The initial set.
pub(super) const STARTER: u8 = 0o1;
/// The set has the goal state.
pub(super) const POSTSTATE: u8 = 0o2;
/// The set stays in the cache.
pub(super) const LOCKED: u8 = 0o4;
/// The set made no progress.
pub(super) const NOPROGRESS: u8 = 0o10;

/// `struct sset`: a set of states of the NFA, which is a state of the DFA.
/// Its bit vector, its out arcs and its chain links are in the arrays of
/// the [Dfa], at the index of the set.
#[derive(Debug)]
pub(super) struct Sset {
    /// The hash of the bit vector.
    pub(super) hash: u32,
    pub(super) flags: u8,
    /// The chain of the in arcs that point here.
    pub(super) ins: Arcp,
    /// The place of the last arrival here.
    pub(super) lastseen: Option<usize>,
}

/// `struct dfa`: a lazy DFA with its cache of sets of states.
#[derive(Debug)]
pub(super) struct Dfa<'a> {
    /// The size of the cache.
    pub(super) nssets: usize,
    pub(super) nstates: usize,
    /// The length of the vectors of out arcs and of chain links of a set.
    pub(super) ncolors: usize,
    /// The length of the bit vector of a set.
    pub(super) wordsper: usize,
    /// The cache. Its length is the number of entries in use.
    pub(super) ssets: Vec<Sset>,
    /// The bit vectors of the sets.
    pub(super) statesarea: Vec<u32>,
    /// The bit vector under construction.
    pub(super) work: Vec<u32>,
    /// For each set and color, the set that the out arc leads to, or NOSS.
    pub(super) outsarea: Vec<u32>,
    /// For each set and color, the next in arc of the chain that the out
    /// arc is in.
    pub(super) incarea: Vec<Arcp>,
    pub(super) cnfa: &'a Cnfa,
    /// The place of the last success that left the cache.
    pub(super) lastpost: Option<usize>,
    /// The place of the last set with no progress that left the cache.
    pub(super) lastnopr: Option<usize>,
    /// Where the search for a set to replace starts.
    pub(super) search: usize,
    /// For the DFA of a back reference, the subexpression it refers to.
    pub(super) backno: Option<usize>,
    /// The least and the most repetitions of the back reference.
    pub(super) backmin: i32,
    pub(super) backmax: i32,
}

/// `struct vars`: the state of one execution.
pub(super) struct Vars<'a> {
    pub(super) g: &'a Guts,
    pub(super) eflags: i32,
    /// The work area of the matches. Its length is `nmatch` of C.
    pub(super) pmatch: Vec<RegMatch>,
    details: RmDetail,
    /// The text. Its start is the place 0.
    pub(super) string: &'a [Chr],
    search_start: usize,
    /// The place just past the end of the text.
    pub(super) stop: usize,
    /// The DFA of each tree node, made when it is first needed.
    subdfas: Vec<Option<Dfa<'a>>>,
    /// The DFA of each lookaround constraint.
    pub(super) ladfas: Vec<Option<Dfa<'a>>>,
    /// For each lookbehind constraint, where `matchuntil` goes on.
    pub(super) lblastcss: Vec<Option<usize>>,
    pub(super) lblastcp: Vec<Option<usize>>,
    /// The address of the stack when the execution started.
    stack_base: usize,
}

/// `pg_regexec`: matches a compiled expression against a text.
pub(super) fn pg_regexec(
    g: &Guts,
    string: &[Chr],
    search_start: usize,
    details: Option<&mut RmDetail>,
    pmatch: &mut [RegMatch],
    flags: i32,
) -> i32 {
    // Sanity checks.
    if search_start > string.len() {
        return REG_NOMATCH;
    }
    if g.cflags & REG_EXPECT != 0 && details.is_none() {
        return REG_INVARG;
    }
    if g.info & REG_UIMPOSSIBLE != 0 {
        return REG_NOMATCH;
    }
    let backref = g.info & REG_UBACKREF != 0;

    // The entries of the caller that the expression does not fill are -1.
    // The entry 0 changes only when there is a match.
    for m in pmatch.iter_mut().skip(1) {
        *m = RegMatch::UNSET;
    }
    // With back references the work area has all subexpressions, even if
    // the caller wants fewer. Otherwise the entries beyond the
    // subexpressions are of no use.
    let nmatch = if backref && pmatch.len() <= g.nsub {
        g.nsub + 1
    } else {
        pmatch.len().min(g.nsub + 1)
    };
    let work = vec![RegMatch::UNSET; nmatch];

    let nlacons = g.lacons.len();
    let mut v = Vars {
        g,
        eflags: flags,
        pmatch: work,
        details: details.as_deref().copied().unwrap_or(RmDetail {
            rm_extend: RegMatch::UNSET,
        }),
        string,
        search_start,
        stop: string.len(),
        subdfas: (0..g.ntree).map(|_| None).collect(),
        ladfas: (0..nlacons).map(|_| None).collect(),
        lblastcss: vec![None; nlacons],
        lblastcp: vec![None; nlacons],
        stack_base: stack_address(),
    };

    // Do it.
    let result = if backref { v.cfind() } else { v.find() };
    if let Some(details) = details {
        *details = v.details;
    }
    match result {
        Ok(true) => {
            // Fill the match vector of the caller.
            let n = pmatch.len().min(v.pmatch.len());
            pmatch[..n].copy_from_slice(&v.pmatch[..n]);
            if g.cflags & REG_NOSUB != 0 {
                // Do not show the caller results of subexpressions, which
                // can be partial.
                for m in pmatch.iter_mut().skip(1) {
                    *m = RegMatch::UNSET;
                }
            }
            REG_OKAY
        }
        Ok(false) => REG_NOMATCH,
        Err(error) => error,
    }
}

impl<'a> Vars<'a> {
    /// `GETCOLOR`: the color of a character of the text.
    #[inline]
    pub(super) fn color(&self, c: Chr) -> Color {
        self.g.cmap.getcolor(c, self.g.locale)
    }

    /// `STACK_TOO_DEEP`: whether the recursion must stop.
    pub(super) fn stack_too_deep(&self) -> bool {
        self.stack_base.abs_diff(stack_address()) > STACK_DEPTH_LIMIT
    }

    /// Runs `f` with the DFA of the tree node `t`.
    ///
    /// `getsubdfa`: the DFA is made once for each execution. For a back
    /// reference node it knows what the node refers to.
    fn with_subdfa<R>(
        &mut self,
        t: usize,
        f: impl FnOnce(&mut Self, &mut Dfa<'a>) -> RegResult<R>,
    ) -> RegResult<R> {
        let mut d = match self.subdfas[t].take() {
            Some(d) => d,
            None => {
                let g = self.g;
                let node = &g.tree[t];
                let mut d = self.newdfa(&node.cnfa)?;
                if node.op == b'b' {
                    d.backno = Some(node.backno);
                    d.backmin = node.min;
                    d.backmax = node.max;
                }
                d
            }
        };
        let result = f(self, &mut d);
        self.subdfas[t] = Some(d);
        result
    }

    /// `longest` with the DFA of the tree node `t`.
    fn sub_longest(&mut self, t: usize, start: usize, stop: usize) -> RegResult<Option<usize>> {
        self.with_subdfa(t, |v, d| v.longest(d, start, stop, &mut false))
    }

    /// `shortest` with the DFA of the tree node `t`.
    fn sub_shortest(
        &mut self,
        t: usize,
        start: usize,
        min: usize,
        max: usize,
    ) -> RegResult<Option<usize>> {
        self.with_subdfa(t, |v, d| v.shortest(d, start, min, max, None, &mut false))
    }

    /// What REG_EXPECT reports: where a longer text could start a match.
    fn set_details(&mut self, cold: Option<usize>) {
        if self.g.cflags & REG_EXPECT != 0 {
            self.details.rm_extend.rm_so = cold.unwrap_or(self.stop) as isize;
            // The end is not known.
            self.details.rm_extend.rm_eo = self.stop as isize;
        }
    }

    /// `find`: finds a match for the main NFA, in the case with no
    /// complications. The result says whether there is a match.
    fn find(&mut self) -> RegResult<bool> {
        let g = self.g;
        let root = &g.tree[Guts::ROOT as usize];
        let shorter = root.flags & SHORTER != 0;

        // First, a shot with the search expression.
        let mut s = self.newdfa(&g.search)?;
        let mut cold = None;
        let close = self.shortest(
            &mut s,
            self.search_start,
            self.search_start,
            self.stop,
            Some(&mut cold),
            &mut false,
        )?;
        drop(s);
        self.set_details(cold);
        let Some(close) = close else {
            // Not found.
            return Ok(false);
        };
        if self.pmatch.is_empty() {
            // Found, and the exact place is not needed.
            return Ok(true);
        }

        // Find the starting point and the match. `open` and `close` are
        // the ends of the range of possible starts.
        let open = cold.expect("a search that matches has a cold start");
        let mut cold = None;
        let mut d = self.newdfa(&root.cnfa)?;
        let mut found = None;
        for begin in open..=close {
            let mut hitend = false;
            let end = if shorter {
                self.shortest(&mut d, begin, begin, self.stop, None, &mut hitend)?
            } else {
                self.longest(&mut d, begin, self.stop, &mut hitend)?
            };
            if hitend && cold.is_none() {
                cold = Some(begin);
            }
            if let Some(end) = end {
                found = Some((begin, end));
                break;
            }
        }
        drop(d);
        // The search expression succeeded, so the loop does too.
        let Some((begin, end)) = found else {
            return Err(REG_ASSERT);
        };

        // And pin down the details.
        self.pmatch[0] = RegMatch {
            rm_so: begin as isize,
            rm_eo: end as isize,
        };
        self.set_details(cold);
        if self.pmatch.len() == 1 {
            // No need for the matches of subexpressions.
            return Ok(true);
        }

        // Find the matches of subexpressions.
        self.cdissect(Guts::ROOT as usize, begin, end)
    }

    /// `cfind`: finds a match for the main NFA, with complications.
    fn cfind(&mut self) -> RegResult<bool> {
        let g = self.g;
        let mut s = self.newdfa(&g.search)?;
        let mut d = self.newdfa(&g.tree[Guts::ROOT as usize].cnfa)?;

        let mut cold = None;
        let result = self.cfindloop(&mut d, &mut s, &mut cold)?;
        self.set_details(cold);
        Ok(result)
    }

    /// `cfindloop`: the heart of `cfind`. `coldp` gets the cold start.
    fn cfindloop(
        &mut self,
        d: &mut Dfa<'a>,
        s: &mut Dfa<'a>,
        coldp: &mut Option<usize>,
    ) -> RegResult<bool> {
        let root = Guts::ROOT as usize;
        let shorter = self.g.tree[root].flags & SHORTER != 0;
        let mut cold = None;
        let mut close = self.search_start;
        loop {
            // Search with the search expression for a range of matches at
            // or beyond `close`.
            let Some(found) =
                self.shortest(s, close, close, self.stop, Some(&mut cold), &mut false)?
            else {
                // No more possible match anywhere.
                break;
            };
            close = found;
            let open = cold.expect("a search that matches has a cold start");
            cold = None;
            // Search for matches that start between `open` and `close`.
            for begin in open..=close {
                let mut estart = begin;
                let mut estop = self.stop;
                loop {
                    // Here the detailed expression of the top node runs.
                    let mut hitend = false;
                    let end = if shorter {
                        self.shortest(d, begin, estart, estop, None, &mut hitend)?
                    } else {
                        self.longest(d, begin, estop, &mut hitend)?
                    };
                    if hitend && cold.is_none() {
                        cold = Some(begin);
                    }
                    let Some(end) = end else {
                        // No match with this start: try the next one.
                        break;
                    };
                    // Dissect the possible match to see if it really
                    // matches.
                    if self.cdissect(root, begin, end)? {
                        if !self.pmatch.is_empty() {
                            self.pmatch[0] = RegMatch {
                                rm_so: begin as isize,
                                rm_eo: end as isize,
                            };
                        }
                        *coldp = cold;
                        return Ok(true);
                    }
                    // Try the next longer or shorter match with the same
                    // start.
                    if shorter {
                        if end == estop {
                            break;
                        }
                        estart = end + 1;
                    } else {
                        if end == begin {
                            break;
                        }
                        estop = end - 1;
                    }
                }
            }

            // No match starts at or before `close`, so consider matches
            // beyond it, with a fresh search for a new range.
            close += 1;
            if close >= self.stop {
                break;
            }
        }

        *coldp = cold;
        Ok(false)
    }

    /// `zaptreesubs`: sets the subexpressions of a subtree to "no match".
    fn zaptreesubs(&mut self, t: usize) {
        let g = self.g;
        let n = g.tree[t].capno;
        if n > 0 && n < self.pmatch.len() {
            self.pmatch[n] = RegMatch::UNSET;
        }

        let mut t2 = g.tree[t].child;
        while t2 != NIL {
            self.zaptreesubs(t2 as usize);
            t2 = g.tree[t2 as usize].sibling;
        }
    }

    /// `cdissect`: checks the back references and finds the matches of the
    /// subexpressions.
    ///
    /// The proposed match of the node `t` runs from `begin` to `end`. The
    /// caller ran the DFA of the node and found that the substring
    /// satisfies it. The result says whether the substring matches.
    ///
    /// A match saves the places of the capturing subexpressions in
    /// `pmatch`. The rules:
    /// 1. Before the first call, all match data is clear.
    /// 2. Before a recursive call, the match data of that subtree is clear.
    /// 3. On a match, each level has saved its places.
    /// 4. On no match, each level has cleared its places again.
    /// 5. When a level abandons a successful submatch, it clears the places
    ///    of that subtree before any new DFA match or call for that subtree
    ///    or a subtree to its right, which can have a back reference into
    ///    the abandoned match.
    fn cdissect(&mut self, t: usize, begin: usize, end: usize) -> RegResult<bool> {
        // This is recursive, so it could overflow the stack.
        if self.stack_too_deep() {
            return Err(REG_ETOOBIG);
        }

        let g = self.g;
        let node = &g.tree[t];
        let matched = match node.op {
            // A terminal node: no action, the parent did the work.
            b'=' => true,
            b'b' => self.cbrdissect(t, begin, end),
            b'.' => {
                // A child that prefers the shortest match needs the
                // reverse scan.
                if g.tree[node.child as usize].flags & SHORTER != 0 {
                    self.crevcondissect(t, begin, end)?
                } else {
                    self.ccondissect(t, begin, end)?
                }
            }
            b'|' => self.caltdissect(t, begin, end)?,
            b'*' => {
                if g.tree[node.child as usize].flags & SHORTER != 0 {
                    self.creviterdissect(t, begin, end)?
                } else {
                    self.citerdissect(t, begin, end)?
                }
            }
            // A capture node that does nothing else.
            b'(' => self.cdissect(node.child as usize, begin, end)?,
            _ => return Err(REG_ASSERT),
        };

        // A match fails only when back references lurk below.
        assert!(matched || node.flags & BACKR != 0);

        // `subset`: a capturing node saves the place of its match.
        if matched && node.capno > 0 && node.capno < self.pmatch.len() {
            self.pmatch[node.capno] = RegMatch {
                rm_so: begin as isize,
                rm_eo: end as isize,
            };
        }

        Ok(matched)
    }

    /// Tries the midpoint `mid` of a concatenation node: the right child
    /// must match the rest, and both children must dissect.
    fn try_midpoint(
        &mut self,
        left: usize,
        right: usize,
        begin: usize,
        mid: usize,
        end: usize,
    ) -> RegResult<bool> {
        if self.sub_longest(right, mid, end)? != Some(end) {
            return Ok(false);
        }
        if !self.cdissect(left, begin, mid)? {
            return Ok(false);
        }
        if self.cdissect(right, mid, end)? {
            return Ok(true);
        }
        // Reset the matches of the left child. The right child did so
        // itself.
        self.zaptreesubs(left);
        Ok(false)
    }

    /// `ccondissect`: dissects the match of a concatenation node.
    fn ccondissect(&mut self, t: usize, begin: usize, end: usize) -> RegResult<bool> {
        let g = self.g;
        let left = g.tree[t].child as usize;
        let right = g.tree[left].sibling as usize;
        assert!(g.tree[right].sibling == NIL);

        // Pick a tentative midpoint.
        let Some(mut mid) = self.sub_longest(left, begin, end)? else {
            return Ok(false);
        };

        // Iterate until satisfaction or failure.
        loop {
            if self.try_midpoint(left, right, begin, mid, end)? {
                return Ok(true);
            }

            // That midpoint did not work: find a new one.
            if mid == begin {
                // All possibilities are exhausted.
                return Ok(false);
            }
            match self.sub_longest(left, begin, mid - 1)? {
                Some(next) => mid = next,
                None => return Ok(false),
            }
        }
    }

    /// `crevcondissect`: dissects the match of a concatenation node,
    /// shortest first.
    fn crevcondissect(&mut self, t: usize, begin: usize, end: usize) -> RegResult<bool> {
        let g = self.g;
        let left = g.tree[t].child as usize;
        let right = g.tree[left].sibling as usize;
        assert!(g.tree[right].sibling == NIL);

        // Pick a tentative midpoint.
        let Some(mut mid) = self.sub_shortest(left, begin, begin, end)? else {
            return Ok(false);
        };

        // Iterate until satisfaction or failure.
        loop {
            if self.try_midpoint(left, right, begin, mid, end)? {
                return Ok(true);
            }

            // That midpoint did not work: find a new one.
            if mid == end {
                // All possibilities are exhausted.
                return Ok(false);
            }
            match self.sub_shortest(left, begin, mid + 1, end)? {
                Some(next) => mid = next,
                None => return Ok(false),
            }
        }
    }

    /// `cbrdissect`: dissects the match of a back reference node.
    ///
    /// `dfa_backref` has perhaps verified the match already, but that is
    /// not sure, so this checks it.
    fn cbrdissect(&self, t: usize, begin: usize, end: usize) -> bool {
        let node = &self.g.tree[t];
        let n = node.backno;
        let (min, max) = (node.min, node.max);
        assert!(n < self.pmatch.len());

        // Get the string that the back reference refers to.
        if self.pmatch[n].rm_so == -1 {
            return false;
        }
        let brstring = self.pmatch[n].rm_so as usize;
        let brlen = (self.pmatch[n].rm_eo - self.pmatch[n].rm_so) as usize;

        // The special cases for strings of length zero.
        if brlen == 0 {
            // It matches only a target of length zero, but with any number
            // of repetitions.
            return begin == end && min <= max;
        }
        if begin == end {
            // It matches only if zero repetitions are okay.
            return min == 0;
        }

        // The target length must be an allowed number of repetitions of
        // the string.
        let tlen = end - begin;
        if tlen % brlen != 0 {
            return false;
        }
        let numreps = tlen / brlen;
        if numreps < min as usize || (numreps > max as usize && max != DUPINF) {
            return false;
        }

        // Compare the contents of the strings.
        let icase = self.g.cflags & REG_ICASE != 0;
        let referent = &self.string[brstring..brstring + brlen];
        self.string[begin..end]
            .chunks(brlen)
            .all(|chunk| equal_chrs(referent, chunk, icase, self.g.locale))
    }

    /// `caltdissect`: dissects the match of an alternation node.
    fn caltdissect(&mut self, t: usize, begin: usize, end: usize) -> RegResult<bool> {
        let g = self.g;
        let mut t = g.tree[t].child;
        while t != NIL {
            let alternative = t as usize;
            if self.sub_longest(alternative, begin, end)? == Some(end)
                && self.cdissect(alternative, begin, end)?
            {
                return Ok(true);
            }
            t = g.tree[alternative].sibling;
        }
        Ok(false)
    }

    /// The number of submatches that the dissection of an iteration node
    /// considers: at least `min_matches`, and otherwise the lesser of the
    /// length of the target and the bound of the node.
    fn max_matches(&self, t: usize, begin: usize, end: usize, min_matches: usize) -> usize {
        let max = self.g.tree[t].max;
        let mut max_matches = end - begin;
        if max != DUPINF && max_matches > max as usize {
            max_matches = max as usize;
        }
        max_matches.max(min_matches)
    }

    /// Verifies the submatches `nverified + 1` to `k` of an iteration node
    /// by recursion. The result is the first submatch that fails, or
    /// `None`. `nverified` is updated.
    fn verify_iterations(
        &mut self,
        child: usize,
        endpts: &[usize],
        nverified: &mut usize,
        k: usize,
    ) -> RegResult<Option<usize>> {
        for i in *nverified + 1..=k {
            // Zap the match data of an iteration that is not the last.
            self.zaptreesubs(child);
            if !self.cdissect(child, endpts[i - 1], endpts[i])? {
                return Ok(Some(i));
            }
            *nverified = i;
        }
        Ok(None)
    }

    /// `citerdissect`: dissects the match of an iteration node.
    fn citerdissect(&mut self, t: usize, begin: usize, end: usize) -> RegResult<bool> {
        let node = &self.g.tree[t];
        let child = node.child as usize;
        assert!(begin <= end);

        // For the moment, assume that the least number of matches is 1. If
        // zero matches are allowed and the target is empty, the node can
        // match whatever its contents are. But one match is preferred, so
        // that capturing parentheses get set. (An example is `()*\1`,
        // which this code has always allowed to succeed.) So the case of
        // zero matches is at the bottom, after every other way failed.
        let min_matches = node.min.max(1) as usize;

        // The work space has the end of each submatch. Normally only
        // submatches that are not empty count, so there are at most
        // `end - begin` of them. If the minimum is larger than that, empty
        // submatches count too. `endpts[0]` is `begin`.
        let max_matches = self.max_matches(t, begin, end, min_matches);
        let mut endpts = vec![begin; max_matches + 1];

        // The strategy: first find a set of ends that the DFA of the child
        // accepts, and then dissect each submatch to confirm it. If a
        // check fails, backtrack that submatch and try again. A submatch
        // that was verified and whose ends did not move is not checked
        // again: `nverified` is how many submatches are known to be okay.
        let mut nverified = 0;
        let mut k = 1;
        let mut limit = end;

        // Iterate until satisfaction or failure.
        'outer: while k > 0 {
            'attempt: {
                // Try to find an end for the submatch `k`.
                let Some(endpt) = self.sub_longest(child, endpts[k - 1], limit)? else {
                    // No match is possible: see if the submatch before can
                    // be shorter.
                    k -= 1;
                    break 'attempt;
                };
                endpts[k] = endpt;

                // The submatch `k` is not verified any more.
                if nverified >= k {
                    nverified = k - 1;
                }

                if endpt != end {
                    // The end is not reached: try another iteration if it
                    // is allowed.
                    if k >= max_matches {
                        // An earlier match must be shorter.
                        k -= 1;
                        break 'attempt;
                    }

                    // Reject an empty match unless the minimum needs it.
                    if endpt == endpts[k - 1] && (k >= min_matches || min_matches - k < end - endpt)
                    {
                        break 'attempt;
                    }

                    k += 1;
                    limit = end;
                    continue 'outer;
                }

                // The string divides into `k` submatches as far as the DFA
                // of the child can tell. If `k` is an allowed number of
                // matches, start the slow part: verify each submatch.
                if k < min_matches {
                    break 'attempt;
                }

                match self.verify_iterations(child, &endpts, &mut nverified, k)? {
                    None => return Ok(true),
                    // That submatch failed to verify, so backtrack it.
                    Some(i) => k = i,
                }
            }

            // Backtrack: consider shorter versions of the submatch `k`.
            // An empty match is asked for only if it is necessary.
            while k > 0 {
                let prev_end = endpts[k - 1];
                if endpts[k] > prev_end {
                    limit = endpts[k] - 1;
                    if limit > prev_end || (k < min_matches && min_matches - k >= end - prev_end) {
                        // Go on with the outer loop.
                        break;
                    }
                }
                // The submatch `k` cannot be shorter: consider the one
                // before.
                k -= 1;
            }
        }

        // All possibilities are exhausted. Now zero repetitions can match
        // an empty string.
        Ok(node.min == 0 && begin == end)
    }

    /// `creviterdissect`: dissects the match of an iteration node,
    /// shortest first.
    fn creviterdissect(&mut self, t: usize, begin: usize, end: usize) -> RegResult<bool> {
        let node = &self.g.tree[t];
        let child = node.child as usize;
        assert!(begin <= end);

        // If zero matches are allowed and the target is empty, that is a
        // match. If the target is not empty, zero matches cannot work, so
        // the minimum is 1.
        if node.min <= 0 && begin == end {
            return Ok(true);
        }
        let min_matches = node.min.max(1) as usize;

        // See `citerdissect` for the work space and the strategy.
        let max_matches = self.max_matches(t, begin, end, min_matches);
        let mut endpts = vec![begin; max_matches + 1];

        let mut nverified = 0;
        let mut k = 1;
        let mut limit = begin;

        // Iterate until satisfaction or failure.
        'outer: while k > 0 {
            'attempt: {
                // No empty match unless the minimum needs it.
                if limit == endpts[k - 1]
                    && limit != end
                    && (k >= min_matches || min_matches - k < end - limit)
                {
                    limit += 1;
                }

                // The last allowed submatch must reach the end.
                if k >= max_matches {
                    limit = end;
                }

                // Try to find an end for the submatch `k`.
                let Some(endpt) = self.sub_shortest(child, endpts[k - 1], limit, end)? else {
                    // No match is possible: see if the submatch before can
                    // be longer.
                    k -= 1;
                    break 'attempt;
                };
                endpts[k] = endpt;

                // The submatch `k` is not verified any more.
                if nverified >= k {
                    nverified = k - 1;
                }

                if endpt != end {
                    // The end is not reached: try another iteration if it
                    // is allowed.
                    if k >= max_matches {
                        // An earlier match must be longer.
                        k -= 1;
                        break 'attempt;
                    }

                    k += 1;
                    limit = endpts[k - 1];
                    continue 'outer;
                }

                // The string divides into `k` submatches as far as the DFA
                // of the child can tell. If `k` is an allowed number of
                // matches, start the slow part: verify each submatch.
                if k < min_matches {
                    break 'attempt;
                }

                match self.verify_iterations(child, &endpts, &mut nverified, k)? {
                    None => return Ok(true),
                    // That submatch failed to verify, so backtrack it.
                    Some(i) => k = i,
                }
            }

            // Backtrack: consider longer versions of the submatch `k`.
            while k > 0 {
                if endpts[k] < end {
                    limit = endpts[k] + 1;
                    // Go on with the outer loop.
                    break;
                }
                // The submatch `k` cannot be longer: consider the one
                // before.
                k -= 1;
            }
        }

        // All possibilities are exhausted.
        Ok(false)
    }
}
