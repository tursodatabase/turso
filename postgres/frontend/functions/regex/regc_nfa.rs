//! The NFA of an expression, its optimization and its compact form: a port
//! of `src/backend/regex/regc_nfa.c`.
//!
//! One of the more delicate parts of this is making sure that an arc is
//! never in a color chain when its color changes or when it is freed.
//!
//! All the NFAs of one compilation keep their states and arcs in the two
//! vectors of [Vars]. C allocates them in batches for each NFA, and counts
//! the batches against `REG_MAX_COMPILE_SPACE`. Each [Nfa] counts the
//! batches that C would allocate, so that the same expressions are too
//! complex.
//!
//! C walks an NFA with recursive functions (`deltraverse`, `duptraverse`,
//! `removetraverse`, `cleartraverse`, `markreachable`, `markcanreach`,
//! `emptyreachable`, `findconstraintloop`), whose depth is the length of a
//! path of the NFA, and fails with `REG_ETOOBIG` when the stack is too
//! deep. The ports of these functions keep their frames in a vector, and
//! fail at the depth [Vars::traverse_limit].

use super::regcomp::{Vars, AHEAD, BEHIND, CANTMATCH, EMPTY, LACON, PLAIN};
use super::regguts::{
    Arc, ArcId, Carc, Cnfa, Color, Nfa, NfaId, RegResult, State, StateId, CNFA_NOPROGRESS,
    COLORLESS, DUPINF, FREESTATE, HASCANTMATCH, HASLACONS, MATCHALL, MAX_COLOR, NIL, PSEUDO,
    RAINBOW,
};
use super::{REG_ASSERT, REG_ECOLORS, REG_ETOOBIG, REG_UEMPTYMATCH, REG_UIMPOSSIBLE};

// The sizes of the structures of C on a 64-bit machine. They only count
// against [REG_MAX_COMPILE_SPACE].
const SIZEOF_STATE: usize = 56;
const SIZEOF_ARC: usize = 72;
const BATCH_HEADER: usize = 16;
/// The first batch of states has this many states. Each later batch has
/// twice as many as the batch before it, up to [MAXSBSIZE].
const FIRSTSBSIZE: usize = 32;
const MAXSBSIZE: usize = 1024;
const FIRSTABSIZE: usize = 64;
const MAXABSIZE: usize = 1024;

/// `REG_MAX_COMPILE_SPACE`: the limit on the space of the states and arcs
/// of one compilation.
const REG_MAX_COMPILE_SPACE: usize = 500000 * (SIZEOF_STATE + 4 * SIZEOF_ARC);

/// The depth at which a traversal of the NFA of the whole expression fails
/// with `REG_ETOOBIG`.
///
/// PostgreSQL fails when its stack is deeper than `max_stack_depth`. With
/// the default of 2MB, PostgreSQL 18 compiles a literal of 32654
/// characters, `(a...)` with 32651 characters `a` and `(?:a...)` with
/// 32650, and not one character more. In each case the longest path of
/// the NFA has 32659 states. This depth gives the same lengths.
const MAX_TRAVERSE_DEPTH: usize = 32659;

// The results of `combine`.
/// The constraint destroys the arc.
const INCOMPATIBLE: i32 = 1;
/// The arc satisfies the constraint.
const SATISFIED: i32 = 2;
/// The two are compatible, but the constraint is not satisfied yet.
const COMPATIBLE: i32 = 3;
/// The color of the constraint replaces the color of the arc.
const REPLACEARC: i32 = 4;

/// `COLORED`: whether the arc belongs in a color chain. An arc of the
/// color RAINBOW is in no chain.
fn colored(a: &Arc) -> bool {
    a.co >= 0 && matches!(a.type_, PLAIN | AHEAD | BEHIND)
}

/// `isconstraintarc`.
fn isconstraintarc(a: &Arc) -> bool {
    matches!(a.type_, b'^' | b'$' | BEHIND | AHEAD | LACON)
}

/// `BULK_ARC_OP_USE_SORT`: whether an operation on many arcs sorts and
/// merges the arc lists. With few source arcs the sort of the destination
/// list costs more than it saves.
fn bulk_arc_op_use_sort(nsrcarcs: i32, ndestarcs: i32) -> bool {
    nsrcarcs >= 4 && (nsrcarcs > 32 || ndestarcs > 32)
}

/// `findarc`: an out arc of the state `s` with the type `type_` and the
/// color `co`, or NIL.
pub(super) fn findarc(states: &[State], arcs: &[Arc], s: StateId, type_: u8, co: Color) -> ArcId {
    let mut a = states[s as usize].outs;
    while a != NIL {
        let arc = &arcs[a as usize];
        if arc.type_ == type_ && arc.co == co {
            return a;
        }
        a = arc.outchain;
    }
    NIL
}

impl Vars<'_> {
    fn st(&self, s: StateId) -> &State {
        &self.states[s as usize]
    }

    fn st_mut(&mut self, s: StateId) -> &mut State {
        &mut self.states[s as usize]
    }

    fn ar(&self, a: ArcId) -> &Arc {
        &self.arcs[a as usize]
    }

    fn ar_mut(&mut self, a: ArcId) -> &mut Arc {
        &mut self.arcs[a as usize]
    }

    /// The depth at which a traversal of the NFA `nfa` fails.
    ///
    /// In PostgreSQL the NFA of a tree node or of a lookaround constraint
    /// has one more function on the stack (`nfanode`) than the NFA of the
    /// whole expression, and its traversals fail one level earlier:
    /// PostgreSQL 18 compiles `(?=a...)x` with 32653 characters `a`, a path
    /// of 32658 states, and not one more. A traversal that runs while the
    /// parser recurses has less stack than that in PostgreSQL, and has
    /// the same limit here.
    fn traverse_limit(&self, nfa: NfaId) -> usize {
        if self.nfas[nfa].has_parent {
            MAX_TRAVERSE_DEPTH - 1
        } else {
            MAX_TRAVERSE_DEPTH
        }
    }

    /// `newnfa`: sets up an NFA.
    pub(super) fn newnfa(&mut self, has_parent: bool) -> RegResult<NfaId> {
        let nfa = self.nfas.len();
        self.nfas.push(Nfa {
            pre: NIL,
            init: NIL,
            final_: NIL,
            post: NIL,
            nstates: 0,
            states: NIL,
            slast: NIL,
            freestates: NIL,
            freearcs: NIL,
            lastsb: 0,
            lastsbused: 0,
            lastab: 0,
            lastabused: 0,
            space: 0,
            bos: [COLORLESS; 2],
            eos: [COLORLESS; 2],
            flags: 0,
            minmatchall: -1,
            maxmatchall: -1,
            has_parent,
        });

        let result = self.newnfa_states(nfa);
        if result.is_err() {
            self.freenfa(nfa);
        }
        result.map(|()| nfa)
    }

    /// The part of `newnfa` that can fail.
    fn newnfa_states(&mut self, nfa: NfaId) -> RegResult<()> {
        // The post state has the number 0, and the pre state the number 1.
        let post = self.newfstate(nfa, b'@')?;
        self.nfas[nfa].post = post;
        let pre = self.newfstate(nfa, b'>')?;
        self.nfas[nfa].pre = pre;
        // This state can become invalid later.
        let init = self.newstate(nfa)?;
        self.nfas[nfa].init = init;
        let final_ = self.newstate(nfa)?;
        self.nfas[nfa].final_ = final_;

        self.rainbow(nfa, PLAIN, COLORLESS, pre, init)?;
        self.newarc(nfa, b'^', 1, pre, init)?;
        self.newarc(nfa, b'^', 0, pre, init)?;
        self.rainbow(nfa, PLAIN, COLORLESS, final_, post)?;
        self.newarc(nfa, b'$', 1, final_, post)?;
        self.newarc(nfa, b'$', 0, final_, post)?;
        Ok(())
    }

    /// `freenfa`: frees an NFA. Its states and arcs go back to the pools.
    pub(super) fn freenfa(&mut self, nfa: NfaId) {
        self.spaceused -= self.nfas[nfa].space;
        self.nfas[nfa].space = 0;

        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let mut a = self.st(s).outs;
            while a != NIL {
                self.pool_arcs.push(a);
                a = self.ar(a).outchain;
            }
            self.pool_states.push(s);
            s = self.st(s).next;
        }
        let mut s = self.nfas[nfa].freestates;
        while s != NIL {
            self.pool_states.push(s);
            s = self.st(s).next;
        }
        let mut a = self.nfas[nfa].freearcs;
        while a != NIL {
            self.pool_arcs.push(a);
            a = self.ar(a).outchain;
        }

        let n = &mut self.nfas[nfa];
        n.states = NIL;
        n.slast = NIL;
        n.freestates = NIL;
        n.freearcs = NIL;
        n.lastsb = 0;
        n.lastab = 0;
        n.nstates = -1;
    }

    /// `newstate`: a new state of an NFA, with the flag zero.
    pub(super) fn newstate(&mut self, nfa: NfaId) -> RegResult<StateId> {
        let n = &mut self.nfas[nfa];
        let s;
        if n.freestates != NIL {
            // Recycle a state of the free list.
            s = n.freestates;
            n.freestates = self.states[s as usize].next;
        } else {
            if n.lastsb != 0 && n.lastsbused < n.lastsb {
                // The last batch of states has a state left.
                n.lastsbused += 1;
            } else {
                // C allocates a new batch of states here.
                if self.spaceused >= REG_MAX_COMPILE_SPACE {
                    return Err(REG_ETOOBIG);
                }
                let nstates = if n.lastsb != 0 {
                    (n.lastsb * 2).min(MAXSBSIZE)
                } else {
                    FIRSTSBSIZE
                };
                let size = nstates * SIZEOF_STATE + BATCH_HEADER;
                self.spaceused += size;
                n.space += size;
                n.lastsb = nstates;
                n.lastsbused = 1;
            }
            s = match self.pool_states.pop() {
                Some(s) => s,
                None => {
                    self.states.push(State {
                        no: FREESTATE,
                        flag: 0,
                        nins: 0,
                        nouts: 0,
                        ins: NIL,
                        outs: NIL,
                        tmp: NIL,
                        next: NIL,
                        prev: NIL,
                    });
                    (self.states.len() - 1) as StateId
                }
            };
        }

        let n = &mut self.nfas[nfa];
        assert!(n.nstates >= 0);
        let no = n.nstates;
        n.nstates += 1;
        if n.states == NIL {
            n.states = s;
        }
        let slast = n.slast;
        n.slast = s;
        if slast != NIL {
            assert!(self.states[slast as usize].next == NIL);
            self.states[slast as usize].next = s;
        }
        self.states[s as usize] = State {
            no,
            flag: 0,
            nins: 0,
            nouts: 0,
            ins: NIL,
            outs: NIL,
            tmp: NIL,
            next: NIL,
            prev: slast,
        };
        Ok(s)
    }

    /// `newfstate`: a new state of an NFA, with the flag `flag`.
    fn newfstate(&mut self, nfa: NfaId, flag: u8) -> RegResult<StateId> {
        let s = self.newstate(nfa)?;
        self.st_mut(s).flag = flag;
        Ok(s)
    }

    /// `dropstate`: deletes the in arcs and the out arcs of a state and
    /// frees it.
    pub(super) fn dropstate(&mut self, nfa: NfaId, s: StateId) {
        loop {
            let a = self.st(s).ins;
            if a == NIL {
                break;
            }
            self.freearc(nfa, a);
        }
        loop {
            let a = self.st(s).outs;
            if a == NIL {
                break;
            }
            self.freearc(nfa, a);
        }
        self.freestate(nfa, s);
    }

    /// `freestate`: frees a state, which has no in arcs and no out arcs.
    pub(super) fn freestate(&mut self, nfa: NfaId, s: StateId) {
        assert!(s != NIL);
        assert!(self.st(s).nins == 0 && self.st(s).nouts == 0);

        let (next, prev) = (self.st(s).next, self.st(s).prev);
        self.st_mut(s).no = FREESTATE;
        self.st_mut(s).flag = 0;
        if next != NIL {
            self.st_mut(next).prev = prev;
        } else {
            assert!(s == self.nfas[nfa].slast);
            self.nfas[nfa].slast = prev;
        }
        if prev != NIL {
            self.st_mut(prev).next = next;
        } else {
            assert!(s == self.nfas[nfa].states);
            self.nfas[nfa].states = next;
        }
        self.st_mut(s).prev = NIL;
        // Put the state on the free list.
        self.st_mut(s).next = self.nfas[nfa].freestates;
        self.nfas[nfa].freestates = s;
    }

    /// `newarc`: a new arc of an NFA, unless the NFA already has the arc.
    ///
    /// A RAINBOW arc is redundant with any plain arc that is not for a
    /// pseudocolor. This does not look for that redundancy.
    pub(super) fn newarc(
        &mut self,
        nfa: NfaId,
        t: u8,
        co: Color,
        from: StateId,
        to: StateId,
    ) -> RegResult<()> {
        assert!(from != NIL && to != NIL);

        // Look for a duplicate arc in the shorter of the two chains.
        if self.st(from).nouts <= self.st(to).nins {
            let mut a = self.st(from).outs;
            while a != NIL {
                let arc = self.ar(a);
                if arc.to == to && arc.co == co && arc.type_ == t {
                    return Ok(());
                }
                a = arc.outchain;
            }
        } else {
            let mut a = self.st(to).ins;
            while a != NIL {
                let arc = self.ar(a);
                if arc.from == from && arc.co == co && arc.type_ == t {
                    return Ok(());
                }
                a = arc.inchain;
            }
        }

        // No duplicate, so create the arc.
        self.createarc(nfa, t, co, from, to)
    }

    /// `createarc`: a new arc of an NFA. The caller knows that the NFA does
    /// not have the arc yet.
    fn createarc(
        &mut self,
        nfa: NfaId,
        t: u8,
        co: Color,
        from: StateId,
        to: StateId,
    ) -> RegResult<()> {
        let a = self.allocarc(nfa)?;

        // The new arc goes on the beginning of the chains, not the end.
        // `moveins` and its cohorts and `fixempties` rely on that.
        let to_ins = self.st(to).ins;
        let from_outs = self.st(from).outs;
        *self.ar_mut(a) = Arc {
            type_: t,
            co,
            from,
            to,
            outchain: from_outs,
            outchain_rev: NIL,
            inchain: to_ins,
            inchain_rev: NIL,
            colorchain: NIL,
            colorchain_rev: NIL,
        };
        if to_ins != NIL {
            self.ar_mut(to_ins).inchain_rev = a;
        }
        self.st_mut(to).ins = a;
        if from_outs != NIL {
            self.ar_mut(from_outs).outchain_rev = a;
        }
        self.st_mut(from).outs = a;

        self.st_mut(from).nouts += 1;
        self.st_mut(to).nins += 1;

        if colored(self.ar(a)) && !self.nfas[nfa].has_parent {
            self.colorchain(a);
        }
        Ok(())
    }

    /// `allocarc`: an arc of an NFA that is not in use.
    fn allocarc(&mut self, nfa: NfaId) -> RegResult<ArcId> {
        let n = &mut self.nfas[nfa];
        if n.freearcs != NIL {
            // Recycle an arc of the free list.
            let a = n.freearcs;
            n.freearcs = self.arcs[a as usize].outchain;
            return Ok(a);
        }
        if n.lastab != 0 && n.lastabused < n.lastab {
            // The last batch of arcs has an arc left.
            n.lastabused += 1;
        } else {
            // C allocates a new batch of arcs here.
            if self.spaceused >= REG_MAX_COMPILE_SPACE {
                return Err(REG_ETOOBIG);
            }
            let narcs = if n.lastab != 0 {
                (n.lastab * 2).min(MAXABSIZE)
            } else {
                FIRSTABSIZE
            };
            let size = narcs * SIZEOF_ARC + BATCH_HEADER;
            self.spaceused += size;
            n.space += size;
            n.lastab = narcs;
            n.lastabused = 1;
        }
        Ok(match self.pool_arcs.pop() {
            Some(a) => a,
            None => {
                self.arcs.push(Arc {
                    type_: 0,
                    co: 0,
                    from: NIL,
                    to: NIL,
                    outchain: NIL,
                    outchain_rev: NIL,
                    inchain: NIL,
                    inchain_rev: NIL,
                    colorchain: NIL,
                    colorchain_rev: NIL,
                });
                (self.arcs.len() - 1) as ArcId
            }
        })
    }

    /// Takes the arc `a` off the out chain of its source.
    fn unlink_out(&mut self, a: ArcId) {
        let from = self.ar(a).from;
        let predecessor = self.ar(a).outchain_rev;
        let next = self.ar(a).outchain;
        assert!(from != NIL);
        if predecessor == NIL {
            assert!(self.st(from).outs == a);
            self.st_mut(from).outs = next;
        } else {
            assert!(self.ar(predecessor).outchain == a);
            self.ar_mut(predecessor).outchain = next;
        }
        if next != NIL {
            assert!(self.ar(next).outchain_rev == a);
            self.ar_mut(next).outchain_rev = predecessor;
        }
        self.st_mut(from).nouts -= 1;
    }

    /// Takes the arc `a` off the in chain of its target.
    fn unlink_in(&mut self, a: ArcId) {
        let to = self.ar(a).to;
        let predecessor = self.ar(a).inchain_rev;
        let next = self.ar(a).inchain;
        assert!(to != NIL);
        if predecessor == NIL {
            assert!(self.st(to).ins == a);
            self.st_mut(to).ins = next;
        } else {
            assert!(self.ar(predecessor).inchain == a);
            self.ar_mut(predecessor).inchain = next;
        }
        if next != NIL {
            assert!(self.ar(next).inchain_rev == a);
            self.ar_mut(next).inchain_rev = predecessor;
        }
        self.st_mut(to).nins -= 1;
    }

    /// `freearc`: frees an arc.
    pub(super) fn freearc(&mut self, nfa: NfaId, victim: ArcId) {
        assert!(self.ar(victim).type_ != 0);

        // Take it off the color chain if necessary.
        if colored(self.ar(victim)) && !self.nfas[nfa].has_parent {
            self.uncolorchain(victim);
        }

        self.unlink_out(victim);
        self.unlink_in(victim);

        // Clean up and place the arc on the free list of the NFA.
        let freearcs = self.nfas[nfa].freearcs;
        let arc = self.ar_mut(victim);
        arc.type_ = 0;
        arc.from = NIL;
        arc.to = NIL;
        arc.inchain = NIL;
        arc.inchain_rev = NIL;
        arc.outchain_rev = NIL;
        arc.outchain = freearcs;
        self.nfas[nfa].freearcs = victim;
    }

    /// `changearcsource`: gives an arc another source state. The caller
    /// knows that the new arc is no duplicate.
    fn changearcsource(&mut self, a: ArcId, newfrom: StateId) {
        assert!(self.ar(a).from != newfrom);

        self.unlink_out(a);

        // Prepend the arc to the out chain of the new source.
        let outs = self.st(newfrom).outs;
        let arc = self.ar_mut(a);
        arc.from = newfrom;
        arc.outchain = outs;
        arc.outchain_rev = NIL;
        if outs != NIL {
            self.ar_mut(outs).outchain_rev = a;
        }
        self.st_mut(newfrom).outs = a;
        self.st_mut(newfrom).nouts += 1;
    }

    /// `changearctarget`: gives an arc another target state. The caller
    /// knows that the new arc is no duplicate.
    fn changearctarget(&mut self, a: ArcId, newto: StateId) {
        assert!(self.ar(a).to != newto);

        self.unlink_in(a);

        // Prepend the arc to the in chain of the new target.
        let ins = self.st(newto).ins;
        let arc = self.ar_mut(a);
        arc.to = newto;
        arc.inchain = ins;
        arc.inchain_rev = NIL;
        if ins != NIL {
            self.ar_mut(ins).inchain_rev = a;
        }
        self.st_mut(newto).ins = a;
        self.st_mut(newto).nins += 1;
    }

    /// `hasnonemptyout`: whether the state has an out arc that is not EMPTY.
    fn hasnonemptyout(&self, s: StateId) -> bool {
        let mut a = self.st(s).outs;
        while a != NIL {
            if self.ar(a).type_ != EMPTY {
                return true;
            }
            a = self.ar(a).outchain;
        }
        false
    }

    /// `cparc`: a new arc from `from` to `to` with the type and the color
    /// of the arc `oa`.
    fn cparc(&mut self, nfa: NfaId, oa: ArcId, from: StateId, to: StateId) -> RegResult<()> {
        let (type_, co) = (self.ar(oa).type_, self.ar(oa).co);
        self.newarc(nfa, type_, co, from, to)
    }

    /// `sortins_cmp`: the sort key of an in arc: source, color, type.
    fn sortins_key(&self, a: ArcId) -> (i32, Color, u8) {
        let arc = self.ar(a);
        (self.st(arc.from).no, arc.co, arc.type_)
    }

    /// `sortouts_cmp`: the sort key of an out arc: target, color, type.
    fn sortouts_key(&self, a: ArcId) -> (i32, Color, u8) {
        let arc = self.ar(a);
        (self.st(arc.to).no, arc.co, arc.type_)
    }

    /// `sortins`: sorts the in arcs of a state by source, color and type.
    fn sortins(&mut self, s: StateId) {
        if self.st(s).nins <= 1 {
            return;
        }
        let mut sortarray = Vec::with_capacity(self.st(s).nins as usize);
        let mut a = self.st(s).ins;
        while a != NIL {
            sortarray.push(a);
            a = self.ar(a).inchain;
        }
        sortarray.sort_unstable_by_key(|&a| self.sortins_key(a));

        // Rebuild the chain in order.
        self.st_mut(s).ins = sortarray[0];
        for i in 0..sortarray.len() {
            let arc = self.ar_mut(sortarray[i]);
            arc.inchain = sortarray.get(i + 1).copied().unwrap_or(NIL);
            arc.inchain_rev = if i > 0 { sortarray[i - 1] } else { NIL };
        }
    }

    /// `sortouts`: sorts the out arcs of a state by target, color and type.
    fn sortouts(&mut self, s: StateId) {
        if self.st(s).nouts <= 1 {
            return;
        }
        let mut sortarray = Vec::with_capacity(self.st(s).nouts as usize);
        let mut a = self.st(s).outs;
        while a != NIL {
            sortarray.push(a);
            a = self.ar(a).outchain;
        }
        sortarray.sort_unstable_by_key(|&a| self.sortouts_key(a));

        // Rebuild the chain in order.
        self.st_mut(s).outs = sortarray[0];
        for i in 0..sortarray.len() {
            let arc = self.ar_mut(sortarray[i]);
            arc.outchain = sortarray.get(i + 1).copied().unwrap_or(NIL);
            arc.outchain_rev = if i > 0 { sortarray[i - 1] } else { NIL };
        }
    }

    /// `moveins`: moves all in arcs of a state to another state.
    ///
    /// Making new arcs is easier than updating the arcs, because `newarc`
    /// suppresses duplicates. With many arcs, the checks for duplicates one
    /// by one are too slow: the lists are then sorted and merged, and the
    /// arcs are updated in place. A new state with no in arcs needs no
    /// check at all.
    pub(super) fn moveins(
        &mut self,
        nfa: NfaId,
        old_state: StateId,
        new_state: StateId,
    ) -> RegResult<()> {
        assert!(old_state != new_state);

        if self.st(new_state).nins == 0 {
            // No duplicate is possible.
            loop {
                let a = self.st(old_state).ins;
                if a == NIL {
                    break;
                }
                let (type_, co, from) = (self.ar(a).type_, self.ar(a).co, self.ar(a).from);
                self.createarc(nfa, type_, co, from, new_state)?;
                self.freearc(nfa, a);
            }
        } else if !bulk_arc_op_use_sort(self.st(old_state).nins, self.st(new_state).nins) {
            // With not too many arcs, do them one at a time.
            loop {
                let a = self.st(old_state).ins;
                if a == NIL {
                    break;
                }
                let from = self.ar(a).from;
                self.cparc(nfa, a, from, new_state)?;
                self.freearc(nfa, a);
            }
        } else {
            // With many arcs, sort and merge. `changearctarget` puts the
            // arc on the front of the chain of `new_state`, so it does not
            // break the walk through the sorted part of the chain.
            self.sortins(old_state);
            self.sortins(new_state);
            let mut oa = self.st(old_state).ins;
            let mut na = self.st(new_state).ins;
            while oa != NIL && na != NIL {
                let a = oa;
                match self.sortins_key(oa).cmp(&self.sortins_key(na)) {
                    std::cmp::Ordering::Less => {
                        // `new_state` has nothing that matches `oa`. Link
                        // the arc itself to the new target.
                        oa = self.ar(oa).inchain;
                        self.changearctarget(a, new_state);
                    }
                    std::cmp::Ordering::Equal => {
                        // A match: advance in both lists, and drop the
                        // duplicate arc from `old_state`.
                        oa = self.ar(oa).inchain;
                        na = self.ar(na).inchain;
                        self.freearc(nfa, a);
                    }
                    std::cmp::Ordering::Greater => {
                        // Advance only `na`: `oa` can have a match later.
                        na = self.ar(na).inchain;
                    }
                }
            }
            while oa != NIL {
                // `new_state` has nothing that matches `oa`.
                let a = oa;
                oa = self.ar(oa).inchain;
                self.changearctarget(a, new_state);
            }
        }

        assert!(self.st(old_state).nins == 0);
        assert!(self.st(old_state).ins == NIL);
        Ok(())
    }

    /// `copyins`: copies the in arcs of a state to another state, which is
    /// new and has no in arcs.
    fn copyins(&mut self, nfa: NfaId, old_state: StateId, new_state: StateId) -> RegResult<()> {
        assert!(old_state != new_state);
        assert!(self.st(new_state).nins == 0);

        let mut a = self.st(old_state).ins;
        while a != NIL {
            let (type_, co, from) = (self.ar(a).type_, self.ar(a).co, self.ar(a).from);
            self.createarc(nfa, type_, co, from, new_state)?;
            a = self.ar(a).inchain;
        }
        Ok(())
    }

    /// `mergeins`: merges a list of in arcs into a state.
    ///
    /// This is much like `copyins`, but the source arcs are in an array,
    /// and an arc can be there more than once.
    fn mergeins(&mut self, nfa: NfaId, s: StateId, arcarray: &mut Vec<ArcId>) -> RegResult<()> {
        if arcarray.is_empty() {
            return Ok(());
        }

        // Sort the in arcs that the state has and the proposed new ones.
        self.sortins(s);
        arcarray.sort_unstable_by_key(|&a| self.sortins_key(a));

        // The array very likely has duplicates.
        arcarray.dedup_by_key(|a| self.sortins_key(*a));

        // Merge into the in chain of `s`. `createarc` puts a new arc on the
        // front of the chain, so it does not break the walk through the
        // sorted part of the chain.
        let mut i = 0;
        let mut na = self.st(s).ins;
        while i < arcarray.len() && na != NIL {
            let a = arcarray[i];
            match self.sortins_key(a).cmp(&self.sortins_key(na)) {
                std::cmp::Ordering::Less => {
                    // `s` has nothing that matches `a`.
                    let (type_, co, from) = (self.ar(a).type_, self.ar(a).co, self.ar(a).from);
                    self.createarc(nfa, type_, co, from, s)?;
                    i += 1;
                }
                std::cmp::Ordering::Equal => {
                    // A match: advance in both lists.
                    i += 1;
                    na = self.ar(na).inchain;
                }
                std::cmp::Ordering::Greater => {
                    // Advance only `na`: the array can have a match later.
                    na = self.ar(na).inchain;
                }
            }
        }
        while i < arcarray.len() {
            // `s` has nothing that matches `a`.
            let a = arcarray[i];
            let (type_, co, from) = (self.ar(a).type_, self.ar(a).co, self.ar(a).from);
            self.createarc(nfa, type_, co, from, s)?;
            i += 1;
        }
        Ok(())
    }

    /// `moveouts`: moves all out arcs of a state to another state. See
    /// [Vars::moveins].
    pub(super) fn moveouts(
        &mut self,
        nfa: NfaId,
        old_state: StateId,
        new_state: StateId,
    ) -> RegResult<()> {
        assert!(old_state != new_state);

        if self.st(new_state).nouts == 0 {
            // No duplicate is possible.
            loop {
                let a = self.st(old_state).outs;
                if a == NIL {
                    break;
                }
                let (type_, co, to) = (self.ar(a).type_, self.ar(a).co, self.ar(a).to);
                self.createarc(nfa, type_, co, new_state, to)?;
                self.freearc(nfa, a);
            }
        } else if !bulk_arc_op_use_sort(self.st(old_state).nouts, self.st(new_state).nouts) {
            // With not too many arcs, do them one at a time.
            loop {
                let a = self.st(old_state).outs;
                if a == NIL {
                    break;
                }
                let to = self.ar(a).to;
                self.cparc(nfa, a, new_state, to)?;
                self.freearc(nfa, a);
            }
        } else {
            // With many arcs, sort and merge. `changearcsource` puts the
            // arc on the front of the chain of `new_state`, so it does not
            // break the walk through the sorted part of the chain.
            self.sortouts(old_state);
            self.sortouts(new_state);
            let mut oa = self.st(old_state).outs;
            let mut na = self.st(new_state).outs;
            while oa != NIL && na != NIL {
                let a = oa;
                match self.sortouts_key(oa).cmp(&self.sortouts_key(na)) {
                    std::cmp::Ordering::Less => {
                        // `new_state` has nothing that matches `oa`. Link
                        // the arc itself to the new source.
                        oa = self.ar(oa).outchain;
                        self.changearcsource(a, new_state);
                    }
                    std::cmp::Ordering::Equal => {
                        // A match: advance in both lists, and drop the
                        // duplicate arc from `old_state`.
                        oa = self.ar(oa).outchain;
                        na = self.ar(na).outchain;
                        self.freearc(nfa, a);
                    }
                    std::cmp::Ordering::Greater => {
                        // Advance only `na`: `oa` can have a match later.
                        na = self.ar(na).outchain;
                    }
                }
            }
            while oa != NIL {
                // `new_state` has nothing that matches `oa`.
                let a = oa;
                oa = self.ar(oa).outchain;
                self.changearcsource(a, new_state);
            }
        }

        assert!(self.st(old_state).nouts == 0);
        assert!(self.st(old_state).outs == NIL);
        Ok(())
    }

    /// `copyouts`: copies the out arcs of a state to another state, which
    /// is new and has no out arcs.
    pub(super) fn copyouts(
        &mut self,
        nfa: NfaId,
        old_state: StateId,
        new_state: StateId,
    ) -> RegResult<()> {
        assert!(old_state != new_state);
        assert!(self.st(new_state).nouts == 0);

        let mut a = self.st(old_state).outs;
        while a != NIL {
            let (type_, co, to) = (self.ar(a).type_, self.ar(a).co, self.ar(a).to);
            self.createarc(nfa, type_, co, new_state, to)?;
            a = self.ar(a).outchain;
        }
        Ok(())
    }

    /// `cloneouts`: copies the out arcs of a state to another pair of
    /// states, with another type.
    ///
    /// This converts PLAIN arcs to AHEAD or BEHIND arcs, which read the
    /// color in the same way.
    pub(super) fn cloneouts(
        &mut self,
        nfa: NfaId,
        old: StateId,
        from: StateId,
        to: StateId,
        type_: u8,
    ) -> RegResult<()> {
        assert!(old != from);
        assert!(type_ == AHEAD || type_ == BEHIND);

        let mut a = self.st(old).outs;
        while a != NIL {
            assert!(self.ar(a).type_ == PLAIN);
            let co = self.ar(a).co;
            self.newarc(nfa, type_, co, from, to)?;
            a = self.ar(a).outchain;
        }
        Ok(())
    }

    /// `delsub`: deletes the sub-NFA that goes from `lp` to `rp`, without
    /// the two states.
    ///
    /// The traversal marks a state that it is working on with its `tmp`.
    pub(super) fn delsub(&mut self, nfa: NfaId, lp: StateId, rp: StateId) -> RegResult<()> {
        assert!(lp != rp);

        // Mark the end.
        self.st_mut(rp).tmp = rp;

        self.deltraverse(nfa, lp)?;

        assert!(self.st(lp).nouts == 0 && self.st(rp).nins == 0);
        assert!(self.st(lp).no != FREESTATE && self.st(rp).no != FREESTATE);

        self.st_mut(rp).tmp = NIL;
        self.st_mut(lp).tmp = NIL;
        Ok(())
    }

    /// `deltraverse`: the heart of `delsub`. It destroys all out arcs of
    /// the state `leftend` and of the states that only they reach.
    ///
    /// Each frame is a call of the C function: its state, and the arc whose
    /// target the call is working on.
    fn deltraverse(&mut self, nfa: NfaId, leftend: StateId) -> RegResult<()> {
        let mut stack: Vec<(StateId, ArcId)> = Vec::new();
        self.deltraverse_enter(nfa, leftend, &mut stack)?;

        while let Some(&(s, pending)) = stack.last() {
            if pending != NIL {
                // The call for the target of this arc has returned.
                let to = self.ar(pending).to;
                assert!(self.st(to).nouts == 0 || self.st(to).tmp != NIL);
                self.freearc(nfa, pending);
                if self.st(to).nins == 0 && self.st(to).tmp == NIL {
                    assert!(self.st(to).nouts == 0);
                    self.freestate(nfa, to);
                }
            }
            let a = self.st(s).outs;
            if a == NIL {
                // The state is still here and has no out arcs: done.
                assert!(self.st(s).no != FREESTATE);
                assert!(s == leftend || self.st(s).nins != 0);
                self.st_mut(s).tmp = NIL;
                stack.pop();
                continue;
            }
            stack.last_mut().expect("the frame of this state").1 = a;
            let to = self.ar(a).to;
            self.deltraverse_enter(nfa, to, &mut stack)?;
        }
        Ok(())
    }

    /// The start of a call of `deltraverse` on the state `s`.
    fn deltraverse_enter(
        &mut self,
        nfa: NfaId,
        s: StateId,
        stack: &mut Vec<(StateId, ArcId)>,
    ) -> RegResult<()> {
        if stack.len() >= self.traverse_limit(nfa) {
            return Err(REG_ETOOBIG);
        }
        if self.st(s).nouts == 0 {
            // Nothing to do.
            return Ok(());
        }
        if self.st(s).tmp != NIL {
            // Already in progress.
            return Ok(());
        }
        // Mark the state as in progress.
        self.st_mut(s).tmp = s;
        stack.push((s, NIL));
        Ok(())
    }

    /// `dupnfa`: duplicates the sub-NFA that goes from `start` to `stop`,
    /// and strings the duplicate from `from` to `to`. The duplicate is in
    /// the NFA `nfa`, which is not always the NFA of the original.
    ///
    /// The traversal makes the `tmp` of a state point to its duplicate.
    pub(super) fn dupnfa(
        &mut self,
        nfa: NfaId,
        start: StateId,
        stop: StateId,
        from: StateId,
        to: StateId,
    ) -> RegResult<()> {
        if start == stop {
            return self.newarc(nfa, EMPTY, 0, from, to);
        }

        self.st_mut(stop).tmp = to;
        let result = self.duptraverse(nfa, start, from);
        // Done, except for clearing out the tmp links.
        self.st_mut(stop).tmp = NIL;
        result?;
        self.cleartraverse(nfa, start)
    }

    /// `duptraverse`: the heart of `dupnfa`.
    ///
    /// Each frame is a call of the C function: its state, the out arc that
    /// it is at, and whether the call for the target of that arc was made.
    fn duptraverse(&mut self, nfa: NfaId, start: StateId, stmp: StateId) -> RegResult<()> {
        let mut stack: Vec<(StateId, ArcId, bool)> = Vec::new();
        self.duptraverse_enter(nfa, start, stmp, &mut stack)?;

        while let Some(&(s, a, called)) = stack.last() {
            if a == NIL {
                stack.pop();
                continue;
            }
            let to = self.ar(a).to;
            if !called {
                stack.last_mut().expect("the frame of this state").2 = true;
                self.duptraverse_enter(nfa, to, NIL, &mut stack)?;
                continue;
            }
            assert!(self.st(to).tmp != NIL);
            let (from_dup, to_dup) = (self.st(s).tmp, self.st(to).tmp);
            self.cparc(nfa, a, from_dup, to_dup)?;
            let next = self.ar(a).outchain;
            let frame = stack.last_mut().expect("the frame of this state");
            frame.1 = next;
            frame.2 = false;
        }
        Ok(())
    }

    /// The start of a call of `duptraverse` on the state `s`, whose
    /// duplicate is `stmp` when that is not NIL.
    fn duptraverse_enter(
        &mut self,
        nfa: NfaId,
        s: StateId,
        stmp: StateId,
        stack: &mut Vec<(StateId, ArcId, bool)>,
    ) -> RegResult<()> {
        if stack.len() >= self.traverse_limit(nfa) {
            return Err(REG_ETOOBIG);
        }
        if self.st(s).tmp != NIL {
            // Already done.
            return Ok(());
        }
        let duplicate = if stmp == NIL {
            self.newstate(nfa)?
        } else {
            stmp
        };
        self.st_mut(s).tmp = duplicate;
        stack.push((s, self.st(s).outs, false));
        Ok(())
    }

    /// `removeconstraints`: removes the constraints of the sub-NFA that
    /// goes from `start` to `stop`.
    ///
    /// An EMPTY arc replaces each constraint arc, so that each constraint
    /// is always satisfied.
    pub(super) fn removeconstraints(
        &mut self,
        nfa: NfaId,
        start: StateId,
        stop: StateId,
    ) -> RegResult<()> {
        if start == stop {
            return Ok(());
        }

        self.st_mut(stop).tmp = stop;
        let result = self.removetraverse(nfa, start);
        // Done, except for clearing out the tmp links.
        self.st_mut(stop).tmp = NIL;
        result?;
        self.cleartraverse(nfa, start)
    }

    /// `removetraverse`: the heart of `removeconstraints`.
    ///
    /// The frames are those of [Vars::duptraverse].
    fn removetraverse(&mut self, nfa: NfaId, start: StateId) -> RegResult<()> {
        let mut stack: Vec<(StateId, ArcId, bool)> = Vec::new();
        self.removetraverse_enter(nfa, start, &mut stack)?;

        while let Some(&(s, a, called)) = stack.last() {
            if a == NIL {
                stack.pop();
                continue;
            }
            let to = self.ar(a).to;
            if !called {
                stack.last_mut().expect("the frame of this state").2 = true;
                self.removetraverse_enter(nfa, to, &mut stack)?;
                continue;
            }
            let oa = self.ar(a).outchain;
            match self.ar(a).type_ {
                PLAIN | EMPTY | CANTMATCH => {}
                AHEAD | BEHIND | b'^' | b'$' | LACON => {
                    // Replace the arc.
                    self.newarc(nfa, EMPTY, 0, s, to)?;
                    self.freearc(nfa, a);
                }
                _ => return Err(REG_ASSERT),
            }
            let frame = stack.last_mut().expect("the frame of this state");
            frame.1 = oa;
            frame.2 = false;
        }
        Ok(())
    }

    /// The start of a call of `removetraverse` on the state `s`.
    fn removetraverse_enter(
        &mut self,
        nfa: NfaId,
        s: StateId,
        stack: &mut Vec<(StateId, ArcId, bool)>,
    ) -> RegResult<()> {
        if stack.len() >= self.traverse_limit(nfa) {
            return Err(REG_ETOOBIG);
        }
        if self.st(s).tmp != NIL {
            // Already done.
            return Ok(());
        }
        self.st_mut(s).tmp = s;
        stack.push((s, self.st(s).outs, false));
        Ok(())
    }

    /// `cleartraverse`: clears the `tmp` links that another traversal from
    /// the state `start` left set.
    fn cleartraverse(&mut self, nfa: NfaId, start: StateId) -> RegResult<()> {
        // Each frame is a call of the C function: its state, and the out
        // arc whose target it calls next.
        let mut stack: Vec<(StateId, ArcId)> = Vec::new();
        let mut entering = start;
        loop {
            // The start of a call on the state `entering`.
            if stack.len() >= self.traverse_limit(nfa) {
                return Err(REG_ETOOBIG);
            }
            if self.st(entering).tmp != NIL {
                self.st_mut(entering).tmp = NIL;
                stack.push((entering, self.st(entering).outs));
            }
            // Return from the calls that have no out arc left.
            loop {
                let Some(frame) = stack.last_mut() else {
                    return Ok(());
                };
                let a = frame.1;
                if a == NIL {
                    stack.pop();
                    continue;
                }
                frame.1 = self.arcs[a as usize].outchain;
                entering = self.arcs[a as usize].to;
                break;
            }
        }
    }

    /// `single_color_transition`: whether getting from `s1` to `s2` crosses
    /// one PLAIN arc.
    ///
    /// If it takes one PLAIN match (of any of a set of colors), the result
    /// is a state whose out arcs are only PLAIN arcs of those colors.
    /// Otherwise the result is NIL.
    ///
    /// The NFA is not optimized yet, so it can have EMPTY arcs, which this
    /// ignores: the result can be a state other than `s1`.
    pub(super) fn single_color_transition(&self, mut s1: StateId, mut s2: StateId) -> StateId {
        // Ignore a leading EMPTY arc.
        if self.st(s1).nouts == 1 && self.ar(self.st(s1).outs).type_ == EMPTY {
            s1 = self.ar(self.st(s1).outs).to;
        }
        // Likewise a trailing EMPTY arc.
        if self.st(s2).nins == 1 && self.ar(self.st(s2).ins).type_ == EMPTY {
            s2 = self.ar(self.st(s2).ins).from;
        }
        // A loop of one state in between does not qualify.
        if s1 == s2 {
            return NIL;
        }
        // `s1` must have an out arc.
        if self.st(s1).outs == NIL {
            return NIL;
        }
        // And all its out arcs must be PLAIN arcs to `s2`.
        let mut a = self.st(s1).outs;
        while a != NIL {
            if self.ar(a).type_ != PLAIN || self.ar(a).to != s2 {
                return NIL;
            }
            a = self.ar(a).outchain;
        }
        s1
    }

    /// `specialcolors`: fills in the special colors of an NFA.
    pub(super) fn specialcolors(&mut self, nfa: NfaId) -> RegResult<()> {
        // False colors for BOS, BOL, EOS and EOL.
        if !self.nfas[nfa].has_parent {
            self.nfas[nfa].bos[0] = self.cm.pseudocolor()?;
            self.nfas[nfa].bos[1] = self.cm.pseudocolor()?;
            self.nfas[nfa].eos[0] = self.cm.pseudocolor()?;
            self.nfas[nfa].eos[1] = self.cm.pseudocolor()?;
        } else {
            let parent = &self.nfas[self.nfa];
            let (bos, eos) = (parent.bos, parent.eos);
            assert!(bos[0] != COLORLESS && bos[1] != COLORLESS);
            assert!(eos[0] != COLORLESS && eos[1] != COLORLESS);
            self.nfas[nfa].bos = bos;
            self.nfas[nfa].eos = eos;
        }
        Ok(())
    }

    /// `optimize`: brings an NFA to the form that the executor can run.
    ///
    /// The executor, and the compact NFA that it reads, have only PLAIN
    /// and LACON arcs. The parser also makes EMPTY arcs and the constraint
    /// arcs `^`, `$`, AHEAD and BEHIND. This gets rid of the EMPTY arcs
    /// and then of the constraint arcs. The hardest part of either job is
    /// to get rid of loops of such arcs, in which the executor would go
    /// around with no progress in the string.
    ///
    /// The result is the `re_info` bits of the NFA.
    pub(super) fn optimize(&mut self, nfa: NfaId) -> RegResult<i32> {
        // Drop the CANTMATCH arcs, if the NFA has any.
        if self.nfas[nfa].flags & HASCANTMATCH != 0 {
            self.removecantmatch(nfa);
            self.nfas[nfa].flags &= !HASCANTMATCH;
        }
        // This can simplify the situation.
        self.cleanup(nfa)?;
        // Get rid of EMPTY arcs.
        self.fixempties(nfa)?;
        // Get rid of constraint loops.
        self.fixconstraintloops(nfa)?;
        // Pull back constraints backward.
        self.pullback(nfa)?;
        // Push forward constraints forward.
        self.pushfwd(nfa)?;
        // The final tidying.
        self.cleanup(nfa)?;
        Ok(self.analyze(nfa))
    }

    /// `pullback`: pulls back constraints backward to eliminate them.
    fn pullback(&mut self, nfa: NfaId) -> RegResult<()> {
        // Find and pull until there are no more.
        loop {
            let mut progress = false;
            let mut s = self.nfas[nfa].states;
            while s != NIL {
                let nexts = self.st(s).next;
                let mut intermediates = NIL;
                let mut a = self.st(s).outs;
                let mut result = Ok(());
                while a != NIL {
                    let nexta = self.ar(a).outchain;
                    if self.ar(a).type_ == b'^' || self.ar(a).type_ == BEHIND {
                        match self.pull(nfa, a, &mut intermediates) {
                            Ok(true) => progress = true,
                            Ok(false) => {}
                            Err(error) => {
                                result = Err(error);
                                break;
                            }
                        }
                    }
                    a = nexta;
                }
                // Clear the tmp links of the intermediate states that were
                // made here.
                while intermediates != NIL {
                    let ns = self.st(intermediates).tmp;
                    self.st_mut(intermediates).tmp = NIL;
                    intermediates = ns;
                }
                result?;
                // If the state is useless now, get rid of it.
                if (self.st(s).nins == 0 || self.st(s).nouts == 0) && self.st(s).flag == 0 {
                    self.dropstate(nfa, s);
                }
                s = nexts;
            }
            if !progress {
                break;
            }
        }

        // A `^` constraint that reached the pre state becomes a PLAIN arc
        // of the BOS or BOL color. No other `^` or BEHIND arc should be
        // left in the NFA. `compact` fails if one is.
        let mut a = self.st(self.nfas[nfa].pre).outs;
        while a != NIL {
            let nexta = self.ar(a).outchain;
            if self.ar(a).type_ == b'^' {
                let (co, from, to) = (self.ar(a).co, self.ar(a).from, self.ar(a).to);
                assert!(co == 0 || co == 1);
                let bos = self.nfas[nfa].bos[co as usize];
                self.newarc(nfa, PLAIN, bos, from, to)?;
                self.freearc(nfa, a);
            }
            a = nexta;
        }
        Ok(())
    }

    /// `pull`: pulls a back constraint backward past its source state.
    ///
    /// The result is whether something happened, which is always so unless
    /// the source is the start state.
    ///
    /// This deletes no state that was there before, and no out arc of the
    /// source of the constraint other than the constraint itself. That
    /// makes the loops of `pullback` safe. `pullback` deletes the useless
    /// states that this leaves behind.
    ///
    /// When the source has several back constraints, or several compatible
    /// constraint in arcs, one new intermediate state is enough for each
    /// pair of predecessor and successor. `intermediates` is the list of
    /// the intermediate states of this source, chained through their `tmp`.
    fn pull(&mut self, nfa: NfaId, mut con: ArcId, intermediates: &mut StateId) -> RegResult<bool> {
        let mut from = self.ar(con).from;
        let to = self.ar(con).to;

        // A loop of one state went away earlier.
        assert!(from != to);
        if self.st(from).flag != 0 {
            // A constraint cannot go back beyond the start.
            return Ok(false);
        }
        if self.st(from).nins == 0 {
            // The source is unreachable.
            self.freearc(nfa, con);
            return Ok(true);
        }

        // First, clone the source state if it has other out arcs. This is
        // wasteful, but it keeps the logic simple, and the clone goes away
        // again at the bottom.
        if self.st(from).nouts > 1 {
            let s = self.newstate(nfa)?;
            // Duplicate the in arcs, and move the constraint arc.
            self.copyins(nfa, from, s)?;
            self.cparc(nfa, con, s, to)?;
            self.freearc(nfa, con);
            from = s;
            con = self.st(from).outs;
        }
        assert!(self.st(from).nouts == 1);

        // Propagate the constraint into the in arcs of the source state.
        let mut a = self.st(from).ins;
        while a != NIL {
            let nexta = self.ar(a).inchain;
            match self.combine(con, a) {
                // Destroy the arc.
                INCOMPATIBLE => self.freearc(nfa, a),
                // Nothing to do.
                SATISFIED => {}
                // Swap the two arcs, more or less.
                COMPATIBLE => {
                    // This needs an intermediate state, which can be there
                    // already.
                    let a_from = self.ar(a).from;
                    let mut s = *intermediates;
                    while s != NIL {
                        assert!(self.st(s).nins > 0 && self.st(s).nouts > 0);
                        if self.ar(self.st(s).ins).from == a_from
                            && self.ar(self.st(s).outs).to == to
                        {
                            break;
                        }
                        s = self.st(s).tmp;
                    }
                    if s == NIL {
                        s = self.newstate(nfa)?;
                        self.st_mut(s).tmp = *intermediates;
                        *intermediates = s;
                    }
                    self.cparc(nfa, con, a_from, s)?;
                    self.cparc(nfa, a, s, to)?;
                    self.freearc(nfa, a);
                }
                // Replace the color of the arc.
                REPLACEARC => {
                    let (type_, a_from) = (self.ar(a).type_, self.ar(a).from);
                    let co = self.ar(con).co;
                    self.newarc(nfa, type_, co, a_from, to)?;
                    self.freearc(nfa, a);
                }
                other => unreachable!("combine gave {other}"),
            }
            a = nexta;
        }

        // The in arcs that remain incorporate the constraint.
        self.moveins(nfa, from, to)?;
        self.freearc(nfa, con);
        // The source state is useless now. `pullback` cleans it up.
        Ok(true)
    }

    /// `pushfwd`: pushes forward constraints forward to eliminate them.
    fn pushfwd(&mut self, nfa: NfaId) -> RegResult<()> {
        // Find and push until there are no more.
        loop {
            let mut progress = false;
            let mut s = self.nfas[nfa].states;
            while s != NIL {
                let nexts = self.st(s).next;
                let mut intermediates = NIL;
                let mut a = self.st(s).ins;
                let mut result = Ok(());
                while a != NIL {
                    let nexta = self.ar(a).inchain;
                    if self.ar(a).type_ == b'$' || self.ar(a).type_ == AHEAD {
                        match self.push(nfa, a, &mut intermediates) {
                            Ok(true) => progress = true,
                            Ok(false) => {}
                            Err(error) => {
                                result = Err(error);
                                break;
                            }
                        }
                    }
                    a = nexta;
                }
                // Clear the tmp links of the intermediate states that were
                // made here.
                while intermediates != NIL {
                    let ns = self.st(intermediates).tmp;
                    self.st_mut(intermediates).tmp = NIL;
                    intermediates = ns;
                }
                result?;
                // If the state is useless now, get rid of it.
                if (self.st(s).nins == 0 || self.st(s).nouts == 0) && self.st(s).flag == 0 {
                    self.dropstate(nfa, s);
                }
                s = nexts;
            }
            if !progress {
                break;
            }
        }

        // A `$` constraint that reached the post state becomes a PLAIN arc
        // of the EOS or EOL color. No other `$` or AHEAD arc should be
        // left in the NFA. `compact` fails if one is.
        let mut a = self.st(self.nfas[nfa].post).ins;
        while a != NIL {
            let nexta = self.ar(a).inchain;
            if self.ar(a).type_ == b'$' {
                let (co, from, to) = (self.ar(a).co, self.ar(a).from, self.ar(a).to);
                assert!(co == 0 || co == 1);
                let eos = self.nfas[nfa].eos[co as usize];
                self.newarc(nfa, PLAIN, eos, from, to)?;
                self.freearc(nfa, a);
            }
            a = nexta;
        }
        Ok(())
    }

    /// `push`: pushes a forward constraint forward past its target state.
    ///
    /// This is [Vars::pull] in the other direction.
    fn push(&mut self, nfa: NfaId, mut con: ArcId, intermediates: &mut StateId) -> RegResult<bool> {
        let from = self.ar(con).from;
        let mut to = self.ar(con).to;

        // A loop of one state went away earlier.
        assert!(to != from);
        if self.st(to).flag != 0 {
            // A constraint cannot go forward beyond the end.
            return Ok(false);
        }
        if self.st(to).nouts == 0 {
            // The target is a dead end.
            self.freearc(nfa, con);
            return Ok(true);
        }

        // First, clone the target state if it has other in arcs. This is
        // wasteful, but it keeps the logic simple, and the clone goes away
        // again at the bottom.
        if self.st(to).nins > 1 {
            let s = self.newstate(nfa)?;
            // Duplicate the out arcs, and move the constraint arc.
            self.copyouts(nfa, to, s)?;
            self.cparc(nfa, con, from, s)?;
            self.freearc(nfa, con);
            to = s;
            con = self.st(to).ins;
        }
        assert!(self.st(to).nins == 1);

        // Propagate the constraint into the out arcs of the target state.
        let mut a = self.st(to).outs;
        while a != NIL {
            let nexta = self.ar(a).outchain;
            match self.combine(con, a) {
                // Destroy the arc.
                INCOMPATIBLE => self.freearc(nfa, a),
                // Nothing to do.
                SATISFIED => {}
                // Swap the two arcs, more or less.
                COMPATIBLE => {
                    // This needs an intermediate state, which can be there
                    // already.
                    let a_to = self.ar(a).to;
                    let mut s = *intermediates;
                    while s != NIL {
                        assert!(self.st(s).nins > 0 && self.st(s).nouts > 0);
                        if self.ar(self.st(s).ins).from == from
                            && self.ar(self.st(s).outs).to == a_to
                        {
                            break;
                        }
                        s = self.st(s).tmp;
                    }
                    if s == NIL {
                        s = self.newstate(nfa)?;
                        self.st_mut(s).tmp = *intermediates;
                        *intermediates = s;
                    }
                    self.cparc(nfa, con, s, a_to)?;
                    self.cparc(nfa, a, from, s)?;
                    self.freearc(nfa, a);
                }
                // Replace the color of the arc.
                REPLACEARC => {
                    let (type_, a_to) = (self.ar(a).type_, self.ar(a).to);
                    let co = self.ar(con).co;
                    self.newarc(nfa, type_, co, from, a_to)?;
                    self.freearc(nfa, a);
                }
                other => unreachable!("combine gave {other}"),
            }
            a = nexta;
        }

        // The out arcs that remain incorporate the constraint.
        self.moveouts(nfa, to, from)?;
        self.freearc(nfa, con);
        // The target state is useless now. `pushfwd` cleans it up.
        Ok(true)
    }

    /// `combine`: what happens when the constraint `con` lands on the arc
    /// `a`.
    fn combine(&self, con: ArcId, a: ArcId) -> i32 {
        let (con, a) = (self.ar(con), self.ar(a));
        let pseudo = |co: Color| self.cm.cd[co as usize].flags & PSEUDO != 0;
        // The rule when a color constraint meets a color.
        let colors = || {
            if con.co == a.co {
                return SATISFIED;
            }
            if con.co == RAINBOW {
                // The constraint is satisfied unless the color of the arc
                // is a pseudocolor.
                if !pseudo(a.co) {
                    return SATISFIED;
                }
            } else if a.co == RAINBOW {
                // The constraint is incompatible if it is for a
                // pseudocolor. No such constraint is made today.
                if pseudo(con.co) {
                    return INCOMPATIBLE;
                }
                // Otherwise the constraint limits the arc to its color.
                return REPLACEARC;
            }
            INCOMPATIBLE
        };

        match (con.type_, a.type_) {
            // Newlines are handled separately.
            (b'^', PLAIN) | (b'$', PLAIN) => INCOMPATIBLE,
            // Color constraints meet colors.
            (AHEAD, PLAIN) | (BEHIND, PLAIN) => colors(),
            // A collision of similar constraints.
            (b'^', b'^') | (b'$', b'$') => {
                if con.co == a.co {
                    // True duplication.
                    SATISFIED
                } else {
                    INCOMPATIBLE
                }
            }
            (AHEAD, AHEAD) | (BEHIND, BEHIND) => colors(),
            // A collision of dissimilar constraints.
            (b'^', BEHIND) | (BEHIND, b'^') | (b'$', AHEAD) | (AHEAD, b'$') => INCOMPATIBLE,
            // Constraints that pass each other.
            (b'^', b'$')
            | (b'^', AHEAD)
            | (BEHIND, b'$')
            | (BEHIND, AHEAD)
            | (b'$', b'^')
            | (b'$', BEHIND)
            | (AHEAD, b'^')
            | (AHEAD, BEHIND)
            | (b'^', LACON)
            | (BEHIND, LACON)
            | (b'$', LACON)
            | (AHEAD, LACON) => COMPATIBLE,
            (con, a) => unreachable!("the constraint {con} meets the arc {a}"),
        }
    }

    /// `fixempties`: gets rid of EMPTY arcs.
    fn fixempties(&mut self, nfa: NfaId) -> RegResult<()> {
        // First, get rid of each state whose only out arc is an EMPTY: it
        // is just an alias of its successor. The parser makes enough of
        // these to make this special case worth it.
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let nexts = self.st(s).next;
            if self.st(s).flag == 0 && self.st(s).nouts == 1 {
                let a = self.st(s).outs;
                assert!(a != NIL && self.ar(a).outchain == NIL);
                if self.ar(a).type_ == EMPTY {
                    let to = self.ar(a).to;
                    if s != to {
                        self.moveins(nfa, s, to)?;
                    }
                    self.dropstate(nfa, s);
                }
            }
            s = nexts;
        }

        // Likewise, get rid of each state with a single EMPTY in arc, by
        // folding it into its predecessor.
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let nexts = self.st(s).next;
            // The tmp links must be clear for the next step.
            assert!(self.st(s).tmp == NIL);
            if self.st(s).flag == 0 && self.st(s).nins == 1 {
                let a = self.st(s).ins;
                assert!(a != NIL && self.ar(a).inchain == NIL);
                if self.ar(a).type_ == EMPTY {
                    let from = self.ar(a).from;
                    if s != from {
                        self.moveouts(nfa, s, from)?;
                    }
                    self.dropstate(nfa, s);
                }
            }
            s = nexts;
        }

        // For each state that remains, find all other states from which a
        // chain of EMPTY arcs reaches it. Then make new arcs that replace
        // each such chain.
        //
        // A chain of EMPTY arcs from a state "from" to a state "to" could
        // be replaced either by pushing arcs forward (linking the
        // predecessors of "from" to "to") or by pulling them back (linking
        // "from" to the successors of "to"). This always does the former.
        //
        // Take a chain of N EMPTY arcs, where N can be near the size of
        // the NFA. The states in between have other in arcs and out arcs,
        // or the steps above removed them. So this adds O(N^2) arcs: an in
        // arc of a state of the chain is duplicated for each state after
        // it. To cost no more than that, only the arcs that existed at the
        // start of this phase are pushed forward. If the in arcs of S1
        // were copied to S2 and to S3, and then the in arcs of S2,
        // including the copies, to S3, the work would be O(N^3).
        //
        // To know the original arcs, remember the first in arc that each
        // state had at the start. `newarc` and its friends put a new arc
        // on the front of the in chain of its target, and this phase never
        // deletes an arc, so the original arcs are the last arcs of the in
        // chains.
        //
        // So, for each state, gather the in arcs that are not EMPTY of the
        // states that reach it through EMPTY arcs. Then sort them, remove
        // the duplicates, and merge them into the in chain of the state.
        // The sort changes the order of the old arcs, so the pointer to
        // the original arcs of the state is updated afterwards.
        //
        // One more refinement: this phase adds only arcs that are not
        // EMPTY, with the source of the arc that they were cloned from. So
        // a state with only EMPTY out arcs is useless after the EMPTY arcs
        // go, and its in chain needs no update.

        // Remember the first original in arc of each state, and count the
        // old in arcs.
        let mut inarcsorig = vec![NIL; self.nfas[nfa].nstates as usize];
        let mut totalinarcs = 0usize;
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            inarcsorig[self.st(s).no as usize] = self.st(s).ins;
            totalinarcs += self.st(s).nins as usize;
            s = self.st(s).next;
        }

        // The in arcs to add to the current target state.
        let mut arcarray: Vec<ArcId> = Vec::with_capacity(totalinarcs);

        // And iterate over the target states.
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            // Ignore a target state with no out arc that is not EMPTY.
            if self.st(s).flag == 0 && !self.hasnonemptyout(s) {
                s = self.st(s).next;
                continue;
            }

            // Find the predecessor states and gather their original in
            // arcs.
            arcarray.clear();
            // The tmp links must be reset even when the search failed.
            let (mut walk, found) = self.emptyreachable(nfa, s, s, &inarcsorig);
            while walk != s {
                // Add the original in arcs of the state, but no EMPTY arc.
                let mut a = inarcsorig[self.st(walk).no as usize];
                while a != NIL {
                    if self.ar(a).type_ != EMPTY {
                        arcarray.push(a);
                    }
                    a = self.ar(a).inchain;
                }
                // Reset the tmp links on the way back.
                let nexts = self.st(walk).tmp;
                self.st_mut(walk).tmp = NIL;
                walk = nexts;
            }
            self.st_mut(s).tmp = NIL;
            found?;
            assert!(arcarray.len() <= totalinarcs);

            // Remember how many original in arcs this state has.
            let prevnins = self.st(s).nins;

            // Add the in arcs that are no duplicates to the target state.
            self.mergeins(nfa, s, &mut arcarray)?;

            // Now update the pointer to the original in arcs of the state.
            let mut nskip = self.st(s).nins - prevnins;
            let mut a = self.st(s).ins;
            while nskip > 0 {
                a = self.ar(a).inchain;
                nskip -= 1;
            }
            inarcsorig[self.st(s).no as usize] = a;

            s = self.st(s).next;
        }

        // Now remove all the EMPTY arcs, which are not needed any more.
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let mut a = self.st(s).outs;
            while a != NIL {
                let nexta = self.ar(a).outchain;
                if self.ar(a).type_ == EMPTY {
                    self.freearc(nfa, a);
                }
                a = nexta;
            }
            s = self.st(s).next;
        }

        // And remove the states that became useless. This is not thorough.
        // `cleanup` takes care of what it misses.
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let nexts = self.st(s).next;
            if (self.st(s).nins == 0 || self.st(s).nouts == 0) && self.st(s).flag == 0 {
                self.dropstate(nfa, s);
            }
            s = nexts;
        }
        Ok(())
    }

    /// `emptyreachable`: finds all states that reach `s` through EMPTY
    /// arcs.
    ///
    /// The result is the last such state found. Its `tmp` links back to the
    /// one before it, and so on back to `s`, so that all these states can
    /// be found without a search of the whole NFA. An error comes with the
    /// last state found, because the caller must reset the links.
    ///
    /// `inarcsorig` is the array of `fixempties`. With it this skips all
    /// new in arcs, which are no EMPTY arcs.
    fn emptyreachable(
        &mut self,
        nfa: NfaId,
        s: StateId,
        mut lastfound: StateId,
        inarcsorig: &[ArcId],
    ) -> (StateId, RegResult<()>) {
        // Each frame is a call of the C function: its state, and the in arc
        // that it looks at next.
        let mut stack: Vec<(StateId, ArcId)> = Vec::new();
        let mut entering = s;
        loop {
            // The start of a call on the state `entering`.
            if stack.len() >= self.traverse_limit(nfa) {
                return (lastfound, Err(REG_ETOOBIG));
            }
            self.st_mut(entering).tmp = lastfound;
            lastfound = entering;
            stack.push((entering, inarcsorig[self.st(entering).no as usize]));

            // Go on in the calls until one makes a call.
            'calls: loop {
                let Some(frame) = stack.last_mut() else {
                    return (lastfound, Ok(()));
                };
                let mut a = frame.1;
                while a != NIL {
                    let arc = &self.arcs[a as usize];
                    let next = arc.inchain;
                    if arc.type_ == EMPTY && self.states[arc.from as usize].tmp == NIL {
                        frame.1 = next;
                        entering = arc.from;
                        break 'calls;
                    }
                    a = next;
                }
                stack.pop();
            }
        }
    }

    /// `hasconstraintout`: whether the state has a constraint out arc.
    fn hasconstraintout(&self, s: StateId) -> bool {
        let mut a = self.st(s).outs;
        while a != NIL {
            if isconstraintarc(self.ar(a)) {
                return true;
            }
            a = self.ar(a).outchain;
        }
        false
    }

    /// `fixconstraintloops`: gets rid of loops that have only constraint
    /// arcs.
    ///
    /// Such a loop is useless, because going around it is no progress. It
    /// would also make `pullback` and `pushfwd` loop forever.
    fn fixconstraintloops(&mut self, nfa: NfaId) -> RegResult<()> {
        // A state that loops to itself is far more common than a loop of
        // several states: just drop the constraint arc. Also note whether
        // any constraint arc survives.
        let mut hasconstraints = false;
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let nexts = self.st(s).next;
            // The tmp links must be clear for the next step.
            assert!(self.st(s).tmp == NIL);
            let mut a = self.st(s).outs;
            while a != NIL {
                let nexta = self.ar(a).outchain;
                if isconstraintarc(self.ar(a)) {
                    if self.ar(a).to == s {
                        self.freearc(nfa, a);
                    } else {
                        hasconstraints = true;
                    }
                }
                a = nexta;
            }
            // A state with no out arcs left is useless.
            if self.st(s).nouts == 0 && self.st(s).flag == 0 {
                self.dropstate(nfa, s);
            }
            s = nexts;
        }

        // Nothing to do if no constraint arc remains.
        if !hasconstraints {
            return Ok(());
        }

        // From each state that remains, search outwards for a constraint
        // loop. If there is one, break it and start the search over.
        // Loops of several states are rare, so the search keeps nothing
        // from the scan before.
        'restart: loop {
            let mut s = self.nfas[nfa].states;
            while s != NIL {
                if self.findconstraintloop(nfa, s)? {
                    continue 'restart;
                }
                s = self.st(s).next;
            }
            break;
        }

        // Now remove the states that became useless. This is not thorough.
        // `cleanup` takes care of what it misses.
        //
        // `findconstraintloop` does not reset all tmp links, so clear them
        // here.
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let nexts = self.st(s).next;
            self.st_mut(s).tmp = NIL;
            if (self.st(s).nins == 0 || self.st(s).nouts == 0) && self.st(s).flag == 0 {
                self.dropstate(nfa, s);
            }
            s = nexts;
        }
        Ok(())
    }

    /// `findconstraintloop`: finds a loop of constraint arcs that the
    /// state `start` reaches. If there is one, this breaks it with
    /// `breakconstraintloop` and returns true.
    ///
    /// After true, all tmp links are clear, because `breakconstraintloop`
    /// clears them. After false, each state that is known not to be part
    /// of a loop has a `tmp` that points to itself, so that a later call
    /// does not prove that again. (Loops of one state are gone already.)
    ///
    /// The loop does not always include `start`.
    fn findconstraintloop(&mut self, nfa: NfaId, start: StateId) -> RegResult<bool> {
        // Each frame is a call of the C function: its state, and the out
        // arc that it looks at next.
        let mut stack: Vec<(StateId, ArcId)> = Vec::new();
        let mut entering = start;
        loop {
            // The start of a call on the state `entering`.
            if stack.len() >= self.traverse_limit(nfa) {
                return Err(REG_ETOOBIG);
            }
            let tmp = self.st(entering).tmp;
            if tmp == NIL {
                stack.push((entering, self.st(entering).outs));
            } else if tmp != entering {
                // A loop that involves this state.
                self.breakconstraintloop(nfa, entering)?;
                return Ok(true);
            }
            // Otherwise the state is known to be uninteresting.

            // Go on in the calls until one makes a call.
            'calls: loop {
                let Some(&(s, mut a)) = stack.last() else {
                    return Ok(false);
                };
                while a != NIL {
                    let next = self.ar(a).outchain;
                    if isconstraintarc(self.ar(a)) {
                        let sto = self.ar(a).to;
                        assert!(sto != s);
                        self.st_mut(s).tmp = sto;
                        stack.last_mut().expect("the frame of this state").1 = next;
                        entering = sto;
                        break 'calls;
                    }
                    a = next;
                }
                // No constraint loop leads out from this state. Mark it so
                // that a later call does not find that again.
                self.st_mut(s).tmp = s;
                stack.pop();
            }
        }
    }

    /// `breakconstraintloop`: breaks a loop of constraint arcs.
    ///
    /// `sinitial` is a state of the loop. The `tmp` of each state of the
    /// loop links to its successor in the loop. This resets all tmp links.
    ///
    /// For one state S1 of the loop, this clones its successor S2 (and
    /// perhaps the states after it), and moves all constraint arcs from S1
    /// to S2 to the clone of S2. A clone copies the out arcs of its
    /// original that are no constraints. It drops a constraint out arc
    /// that would lead to itself or to an earlier clone, and sends the
    /// other constraint out arcs to new clones. Dropping a constraint arc
    /// that goes back is right, because it leads to no state that the path
    /// was not in already. So the new NFA has every useful sequence of
    /// states, and none that loops with no input. The clones include all
    /// states of the loop but S1, and can include states outside the loop
    /// that S2 reaches through constraint arcs. That matters, because the
    /// loop that was found is not always the largest one: those states
    /// are often part of a larger loop, or of several loops that overlap.
    ///
    /// If there is only one constraint arc from S1 to S2, its constraint
    /// is satisfied in every clone. So clones that an arc with the same
    /// label links can merge, which needs far fewer states. The loop is
    /// therefore broken at such a pair of states when there is one.
    ///
    /// Often a clone has no out arcs. Then the loop arcs of the
    /// predecessor reach nothing useful, and removing them breaks the loop
    /// with no new state.
    fn breakconstraintloop(&mut self, nfa: NfaId, sinitial: StateId) -> RegResult<()> {
        // Choose the step of the loop to break at: preferably one with
        // only one constraint arc, which becomes `refarc`.
        let mut refarc = NIL;
        let mut s = sinitial;
        loop {
            let nexts = self.st(s).tmp;
            // There is no loop of one state.
            assert!(nexts != s);
            if refarc == NIL {
                let mut narcs = 0;
                let mut a = self.st(s).outs;
                while a != NIL {
                    if self.ar(a).to == nexts && isconstraintarc(self.ar(a)) {
                        refarc = a;
                        narcs += 1;
                    }
                    a = self.ar(a).outchain;
                }
                assert!(narcs > 0);
                if narcs > 1 {
                    // Several constraint arcs here: no good.
                    refarc = NIL;
                }
            }
            s = nexts;
            if s == sinitial {
                break;
            }
        }

        let (shead, stail);
        if refarc != NIL {
            // Break at the refarc.
            shead = self.ar(refarc).from;
            stail = self.ar(refarc).to;
            assert!(stail == self.st(shead).tmp);
        } else {
            // For lack of a better idea, break after `sinitial`.
            shead = sinitial;
            stail = self.st(sinitial).tmp;
        }

        // Reset the tmp links, which `clonesuccessorstates` uses.
        // `findconstraintloop` abandons its search anyway.
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            self.st_mut(s).tmp = NIL;
            s = self.st(s).next;
        }

        // Build the clone states.
        let mut sclone = self.newstate(nfa)?;
        let nstates = self.nfas[nfa].nstates as usize;
        self.clonesuccessorstates(nfa, stail, sclone, shead, refarc, None, None, nstates)?;

        // The clone can have no out arcs at all, in which case it is
        // useless.
        if self.st(sclone).nouts == 0 {
            self.freestate(nfa, sclone);
            sclone = NIL;
        }

        // Move the loop arcs of `shead` to the clone, or drop them when
        // the clone is not needed.
        let mut a = self.st(shead).outs;
        while a != NIL {
            let nexta = self.ar(a).outchain;
            if self.ar(a).to == stail && isconstraintarc(self.ar(a)) {
                if sclone != NIL {
                    self.cparc(nfa, a, shead, sclone)?;
                }
                self.freearc(nfa, a);
            }
            a = nexta;
        }
        Ok(())
    }

    /// `clonesuccessorstates`: makes a tree of the successor states that
    /// constraint arcs reach.
    ///
    /// `ssource` is the state to clone, and `sclone` the state that gets
    /// copies of its out arcs. The in arcs of `sclone` are set up already.
    ///
    /// `spredecessor` is the original predecessor state that the
    /// successors are for. `refarc`, if not NIL, is the original
    /// constraint arc that was crossed out of `spredecessor`.
    ///
    /// Each clone state has a "donemap" while it is built: which source
    /// states were visited for this clone. It stops endless recursion and
    /// repeat visits of one subtree. A donemap has an entry for each state
    /// that existed when the recursion started (`nstates`), and none for
    /// the clones.
    ///
    /// `curdonemap` is None in a call for a new clone state, and the
    /// donemap of `sclone` in a call that merges a successor into the
    /// current clone. `outerdonemap` is None at the top level and
    /// otherwise the donemap of the parent clone.
    ///
    /// The clones form a strict tree: each has one predecessor, except
    /// that the top one has no in arcs yet. So the in arcs of `sclone`
    /// back to the root, with `refarc`, are the constraints that are known
    /// to hold here. That avoids making extra successor states.
    #[expect(clippy::too_many_arguments)]
    fn clonesuccessorstates(
        &mut self,
        nfa: NfaId,
        ssource: StateId,
        sclone: StateId,
        spredecessor: StateId,
        refarc: ArcId,
        curdonemap: Option<&mut [u8]>,
        outerdonemap: Option<&[u8]>,
        nstates: usize,
    ) -> RegResult<()> {
        // This is recursive, so it could overflow the stack.
        if self.stack_too_deep() {
            return Err(REG_ETOOBIG);
        }

        // If this state has no donemap yet, make one.
        let is_outer = curdonemap.is_none();
        let mut owned;
        let donemap: &mut [u8] = match curdonemap {
            Some(donemap) => donemap,
            None => {
                owned = match outerdonemap {
                    // Not the outermost level: copy the donemap of the
                    // outer level. The states that an outer level is
                    // visiting, or merged into a predecessor, are then
                    // states not to go back to.
                    Some(outer) => outer.to_vec(),
                    // At the outermost level only `spredecessor` is off
                    // limits.
                    None => {
                        let mut donemap = vec![0u8; nstates];
                        assert!((self.st(spredecessor).no as usize) < nstates);
                        donemap[self.st(spredecessor).no as usize] = 1;
                        donemap
                    }
                };
                &mut owned
            }
        };

        // Mark `ssource` as visited in the donemap.
        let source_no = self.st(ssource).no as usize;
        assert!(source_no < nstates);
        assert!(donemap[source_no] == 0);
        donemap[source_no] = 1;

        // First clone all out arcs of `ssource`, and make new clone states
        // as needed, but do no more with them. A second pass processes the
        // child clones. So there is one child clone for each source state
        // that is reached, even through several out arcs. And when a child
        // is visited, all its in arcs are known, which makes it safe to
        // skip a constraint that was checked already. Also, all states
        // that can merge into the current clone are merged before any
        // child is visited, which can save the children extra copies of
        // those states.
        //
        // While this runs, the `tmp` of a child clone of the current state
        // points to the original state that it clones. That shows several
        // out arcs to the same state, and tells a clone from an original
        // state (whose `tmp` is NIL).
        let mut a = self.st(ssource).outs;
        while a != NIL {
            let sto = self.ar(a).to;

            // A successor state with no constraint out arc is not cloned:
            // the arc links to it as it is. It cannot be part of a
            // constraint loop. This rule also keeps the post state from
            // being cloned.
            if isconstraintarc(self.ar(a)) && self.hasconstraintout(sto) {
                // Do not follow a constraint arc that links back, and do
                // not visit again a state that merged into this clone.
                let sto_no = self.st(sto).no as usize;
                assert!(sto_no < nstates);
                if donemap[sto_no] != 0 {
                    a = self.ar(a).outchain;
                    continue;
                }

                // Look for a child clone state for this source state.
                let mut prevclone = NIL;
                let mut a2 = self.st(sclone).outs;
                while a2 != NIL {
                    let a2_to = self.ar(a2).to;
                    if self.st(a2_to).tmp == sto {
                        prevclone = a2_to;
                        break;
                    }
                    a2 = self.ar(a2).outchain;
                }

                // If this arc has the label of `refarc`, or of an arc that
                // was crossed to get to `sclone`, getting to `sto` needs
                // no more constraints: merge its out arcs into `sclone`.
                let (a_type, a_co) = (self.ar(a).type_, self.ar(a).co);
                let canmerge = if refarc != NIL
                    && a_type == self.ar(refarc).type_
                    && a_co == self.ar(refarc).co
                {
                    true
                } else {
                    let mut canmerge = false;
                    let mut s = sclone;
                    while self.st(s).ins != NIL {
                        let in_arc = self.ar(self.st(s).ins);
                        if self.st(s).nins == 1 && a_type == in_arc.type_ && a_co == in_arc.co {
                            canmerge = true;
                            break;
                        }
                        s = in_arc.from;
                    }
                    canmerge
                };

                if canmerge {
                    // Merge into `sclone`. A child clone that was made
                    // before is dropped: there is no need to visit it.
                    // (That happens when `ssource` has several paths to
                    // `sto`, and only this one is provably a no-op.)
                    if prevclone != NIL {
                        // This kills the out arc to it, too.
                        self.dropstate(nfa, prevclone);
                    }

                    // Merge the out arcs of `sto` into `sclone`.
                    self.clonesuccessorstates(
                        nfa,
                        sto,
                        sclone,
                        spredecessor,
                        refarc,
                        Some(&mut *donemap),
                        outerdonemap,
                        nstates,
                    )?;
                    // `sto` is now marked as visited.
                    assert!(donemap[sto_no] == 1);
                } else if prevclone != NIL {
                    // There is a clone state for this successor already:
                    // make another arc to it.
                    self.cparc(nfa, a, sclone, prevclone)?;
                } else {
                    // Make a new successor clone state.
                    let stoclone = self.newstate(nfa)?;
                    // Mark it with the state that it is a clone of.
                    self.st_mut(stoclone).tmp = sto;
                    // And add the out arc that leads to it.
                    self.cparc(nfa, a, sclone, stoclone)?;
                }
            } else {
                // An out arc that is no constraint is copied to `sclone`,
                // and so is an out arc to a state with no constraint out
                // arc.
                self.cparc(nfa, a, sclone, sto)?;
            }
            a = self.ar(a).outchain;
        }

        // At the outer level for this clone state, process all its child
        // clone states, and clear their tmp links on the way. (An inner
        // level leaves this to the outer level.) A clone state that
        // several out arcs lead to is processed once.
        if is_outer {
            let mut a = self.st(sclone).outs;
            while a != NIL {
                let stoclone = self.ar(a).to;
                let sto = self.st(stoclone).tmp;

                if sto != NIL {
                    self.st_mut(stoclone).tmp = NIL;
                    self.clonesuccessorstates(
                        nfa,
                        sto,
                        stoclone,
                        spredecessor,
                        refarc,
                        None,
                        Some(&*donemap),
                        nstates,
                    )?;
                }
                a = self.ar(a).outchain;
            }
        }
        Ok(())
    }

    /// `removecantmatch`: removes the CANTMATCH arcs, which are of no use
    /// after the parsing. They only keep the parts of the NFA connected
    /// while it is parsed.
    fn removecantmatch(&mut self, nfa: NfaId) {
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let mut a = self.st(s).outs;
            while a != NIL {
                let nexta = self.ar(a).outchain;
                if self.ar(a).type_ == CANTMATCH {
                    self.freearc(nfa, a);
                }
                a = nexta;
            }
            s = self.st(s).next;
        }
    }

    /// `cleanup`: cleans up an NFA after optimizations.
    fn cleanup(&mut self, nfa: NfaId) -> RegResult<()> {
        let (pre, post) = (self.nfas[nfa].pre, self.nfas[nfa].post);

        // Clear out the states that cannot be reached and the dead ends.
        // Mark what `pre` reaches with `pre`, and then what of that
        // reaches `post` with `post`.
        self.markreachable(nfa, pre, NIL, pre)?;
        self.markcanreach(nfa, post, pre, post)?;
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            let nexts = self.st(s).next;
            if self.st(s).tmp != post && self.st(s).flag == 0 {
                self.dropstate(nfa, s);
            }
            s = nexts;
        }
        assert!(self.st(post).nins == 0 || self.st(post).tmp == post);
        self.cleartraverse(nfa, pre)?;
        assert!(self.st(post).nins == 0 || self.st(post).tmp == NIL);
        // A later step catches the case of a final state that cannot be
        // reached (nins == 0).

        // Give the surviving states new numbers.
        let mut n = 0;
        let mut s = self.nfas[nfa].states;
        while s != NIL {
            self.st_mut(s).no = n;
            n += 1;
            s = self.st(s).next;
        }
        self.nfas[nfa].nstates = n;
        Ok(())
    }

    /// `markreachable`: marks the states that the state `start` reaches.
    /// It looks only at states whose `tmp` is `okay`, and sets it to
    /// `mark`.
    fn markreachable(
        &mut self,
        nfa: NfaId,
        start: StateId,
        okay: StateId,
        mark: StateId,
    ) -> RegResult<()> {
        // Each frame is a call of the C function: the out arc whose target
        // it calls next.
        let mut stack: Vec<ArcId> = Vec::new();
        let mut entering = start;
        loop {
            // The start of a call on the state `entering`.
            if stack.len() >= self.traverse_limit(nfa) {
                return Err(REG_ETOOBIG);
            }
            if self.st(entering).tmp == okay {
                self.st_mut(entering).tmp = mark;
                stack.push(self.st(entering).outs);
            }
            // Return from the calls that have no out arc left.
            loop {
                let Some(frame) = stack.last_mut() else {
                    return Ok(());
                };
                let a = *frame;
                if a == NIL {
                    stack.pop();
                    continue;
                }
                *frame = self.arcs[a as usize].outchain;
                entering = self.arcs[a as usize].to;
                break;
            }
        }
    }

    /// `markcanreach`: marks the states that reach the state `start`. It
    /// looks only at states whose `tmp` is `okay`, and sets it to `mark`.
    fn markcanreach(
        &mut self,
        nfa: NfaId,
        start: StateId,
        okay: StateId,
        mark: StateId,
    ) -> RegResult<()> {
        // Each frame is a call of the C function: the in arc whose source
        // it calls next.
        let mut stack: Vec<ArcId> = Vec::new();
        let mut entering = start;
        loop {
            // The start of a call on the state `entering`.
            if stack.len() >= self.traverse_limit(nfa) {
                return Err(REG_ETOOBIG);
            }
            if self.st(entering).tmp == okay {
                self.st_mut(entering).tmp = mark;
                stack.push(self.st(entering).ins);
            }
            // Return from the calls that have no in arc left.
            loop {
                let Some(frame) = stack.last_mut() else {
                    return Ok(());
                };
                let a = *frame;
                if a == NIL {
                    stack.pop();
                    continue;
                }
                *frame = self.arcs[a as usize].inchain;
                entering = self.arcs[a as usize].from;
                break;
            }
        }
    }

    /// `analyze`: finds facts about an optimized NFA that can be useful.
    /// The result is the `re_info` bits.
    fn analyze(&mut self, nfa: NfaId) -> i32 {
        let (pre, post) = (self.nfas[nfa].pre, self.nfas[nfa].post);

        // Whether the NFA cannot match anything.
        if self.st(pre).outs == NIL {
            return REG_UIMPOSSIBLE;
        }

        // Whether the NFA matches all strings (perhaps with length bounds).
        self.checkmatchall(nfa);

        // Whether the NFA can match a string of length zero.
        let mut a = self.st(pre).outs;
        while a != NIL {
            let mut aa = self.st(self.ar(a).to).outs;
            while aa != NIL {
                if self.ar(aa).to == post {
                    return REG_UEMPTYMATCH;
                }
                aa = self.ar(aa).outchain;
            }
            a = self.ar(a).outchain;
        }
        0
    }

    /// `checkmatchall`: whether the NFA is no more than a test of the
    /// length of the string.
    ///
    /// If so, this sets the `minmatchall` and `maxmatchall` of the NFA
    /// (which start as -1) and the MATCHALL flag.
    ///
    /// For that, all arcs must be PLAIN RAINBOW arcs, except those for
    /// pseudocolors (BOS, BOL, EOS, EOL). RAINBOW arcs must reach the post
    /// state. A loop must be an arc from a state to itself, so that each
    /// turn of the loop consumes one character. (A longer loop makes match
    /// lengths that are not consecutive, which cannot be represented
    /// beyond DUPINF.)
    ///
    /// Pseudocolor arcs are out arcs of the pre state (BOS, BOL) or in
    /// arcs of the post state (EOS, EOL). They must replicate the parallel
    /// RAINBOW arcs exactly. A missing or extra pseudocolor arc means that
    /// the NFA has a constraint on the adjacent characters, so it is no
    /// matchall NFA.
    fn checkmatchall(&mut self, nfa: NfaId) {
        let n = &self.nfas[nfa];
        let (pre, post, bos, eos, nstates) = (n.pre, n.post, n.bos, n.eos, n.nstates);

        // With too many states, do not try. This limit bounds the time and
        // the memory below. Even if all arcs are RAINBOW, with many more
        // than DUPINF states there are likely paths longer than DUPINF,
        // which fail anyway.
        if nstates > DUPINF * 2 {
            return;
        }

        // First, scan all the states to verify that only RAINBOW arcs
        // appear, plus pseudocolor arcs next to the pre and post states.
        let mut s = n.states;
        while s != NIL {
            let mut a = self.st(s).outs;
            while a != NIL {
                let arc = self.ar(a);
                if arc.type_ != PLAIN {
                    // Any LACON makes it not matchall.
                    return;
                }
                if arc.co != RAINBOW {
                    if self.cm.cd[arc.co as usize].flags & PSEUDO != 0 {
                        // A pseudocolor arc: verify that it is in a valid
                        // place. The arcs are checked some more below.
                        let okay = (s == pre && (arc.co == bos[0] || arc.co == bos[1]))
                            || (arc.to == post && (arc.co == eos[0] || arc.co == eos[1]));
                        if !okay {
                            return;
                        }
                    } else {
                        // Any other color makes it not matchall.
                        return;
                    }
                }
                a = arc.outchain;
            }
            // The tmp links must be free for use.
            assert!(self.st(s).tmp == NIL);
            s = self.st(s).next;
        }

        // Next, verify that the BOS and BOL out arcs of the pre state
        // reach the same states as its RAINBOW out arcs. If not, the NFA
        // has a constraint on the character before the match. Likewise,
        // the EOS and EOL in arcs of the post state must match its
        // RAINBOW in arcs. All four checks run, because each one resets
        // the tmp links that it uses.
        let matches = [
            self.check_out_colors_match(pre, RAINBOW, bos[0]),
            self.check_out_colors_match(pre, RAINBOW, bos[1]),
            self.check_in_colors_match(post, RAINBOW, eos[0]),
            self.check_in_colors_match(post, RAINBOW, eos[1]),
        ];
        if matches.contains(&false) {
            return;
        }

        // The arrays of path lengths, in which `checkmatchall_recurse`
        // returns its result for each state. With them the search does not
        // take exponential time.
        let mut haspaths: Vec<Option<Vec<bool>>> = vec![None; nstates as usize];

        // Search the graph for all-RAINBOW paths to the post state, from
        // the pre state, and compute the lengths of the paths. (After the
        // checks above there is at least one such path. The result can
        // still be false, for loops of several states or for paths longer
        // than DUPINF+1.)
        if self.checkmatchall_recurse(nfa, pre, &mut haspaths) {
            // The useful result is the array of the pre state.
            let haspath = haspaths[self.st(pre).no as usize]
                .as_ref()
                .expect("the search fills the array of the pre state");
            let dupinf = DUPINF as usize;

            // `haspath` is the set of possible path lengths. Reduce it to
            // a least and a greatest value: find those of the first run of
            // lengths, then verify that no length is outside the run.
            let mut minmatch = 0;
            while minmatch <= dupinf + 1 {
                if haspath[minmatch] {
                    break;
                }
                minmatch += 1;
            }
            assert!(minmatch <= dupinf + 1);
            let mut maxmatch = minmatch;
            while maxmatch < dupinf + 1 {
                if !haspath[maxmatch + 1] {
                    break;
                }
                maxmatch += 1;
            }
            let consecutive = (maxmatch + 1..=dupinf + 1).all(|morematch| !haspath[morematch]);

            if consecutive {
                // Success. A fine point: the path length from the pre
                // state includes the transition from pre to the initial
                // state, so it is one more than the length of the matched
                // string. (The transition from the final state to post is
                // not counted.) This is why `checkmatchall_recurse` allows
                // one more level of path length. The decrement also
                // converts its "infinity" of DUPINF+1 to DUPINF.
                assert!(minmatch > 0);
                let n = &mut self.nfas[nfa];
                n.minmatchall = minmatch as i32 - 1;
                n.maxmatchall = maxmatch as i32 - 1;
                n.flags |= MATCHALL;
            }
        }
    }

    /// `checkmatchall_recurse`: the search of `checkmatchall` for the state
    /// `s`. `haspaths` has an array of exit path lengths for each state.
    ///
    /// The result is true if the search was done, and false if it had to
    /// fail for a loop of several states or another reason. (Dead states
    /// are gone, and only RAINBOW and matching pseudocolor arcs exist, so
    /// every state has RAINBOW paths to the post state. A false result of
    /// a call for another state therefore means failure of the whole
    /// search.)
    ///
    /// On success, `haspaths` gets an array of the length DUPINF+2 for the
    /// state. The entry `k`, from 0 to DUPINF, says whether an all-RAINBOW
    /// path of the length `k` goes from the state to the end of the
    /// string. The entry DUPINF+1 says whether all path lengths from
    /// DUPINF+1 up are possible. A situation that these rules cannot
    /// represent is a failure.
    fn checkmatchall_recurse(
        &mut self,
        nfa: NfaId,
        s: StateId,
        haspaths: &mut [Option<Vec<bool>>],
    ) -> bool {
        let mut result = false;
        let mut foundloop = false;
        let dupinf = DUPINF as usize;

        // This is recursive, so it could overflow the stack. That is no
        // hard failure: the NFA is then not matchall.
        if self.stack_too_deep() {
            return false;
        }

        let mut haspath = vec![false; dupinf + 2];

        // Mark this state as being visited.
        assert!(self.st(s).tmp == NIL);
        self.st_mut(s).tmp = s;

        let post = self.nfas[nfa].post;
        let mut a = self.st(s).outs;
        while a != NIL {
            let (co, to) = (self.ar(a).co, self.ar(a).to);
            a = self.ar(a).outchain;
            if co != RAINBOW {
                // Ignore pseudocolor arcs.
                continue;
            }
            if to == post {
                // An all-RAINBOW path to the post state. This state is
                // zero steps away from the end of the string (the
                // transition to the post state is not counted).
                result = true;
                haspath[0] = true;
            } else if to == s {
                // A cycle of length 1, which is dealt with below.
                foundloop = true;
            } else if self.st(to).tmp != NIL {
                // The state is busy, so this is a cycle longer than 1:
                // fail.
                result = false;
                break;
            } else {
                // Consider the paths forward through this state.
                let to_no = self.st(to).no as usize;
                if haspaths[to_no].is_none() {
                    // The state was not visited: recurse.
                    result = self.checkmatchall_recurse(nfa, to, haspaths);
                    // Fail if any recursive path fails.
                    if !result {
                        break;
                    }
                } else {
                    // The visit before found paths to the end.
                    result = true;
                }
                assert!(self.st(to).tmp == NIL);
                let nexthaspath = haspaths[to_no]
                    .as_ref()
                    .expect("the search fills the array of the state");

                // For each path of length i from the state to the end,
                // there is a path of length i + 1 from `s` to the end.
                if nexthaspath[dupinf] != nexthaspath[dupinf + 1] {
                    // The state has a path of length exactly DUPINF, but
                    // none longer. Or it has paths of all lengths above
                    // DUPINF but none of exactly that length. Either way
                    // the path lengths from `s` cannot be represented.
                    result = false;
                    break;
                }
                // Merge these path lengths into what is known.
                for i in 0..dupinf {
                    haspath[i + 1] |= nexthaspath[i];
                }
                // Infinity + 1 is still infinity.
                haspath[dupinf + 1] |= nexthaspath[dupinf + 1];
            }
        }

        if result && foundloop {
            // With a loop of length 1 at this state, every path length
            // above the shortest one known is possible too.
            let mut i = 0;
            while i <= dupinf {
                if haspath[i] {
                    break;
                }
                i += 1;
            }
            i += 1;
            while i <= dupinf + 1 {
                haspath[i] = true;
                i += 1;
            }
        }

        // Report the finished map of path lengths.
        let s_no = self.st(s).no as usize;
        assert!(haspaths[s_no].is_none());
        haspaths[s_no] = Some(haspath);

        // The state is no longer busy.
        self.st_mut(s).tmp = NIL;

        result
    }

    /// `check_out_colors_match`: whether the arcs of color `co1` from `s`
    /// reach the same states as its arcs of color `co2`.
    ///
    /// `checkmatchall` verified that all arcs are PLAIN, so the types of
    /// the arcs do not matter.
    fn check_out_colors_match(&mut self, s: StateId, co1: Color, co2: Color) -> bool {
        let mut result = true;

        // This is linear because the NFA has no duplicate arcs. Mark the
        // states that arcs of color `co1` reach. Then take the mark off
        // the states that arcs of color `co2` reach: a state with no mark
        // shows a `co2` arc with no match. Then look for marks that are
        // left, and leave all tmp links NIL.
        let mut a = self.st(s).outs;
        while a != NIL {
            if self.ar(a).co == co1 {
                let to = self.ar(a).to;
                assert!(self.st(to).tmp == NIL);
                self.st_mut(to).tmp = to;
            }
            a = self.ar(a).outchain;
        }
        let mut a = self.st(s).outs;
        while a != NIL {
            if self.ar(a).co == co2 {
                let to = self.ar(a).to;
                if self.st(to).tmp != NIL {
                    self.st_mut(to).tmp = NIL;
                } else {
                    // A `co2` arc with no match.
                    result = false;
                }
            }
            a = self.ar(a).outchain;
        }
        let mut a = self.st(s).outs;
        while a != NIL {
            if self.ar(a).co == co1 {
                let to = self.ar(a).to;
                if self.st(to).tmp != NIL {
                    // A `co1` arc with no match.
                    result = false;
                    self.st_mut(to).tmp = NIL;
                }
            }
            a = self.ar(a).outchain;
        }
        result
    }

    /// `check_in_colors_match`: whether the arcs of color `co1` to `s`
    /// come from the same states as its arcs of color `co2`.
    ///
    /// The algorithm is that of [Vars::check_out_colors_match], on the
    /// sources of the in arcs of `s`.
    fn check_in_colors_match(&mut self, s: StateId, co1: Color, co2: Color) -> bool {
        let mut result = true;

        let mut a = self.st(s).ins;
        while a != NIL {
            if self.ar(a).co == co1 {
                let from = self.ar(a).from;
                assert!(self.st(from).tmp == NIL);
                self.st_mut(from).tmp = from;
            }
            a = self.ar(a).inchain;
        }
        let mut a = self.st(s).ins;
        while a != NIL {
            if self.ar(a).co == co2 {
                let from = self.ar(a).from;
                if self.st(from).tmp != NIL {
                    self.st_mut(from).tmp = NIL;
                } else {
                    // A `co2` arc with no match.
                    result = false;
                }
            }
            a = self.ar(a).inchain;
        }
        let mut a = self.st(s).ins;
        while a != NIL {
            if self.ar(a).co == co1 {
                let from = self.ar(a).from;
                if self.st(from).tmp != NIL {
                    // A `co1` arc with no match.
                    result = false;
                    self.st_mut(from).tmp = NIL;
                }
            }
            a = self.ar(a).inchain;
        }
        result
    }

    /// `compact`: the compact form of an NFA.
    pub(super) fn compact(&mut self, nfa: NfaId) -> RegResult<Cnfa> {
        let n = &self.nfas[nfa];

        let mut nstates = 0;
        let mut narcs = 0;
        let mut s = n.states;
        while s != NIL {
            nstates += 1;
            // One more for the end marker.
            narcs += self.st(s).nouts as usize + 1;
            s = self.st(s).next;
        }

        let mut cnfa = Cnfa {
            nstates,
            ncolors: i32::from(self.cm.maxcolor()) + 1,
            flags: n.flags,
            pre: self.st(n.pre).no,
            post: self.st(n.post).no,
            bos: n.bos,
            eos: n.eos,
            stflags: vec![0; nstates],
            states: vec![0; nstates],
            arcs: Vec::with_capacity(narcs),
            minmatchall: n.minmatchall,
            maxmatchall: n.maxmatchall,
        };

        let mut s = n.states;
        while s != NIL {
            let no = self.st(s).no as usize;
            assert!(no < nstates);
            cnfa.states[no] = cnfa.arcs.len() as u32;
            let first = cnfa.arcs.len();
            let mut a = self.st(s).outs;
            while a != NIL {
                let arc = self.ar(a);
                let to = self.st(arc.to).no;
                match arc.type_ {
                    PLAIN => cnfa.arcs.push(Carc { co: arc.co, to }),
                    LACON => {
                        assert!(no as i32 != cnfa.pre);
                        assert!(arc.co >= 0);
                        // Make sure that the modified color number fits.
                        if i32::from(arc.co) > MAX_COLOR - cnfa.ncolors {
                            return Err(REG_ECOLORS);
                        }
                        cnfa.arcs.push(Carc {
                            co: (cnfa.ncolors + i32::from(arc.co)) as Color,
                            to,
                        });
                        cnfa.flags |= HASLACONS;
                    }
                    _ => return Err(REG_ASSERT),
                }
                a = arc.outchain;
            }
            // `carcsort`: sort the arcs of the state by color. There are
            // no duplicate arcs.
            cnfa.arcs[first..].sort_unstable_by_key(|ca| (ca.co, ca.to));
            cnfa.arcs.push(Carc {
                co: COLORLESS,
                to: 0,
            });
            s = self.st(s).next;
        }
        assert!(cnfa.arcs.len() == narcs);
        assert!(cnfa.nstates != 0);

        // Mark the states in which no progress was made.
        let mut a = self.st(n.pre).outs;
        while a != NIL {
            let to = self.st(self.ar(a).to).no as usize;
            cnfa.stflags[to] = CNFA_NOPROGRESS;
            a = self.ar(a).outchain;
        }
        cnfa.stflags[self.st(n.pre).no as usize] = CNFA_NOPROGRESS;
        Ok(cnfa)
    }
}
