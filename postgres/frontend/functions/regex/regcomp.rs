//! The compiler of regular expressions: a port of
//! `src/backend/regex/regcomp.c`.
//!
//! C keeps the first error of a compilation in `v->err`, makes the next
//! token `EOS` and goes on until the parser unwinds. Here each function
//! returns the error at once. The result is the same, because C reports
//! the first error and does nothing else that the caller can see.

use super::locale::RegexLocale;
use super::regc_lex::newline;
use super::regc_locale::lookupcclass;
use super::regguts::{
    combine_flags, latype_is_ahead, messy, pref, up, Arc, Cnfa, Color, ColorMap, Guts, Nfa, NfaId,
    RegResult, State, StateId, Subre, SubreId, BACKR, BRUSE, CAP, CC_WORD, COLMARK, COLORLESS,
    DUPINF, DUPMAX, LATYPE_AHEAD_NEG, LATYPE_AHEAD_POS, LATYPE_BEHIND_NEG, LATYPE_BEHIND_POS,
    LONGER, MATCHALL, MIXED, NIL, NUM_CCLASSES, PSEUDO, RAINBOW, SHORTER,
};
use super::{
    Chr, REG_ADVANCED, REG_ADVF, REG_ASSERT, REG_BADBR, REG_BADRPT, REG_ECOLLATE, REG_ECOLORS,
    REG_ECTYPE, REG_EPAREN, REG_ERANGE, REG_ESUBREG, REG_ETOOBIG, REG_EXPANDED, REG_EXTENDED,
    REG_ICASE, REG_INVARG, REG_NEWLINE, REG_NLANCH, REG_NLSTOP, REG_NOSUB, REG_QUOTE, REG_ULOCALE,
    REG_UPBOTCH, REG_USHORTEST, REG_UUNPORT, REG_UUNSPEC,
};
use crate::functions::stack_depth::{stack_address, STACK_DEPTH_LIMIT};

// The codes of the token types. Some are also types of NFA arcs. A token
// type can also be the ASCII code of a character of the syntax.
/// No token is present.
pub(super) const EMPTY: u8 = b'n';
/// The end of the string.
pub(super) const EOS: u8 = b'e';
/// An ordinary character.
pub(super) const PLAIN: u8 = b'p';
/// A digit in a bound.
pub(super) const DIGIT: u8 = b'd';
/// A back reference.
pub(super) const BACKREF: u8 = b'b';
/// The start of `[.`.
pub(super) const COLLEL: u8 = b'I';
/// The start of `[=`.
pub(super) const ECLASS: u8 = b'E';
/// The start of `[:`.
pub(super) const CCLASS: u8 = b'C';
/// The end of `[.`, `[=` or `[:`.
pub(super) const END: u8 = b'X';
/// An escape that is a character class.
pub(super) const CCLASSS: u8 = b's';
/// An escape that is the complement of a character class.
pub(super) const CCLASSC: u8 = b'c';
/// A `-` in a bracket expression that can delimit a range.
pub(super) const RANGE: u8 = b'R';
/// A lookaround constraint.
pub(super) const LACON: u8 = b'L';
/// An arc that looks ahead for a color.
pub(super) const AHEAD: u8 = b'a';
/// An arc that looks behind for a color.
pub(super) const BEHIND: u8 = b'r';
/// A word boundary.
pub(super) const WBDRY: u8 = b'w';
/// Not a word boundary.
pub(super) const NWBDRY: u8 = b'W';
/// An arc that cannot match anything.
pub(super) const CANTMATCH: u8 = b'x';
/// The beginning of the string, even if it is not the beginning of a line.
pub(super) const SBEGIN: u8 = b'A';
/// The end of the string, even if it is not the end of a line.
pub(super) const SEND: u8 = b'Z';

/// `struct vars`: the state of one compilation.
///
/// It owns the states and the arcs of all NFAs of the compilation, and the
/// tree nodes. A link between them is an index.
pub(super) struct Vars<'a> {
    /// The expression.
    pub(super) pattern: &'a [Chr],
    /// The place of the lexer in `pattern`.
    pub(super) now: usize,
    pub(super) cflags: i32,
    /// The type of the token before `nexttype`.
    pub(super) lasttype: u8,
    /// The type of the next token.
    pub(super) nexttype: u8,
    /// The value of the next token, if it has one.
    pub(super) nextvalue: Chr,
    /// The lexical context: see `regc_lex.rs`.
    pub(super) lexcon: u8,
    /// The number of subexpressions that capture.
    pub(super) nsubexp: i32,
    /// The tree node of each subexpression that captures, or NIL.
    subs: Vec<SubreId>,
    /// `re->re_info`: the `REG_U` bits.
    info: i32,
    pub(super) locale: RegexLocale,
    pub(super) states: Vec<State>,
    pub(super) arcs: Vec<Arc>,
    /// The states and the arcs of freed NFAs.
    pub(super) pool_states: Vec<StateId>,
    pub(super) pool_arcs: Vec<u32>,
    pub(super) nfas: Vec<Nfa>,
    /// The NFA of the whole expression.
    pub(super) nfa: NfaId,
    pub(super) cm: ColorMap,
    /// The color of the newline.
    nlcolor: Color,
    /// A state of the NFA whose out arcs are the word characters, or NIL.
    wordchrs: StateId,
    /// All tree nodes.
    subres: Vec<Subre>,
    /// The chain of free tree nodes, through `child`.
    treefree: SubreId,
    /// The lookaround constraints. The entry 0 is not used.
    lacons: Vec<Subre>,
    /// `REG_MAX_COMPILE_SPACE` limits this count of the space of the NFAs.
    pub(super) spaceused: usize,
    /// The address of the stack when the compilation started.
    stack_base: usize,
}

/// `pg_regcomp`: compiles a regular expression.
pub(super) fn pg_regcomp(string: &[Chr], flags: i32, locale: RegexLocale) -> RegResult<Guts> {
    // Sanity checks.
    if flags & REG_QUOTE != 0 && flags & (REG_ADVANCED | REG_EXPANDED | REG_NEWLINE) != 0 {
        return Err(REG_INVARG);
    }
    if flags & REG_EXTENDED == 0 && flags & REG_ADVF != 0 {
        return Err(REG_INVARG);
    }

    let mut v = Vars {
        pattern: string,
        now: 0,
        cflags: flags,
        lasttype: EMPTY,
        nexttype: EMPTY,
        nextvalue: 0,
        lexcon: 0,
        nsubexp: 0,
        subs: vec![NIL; 10],
        info: 0,
        locale,
        states: Vec::new(),
        arcs: Vec::new(),
        pool_states: Vec::new(),
        pool_arcs: Vec::new(),
        nfas: Vec::new(),
        nfa: 0,
        cm: ColorMap::new(),
        nlcolor: COLORLESS,
        wordchrs: NIL,
        subres: Vec::new(),
        treefree: NIL,
        lacons: Vec::new(),
        spaceused: 0,
        stack_base: stack_address(),
    };
    v.nfa = v.newnfa(false)?;

    // Parsing. `lexstart` also handles the prefixes.
    v.lexstart()?;
    if v.cflags & (REG_NLSTOP | REG_NLANCH) != 0 {
        // Give the newline a color of its own.
        v.nlcolor = v.cm.subcolor(newline())?;
        v.okcolors(v.nfa)?;
    }
    let (init, final_) = (v.nfas[v.nfa].init, v.nfas[v.nfa].final_);
    let tree = v.parse(EOS, PLAIN, init, final_)?;
    assert!(v.see(EOS));

    // Finish the setup of the NFA and of its tree.
    v.specialcolors(v.nfa)?;
    if v.cflags & REG_NOSUB != 0 {
        v.removecaptures(tree);
    }
    let ntree = v.numst(tree, 1);

    // Build the compact NFAs of the tree and of the lookaround constraints.
    v.info |= v.nfatree(tree)?;
    for i in 1..v.lacons.len() {
        let lasub = &v.lacons[i];
        let (begin, end, latype) = (lasub.begin, lasub.end, lasub.latype);
        // A lookbehind constraint gets `.*` in front of its expression.
        let (_, cnfa) = v.nfanode(begin, end, !latype_is_ahead(latype))?;
        v.lacons[i].cnfa = cnfa;
    }
    if v.subres[tree as usize].flags & SHORTER != 0 {
        v.note(REG_USHORTEST);
    }

    // Build the compact NFA of the fast search. The main NFA is not needed
    // any more, so it is the work area.
    v.optimize(v.nfa)?;
    v.makesearch(v.nfa)?;
    let search = v.compact(v.nfa)?;

    // It looks okay: package it up.
    let mut nodes = vec![None; ntree];
    v.movetree(tree, &mut nodes);
    let tree = nodes
        .into_iter()
        .enumerate()
        .map(|(id, node)| match node {
            Some(node) => node,
            // The node 0 does not exist.
            None => {
                assert!(id == 0);
                Subre::new(b'=', 0, NIL, NIL)
            }
        })
        .collect();
    Ok(Guts {
        cflags: v.cflags,
        info: v.info,
        nsub: v.nsubexp as usize,
        tree,
        search,
        ntree,
        cmap: v.cm,
        lacons: v.lacons,
        locale,
    })
}

impl Subre {
    /// A node as `subre` of C sets it up.
    fn new(op: u8, flags: i32, begin: StateId, end: StateId) -> Self {
        assert!(b"=b|.*(".contains(&op));
        Subre {
            op,
            flags,
            latype: -1,
            // The compiler assigns the number later.
            id: 0,
            capno: 0,
            backno: 0,
            min: 1,
            max: 1,
            child: NIL,
            sibling: NIL,
            begin,
            end,
            cnfa: Cnfa::default(),
        }
    }
}

impl Vars<'_> {
    /// `NOTE`: notes a condition that the caller can see in `re_info`.
    pub(super) fn note(&mut self, bits: i32) {
        self.info |= bits;
    }

    /// `SEE`: whether the next token has the type `t`.
    fn see(&self, t: u8) -> bool {
        self.nexttype == t
    }

    /// `EAT`: swallows the next token if it has the type `t`.
    fn eat(&mut self, t: u8) -> RegResult<bool> {
        if !self.see(t) {
            return Ok(false);
        }
        self.next()?;
        Ok(true)
    }

    /// `EMPTYARC`.
    fn emptyarc(&mut self, from: StateId, to: StateId) -> RegResult<()> {
        self.newarc(self.nfa, EMPTY, 0, from, to)
    }

    fn sr(&self, t: SubreId) -> &Subre {
        &self.subres[t as usize]
    }

    fn sr_mut(&mut self, t: SubreId) -> &mut Subre {
        &mut self.subres[t as usize]
    }

    /// `STACK_TOO_DEEP`: whether the recursion must stop.
    ///
    /// PostgreSQL compares its whole stack with `max_stack_depth` (2MB by
    /// default). Here the limit is for the stack that the compilation has
    /// used, so the depth at which a recursion fails is not that of
    /// PostgreSQL.
    // FIXME(pg-stack-depth): PostgreSQL compares the depth of the stack of the
    // process with `max_stack_depth`. Here the depth is from the call that starts
    // the compilation or the execution, and the limit is 1MB, because a thread of
    // the engine can have a stack of only 2MB. A frame of Rust is larger than a
    // frame of C, so fewer levels pass than in PostgreSQL. Measured with the
    // string 'x' (the largest number of levels that passes):
    //
    //   pattern                 PostgreSQL 18   debug build   release build
    //   nested "("              6531            391           1871
    //   nested "(?:"            7683            391           1871
    //   nested "(?=" (at exec)  6120            241           979
    //   "(a)" repeated          10884           439           2338
    //
    // Past the limit the error is that of PostgreSQL (2201B, "regular expression
    // is too complex"). Because the compilation stops sooner, a pattern that
    // PostgreSQL compiles and then refuses when it executes ("regular expression
    // failed: ...", for example 6200 nested "(?=") can be refused here when it
    // compiles ("invalid regular expression: ..."). A function of the engine that
    // gives the stack that is left, with the setting `max_stack_depth`, replaces
    // this check.
    pub(super) fn stack_too_deep(&self) -> bool {
        self.stack_base.abs_diff(stack_address()) > STACK_DEPTH_LIMIT
    }

    /// `makesearch`: turns an NFA into a search NFA, with an implicit `.*?`
    /// in front. The NFA is optimized already.
    fn makesearch(&mut self, nfa: NfaId) -> RegResult<()> {
        let pre = self.nfas[nfa].pre;
        let bos = self.nfas[nfa].bos;

        // No loops are needed if the NFA is anchored.
        let mut a = self.states[pre as usize].outs;
        while a != NIL {
            let arc = &self.arcs[a as usize];
            assert!(arc.type_ == PLAIN);
            if arc.co != bos[0] && arc.co != bos[1] {
                break;
            }
            a = arc.outchain;
        }
        if a != NIL {
            // Add the implicit `.*` in front.
            self.rainbow(nfa, PLAIN, COLORLESS, pre, pre)?;

            // And `^*` and `\A*` too. They are not always necessary, and
            // they do no harm.
            self.newarc(nfa, PLAIN, bos[0], pre, pre)?;
            self.newarc(nfa, PLAIN, bos[1], pre, pre)?;

            // The expression still matches all strings if it did before,
            // but the longest match is now infinite.
            if self.nfas[nfa].flags & MATCHALL != 0 {
                self.nfas[nfa].maxmatchall = DUPINF;
            }
        }

        // Now here is the subtle part. Many expressions have no lookback
        // constraints, so the fact that the automaton was in the pre state
        // says little. The states after it say more. But some of them can
        // have other in arcs: the automaton can make progress and then
        // come back to one of them. Such a state is split into a state
        // with progress and a state without.

        // First, list the states that the pre state and another state
        // reach. A state is in the list when its `tmp` is not NIL. The
        // `tmp` of the first state of the list cannot be the old head of
        // the list, which is NIL, so it is the state itself.
        let mut slist = NIL;
        let mut a = self.states[pre as usize].outs;
        while a != NIL {
            let s = self.arcs[a as usize].to;
            let mut b = self.states[s as usize].ins;
            while b != NIL {
                if self.arcs[b as usize].from != pre {
                    break;
                }
                b = self.arcs[b as usize].inchain;
            }
            if b != NIL && self.states[s as usize].tmp == NIL {
                self.states[s as usize].tmp = if slist != NIL { slist } else { s };
                slist = s;
            }
            a = self.arcs[a as usize].outchain;
        }

        // Do the splits.
        let mut s = slist;
        while s != NIL {
            let s2 = self.newstate(nfa)?;
            self.copyouts(nfa, s, s2)?;
            let mut a = self.states[s as usize].ins;
            while a != NIL {
                let b = self.arcs[a as usize].inchain;
                let from = self.arcs[a as usize].from;
                if from != pre {
                    let (type_, co) = (self.arcs[a as usize].type_, self.arcs[a as usize].co);
                    self.newarc(nfa, type_, co, from, s2)?;
                    self.freearc(nfa, a);
                }
                a = b;
            }
            let tmp = self.states[s as usize].tmp;
            // Clean up on the way.
            self.states[s as usize].tmp = NIL;
            s = if tmp != s { tmp } else { NIL };
        }
        Ok(())
    }

    /// `parse`: parses an expression.
    ///
    /// This is only the top level: the branches that `|` ties together. If
    /// there are more than one, they are the children of a `|` node.
    ///
    /// `stopper` is `EOS` or `)`. `type_` is `LACON` for the expression of
    /// a lookaround constraint, and `PLAIN` otherwise.
    fn parse(
        &mut self,
        stopper: u8,
        type_: u8,
        init: StateId,
        final_: StateId,
    ) -> RegResult<SubreId> {
        assert!(stopper == b')' || stopper == EOS);

        let mut branches = self.subre(b'|', LONGER, init, final_)?;
        let mut lastbranch = NIL;
        loop {
            // A branch, between two states of scaffolding.
            let left = self.newstate(self.nfa)?;
            let right = self.newstate(self.nfa)?;
            self.emptyarc(init, left)?;
            self.emptyarc(right, final_)?;
            let branch = self.parsebranch(stopper, type_, left, right, false)?;
            if lastbranch != NIL {
                self.sr_mut(lastbranch).sibling = branch;
            } else {
                self.sr_mut(branches).child = branch;
            }
            let flags = up(self.sr(branches).flags | self.sr(branch).flags);
            self.sr_mut(branches).flags |= flags;
            lastbranch = branch;
            if !self.eat(b'|')? {
                break;
            }
        }
        assert!(self.see(stopper) || self.see(EOS));

        if !self.see(stopper) {
            assert!(stopper == b')' && self.see(EOS));
            return Err(REG_EPAREN);
        }

        // Optimize out the simple cases.
        if lastbranch == self.sr(branches).child {
            // Only one branch.
            assert!(self.sr(lastbranch).sibling == NIL);
            self.freesrnode(branches);
            branches = lastbranch;
        } else if !messy(self.sr(branches).flags) {
            // No interesting innards.
            let child = self.sr(branches).child;
            self.freesubreandsiblings(child);
            let node = self.sr_mut(branches);
            node.child = NIL;
            node.op = b'=';
        }

        Ok(branches)
    }

    /// `parsebranch`: parses one branch of an expression.
    ///
    /// This mostly manages the concatenation, and works closely with
    /// `parseqatom`. Concatenated things are bundled up as much as
    /// possible. A `.` node is made only when the substructure needs it.
    ///
    /// `partial` says that this is only a part of a branch.
    fn parsebranch(
        &mut self,
        stopper: u8,
        type_: u8,
        left: StateId,
        right: StateId,
        partial: bool,
    ) -> RegResult<SubreId> {
        let mut lp = left;
        let mut seencontent = false;
        // The op `=` is tentative.
        let mut t = self.subre(b'=', 0, left, right)?;
        while !self.see(b'|') && !self.see(stopper) && !self.see(EOS) {
            if seencontent {
                // The implicit concatenation operator.
                lp = self.newstate(self.nfa)?;
                self.moveins(self.nfa, right, lp)?;
            }
            seencontent = true;

            // The recursion in `parseqatom` can swallow the rest of the
            // branch.
            t = self.parseqatom(stopper, type_, lp, right, t)?;
        }

        if !seencontent {
            // An empty branch.
            if !partial {
                self.note(REG_UUNSPEC);
            }
            assert!(lp == left);
            self.emptyarc(left, right)?;
        }

        Ok(t)
    }

    /// `parseqatom`: parses one quantified atom or one constraint.
    ///
    /// The bookkeeping near the end works closely with `parsebranch`. It
    /// has a recursion that can parse the rest of the branch, so the name
    /// of this function is not exact.
    ///
    /// The result is mostly `top`. When this parsed the rest of the branch
    /// and `top` became redundant, the result is a child node instead.
    fn parseqatom(
        &mut self,
        stopper: u8,
        type_: u8,
        lp: StateId,
        rp: StateId,
        mut top: SubreId,
    ) -> RegResult<SubreId> {
        let nfa = self.nfa;
        // The tree of the atom.
        let mut atom = NIL;
        // The new code must be strung between `lp` and `rp`.
        assert!(self.states[lp as usize].nouts == 0);
        assert!(self.states[rp as usize].nins == 0);
        // The number of the capturing parentheses or of the back reference.
        let mut subno = 0usize;

        // An atom or a constraint.
        let mut atomtype = self.nexttype;
        match atomtype {
            // First the constraints, which end with a return.
            b'^' => {
                self.newarc(nfa, b'^', 1, lp, rp)?;
                if self.cflags & REG_NLANCH != 0 {
                    self.newarc(nfa, BEHIND, self.nlcolor, lp, rp)?;
                }
                self.next()?;
                return Ok(top);
            }
            b'$' => {
                self.newarc(nfa, b'$', 1, lp, rp)?;
                if self.cflags & REG_NLANCH != 0 {
                    self.newarc(nfa, AHEAD, self.nlcolor, lp, rp)?;
                }
                self.next()?;
                return Ok(top);
            }
            SBEGIN => {
                // BOL or BOS.
                self.newarc(nfa, b'^', 1, lp, rp)?;
                self.newarc(nfa, b'^', 0, lp, rp)?;
                self.next()?;
                return Ok(top);
            }
            SEND => {
                // EOL or EOS.
                self.newarc(nfa, b'$', 1, lp, rp)?;
                self.newarc(nfa, b'$', 0, lp, rp)?;
                self.next()?;
                return Ok(top);
            }
            b'<' => {
                self.wordchrs()?;
                let s = self.newstate(nfa)?;
                self.nonword(BEHIND, lp, s)?;
                self.word(AHEAD, s, rp)?;
                self.next()?;
                return Ok(top);
            }
            b'>' => {
                self.wordchrs()?;
                let s = self.newstate(nfa)?;
                self.word(BEHIND, lp, s)?;
                self.nonword(AHEAD, s, rp)?;
                self.next()?;
                return Ok(top);
            }
            WBDRY => {
                self.wordchrs()?;
                let s = self.newstate(nfa)?;
                self.nonword(BEHIND, lp, s)?;
                self.word(AHEAD, s, rp)?;
                let s = self.newstate(nfa)?;
                self.word(BEHIND, lp, s)?;
                self.nonword(AHEAD, s, rp)?;
                self.next()?;
                return Ok(top);
            }
            NWBDRY => {
                self.wordchrs()?;
                let s = self.newstate(nfa)?;
                self.word(BEHIND, lp, s)?;
                self.word(AHEAD, s, rp)?;
                let s = self.newstate(nfa)?;
                self.nonword(BEHIND, lp, s)?;
                self.nonword(AHEAD, s, rp)?;
                self.next()?;
                return Ok(top);
            }
            LACON => {
                // A lookaround constraint.
                let latype = self.nextvalue as i32;
                self.next()?;
                let s = self.newstate(nfa)?;
                let s2 = self.newstate(nfa)?;
                let t = self.parse(b')', LACON, s, s2)?;
                // The structure of the tree does not matter.
                self.freesubre(t);
                assert!(self.see(b')'));
                self.next()?;
                self.processlacon(s, s2, latype, lp, rp)?;
                return Ok(top);
            }
            // Then the errors, to get them out of the way.
            b'*' | b'+' | b'?' | b'{' => return Err(REG_BADRPT),
            // Then the plain characters, and small variants of them.
            b')' | PLAIN => {
                if atomtype == b')' {
                    // An unbalanced parenthesis.
                    if self.cflags & REG_ADVANCED != REG_EXTENDED {
                        return Err(REG_EPAREN);
                    }
                    // It is legal in an ERE, by a botch of the
                    // specification.
                    self.note(REG_UPBOTCH);
                }
                self.onechr(self.nextvalue, lp, rp)?;
                self.okcolors(nfa)?;
                self.next()?;
            }
            b'[' => {
                if self.nextvalue == 1 {
                    self.bracket(lp, rp)?;
                } else {
                    self.cbracket(lp, rp)?;
                }
                assert!(self.see(b']'));
                self.next()?;
            }
            CCLASSS => {
                self.charclass(self.nextvalue as usize, lp, rp)?;
                self.okcolors(nfa)?;
                self.next()?;
            }
            CCLASSC => {
                // `charclasscomplement` calls `okcolors` itself.
                self.charclasscomplement(self.nextvalue as usize, lp, rp)?;
                self.next()?;
            }
            b'.' => {
                let but = if self.cflags & REG_NLSTOP != 0 {
                    self.nlcolor
                } else {
                    COLORLESS
                };
                self.rainbow(nfa, PLAIN, but, lp, rp)?;
                self.next()?;
            }
            // And finally the ugly stuff.
            b'(' => {
                // The value of the token says whether the parentheses
                // capture.
                let cap = type_ != LACON && self.nextvalue != 0;
                if cap {
                    self.nsubexp += 1;
                    subno = self.nsubexp as usize;
                    if subno >= self.subs.len() {
                        self.subs.resize(subno * 3 / 2 + 1, NIL);
                    }
                } else {
                    // Something that is not `(`.
                    atomtype = PLAIN;
                }
                self.next()?;

                // Separate end states keep this sub-NFA distinct from what
                // is around it. When a back reference duplicates the
                // sub-NFA, it must get these states and arcs and no
                // others. A duplicate of the sub-NFA from `lp` to `rp`
                // would be wrong, because the code below can add the
                // structure of a quantifier around this atom.
                let s = self.newstate(nfa)?;
                let s2 = self.newstate(nfa)?;
                // These arcs are perhaps not needed, but they keep things
                // connected for now.
                self.emptyarc(lp, s)?;
                self.emptyarc(s2, rp)?;
                atom = self.parse(b')', type_, s, s2)?;
                assert!(self.see(b')'));
                self.next()?;
                if cap {
                    if self.sr(atom).capno == 0 {
                        // The normal case: mark the atom as capturing.
                        let node = self.sr_mut(atom);
                        node.flags |= CAP;
                        node.capno = subno;
                    } else {
                        // Make a wrapper node that does nothing, to handle
                        // `((x))`.
                        let flags = self.sr(atom).flags | CAP;
                        let t = self.subre(b'(', flags, s, s2)?;
                        let node = self.sr_mut(t);
                        node.capno = subno;
                        node.child = atom;
                        atom = t;
                    }
                    assert!(self.subs[subno] == NIL);
                    self.subs[subno] = atom;
                }
                // Everything else waits for a possible `{0}`.
            }
            BACKREF => {
                // The Feature From The Black Lagoon.
                if type_ == LACON {
                    return Err(REG_ESUBREG);
                }
                subno = self.nextvalue as usize;
                assert!(subno > 0);
                let target = self.subs.get(subno).copied().unwrap_or(NIL);
                if target == NIL {
                    return Err(REG_ESUBREG);
                }
                atom = self.subre(b'b', BACKR, lp, rp)?;
                self.sr_mut(atom).backno = subno;
                self.sr_mut(target).flags |= BRUSE;
                // For now, so that there is something.
                self.emptyarc(lp, rp)?;
                self.next()?;
            }
            _ => return Err(REG_ASSERT),
        }

        // A quantifier can follow an atom. `qprefer` is the preference of
        // the quantifier for a short or a long match.
        let (m, n, qprefer);
        match self.nexttype {
            b'*' => {
                m = 0;
                n = DUPINF;
                qprefer = self.quantifier_preference();
                self.next()?;
            }
            b'+' => {
                m = 1;
                n = DUPINF;
                qprefer = self.quantifier_preference();
                self.next()?;
            }
            b'?' => {
                m = 0;
                n = 1;
                qprefer = self.quantifier_preference();
                self.next()?;
            }
            b'{' => {
                self.next()?;
                m = self.scannum()?;
                if self.eat(b',')? {
                    n = if self.see(DIGIT) {
                        self.scannum()?
                    } else {
                        DUPINF
                    };
                    if m > n {
                        return Err(REG_BADBR);
                    }
                    // `{m,n}` has a preference, even if it is `{m,m}`.
                    qprefer = self.quantifier_preference();
                } else {
                    n = m;
                    // `{m}` passes the preference of its operand through.
                    qprefer = 0;
                }
                if !self.see(b'}') {
                    return Err(REG_BADBR);
                }
                self.next()?;
            }
            _ => {
                // No quantifier.
                m = 1;
                n = 1;
                qprefer = 0;
            }
        }

        // An annoying special case: `{0}` or `{0,0}` cancels everything.
        if m == 0 && n == 0 {
            if atom != NIL && self.sr(atom).flags & CAP != 0 {
                // The atom has subexpressions that capture. A later back
                // reference to one of them is legal, if useless, so they
                // must stay. Unlink the atom from `lp` and `rp` and
                // ignore it.
                let (begin, end) = (self.sr(atom).begin, self.sr(atom).end);
                self.delsub(nfa, lp, begin)?;
                self.delsub(nfa, end, rp)?;
            } else {
                // Otherwise the tree nodes can go.
                if atom != NIL {
                    self.freesubre(atom);
                }
                self.delsub(nfa, lp, rp)?;
            }
            self.emptyarc(lp, rp)?;
            return Ok(top);
        }

        // If the case is not messy, avoid the hard part.
        assert!(!messy(self.sr(top).flags));
        let atomflags = if atom != NIL { self.sr(atom).flags } else { 0 };
        let f = self.sr(top).flags | qprefer | atomflags;
        if atomtype != b'(' && atomtype != BACKREF && !messy(up(f)) {
            if !(m == 1 && n == 1) {
                self.repeat(lp, rp, m, n)?;
            }
            if atom != NIL {
                self.freesubre(atom);
            }
            self.sr_mut(top).flags = f;
            return Ok(top);
        }

        // The hard part: something messy. That is capturing parentheses, a
        // back reference, a clash of short and long preferences, or an
        // atom whose substructure has one of those.

        // Now the contents need a tree node even if they are boring.
        if atom == NIL {
            atom = self.subre(b'=', 0, lp, rp)?;
        }

        // For what follows, the atom needs begin and end states of its own,
        // distinct from `lp` and `rp`, so that the structure of the
        // iteration can go around it. An atom in parentheses has such
        // states. (And a capturing node must not change, because it is in
        // `subs` already.) Otherwise more states are needed.
        if self.sr(atom).begin == lp || self.sr(atom).end == rp {
            let s = self.newstate(nfa)?;
            let s2 = self.newstate(nfa)?;
            self.moveouts(nfa, lp, s)?;
            self.moveins(nfa, rp, s2)?;
            let node = self.sr_mut(atom);
            node.begin = s;
            node.end = s2;
        } else {
            // The atom is fine, but it must be disconnected from `lp` and
            // `rp` for now. This removes the EMPTY arcs made above.
            let (begin, end) = (self.sr(atom).begin, self.sr(atom).end);
            self.delsub(nfa, lp, begin)?;
            self.delsub(nfa, end, rp)?;
        }

        // Prepare a skeleton of states for the general case.
        //
        // With no back references, this is wanted:
        //
        // [lp] ---> [s] ---prefix---> ---atom---> ---rest---> [rp]
        //
        // where the prefix is some repetitions of the atom, and the rest
        // is the remainder of the branch. The general case needs:
        //
        // [lp] ---> [s] ---iterator---> [s2] ---rest---> [rp]
        //
        // where the iterator wraps around the atom.
        //
        // The state `s` is made here for both cases. `s2` is made below
        // if it is needed.
        let s = self.newstate(nfa)?;
        self.emptyarc(lp, s)?;

        // Break the remaining expression into `x{...}` and what follows.
        let flags = combine_flags(qprefer, self.sr(atom).flags);
        let t = self.subre(b'.', flags, lp, rp)?;
        self.sr_mut(t).child = atom;
        // The node whose child is the atom.
        let atomparent = t;

        // The recursion that fills the sibling of the child of `t` belongs
        // here, but it must wait until the end. One reason is that the
        // code below can replace the child of `t`.

        // Convert the top node to a concatenation of the prefix (the child
        // of `top`, which covers what was parsed before) and the rest
        // (`t`). The prefix can be empty, in which case this concatenation
        // node is not necessary. To keep things simple, this works in a
        // general way for now, and the nodes that are not needed go below.
        assert!(self.sr(top).op == b'=' && self.sr(top).child == NIL);
        let (topflags, topbegin) = (self.sr(top).flags, self.sr(top).begin);
        let prefix = self.subre(b'=', topflags, topbegin, lp)?;
        let node = self.sr_mut(top);
        node.child = prefix;
        node.op = b'.';
        self.sr_mut(prefix).sibling = t;
        // The flags of `top` are updated later.

        let (atombegin, atomend) = (self.sr(atom).begin, self.sr(atom).end);

        // If the atom is a back reference, now is the time to replicate
        // the sub-NFA.
        if atomtype == BACKREF {
            // Just the EMPTY arc.
            assert!(self.states[atombegin as usize].nouts == 1);
            self.delsub(nfa, atombegin, atomend)?;
            let target = self.subs[subno];
            assert!(target != NIL);

            // And here is why the recursion waits: it needs the filled
            // skeleton, because it can hit a back reference that copies
            // the filled skeleton.
            let (begin, end) = (self.sr(target).begin, self.sr(target).end);
            self.dupnfa(nfa, begin, end, atombegin, atomend)?;

            // The NFA of the back reference node must not enforce any
            // constraint.
            self.removeconstraints(nfa, atombegin, atomend)?;
        }

        // It is quantifier time. An atom that is a back reference deals
        // with quantifiers itself.
        let s2;
        let atomflags = self.sr(atom).flags;
        if atomtype == BACKREF {
            // An empty prefix.
            self.emptyarc(s, atombegin)?;
            // Just stuff everything into the atom.
            self.repeat(atombegin, atomend, m, n)?;
            let node = self.sr_mut(atom);
            node.min = m;
            node.max = n;
            node.flags |= combine_flags(qprefer, atomflags);
            // The rest of the branch can be strung from the end of the
            // atom.
            s2 = atomend;
        } else if m == 1
            && n == 1
            && (qprefer == 0
                || atomflags & (LONGER | SHORTER | MIXED) == 0
                || qprefer == atomflags & (LONGER | SHORTER | MIXED))
        {
            // No quantifier, or a vacuous one: done. An empty prefix.
            self.emptyarc(s, atombegin)?;
            s2 = atomend;
        } else if atomflags & (CAP | BACKR) == 0 {
            // The repeated atom has no captures and no back references, so
            // the places of the submatches of the iteration do not matter,
            // and no iteration node is needed. Make a plain DFA node.
            self.emptyarc(s, atombegin)?;
            self.repeat(atombegin, atomend, m, n)?;
            let f = combine_flags(qprefer, atomflags);
            let t = self.subre(b'=', f, atombegin, atomend)?;
            self.freesubre(atom);
            self.sr_mut(atomparent).child = t;
            s2 = atomend;
        } else if m > 0 && atomflags & BACKR == 0 {
            // With no back references, `x{m,n}` can become `x{m-1,n-1}x`,
            // with capturing parentheses in only the second `x`. This is
            // valid because only the captures of the final iteration of
            // the quantifier matter. It is a win because the left side,
            // free of back references, is a plain DFA node.
            self.dupnfa(nfa, atombegin, atomend, s, atombegin)?;
            assert!(m >= 1 && m != DUPINF && n >= 1);
            self.repeat(s, atombegin, m - 1, if n == DUPINF { n } else { n - 1 })?;
            let f = combine_flags(qprefer, atomflags);
            // The prefix and the atom.
            let t = self.subre(b'.', f, s, atomend)?;
            let child = self.subre(b'=', pref(f), s, atombegin)?;
            self.sr_mut(t).child = child;
            self.sr_mut(child).sibling = atom;
            self.sr_mut(atomparent).child = t;
            s2 = atomend;
        } else {
            // The general case: an iteration node is needed.
            s2 = self.newstate(nfa)?;
            self.moveouts(nfa, atomend, s2)?;
            self.dupnfa(nfa, atombegin, atomend, s, s2)?;
            self.repeat(s, s2, m, n)?;
            let f = combine_flags(qprefer, atomflags);
            let t = self.subre(b'*', f, s, s2)?;
            let node = self.sr_mut(t);
            node.min = m;
            node.max = n;
            node.child = atom;
            self.sr_mut(atomparent).child = t;
            // The rest of the branch is strung from the end state of the
            // iteration.
        }

        // And finally, look after the recursion that waited.
        let t = self.sr(self.sr(top).child).sibling;
        if !(self.see(b'|') || self.see(stopper) || self.see(EOS)) {
            // Parse all the rest of the branch, and make it the sibling of
            // the child of `t`.
            let rest = self.parsebranch(stopper, type_, s2, rp, true)?;
            let tchild = self.sr(t).child;
            self.sr_mut(tchild).sibling = rest;
            assert!(self.see(b'|') || self.see(stopper) || self.see(EOS));

            // Here is the promised update of the flags.
            let flags = combine_flags(self.sr(t).flags, self.sr(rest).flags);
            self.sr_mut(t).flags |= flags;
            let flags = combine_flags(self.sr(top).flags, self.sr(t).flags);
            self.sr_mut(top).flags |= flags;

            // Neither `t` nor `top` can be marked for capture yet.
            assert!(self.sr(t).capno == 0);
            assert!(self.sr(top).capno == 0);

            // Now both `top` and `t` are concatenation nodes. The child
            // of `top` is the prefix of the branch, and its sibling is
            // `t`. The child of `t` is the messy atom (with the structure
            // of its quantifier if needed), and its sibling is the rest
            // of the branch.
            //
            // If the messy atom was the first thing in the branch, the
            // child of `top` is vacuous, and one level of concatenation
            // can go.
            let topchild = self.sr(top).child;
            assert!(self.sr(topchild).op == b'=');
            if self.sr(topchild).begin == self.sr(topchild).end {
                assert!(!messy(self.sr(topchild).flags));
                self.freesubre(topchild);
                self.sr_mut(top).child = tchild;
                self.freesrnode(t);
            } else if self.sr(tchild).op == b'='
                && self.sr(rest).op == b'='
                && !messy(up(self.sr(tchild).flags | self.sr(rest).flags))
            {
                // Otherwise, the child of `t` can be not messy in itself:
                // it was messy because its greediness conflicts with what
                // was before it. Then the child of `t` and the rest of
                // the branch together can also be not messy, and one
                // plain DFA node can replace the concatenation.
                let flags = combine_flags(self.sr(tchild).flags, self.sr(rest).flags);
                let node = self.sr_mut(t);
                node.op = b'=';
                node.flags = flags;
                self.freesubreandsiblings(tchild);
                self.sr_mut(t).child = NIL;
            }
        } else {
            // Nothing is left in the branch, so the second concatenation
            // node `t` is not needed. Link `s2` straight to `rp`.
            self.emptyarc(s2, rp)?;
            let tchild = self.sr(t).child;
            let topchild = self.sr(top).child;
            self.sr_mut(topchild).sibling = tchild;
            let flags = combine_flags(self.sr(top).flags, self.sr(tchild).flags);
            self.sr_mut(top).flags |= flags;
            self.freesrnode(t);

            // Again, the child of `top` can be vacuous, if the messy atom
            // was the only thing in the branch. Then no concatenation is
            // needed at all: the sibling replaces `top`.
            assert!(self.sr(topchild).op == b'=');
            if self.sr(topchild).begin == self.sr(topchild).end {
                assert!(!messy(self.sr(topchild).flags));
                self.sr_mut(topchild).sibling = NIL;
                self.freesubre(top);
                top = tchild;
            }
        }

        Ok(top)
    }

    /// The preference of the quantifier that is the next token: its value
    /// says whether it is greedy.
    fn quantifier_preference(&self) -> i32 {
        if self.nextvalue != 0 {
            LONGER
        } else {
            SHORTER
        }
    }

    /// `nonword`: makes the arcs for a character that is not a word
    /// character, ahead or behind. `dir` is AHEAD or BEHIND.
    fn nonword(&mut self, dir: u8, lp: StateId, rp: StateId) -> RegResult<()> {
        assert!(dir == AHEAD || dir == BEHIND);
        let anchor = if dir == AHEAD { b'$' } else { b'^' };
        self.newarc(self.nfa, anchor, 1, lp, rp)?;
        self.newarc(self.nfa, anchor, 0, lp, rp)?;
        // The newline needs no special attention.
        self.colorcomplement(self.nfa, dir, self.wordchrs, lp, rp)
    }

    /// `word`: makes the arcs for a word character ahead or behind. `dir`
    /// is AHEAD or BEHIND.
    fn word(&mut self, dir: u8, lp: StateId, rp: StateId) -> RegResult<()> {
        assert!(dir == AHEAD || dir == BEHIND);
        // The newline needs no special attention.
        self.cloneouts(self.nfa, self.wordchrs, lp, rp, dir)
    }

    /// `charclass`: makes the arcs for a character class.
    ///
    /// This is for atoms (`\w` and the like) and for elements of bracket
    /// expressions. The caller calls `okcolors` at the end of the atom or
    /// of the bracket expression.
    fn charclass(&mut self, cls: usize, lp: StateId, rp: StateId) -> RegResult<()> {
        self.note(REG_ULOCALE);
        let cv = self.cclasscvec(cls, self.cflags & REG_ICASE != 0);

        // Build the arcs. This can split colors.
        self.subcolorcvec(&cv, lp, rp)
    }

    /// `charclasscomplement`: makes the arcs for the complement of a
    /// character class.
    ///
    /// This is for atoms (`\W` and the like) and for elements of bracket
    /// expressions. In a bracket expression, the caller makes sure that no
    /// subcolor is open when it calls this.
    fn charclasscomplement(&mut self, cls: usize, lp: StateId, rp: StateId) -> RegResult<()> {
        // A dummy state to hang temporary arcs on.
        let cstate = self.newstate(self.nfa)?;

        self.note(REG_ULOCALE);
        let cv = self.cclasscvec(cls, self.cflags & REG_ICASE != 0);

        // Build the arcs of the character class. This can split colors.
        self.subcolorcvec(&cv, cstate, cstate)?;

        // Clean up the subcolors in the set of arcs.
        self.okcolors(self.nfa)?;

        // Now build the arcs for the complement of the character class.
        self.colorcomplement(self.nfa, PLAIN, cstate, lp, rp)?;

        // Clean up the dummy state.
        self.dropstate(self.nfa, cstate);
        Ok(())
    }

    /// `scannum`: scans a number, which is at most `DUPMAX`.
    fn scannum(&mut self) -> RegResult<i32> {
        let mut n = 0;
        while self.see(DIGIT) && n < DUPMAX {
            n = n * 10 + self.nextvalue as i32;
            self.next()?;
        }
        if self.see(DIGIT) || n > DUPMAX {
            return Err(REG_BADBR);
        }
        Ok(n)
    }

    /// `repeat`: replicates a sub-NFA for a quantifier.
    ///
    /// The sub-NFA from `lp` to `rp` becomes `m` to `n` repetitions of what
    /// it was.
    fn repeat(&mut self, lp: StateId, rp: StateId, m: i32, n: i32) -> RegResult<()> {
        const SOME: i32 = 2;
        const INF: i32 = 3;
        let reduce = |x: i32| {
            if x == DUPINF {
                INF
            } else if x > 1 {
                SOME
            } else {
                x
            }
        };
        let nfa = self.nfa;

        match (reduce(m), reduce(n)) {
            // The empty string.
            (0, 0) => {
                self.delsub(nfa, lp, rp)?;
                self.emptyarc(lp, rp)
            }
            // Do as `x|`.
            (0, 1) => self.emptyarc(lp, rp),
            // Do as `x{1,n}|`.
            (0, SOME) => {
                self.repeat(lp, rp, 1, n)?;
                self.emptyarc(lp, rp)
            }
            // Loop `x` around.
            (0, INF) => {
                let s = self.newstate(nfa)?;
                self.moveouts(nfa, lp, s)?;
                self.moveins(nfa, rp, s)?;
                self.emptyarc(lp, s)?;
                self.emptyarc(s, rp)
            }
            // No action is required.
            (1, 1) => Ok(()),
            // Do as `x{0,n-1}x`, which is `(x{1,n-1}|)x`.
            (1, SOME) => {
                let s = self.newstate(nfa)?;
                self.moveouts(nfa, lp, s)?;
                self.dupnfa(nfa, s, rp, lp, s)?;
                self.repeat(lp, s, 1, n - 1)?;
                self.emptyarc(lp, s)
            }
            // Add an arc that loops back.
            (1, INF) => {
                let s = self.newstate(nfa)?;
                let s2 = self.newstate(nfa)?;
                self.moveouts(nfa, lp, s)?;
                self.moveins(nfa, rp, s2)?;
                self.emptyarc(lp, s)?;
                self.emptyarc(s2, rp)?;
                self.emptyarc(s2, s)
            }
            // Do as `x{m-1,n-1}x`.
            (SOME, SOME) => {
                let s = self.newstate(nfa)?;
                self.moveouts(nfa, lp, s)?;
                self.dupnfa(nfa, s, rp, lp, s)?;
                self.repeat(lp, s, m - 1, n - 1)
            }
            // Do as `x{m-1,}x`.
            (SOME, INF) => {
                let s = self.newstate(nfa)?;
                self.moveouts(nfa, lp, s)?;
                self.dupnfa(nfa, s, rp, lp, s)?;
                self.repeat(lp, s, m - 1, n)
            }
            _ => Err(REG_ASSERT),
        }
    }

    /// `bracket`: handles a bracket expression that is not complemented.
    /// `cbracket` also calls it for one that is.
    fn bracket(&mut self, lp: StateId, rp: StateId) -> RegResult<()> {
        // A complemented character class (such as `\W`) cannot be done
        // while the bracket expression is scanned: the bookkeeping of the
        // colors gets confused. Remember them here, and do them at the end.
        let mut have_cclassc = [false; NUM_CCLASSES];

        assert!(self.see(b'['));
        self.next()?;
        while !self.see(b']') && !self.see(EOS) {
            self.brackpart(lp, rp, &mut have_cclassc)?;
        }
        assert!(self.see(b']'));

        // Close the open subcolors of the positive elements.
        self.okcolors(self.nfa)?;

        // Now handle the complemented elements.
        let mut any_cclassc = false;
        for (cls, &have) in have_cclassc.iter().enumerate() {
            if have {
                self.charclasscomplement(cls, lp, rp)?;
                any_cclassc = true;
            }
        }

        // A complemented element is the only way in which the result can
        // get an arc of all colors. So only then, see if the bracket
        // expression can become a rainbow.
        if any_cclassc {
            self.optimizebracket(lp, rp)?;
        }
        Ok(())
    }

    /// `cbracket`: handles a complemented bracket expression.
    ///
    /// It calls `bracket` with dummy end states and complements the result.
    fn cbracket(&mut self, lp: StateId, rp: StateId) -> RegResult<()> {
        let nfa = self.nfa;
        let left = self.newstate(nfa)?;
        let right = self.newstate(nfa)?;

        self.bracket(left, right)?;

        // With REG_NLSTOP, the newline is not part of the result.
        if self.cflags & REG_NLSTOP != 0 {
            self.newarc(nfa, PLAIN, self.nlcolor, left, right)?;
        }

        // All out arcs of `lp` will be the arcs made here.
        assert!(self.states[lp as usize].nouts == 0);

        // The result of `colorcomplement` cannot be a rainbow, because an
        // empty bracket expression is not allowed. So `optimizebracket`
        // has nothing to do here.
        self.colorcomplement(nfa, PLAIN, left, lp, rp)?;
        self.dropstate(nfa, left);
        assert!(self.states[right as usize].nins == 0);
        self.freestate(nfa, right);
        Ok(())
    }

    /// `brackpart`: handles one item, or one range, of a bracket
    /// expression.
    fn brackpart(
        &mut self,
        lp: StateId,
        rp: StateId,
        have_cclassc: &mut [bool; NUM_CCLASSES],
    ) -> RegResult<()> {
        let pattern = self.pattern;
        let cases = self.cflags & REG_ICASE != 0;

        // Parse something, get rid of the special cases, take shortcuts.
        let startc;
        match self.nexttype {
            // `a-b-c` or another botch.
            RANGE => return Err(REG_ERANGE),
            PLAIN => {
                startc = self.nextvalue;
                self.next()?;
                // A shortcut for an ordinary character that starts no
                // range.
                if !self.see(RANGE) {
                    return self.onechr(startc, lp, rp);
                }
            }
            COLLEL => {
                let startp = self.now;
                let endp = self.scanplain()?;
                if startp >= endp {
                    return Err(REG_ECOLLATE);
                }
                startc = self.element(&pattern[startp..endp])?;
            }
            ECLASS => {
                let startp = self.now;
                let endp = self.scanplain()?;
                if startp >= endp {
                    return Err(REG_ECOLLATE);
                }
                let c = self.element(&pattern[startp..endp])?;
                let cv = self.eclass(c, cases);
                return self.subcolorcvec(&cv, lp, rp);
            }
            CCLASS => {
                let startp = self.now;
                let endp = self.scanplain()?;
                if startp >= endp {
                    return Err(REG_ECTYPE);
                }
                let cls = lookupcclass(&pattern[startp..endp])?;
                return self.charclass(cls, lp, rp);
            }
            CCLASSS => {
                self.charclass(self.nextvalue as usize, lp, rp)?;
                return self.next();
            }
            CCLASSC => {
                // `charclasscomplement` cannot run now.
                have_cclassc[self.nextvalue as usize] = true;
                return self.next();
            }
            _ => return Err(REG_ASSERT),
        }

        let endc;
        if self.see(RANGE) {
            self.next()?;
            match self.nexttype {
                PLAIN | RANGE => {
                    endc = self.nextvalue;
                    self.next()?;
                }
                COLLEL => {
                    let startp = self.now;
                    let endp = self.scanplain()?;
                    if startp >= endp {
                        return Err(REG_ECOLLATE);
                    }
                    endc = self.element(&pattern[startp..endp])?;
                }
                _ => return Err(REG_ERANGE),
            }
        } else {
            endc = startc;
        }

        // Ranges are not portable. Standard C does guarantee that the
        // digits are contiguous, but an exception for them is too
        // complicated.
        if startc != endc {
            self.note(REG_UUNPORT);
        }
        let cv = self.range(startc, endc, cases)?;
        self.subcolorcvec(&cv, lp, rp)
    }

    /// `scanplain`: scans the PLAIN contents of `[.`, `[=` or `[:`. The
    /// result is the place just after the end of the sequence.
    ///
    /// Some trickery in the lexer knows that this does not look past the
    /// final bracket of the `[.` and the like.
    fn scanplain(&mut self) -> RegResult<usize> {
        assert!(self.see(COLLEL) || self.see(ECLASS) || self.see(CCLASS));
        self.next()?;

        let mut endp = self.now;
        while self.see(PLAIN) {
            endp = self.now;
            self.next()?;
        }

        assert!(self.see(END));
        self.next()?;

        Ok(endp)
    }

    /// `onechr`: makes the arcs for a plain character, and for its case
    /// variants if the case does not matter.
    fn onechr(&mut self, c: Chr, lp: StateId, rp: StateId) -> RegResult<()> {
        if self.cflags & REG_ICASE == 0 {
            let mut lastsubcolor = COLORLESS;
            return self.subcoloronechr(c, lp, rp, &mut lastsubcolor);
        }

        // Rats, the general case is needed anyway.
        let cv = self.allcases(c);
        self.subcolorcvec(&cv, lp, rp)
    }

    /// `optimizebracket`: converts a bracket expression to RAINBOW if it
    /// can.
    ///
    /// A case such as `[\s\S]` makes a set of arcs of all colors. One
    /// RAINBOW arc replaces them. This is a silly way to write `.`, but it
    /// is common in other flavors of regular expressions.
    fn optimizebracket(&mut self, lp: StateId, rp: StateId) -> RegResult<()> {
        // Mark the colors of the out arcs of `lp`. They are all plain arcs
        // to `rp`, and none is RAINBOW. (There are no pseudocolors yet.)
        let mut a = self.states[lp as usize].outs;
        while a != NIL {
            let arc = &self.arcs[a as usize];
            assert!(arc.type_ == PLAIN);
            assert!(arc.co >= 0);
            assert!(arc.to == rp);
            let cd = &mut self.cm.cd[arc.co as usize];
            assert!(!cd.unused() && cd.flags & PSEUDO == 0);
            cd.flags |= COLMARK;
            a = arc.outchain;
        }

        // Scan the colors, clear the marks, and look for a live color with
        // no mark.
        let mut israinbow = true;
        for cd in &mut self.cm.cd[..=self.cm.max] {
            if cd.flags & COLMARK != 0 {
                cd.flags &= !COLMARK;
            } else if !cd.unused() && cd.flags & PSEUDO == 0 {
                israinbow = false;
            }
        }

        // Nothing to do if not all colors have arcs.
        if !israinbow {
            return Ok(());
        }

        // Drop the arcs and replace them with a rainbow.
        loop {
            let a = self.states[lp as usize].outs;
            if a == NIL {
                break;
            }
            self.freearc(self.nfa, a);
        }
        self.newarc(self.nfa, PLAIN, RAINBOW, lp, rp)
    }

    /// `wordchrs`: sets up the list of word characters for the word
    /// boundaries, if it is not there yet.
    ///
    /// The list is a bunch of arcs from a state, which has no other use,
    /// to itself.
    ///
    /// No subcolor can be open when this runs, or the list would confuse
    /// the bookkeeping of the colors.
    fn wordchrs(&mut self) -> RegResult<()> {
        if self.wordchrs != NIL {
            // Done already.
            return Ok(());
        }

        // A dummy state to hang the arcs on.
        let cstate = self.newstate(self.nfa)?;

        self.note(REG_ULOCALE);
        let cv = self.cclasscvec(CC_WORD, self.cflags & REG_ICASE != 0);

        // Build the arcs. This can split colors.
        self.subcolorcvec(&cv, cstate, cstate)?;

        // Close the new open subcolors, so that the list is self-contained.
        self.okcolors(self.nfa)?;

        self.wordchrs = cstate;
        Ok(())
    }

    /// `processlacon`: makes the NFA representation of a lookaround
    /// constraint.
    ///
    /// The general case is a constraint node and a LACON arc. Some cases
    /// can be optimized. `begin` and `end` are the ends of the parsed
    /// expression of the constraint, and the result hangs on `lp` and `rp`.
    fn processlacon(
        &mut self,
        begin: StateId,
        end: StateId,
        latype: i32,
        lp: StateId,
        rp: StateId,
    ) -> RegResult<()> {
        let nfa = self.nfa;

        // Check for an expression that is one plain color arc, or a set of
        // them. That is typically one character or a bracket expression.
        let s1 = self.single_color_transition(begin, end);
        if s1 != NIL {
            match latype {
                // A lookahead for the set of colors C becomes AHEAD(C).
                LATYPE_AHEAD_POS => return self.cloneouts(nfa, s1, lp, rp, AHEAD),
                // A negative lookahead becomes AHEAD(^C)|$.
                LATYPE_AHEAD_NEG => {
                    self.colorcomplement(nfa, AHEAD, s1, lp, rp)?;
                    self.newarc(nfa, b'$', 1, lp, rp)?;
                    return self.newarc(nfa, b'$', 0, lp, rp);
                }
                // A lookbehind becomes BEHIND(C).
                LATYPE_BEHIND_POS => return self.cloneouts(nfa, s1, lp, rp, BEHIND),
                // A negative lookbehind becomes BEHIND(^C)|^.
                LATYPE_BEHIND_NEG => {
                    self.colorcomplement(nfa, BEHIND, s1, lp, rp)?;
                    self.newarc(nfa, b'^', 1, lp, rp)?;
                    return self.newarc(nfa, b'^', 0, lp, rp);
                }
                _ => unreachable!("the lookaround constraint type {latype}"),
            }
        }

        // The general case: a constraint node and an arc.
        let n = self.newlacon(begin, end, latype)?;
        self.newarc(nfa, LACON, n, lp, rp)
    }

    /// `subre`: allocates a tree node.
    fn subre(&mut self, op: u8, flags: i32, begin: StateId, end: StateId) -> RegResult<SubreId> {
        // This check for a deep stack is enough to protect `parse` and the
        // functions that recurse with it.
        if self.stack_too_deep() {
            return Err(REG_ETOOBIG);
        }

        let node = Subre::new(op, flags, begin, end);
        let ret = self.treefree;
        if ret != NIL {
            self.treefree = self.sr(ret).child;
            *self.sr_mut(ret) = node;
            Ok(ret)
        } else {
            self.subres.push(node);
            Ok((self.subres.len() - 1) as SubreId)
        }
    }

    /// `freesubre`: frees a subtree: the node and its children, but not
    /// its siblings.
    fn freesubre(&mut self, sr: SubreId) {
        let child = self.sr(sr).child;
        if child != NIL {
            self.freesubreandsiblings(child);
        }
        self.freesrnode(sr);
    }

    /// `freesubreandsiblings`: frees a subtree and the siblings after it.
    fn freesubreandsiblings(&mut self, mut sr: SubreId) {
        while sr != NIL {
            let next = self.sr(sr).sibling;
            self.freesubre(sr);
            sr = next;
        }
    }

    /// `freesrnode`: frees one tree node, for `subre` to use again.
    fn freesrnode(&mut self, sr: SubreId) {
        let treefree = self.treefree;
        let node = self.sr_mut(sr);
        node.cnfa = Cnfa::default();
        node.flags = 0;
        node.sibling = NIL;
        node.begin = NIL;
        node.end = NIL;
        node.child = treefree;
        self.treefree = sr;
    }

    /// `removecaptures`: removes the capture nodes that are not needed.
    ///
    /// The caller does not want the matches of subexpressions (REG_NOSUB).
    /// So the capture mark can go from each node that no back reference
    /// refers to, and what is not messy any more becomes simple.
    fn removecaptures(&mut self, t: SubreId) {
        // If this node is not the target of a back reference, clear its
        // capture number, and clear the CAP flag for now.
        if self.sr(t).flags & BRUSE == 0 {
            let node = self.sr_mut(t);
            node.capno = 0;
            node.flags &= !CAP;
        }

        // Now recurse to the children.
        let mut t2 = self.sr(t).child;
        while t2 != NIL {
            self.removecaptures(t2);
            // Give the CAP flag of the child back, if it is still set.
            if self.sr(t2).flags & CAP != 0 {
                self.sr_mut(t).flags |= CAP;
            }
            t2 = self.sr(t2).sibling;
        }

        // If the node now has no captures and no back references, the
        // bounds of its submatches do not matter, and it becomes a simple
        // DFA node. (A MIXED greediness of the children is no obstacle
        // here, so this does not use `messy`.)
        if self.sr(t).flags & (CAP | BACKR) == 0 {
            let child = self.sr(t).child;
            if child != NIL {
                self.freesubreandsiblings(child);
            }
            let node = self.sr_mut(t);
            node.child = NIL;
            node.op = b'=';
            node.flags &= !MIXED;
        }
    }

    /// `numst`: numbers the tree nodes. `start` is the number of `t`, and
    /// the result is the next number.
    fn numst(&mut self, t: SubreId, start: usize) -> usize {
        let mut i = start;
        self.sr_mut(t).id = i;
        i += 1;
        let mut t2 = self.sr(t).child;
        while t2 != NIL {
            i = self.numst(t2, i);
            t2 = self.sr(t2).sibling;
        }
        i
    }

    /// Moves the tree of `t` to `nodes`, where each node is at the index
    /// that is its number, and links to other nodes by their numbers.
    ///
    /// This does the job of `markst` and `cleanst`: the nodes that are not
    /// in the tree stay behind.
    fn movetree(&mut self, t: SubreId, nodes: &mut [Option<Subre>]) {
        let cnfa = std::mem::take(&mut self.sr_mut(t).cnfa);
        let node = self.sr(t);
        let (child, sibling) = (node.child, node.sibling);
        let number = |t: SubreId| {
            if t == NIL {
                NIL
            } else {
                self.sr(t).id as SubreId
            }
        };
        let id = node.id;
        assert!(nodes[id].is_none());
        nodes[id] = Some(Subre {
            child: number(child),
            sibling: number(sibling),
            // The executor does not use the states of the NFA.
            begin: NIL,
            end: NIL,
            cnfa,
            ..node.clone()
        });

        let mut t2 = child;
        while t2 != NIL {
            self.movetree(t2, nodes);
            t2 = self.sr(t2).sibling;
        }
    }

    /// `nfatree`: turns a subtree into a tree of compact NFAs. The result
    /// is what `optimize` found for the top node.
    fn nfatree(&mut self, t: SubreId) -> RegResult<i32> {
        assert!(self.sr(t).begin != NIL);

        let mut t2 = self.sr(t).child;
        while t2 != NIL {
            self.nfatree(t2)?;
            t2 = self.sr(t2).sibling;
        }

        let (begin, end) = (self.sr(t).begin, self.sr(t).end);
        let (info, cnfa) = self.nfanode(begin, end, false)?;
        self.sr_mut(t).cnfa = cnfa;
        Ok(info)
    }

    /// `nfanode`: makes the compact NFA of the sub-NFA from `begin` to
    /// `end`, for a tree node or a lookaround constraint. The result also
    /// has what `optimize` found.
    ///
    /// With `converttosearch`, the NFA becomes a search NFA.
    fn nfanode(
        &mut self,
        begin: StateId,
        end: StateId,
        converttosearch: bool,
    ) -> RegResult<(i32, Cnfa)> {
        assert!(begin != NIL);

        let nfa = self.newnfa(true)?;
        let (init, final_) = (self.nfas[nfa].init, self.nfas[nfa].final_);
        self.dupnfa(nfa, begin, end, init, final_)?;
        self.nfas[nfa].flags = self.nfas[self.nfa].flags;
        self.specialcolors(nfa)?;
        let info = self.optimize(nfa)?;
        if converttosearch {
            self.makesearch(nfa)?;
        }
        let cnfa = self.compact(nfa)?;

        self.freenfa(nfa);
        Ok((info, cnfa))
    }

    /// `newlacon`: allocates a lookaround constraint. The result is its
    /// number, as the color of a LACON arc.
    fn newlacon(&mut self, begin: StateId, end: StateId, latype: i32) -> RegResult<Color> {
        if self.lacons.is_empty() {
            // The entry 0 is not used.
            self.lacons.push(Subre::new(b'=', 0, NIL, NIL));
        }
        // C converts the number to a color with no check. No expression
        // that fits in memory has this many constraints.
        let Ok(n) = Color::try_from(self.lacons.len()) else {
            return Err(REG_ECOLORS);
        };
        let mut sub = Subre::new(b'=', 0, begin, end);
        sub.latype = latype;
        self.lacons.push(sub);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::regex::{REG_BADPAT, REG_EBRACK, REG_EESCAPE};

    fn compile(pattern: &str, flags: i32) -> RegResult<Guts> {
        let chrs: Vec<Chr> = pattern.chars().map(Chr::from).collect();
        pg_regcomp(&chrs, flags, RegexLocale::C)
    }

    fn error_of(pattern: &str) -> i32 {
        compile(pattern, REG_ADVANCED).map(|_| ()).unwrap_err()
    }

    #[test]
    fn compiles_expressions() {
        for pattern in [
            "",
            "a",
            "abc",
            "a|b",
            "a*b+c?",
            "(a)(b)\\1",
            "(?:ab)+?c",
            "[a-z]+[^0-9]",
            "\\d+\\s*\\w",
            "\\mfoo\\M",
            "^a.*z$",
            "(?=a)b",
            "(?!ab)c",
            "(?<=ab)c",
            "(?<!a)b",
            "a{2,5}",
            "(a|b)*?c{3}",
            "[[:alpha:]][[:digit:]]",
            "(a*)*",
            "((a)|(b))+\\2",
            "x{0}",
            "(a){0}",
            "[\\s\\S]",
            "\\y\\Y",
            "(?i)AbC",
            "***=a.b",
        ] {
            if let Err(error) = compile(pattern, REG_ADVANCED) {
                panic!("{pattern}: error {error}");
            }
        }
    }

    #[test]
    fn reports_errors() {
        assert_eq!(error_of("("), REG_EPAREN);
        assert_eq!(error_of("a)"), REG_EPAREN);
        assert_eq!(error_of("[a"), REG_EBRACK);
        assert_eq!(error_of("a{2,1}"), REG_BADBR);
        assert_eq!(error_of("*a"), REG_BADRPT);
        assert_eq!(error_of("a**"), REG_BADRPT);
        assert_eq!(error_of("\\1"), REG_ESUBREG);
        assert_eq!(error_of("(a)\\2"), REG_ESUBREG);
        assert_eq!(error_of("a\\"), REG_EESCAPE);
        assert_eq!(error_of("[b-a]"), REG_ERANGE);
        assert_eq!(error_of("[[:nope:]]"), REG_ECTYPE);
        assert_eq!(error_of("[[.nope.]]"), REG_ECOLLATE);
        assert_eq!(error_of("a{256}"), REG_BADBR);
        assert_eq!(error_of("***?"), REG_BADPAT);
        assert_eq!(
            compile("a", REG_QUOTE | REG_ADVANCED).map(|_| ()),
            Err(REG_INVARG)
        );
    }

    // What PostgreSQL 18 with `max_stack_depth` 2MB compiles, and what is
    // one character too long for it.
    #[test]
    fn the_longest_literal() {
        let wrapped = |before: &str, n: usize, after: &str| {
            let pattern = format!("{before}{}{after}", "a".repeat(n));
            compile(&pattern, REG_ADVANCED).map(|_| ())
        };
        assert_eq!(wrapped("", 32654, ""), Ok(()));
        assert_eq!(wrapped("", 32655, ""), Err(REG_ETOOBIG));
        assert_eq!(wrapped("(", 32651, ")"), Ok(()));
        assert_eq!(wrapped("(", 32652, ")"), Err(REG_ETOOBIG));
        assert_eq!(wrapped("(?:", 32650, ")"), Ok(()));
        assert_eq!(wrapped("(?:", 32651, ")"), Err(REG_ETOOBIG));
        assert_eq!(wrapped("(?=", 32653, ")x"), Ok(()));
        assert_eq!(wrapped("(?=", 32654, ")x"), Err(REG_ETOOBIG));
    }

    // `REG_MAX_COMPILE_SPACE`: PostgreSQL 18 compiles 1543 times `a?`, and
    // fails on 1544 times.
    #[test]
    fn the_compile_space() {
        assert!(compile(&"a?".repeat(1543), REG_ADVANCED).is_ok());
        assert_eq!(error_of(&"a?".repeat(1544)), REG_ETOOBIG);
    }

    // The parser recurses for each level of parentheses. It must fail
    // before the stack of the thread ends. PostgreSQL 18 compiles 6531
    // levels. The limit here depends on the stack frames of the build.
    #[test]
    fn the_deepest_nesting() {
        let nested = |n: usize| format!("{}a{}", "(".repeat(n), ")".repeat(n));
        assert!(compile(&nested(200), REG_ADVANCED).is_ok());
        assert_eq!(error_of(&nested(100_000)), REG_ETOOBIG);
    }
}
