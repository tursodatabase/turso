//! The data structures of the engine: a port of
//! `src/include/regex/regguts.h` and `regcustom.h`.
//!
//! C links states, arcs and tree nodes with pointers. Here each lives in a
//! vector, and a link is an index. [NIL] is the null pointer.

use super::locale::RegexLocale;
use super::Chr;

/// A failure of the engine: one of the `REG_` error codes.
pub(super) type RegResult<T> = Result<T, i32>;

/// The largest count in a bounded quantifier (`_POSIX2_RE_DUP_MAX`).
pub(super) const DUPMAX: i32 = 255;
/// The count that means "no upper limit".
pub(super) const DUPINF: i32 = DUPMAX + 1;

// The types of lookaround constraints.
pub(super) const LATYPE_AHEAD_POS: i32 = 0o3;
pub(super) const LATYPE_AHEAD_NEG: i32 = 0o2;
pub(super) const LATYPE_BEHIND_POS: i32 = 0o1;
pub(super) const LATYPE_BEHIND_NEG: i32 = 0o0;

pub(super) fn latype_is_pos(latype: i32) -> bool {
    latype & 0o1 != 0
}

pub(super) fn latype_is_ahead(latype: i32) -> bool {
    latype & 0o2 != 0
}

// The character classes that the engine knows (`enum char_classes`).
pub(super) const CC_ALNUM: usize = 0;
pub(super) const CC_ALPHA: usize = 1;
pub(super) const CC_ASCII: usize = 2;
pub(super) const CC_BLANK: usize = 3;
pub(super) const CC_CNTRL: usize = 4;
pub(super) const CC_DIGIT: usize = 5;
pub(super) const CC_GRAPH: usize = 6;
pub(super) const CC_LOWER: usize = 7;
pub(super) const CC_PRINT: usize = 8;
pub(super) const CC_PUNCT: usize = 9;
pub(super) const CC_SPACE: usize = 10;
pub(super) const CC_UPPER: usize = 11;
pub(super) const CC_XDIGIT: usize = 12;
pub(super) const CC_WORD: usize = 13;
pub(super) const NUM_CCLASSES: usize = 14;

/// The largest character.
const CHR_MAX: Chr = 0x7fff_fffe;

pub(super) fn chr_is_in_range(c: Chr) -> bool {
    c <= CHR_MAX
}

/// The largest character whose color is in the simple array of the color
/// map. A character above it is looked up in the ranges of the map.
pub(super) const MAX_SIMPLE_CHR: Chr = 0x7FF;

/// The color of a character: its equivalence class in one expression.
pub(super) type Color = i16;
pub(super) const MAX_COLOR: i32 = 32767;
/// The color that no character has.
pub(super) const COLORLESS: Color = -1;
/// The color of an arc that matches every color except the pseudocolors.
pub(super) const RAINBOW: Color = -2;
/// The color that every character starts with.
pub(super) const WHITE: Color = 0;

/// The null link.
pub(super) const NIL: u32 = u32::MAX;
/// The index of a state in the vector of states.
pub(super) type StateId = u32;
/// The index of an arc in the vector of arcs.
pub(super) type ArcId = u32;
/// The index of an NFA in the vector of NFAs.
pub(super) type NfaId = usize;
/// The index of a tree node in the vector of tree nodes.
pub(super) type SubreId = u32;

/// The value of [ColorDesc::sub] when the color has no open subcolor.
pub(super) const NOSUB: Color = COLORLESS;
/// The color is free.
pub(super) const FREECOL: u8 = 0o1;
/// The color is a pseudocolor: no character has it.
pub(super) const PSEUDO: u8 = 0o2;
/// A mark that one function sets and clears.
pub(super) const COLMARK: u8 = 0o4;

/// `struct colordesc`: what the compiler knows about one color.
#[derive(Debug, Clone)]
pub(super) struct ColorDesc {
    /// The number of simple characters of this color.
    pub(super) nschrs: i32,
    /// The number of entries of the high map of this color.
    pub(super) nuchrs: i32,
    /// The open subcolor, or the next free color when this one is free.
    pub(super) sub: Color,
    /// The chain of the arcs of this color.
    pub(super) arcs: ArcId,
    /// The simple character that got this color first.
    pub(super) firstchr: Chr,
    pub(super) flags: u8,
}

impl ColorDesc {
    pub(super) fn unused(&self) -> bool {
        self.flags & FREECOL != 0
    }
}

/// `colormaprange`: the characters `cmin` to `cmax` have the colors of the
/// row `rownum` of the high color map.
#[derive(Debug, Clone, Copy)]
pub(super) struct ColorMapRange {
    pub(super) cmin: Chr,
    pub(super) cmax: Chr,
    pub(super) rownum: usize,
}

/// `struct colormap`: the color of each character.
#[derive(Debug)]
pub(super) struct ColorMap {
    /// The colors. An entry above `max` has no meaning.
    pub(super) cd: Vec<ColorDesc>,
    /// The highest color in use.
    pub(super) max: usize,
    /// The first color of the chain of free colors, or 0.
    pub(super) free: Color,
    /// The color of each character up to [MAX_SIMPLE_CHR].
    pub(super) locolormap: Vec<Color>,
    /// For each character class, the bit of the column index of the high
    /// map that a member of the class has, or 0 when the expression does
    /// not use the class.
    pub(super) classbits: [usize; NUM_CCLASSES],
    /// The ranges of high characters, in increasing order.
    pub(super) cmranges: Vec<ColorMapRange>,
    /// The high color map: `hiarrayrows` rows of `hiarraycols` colors.
    pub(super) hicolormap: Vec<Color>,
    pub(super) hiarrayrows: usize,
    pub(super) hiarraycols: usize,
}

/// `struct arc`: an arc of an NFA.
#[derive(Debug, Clone)]
pub(super) struct Arc {
    /// 0 if free, else an arc type.
    pub(super) type_: u8,
    /// The color that the arc matches, or the number of its constraint.
    pub(super) co: Color,
    pub(super) from: StateId,
    pub(super) to: StateId,
    /// The next arc of the out chain of `from`, or of the free chain.
    pub(super) outchain: ArcId,
    pub(super) outchain_rev: ArcId,
    /// The next arc of the in chain of `to`.
    pub(super) inchain: ArcId,
    pub(super) inchain_rev: ArcId,
    /// The next arc of the chain of the color.
    pub(super) colorchain: ArcId,
    pub(super) colorchain_rev: ArcId,
}

/// The value of [State::no] of a free state.
pub(super) const FREESTATE: i32 = -1;

/// `struct state`: a state of an NFA.
#[derive(Debug, Clone)]
pub(super) struct State {
    /// The number of the state, or [FREESTATE].
    pub(super) no: i32,
    /// Not zero for the pre and post states.
    pub(super) flag: u8,
    pub(super) nins: i32,
    pub(super) nouts: i32,
    /// The chain of in arcs.
    pub(super) ins: ArcId,
    /// The chain of out arcs.
    pub(super) outs: ArcId,
    /// A temporary link for the traversal algorithms.
    pub(super) tmp: StateId,
    /// The next live state, or the next free state.
    pub(super) next: StateId,
    pub(super) prev: StateId,
}

/// `struct nfa`: an NFA under construction.
#[derive(Debug, Clone)]
pub(super) struct Nfa {
    pub(super) pre: StateId,
    pub(super) init: StateId,
    pub(super) final_: StateId,
    pub(super) post: StateId,
    /// The number of the next state.
    pub(super) nstates: i32,
    /// The chain of live states, and its tail.
    pub(super) states: StateId,
    pub(super) slast: StateId,
    pub(super) freestates: StateId,
    pub(super) freearcs: ArcId,
    /// The size of the last batch of states that C would allocate, and how
    /// many states of it are in use. They only decide what the NFA costs
    /// against `REG_MAX_COMPILE_SPACE`.
    pub(super) lastsb: usize,
    pub(super) lastsbused: usize,
    pub(super) lastab: usize,
    pub(super) lastabused: usize,
    /// The space that this NFA has charged.
    pub(super) space: usize,
    /// The colors of BOS and BOL, and of EOS and EOL.
    pub(super) bos: [Color; 2],
    pub(super) eos: [Color; 2],
    pub(super) flags: i32,
    pub(super) minmatchall: i32,
    pub(super) maxmatchall: i32,
    /// Whether the NFA has a parent NFA. Only the arcs of the NFA with no
    /// parent are in the color chains.
    pub(super) has_parent: bool,
}

/// The NFA uses lookaround constraints.
pub(super) const HASLACONS: i32 = 0o1;
/// The NFA matches all strings of a range of lengths.
pub(super) const MATCHALL: i32 = 0o2;
/// The NFA has CANTMATCH arcs. Never set in a compact NFA.
pub(super) const HASCANTMATCH: i32 = 0o4;

/// The flag of a state of a compact NFA in which no progress was made.
pub(super) const CNFA_NOPROGRESS: u8 = 0o1;

/// `struct carc`: an arc of a compact NFA. The out arcs of a state end with
/// an arc whose color is [COLORLESS]. A color at or above `Cnfa::ncolors`
/// is the number of a lookaround constraint plus `ncolors`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Carc {
    pub(super) co: Color,
    pub(super) to: i32,
}

/// `struct cnfa`: a compact NFA.
#[derive(Debug, Clone, Default)]
pub(super) struct Cnfa {
    /// The number of states. Zero in a compact NFA that is not filled.
    pub(super) nstates: usize,
    pub(super) ncolors: i32,
    pub(super) flags: i32,
    pub(super) pre: i32,
    pub(super) post: i32,
    pub(super) bos: [Color; 2],
    pub(super) eos: [Color; 2],
    pub(super) stflags: Vec<u8>,
    /// For each state, the index of its first out arc in `arcs`.
    pub(super) states: Vec<u32>,
    pub(super) arcs: Vec<Carc>,
    pub(super) minmatchall: i32,
    pub(super) maxmatchall: i32,
}

impl Cnfa {
    /// The out arcs of the state `state`, without the end marker.
    pub(super) fn outarcs(&self, state: usize) -> impl Iterator<Item = &Carc> {
        self.arcs[self.states[state] as usize..]
            .iter()
            .take_while(|ca| ca.co != COLORLESS)
    }
}

// The flags of a tree node.
/// The node prefers a longer match.
pub(super) const LONGER: i32 = 0o1;
/// The node prefers a shorter match.
pub(super) const SHORTER: i32 = 0o2;
/// The node has mixed preferences below it.
pub(super) const MIXED: i32 = 0o4;
/// The node or a node below it captures.
pub(super) const CAP: i32 = 0o10;
/// The node or a node below it is a back reference.
pub(super) const BACKR: i32 = 0o20;
/// A back reference refers to the node.
pub(super) const BRUSE: i32 = 0o40;
const UPPROP: i32 = MIXED | CAP | BACKR;

/// `UP`: the flags that a node gives to its parent.
pub(super) fn up(f: i32) -> i32 {
    (f & UPPROP) | ((f << 2) & (f << 1) & MIXED)
}

/// `MESSY`: whether a DFA alone cannot run a node with these flags.
pub(super) fn messy(f: i32) -> bool {
    f & (MIXED | CAP | BACKR) != 0
}

/// `PREF`.
pub(super) fn pref(f: i32) -> i32 {
    f & (LONGER | SHORTER)
}

/// `COMBINE`.
pub(super) fn combine_flags(f1: i32, f2: i32) -> i32 {
    let pref2 = if pref(f1) != 0 { pref(f1) } else { pref(f2) };
    up(f1 | f2) | pref2
}

/// `struct subre`: a node of the tree of subexpressions.
///
/// `op` is `=` (a plain expression, run as a DFA), `b` (a back reference),
/// `(` (a capture node with one child), `.` (the concatenation of two
/// children), `|` (the alternation of its children) or `*` (the iteration
/// of one child).
#[derive(Debug, Clone)]
pub(super) struct Subre {
    pub(super) op: u8,
    pub(super) flags: i32,
    /// The type of the lookaround constraint, for a constraint.
    pub(super) latype: i32,
    /// The number of the node: 1 and up.
    pub(super) id: usize,
    /// The number of the subexpression that the node captures, or 0.
    pub(super) capno: usize,
    /// The number of the subexpression that a back reference refers to.
    pub(super) backno: usize,
    /// The least and the most repetitions of an iteration or a back reference.
    pub(super) min: i32,
    pub(super) max: i32,
    pub(super) child: SubreId,
    pub(super) sibling: SubreId,
    /// The states of the NFA that the node goes from and to. Only the
    /// compiler uses them.
    pub(super) begin: StateId,
    pub(super) end: StateId,
    pub(super) cnfa: Cnfa,
}

/// `struct guts`: the insides of a compiled expression.
#[derive(Debug)]
pub(super) struct Guts {
    pub(super) cflags: i32,
    pub(super) info: i32,
    pub(super) nsub: usize,
    /// The tree. A node is at the index that is its `id`, and its `child`
    /// and `sibling` are such indexes. The root is at [Guts::ROOT].
    pub(super) tree: Vec<Subre>,
    /// The NFA of the fast search for a match.
    pub(super) search: Cnfa,
    /// The number of tree nodes, plus one.
    pub(super) ntree: usize,
    pub(super) cmap: ColorMap,
    /// The lookaround constraints. The entry 0 is not used.
    pub(super) lacons: Vec<Subre>,
    pub(super) locale: RegexLocale,
}

impl Guts {
    pub(super) const ROOT: SubreId = 1;
}

/// The stack that a compilation or an execution can use before it fails
/// with `REG_ETOOBIG`.
///
/// PostgreSQL fails when its whole stack is deeper than `max_stack_depth`
/// (2MB by default). The size of the stack of the thread is not known here,
/// and a stack frame of Rust is not a stack frame of C, so the depth at
/// which a recursion fails is not that of PostgreSQL.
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
// compiles ("invalid regular expression: ..."). A function of the engine that gives the stack that is
// left, with the setting `max_stack_depth`, replaces this constant.
pub(super) const MAX_STACK_DEPTH: usize = 1 << 20;

/// The address of a variable on the stack of the caller, more or less.
/// The difference of two such addresses is the stack that the calls in
/// between use.
#[inline(never)]
pub(super) fn stack_address() -> usize {
    let here = 0u8;
    std::ptr::from_ref(std::hint::black_box(&here)) as usize
}
