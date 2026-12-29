//! VDBE code as a tree, and the pass that lowers the tree to instructions.
//!
//! The `vdbe!` macro builds a [Code] value from a small language. A [Code]
//! is data: a function can return it, and a caller can put it into a larger
//! [Code]. Nothing is emitted until [Code::emit], which adds the labels,
//! the jumps and the registers.
//!
//! A name in the tree is bound when the tree is lowered, not when it is
//! built. A piece of code can thus use a variable of the code around it,
//! and [Code::emit] fails when the variable is not there.

use crate::error::bail_error;
use crate::function::{Func, FuncCtx};
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::Resolver;
use crate::types::SeekOp;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::builder::ProgramBuilder;
use crate::vdbe::insn::{to_u32, CmpInsFlags, FkCounterKind, InsertFlags, Insn, NullMatchingMask};
use crate::vdbe::{BranchOffset, CursorID};
use crate::Result;

/// A sequence of statements.
#[derive(Debug, Default)]
pub(crate) struct Code<'a> {
    stmts: Vec<Stmt<'a>>,
}

impl<'a> Code<'a> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// The code of one operation that gives no value.
    fn op(
        operands: Vec<Expr<'a>>,
        build: impl FnOnce(&Scope, &[usize]) -> Result<Insn> + 'a,
    ) -> Self {
        Self {
            stmts: vec![Stmt::Op(Op::new(operands, move |scope, operands, ()| {
                build(scope, operands)
            }))],
        }
    }

    pub(crate) fn push(&mut self, stmt: Stmt<'a>) {
        self.stmts.push(stmt);
    }

    /// Emits the instructions of this code at the end of `program`. The
    /// code has no Rust emitter that needs a resolver.
    pub(super) fn emit(self, program: &mut ProgramBuilder) -> Result<()> {
        self.lower(program, None)
    }

    /// Emits the instructions of this code at the end of `program`. Each
    /// Rust emitter `emit(|program, resolver| ..)` of the code gets
    /// `resolver` when it runs, so the emitters can change the resolver one
    /// after the other.
    pub(super) fn emit_with(
        self,
        program: &mut ProgramBuilder,
        resolver: &mut Resolver,
    ) -> Result<()> {
        self.lower(program, Some(resolver))
    }

    /// Emits the instructions of this code up to its `yield` statement. The
    /// caller then emits the inner code, and [OpenCode::close] emits the
    /// instructions after the `yield` statement. So one piece of code says
    /// what is before and what is after code that it does not know: a loop
    /// with its body, for example.
    pub(super) fn open(self, program: &mut ProgramBuilder) -> Result<OpenCode<'a>> {
        let mut lowering = Lowering::new(program, None, OpenCode::new(YieldUse::Allowed));
        lowering.block(self)?;
        lowering.suspend()
    }

    /// As [Code::open], with `resolver` for the Rust emitters before the
    /// `yield` statement.
    pub(super) fn open_with(
        self,
        program: &mut ProgramBuilder,
        resolver: &mut Resolver,
    ) -> Result<OpenCode<'a>> {
        let mut lowering = Lowering::new(program, Some(resolver), OpenCode::new(YieldUse::Allowed));
        lowering.block(self)?;
        lowering.suspend()
    }

    fn lower(self, program: &mut ProgramBuilder, resolver: Option<&mut Resolver>) -> Result<()> {
        let mut lowering = Lowering::new(program, resolver, OpenCode::new(YieldUse::NotAllowed));
        lowering.block(self)?;
        Ok(())
    }
}

/// Code that [Code::open] emitted up to its `yield` statement.
pub(super) struct OpenCode<'a> {
    /// The names in scope at the `yield` statement.
    bindings: Vec<(&'static str, Binding)>,
    /// The loops around the `yield` statement.
    loops: Vec<LoopLabels>,
    labels: Vec<DeclaredLabel>,
    /// What is left of each statement around the `yield` statement, the
    /// innermost first.
    tails: Vec<Tail<'a>>,
    yields: YieldUse,
}

impl<'a> OpenCode<'a> {
    fn new(yields: YieldUse) -> Self {
        Self {
            bindings: Vec::new(),
            loops: Vec::new(),
            labels: Vec::new(),
            tails: Vec::new(),
            yields,
        }
    }

    /// The same open code without the borrows of the Rust emitters, for
    /// a caller that keeps it longer than these borrows live. The Rust
    /// emitters before `yield` are gone, because they ran. So this is
    /// possible when no statement follows `yield` in its block, and no
    /// `else` block follows the block of `yield`.
    pub(super) fn detach(self) -> Result<OpenCode<'static>> {
        let mut tails = Vec::with_capacity(self.tails.len());
        for tail in self.tails {
            tails.push(match tail {
                Tail::Block {
                    mut rest,
                    scope_start,
                } => {
                    if rest.next().is_some() {
                        bail_error!(
                            InternalError,
                            "vdbe code: open code with a statement after `yield` keeps its borrows"
                        );
                    }
                    Tail::Block {
                        rest: Vec::new().into_iter(),
                        scope_start,
                    }
                }
                Tail::Else {
                    after_then,
                    otherwise,
                } => {
                    if otherwise.is_some() {
                        bail_error!(
                            InternalError,
                            "vdbe code: open code with an `else` block after `yield` keeps its borrows"
                        );
                    }
                    Tail::Else {
                        after_then,
                        otherwise: None,
                    }
                }
                Tail::Scan(tail) => Tail::Scan(tail),
                Tail::Lookup { end } => Tail::Lookup { end },
                Tail::RowSetLoop(tail) => Tail::RowSetLoop(tail),
                Tail::Place(label) => Tail::Place(label),
            });
        }
        Ok(OpenCode {
            bindings: self.bindings,
            loops: self.loops,
            labels: self.labels,
            tails,
            yields: self.yields,
        })
    }

    /// Emits the instructions after the `yield` statement at the end of
    /// `program`.
    pub(super) fn close(self, program: &mut ProgramBuilder) -> Result<()> {
        let mut lowering = Lowering::new(program, None, self);
        for tail in std::mem::take(&mut lowering.tails) {
            lowering.tail(tail)?;
        }
        Ok(())
    }
}

/// Says if the code that is lowered can have an `yield` statement.
#[derive(Clone, Copy, PartialEq, Eq)]
enum YieldUse {
    /// [Code::emit] has no place for inner code.
    NotAllowed,
    /// [Code::open] stops at the `yield` statement.
    Allowed,
    /// The lowering passed the one `yield` statement.
    Seen,
}

/// What is left to emit of a statement that has the `yield` statement in it.
enum Tail<'a> {
    /// The statements of a block after the statement with `yield`. The
    /// names of the block start at `scope_start` in [Lowering::bindings].
    Block {
        rest: std::vec::IntoIter<Stmt<'a>>,
        scope_start: usize,
    },
    Scan(ScanTail),
    Lookup {
        end: BranchOffset,
    },
    RowSetLoop(RowSetLoopTail),
    /// The `else` part of an `if` whose first block has `yield`.
    Else {
        after_then: BranchOffset,
        otherwise: Option<Code<'a>>,
    },
    /// The label after an `else` block that has `yield`.
    Place(BranchOffset),
}

/// The end of a scan: the step to the next row and the label after it.
struct ScanTail {
    cursor_id: CursorID,
    reverse: bool,
    only_first: bool,
    full: bool,
    start: BranchOffset,
    labels: LoopLabels,
}

/// The end of a loop over a RowSet: the jump back to the read.
struct RowSetLoopTail {
    start: BranchOffset,
    /// The label of the jump back, when Rust code gave one.
    next: Option<BranchOffset>,
    end: BranchOffset,
}

/// Says if a block reached the `yield` statement of [Code::open].
#[derive(Clone, Copy, PartialEq, Eq)]
enum Flow {
    Done,
    /// The lowering stops here. Each statement around `yield` adds its
    /// [Tail].
    AtYield,
}

/// `None` is the empty code, so a function can return an optional piece.
impl<'a> From<Option<Code<'a>>> for Code<'a> {
    fn from(code: Option<Code<'a>>) -> Self {
        code.unwrap_or_default()
    }
}

#[derive(Debug)]
pub(super) enum Stmt<'a> {
    /// Gives the name `name` to one register, or to `len` registers that
    /// are next to each other, to the end of the block. `value` is
    /// computed one time into the register. Only a `mutable` name can be
    /// the target of an `Assign`.
    Let {
        name: &'static str,
        mutable: bool,
        len: Option<usize>,
        value: Option<Expr<'a>>,
    },
    /// Computes `value` into the register of the mutable name `name`, or
    /// into register `index` of its registers.
    Assign {
        name: &'static str,
        index: Option<usize>,
        value: Expr<'a>,
    },
    /// Computes `value` into `register`, which Rust code allocated.
    Store { register: usize, value: Expr<'a> },
    /// Runs `body` for the rows that `source` gives. The cursor is open
    /// before this statement. `row` is the name of the current row in
    /// `body`.
    Scan {
        row: &'static str,
        source: Scan<'a>,
        body: Code<'a>,
    },
    /// Runs `body` one time when the table has the row of `source`.
    /// `row` is the name of that row in `body`.
    Lookup {
        row: &'static str,
        source: RowAt<'a>,
        body: Code<'a>,
    },
    /// Runs `body` for each rowid of the RowSet of `source`. `name` is
    /// the name of the rowid in `body`.
    RowSetLoop {
        name: &'static str,
        source: RowSetValues,
        body: Code<'a>,
    },
    /// Runs `then` when `cond` is true. Runs `otherwise` when `cond` is
    /// false or NULL.
    If {
        cond: Expr<'a>,
        then: Code<'a>,
        otherwise: Option<Code<'a>>,
    },
    /// Goes to the next row of the innermost loop.
    Continue,
    /// Leaves the innermost loop.
    Break,
    /// The place of the code that the caller emits between [Code::open]
    /// and [OpenCode::close].
    Yield,
    /// Declares the label `name`, or `count` labels with that name, to the
    /// end of the block.
    Labels {
        name: &'static str,
        count: Option<usize>,
    },
    /// Puts a label before the next statement.
    Place(LabelRef),
    /// Jumps to a label.
    Goto(LabelRef),
    /// Puts a label that Rust code allocated before the next statement.
    #[cfg_attr(not(test), expect(dead_code, reason = "no code uses it yet"))]
    PlaceOffset(BranchOffset),
    /// Jumps to a label that Rust code allocated.
    GotoOffset(BranchOffset),
    /// Deletes the current row of the loop whose row has the name `row`.
    /// When `counted` is false, the write does not change `changes()` and
    /// `total_changes()`.
    Delete { row: &'static str, counted: bool },
    /// One operation that gives no value.
    Op(Op<'a, ()>),
    /// Rust code that emits instructions of its own.
    Emit(EmitCode<'a>),
    /// Adds a row with a new rowid to the table of `cursor`. `values` are
    /// the columns of the row, in the order of the table. When `counted`
    /// is false, the write does not change `changes()`, `total_changes()`
    /// and `last_insert_rowid()`.
    Insert {
        cursor: CursorID,
        values: Vec<Expr<'a>>,
        counted: bool,
    },
    /// Stores `values` as the columns of the current row of the loop whose
    /// row has the name `row`. The row keeps its rowid. When `counted` is
    /// false, `changes()` and `total_changes()` do not count the write.
    Update {
        row: &'static str,
        values: Vec<Expr<'a>>,
        counted: bool,
    },
    /// A piece of code with its own scope: its names end with it.
    Block(Code<'a>),
}

/// The label `name`, or label `index` of the labels with that name.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LabelRef {
    pub(crate) name: &'static str,
    pub(crate) index: Option<usize>,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Expr<'a> {
    /// The value of a `Let` name with one register.
    Var(&'static str),
    /// Register `index` of the registers of a name, or column `index` when
    /// the name is the row of a loop.
    Index {
        name: &'static str,
        index: usize,
    },
    Text(String),
    Integer(i64),
    Null,
    /// A condition that Rust knows when it builds the code.
    Bool(bool),
    /// A register that Rust code allocated.
    Register(usize),
    /// The value that one operation gives.
    Op(Op<'a, usize>),
    /// The value of `base` after one operation changed it in its
    /// register.
    InPlace {
        base: Box<Expr<'a>>,
        op: Op<'a, usize>,
    },
    /// The record of a row of the table of `cursor`. `values` are the
    /// columns of the row, in the order of the table.
    Record {
        cursor: CursorID,
        values: Vec<Expr<'a>>,
    },
    /// True when the condition is false. The condition is not NULL.
    Not(Box<Expr<'a>>),
    /// The value plus an integer. The result is an integer.
    Add(Box<Expr<'a>>, i64),
    /// A value that Rust code computes with instructions of its own.
    Emit(Emit<'a>),
    /// The value with the type of the affinity, as `CAST` gives it.
    Cast(Box<Expr<'a>>, Affinity),
    /// The result of an SQL function.
    Call(Call<'a>),
    /// A comparison of two values. Text compares with `collation`, and as
    /// BINARY when there is none.
    Compare {
        op: CompareOp,
        lhs: Box<Expr<'a>>,
        rhs: Box<Expr<'a>>,
        collation: Option<CollationSeq>,
    },
    And(Box<Expr<'a>>, Box<Expr<'a>>),
    Or(Box<Expr<'a>>, Box<Expr<'a>>),
    /// A condition that one instruction tests: the instruction jumps or it
    /// does not. When `true_when_it_jumps` is false, the condition is true
    /// when the instruction does not jump.
    Jump {
        op: Op<'a, BranchOffset>,
        true_when_it_jumps: bool,
    },
}

impl From<&str> for Expr<'_> {
    fn from(text: &str) -> Self {
        Self::Text(text.to_string())
    }
}

impl From<&String> for Expr<'_> {
    fn from(text: &String) -> Self {
        Self::Text(text.clone())
    }
}

impl From<String> for Expr<'_> {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<bool> for Expr<'_> {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for Expr<'_> {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<Var> for Expr<'_> {
    fn from(var: Var) -> Self {
        Self::Var(var.0)
    }
}

impl<'a> Expr<'a> {
    /// Returns the condition without the parts that Rust knows: in `&&`
    /// and `||`, a [Expr::Bool] removes itself or the other side.
    fn folded(self) -> Self {
        match self {
            Self::And(lhs, rhs) => match (lhs.folded(), rhs.folded()) {
                (Self::Bool(false), _) | (_, Self::Bool(false)) => Self::Bool(false),
                (Self::Bool(true), other) | (other, Self::Bool(true)) => other,
                (lhs, rhs) => Self::And(Box::new(lhs), Box::new(rhs)),
            },
            Self::Or(lhs, rhs) => match (lhs.folded(), rhs.folded()) {
                (Self::Bool(true), _) | (_, Self::Bool(true)) => Self::Bool(true),
                (Self::Bool(false), other) | (other, Self::Bool(false)) => other,
                (lhs, rhs) => Self::Or(Box::new(lhs), Box::new(rhs)),
            },
            Self::Not(cond) => match cond.folded() {
                Self::Bool(known) => Self::Bool(!known),
                cond => Self::Not(Box::new(cond)),
            },
            other => other,
        }
    }

    /// Returns the condition that is true when `self` is false. Only a
    /// condition that is not NULL has one.
    fn negated(self) -> Result<Self> {
        match self {
            Self::Jump {
                op,
                true_when_it_jumps,
            } => Ok(Self::Jump {
                op,
                true_when_it_jumps: !true_when_it_jumps,
            }),
            Self::Not(cond) => Ok(*cond),
            Self::Bool(known) => Ok(Self::Bool(!known)),
            _ => bail_error!(
                InternalError,
                "vdbe code: `!` is for a condition that is true or false and not NULL"
            ),
        }
    }

    /// Returns true when `self` and `other` are true for the same values:
    /// they are equal, or they are the same comparison with the two sides
    /// in the other order.
    fn is_same_condition(&self, other: &Self) -> bool {
        if self == other {
            return true;
        }
        match (self, other) {
            (
                Self::Compare {
                    op: CompareOp::Eq | CompareOp::Ne | CompareOp::Is | CompareOp::IsNot,
                    lhs,
                    rhs,
                    collation,
                },
                Self::Compare {
                    op: other_op,
                    lhs: other_lhs,
                    rhs: other_rhs,
                    collation: other_collation,
                },
            ) => {
                matches!(self, Self::Compare { op, .. } if op == other_op)
                    && lhs == other_rhs
                    && rhs == other_lhs
                    && collation == other_collation
            }
            _ => false,
        }
    }
}

/// Rust code that emits the instructions of a value when the code is
/// lowered. It lets the language use an emitter that is not written in the
/// language.
pub(crate) enum Emit<'a> {
    /// The Rust code returns the register that holds the value.
    Register(Box<EmitRegister<'a>>),
    /// The Rust code computes the value into the register that it gets.
    Into(Box<EmitInto<'a>>),
    /// As `Register`, and the Rust code gets the resolver of
    /// [Code::emit_with].
    RegisterWithResolver(Box<EmitRegisterWithResolver<'a>>),
    /// As `Into`, and the Rust code gets the resolver of
    /// [Code::emit_with].
    IntoWithResolver(Box<EmitIntoWithResolver<'a>>),
}

/// Rust code that emits a value and returns its register.
type EmitRegister<'a> = dyn FnOnce(&mut ProgramBuilder) -> Result<usize> + 'a;

/// Rust code that emits a value into the register that it gets.
type EmitInto<'a> = dyn FnOnce(&mut ProgramBuilder, usize) -> Result<()> + 'a;

type EmitRegisterWithResolver<'a> =
    dyn FnOnce(&mut ProgramBuilder, &mut Resolver) -> Result<usize> + 'a;

type EmitIntoWithResolver<'a> =
    dyn FnOnce(&mut ProgramBuilder, &mut Resolver, usize) -> Result<()> + 'a;

impl<'a> Emit<'a> {
    pub(super) fn register_with_resolver(
        emit: impl FnOnce(&mut ProgramBuilder, &mut Resolver) -> Result<usize> + 'a,
    ) -> Self {
        Self::RegisterWithResolver(Box::new(emit))
    }

    pub(super) fn into_with_resolver(
        emit: impl FnOnce(&mut ProgramBuilder, &mut Resolver, usize) -> Result<()> + 'a,
    ) -> Self {
        Self::IntoWithResolver(Box::new(emit))
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "no translator uses it now"))]
    pub(crate) fn register(emit: impl FnOnce(&mut ProgramBuilder) -> Result<usize> + 'a) -> Self {
        Self::Register(Box::new(emit))
    }

    pub(crate) fn into(emit: impl FnOnce(&mut ProgramBuilder, usize) -> Result<()> + 'a) -> Self {
        Self::Into(Box::new(emit))
    }
}

impl std::fmt::Debug for Emit<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Register(_) => "Emit::Register",
            Self::Into(_) => "Emit::Into",
            Self::RegisterWithResolver(_) => "Emit::RegisterWithResolver",
            Self::IntoWithResolver(_) => "Emit::IntoWithResolver",
        })
    }
}

/// Two pieces of Rust code are not the same value: the language cannot
/// see what they emit.
impl PartialEq for Emit<'_> {
    fn eq(&self, _other: &Self) -> bool {
        false
    }
}

/// Rust code that emits instructions when the code is lowered.
pub(crate) enum EmitCode<'a> {
    Plain(Box<EmitStatement<'a>>),
    /// The code gets the resolver of [Code::emit_with]. It does not
    /// capture the resolver, so many emitters of one code can change it.
    WithResolver(Box<EmitStatementWithResolver<'a>>),
}

type EmitStatement<'a> = dyn FnOnce(&mut ProgramBuilder) -> Result<()> + 'a;
type EmitStatementWithResolver<'a> =
    dyn FnOnce(&mut ProgramBuilder, &mut Resolver) -> Result<()> + 'a;

impl<'a> EmitCode<'a> {
    pub(crate) fn new(emit: impl FnOnce(&mut ProgramBuilder) -> Result<()> + 'a) -> Self {
        Self::Plain(Box::new(emit))
    }

    pub(super) fn with_resolver(
        emit: impl FnOnce(&mut ProgramBuilder, &mut Resolver) -> Result<()> + 'a,
    ) -> Self {
        Self::WithResolver(Box::new(emit))
    }
}

impl std::fmt::Debug for EmitCode<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EmitCode")
    }
}

/// One operation of the VDBE: an instruction whose operands are values
/// of the language. The instruction is built when the code is lowered,
/// from the registers of `operands`, in their order. `H` is what the
/// lowering adds: `()` for a statement, the register of the result for a
/// value, and the target of the jump for a condition.
///
/// The functions of this file that name an operation, such as
/// [new_rowid], build it. The code of a translator calls such a function
/// and does not write an instruction.
pub(super) struct Op<'a, H> {
    operands: Vec<Expr<'a>>,
    build: Box<OpBuilder<'a, H>>,
}

type OpBuilder<'a, H> = dyn FnOnce(&Scope, &[usize], H) -> Result<Insn> + 'a;

impl<'a, H> Op<'a, H> {
    fn new(
        operands: Vec<Expr<'a>>,
        build: impl FnOnce(&Scope, &[usize], H) -> Result<Insn> + 'a,
    ) -> Self {
        Self {
            operands,
            build: Box::new(build),
        }
    }
}

impl<H> std::fmt::Debug for Op<'_, H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Op")
            .field("operands", &self.operands)
            .finish_non_exhaustive()
    }
}

/// Two operations are not the same value: the language cannot see what
/// they do.
impl<H> PartialEq for Op<'_, H> {
    fn eq(&self, _other: &Self) -> bool {
        false
    }
}

/// What an operation can read at its place in the code: the names in
/// scope and the cursors of the program.
struct Scope<'s> {
    bindings: &'s [(&'static str, Binding)],
    program: &'s ProgramBuilder,
}

impl Scope<'_> {
    /// Returns the first register and the number of registers of the
    /// array `var`.
    fn registers(&self, var: Var) -> Result<(usize, usize)> {
        match self.lookup(var.0)? {
            Binding::Registers { first, len } => Ok((first, len)),
            _ => bail_error!(
                InternalError,
                "vdbe code: `{}` is not an array of registers",
                var.0
            ),
        }
    }

    /// Returns the cursor of the loop whose row has the name `row`.
    fn cursor(&self, row: &'static str) -> Result<CursorID> {
        match self.lookup(row)? {
            Binding::Row { cursor_id, .. } => Ok(cursor_id),
            _ => bail_error!(InternalError, "vdbe code: `{row}` is not a row"),
        }
    }

    fn table_name(&self, cursor_id: CursorID) -> Result<compact_str::CompactString> {
        match self.program.btree_table_from_cursor(cursor_id) {
            Some(table) => Ok(table.name.as_str().into()),
            None => bail_error!(
                InternalError,
                "vdbe code: a row write needs a cursor on a table"
            ),
        }
    }

    fn lookup(&self, name: &'static str) -> Result<Binding> {
        let found = self.bindings.iter().rev().find(|(bound, _)| *bound == name);
        match found {
            Some((_, binding)) => Ok(*binding),
            None => bail_error!(InternalError, "vdbe code: `{name}` is not in scope"),
        }
    }
}

/// The condition that moves `cursor_id` to its first row. It is true when
/// there is a row.
pub(super) fn rewind<'a>(cursor_id: CursorID) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![], move |_, _, pc_if_empty| {
            Ok(Insn::Rewind {
                cursor_id,
                pc_if_empty,
            })
        }),
        true_when_it_jumps: false,
    }
}

/// The condition that moves `cursor_id` to its next row. It is true when
/// there is a row.
pub(crate) fn next<'a>(cursor_id: CursorID) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![], move |_, _, pc_if_next| {
            Ok(next_row(cursor_id, pc_if_next))
        }),
        true_when_it_jumps: true,
    }
}

/// The number of rows of the table of `cursor_id`.
pub(crate) fn count<'a>(cursor_id: CursorID) -> Expr<'a> {
    Expr::Op(Op::new(vec![], move |_, _, target_reg| {
        Ok(Insn::Count {
            cursor_id,
            target_reg,
            exact: true,
        })
    }))
}

/// The rowid of the current row of a loop, or of a cursor.
pub(crate) fn rowid<'a>(source: impl Into<RowSource>) -> Expr<'a> {
    let source = source.into();
    Expr::Op(Op::new(vec![], move |scope, _, dest| {
        let cursor_id = match source {
            RowSource::Row(row) => scope.cursor(row)?,
            RowSource::Cursor(cursor_id) => cursor_id,
        };
        Ok(Insn::RowId { cursor_id, dest })
    }))
}

/// A rowid that no row of the table of `cursor_id` has.
pub(super) fn new_rowid<'a>(cursor_id: CursorID) -> Expr<'a> {
    Expr::Op(Op::new(vec![], move |_, _, rowid_reg| {
        Ok(Insn::NewRowid {
            cursor: cursor_id,
            rowid_reg,
            prev_largest_reg: 0,
        })
    }))
}

/// The largest rowid of the table of `cursor_id`, and 0 for a table that
/// has no row.
pub(super) fn largest_rowid<'a>(cursor_id: CursorID) -> Expr<'a> {
    Expr::Emit(Emit::into(move |program, prev_largest_reg| {
        // NewRowid gives the largest rowid next to the new rowid, which
        // this value does not use.
        let rowid_reg = program.alloc_register();
        program.emit_insn(Insn::NewRowid {
            cursor: cursor_id,
            rowid_reg,
            prev_largest_reg,
        });
        Ok(())
    }))
}

/// The larger of two integers.
pub(crate) fn max<'a>(lhs: impl Into<Expr<'a>>, rhs: impl Into<Expr<'a>>) -> Expr<'a> {
    Expr::InPlace {
        base: Box::new(lhs.into()),
        op: Op::new(vec![rhs.into()], |_, operands, dest_reg| {
            Ok(Insn::MemMax {
                dest_reg,
                src_reg: operands[0],
            })
        }),
    }
}

/// The record of a row of the table of `cursor_id`, with the affinities
/// of its columns. `values` are the columns of the row, in the order of
/// the table.
pub(crate) fn record<'a>(cursor_id: CursorID, values: Vec<Expr<'a>>) -> Expr<'a> {
    Expr::Record {
        cursor: cursor_id,
        values,
    }
}

/// The condition that is true when the foreign key counter `counter` is
/// zero.
pub(super) fn fk_counter_is_zero<'a>(counter: FkCounterKind) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![], move |_, _, target_pc| {
            Ok(Insn::FkIfZero { counter, target_pc })
        }),
        true_when_it_jumps: true,
    }
}

/// The condition that compares the key of the current entry of the index
/// cursor `cursor_id` with the key in `num_regs` registers from
/// `start_reg`. With `GE` it is true when the entry is at or after the
/// key, with `GT` after it, with `LE` at or before it, and with `LT`
/// before it. A loop that scans a range of keys leaves the loop with it.
pub(super) fn index_key_reached<'a>(
    cursor_id: CursorID,
    op: SeekOp,
    start_reg: usize,
    num_regs: usize,
) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![], move |_, _, target_pc| {
            Ok(match op {
                SeekOp::GE { .. } => Insn::IdxGE {
                    cursor_id,
                    start_reg,
                    num_regs,
                    target_pc,
                },
                SeekOp::GT => Insn::IdxGT {
                    cursor_id,
                    start_reg,
                    num_regs,
                    target_pc,
                },
                SeekOp::LE { .. } => Insn::IdxLE {
                    cursor_id,
                    start_reg,
                    num_regs,
                    target_pc,
                },
                SeekOp::LT => Insn::IdxLT {
                    cursor_id,
                    start_reg,
                    num_regs,
                    target_pc,
                },
            })
        }),
        true_when_it_jumps: true,
    }
}

/// The condition that compares the rowid of the current row of
/// `cursor_id` with the value in the register `key_reg`, as
/// [index_key_reached] compares an index entry. It is true too when the
/// value is NULL. `affinity` is the affinity of the rowid column.
pub(super) fn rowid_reached<'a>(
    cursor_id: CursorID,
    op: SeekOp,
    key_reg: usize,
    affinity: Affinity,
) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![rowid(cursor_id)], move |_, operands, target_pc| {
            let lhs = operands[0];
            let rhs = key_reg;
            let flags = CmpInsFlags::default()
                .jump_if_null()
                .with_affinity(affinity);
            let collation = CollationSeq::for_internal_values();
            Ok(match op {
                SeekOp::GE { .. } => Insn::Ge {
                    lhs,
                    rhs,
                    target_pc,
                    flags,
                    collation,
                },
                SeekOp::GT => Insn::Gt {
                    lhs,
                    rhs,
                    target_pc,
                    flags,
                    collation,
                },
                SeekOp::LE { .. } => Insn::Le {
                    lhs,
                    rhs,
                    target_pc,
                    flags,
                    collation,
                },
                SeekOp::LT => Insn::Lt {
                    lhs,
                    rhs,
                    target_pc,
                    flags,
                    collation,
                },
            })
        }),
        true_when_it_jumps: true,
    }
}

/// The condition that moves `cursor_id` to the row of its table that has
/// the rowid `rowid`. It is true when the table has the row.
pub(super) fn row_exists<'a>(cursor_id: CursorID, rowid: impl Into<Expr<'a>>) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![rowid.into()], move |_, operands, target_pc| {
            Ok(Insn::NotExists {
                cursor: cursor_id,
                rowid_reg: operands[0],
                target_pc,
            })
        }),
        true_when_it_jumps: false,
    }
}

/// Deletes the current row of the table of `cursor_id`, for a cursor that
/// has no `for` loop.
pub(super) fn delete_row_of<'a>(cursor_id: CursorID) -> Code<'a> {
    Code::op(vec![], move |scope, _| {
        Ok(Insn::Delete {
            cursor_id,
            table_name: scope.table_name(cursor_id)?,
            is_part_of_update: false,
        })
    })
}

/// Deletes the row of the virtual table of `cursor_id` whose rowid is in
/// the register `rowid_reg`. The register after it holds NULL, which says
/// that there is no new row.
pub(super) fn delete_virtual_row<'a>(cursor_id: CursorID, rowid_reg: usize) -> Code<'a> {
    Code::op(vec![], move |_, _| {
        Ok(Insn::VUpdate {
            cursor_id,
            arg_count: 2,
            start_reg: rowid_reg,
            conflict_action: 0,
        })
    })
}

/// Opens `cursor_id` for reads on the B-tree with the root page
/// `root_page` in the database `db`.
pub(super) fn open_read<'a>(cursor_id: CursorID, root_page: i64, db: usize) -> Code<'a> {
    Code::op(vec![], move |_, _| {
        Ok(Insn::OpenRead {
            cursor_id,
            root_page,
            db,
        })
    })
}

/// Opens `cursor_id` for writes on the B-tree with the root page
/// `root_page` in the database `db`.
pub(super) fn open_write<'a>(cursor_id: CursorID, root_page: i64, db: usize) -> Code<'a> {
    Code::op(vec![], move |_, _| {
        Ok(Insn::OpenWrite {
            cursor_id,
            root_page: root_page.into(),
            db,
        })
    })
}

/// Stores `record` as the row with the rowid `rowid` in the table of
/// `cursor_id`.
pub(super) fn insert_row<'a>(
    cursor_id: CursorID,
    rowid: impl Into<Expr<'a>>,
    record: impl Into<Expr<'a>>,
    flag: InsertFlags,
) -> Code<'a> {
    Code::op(vec![rowid.into(), record.into()], move |scope, operands| {
        Ok(Insn::Insert {
            cursor: cursor_id,
            key_reg: operands[0],
            record_reg: operands[1],
            flag,
            table_name: scope.table_name(cursor_id)?,
        })
    })
}

/// Deletes the entry of the index of `cursor_id` whose key is in the
/// array of registers `key`. The entry must exist.
pub(super) fn delete_index_entry<'a>(cursor_id: CursorID, key: Var) -> Code<'a> {
    Code::op(vec![], move |scope, _| {
        let (start_reg, num_regs) = scope.registers(key)?;
        Ok(Insn::IdxDelete {
            start_reg,
            num_regs,
            cursor_id,
            raise_error_if_no_matching_entry: true,
        })
    })
}

/// Stops the statement with the error `err_code` and the message
/// `description`, and rolls its changes back.
pub(super) fn halt_with_error<'a>(err_code: usize, description: &'static str) -> Code<'a> {
    Code::op(vec![], move |_, _| {
        Ok(Insn::Halt {
            constraint_info: None,
            err_code,
            description: compact_str::CompactString::const_new(description),
            on_error: crate::vdbe::insn::HaltAction::ABORT,
            description_reg: None,
        })
    })
}

/// Sets `changes()` to the number of rows that the statement changed up
/// to this place, and counts from zero again.
pub(super) fn reset_change_count<'a>() -> Code<'a> {
    Code::op(vec![], |_, _| Ok(Insn::ResetCount))
}

/// Column `index` of the current row of `cursor_id`, for a cursor that has
/// no `for` loop.
pub(super) fn column<'a>(cursor_id: CursorID, index: usize) -> Expr<'a> {
    Expr::Emit(Emit::into(move |program, dest| {
        program.emit_column_or_rowid(cursor_id, index, dest);
        Ok(())
    }))
}

/// The row that [rowid] reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowSource {
    /// The current row of the loop whose row has this name.
    Row(&'static str),
    /// The current row of a cursor.
    Cursor(CursorID),
}

impl From<Var> for RowSource {
    fn from(row: Var) -> Self {
        Self::Row(row.0)
    }
}

impl From<CursorID> for RowSource {
    fn from(cursor_id: CursorID) -> Self {
        Self::Cursor(cursor_id)
    }
}

/// A call of an SQL function.
#[derive(Debug)]
pub(crate) struct Call<'a> {
    pub(crate) func: Func,
    pub(crate) args: Vec<Expr<'a>>,
}

/// Two calls are not the same value: a function can give a different
/// result each time.
impl PartialEq for Call<'_> {
    fn eq(&self, _other: &Self) -> bool {
        false
    }
}

/// What a `for` statement of the language repeats its body for.
pub(crate) trait LoopSource<'a> {
    /// What the body gets: the row of a cursor, or a value.
    type Item;

    /// Builds the statement of the loop. `row` is the name of the loop
    /// variable, and `body` builds the code of the body.
    fn build(self, row: &'static str, body: impl FnOnce(Self::Item) -> Code<'a>) -> Stmt<'a>;
}

/// A loop of the program over the rows of a cursor.
impl<'a> LoopSource<'a> for Scan<'a> {
    type Item = Var;

    fn build(self, row: &'static str, body: impl FnOnce(Var) -> Code<'a>) -> Stmt<'a> {
        Stmt::Scan {
            row,
            source: self,
            body: body(Var(row)),
        }
    }
}

/// The body runs one time when the row is in the table, and the program
/// has no loop.
impl<'a> LoopSource<'a> for RowAt<'a> {
    type Item = Var;

    fn build(self, row: &'static str, body: impl FnOnce(Var) -> Code<'a>) -> Stmt<'a> {
        Stmt::Lookup {
            row,
            source: self,
            body: body(Var(row)),
        }
    }
}

/// A loop of the program over the rowids of a RowSet. The loop variable
/// is the rowid.
impl<'a> LoopSource<'a> for RowSetValues {
    type Item = Var;

    fn build(self, name: &'static str, body: impl FnOnce(Var) -> Code<'a>) -> Stmt<'a> {
        Stmt::RowSetLoop {
            name,
            source: self,
            body: body(Var(name)),
        }
    }
}

/// The rowids of the RowSet in the register `rowset_reg`. Each read takes
/// a rowid out of the RowSet.
pub(super) fn rowset(rowset_reg: usize) -> RowSetValues {
    RowSetValues {
        rowset_reg,
        dest: None,
        labels: None,
    }
}

/// The condition that is true when the RowSet in the register
/// `rowset_reg` has the rowid `rowid`.
pub(super) fn rowset_has<'a>(rowset_reg: usize, rowid: impl Into<Expr<'a>>) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![rowid.into()], move |_, operands, pc_if_found| {
            Ok(Insn::RowSetTest {
                rowset_reg,
                pc_if_found,
                value_reg: operands[0],
                // The RowSet is complete, so the test is not one of a batch.
                batch: -1,
            })
        }),
        true_when_it_jumps: true,
    }
}

/// Adds the rowid `rowid` to the RowSet in the register `rowset_reg`.
pub(super) fn rowset_add<'a>(rowset_reg: usize, rowid: impl Into<Expr<'a>>) -> Code<'a> {
    Code::op(vec![rowid.into()], move |_, operands| {
        Ok(Insn::RowSetAdd {
            rowset_reg,
            value_reg: operands[0],
        })
    })
}

/// The condition that moves `cursor_id` to the row of its table that has
/// the rowid `rowid`, which can be a value that is not an integer. It is
/// true when the table has the row.
pub(super) fn seek_rowid<'a>(cursor_id: CursorID, rowid: impl Into<Expr<'a>>) -> Expr<'a> {
    Expr::Jump {
        op: Op::new(vec![rowid.into()], move |_, operands, target_pc| {
            Ok(Insn::SeekRowid {
                cursor_id,
                src_reg: operands[0],
                target_pc,
            })
        }),
        true_when_it_jumps: false,
    }
}

/// The rowids that a `for` statement reads from a RowSet. [rowset] makes
/// one.
#[derive(Debug)]
pub(super) struct RowSetValues {
    rowset_reg: usize,
    /// The register that gets each rowid. `None` is a new register.
    dest: Option<usize>,
    /// See [RowSetValues::labeled].
    labels: Option<[BranchOffset; 3]>,
}

impl RowSetValues {
    /// Puts each rowid in the register `dest`, for Rust code that reads
    /// the register.
    pub(super) fn read_into(self, dest: usize) -> Self {
        Self {
            dest: Some(dest),
            ..self
        }
    }

    /// Makes the loop use labels that Rust code allocated, for Rust code
    /// that jumps to them: `start` is the read of a rowid, `next` is the
    /// jump back to the read, and `end` is the first instruction after
    /// the loop.
    pub(super) fn labeled(
        self,
        start: BranchOffset,
        next: BranchOffset,
        end: BranchOffset,
    ) -> Self {
        Self {
            labels: Some([start, next, end]),
            ..self
        }
    }
}

/// A cursor that a `for` loop can read: `for row in cursor.scan()`.
pub(super) trait Rows {
    /// All the rows of the cursor, from the first row to the last row.
    fn scan<'a>(self) -> Scan<'a>;

    /// The row of the table of the cursor that has the rowid `rowid`. It
    /// is no row when the table has no such row.
    fn row_at<'a>(self, rowid: impl Into<Expr<'a>>) -> RowAt<'a>
    where
        Self: Sized,
    {
        let Scan {
            cursor_id, mvcc, ..
        } = self.scan();
        RowAt {
            cursor_id,
            mvcc,
            rowid: rowid.into(),
        }
    }
}

impl Rows for CursorID {
    fn scan<'a>(self) -> Scan<'a> {
        Scan {
            cursor_id: self,
            mvcc: None,
            reverse: false,
            only_first: false,
            full: false,
            start: ScanStart::FirstRow,
            before_rows: Code::new(),
            labels: None,
        }
    }
}

/// The body of the loop can update the rows.
impl Rows for TableCursor {
    fn scan<'a>(self) -> Scan<'a> {
        Scan {
            mvcc: Some(self.mvcc),
            ..self.cursor_id.scan()
        }
    }
}

/// The rows that a `for` loop of the program reads. [Rows::scan] makes
/// one, and the methods change the rows that it gives, as the methods of
/// a Rust iterator do.
#[derive(Debug)]
pub(crate) struct Scan<'a> {
    cursor_id: CursorID,
    /// True when the table keeps row versions (MVCC), false when it does
    /// not, and `None` when the caller did not say. An `Update` needs the
    /// answer.
    mvcc: Option<bool>,
    /// The loop starts at the last row and goes to the first row.
    reverse: bool,
    /// The loop stops after its first row.
    only_first: bool,
    /// See [Scan::full].
    full: bool,
    start: ScanStart,
    /// See [Scan::before_rows].
    before_rows: Code<'a>,
    /// See [Scan::labeled].
    labels: Option<[BranchOffset; 3]>,
}

/// The row of a table that a `for` statement finds by its rowid.
/// [Rows::row_at] makes one.
#[derive(Debug)]
pub(super) struct RowAt<'a> {
    cursor_id: CursorID,
    /// See [Scan::mvcc].
    mvcc: Option<bool>,
    rowid: Expr<'a>,
}

/// How a scan moves its cursor to the first row that the loop reads.
#[derive(Debug)]
enum ScanStart {
    /// The first row of the cursor, or the last row for a loop in the
    /// opposite order.
    FirstRow,
    /// See [Scan::positioned].
    Positioned,
    /// See [Scan::starting_at].
    Key(SeekFrom),
}

/// The key that a scan starts at. See [Scan::starting_at].
#[derive(Debug)]
pub(super) struct SeekFrom {
    /// `GE` and `GT` start at the first row whose key is at or after, or
    /// after, the key. `LE` and `LT` start at the last row whose key is at
    /// or before, or before, the key.
    pub(super) op: SeekOp,
    /// The first register of the key.
    pub(super) start_reg: usize,
    /// The number of registers of the key.
    pub(super) num_regs: usize,
    /// The columns of the key where a NULL in the key matches a NULL in
    /// the row. Only `GE` and `LE` read it.
    pub(super) null_matching_mask: NullMatchingMask,
    /// The label that a `GE` or `LE` seek goes to when it finds no row.
    /// `None` is the end of the loop.
    pub(super) if_no_row: Option<BranchOffset>,
    /// True when the cursor reads an index, and false when it reads a
    /// table by rowid.
    pub(super) is_index: bool,
}

impl<'a> Scan<'a> {
    /// The same rows in the opposite order when `reverse` is true.
    pub(super) fn rev_if(self, reverse: bool) -> Self {
        Self {
            reverse: self.reverse != reverse,
            ..self
        }
    }

    /// Only the first row that the loop reads. The body does not run
    /// when there is no row.
    pub(crate) fn first(self) -> Self {
        Self {
            only_first: true,
            ..self
        }
    }

    /// Says that the loop reads all rows of the table or the index, with
    /// no key that limits them. The step to the next row counts as a
    /// step of a full scan in the statistics of the statement.
    pub(super) fn full(self) -> Self {
        Self { full: true, ..self }
    }

    /// Starts the loop at the row that the cursor is on, for a cursor
    /// that Rust code moved to its first row with a seek. The loop does
    /// not move the cursor to the first or the last row, and the Rust
    /// code jumps to the end of the loop when there is no row.
    pub(super) fn positioned(self) -> Self {
        Self {
            start: ScanStart::Positioned,
            ..self
        }
    }

    /// Starts the loop at the row that a seek with `key` finds, and not at
    /// the first row of the cursor. The loop reads the rows from there to
    /// the end of the cursor, so the body leaves the loop when a row is
    /// past the last key that it wants, with a condition such as
    /// [index_key_reached].
    pub(super) fn starting_at(self, key: SeekFrom) -> Self {
        Self {
            start: ScanStart::Key(key),
            ..self
        }
    }

    /// Runs `code` one time after the cursor is on its first row and before
    /// the code for each row. Use it for values that each row compares
    /// with and that the start of the loop cannot compute before it moves
    /// the cursor, such as the last key of a range in the registers of
    /// the first key.
    pub(super) fn before_rows(self, code: Code<'a>) -> Self {
        Self {
            before_rows: code,
            ..self
        }
    }

    /// Makes the loop use labels that Rust code allocated, for Rust code
    /// that jumps to them: `start` is the first instruction of the code
    /// for each row, `next` is the step to the next row, and `end` is the
    /// first instruction after the loop.
    pub(super) fn labeled(
        self,
        start: BranchOffset,
        next: BranchOffset,
        end: BranchOffset,
    ) -> Self {
        Self {
            labels: Some([start, next, end]),
            ..self
        }
    }
}

/// Makes the table cursor find the row of the current entry of the index
/// cursor when code reads the table cursor. It does nothing for an index
/// that has no rowid, because its entry cannot find a row.
pub(super) fn deferred_seek<'a>(index_cursor_id: CursorID, table_cursor_id: CursorID) -> Code<'a> {
    Code {
        stmts: vec![Stmt::Emit(EmitCode::new(move |program| {
            program.emit_deferred_seek(index_cursor_id, table_cursor_id);
            Ok(())
        }))],
    }
}

/// A write cursor on a table, for a `for` loop that updates rows.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TableCursor {
    cursor_id: CursorID,
    mvcc: bool,
}

impl TableCursor {
    /// `mvcc` is true when the database of the table uses MVCC.
    pub(crate) fn new(cursor_id: CursorID, mvcc: bool) -> Self {
        Self { cursor_id, mvcc }
    }
}

/// The name of a variable of the `vdbe!` language. The macro makes one
/// Rust local of this type for each variable, so that the code can give
/// the variable to a Rust function.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Var(pub(crate) &'static str);

impl Var {
    pub(crate) fn name(self) -> &'static str {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    /// Equal, with NULL equal to NULL.
    Is,
    /// Not equal, with NULL equal to NULL.
    IsNot,
}

impl CompareOp {
    /// The operator that is true when this one is false. For the first six
    /// operators, neither is true when an operand is NULL.
    fn negated(self) -> Self {
        match self {
            Self::Eq => Self::Ne,
            Self::Ne => Self::Eq,
            Self::Lt => Self::Ge,
            Self::Le => Self::Gt,
            Self::Gt => Self::Le,
            Self::Ge => Self::Lt,
            Self::Is => Self::IsNot,
            Self::IsNot => Self::Is,
        }
    }

    /// True for the operators that give NULL when an operand is NULL.
    fn is_null_when_operand_is_null(self) -> bool {
        !matches!(self, Self::Is | Self::IsNot)
    }
}

/// What a name refers to while the tree is lowered.
#[derive(Clone, Copy)]
enum Binding {
    Register {
        reg: usize,
        mutable: bool,
    },
    /// `len` registers that are next to each other, from `first`.
    Registers {
        first: usize,
        len: usize,
    },
    Row {
        cursor_id: CursorID,
        /// See [Scan::mvcc].
        mvcc: Option<bool>,
    },
    /// Labels in [Lowering::labels], from `first`. `count` is `None` for a
    /// name that is one label.
    Labels {
        first: usize,
        count: Option<usize>,
    },
}

/// The jump targets of a loop that is being lowered.
#[derive(Clone, Copy)]
struct LoopLabels {
    /// The instruction that moves the cursor to the next row.
    next: BranchOffset,
    /// The first instruction after the loop.
    end: BranchOffset,
}

/// A label that a `Labels` statement declared.
struct DeclaredLabel {
    offset: BranchOffset,
    /// True when a `Place` statement put the label in the program.
    placed: bool,
}

struct Lowering<'p, 'r, 's, 'c> {
    program: &'p mut ProgramBuilder,
    /// The resolver for the Rust emitters that need one. `None` when the
    /// caller gave no resolver.
    resolver: Option<&'r mut Resolver<'s>>,
    /// The names in scope. The last binding of a name is the visible one.
    bindings: Vec<(&'static str, Binding)>,
    /// The loops around the current statement, the innermost last.
    loops: Vec<LoopLabels>,
    labels: Vec<DeclaredLabel>,
    /// See [OpenCode::tails].
    tails: Vec<Tail<'c>>,
    yields: YieldUse,
}

impl<'p, 'r, 's, 'c> Lowering<'p, 'r, 's, 'c> {
    /// A lowering that continues from the state of `open`.
    fn new(
        program: &'p mut ProgramBuilder,
        resolver: Option<&'r mut Resolver<'s>>,
        open: OpenCode<'c>,
    ) -> Self {
        let OpenCode {
            bindings,
            loops,
            labels,
            tails,
            yields,
        } = open;
        Self {
            program,
            resolver,
            bindings,
            loops,
            labels,
            tails,
            yields,
        }
    }

    /// The state of a lowering that stopped at the `yield` statement.
    fn suspend(self) -> Result<OpenCode<'c>> {
        if self.yields != YieldUse::Seen {
            bail_error!(
                InternalError,
                "vdbe code: `Code::open` needs code with an `yield` statement"
            );
        }
        Ok(OpenCode {
            bindings: self.bindings,
            loops: self.loops,
            labels: self.labels,
            tails: self.tails,
            yields: self.yields,
        })
    }

    /// Emits what is left of a statement after the inner code.
    fn tail(&mut self, tail: Tail<'c>) -> Result<()> {
        match tail {
            Tail::Block { rest, scope_start } => {
                for stmt in rest {
                    self.stmt(stmt)?;
                }
                self.bindings.truncate(scope_start);
            }
            Tail::Scan(tail) => self.scan_tail(tail),
            Tail::Lookup { end } => self.lookup_row_tail(end),
            Tail::RowSetLoop(tail) => self.rowset_loop_tail(tail),
            Tail::Else {
                after_then,
                otherwise,
            } => {
                self.else_part(after_then, otherwise)?;
            }
            Tail::Place(label) => self.program.preassign_label_to_next_insn(label),
        }
        Ok(())
    }

    /// The program and the resolver, for a Rust emitter that needs the
    /// resolver.
    fn program_and_resolver(&mut self) -> Result<(&mut ProgramBuilder, &mut Resolver<'s>)> {
        match self.resolver.as_deref_mut() {
            Some(resolver) => Ok((self.program, resolver)),
            None => bail_error!(
                InternalError,
                "vdbe code: an `emit` with a `resolver` parameter needs `Code::emit_with`"
            ),
        }
    }

    fn block(&mut self, code: Code<'c>) -> Result<Flow> {
        let scope_start = self.bindings.len();
        let mut stmts = code.stmts.into_iter();
        while let Some(stmt) = stmts.next() {
            if self.stmt(stmt)? == Flow::AtYield {
                // The names of the block stay in scope for the statements
                // after `yield`.
                self.tails.push(Tail::Block {
                    rest: stmts,
                    scope_start,
                });
                return Ok(Flow::AtYield);
            }
        }
        self.bindings.truncate(scope_start);
        Ok(Flow::Done)
    }

    fn stmt(&mut self, stmt: Stmt<'c>) -> Result<Flow> {
        match stmt {
            Stmt::Yield => {
                match self.yields {
                    YieldUse::Allowed => self.yields = YieldUse::Seen,
                    YieldUse::NotAllowed => bail_error!(
                        InternalError,
                        "vdbe code: code with an `yield` statement needs `Code::open`"
                    ),
                    YieldUse::Seen => {
                        bail_error!(InternalError, "vdbe code: `yield` is at two places")
                    }
                }
                return Ok(Flow::AtYield);
            }
            Stmt::Let {
                name,
                mutable,
                len,
                value,
            } => self.let_stmt(name, mutable, len, value)?,
            Stmt::Store { register, value } => {
                self.value_into(value, register, Hoist::No)?;
            }
            Stmt::Assign { name, index, value } => {
                let dest = self.assign_target(name, index)?;
                // The register changes later, so its value cannot move to
                // the start of the program.
                self.value_into(value, dest, Hoist::No)?;
            }
            Stmt::Scan { row, source, body } => return self.scan(row, source, body),
            Stmt::Lookup { row, source, body } => return self.lookup_row(row, source, body),
            Stmt::RowSetLoop { name, source, body } => return self.rowset_loop(name, source, body),
            Stmt::If {
                cond,
                then,
                otherwise,
            } => return self.if_stmt(cond, then, otherwise),
            Stmt::Continue => {
                let target_pc = self.innermost_loop("continue")?.next;
                self.program.emit_insn(Insn::Goto { target_pc });
            }
            Stmt::Break => {
                let target_pc = self.innermost_loop("break")?.end;
                self.program.emit_insn(Insn::Goto { target_pc });
            }
            Stmt::Labels { name, count } => {
                let first = self.labels.len();
                for _ in 0..count.unwrap_or(1) {
                    let offset = self.program.allocate_label();
                    self.labels.push(DeclaredLabel {
                        offset,
                        placed: false,
                    });
                }
                self.bindings.push((name, Binding::Labels { first, count }));
            }
            Stmt::Place(label) => {
                let declared = self.label(label)?;
                if declared.placed {
                    bail_error!(
                        InternalError,
                        "vdbe code: the label `{}` is at two places",
                        label.name
                    );
                }
                declared.placed = true;
                let offset = declared.offset;
                self.program.preassign_label_to_next_insn(offset);
            }
            Stmt::PlaceOffset(label) => self.program.preassign_label_to_next_insn(label),
            Stmt::GotoOffset(target_pc) => self.program.emit_insn(Insn::Goto { target_pc }),
            Stmt::Goto(label) => {
                let target_pc = self.label(label)?.offset;
                self.program.emit_insn(Insn::Goto { target_pc });
            }
            Stmt::Delete { row, counted } => {
                let (cursor_id, _) = self.row(row)?;
                let table_name = self.table_name(cursor_id)?;
                self.program.emit_insn(Insn::Delete {
                    cursor_id,
                    table_name,
                    // The flag keeps the delete out of the change counts.
                    is_part_of_update: !counted,
                });
            }
            Stmt::Emit(EmitCode::Plain(emit)) => emit(self.program)?,
            Stmt::Emit(EmitCode::WithResolver(emit)) => {
                let (program, resolver) = self.program_and_resolver()?;
                emit(program, resolver)?
            }
            Stmt::Op(op) => self.op(op, ())?,
            Stmt::Insert {
                cursor,
                values,
                counted,
            } => {
                let record_reg = self.record(cursor, values, None)?;
                let rowid_reg = self.program.alloc_register();
                self.program.emit_insn(Insn::NewRowid {
                    cursor,
                    rowid_reg,
                    prev_largest_reg: 0,
                });
                let table_name = self.table_name(cursor)?;
                self.program.emit_insn(Insn::Insert {
                    cursor,
                    key_reg: rowid_reg,
                    record_reg,
                    flag: if counted {
                        InsertFlags::new()
                    } else {
                        InsertFlags::new().require_seek().skip_all_change_counts()
                    },
                    table_name,
                });
            }
            Stmt::Update {
                row,
                values,
                counted,
            } => self.update(row, values, counted)?,
            Stmt::Block(code) => return self.block(code),
        }
        Ok(Flow::Done)
    }

    fn let_stmt(
        &mut self,
        name: &'static str,
        mutable: bool,
        len: Option<usize>,
        value: Option<Expr>,
    ) -> Result<()> {
        let binding = match (len, value) {
            (Some(len), None) => Binding::Registers {
                first: self.program.alloc_registers(len),
                len,
            },
            (None, None) => Binding::Register {
                reg: self.program.alloc_register(),
                mutable,
            },
            (None, Some(value)) => {
                // An immutable name can share the register of an other
                // immutable name. In all other cases the name needs its own
                // register, because one of the two can change.
                let shared = match self.register_of(&value)? {
                    Some((reg, false)) if !mutable => Some(reg),
                    _ => None,
                };
                let reg = match shared {
                    Some(reg) => reg,
                    None => {
                        let reg = self.program.alloc_register();
                        let hoist = if mutable { Hoist::No } else { Hoist::Yes };
                        self.value_into(value, reg, hoist)?;
                        reg
                    }
                };
                Binding::Register { reg, mutable }
            }
            (Some(_), Some(_)) => {
                bail_error!(
                    InternalError,
                    "vdbe code: `{name}` has several registers and one value"
                )
            }
        };
        self.bindings.push((name, binding));
        Ok(())
    }

    /// Returns the register that an assignment to `name`, or to
    /// `name[index]`, writes.
    fn assign_target(&self, name: &'static str, index: Option<usize>) -> Result<usize> {
        match (self.lookup(name)?, index) {
            (Binding::Register { reg, mutable: true }, None) => Ok(reg),
            (Binding::Register { mutable: false, .. }, None) => {
                bail_error!(InternalError, "vdbe code: `{name}` is not `mut`")
            }
            (Binding::Registers { first, len }, Some(index)) if index < len => Ok(first + index),
            _ => bail_error!(
                InternalError,
                "vdbe code: `{name}` is not a register that an assignment can write"
            ),
        }
    }

    fn update(&mut self, row: &'static str, values: Vec<Expr>, counted: bool) -> Result<()> {
        let (cursor_id, mvcc) = self.row(row)?;
        let Some(mvcc) = mvcc else {
            bail_error!(
                InternalError,
                "vdbe code: `update {row}` needs a loop over a `TableCursor`"
            );
        };
        let record_reg = self.record(cursor_id, values, None)?;
        let rowid_reg = self.program.alloc_register();
        self.program.emit_insn(Insn::RowId {
            cursor_id,
            dest: rowid_reg,
        });
        let table_name = self.table_name(cursor_id)?;
        // With MVCC, an update is a delete and an insert. The delete ends
        // the old version of the row before the insert writes the new one.
        if mvcc {
            self.program.emit_insn(Insn::Delete {
                cursor_id,
                table_name: table_name.clone(),
                is_part_of_update: true,
            });
        }
        let flag = if counted {
            InsertFlags::new()
        } else {
            InsertFlags::new().skip_all_change_counts()
        };
        self.program.emit_insn(Insn::Insert {
            cursor: cursor_id,
            key_reg: rowid_reg,
            record_reg,
            flag,
            table_name,
        });
        Ok(())
    }

    /// Emits the instructions that compute `values` and make a record of
    /// them for the table of `cursor_id`. The record goes to the register
    /// `dest`, or to a new register. Returns the register of the record.
    fn record(
        &mut self,
        cursor_id: CursorID,
        values: Vec<Expr>,
        dest: Option<usize>,
    ) -> Result<usize> {
        let Some(table) = self.program.btree_table_from_cursor(cursor_id) else {
            bail_error!(
                InternalError,
                "vdbe code: a row write needs a cursor on a table"
            );
        };
        let columns = table.columns();
        if columns.len() != values.len() {
            bail_error!(
                InternalError,
                "vdbe code: {} values for the {} columns of {}",
                values.len(),
                columns.len(),
                table.name.as_str()
            );
        }
        // The record gets the affinities of the columns, as an INSERT
        // gives them. BLOB and NONE change no value.
        let affinities = columns.iter().map(|column| column.affinity());
        let affinity_str = affinities
            .clone()
            .any(|affinity| !matches!(affinity, Affinity::Blob | Affinity::None))
            .then(|| affinities.map(|affinity| affinity.aff_mask()).collect());

        let count = values.len();
        let start_reg = self.values_in_a_row(values)?;
        let record_reg = dest.unwrap_or_else(|| self.program.alloc_register());
        self.program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(start_reg),
            count: to_u32(count),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str,
        });
        Ok(record_reg)
    }

    fn table_name(&self, cursor_id: CursorID) -> Result<compact_str::CompactString> {
        self.scope().table_name(cursor_id)
    }

    fn scan(&mut self, row: &'static str, source: Scan<'c>, body: Code<'c>) -> Result<Flow> {
        let Scan {
            cursor_id,
            mvcc,
            reverse,
            only_first,
            full,
            start: scan_start,
            before_rows,
            labels,
        } = source;
        let [start, next, end] = match labels {
            Some(labels) => labels,
            None => [
                self.program.allocate_label(),
                self.program.allocate_label(),
                self.program.allocate_label(),
            ],
        };
        let labels = LoopLabels {
            // A loop of one row has no step to a next row.
            next: if only_first { end } else { next },
            end,
        };
        match scan_start {
            ScanStart::FirstRow => self.program.emit_insn(if reverse {
                Insn::Last {
                    cursor_id,
                    pc_if_empty: labels.end,
                }
            } else {
                Insn::Rewind {
                    cursor_id,
                    pc_if_empty: labels.end,
                }
            }),
            ScanStart::Positioned => {}
            ScanStart::Key(key) => self
                .program
                .emit_insn(seek_insn(cursor_id, key, labels.end)),
        }
        if self.block(before_rows)? == Flow::AtYield {
            bail_error!(
                InternalError,
                "vdbe code: `yield` cannot be in the code before the rows of a scan"
            );
        }
        self.program.preassign_label_to_next_insn(start);

        self.bindings.push((row, Binding::Row { cursor_id, mvcc }));
        self.loops.push(labels);
        let tail = ScanTail {
            cursor_id,
            reverse,
            only_first,
            full,
            start,
            labels,
        };
        if self.block(body)? == Flow::AtYield {
            self.tails.push(Tail::Scan(tail));
            return Ok(Flow::AtYield);
        }
        self.scan_tail(tail);
        Ok(Flow::Done)
    }

    fn scan_tail(&mut self, tail: ScanTail) {
        let ScanTail {
            cursor_id,
            reverse,
            only_first,
            full,
            start,
            labels,
        } = tail;
        self.loops.pop();
        self.bindings.pop();
        if !only_first {
            self.program.preassign_label_to_next_insn(labels.next);
            self.program.emit_insn(if reverse {
                Insn::Prev {
                    cursor_id,
                    pc_if_prev: start,
                    fullscan: full,
                    is_index: false,
                }
            } else {
                Insn::Next {
                    cursor_id,
                    pc_if_next: start,
                    fullscan: full,
                    is_index: false,
                }
            });
        }
        self.program.preassign_label_to_next_insn(labels.end);
    }

    fn lookup_row(&mut self, row: &'static str, source: RowAt, body: Code<'c>) -> Result<Flow> {
        let RowAt {
            cursor_id,
            mvcc,
            rowid,
        } = source;
        let rowid_reg = self.value(rowid)?;
        let end = self.program.allocate_label();
        self.program.emit_insn(Insn::NotExists {
            cursor: cursor_id,
            rowid_reg,
            target_pc: end,
        });

        self.bindings.push((row, Binding::Row { cursor_id, mvcc }));
        // There is one row, so `continue` and `break` both leave the body.
        self.loops.push(LoopLabels { next: end, end });
        if self.block(body)? == Flow::AtYield {
            self.tails.push(Tail::Lookup { end });
            return Ok(Flow::AtYield);
        }
        self.lookup_row_tail(end);
        Ok(Flow::Done)
    }

    fn lookup_row_tail(&mut self, end: BranchOffset) {
        self.loops.pop();
        self.bindings.pop();
        self.program.preassign_label_to_next_insn(end);
    }

    fn rowset_loop(
        &mut self,
        name: &'static str,
        source: RowSetValues,
        body: Code<'c>,
    ) -> Result<Flow> {
        let RowSetValues {
            rowset_reg,
            dest,
            labels,
        } = source;
        let reg = dest.unwrap_or_else(|| self.program.alloc_register());
        let tail = match labels {
            Some([start, next, end]) => RowSetLoopTail {
                start,
                next: Some(next),
                end,
            },
            None => RowSetLoopTail {
                start: self.program.allocate_label(),
                next: None,
                end: self.program.allocate_label(),
            },
        };
        // The read is the step of the loop too: it takes the next rowid,
        // or leaves the loop when the RowSet is empty. So `continue` goes
        // to the read, unless Rust code gave a label for the jump back.
        let labels = LoopLabels {
            next: tail.next.unwrap_or(tail.start),
            end: tail.end,
        };
        self.program.preassign_label_to_next_insn(tail.start);
        self.program.emit_insn(Insn::RowSetRead {
            rowset_reg,
            pc_if_empty: labels.end,
            dest_reg: reg,
        });

        let binding = Binding::Register {
            reg,
            mutable: false,
        };
        self.bindings.push((name, binding));
        self.loops.push(labels);
        if self.block(body)? == Flow::AtYield {
            self.tails.push(Tail::RowSetLoop(tail));
            return Ok(Flow::AtYield);
        }
        self.rowset_loop_tail(tail);
        Ok(Flow::Done)
    }

    fn rowset_loop_tail(&mut self, tail: RowSetLoopTail) {
        self.loops.pop();
        self.bindings.pop();
        if let Some(next) = tail.next {
            self.program.preassign_label_to_next_insn(next);
        }
        self.program.emit_insn(Insn::Goto {
            target_pc: tail.start,
        });
        self.program.preassign_label_to_next_insn(tail.end);
    }

    fn if_stmt(&mut self, cond: Expr, then: Code<'c>, otherwise: Option<Code<'c>>) -> Result<Flow> {
        // Rust knows the condition, so the program gets one block and no
        // jump.
        let cond = match cond.folded() {
            Expr::Bool(true) => return self.block(then),
            Expr::Bool(false) => return otherwise.map_or(Ok(Flow::Done), |code| self.block(code)),
            cond => cond,
        };
        // An `if` whose body is only a jump is one conditional jump. It
        // does not need a jump over a `Goto`.
        if otherwise.is_none() {
            let target = match then.stmts.as_slice() {
                [Stmt::Continue] => Some(self.innermost_loop("continue")?.next),
                [Stmt::Break] => Some(self.innermost_loop("break")?.end),
                [Stmt::Goto(label)] => Some(self.label(*label)?.offset),
                [Stmt::GotoOffset(target)] => Some(*target),
                _ => None,
            };
            if let Some(target) = target {
                self.jump_if_true(cond, target)?;
                return Ok(Flow::Done);
            }
        }

        let after_then = self.program.allocate_label();
        self.jump_if_not_true(cond, after_then)?;
        if self.block(then)? == Flow::AtYield {
            self.tails.push(Tail::Else {
                after_then,
                otherwise,
            });
            return Ok(Flow::AtYield);
        }
        self.else_part(after_then, otherwise)
    }

    /// Emits the part of an `if` statement after its first block.
    fn else_part(&mut self, after_then: BranchOffset, otherwise: Option<Code<'c>>) -> Result<Flow> {
        match otherwise {
            None => self.program.preassign_label_to_next_insn(after_then),
            Some(otherwise) => {
                let end = self.program.allocate_label();
                self.program.emit_insn(Insn::Goto { target_pc: end });
                self.program.preassign_label_to_next_insn(after_then);
                if self.block(otherwise)? == Flow::AtYield {
                    self.tails.push(Tail::Place(end));
                    return Ok(Flow::AtYield);
                }
                self.program.preassign_label_to_next_insn(end);
            }
        }
        Ok(Flow::Done)
    }

    /// Emits a jump to `target` that is taken when `cond` is true. The
    /// code after the jump runs when `cond` is false or NULL.
    fn jump_if_true(&mut self, cond: Expr, target: BranchOffset) -> Result<()> {
        match cond {
            Expr::Compare {
                op,
                lhs,
                rhs,
                collation,
            } => self.compare_jump(op, *lhs, *rhs, collation, target, CmpInsFlags::default()),
            Expr::And(lhs, rhs) => {
                let not_true = self.program.allocate_label();
                self.jump_if_not_true(*lhs, not_true)?;
                self.jump_if_true(*rhs, target)?;
                self.program.preassign_label_to_next_insn(not_true);
                Ok(())
            }
            // `a || a` is `a`. The two sides are equal when Rust values
            // that are equal give them, such as two spellings of a name.
            Expr::Or(lhs, rhs) if lhs.is_same_condition(&rhs) => self.jump_if_true(*rhs, target),
            Expr::Or(lhs, rhs) => {
                self.jump_if_true(*lhs, target)?;
                self.jump_if_true(*rhs, target)
            }
            Expr::Jump {
                op,
                true_when_it_jumps,
            } => self.jump(op, true_when_it_jumps, target),
            Expr::Not(cond) => self.jump_if_true(cond.negated()?, target),
            // A value is true when it is not zero and not NULL.
            value => {
                let reg = self.value(value)?;
                self.program.emit_insn(Insn::If {
                    reg,
                    target_pc: target,
                    jump_if_null: false,
                });
                Ok(())
            }
        }
    }

    /// Emits a jump to `target` that is taken when `cond` is false or
    /// NULL. The code after the jump runs when `cond` is true.
    fn jump_if_not_true(&mut self, cond: Expr, target: BranchOffset) -> Result<()> {
        match cond {
            Expr::Compare {
                op,
                lhs,
                rhs,
                collation,
            } => {
                // The negated comparison does not jump when an operand is
                // NULL, so the jump needs the flag for that case.
                let flags = if op.is_null_when_operand_is_null() {
                    CmpInsFlags::default().jump_if_null()
                } else {
                    CmpInsFlags::default()
                };
                self.compare_jump(op.negated(), *lhs, *rhs, collation, target, flags)
            }
            Expr::And(lhs, rhs) => {
                self.jump_if_not_true(*lhs, target)?;
                self.jump_if_not_true(*rhs, target)
            }
            Expr::Or(lhs, rhs) if lhs.is_same_condition(&rhs) => {
                self.jump_if_not_true(*rhs, target)
            }
            Expr::Or(lhs, rhs) => {
                let is_true = self.program.allocate_label();
                self.jump_if_true(*lhs, is_true)?;
                self.jump_if_not_true(*rhs, target)?;
                self.program.preassign_label_to_next_insn(is_true);
                Ok(())
            }
            Expr::Jump {
                op,
                true_when_it_jumps,
            } => self.jump(op, !true_when_it_jumps, target),
            Expr::Not(cond) => self.jump_if_not_true(cond.negated()?, target),
            value => {
                let reg = self.value(value)?;
                self.program.emit_insn(Insn::IfNot {
                    reg,
                    target_pc: target,
                    jump_if_null: true,
                });
                Ok(())
            }
        }
    }

    /// Emits the instruction of `op`, which jumps or does not. The code
    /// goes to `target` when the instruction jumps, if `to_target_when_it_jumps`
    /// is true, and when it does not jump, if not.
    fn jump(
        &mut self,
        op: Op<BranchOffset>,
        to_target_when_it_jumps: bool,
        target: BranchOffset,
    ) -> Result<()> {
        if to_target_when_it_jumps {
            return self.op(op, target);
        }
        let after = self.program.allocate_label();
        self.op(op, after)?;
        self.program.emit_insn(Insn::Goto { target_pc: target });
        self.program.preassign_label_to_next_insn(after);
        Ok(())
    }

    /// Emits the jump to `target_pc` that is taken when `lhs op rhs` is
    /// true.
    fn compare_jump(
        &mut self,
        op: CompareOp,
        lhs: Expr,
        rhs: Expr,
        collation: Option<CollationSeq>,
        target_pc: BranchOffset,
        flags: CmpInsFlags,
    ) -> Result<()> {
        // A test for NULL has its own instructions.
        if rhs == Expr::Null && !op.is_null_when_operand_is_null() {
            let reg = self.value(lhs)?;
            self.program.emit_insn(match op {
                CompareOp::Is => Insn::IsNull { reg, target_pc },
                _ => Insn::NotNull { reg, target_pc },
            });
            return Ok(());
        }
        let lhs = self.value(lhs)?;
        let rhs = self.value(rhs)?;
        let collation = collation.unwrap_or(CollationSeq::for_internal_values());
        self.program.emit_insn(match op {
            CompareOp::Eq => Insn::Eq {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            CompareOp::Ne => Insn::Ne {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            CompareOp::Lt => Insn::Lt {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            CompareOp::Le => Insn::Le {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            CompareOp::Gt => Insn::Gt {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            CompareOp::Ge => Insn::Ge {
                lhs,
                rhs,
                target_pc,
                flags,
                collation,
            },
            CompareOp::Is => Insn::Eq {
                lhs,
                rhs,
                target_pc,
                flags: flags.null_eq(),
                collation,
            },
            CompareOp::IsNot => Insn::Ne {
                lhs,
                rhs,
                target_pc,
                flags: flags.null_eq(),
                collation,
            },
        });
        Ok(())
    }

    /// Emits the instructions that compute `values` into registers that
    /// are next to each other, as `MakeRecord` and `Function` read them.
    /// Returns the first register. Values that are already in such
    /// registers, in the same order, are not copied.
    fn values_in_a_row(&mut self, values: Vec<Expr>) -> Result<usize> {
        let mut registers = Vec::with_capacity(values.len());
        for value in &values {
            registers.push(self.register_of(value)?.map(|(reg, _)| reg));
        }
        if let Some(Some(first)) = registers.first() {
            let in_a_row = registers
                .iter()
                .enumerate()
                .all(|(offset, reg)| *reg == Some(first + offset));
            if in_a_row {
                return Ok(*first);
            }
        }
        let start_reg = self.program.alloc_registers(values.len());
        for (offset, value) in values.into_iter().enumerate() {
            self.value_into(value, start_reg + offset, Hoist::Yes)?;
        }
        Ok(start_reg)
    }

    /// Emits the instructions that compute `expr`, and returns the register
    /// that holds the value.
    fn value(&mut self, expr: Expr) -> Result<usize> {
        if let Some((reg, _)) = self.register_of(&expr)? {
            return Ok(reg);
        }
        let expr = match expr {
            Expr::Emit(Emit::Register(emit)) => return emit(self.program),
            Expr::Emit(Emit::RegisterWithResolver(emit)) => {
                let (program, resolver) = self.program_and_resolver()?;
                return emit(program, resolver);
            }
            Expr::Record { cursor, values } => return self.record(cursor, values, None),
            expr => expr,
        };
        let dest = self.program.alloc_register();
        self.value_into(expr, dest, Hoist::Yes)?;
        Ok(dest)
    }

    /// Emits the instructions that compute `expr` in the register `dest`.
    fn value_into(&mut self, expr: Expr, dest: usize, hoist: Hoist) -> Result<()> {
        if let Some((src_reg, _)) = self.register_of(&expr)? {
            self.program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg: dest,
                extra_amount: 0,
            });
            return Ok(());
        }
        match expr {
            Expr::Var(name) => {
                bail_error!(InternalError, "vdbe code: `{name}` is a row, not a value")
            }
            Expr::Register(_) => unreachable!("register_of gives each register"),
            Expr::Op(op) => self.op(op, dest)?,
            Expr::InPlace { base, op } => {
                let in_place = self.register_of(&base)?.is_some_and(|(reg, _)| reg == dest);
                if !in_place {
                    self.value_into(*base, dest, Hoist::No)?;
                }
                self.op(op, dest)?;
            }
            Expr::Record { cursor, values } => {
                self.record(cursor, values, Some(dest))?;
            }
            Expr::Emit(Emit::Into(emit)) => emit(self.program, dest)?,
            Expr::Emit(Emit::IntoWithResolver(emit)) => {
                let (program, resolver) = self.program_and_resolver()?;
                emit(program, resolver, dest)?
            }
            Expr::Emit(emit @ (Emit::Register(_) | Emit::RegisterWithResolver(_))) => {
                let src_reg = self.value(Expr::Emit(emit))?;
                self.program.emit_insn(Insn::Copy {
                    src_reg,
                    dst_reg: dest,
                    extra_amount: 0,
                });
            }
            Expr::Add(value, amount) => {
                let in_place = self
                    .register_of(&value)?
                    .is_some_and(|(reg, _)| reg == dest);
                if !in_place {
                    self.value_into(*value, dest, Hoist::No)?;
                }
                self.program.emit_insn(Insn::AddImm {
                    register: dest,
                    value: amount,
                });
            }
            Expr::Index { name, index } => {
                let (cursor_id, _) = self.row(name)?;
                self.program.emit_column_or_rowid(cursor_id, index, dest);
            }
            Expr::Text(text) => {
                self.program.emit_string8(text, dest);
                if hoist == Hoist::Yes {
                    self.program.mark_last_insn_constant();
                }
            }
            Expr::Integer(value) => {
                self.program.emit_int(value, dest);
                if hoist == Hoist::Yes {
                    self.program.mark_last_insn_constant();
                }
            }
            Expr::Null => self.program.emit_null(dest, None),
            Expr::Cast(value, affinity) => {
                // The cast changes `dest` in place, so `dest` must get the
                // value again each time.
                self.value_into(*value, dest, Hoist::No)?;
                self.program.emit_insn(Insn::Cast {
                    reg: dest,
                    affinity,
                });
            }
            Expr::Call(Call { func, args }) => {
                let arg_count = args.len();
                let start_reg = self.values_in_a_row(args)?;
                self.program.emit_insn(Insn::Function {
                    constant_mask: 0,
                    start_reg: to_u32(start_reg),
                    dest: to_u32(dest),
                    func: FuncCtx::new(func, arg_count),
                });
            }
            Expr::Compare { .. }
            | Expr::And(..)
            | Expr::Or(..)
            | Expr::Bool(_)
            | Expr::Not(_)
            | Expr::Jump { .. } => {
                bail_error!(
                    InternalError,
                    "vdbe code: a condition as a value is not supported"
                )
            }
        }
        Ok(())
    }

    /// Returns the register that already holds `expr`, and whether the
    /// register can change, when `expr` is the name of a register.
    fn register_of(&self, expr: &Expr) -> Result<Option<(usize, bool)>> {
        Ok(match *expr {
            Expr::Var(name) => match self.lookup(name)? {
                Binding::Register { reg, mutable } => Some((reg, mutable)),
                _ => None,
            },
            Expr::Index { name, index } => match self.lookup(name)? {
                Binding::Registers { first, len } => {
                    if index >= len {
                        bail_error!(
                            InternalError,
                            "vdbe code: `{name}[{index}]` is past the {len} registers of `{name}`"
                        );
                    }
                    Some((first + index, true))
                }
                _ => None,
            },
            // The code does not know if the register changes.
            Expr::Register(reg) => Some((reg, true)),
            _ => None,
        })
    }

    /// Returns the cursor of the row `name`, and whether its table uses
    /// MVCC when the loop says it.
    fn row(&self, name: &'static str) -> Result<(CursorID, Option<bool>)> {
        match self.lookup(name)? {
            Binding::Row { cursor_id, mvcc } => Ok((cursor_id, mvcc)),
            _ => bail_error!(InternalError, "vdbe code: `{name}` is not a row"),
        }
    }

    fn label(&mut self, label: LabelRef) -> Result<&mut DeclaredLabel> {
        let LabelRef { name, index } = label;
        let position = match (self.lookup(name)?, index) {
            (Binding::Labels { first, count: None }, None) => first,
            (
                Binding::Labels {
                    first,
                    count: Some(count),
                },
                Some(index),
            ) if index < count => first + index,
            _ => bail_error!(
                InternalError,
                "vdbe code: `{name}` with index {index:?} is not a label"
            ),
        };
        Ok(&mut self.labels[position])
    }

    fn lookup(&self, name: &'static str) -> Result<Binding> {
        self.scope().lookup(name)
    }

    fn scope(&self) -> Scope<'_> {
        Scope {
            bindings: &self.bindings,
            program: self.program,
        }
    }

    /// Emits the instruction of `op`, after the instructions that compute
    /// its operands.
    fn op<H>(&mut self, op: Op<H>, hole: H) -> Result<()> {
        let mut operands = Vec::with_capacity(op.operands.len());
        for operand in op.operands {
            operands.push(self.value(operand)?);
        }
        let insn = (op.build)(&self.scope(), &operands, hole)?;
        self.program.emit_insn(insn);
        Ok(())
    }

    fn innermost_loop(&self, stmt: &str) -> Result<LoopLabels> {
        match self.loops.last() {
            Some(labels) => Ok(*labels),
            None => bail_error!(InternalError, "vdbe code: `{stmt}` is not in a loop"),
        }
    }
}

/// Says if a constant that an instruction loads can move to the start of
/// the program, where it runs one time.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hoist {
    Yes,
    No,
}

/// The instruction that moves `cursor_id` to its next row, and jumps to
/// `pc_if_next` when there is one.
/// The instruction that moves `cursor_id` to the row that a scan from
/// `key` starts at. `end` is the end of the loop.
fn seek_insn(cursor_id: CursorID, key: SeekFrom, end: BranchOffset) -> Insn {
    let SeekFrom {
        op,
        start_reg,
        num_regs,
        null_matching_mask,
        if_no_row,
        is_index,
    } = key;
    match op {
        SeekOp::GE { eq_only } => Insn::SeekGE {
            is_index,
            cursor_id,
            start_reg,
            num_regs,
            target_pc: if_no_row.unwrap_or(end),
            eq_only,
            null_matching_mask,
        },
        SeekOp::GT => Insn::SeekGT {
            is_index,
            cursor_id,
            start_reg,
            num_regs,
            target_pc: end,
        },
        SeekOp::LE { eq_only } => Insn::SeekLE {
            is_index,
            cursor_id,
            start_reg,
            num_regs,
            target_pc: if_no_row.unwrap_or(end),
            eq_only,
            null_matching_mask,
        },
        SeekOp::LT => Insn::SeekLT {
            is_index,
            cursor_id,
            start_reg,
            num_regs,
            target_pc: end,
        },
    }
}

fn next_row(cursor_id: CursorID, pc_if_next: BranchOffset) -> Insn {
    Insn::Next {
        cursor_id,
        pc_if_next,
        fullscan: false,
        is_index: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vdbe::builder::{CursorType, ProgramBuilderOpts, QueryMode};
    use turso_macros::vdbe;

    fn new_program() -> ProgramBuilder {
        ProgramBuilder::new(
            QueryMode::Normal,
            crate::schema::ident::SqliteIdentRules::get(),
            None,
            ProgramBuilderOpts::new(1, 0, 0),
        )
    }

    /// Emits `code` into a new program that has one cursor, and returns
    /// the instructions.
    fn lower(code: impl FnOnce(CursorID) -> Code<'static>) -> Result<Vec<Insn>> {
        let mut program = new_program();
        let cursor = program.alloc_cursor_id(CursorType::Sorter);
        code(cursor).emit(&mut program)?;
        Ok(program.insns)
    }

    #[test]
    fn scan_is_rewind_body_next() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor.scan() {
                    let a = row[2];
                }
            }
        })
        .unwrap();
        let [Insn::Rewind { pc_if_empty, .. }, Insn::Column { column: 2, .. }, Insn::Next { pc_if_next, .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(pc_if_empty, pc_if_next);
    }

    #[test]
    fn reverse_scan_is_last_body_prev() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor.scan().rev_if(true) {
                    let a = row[2];
                }
            }
        })
        .unwrap();
        let [Insn::Last { pc_if_empty, .. }, Insn::Column { column: 2, .. }, Insn::Prev { pc_if_prev, .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(pc_if_empty, pc_if_prev);
    }

    #[test]
    fn first_row_of_a_scan_has_no_step_to_a_next_row() {
        for reverse in [false, true] {
            let insns = lower(|cursor| {
                vdbe! {
                    for row in cursor.scan().rev_if(reverse).first() {
                        if row[0] is null {
                            continue;
                        }
                        let a = row[2];
                    }
                }
            })
            .unwrap();
            // `continue` goes to the end of the loop: the jump of the
            // positioning instruction and the jump of `continue` have the
            // same target.
            let [first, Insn::Column { column: 0, .. }, Insn::IsNull { target_pc, .. }, Insn::Column { column: 2, .. }] =
                insns.as_slice()
            else {
                panic!("unexpected instructions: {insns:?}");
            };
            let pc_if_empty = match first {
                Insn::Rewind { pc_if_empty, .. } if !reverse => pc_if_empty,
                Insn::Last { pc_if_empty, .. } if reverse => pc_if_empty,
                other => panic!("unexpected first instruction: {other:?}"),
            };
            assert_eq!(pc_if_empty, target_pc);
        }
    }

    #[test]
    fn row_at_runs_its_body_for_the_row_with_the_rowid() {
        let insns = lower_on_table(|cursor| {
            let table = TableCursor::new(cursor, false);
            vdbe! {
                let id = 7;
                for row in table.row_at(id) {
                    update row to (row[0], "x");
                }
                open_read(cursor, 1, 0);
            }
        })
        .unwrap();
        let [Insn::Integer { value: 7, dest }, Insn::NotExists {
            rowid_reg,
            target_pc,
            ..
        }, Insn::Column { column: 0, .. }, Insn::String8 { .. }, Insn::MakeRecord { .. }, Insn::RowId { .. }, Insn::Insert { .. }, Insn::OpenRead { .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(dest, rowid_reg);
        assert!(matches!(target_pc, BranchOffset::Label(_)));
    }

    #[test]
    fn rowset_loop_reads_a_rowid_and_jumps_back_to_the_read() {
        let insns = lower(|_| {
            vdbe! {
                for id in rowset(3).read_into(9) {
                    if id == 5 {
                        continue;
                    }
                    let copy = id + 1;
                }
            }
        })
        .unwrap();
        let [Insn::RowSetRead {
            rowset_reg: 3,
            dest_reg: 9,
            pc_if_empty,
        }, Insn::Integer { value: 5, .. }, Insn::Eq {
            lhs: 9, target_pc, ..
        }, Insn::Copy { src_reg: 9, .. }, Insn::AddImm { .. }, Insn::Goto { target_pc: back }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        // `continue` and the end of the body both go to the read.
        assert_eq!(target_pc, back);
        assert_ne!(pc_if_empty, back);
    }

    #[test]
    fn row_exists_finds_a_row_again_and_a_cursor_deletes_its_row() {
        let insns = lower_on_table(|cursor| {
            vdbe! {
                for row in cursor.row_at(Expr::Register(4)) {
                    if !row_exists(cursor, reg(4)) {
                        break;
                    }
                    delete_row_of(cursor);
                }
                delete_virtual_row(cursor, 4);
            }
        })
        .unwrap();
        let [Insn::NotExists {
            rowid_reg: 4,
            target_pc: no_row,
            ..
        }, Insn::NotExists {
            rowid_reg: 4,
            target_pc: gone,
            ..
        }, Insn::Delete {
            is_part_of_update: false,
            ..
        }, Insn::VUpdate {
            start_reg: 4,
            arg_count: 2,
            ..
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        // `break` leaves the body of the one row.
        assert_eq!(no_row, gone);
    }

    #[test]
    fn emitter_with_a_resolver_needs_emit_with() {
        let statement = lower(|_| {
            vdbe! {
                emit(|_program, _resolver| Ok(()));
            }
        });
        let register = lower(|_| {
            vdbe! {
                let a = emit(|_program, _resolver| Ok(1));
            }
        });
        let into = lower(|_| {
            vdbe! {
                let mut a = emit(|_program, _resolver, _dest| Ok(()));
            }
        });
        for no_resolver in [statement, register, into] {
            assert!(no_resolver.is_err_and(|err| err.to_string().contains("`Code::emit_with`")));
        }
    }

    #[test]
    fn rust_labels_are_targets_and_rowset_conditions_jump_to_them() {
        let mut program = new_program();
        let (start, end) = (program.allocate_label(), program.allocate_label());
        let code = vdbe! {
                label(start):
                if !rowset_has(3, reg(2)) {
                    goto label(end);
                }
                rowset_add(4, reg(2));
                if seek_rowid(0, reg(2)) {}
                goto label(start);
                label(end):
        };
        code.emit(&mut program).unwrap();
        let insns = program.insns;
        let [Insn::RowSetTest {
            rowset_reg: 3,
            value_reg: 2,
            pc_if_found,
            batch: -1,
        }, Insn::Goto { target_pc: to_end }, Insn::RowSetAdd {
            rowset_reg: 4,
            value_reg: 2,
        }, Insn::SeekRowid {
            src_reg: 2,
            target_pc: no_row,
            ..
        }, Insn::Goto { target_pc: back }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(to_end, back);
        assert_ne!(pc_if_found, no_row);
    }

    #[test]
    fn open_stops_at_yield_and_close_emits_the_rest() {
        let mut program = new_program();
        let (start, next, end) = (
            program.allocate_label(),
            program.allocate_label(),
            program.allocate_label(),
        );
        let code = vdbe! {
            let before = 1;
            for id in rowset(3).read_into(9).labeled(start, next, end) {
                if id != 5 {
                    let seen = id;
                    yield;
                    reg(7) = seen;
                }
            }
            reg(8) = before;
        };
        let open = code.open(&mut program).unwrap();
        // The caller emits the inner code. It can jump to the labels.
        program.emit_insn(Insn::Goto { target_pc: next });
        open.close(&mut program).unwrap();

        let insns = program.insns;
        let [Insn::Integer { dest: before, .. }, Insn::RowSetRead {
            rowset_reg: 3,
            dest_reg: 9,
            pc_if_empty,
        }, Insn::Integer { value: 5, .. }, Insn::Eq { lhs: 9, .. }, Insn::Goto { target_pc: inner }, Insn::Copy {
            src_reg: 9,
            dst_reg: 7,
            ..
        }, Insn::Goto { target_pc: back }, Insn::Copy {
            src_reg: before_again,
            dst_reg: 8,
            ..
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        // The names before `yield` are in scope after it.
        assert_eq!(before, before_again);
        assert_eq!(
            (*pc_if_empty, *inner, *back),
            (end, next, start),
            "the loop uses the labels of the Rust code"
        );
    }

    #[test]
    fn full_scan_and_positioned_scan_use_the_labels_of_rust_code() {
        let mut program = new_program();
        let cursor = program.alloc_cursor_id(CursorType::Sorter);
        let index = program.alloc_cursor_id(CursorType::Sorter);
        let [start, next, end] = [(); 3].map(|()| program.allocate_label());
        let code = vdbe! {
            for _row in cursor.scan().rev_if(true).full().labeled(start, next, end) {
                yield;
            }
        };
        let open = code.open(&mut program).unwrap();
        program.emit_insn(Insn::Goto { target_pc: next });
        open.close(&mut program).unwrap();

        let [seek_start, seek_next, seek_end] = [(); 3].map(|()| program.allocate_label());
        // Rust code moves the cursor to its first row with a seek.
        program.emit_insn(Insn::Rewind {
            cursor_id: index,
            pc_if_empty: seek_end,
        });
        let code = vdbe! {
            for _row in index.scan().positioned().labeled(seek_start, seek_next, seek_end) {
                yield;
            }
        };
        let open = code.open(&mut program).unwrap();
        open.close(&mut program).unwrap();

        let insns = program.insns;
        let [Insn::Last { pc_if_empty, .. }, Insn::Goto { target_pc: step }, Insn::Prev {
            pc_if_prev,
            fullscan: true,
            ..
        }, Insn::Rewind { .. }, Insn::Next {
            cursor_id,
            pc_if_next,
            fullscan: false,
            ..
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!((*pc_if_empty, *step, *pc_if_prev), (end, next, start));
        // The loop over the cursor that is on a row has no instruction
        // before its step.
        assert_eq!((*cursor_id, *pc_if_next), (index, seek_start));
    }

    #[test]
    fn scan_from_a_key_seeks_and_leaves_the_loop_past_the_last_key() {
        let mut program = new_program();
        let index = program.alloc_cursor_id(CursorType::Sorter);
        let table = program.alloc_cursor_id(CursorType::Sorter);
        let first_key = |is_index| SeekFrom {
            op: SeekOp::GE { eq_only: false },
            start_reg: 4,
            num_regs: 2,
            null_matching_mask: NullMatchingMask::default(),
            if_no_row: None,
            is_index,
        };
        let last_key: Code = vdbe! { reg(5) = 9; };
        let code = vdbe! {
            for _row in index.scan().starting_at(first_key(true)).before_rows(last_key) {
                if index_key_reached(index, SeekOp::GT, 4, 2) {
                    break;
                }
                yield;
            }
            for _row in table.scan().rev_if(true).starting_at(first_key(false)) {
                if rowid_reached(table, SeekOp::LT, 4, Affinity::Integer) {
                    break;
                }
            }
        };
        let open = code.open(&mut program).unwrap();
        program.emit_insn(Insn::Noop);
        open.close(&mut program).unwrap();

        let insns = program.insns;
        let [Insn::SeekGE {
            is_index: true,
            start_reg: 4,
            num_regs: 2,
            target_pc: no_row,
            ..
        }, Insn::Integer { dest: 5, .. }, Insn::IdxGT {
            start_reg: 4,
            num_regs: 2,
            target_pc: past,
            ..
        }, Insn::Noop, Insn::Next { pc_if_next, .. }, Insn::SeekGE {
            is_index: false, ..
        }, Insn::RowId { dest: rowid, .. }, Insn::Lt { lhs, rhs: 4, .. }, Insn::Prev { .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        // A seek that finds no row and a row past the last key both leave
        // the loop. The code before the rows runs one time.
        assert_eq!(no_row, past);
        assert_ne!(pc_if_next, past);
        assert_eq!(rowid, lhs);
    }

    #[test]
    fn detach_refuses_open_code_with_code_after_yield() {
        let mut program = new_program();
        let code: Code = vdbe! {
            yield;
            reg(1) = 2;
        };
        assert!(code.open(&mut program).unwrap().detach().is_err());
    }

    #[test]
    fn detach_keeps_the_end_of_the_loop() {
        let mut program = new_program();
        let cursor = program.alloc_cursor_id(CursorType::Sorter);
        let code: Code = vdbe! {
            emit(|program| {
                program.emit_insn(Insn::Noop);
                Ok(())
            });
            for _row in cursor.scan() {
                yield;
            }
        };
        let open = code.open(&mut program).unwrap().detach().unwrap();
        open.close(&mut program).unwrap();
        assert!(matches!(
            program.insns.as_slice(),
            [Insn::Noop, Insn::Rewind { .. }, Insn::Next { .. }]
        ));
    }

    #[test]
    fn yield_needs_open_and_open_needs_one_yield() {
        let mut program = new_program();
        let code: Code = vdbe! { yield; };
        assert!(code.emit(&mut program).is_err());
        let code: Code = vdbe! { let value = 1; };
        assert!(code.open(&mut program).is_err());
        let code: Code = vdbe! {
            yield;
            yield;
        };
        let open = code.open(&mut program).unwrap();
        assert!(open.close(&mut program).is_err());
    }

    #[test]
    fn yield_in_a_scan_and_in_an_else_block() {
        let mut program = new_program();
        let cursor = program.alloc_cursor_id(CursorType::Sorter);
        let code = vdbe! {
            for row in cursor.scan() {
                if row[0] == 1 {
                    reg(5) = 1;
                } else {
                    yield;
                }
            }
        };
        let open = code.open(&mut program).unwrap();
        program.emit_insn(Insn::Noop);
        open.close(&mut program).unwrap();
        let insns = program.insns;
        let [Insn::Rewind { pc_if_empty, .. }, Insn::Column { .. }, Insn::Integer { .. }, Insn::Ne {
            target_pc: to_else, ..
        }, Insn::Integer { dest: 5, .. }, Insn::Goto {
            target_pc: after_if,
        }, Insn::Noop, Insn::Next { pc_if_next, .. }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(to_else, after_if);
        assert_ne!(pc_if_empty, pc_if_next);
    }

    #[test]
    fn if_jumps_over_the_body_when_the_condition_is_null() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor.scan() {
                    if row[0] == "x" {
                        let a = row[1];
                    }
                }
            }
        })
        .unwrap();
        let [Insn::Rewind { .. }, Insn::Column { column: 0, .. }, Insn::String8 { .. }, Insn::Ne { flags, .. }, Insn::Column { column: 1, .. }, Insn::Next { .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(*flags, CmpInsFlags::default().jump_if_null());
    }

    #[test]
    fn if_else_runs_one_branch() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor.scan() {
                    if row[0] < 5 {
                        let a = row[1];
                    } else {
                        let b = row[2];
                    }
                }
            }
        })
        .unwrap();
        let [Insn::Rewind { .. }, Insn::Column { column: 0, .. }, Insn::Integer { value: 5, .. }, Insn::Ge {
            target_pc: to_else, ..
        }, Insn::Column { column: 1, .. }, Insn::Goto { target_pc: to_end }, Insn::Column { column: 2, .. }, Insn::Next { .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(to_else, to_end);
    }

    #[test]
    fn if_continue_and_if_break_are_one_jump() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor.scan() {
                    let a = row[0];
                    if a == 1 { continue; }
                    if a == 2 { break; }
                    let b = row[1];
                }
            }
        })
        .unwrap();
        let [Insn::Rewind { pc_if_empty, .. }, Insn::Column { column: 0, .. }, Insn::Integer { value: 1, .. }, Insn::Eq {
            target_pc: to_next,
            flags,
            ..
        }, Insn::Integer { value: 2, .. }, Insn::Eq {
            target_pc: to_end, ..
        }, Insn::Column { column: 1, .. }, Insn::Next { .. }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(*flags, CmpInsFlags::default());
        assert_eq!(to_end, pc_if_empty);
        assert_ne!(to_next, to_end);
    }

    #[test]
    fn and_or_conditions_jump_in_source_order() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor.scan() {
                    let a = row[0];
                    if a > 1 && a < 9 || a == 0 { continue; }
                }
            }
        })
        .unwrap();
        let [Insn::Rewind { .. }, Insn::Column { .. }, Insn::Integer { value: 1, .. }, Insn::Le {
            target_pc: skip_and,
            ..
        }, Insn::Integer { value: 9, .. }, Insn::Lt {
            target_pc: first_to_next,
            ..
        }, Insn::Integer { value: 0, .. }, Insn::Eq {
            target_pc: second_to_next,
            ..
        }, Insn::Next { .. }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(first_to_next, second_to_next);
        assert_ne!(skip_and, first_to_next);
    }

    #[test]
    fn code_reads_rust_values_and_calls_rust_functions() {
        fn skip_value(row: Var, value: Option<i64>) -> Option<Code<'static>> {
            value.map(|value| vdbe! { if row[1] == value { continue; } })
        }
        let with_filter =
            lower(|cursor| vdbe! { for row in cursor.scan() { skip_value(row, Some(7)); } })
                .unwrap();
        let without_filter =
            lower(|cursor| vdbe! { for row in cursor.scan() { skip_value(row, None); } }).unwrap();
        assert_eq!(with_filter.len(), 5);
        assert_eq!(without_filter.len(), 2);
    }

    #[test]
    fn if_let_selects_a_block_when_the_code_is_built() {
        let scan = |column: Option<i64>| {
            lower(|cursor| {
                vdbe! {
                    for row in cursor.scan() {
                        if let Some(value) = column {
                            let a = row[0];
                            if a == value { continue; }
                        } else {
                            let b = row[1];
                        }
                    }
                }
            })
            .unwrap()
        };
        assert!(matches!(
            scan(Some(3)).as_slice(),
            [
                Insn::Rewind { .. },
                Insn::Column { column: 0, .. },
                Insn::Integer { value: 3, .. },
                Insn::Eq { .. },
                Insn::Next { .. }
            ]
        ));
        assert!(matches!(
            scan(None).as_slice(),
            [
                Insn::Rewind { .. },
                Insn::Column { column: 1, .. },
                Insn::Next { .. }
            ]
        ));
    }

    #[test]
    fn or_of_two_equal_conditions_is_one_comparison() {
        let scan = |first: &str, second: &str| {
            lower(|cursor| {
                vdbe! {
                    for row in cursor.scan() {
                        let a = row[0];
                        if a == first || a == second {
                            let b = row[1];
                        }
                    }
                }
            })
            .unwrap()
        };
        let compares = |insns: &[Insn]| {
            insns
                .iter()
                .filter(|insn| matches!(insn, Insn::Eq { .. } | Insn::Ne { .. }))
                .count()
        };
        assert_eq!(compares(&scan("t", "t")), 1);
        assert_eq!(compares(&scan("T", "t")), 2);
    }

    #[test]
    fn let_name_ends_with_its_block() {
        // A Rust function takes the handle out of its block. Rust does not
        // allow that in code that one `vdbe!` holds.
        fn keep(var: Var, out: &mut Option<Var>) -> Code<'static> {
            *out = Some(var);
            Code::new()
        }
        let mut handle = None;
        let inner = vdbe! { let a = 1; keep(a, &mut handle); };
        let outside = handle.unwrap();
        let result = lower(|_| vdbe! { inner; let b = outside; });
        assert!(result.is_err_and(|err| err.to_string().contains("`a` is not in scope")));
    }

    #[test]
    fn code_that_is_not_valid_fails() {
        let no_loop = lower(|_| vdbe! { continue; });
        assert!(no_loop.is_err_and(|err| err.to_string().contains("not in a loop")));

        let not_a_table = lower(|cursor| vdbe! { for row in cursor.scan() { delete row; } });
        assert!(not_a_table.is_err_and(|err| err.to_string().contains("cursor on a table")));

        let insert_not_a_table = lower(|cursor| vdbe! { insert into cursor values (1); });
        assert!(insert_not_a_table.is_err_and(|err| err.to_string().contains("cursor on a table")));
    }

    /// Emits `code` into a new program that has one cursor on the table
    /// `t(name TEXT, n INT)`, and returns the instructions.
    fn lower_on_table(code: impl FnOnce(CursorID) -> Code<'static>) -> Result<Vec<Insn>> {
        use crate::schema::{BTreeCharacteristics, BTreeTable, Column};
        let table = BTreeTable::new(
            crate::schema::ident::SqliteIdentRules::get(),
            2,
            "t".to_string(),
            vec![],
            vec![
                Column::new_default_text("name".to_string(), "TEXT".to_string(), None),
                Column::new_default_integer("n".to_string(), "INT".to_string(), None),
            ],
            BTreeCharacteristics::HAS_ROWID,
            vec![],
            vec![],
            vec![],
            None,
        );
        let mut program = new_program();
        let cursor = program.alloc_cursor_id(CursorType::BTreeTable(crate::sync::Arc::new(table)));
        code(cursor).emit(&mut program)?;
        Ok(program.insns)
    }

    #[test]
    fn insert_makes_a_record_and_a_new_rowid() {
        let insns =
            lower_on_table(|cursor| vdbe! { insert into cursor values ("x", null); }).unwrap();
        let [Insn::String8 { dest: first, .. }, Insn::Null { dest: second, .. }, Insn::MakeRecord {
            start_reg,
            count: 2,
            dest_reg,
            affinity_str: Some(_),
            ..
        }, Insn::NewRowid { rowid_reg, .. }, Insn::Insert {
            key_reg,
            record_reg,
            flag,
            table_name,
            ..
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(
            (*first, *second),
            (*start_reg as usize, *start_reg as usize + 1)
        );
        assert_eq!((key_reg, *record_reg), (rowid_reg, *dest_reg as usize));
        assert_eq!(flag.0, 0);
        assert_eq!(table_name, "t");
    }

    /// The instructions of a loop that stores a new `name` in each row.
    fn update_loop(mvcc: bool) -> Vec<Insn> {
        lower_on_table(|cursor| {
            let table = TableCursor::new(cursor, mvcc);
            vdbe! {
                for row in table.scan() {
                    update row to ("x", row[1]) uncounted;
                }
            }
        })
        .unwrap()
    }

    #[test]
    fn update_keeps_the_rowid_of_the_row() {
        let insns = update_loop(false);
        let [Insn::Rewind { .. }, Insn::String8 { .. }, Insn::Column { column: 1, .. }, Insn::MakeRecord { .. }, Insn::RowId { dest, .. }, Insn::Insert { key_reg, flag, .. }, Insn::Next { .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(dest, key_reg);
        assert_eq!(flag.0, InsertFlags::new().skip_all_change_counts().0);
    }

    #[test]
    fn update_with_mvcc_deletes_the_old_version_first() {
        let insns = update_loop(true);
        assert!(matches!(
            &insns[4..],
            [
                Insn::RowId { .. },
                Insn::Delete {
                    is_part_of_update: true,
                    ..
                },
                Insn::Insert { .. },
                Insn::Next { .. }
            ]
        ));
    }

    #[test]
    fn row_write_that_is_not_valid_fails() {
        let no_mvcc_answer =
            lower_on_table(|cursor| vdbe! { for row in cursor.scan() { update row to ("x", 1); } });
        assert!(no_mvcc_answer.is_err_and(|err| err.to_string().contains("`TableCursor`")));

        let too_few_values = lower_on_table(|cursor| vdbe! { insert into cursor values ("x"); });
        assert!(
            too_few_values.is_err_and(|err| err.to_string().contains("1 values for the 2 columns"))
        );
    }

    #[test]
    fn value_is_a_condition_and_cast_changes_a_copy() {
        let insns = lower_on_table(|cursor| {
            vdbe! {
                let rows = count(cursor);
                if rows {
                    insert into cursor values (cast(rows as text), rows);
                }
            }
        })
        .unwrap();
        let [Insn::Count { target_reg, .. }, Insn::IfNot {
            reg,
            jump_if_null: true,
            ..
        }, Insn::Copy {
            src_reg, dst_reg, ..
        }, Insn::Cast {
            reg: cast_reg,
            affinity: Affinity::Text,
        }, Insn::Copy { .. }, Insn::MakeRecord { .. }, Insn::NewRowid { .. }, Insn::Insert { .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!((reg, src_reg), (target_reg, target_reg));
        assert_eq!(cast_reg, dst_reg);
        assert_ne!(cast_reg, target_reg);
    }

    /// Emits `code` into a new program, and returns the program.
    fn lower_program(code: Code) -> Result<ProgramBuilder> {
        let mut program = new_program();
        code.emit(&mut program)?;
        Ok(program)
    }

    #[test]
    fn value_of_a_mut_register_stays_in_place() {
        // The value of `fixed` can move to the start of the program. The
        // values of `counter` cannot, because the register changes.
        let fixed = lower_program(vdbe! { let fixed = 1; }).unwrap();
        assert_eq!(fixed.constant_spans_next_idx(), 1);

        let counter = lower_program(vdbe! { let mut counter = 1; counter = 2; }).unwrap();
        assert_eq!(counter.constant_spans_next_idx(), 0);
        let [Insn::Integer {
            value: 1,
            dest: first,
        }, Insn::Integer {
            value: 2,
            dest: second,
        }] = counter.insns.as_slice()
        else {
            panic!("unexpected instructions: {:?}", counter.insns);
        };
        assert_eq!(first, second);
    }

    #[test]
    fn let_of_a_mut_register_is_a_copy() {
        let insns = lower_program(vdbe! {
            let mut counter = 1;
            let seen = counter;
            let same = seen;
            counter = same;
        })
        .unwrap()
        .insns;
        let [Insn::Integer { dest: counter, .. }, Insn::Copy {
            src_reg,
            dst_reg: seen,
            ..
        }, Insn::Copy {
            src_reg: same,
            dst_reg,
            ..
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!((src_reg, dst_reg), (counter, counter));
        assert_ne!(seen, counter);
        // `same` shares the register of `seen`: neither can change.
        assert_eq!(same, seen);
    }

    #[test]
    fn registers_of_one_name_are_next_to_each_other() {
        let insns = lower_program(vdbe! {
            let mut slots[3];
            slots[2] = 7;
            slots[0] = slots[2];
        })
        .unwrap()
        .insns;
        let [Insn::Integer { dest, .. }, Insn::Copy {
            src_reg, dst_reg, ..
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(src_reg, dest);
        assert_eq!(dst_reg + 2, *dest);
    }

    #[test]
    fn assignment_that_is_not_valid_fails() {
        let not_mut = lower_program(vdbe! { let fixed = 1; fixed = 2; });
        assert!(not_mut.is_err_and(|err| err.to_string().contains("`fixed` is not `mut`")));

        let past_the_end = lower_program(vdbe! { let mut slots[2]; slots[2] = 1; });
        assert!(past_the_end.is_err_and(|err| err.to_string().contains("an assignment can write")));

        let read_past_the_end = lower_program(vdbe! { let mut slots[2]; let a = slots[5]; });
        assert!(
            read_past_the_end.is_err_and(|err| err.to_string().contains("past the 2 registers"))
        );
    }

    #[test]
    fn goto_jumps_to_a_label_before_and_after_it() {
        let insns = lower_program(vdbe! {
            labels top, done;
            let mut counter = 0;
            top:
            if counter == 3 { goto done; }
            counter = 1;
            goto top;
            done:
        })
        .unwrap()
        .insns;
        let [Insn::Integer { .. }, Insn::Integer { value: 3, .. }, Insn::Eq {
            target_pc: to_done, ..
        }, Insn::Integer { value: 1, .. }, Insn::Goto { target_pc: to_top }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(to_done, to_top);
    }

    #[test]
    fn rust_loop_repeats_its_body_and_labels_have_an_index() {
        let insns = lower_program(vdbe! {
            labels step[2];
            let mut slots[2];
            goto step[1];
            for i in 0..2 {
                step[i]:
                slots[i] = {i as i64};
            }
        })
        .unwrap()
        .insns;
        let [Insn::Goto { .. }, Insn::Integer {
            value: 0,
            dest: first,
        }, Insn::Integer {
            value: 1,
            dest: second,
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(first + 1, *second);
    }

    #[test]
    fn label_that_is_not_valid_fails() {
        let two_places = lower_program(vdbe! { labels here; here: here: });
        assert!(two_places.is_err_and(|err| err.to_string().contains("at two places")));

        let no_index = lower_program(vdbe! { labels step[2]; goto step; });
        assert!(no_index.is_err_and(|err| err.to_string().contains("is not a label")));

        let past_the_end = lower_program(vdbe! { labels step[2]; goto step[2]; });
        assert!(past_the_end.is_err_and(|err| err.to_string().contains("is not a label")));
    }

    #[test]
    fn call_reads_arguments_that_are_next_to_each_other_in_place() {
        use crate::function::ScalarFunc;
        let upper = Func::Scalar(ScalarFunc::Upper);
        let in_place = lower_program(vdbe! {
            let mut pair[2];
            let result = call upper(pair[0], pair[1]);
        })
        .unwrap()
        .insns;
        assert!(matches!(
            in_place.as_slice(),
            [Insn::Function { func, .. }] if func.arg_count == 2
        ));

        // The arguments are in the other order, so the call copies them.
        let upper = Func::Scalar(ScalarFunc::Upper);
        let copied = lower_program(vdbe! {
            let mut pair[2];
            let result = call upper(pair[1], pair[0]);
        })
        .unwrap()
        .insns;
        let [Insn::Copy { dst_reg: first, .. }, Insn::Copy {
            dst_reg: second, ..
        }, Insn::Function { start_reg, .. }] = copied.as_slice()
        else {
            panic!("unexpected instructions: {copied:?}");
        };
        assert_eq!(
            (*first, *second),
            (*start_reg as usize, *start_reg as usize + 1)
        );
    }

    #[test]
    fn is_compares_with_null_equal_to_null() {
        let insns = lower_program(vdbe! {
            labels same, absent;
            let mut left;
            let mut right;
            if left is right collate CollationSeq::NOCASE { goto same; }
            if left is not null { goto absent; }
            if left is null { goto absent; }
            same:
            absent:
        })
        .unwrap()
        .insns;
        let [Insn::Eq {
            flags, collation, ..
        }, Insn::NotNull { .. }, Insn::IsNull { .. }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert!(flags.has_nulleq());
        assert_eq!(*collation, CollationSeq::NOCASE);
    }

    #[test]
    fn rewind_and_next_step_a_cursor_with_labels() {
        let insns = lower(|cursor| {
            vdbe! {
                labels row;
                if rewind(cursor) {
                    row:
                    let a = column(cursor, 1);
                    if next(cursor) { goto row; }
                }
            }
        })
        .unwrap();
        let [Insn::Rewind { pc_if_empty, .. }, Insn::Column { column: 1, .. }, Insn::Next { pc_if_next, .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(pc_if_empty, pc_if_next);
    }

    #[test]
    fn uncounted_delete_and_insert_stay_out_of_the_change_counts() {
        let insns = lower_on_table(|cursor| {
            let value_reg = 40;
            vdbe! {
                for row in cursor.scan() {
                    delete row uncounted;
                }
                insert into cursor values ("name", reg(value_reg)) uncounted;
            }
        })
        .unwrap();
        let [Insn::Rewind { .. }, Insn::Delete {
            is_part_of_update: true,
            ..
        }, Insn::Next { .. }, Insn::String8 { dest, .. }, Insn::Copy {
            src_reg: 40,
            dst_reg,
            ..
        }, Insn::MakeRecord { .. }, Insn::NewRowid { .. }, Insn::Insert { flag, .. }] =
            insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(dest + 1, *dst_reg);
        assert_eq!(
            flag.0,
            InsertFlags::new().require_seek().skip_all_change_counts().0
        );
    }

    #[test]
    fn rust_register_takes_a_value_a_rowid_and_a_sum() {
        let insns = lower(|cursor| {
            let (name_reg, seq_reg, rowid_reg) = (40, 41, 42);
            vdbe! {
                reg(seq_reg) = 0;
                for row in cursor.scan() {
                    let name = row[0];
                    if name == reg(name_reg) || reg(name_reg) == name {
                        reg(seq_reg) = row[1] + 0;
                        reg(seq_reg) = reg(seq_reg) + 1;
                        reg(rowid_reg) = rowid(row);
                        break;
                    }
                }
            }
        })
        .unwrap();
        // The two sides of `||` are the same comparison, so the code has
        // the second one only.
        let [Insn::Integer { value: 0, dest: 41 }, Insn::Rewind { .. }, Insn::Column { .. }, Insn::Ne { lhs: 40, rhs, .. }, Insn::Column {
            column: 1,
            dest: 41,
            ..
        }, Insn::AddImm {
            register: 41,
            value: 0,
        }, Insn::AddImm {
            register: 41,
            value: 1,
        }, Insn::RowId { dest: 42, .. }, Insn::Goto { .. }, Insn::Next { .. }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_ne!(*rhs, 40);
    }

    #[test]
    fn rowid_reads_a_cursor_that_has_no_loop() {
        let insns = lower(|cursor| vdbe! { let id = rowid(cursor); }).unwrap();
        assert!(matches!(
            insns.as_slice(),
            [Insn::RowId { cursor_id, .. }] if *cursor_id == 0
        ));
    }

    #[test]
    fn emit_runs_rust_code_at_its_place_in_the_program() {
        fn emit_integer(program: &mut ProgramBuilder, value: i64, dest: usize) -> Result<()> {
            program.emit_insn(Insn::Integer { value, dest });
            Ok(())
        }
        fn emit_new_integer(program: &mut ProgramBuilder, value: i64) -> Result<usize> {
            let dest = program.alloc_register();
            program.emit_insn(Insn::Integer { value, dest });
            Ok(dest)
        }
        let insns = lower_program(vdbe! {
            let mut slots[2];
            slots[1] = emit(|program, dest| emit_integer(program, 7, dest));
            if emit(|program| emit_new_integer(program, 8)) {
                slots[0] = 1;
            }
        })
        .unwrap()
        .insns;
        let [Insn::Integer {
            value: 7,
            dest: seven,
        }, Insn::Integer {
            value: 8,
            dest: eight,
        }, Insn::IfNot {
            reg,
            jump_if_null: true,
            ..
        }, Insn::Integer {
            value: 1,
            dest: one,
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(one + 1, *seven);
        assert_eq!(reg, eight);
    }

    #[test]
    fn function_gets_values_of_the_language_as_operands() {
        let insns = lower_on_table(|cursor_id| {
            let flags = InsertFlags::new();
            vdbe! {
                let mut key[2];
                key[0] = 1;
                let largest = largest_rowid(cursor_id);
                key[1] = max(max(key[0], 7), largest);
                let row = record(cursor_id, ["x", key[1]]);
                insert_row(cursor_id, new_rowid(cursor_id), row, flags);
                delete_index_entry(cursor_id, key);
            }
        })
        .unwrap();
        let [Insn::Integer {
            dest: first_key, ..
        }, Insn::NewRowid {
            prev_largest_reg, ..
        }, Insn::Copy { dst_reg, .. }, Insn::Integer {
            value: 7,
            dest: seven,
        }, Insn::MemMax {
            dest_reg,
            src_reg: first_max,
        }, Insn::MemMax {
            src_reg: second_max,
            ..
        }, Insn::String8 { .. }, Insn::Copy { .. }, Insn::MakeRecord {
            dest_reg: record_reg,
            ..
        }, Insn::NewRowid { rowid_reg, .. }, Insn::Insert {
            key_reg,
            record_reg: inserted,
            ..
        }, Insn::IdxDelete {
            start_reg,
            num_regs: 2,
            ..
        }] = insns.as_slice()
        else {
            panic!("unexpected instructions: {insns:?}");
        };
        assert_eq!(*dst_reg, first_key + 1);
        assert_eq!(dest_reg, dst_reg);
        assert_eq!(first_max, seven);
        assert_eq!(second_max, prev_largest_reg);
        assert_eq!(key_reg, rowid_reg);
        assert_eq!(*inserted, *record_reg as usize);
        assert_eq!(start_reg, first_key);
    }

    #[test]
    fn not_changes_a_condition_that_is_true_or_false() {
        let insns = lower(|cursor_id| {
            vdbe! {
                let mut seen;
                if !rewind(cursor_id) {
                    seen = 1;
                }
                if !next(cursor_id) {
                    seen = 2;
                }
            }
        })
        .unwrap();
        // `rewind` is true when it does not jump, so `!rewind` needs a
        // jump over the jump. `!next` is one jump.
        assert!(matches!(
            insns.as_slice(),
            [
                Insn::Rewind { .. },
                Insn::Goto { .. },
                Insn::Integer { value: 1, .. },
                Insn::Next { .. },
                Insn::Integer { value: 2, .. }
            ]
        ));

        let not_a_value = lower_program(vdbe! {
            let mut seen;
            if !seen {
                seen = 1;
            }
        });
        assert!(not_a_value.is_err_and(|err| err.to_string().contains("not NULL")));
    }

    #[test]
    fn name_that_is_not_an_array_is_not_an_index_key() {
        let not_an_array = lower(|cursor_id| {
            vdbe! {
                let mut key;
                delete_index_entry(cursor_id, key);
            }
        });
        assert!(not_an_array.is_err_and(|err| err.to_string().contains("not an array")));
    }

    #[test]
    fn condition_that_rust_knows_selects_a_block_without_a_jump() {
        fn lower_with(known: bool) -> Vec<Insn> {
            lower_program(vdbe! {
                let mut seen;
                if {known} {
                    seen = 1;
                } else {
                    seen = 2;
                }
                // The known side of `||` and `&&` goes away.
                if {known} || !rewind({0}) {
                    seen = 3;
                }
                if {known} && seen {
                    seen = 4;
                }
            })
            .unwrap()
            .insns
        }
        assert!(matches!(
            lower_with(true).as_slice(),
            [
                Insn::Integer { value: 1, .. },
                Insn::Integer { value: 3, .. },
                Insn::IfNot { .. },
                Insn::Integer { value: 4, .. }
            ]
        ));
        assert!(matches!(
            lower_with(false).as_slice(),
            [
                Insn::Integer { value: 2, .. },
                Insn::Rewind { .. },
                Insn::Goto { .. },
                Insn::Integer { value: 3, .. }
            ]
        ));
    }

    #[test]
    fn emit_statement_and_instruction_with_no_field_keep_their_place() {
        let insns = lower_program(vdbe! {
            let mut seen;
            seen = 1;
            emit(|program| {
                program.emit_insn(Insn::ResetCount);
                Ok(())
            });
            reset_change_count();
            seen = 2;
        })
        .unwrap()
        .insns;
        assert!(matches!(
            insns.as_slice(),
            [
                Insn::Integer { value: 1, .. },
                Insn::ResetCount,
                Insn::ResetCount,
                Insn::Integer { value: 2, .. }
            ]
        ));
    }
}
