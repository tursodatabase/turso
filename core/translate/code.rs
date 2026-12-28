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
use crate::translate::collate::CollationSeq;
use crate::vdbe::builder::ProgramBuilder;
use crate::vdbe::insn::{CmpInsFlags, Insn};
use crate::vdbe::{BranchOffset, CursorID};
use crate::Result;

/// A sequence of statements.
#[derive(Debug, Default)]
pub(crate) struct Code {
    stmts: Vec<Stmt>,
}

impl Code {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn push(&mut self, stmt: Stmt) {
        self.stmts.push(stmt);
    }

    /// Emits the instructions of this code at the end of `program`.
    pub(super) fn emit(self, program: &mut ProgramBuilder) -> Result<()> {
        let mut lowering = Lowering {
            program,
            bindings: Vec::new(),
            loops: Vec::new(),
        };
        lowering.block(self)
    }
}

/// `None` is the empty code, so a function can return an optional piece.
impl From<Option<Code>> for Code {
    fn from(code: Option<Code>) -> Self {
        code.unwrap_or_default()
    }
}

#[derive(Debug)]
pub(super) enum Stmt {
    /// Computes `value` one time and gives its register the name `name`,
    /// to the end of the block.
    Let { name: &'static str, value: Expr },
    /// Runs `body` for each row of `cursor`, from the first row. The cursor
    /// is open before this statement. `row` is the name of the current row
    /// in `body`.
    Scan {
        row: &'static str,
        cursor: CursorID,
        body: Code,
    },
    /// Runs `then` when `cond` is true. Runs `otherwise` when `cond` is
    /// false or NULL.
    If {
        cond: Expr,
        then: Code,
        otherwise: Option<Code>,
    },
    /// Goes to the next row of the innermost loop.
    #[cfg_attr(not(test), expect(dead_code, reason = "no translator uses it yet"))]
    Continue,
    /// Leaves the innermost loop.
    #[cfg_attr(not(test), expect(dead_code, reason = "no translator uses it yet"))]
    Break,
    /// Deletes the current row of the loop whose row has the name `row`.
    Delete { row: &'static str },
    /// A piece of code with its own scope: its `Let` names end with it.
    Block(Code),
}

#[derive(Debug, PartialEq)]
pub(crate) enum Expr {
    /// The value of a `Let` name.
    Var(&'static str),
    /// The column `index` of the current row of a loop.
    Column {
        row: &'static str,
        index: usize,
    },
    Text(String),
    Integer(i64),
    /// A comparison of two values. Text compares as BINARY.
    Compare(CompareOp, Box<Expr>, Box<Expr>),
    #[cfg_attr(not(test), expect(dead_code, reason = "no translator uses it yet"))]
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
}

impl From<&str> for Expr {
    fn from(text: &str) -> Self {
        Self::Text(text.to_string())
    }
}

impl From<&String> for Expr {
    fn from(text: &String) -> Self {
        Self::Text(text.clone())
    }
}

impl From<String> for Expr {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<i64> for Expr {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<Var> for Expr {
    fn from(var: Var) -> Self {
        Self::Var(var.0)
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
}

impl CompareOp {
    /// The operator that is true when this one is false. Neither is true
    /// when an operand is NULL.
    fn negated(self) -> Self {
        match self {
            Self::Eq => Self::Ne,
            Self::Ne => Self::Eq,
            Self::Lt => Self::Ge,
            Self::Le => Self::Gt,
            Self::Gt => Self::Le,
            Self::Ge => Self::Lt,
        }
    }
}

/// What a name refers to while the tree is lowered.
#[derive(Clone, Copy)]
enum Binding {
    Register(usize),
    Row(CursorID),
}

/// The jump targets of a loop that is being lowered.
#[derive(Clone, Copy)]
struct LoopLabels {
    /// The instruction that moves the cursor to the next row.
    next: BranchOffset,
    /// The first instruction after the loop.
    end: BranchOffset,
}

struct Lowering<'a> {
    program: &'a mut ProgramBuilder,
    /// The names in scope. The last binding of a name is the visible one.
    bindings: Vec<(&'static str, Binding)>,
    /// The loops around the current statement, the innermost last.
    loops: Vec<LoopLabels>,
}

impl Lowering<'_> {
    fn block(&mut self, code: Code) -> Result<()> {
        let scope_start = self.bindings.len();
        for stmt in code.stmts {
            self.stmt(stmt)?;
        }
        self.bindings.truncate(scope_start);
        Ok(())
    }

    fn stmt(&mut self, stmt: Stmt) -> Result<()> {
        match stmt {
            Stmt::Let { name, value } => {
                let reg = self.value(value)?;
                self.bindings.push((name, Binding::Register(reg)));
            }
            Stmt::Scan { row, cursor, body } => self.scan(row, cursor, body)?,
            Stmt::If {
                cond,
                then,
                otherwise,
            } => self.if_stmt(cond, then, otherwise)?,
            Stmt::Continue => {
                let target_pc = self.innermost_loop("continue")?.next;
                self.program.emit_insn(Insn::Goto { target_pc });
            }
            Stmt::Break => {
                let target_pc = self.innermost_loop("break")?.end;
                self.program.emit_insn(Insn::Goto { target_pc });
            }
            Stmt::Delete { row } => {
                let cursor_id = self.row_cursor(row)?;
                let Some(table) = self.program.btree_table_from_cursor(cursor_id) else {
                    bail_error!(
                        InternalError,
                        "vdbe code: `delete {row}` needs a cursor on a table"
                    );
                };
                let table_name = table.name.as_str().into();
                self.program.emit_insn(Insn::Delete {
                    cursor_id,
                    table_name,
                    is_part_of_update: false,
                });
            }
            Stmt::Block(code) => self.block(code)?,
        }
        Ok(())
    }

    fn scan(&mut self, row: &'static str, cursor_id: CursorID, body: Code) -> Result<()> {
        let start = self.program.allocate_label();
        let labels = LoopLabels {
            next: self.program.allocate_label(),
            end: self.program.allocate_label(),
        };
        self.program.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: labels.end,
        });
        self.program.preassign_label_to_next_insn(start);

        self.bindings.push((row, Binding::Row(cursor_id)));
        self.loops.push(labels);
        let body_result = self.block(body);
        self.loops.pop();
        self.bindings.pop();
        body_result?;

        self.program.preassign_label_to_next_insn(labels.next);
        self.program.emit_insn(Insn::Next {
            cursor_id,
            pc_if_next: start,
            fullscan: false,
            is_index: false,
        });
        self.program.preassign_label_to_next_insn(labels.end);
        Ok(())
    }

    fn if_stmt(&mut self, cond: Expr, then: Code, otherwise: Option<Code>) -> Result<()> {
        // `if cond { continue; }` and `if cond { break; }` are one
        // conditional jump. They do not need a jump over a `Goto`.
        if otherwise.is_none() {
            match then.stmts.as_slice() {
                [Stmt::Continue] => {
                    let target = self.innermost_loop("continue")?.next;
                    return self.jump_if_true(cond, target);
                }
                [Stmt::Break] => {
                    let target = self.innermost_loop("break")?.end;
                    return self.jump_if_true(cond, target);
                }
                _ => {}
            }
        }

        let after_then = self.program.allocate_label();
        self.jump_if_not_true(cond, after_then)?;
        self.block(then)?;
        match otherwise {
            None => self.program.preassign_label_to_next_insn(after_then),
            Some(otherwise) => {
                let end = self.program.allocate_label();
                self.program.emit_insn(Insn::Goto { target_pc: end });
                self.program.preassign_label_to_next_insn(after_then);
                self.block(otherwise)?;
                self.program.preassign_label_to_next_insn(end);
            }
        }
        Ok(())
    }

    /// Emits a jump to `target` that is taken when `cond` is true. The
    /// code after the jump runs when `cond` is false or NULL.
    fn jump_if_true(&mut self, cond: Expr, target: BranchOffset) -> Result<()> {
        match cond {
            Expr::Compare(op, lhs, rhs) => {
                self.compare_jump(op, *lhs, *rhs, target, CmpInsFlags::default())
            }
            Expr::And(lhs, rhs) => {
                let not_true = self.program.allocate_label();
                self.jump_if_not_true(*lhs, not_true)?;
                self.jump_if_true(*rhs, target)?;
                self.program.preassign_label_to_next_insn(not_true);
                Ok(())
            }
            // `a || a` is `a`. The two sides are equal when Rust values
            // that are equal give them, such as two spellings of a name.
            Expr::Or(lhs, rhs) if lhs == rhs => self.jump_if_true(*lhs, target),
            Expr::Or(lhs, rhs) => {
                self.jump_if_true(*lhs, target)?;
                self.jump_if_true(*rhs, target)
            }
            other => not_a_condition(&other),
        }
    }

    /// Emits a jump to `target` that is taken when `cond` is false or
    /// NULL. The code after the jump runs when `cond` is true.
    fn jump_if_not_true(&mut self, cond: Expr, target: BranchOffset) -> Result<()> {
        match cond {
            // The negated comparison does not jump when an operand is
            // NULL, so the jump needs the flag for that case.
            Expr::Compare(op, lhs, rhs) => self.compare_jump(
                op.negated(),
                *lhs,
                *rhs,
                target,
                CmpInsFlags::default().jump_if_null(),
            ),
            Expr::And(lhs, rhs) => {
                self.jump_if_not_true(*lhs, target)?;
                self.jump_if_not_true(*rhs, target)
            }
            Expr::Or(lhs, rhs) if lhs == rhs => self.jump_if_not_true(*lhs, target),
            Expr::Or(lhs, rhs) => {
                let is_true = self.program.allocate_label();
                self.jump_if_true(*lhs, is_true)?;
                self.jump_if_not_true(*rhs, target)?;
                self.program.preassign_label_to_next_insn(is_true);
                Ok(())
            }
            other => not_a_condition(&other),
        }
    }

    fn compare_jump(
        &mut self,
        op: CompareOp,
        lhs: Expr,
        rhs: Expr,
        target_pc: BranchOffset,
        flags: CmpInsFlags,
    ) -> Result<()> {
        let lhs = self.value(lhs)?;
        let rhs = self.value(rhs)?;
        let collation = CollationSeq::for_internal_values();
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
        });
        Ok(())
    }

    /// Emits the instructions that compute `expr`, and returns the register
    /// that holds the value.
    fn value(&mut self, expr: Expr) -> Result<usize> {
        match expr {
            Expr::Var(name) => match self.lookup(name)? {
                Binding::Register(reg) => Ok(reg),
                Binding::Row(_) => {
                    bail_error!(InternalError, "vdbe code: `{name}` is a row, not a value")
                }
            },
            Expr::Column { row, index } => {
                let cursor_id = self.row_cursor(row)?;
                let dest = self.program.alloc_register();
                self.program.emit_insn(Insn::Column {
                    cursor_id,
                    column: index,
                    dest,
                    default: None,
                });
                Ok(dest)
            }
            Expr::Text(text) => {
                let dest = self.program.emit_string8_new_reg(text);
                self.program.mark_last_insn_constant();
                Ok(dest)
            }
            Expr::Integer(value) => {
                let dest = self.program.alloc_register();
                self.program.emit_int(value, dest);
                self.program.mark_last_insn_constant();
                Ok(dest)
            }
            Expr::Compare(..) | Expr::And(..) | Expr::Or(..) => {
                bail_error!(
                    InternalError,
                    "vdbe code: a condition as a value is not supported"
                )
            }
        }
    }

    fn row_cursor(&self, name: &'static str) -> Result<CursorID> {
        match self.lookup(name)? {
            Binding::Row(cursor_id) => Ok(cursor_id),
            Binding::Register(_) => {
                bail_error!(InternalError, "vdbe code: `{name}` is a value, not a row")
            }
        }
    }

    fn lookup(&self, name: &'static str) -> Result<Binding> {
        let found = self.bindings.iter().rev().find(|(bound, _)| *bound == name);
        match found {
            Some((_, binding)) => Ok(*binding),
            None => bail_error!(InternalError, "vdbe code: `{name}` is not in scope"),
        }
    }

    fn innermost_loop(&self, stmt: &str) -> Result<LoopLabels> {
        match self.loops.last() {
            Some(labels) => Ok(*labels),
            None => bail_error!(InternalError, "vdbe code: `{stmt}` is not in a loop"),
        }
    }
}

fn not_a_condition(expr: &Expr) -> Result<()> {
    bail_error!(
        InternalError,
        "vdbe code: {expr:?} is not a condition; use a comparison"
    )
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
    fn lower(code: impl FnOnce(CursorID) -> Code) -> Result<Vec<Insn>> {
        let mut program = new_program();
        let cursor = program.alloc_cursor_id(CursorType::Sorter);
        code(cursor).emit(&mut program)?;
        Ok(program.insns)
    }

    #[test]
    fn scan_is_rewind_body_next() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor {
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
    fn if_jumps_over_the_body_when_the_condition_is_null() {
        let insns = lower(|cursor| {
            vdbe! {
                for row in cursor {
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
                for row in cursor {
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
                for row in cursor {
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
                for row in cursor {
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
        fn skip_value(row: Var, value: Option<i64>) -> Option<Code> {
            value.map(|value| vdbe! { if row[1] == value { continue; } })
        }
        let with_filter =
            lower(|cursor| vdbe! { for row in cursor { skip_value(row, Some(7)); } }).unwrap();
        let without_filter =
            lower(|cursor| vdbe! { for row in cursor { skip_value(row, None); } }).unwrap();
        assert_eq!(with_filter.len(), 5);
        assert_eq!(without_filter.len(), 2);
    }

    #[test]
    fn if_let_selects_a_block_when_the_code_is_built() {
        let scan = |column: Option<i64>| {
            lower(|cursor| {
                vdbe! {
                    for row in cursor {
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
                    for row in cursor {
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
        fn keep(var: Var, out: &mut Option<Var>) -> Code {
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

        let not_a_table = lower(|cursor| vdbe! { for row in cursor { delete row; } });
        assert!(not_a_table.is_err_and(|err| err.to_string().contains("cursor on a table")));

        let not_a_condition = lower(|_| vdbe! { if 1 { let a = 2; } });
        assert!(not_a_condition.is_err_and(|err| err.to_string().contains("is not a condition")));
    }
}
