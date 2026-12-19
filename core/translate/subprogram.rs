//! The build and the call of a subprogram: a trigger body.
//!
//! A subprogram starts no transaction and has no statement journal. The
//! statement that runs it does these for it. Thus the caller of a subprogram
//! adds the needs of the subprogram to its own needs, and a caller that is
//! also a subprogram sends them to its own caller, up to the statement.

use crate::alloc::DynBox;
use crate::sync::Arc;
use crate::translate::emitter::Resolver;
use crate::translate::{build_program, ProgramBuilder};
use crate::vdbe::insn::{Insn, Subprogram};
use crate::vdbe::{BranchOffset, PreparedProgram};
use crate::{Connection, Result};

/// A built subprogram, and what the statement that runs it needs because of
/// it. Only [build_subprogram] makes one.
pub(super) struct BuiltSubprogram {
    /// The program. Its database sets say which databases the subprogram
    /// reads and writes.
    program: Arc<PreparedProgram>,
    /// The subprogram can raise ABORT. A statement that writes more than one
    /// row and can abort needs a statement journal.
    may_abort: bool,
}

impl BuiltSubprogram {
    /// The program, for the slot that a call reads when the call comes
    /// before the end of the build of the subprogram.
    pub(super) fn program(&self) -> &Arc<PreparedProgram> {
        &self.program
    }
}

/// Emits the call of `callee` in `program`, and adds the needs of `callee`
/// to the needs of `program`. Each register of `param_registers` holds a
/// parameter of `callee`, in the order of the parameters. When `callee`
/// stops with RAISE(IGNORE), `program` continues at `ignore_jump_target`.
/// If `skips_running_trigger`, the call does nothing when the trigger of
/// `callee` runs already, and it does nothing when the register `when` does
/// not hold a true value (see [Insn::Program]).
pub(super) fn emit_subprogram_call(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    callee: &BuiltSubprogram,
    param_registers: Vec<usize>,
    ignore_jump_target: BranchOffset,
    skips_running_trigger: bool,
    when: Option<u32>,
) -> Result<()> {
    // SQLite compiles a subprogram with the statement that runs it as its
    // top-level parse, so the sqlite3MayAbort() calls of the subprogram set
    // the mayAbort flag of the statement (trigger.c codeRowTrigger). A
    // subprogram that cannot abort does not make the statement use a
    // statement journal.
    if callee.may_abort {
        program.mark_may_abort();
    }
    // A subprogram emits no Transaction instruction, so the caller starts the
    // transactions of the subprogram before Insn::Program enters it: a write
    // transaction on each database that the subprogram writes, and a read
    // transaction on each other database that it reads.
    let callee_program = &callee.program;
    for db_id in &callee_program.write_databases {
        program.begin_write_on_database(db_id, resolver)?;
    }
    for db_id in &callee_program.read_databases {
        if !callee_program.write_databases.get(db_id) {
            program.begin_read_on_database(db_id, resolver)?;
        }
    }
    program.emit_insn(Insn::Program {
        param_registers: param_registers.into(),
        program: Subprogram::PreparedProgram(callee.program.clone()),
        ignore_jump_target,
        skips_running_trigger,
        when,
    });
    Ok(())
}

/// Builds the program of `builder`, a subprogram that can raise ABORT if
/// `may_abort`. `description` is the text of the program in EXPLAIN.
pub(super) fn build_subprogram(
    builder: DynBox<ProgramBuilder>,
    may_abort: bool,
    connection: &Arc<Connection>,
    description: &str,
) -> Result<BuiltSubprogram> {
    let built = build_program(builder, connection, true, description)?;
    Ok(BuiltSubprogram {
        program: built.prepared().clone(),
        may_abort,
    })
}
