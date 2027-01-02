use crate::ast::Name;
use crate::{
    translate::emitter::{emit_cdc_explicit_commit_insns, Resolver},
    vdbe::{
        builder::ProgramBuilder,
        insn::{Insn, SavepointOp},
    },
    Result,
};

/// Emits bytecode for `SAVEPOINT <name>`.
pub(super) fn translate_savepoint(program: &mut ProgramBuilder, name: Name) -> Result<()> {
    program.emit_insn(Insn::Savepoint {
        op: SavepointOp::Begin,
        name: name.as_str().to_ascii_lowercase(),
    });
    Ok(())
}

/// Emits bytecode for `RELEASE [SAVEPOINT] <name>`.
pub(super) fn translate_release(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    name: Name,
) -> Result<()> {
    let name = name.as_str().to_ascii_lowercase();
    emit_cdc_explicit_commit_insns(program, resolver.schema(), resolver, Some(&name))?;
    program.emit_insn(Insn::Savepoint {
        op: SavepointOp::Release,
        name,
    });
    Ok(())
}

/// Emits bytecode for either full transaction rollback or `ROLLBACK TO` named savepoint.
pub(super) fn translate_rollback(
    program: &mut ProgramBuilder,
    _txn_name: Option<Name>,
    savepoint_name: Option<Name>,
) -> Result<()> {
    if let Some(savepoint_name) = savepoint_name {
        program.emit_insn(Insn::Savepoint {
            op: SavepointOp::RollbackTo,
            name: savepoint_name.as_str().to_ascii_lowercase(),
        });
    } else {
        program.emit_insn(Insn::AutoCommit {
            auto_commit: true,
            rollback: true,
            concurrent: false,
            read_only: false,
        });
        program.rollback();
    }
    Ok(())
}
