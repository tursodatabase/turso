//! The trigger programs and foreign key action programs that the compilation
//! of one statement makes.
//!
//! A statement compiles each trigger and each foreign key action one time for
//! each key, and all places that fire it call the same program. SQLite does
//! the same with the list `Parse.pTriggerPrg` of the top-level parse (see
//! `getRowTrigger()` in trigger.c). It also makes each foreign key action into
//! a trigger (`fkActionTrigger()` in fkey.c), so that list holds the actions
//! too.
//!
//! Without the cache, a trigger body that fires the same trigger from two
//! statements compiles that trigger two times, and each copy compiles its
//! nested triggers again. Then the number of programs doubles at each level
//! of a chain of triggers.
//!
//! Because a program is reused, it must not depend on the place that calls
//! it. Thus, in a cycle such as A -> B -> A, the program of B calls A, and
//! `op_program` skips that call when a program of A is in the frames of the
//! statement. Only a trigger that fires inside its own program gets no call,
//! because that program executes only in a frame of the trigger (see
//! `fire_trigger`).
//!
//! The steps that are the same for the two kinds of programs are here: the
//! lookup in the cache, the start and the end of a compilation, and the call.
//! The code of each kind gives the key, the parameters, the builder and the
//! body of its programs.

use crate::alloc::DynBox;
use crate::sync::{Arc, OnceLock, Weak};
use crate::translate::build_program;
use crate::translate::emitter::Resolver;
use crate::translate::fkeys::FkActionKey;
use crate::translate::trigger_exec::{TriggerParam, TriggerProgramKey, TriggerRow};
use crate::turso_assert;
use crate::vdbe::builder::ProgramBuilder;
use crate::vdbe::insn::{Insn, Subprogram};
use crate::vdbe::{BranchOffset, PreparedProgram};
use crate::{Connection, Result};
use rustc_hash::FxHashMap as HashMap;
use std::cell::{Cell, RefCell};
use std::hash::{Hash, Hasher};
use std::rc::Rc;

/// The trigger programs and foreign key action programs of one statement.
///
/// Forks of a resolver share the cache, because they compile parts of the
/// same statement.
#[derive(Clone, Default)]
pub(super) struct SubprogramCache {
    entries: Rc<RefCell<HashMap<ProgramKey, Entry>>>,
    /// See [Self::call_or_depth].
    reuse_stopped: Rc<Cell<bool>>,
}

/// The values that decide the code of a program.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum ProgramKey {
    Trigger(TriggerProgramKey),
    FkAction(FkActionKey),
}

/// A program in a [SubprogramCache], and the value that each parameter of
/// the program reads, in parameter order.
enum Entry {
    /// The program is in compilation. A call from inside that compilation,
    /// such as a trigger that fires itself or a foreign key action that
    /// cascades to its own table, reads the program from the slot when it
    /// executes. The slot is filled when the compilation ends.
    Compiling {
        slot: Arc<OnceLock<Weak<PreparedProgram>>>,
        params: Rc<[TriggerParam]>,
    },
    Compiled {
        program: Arc<PreparedProgram>,
        params: Rc<[TriggerParam]>,
    },
}

/// The registers that a call gives to a program. A foreign key action reads
/// the old parent key as its OLD row and the new parent key as its NEW row,
/// as the trigger that SQLite makes for the action does.
pub(super) struct ProgramCall<'r> {
    pub(super) new: Option<&'r [usize]>,
    pub(super) old: Option<&'r [usize]>,
    /// Where the calling program continues after RAISE(IGNORE) in the
    /// program. None for a foreign key action, which cannot raise it.
    pub(super) ignore_jump_target: Option<BranchOffset>,
}

impl ProgramCall<'_> {
    /// The registers of `row`: one for each value of the row.
    pub(super) fn row(&self, row: TriggerRow) -> Option<&[usize]> {
        match row {
            TriggerRow::New => self.new,
            TriggerRow::Old => self.old,
        }
    }
}

impl SubprogramCache {
    /// Emits the call of the program for `key` and returns None, if the
    /// statement has the program. At the trigger depth limit, `program` gets
    /// the error of the limit in place of the call (see
    /// [ProgramBuilder::nested_subprogram_depth]), and this returns None.
    /// Otherwise it returns the nesting level of the new program, which the
    /// caller compiles.
    ///
    /// While a program is in compilation, the cache gives a call to it
    /// ([Subprogram::Pending]). Thus the compilation of a program that calls
    /// itself does not recurse without end.
    ///
    /// The programs that are in compilation at the depth limit contain the
    /// error at a fixed depth. When another place, nearer to the statement,
    /// calls such a program, the error comes too early. A finished program
    /// can also call one of those programs. Thus, after the limit, the cache
    /// gives no finished program, and it does not keep a program that
    /// finishes. Each firing then compiles its own program.
    #[inline(never)]
    pub(super) fn call_or_depth(
        &self,
        program: &mut ProgramBuilder,
        key: &ProgramKey,
        call: &ProgramCall,
    ) -> Option<usize> {
        if let Some((subprogram, params)) = self.get(key) {
            emit_call(program, subprogram, &params, call);
            return None;
        }
        let depth = program.nested_subprogram_depth();
        if depth.is_none() {
            self.reuse_stopped.set(true);
        }
        depth
    }

    /// The program for `key` and its parameters, or None if the statement
    /// must compile it: the statement did not compile it, or the reuse of
    /// finished programs stopped (see [Self::call_or_depth]). It is
    /// [Subprogram::Pending] when the program is in compilation.
    fn get(&self, key: &ProgramKey) -> Option<(Subprogram, Rc<[TriggerParam]>)> {
        match self.entries.borrow().get(key)? {
            Entry::Compiling { slot, params } => {
                Some((Subprogram::Pending(slot.clone()), params.clone()))
            }
            Entry::Compiled { program, params } if !self.reuse_stopped.get() => {
                Some((Subprogram::PreparedProgram(program.clone()), params.clone()))
            }
            Entry::Compiled { .. } => None,
        }
    }

    /// Starts the compilation of the program for `key` in `builder`. The
    /// program reads `params`, and `description` names it in the errors of
    /// its compilation. Until the compilation ends, the calls of the program
    /// read it from a slot (see [Entry::Compiling]).
    #[turso_macros::spec(requires: !self.is_compiling(&key))]
    pub(super) fn start(
        &self,
        key: ProgramKey,
        params: Rc<[TriggerParam]>,
        mut builder: DynBox<ProgramBuilder>,
        description: &'static str,
    ) -> Box<ProgramCompilation> {
        let slot = Arc::new(OnceLock::new());
        self.entries.borrow_mut().insert(
            key.clone(),
            Entry::Compiling {
                slot: slot.clone(),
                params: params.clone(),
            },
        );
        builder.prologue();
        Box::new(ProgramCompilation {
            builder,
            description,
            entry: CacheEntry {
                cache: self.clone(),
                key: Some(key),
                slot,
                params,
            },
        })
    }

    #[cfg(anodized_panic)]
    fn is_compiling(&self, key: &ProgramKey) -> bool {
        matches!(
            self.entries.borrow().get(key),
            Some(Entry::Compiling { .. })
        )
    }
}

/// A program in compilation, from [SubprogramCache::start] to [Self::finish].
pub(super) struct ProgramCompilation {
    pub(super) builder: DynBox<ProgramBuilder>,
    /// The name of the program in the errors of its compilation.
    pub(super) description: &'static str,
    entry: CacheEntry,
}

impl ProgramCompilation {
    /// Ends the compilation of the program, keeps the program in the cache of
    /// the statement, and emits its call.
    ///
    /// The compilation comes in its [Box], and this function is not inlined,
    /// so that the program does not move through the stack frame of the
    /// caller, which is on the recursive path of nested programs.
    #[expect(clippy::boxed_local)]
    #[inline(never)]
    pub(super) fn finish(
        self: Box<Self>,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        connection: &Arc<Connection>,
        call: &ProgramCall,
    ) -> Result<()> {
        let Self {
            mut builder,
            description,
            entry,
        } = *self;
        builder.epilogue(resolver.schema());
        let built = build_program(builder, connection, true, description)?;
        let prepared = built.prepared().clone();
        let params = entry.finish(&prepared);
        emit_call(
            program,
            Subprogram::PreparedProgram(prepared),
            &params,
            call,
        );
        Ok(())
    }
}

/// The entry of a program in compilation in the cache. If it is dropped
/// before [Self::finish], because the compilation returned an error, no
/// program is in compilation for its key.
struct CacheEntry {
    cache: SubprogramCache,
    /// None after [Self::finish].
    key: Option<ProgramKey>,
    slot: Arc<OnceLock<Weak<PreparedProgram>>>,
    params: Rc<[TriggerParam]>,
}

impl CacheEntry {
    /// Records the finished program, gives it to the calls that read the
    /// slot, and returns the parameters of the program. The slot keeps a weak
    /// reference, so that a program that calls itself does not own itself.
    fn finish(mut self, program: &Arc<PreparedProgram>) -> Rc<[TriggerParam]> {
        self.slot
            .set(Arc::downgrade(program))
            .expect("a program finishes its compilation one time");
        let key = self
            .key
            .take()
            .expect("a program finishes its compilation one time");
        let mut entries = self.cache.entries.borrow_mut();
        if self.cache.reuse_stopped.get() {
            entries.remove(&key);
        } else {
            entries.insert(
                key,
                Entry::Compiled {
                    program: program.clone(),
                    params: self.params.clone(),
                },
            );
        }
        self.params.clone()
    }
}

impl Drop for CacheEntry {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.cache.entries.borrow_mut().remove(&key);
        }
    }
}

/// Emits the Program instruction that calls `subprogram`, and gives the
/// program the register of the value of each parameter in `params`. The
/// compilation of the program recorded its databases and whether it may
/// abort in the transactions of the statement (see
/// [crate::vdbe::builder::StatementTransactions]), so a call records nothing.
fn emit_call(
    program: &mut ProgramBuilder,
    subprogram: Subprogram,
    params: &[TriggerParam],
    call: &ProgramCall,
) {
    if let Subprogram::Pending(_) = &subprogram {
        // A program in compilation is called only from inside its own
        // compilation, so from a nested program.
        turso_assert!(
            program.flags.is_subprogram(),
            "a call to a program in compilation is in a nested program"
        );
    }
    let param_registers = params.iter().map(|param| param.register(call)).collect();
    let ignore_jump_target = call
        .ignore_jump_target
        .unwrap_or_else(|| program.allocate_label());
    program.emit_insn(Insn::Program {
        param_registers,
        program: subprogram,
        ignore_jump_target,
    });
    if call.ignore_jump_target.is_none() {
        // The program cannot raise RAISE(IGNORE), so the label only marks
        // the next instruction.
        program.preassign_label_to_next_insn(ignore_jump_target);
    }
}

/// An [Arc] that is equal only to the same [Arc], and that hashes by
/// address. SQLite compares the address of a trigger to find its program.
pub(super) struct ByAddress<T>(pub(super) Arc<T>);

impl<T> Clone for ByAddress<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> PartialEq for ByAddress<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<T> Eq for ByAddress<T> {}

impl<T> Hash for ByAddress<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}
