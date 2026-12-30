//! The virtual database engine (VDBE).
//!
//! The VDBE is a register-based virtual machine that execute bytecode
//! instructions that represent SQL statements. When an application prepares
//! an SQL statement, the statement is compiled into a sequence of bytecode
//! instructions that perform the needed operations, such as reading or
//! writing to a b-tree, sorting, or aggregating data.
//!
//! The instruction set of the VDBE is similar to SQLite's instruction set,
//! but with the exception that bytecodes that perform I/O operations are
//! return execution back to the caller instead of blocking. This is because
//! Turso is designed for applications that need high concurrency such as
//! serverless runtimes. In addition, asynchronous I/O makes storage
//! disaggregation easier.
//!
//! You can find a full list of SQLite opcodes at:
//!
//! <https://www.sqlite.org/opcode.html>

pub(crate) mod registers;

use crate::alloc::{TryReserveError, TursoFromIterator};
use crate::connection::{ActiveCommit, JoiningBeginWait};
use crate::translate::plan::BitSet;
use crate::types::IOResultOr;
use crate::types::{Extendable, NanPolicy, Text, ValueBlob};
use crate::{turso_assert, turso_assert_ne, turso_debug_assert, Double};
pub(crate) mod affinity;
pub mod bloom_filter;
pub mod builder;
pub mod execute;
pub mod explain;
#[allow(dead_code)]
pub mod hash_table;
pub mod insn;
pub mod metrics;
pub mod rowset;
pub mod sorter;
pub mod vacuum;
pub mod value;
#[allow(unused_imports)] // for benchmarks
pub use crate::translate::collate::CollationSeq;
use crate::{
    alloc::{DynAllocator, TryClone},
    error::{ErrorAction, LimboError},
    function::FuncCtx,
    mvcc::{database::CommitStateMachine, MvccClock},
    numeric::Numeric,
    return_if_io,
    schema::Trigger,
    state_machine::StateMachine,
    translate::plan::TableReferences,
    types::{IOCompletions, IOResult},
    vdbe::{
        execute::{
            OpAttachState, OpClearBtreeState, OpColumnState, OpDeleteState, OpDeleteSubState,
            OpDestroyState, OpIdxInsertState, OpInitCdcVersionState, OpInsertState,
            OpInsertSubState, OpJournalModeState, OpNewRowidState, OpNoConflictState,
            OpParseSchemaState, OpProgramState, OpSeekState, OpTransactionState,
            VacuumIntoOpContext,
        },
        hash_table::HashTable,
        metrics::{cursor_work, new_cursor_work_handle, CursorWorkHandle, StatementMetrics},
        vacuum::VacuumInPlaceOpContext,
    },
    ValueRef, WalAutoActions,
};
use smallvec::SmallVec;

use crate::ast::EqpFormat;
#[cfg(feature = "json")]
use crate::json::JsonCacheCell;
use crate::sync::RwLock;
use crate::{
    storage::pager::Pager,
    translate::plan::ResultSetColumn,
    types::{AggContext, Cursor, ImmutableRecord, RecordBuf, Value},
    vdbe::{
        builder::CursorType,
        insn::{ConstraintInfo, FkCount, Insn},
    },
};
use crate::{
    AtomicBool, CaptureDataChangesInfo, Connection, MvStore, Result, Statement, TransactionState,
};
use branches::{mark_unlikely, unlikely};
use builder::{CursorKey, QueryMode};
use execute::{
    InsnFunction, InsnFunctionStepResult, OpIdxDeleteState, OpIntegrityCheckState,
    OpOpenEphemeralState,
};

use crate::io::TempFile;
use crate::storage::sqlite3_ondisk::split_varint;
use crate::vdbe::bloom_filter::BloomFilter;
use crate::vdbe::rowset::RowSet;
use explain::{
    insn_to_row_with_comment, ExplainInfo, EXPLAIN_COLUMNS, EXPLAIN_QUERY_PLAN_COLUMNS,
    EXPLAIN_QUERY_PLAN_JSON_COLUMNS,
};
// The maps of ProgramState have keys that are register, cursor or instruction
// numbers, and some opcodes read them for each row. SipHash, the hash of the
// standard HashMap, costs much more than FxHash for these keys.
use rustc_hash::FxHashMap;
use std::{
    num::NonZero,
    ops::Deref,
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    task::Waker,
};
use tracing::{instrument, Level};

const MAX_CHECK_INTERVAL: u64 = 256;

/// Maximum number of trigger and foreign key action programs that execute one
/// inside the other, the same as SQLite's `SQLITE_MAX_TRIGGER_DEPTH` (1000).
/// The compilation and the execution of these programs recurse one time for
/// each level, so this limit bounds their stack use.
const MAX_TRIGGER_DEPTH: usize = 1000;

/// The error when a statement goes past [MAX_TRIGGER_DEPTH], the same as in SQLite.
const TRIGGER_DEPTH_ERROR: &str = "too many levels of trigger recursion";

/// The nesting level of a trigger or foreign key action program that a
/// program at the nesting level `depth` starts. Fails when that level is past
/// [MAX_TRIGGER_DEPTH], so a statement fails when core prepares it, also if no
/// row gets to that level when the statement runs. SQLite fails only when a
/// row gets to that level.
pub(crate) fn nested_program_depth(depth: usize) -> crate::Result<usize> {
    let nested = depth + 1;
    if nested > MAX_TRIGGER_DEPTH {
        return Err(LimboError::SqlError(TRIGGER_DEPTH_ERROR.to_string()));
    }
    Ok(nested)
}

pub(crate) type MvccCommitStateMachine = CommitStateMachine<MvccClock, DynAllocator>;

/// State machine for applying pending view deltas with I/O handling.
///
/// Each touched materialized view is maintained by stepping a compiled VDBE
/// maintenance program to completion; the parked statement makes the state
/// machine re-entrant across I/O yields.
#[derive(Debug)]
pub(crate) enum ViewDeltaApplyState {
    NotStarted,
    /// Boxed because each statement keeps this state, and few statements
    /// maintain a materialized view.
    Processing(Box<ViewDeltaProcessing>),
    Done,
}

/// The progress of [ViewDeltaApplyState::Processing].
#[derive(Debug)]
pub(crate) struct ViewDeltaProcessing {
    views: crate::alloc::Vec<String>, // view names (all materialized views have storage)
    current_index: usize,
    /// The maintenance statement currently being stepped for
    /// `views[current_index]`, parked across I/O yields.
    stmt: Option<Box<crate::statement::Statement>>,
}

/// Advance one transaction change-log batch through every subscribed
/// materialized view in dependency order.
///
/// This runner is independent of a parent [`ProgramState`] so both statement
/// completion and a materialized-view cursor can use exactly the same
/// maintenance programs. The latter matters when a write statement reads a
/// view before reaching `Halt`: there must not be a second query evaluator for
/// that read-your-writes path.
#[instrument(skip_all, level = Level::DEBUG)]
pub(crate) fn step_view_delta_batch(
    connection: &Arc<Connection>,
    state: &mut ViewDeltaApplyState,
    rollback: bool,
    pager: &Arc<Pager>,
) -> Result<IOResult<()>> {
    loop {
        match state {
            ViewDeltaApplyState::NotStarted => {
                if connection.transaction_changes.is_empty() {
                    return Ok(IOResult::Done(()));
                }

                if rollback {
                    connection.transaction_changes.clear();
                    return Ok(IOResult::Done(()));
                }

                let schema = connection.schema.read();
                let views = schema.materialized_view_maintenance_order(
                    connection.transaction_changes.get_view_names()?,
                )?;
                for view_name in &views {
                    let (namespace, name) = schema.demangle_name(view_name);
                    if let Some(view_mutex) = schema.get_materialized_view(namespace, name) {
                        let view = view_mutex.lock();
                        turso_assert_ne!(
                            view.get_root_page(),
                            0,
                            "Materialized view should have a root page",
                            { "view_name": view_name }
                        );
                    }
                }

                *state = ViewDeltaApplyState::Processing(Box::new(ViewDeltaProcessing {
                    views,
                    current_index: 0,
                    stmt: None,
                }));
            }

            ViewDeltaApplyState::Processing(processing) => {
                let ViewDeltaProcessing {
                    views,
                    current_index,
                    stmt,
                } = &mut **processing;
                if *current_index >= views.len() {
                    connection.transaction_changes.clear();
                    *state = ViewDeltaApplyState::Done;
                    return Ok(IOResult::Done(()));
                }

                let view_name = &views[*current_index];
                if stmt.is_none() {
                    // Downstream views acquire their subscription while an
                    // upstream maintenance program changes its input btree.
                    let has_delta = connection
                        .transaction_changes
                        .get(view_name)
                        .is_some_and(|tx_state| !tx_state.is_empty());
                    if !has_delta {
                        *current_index += 1;
                        continue;
                    }

                    let schema = connection.schema.read();
                    let (namespace, name) = schema.demangle_name(view_name);
                    let Some(view_mutex) = schema.get_materialized_view(namespace, name) else {
                        *current_index += 1;
                        continue;
                    };
                    let (select, root_page, num_view_columns) = {
                        let view = view_mutex.lock();
                        (
                            view.select_stmt.clone(),
                            view.get_root_page(),
                            view.column_schema.flat_columns()?.len(),
                        )
                    };
                    let program =
                        crate::incremental::vdbe_maintenance::compile_maintenance_program(
                            view_name,
                            &select,
                            root_page,
                            num_view_columns,
                            crate::incremental::vdbe_maintenance::MaintenanceInput::TransactionDelta,
                            &schema,
                            connection,
                        )?;
                    *stmt = Some(Box::new(crate::statement::Statement::new_with_origin(
                        program,
                        connection.clone(),
                        pager.clone(),
                        crate::QueryMode::Normal,
                        0,
                        crate::statement::StatementOrigin::Subprogram,
                        false,
                    )?));
                }

                let statement = stmt.as_mut().expect("maintenance statement was just built");
                match statement.step_subprogram()? {
                    StepResult::Done => {
                        *stmt = None;
                        *current_index += 1;
                    }
                    StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                        let io = statement
                            .take_io_completions()
                            .unwrap_or_else(|| IOCompletions(crate::Completion::new_yield()));
                        return Ok(IOResult::IO(io));
                    }
                    StepResult::Row => {
                        return Err(LimboError::InternalError(
                            "materialized view maintenance program produced a row".to_string(),
                        ));
                    }
                    StepResult::Busy => return Err(LimboError::Busy),
                    StepResult::Interrupt => return Err(LimboError::Interrupt),
                }
            }

            ViewDeltaApplyState::Done => return Ok(IOResult::Done(())),
        }
    }
}

/// Parked state for materialized-view initial population
/// (Insn::PopulateMaterializedViews).
#[derive(Debug)]
pub struct PopulateMatViewsState {
    view_idx: usize,
    pub stmt: Option<Box<crate::statement::Statement>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// Represents a target for a jump instruction.
/// Stores 32-bit ints to keep the enum word-sized.
pub enum BranchOffset {
    /// A label is a named location in the program.
    /// If there are references to it, it must always be resolved to an Offset
    /// via `ProgramBuilder::preassign_label_to_next_insn` or
    /// `ProgramBuilder::link_label_to_other_label`.
    Label(u32),
    /// An offset is a direct index into the instruction list.
    Offset(InsnReference),
    /// A placeholder is a temporary value to satisfy the compiler.
    /// It must be set later.
    Placeholder,
}

impl BranchOffset {
    /// Returns true if the branch offset is an offset.
    fn is_offset(&self) -> bool {
        matches!(self, BranchOffset::Offset(_))
    }

    /// Returns the offset value. Panics if the branch offset is a label or placeholder.
    pub fn as_offset_int(&self) -> InsnReference {
        return match self {
            BranchOffset::Offset(v) => *v,
            _ => unresolved(self),
        };

        #[cold]
        #[inline(never)]
        fn unresolved(offset: &BranchOffset) -> ! {
            match offset {
                BranchOffset::Label(v) => unreachable!("Unresolved label: {}", v),
                BranchOffset::Offset(_) => unreachable!("offset is resolved"),
                BranchOffset::Placeholder => unreachable!("Unresolved placeholder"),
            }
        }
    }

    /// Returns the branch offset as a signed integer.
    /// Used in explain output, where we don't want to panic in case we have an unresolved
    /// label or placeholder.
    fn as_debug_int(&self) -> i32 {
        match self {
            BranchOffset::Label(v) => *v as i32,
            BranchOffset::Offset(v) => *v as i32,
            BranchOffset::Placeholder => i32::MAX,
        }
    }
}

pub(crate) type CursorID = usize;

type PageIdx = i64;

// Index of insn in list of insns
type InsnReference = u32;

#[derive(Debug)]
pub enum StepResult {
    Done,
    IO,
    Row,
    Interrupt,
    Busy,
    /// The statement explicitly yielded control back to the caller without any pending I/O.
    /// Stepping again immediately (even in a tight loop) is fine; blocking callers should
    /// still drive the event loop (`io.step()`) between steps so progress that depends on
    /// other threads' I/O is not starved.
    Yield,
    /// The statement asks the caller to wait for `duration` before stepping again,
    /// e.g. because a busy handler decided to retry after a delay. Callers that don't
    /// track time may treat this exactly like `IO`: drive the event loop and step again.
    Sleep {
        duration: std::time::Duration,
    },
}

/// This is an optimization over `Result<StepResult, Box<LimboError>>`.
///
/// See [crate::storage::btree::CursorStep] for the rationale behind this.
#[repr(u8)]
#[derive(Debug)]
#[must_use]
pub(crate) enum ProgramStep {
    Done,
    IO,
    Row,
    Interrupt,
    Busy,
    Yield,
    Error(Box<LimboError>),
}

impl From<ProgramStep> for Result<StepResult, Box<LimboError>> {
    fn from(step: ProgramStep) -> Self {
        match step {
            ProgramStep::Done => Ok(StepResult::Done),
            ProgramStep::IO => Ok(StepResult::IO),
            ProgramStep::Row => Ok(StepResult::Row),
            ProgramStep::Interrupt => Ok(StepResult::Interrupt),
            ProgramStep::Busy => Ok(StepResult::Busy),
            ProgramStep::Yield => Ok(StepResult::Yield),
            ProgramStep::Error(err) => Err(err),
        }
    }
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
/// The commit state of the program.
/// There are two states:
/// - Ready: The program is ready to run the next instruction, or has shut down after
///   the last instruction.
/// - Committing: The program is committing a write transaction. It is waiting for the pager to finish flushing the cache to disk,
///   primarily to the WAL, but also possibly checkpointing the WAL to the database file.
enum CommitState {
    Ready,
    Committing,
    /// Committing attached database pagers after main pager commit is done.
    CommittingAttached,
    CommittingMvcc {
        state_machine: StateMachine<Box<MvccCommitStateMachine>>,
    },
    /// Committing MVCC transactions on attached databases after main MVCC commit is done.
    CommittingAttachedMvcc {
        state_machine: StateMachine<Box<MvccCommitStateMachine>>,
        db_id: usize,
        mv_store: Arc<MvStore>,
    },
}

impl CommitState {
    fn cleanup_mvcc_checkpoint_state(&mut self) {
        match self {
            CommitState::CommittingMvcc { state_machine } => {
                state_machine.inner_mut().cleanup_mvcc_checkpoint_state()
            }
            CommitState::CommittingAttachedMvcc { state_machine, .. } => {
                state_machine.inner_mut().cleanup_mvcc_checkpoint_state()
            }
            CommitState::Ready | CommitState::Committing | CommitState::CommittingAttached => {}
        }
    }

    fn cleanup_abandoned_mvcc_commit(&mut self, connection: &Connection) {
        let db_id = match self {
            CommitState::CommittingAttachedMvcc {
                state_machine,
                db_id: attached_db_id,
                ..
            } if !state_machine.is_finalized() => {
                if connection
                    .database_schemas()
                    .write()
                    .remove(attached_db_id)
                    .is_some()
                {
                    connection.bump_prepare_context_generation();
                }
                *attached_db_id
            }
            CommitState::CommittingMvcc { state_machine } if !state_machine.is_finalized() => {
                crate::MAIN_DB_ID
            }
            _ => return, // no-op for already-finalized state machines and non-MVCC commit states
        };

        // Replace the live CommitState with Ready so the abandoned state machine
        // drops here. CommitStateMachine::Drop -> cleanup_unfinished_commit ->
        // cleanup_dropped_commit ultimately calls rollback_tx_inner on a tx left
        // in Active/Preparing. Without this, the orphan tx stays Preparing
        // forever — any other transaction that took a commit dependency on it
        // (Hekaton §2.7 speculative read) deadlocks in WaitForDependencies.
        // The locks/exclusive slot the SM acquired are released by the same
        // cleanup path on drop.
        *self = CommitState::Ready;
        connection.end_abandoned_mvcc_commit(db_id);

        connection.rollback_attached_mvcc_txs(true);
        connection.rollback_attached_wal_txns();
        connection.rollback_temp_schema();
        connection.index_methods_on_transaction_rolled_back();
    }
}

#[derive(Debug, PartialEq)]
pub enum Register {
    Value(Value),
    Aggregate(AggContext),
    Record(ImmutableRecord),
}

impl TryClone for Register {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        match self {
            Register::Value(value) => Ok(Register::Value(value.try_clone()?)),
            Register::Aggregate(_) => unreachable!("aggregate accumulators cannot be copied"),
            Register::Record(record) => Ok(Register::Record(ImmutableRecord::copy_payload(
                record.get_payload(),
                RecordBuf::alloc(),
            )?)),
        }
    }

    /// Fallibly copies `source` into this register, reusing the destination's
    /// Value or record allocation when the variants match; see
    /// [Value::try_clone_from].
    #[turso_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::CloneFrom)]
    fn try_clone_from(&mut self, source: &Self) -> Result<(), Self::Error> {
        match (self, source) {
            (Register::Value(dst), Register::Value(src)) => dst.try_clone_from(src)?,
            (Register::Record(dst), Register::Record(src)) => {
                let buf = dst.as_blob_mut();
                buf.clear();
                buf.try_extend(src.get_payload().iter().copied())?;
            }
            (dst, Register::Value(src)) => {
                let mut value = Value::Null;
                value.try_clone_from(src)?;
                *dst = Register::Value(value);
            }
            (dst, Register::Record(src)) => {
                *dst = Register::Record(ImmutableRecord::copy_payload(
                    src.get_payload(),
                    RecordBuf::alloc(),
                )?);
            }
            (_, Register::Aggregate(_)) => unreachable!("aggregate accumulators cannot be copied"),
        }
        Ok(())
    }
}

impl Register {
    /// Takes the register's spent record buffer for reuse, leaving NULL.
    /// Callers about to overwrite the register use this to recycle its
    /// allocation instead of dropping it.
    #[inline]
    fn take_buf(&mut self) -> RecordBuf {
        match std::mem::replace(self, Register::Value(Value::Null)) {
            Register::Record(record) => record.retire(),
            _ => RecordBuf::alloc(),
        }
    }

    /// Puts `record` into a register and leaks the register's previous value. We do this, because
    /// the drop glue could not be inlined and was too costly.
    ///
    /// Precondition: The register must contain [Value::Null]. It would also be safe to use on any
    /// [Value] that doesn't own heap memory, but enforcing [Value::Null] is simpler for now.
    #[aristo::intent(
        "The function is only called on a register that contains Value::Null.",
        verify = "full",
        id = "register_previously_contained_null"
    )]
    #[inline]
    fn put_record_into_null_register(&mut self, record: ImmutableRecord) {
        let emptied = std::mem::replace(self, Register::Record(record));
        turso_debug_assert!(matches!(emptied, Register::Value(Value::Null)));
        std::mem::forget(emptied);
    }

    /// Fallibly sets the register to a copy of `val`, reusing the register's
    /// existing allocation when possible; see [Value::try_clone_from].
    #[inline]
    fn try_clone_value_from(&mut self, val: &Value) -> crate::Result<()> {
        match self {
            Register::Value(v) => v.try_clone_from(val)?,
            _ => {
                let mut value = Value::Null;
                value.try_clone_from(val)?;
                *self = Register::Value(value);
            }
        }
        Ok(())
    }

    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(self, Register::Value(Value::Null))
    }

    #[inline(always)]
    /// Sets the value of the register to an integer,
    /// reusing the existing Register::Value(Value::Numeric(Numeric::Integer(_))) if possible,
    /// which is faster than always creating a new one.
    pub fn set_int(&mut self, val: i64) {
        match self {
            Register::Value(Value::Numeric(Numeric::Integer(existing))) => {
                *existing = val;
            }
            Register::Value(Value::Numeric(float)) => {
                *float = Numeric::Integer(val);
            }
            _ => set_int_over_other(self, val),
        };

        // less frequent cases kept out of line to keep stack frames small
        #[inline(never)]
        fn set_int_over_other(register: &mut Register, val: i64) {
            match register {
                Register::Value(null @ Value::Null) => {
                    std::mem::forget(std::mem::replace(null, Value::from_i64(val)));
                }
                Register::Value(other_value_kind) => {
                    *other_value_kind = Value::from_i64(val);
                }
                _ => {
                    *register = Register::Value(Value::from_i64(val));
                }
            }
        }
    }

    /// Set the value of the register to a floating point,
    /// reusing Register::Value(Value::Numeric(Numeric::Float(_))) if possible.
    #[inline(always)]
    fn set_float(&mut self, val: Double) {
        match self {
            Register::Value(Value::Numeric(Numeric::Float(existing))) => {
                *existing = val;
            }
            Register::Value(Value::Numeric(integer)) => {
                *integer = Numeric::Float(val);
            }
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Numeric(Numeric::Float(val));
            }
            _ => {
                *self = Register::Value(Value::Numeric(Numeric::Float(val)));
            }
        }
    }

    #[inline(always)]
    pub fn set_numeric(&mut self, val: Numeric) {
        match val {
            Numeric::Integer(i) => self.set_int(i),
            Numeric::Float(f) => self.set_float(f),
        }
    }

    /// Set the value of the register to a Text,
    /// reusing Register::Value(Value::Text(_)) buffer if possible.
    #[inline]
    pub fn set_text(&mut self, val: Text) -> Result<()> {
        match self {
            Register::Value(Value::Text(existing)) => {
                existing.do_extend(&val)?;
            }
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Text(val);
            }
            _ => {
                *self = Register::Value(Value::Text(val));
            }
        }
        Ok(())
    }

    /// Move a blob into the register without copying its allocation.
    #[inline]
    fn set_blob(&mut self, val: ValueBlob) -> Result<()> {
        match self {
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Blob(val);
            }
            _ => {
                *self = Register::Value(Value::Blob(val));
            }
        }
        Ok(())
    }

    // Set the value of the register to NULL,
    // reusing the existing Register::Value(Value::Null) if possible.
    pub(crate) fn set_null(&mut self) {
        match self {
            Register::Value(Value::Null) => {}
            Register::Value(number @ Value::Numeric(_)) => {
                std::mem::forget(std::mem::replace(number, Value::Null));
            }
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Null;
            }
            _ => {
                *self = Register::Value(Value::Null);
            }
        }
    }

    /// Set the register to a generic Value, attempting to reuse backing allocation if compatible.
    pub(crate) fn set_value(&mut self, val: Value) {
        match self {
            Register::Value(v) => {
                *v = val;
            }
            _ => {
                *self = Register::Value(val);
            }
        }
    }
}

/// A row is a the list of registers that hold the values for a filtered row. This row is a pointer, therefore
/// after stepping again, row will be invalidated to be sure it doesn't point to somewhere unexpected.
#[derive(Debug)]
pub struct Row {
    values: *const Register,
    count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum TxnCleanup {
    None,
    RollbackTxn,
    /// begin_statement was called and statement is participating in an interactive transaction.
    /// If statement is abandoned and/or dropped without an apparent error, we should rollback statement
    /// to previous savepoint.
    RollbackSavepoint,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ProgramExecutionState {
    /// No steps of the program was executed
    Init,
    /// Program started execution but didn't reach any terminal state
    Running,
    /// Interrupt requested for the program
    Interrupting,
    /// Terminal state: program interrupted
    Interrupted,
    /// Terminal state: program finished successfully
    Done,
    /// Terminal state: program failed with error
    Failed,
}

impl ProgramExecutionState {
    pub const fn is_running(&self) -> bool {
        matches!(
            self,
            ProgramExecutionState::Interrupting | ProgramExecutionState::Running
        )
    }
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            ProgramExecutionState::Interrupted
                | ProgramExecutionState::Failed
                | ProgramExecutionState::Done
        )
    }
}

/// Re-entrant state for [Insn::HashBuild].
/// Allows HashBuild to resume cleanly after async I/O without re-reading the row.
#[derive(Debug)]
pub struct OpHashBuildState {
    /// The join key values of the row, then its payload values.
    pub values: crate::alloc::Vec<Value>,
    key_idx: usize,
    payload_idx: usize,
    pub rowid: Option<i64>,
    pub cursor_id: CursorID,
    hash_table_id: usize,
    key_start_reg: usize,
    num_keys: usize,
}

/// Re-entrant state for [Insn::HashProbe].
/// Allows HashProbe to resume cleanly after async probe-row buffering I/O.
#[derive(Debug)]
struct OpHashProbeState {
    /// Cached probe key values to avoid re-reading from registers
    probe_keys: crate::alloc::Vec<Value>,
    /// Hash table register being probed
    hash_table_id: usize,
    /// Partition index being loaded (if any)
    partition_idx: usize,
    /// Whether the probe row was already buffered for grace processing.
    probe_buffered: bool,
}

// repr(u8): with the tag in its own byte, the idle test that every Column
// runs is one byte compare instead of a niche computation on a
// nested payload.
#[repr(u8)]
enum ActiveOpState {
    None,
    ClearBtree(OpClearBtreeState),
    Delete(OpDeleteState),
    Destroy(OpDestroyState),
    IdxDelete(OpIdxDeleteState),
    // Boxed: the opcode is rare, and its state is one of the two largest.
    // The slot of each statement is as large as its largest unboxed state.
    IntegrityCheck(Box<OpIntegrityCheckState>),
    OpenEphemeral(OpOpenEphemeralState),
    Program(OpProgramState),
    NewRowid(OpNewRowidState),
    IdxInsert(OpIdxInsertState),
    Insert(OpInsertState),
    NoConflict(OpNoConflictState),
    Column(OpColumnState),
    Transaction(OpTransactionState),
    Attach(OpAttachState),
    // Boxed for the reason of `IntegrityCheck`.
    JournalMode(Box<OpJournalModeState>),
    ParseSchema(OpParseSchemaState),
    HashBuild(Option<OpHashBuildState>),
    HashProbe(Option<OpHashProbeState>),
    InitCdcVersion(OpInitCdcVersionState),
}

impl std::fmt::Debug for ActiveOpState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            ActiveOpState::None => "None",
            ActiveOpState::ClearBtree(_) => "ClearBtree",
            ActiveOpState::Delete(_) => "Delete",
            ActiveOpState::Destroy(_) => "Destroy",
            ActiveOpState::IdxDelete(_) => "IdxDelete",
            ActiveOpState::IntegrityCheck(_) => "IntegrityCheck",
            ActiveOpState::OpenEphemeral(_) => "OpenEphemeral",
            ActiveOpState::Program(_) => "Program",
            ActiveOpState::NewRowid(_) => "NewRowid",
            ActiveOpState::IdxInsert(_) => "IdxInsert",
            ActiveOpState::Insert(_) => "Insert",
            ActiveOpState::NoConflict(_) => "NoConflict",
            ActiveOpState::Column(_) => "Column",
            ActiveOpState::Transaction(_) => "Transaction",
            ActiveOpState::Attach(_) => "Attach",
            ActiveOpState::JournalMode(_) => "JournalMode",
            ActiveOpState::ParseSchema(_) => "ParseSchema",
            ActiveOpState::HashBuild(_) => "HashBuild",
            ActiveOpState::HashProbe(_) => "HashProbe",
            ActiveOpState::InitCdcVersion(_) => "InitCdcVersion",
        };
        f.write_str(name)
    }
}

#[derive(Debug, Default)]
struct ActiveOpStateSlot {
    state: ActiveOpState,
}

macro_rules! active_state_accessor {
    ($name:ident, $variant:ident, $ty:ty, $init:expr) => {
        active_state_accessor!(@accessor $name, $variant, $ty, $init, |state| state);
    };
    (boxed $name:ident, $variant:ident, $ty:ty, $init:expr) => {
        active_state_accessor!(@accessor $name, $variant, $ty, Box::new($init), |state| &mut **state);
    };
    (@accessor $name:ident, $variant:ident, $ty:ty, $init:expr, |$state:ident| $inner:expr) => {
        fn $name(&mut self) -> &mut $ty {
            if matches!(self.state, ActiveOpState::None) {
                // None owns nothing, so skip the drop glue of the enum that
                // a plain assignment would run on the old value.
                std::mem::forget(std::mem::replace(
                    &mut self.state,
                    ActiveOpState::$variant($init),
                ));
            }
            match &mut self.state {
                ActiveOpState::$variant($state) => $inner,
                state => unreachable!(
                    "active opcode state mismatch: expected {}, got {:?}",
                    stringify!($variant),
                    state
                ),
            }
        }
    };
}

impl Default for ActiveOpState {
    fn default() -> Self {
        Self::None
    }
}

impl ActiveOpStateSlot {
    fn clear(&mut self) {
        if !matches!(self.state, ActiveOpState::None) {
            self.state = ActiveOpState::None;
        }
    }

    /// True when no multi-step opcode is suspended. Hot opcodes use this to
    /// bypass the slot entirely on their non-yielding fast path.
    fn is_idle(&self) -> bool {
        matches!(self.state, ActiveOpState::None)
    }

    fn cleanup_journal_mode_checkpoint(&mut self) -> Result<()> {
        match &mut self.state {
            ActiveOpState::JournalMode(state) => state.cleanup_checkpoint(),
            _ => Ok(()),
        }
    }

    active_state_accessor!(
        delete,
        Delete,
        OpDeleteState,
        OpDeleteState {
            sub_state: OpDeleteSubState::MaybeCaptureRecord,
            route: None,
            deleted_record: None,
        }
    );
    active_state_accessor!(
        clear_btree,
        ClearBtree,
        OpClearBtreeState,
        OpClearBtreeState::CreateCursor
    );
    active_state_accessor!(
        destroy,
        Destroy,
        OpDestroyState,
        OpDestroyState::CreateCursor
    );
    active_state_accessor!(
        idx_delete,
        IdxDelete,
        OpIdxDeleteState,
        OpIdxDeleteState::Seeking
    );
    active_state_accessor!(
        boxed integrity_check,
        IntegrityCheck,
        OpIntegrityCheckState,
        OpIntegrityCheckState::Start
    );
    active_state_accessor!(
        open_ephemeral,
        OpenEphemeral,
        OpOpenEphemeralState,
        OpOpenEphemeralState::Start
    );
    active_state_accessor!(program, Program, OpProgramState, OpProgramState::Start);
    active_state_accessor!(new_rowid, NewRowid, OpNewRowidState, OpNewRowidState::Start);
    active_state_accessor!(
        idx_insert,
        IdxInsert,
        OpIdxInsertState,
        OpIdxInsertState::MaybeSeek
    );
    active_state_accessor!(
        insert,
        Insert,
        OpInsertState,
        OpInsertState {
            sub_state: OpInsertSubState::MaybeCaptureRecord,
            route: None,
            old_record: None,
            is_noop_update: false,
        }
    );
    active_state_accessor!(
        no_conflict,
        NoConflict,
        OpNoConflictState,
        OpNoConflictState::Start
    );
    active_state_accessor!(column, Column, OpColumnState, OpColumnState::Start);
    active_state_accessor!(
        transaction,
        Transaction,
        OpTransactionState,
        OpTransactionState::Start
    );
    active_state_accessor!(attach, Attach, OpAttachState, OpAttachState::default());
    active_state_accessor!(
        boxed journal_mode,
        JournalMode,
        OpJournalModeState,
        OpJournalModeState::default()
    );
    active_state_accessor!(parse_schema, ParseSchema, OpParseSchemaState, None);
    active_state_accessor!(hash_build, HashBuild, Option<OpHashBuildState>, None);
    active_state_accessor!(hash_probe, HashProbe, Option<OpHashProbeState>, None);
    active_state_accessor!(
        init_cdc_version,
        InitCdcVersion,
        OpInitCdcVersionState,
        None
    );

    /// Take the ParseSchema op state if it is the active one, without
    /// touching (or panicking on) any other live op state. Used by abort
    /// cleanup, which runs regardless of which opcode was executing.
    fn take_parse_schema_if_active(&mut self) -> execute::OpParseSchemaState {
        if let ActiveOpState::ParseSchema(inner) = &mut self.state {
            let taken = inner.take();
            self.state = ActiveOpState::None;
            taken
        } else {
            None
        }
    }

    fn program_ref(&self) -> Option<&OpProgramState> {
        match &self.state {
            ActiveOpState::Program(state) => Some(state),
            _ => None,
        }
    }

    fn program_mut(&mut self) -> Option<&mut OpProgramState> {
        match &mut self.state {
            ActiveOpState::Program(state) => Some(state),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct DeferredSeekState {
    index_cursor_id: CursorID,
    table_cursor_id: CursorID,
    /// The rowid that DeferredSeek saves before the index can move.
    pub rowid: i64,
}

enum VacuumOpState {
    None,
    IntoFile(Box<VacuumIntoOpContext>),
    InPlace(Box<VacuumInPlaceOpContext>),
}

impl Default for VacuumOpState {
    fn default() -> Self {
        Self::None
    }
}

/// The program state describes the environment in which the program executes.
/// Bookkeeping for an in-flight sequence inner-tx wrap. The
/// `SequenceBeginInnerTx` opcode populates this on the Wrapped path
/// so a subsequent reset / unwind can roll back the inner tx and
/// restore `conn.mv_tx_for_db(db)` even when the statement aborts
/// before reaching `SequenceCommitInnerTx`.
#[derive(Clone)]
pub struct SequenceInnerTxState {
    pub db: usize,
    pub(crate) inner_tx_id: crate::mvcc::database::TxID,
    pub(crate) saved_outer: Option<(
        crate::mvcc::database::TxID,
        crate::translate::emitter::TransactionMode,
    )>,
}

/// What a write statement's activity is measured against to tell whether it
/// wrote anything before failing. In WAL mode the pager's dirty counter
/// works: the pager and its counter are per-connection, so nothing else —
/// not even a parallel passive checkpoint — advances it under a statement.
/// In MVCC mode statements write to the transaction's own row store and the
/// pager is only written by checkpoint work, so the baseline is the
/// transaction's write-set size instead.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum WriteBaseline {
    None,
    PagerDirties(u64),
    MvccWriteSet(usize),
}

impl WriteBaseline {
    /// The main database's write activity right now, as seen by the
    /// statement's connection.
    fn capture(
        mv_store: Option<&MvStore>,
        connection: &Connection,
        pager: &Pager,
    ) -> WriteBaseline {
        match mv_store {
            Some(mv_store) => connection
                .get_mv_tx_id()
                .and_then(|tx_id| mv_store.tx_write_set_len(tx_id))
                .map_or(WriteBaseline::None, WriteBaseline::MvccWriteSet),
            None => WriteBaseline::PagerDirties(pager.pages_dirtied_count()),
        }
    }

    /// Whether the statement wrote anything since this baseline was captured.
    fn advanced(self, mv_store: Option<&MvStore>, connection: &Connection, pager: &Pager) -> bool {
        match self {
            WriteBaseline::None => false,
            WriteBaseline::PagerDirties(at_start) => pager.pages_dirtied_count() != at_start,
            WriteBaseline::MvccWriteSet(at_start) => mv_store
                .zip(connection.get_mv_tx_id())
                .and_then(|(mv_store, tx_id)| mv_store.tx_write_set_len(tx_id))
                .is_some_and(|now| now > at_start),
        }
    }
}

/// The registers of a program that runs a subprogram, which the program lends
/// to the subprogram for one step. A NEW or OLD column of a trigger, and a key
/// of a foreign key action, is a register of the caller. The Param opcode of
/// the subprogram reads it here, so the subprogram gets no copy of it.
#[derive(Debug)]
struct CallerRegisters {
    registers: registers::Registers,
    /// For each parameter of the subprogram, the caller register that holds
    /// its value.
    param_registers: crate::sync::Arc<[usize]>,
}

impl CallerRegisters {
    /// The value of parameter `index` of the subprogram.
    fn parameter(&self, index: NonZero<usize>) -> Value {
        self.registers[self.register(index)].get_value().clone()
    }

    /// Sets parameter `index` of the subprogram to `value`.
    fn set_parameter(&mut self, index: NonZero<usize>, value: Value) {
        let register = self.register(index);
        self.registers.set_value(register, value);
    }

    /// The caller register that holds parameter `index` of the subprogram.
    fn register(&self, index: NonZero<usize>) -> usize {
        *self
            .param_registers
            .get(index.get() - 1)
            .expect("the caller gives a register for each parameter of a subprogram")
    }
}

/// A loop over the elements of a typed dialect's array ([Insn::DialectArrayOpen]).
struct DialectArrayLoop {
    /// The elements not read yet.
    elements: std::vec::IntoIter<Value>,
    /// The elements kept for the array that the loop builds.
    kept: Vec<Value>,
}

/// The state of the index methods of a statement: the contexts of its
/// index-method cursors, the cursors that it closed, and where the
/// finalization of its index methods resumes. A statement keeps it until
/// the statement is dropped, and a reset of the statement empties it.
#[derive(Default)]
struct IndexMethodState {
    /// Immutable execution/storage context captured when each index-method
    /// cursor is first opened for this statement, by cursor ID. Empty until
    /// the first index-method cursor opens.
    contexts: Vec<Option<std::sync::Arc<crate::index_method::IndexMethodContext>>>,
    /// Index-method cursors explicitly closed by bytecode after their
    /// statement work was prepared (CREATE INDEX closes its backfill cursor
    /// this way). Retain them until commit/rollback decides whether prepared
    /// in-memory state may be published.
    closed_cursors: Vec<(
        Box<dyn crate::index_method::IndexMethodCursor>,
        std::sync::Arc<crate::index_method::IndexMethodContext>,
    )>,
    /// Resumption coordinates for statement-level index-method finalization.
    finalize_cursor: usize,
    finalize_subprogram_keys: Option<Vec<usize>>,
    finalize_subprogram: usize,
    finalized: bool,
}

impl IndexMethodState {
    /// Makes the next finalization start from the first cursor.
    fn restart_finalization(&mut self) {
        self.finalize_cursor = 0;
        self.finalize_subprogram_keys = None;
        self.finalize_subprogram = 0;
        self.finalized = false;
    }
}

pub struct ProgramState {
    /// Instructions left before the next interrupt/progress check of
    /// normal_step; reloaded with `check_interval` each time it reaches zero.
    /// Each instruction that the dispatch loop runs takes one step of the
    /// countdown, so the countdown also counts the instructions that are not
    /// yet in `metrics.vm_steps` and `metrics.insn_executed` (see
    /// [Self::sync_step_counts]).
    check_countdown: u64,
    /// The value of `check_countdown` when the dispatched instructions were
    /// last added to the metrics. `countdown_synced - check_countdown`
    /// instructions were dispatched since then.
    countdown_synced: u64,
    /// The instructions dispatched since the last sync that did not finish:
    /// they returned IO, an interrupt or an error. They count as VM steps but
    /// not as executed instructions.
    unfinished_dispatches: u64,
    /// The interval the countdown was last reloaded with, re-derived from
    /// the progress handler's interval each time the check runs.
    check_interval: u64,
    pub(crate) io_completions: Option<IOCompletions>,
    extension_state: crate::native_ext::ExtensionState,
    pc: InsnReference,
    cursors: Vec<Option<Cursor>>,
    /// Database id associated with each opened cursor. Ephemeral and pseudo
    /// cursors have no database id. Most statements have one cursor, which
    /// the list keeps inline with no allocation, in the size of a Vec.
    cursor_databases: SmallVec<[Option<usize>; 1]>,
    /// The state of the index methods of the statement. None until the
    /// first index-method cursor opens or the statement finalizes its index
    /// methods, because most programs have none.
    index_methods: Option<Box<IndexMethodState>>,
    /// The sequence counter of each cursor. Empty until a Sequence or
    /// SequenceTest instruction reads one, because most programs have none.
    cursor_seqs: Vec<i64>,
    registers: registers::Registers,
    /// The registers of the program that runs this program as a subprogram,
    /// while the caller lends them for one step. None at all other times.
    caller: Option<CallerRegisters>,
    /// Trace state: register snapshot for diffing.
    pre_op_registers: Option<Box<[String]>>,
    pub(crate) result_row: Option<Row>,
    last_compare: Option<std::cmp::Ordering>,
    /// The DeferredSeek that waits on each table cursor. Empty until the
    /// first DeferredSeek instruction runs, because most programs have none.
    deferred_seeks: Vec<Option<DeferredSeekState>>,
    /// Indicate whether a coroutine has ended for a given yield register.
    /// If an element is present, it means the coroutine with the given register number has ended.
    ended_coroutine: Vec<u32>,
    /// Indicate whether an [Insn::Once] instruction at a given program counter position has already been executed, well, once.
    once: SmallVec<[u32; 4]>,
    pub(crate) execution_state: ProgramExecutionState,
    /// Per-execution statement deadline derived from the connection query timeout.
    /// `None` means no timeout.
    pub(crate) query_deadline: Option<crate::MonotonicInstant>,
    /// Excludes new root statements while an explicit checkpoint is suspended.
    explicit_checkpoint_guard: Option<crate::connection::ExplicitCheckpointGuard>,
    pub(crate) parameters: Vec<Value>,
    commit_state: CommitState,
    /// Held while the commit of this statement waits for I/O.
    active_commit: Option<ActiveCommit>,
    /// In-flight commit-state-machine for an autonomous sequence
    /// inner-tx. `Insn::SequenceCommitInnerTx` constructs this on first
    /// entry and drives it one step per opcode call, yielding
    /// `InsnFunctionStepResult::IO` between steps. Cleared on terminal
    /// outcome (Done / Conflict / Err) and on statement reset.
    pub(crate) sequence_inner_commit: Option<StateMachine<Box<MvccCommitStateMachine>>>,
    /// State for a pending sequence inner-tx wrap, set by
    /// `Insn::SequenceBeginInnerTx` (Wrapped path only) and cleared
    /// by `Insn::SequenceCommitInnerTx` on any terminal outcome.
    /// Tracked here (rather than in registers) so that statement
    /// reset can roll back an orphaned inner tx and restore the
    /// connection's mv_tx — registers are wiped on reset, but the
    /// orphaned inner would otherwise linger in `mv_store.txs` and
    /// pollute the connection's mv_tx slot, breaking subsequent
    /// commits with phantom dependencies.
    pub(crate) sequence_inner_tx_pending: Option<SequenceInnerTxState>,
    /// Consecutive conflict-retry count for the in-progress sequence
    /// inner-tx wrap. Incremented on each `WriteWriteConflict` /
    /// `BusySnapshot` from `SequenceCommitInnerTx`; reset on the next
    /// successful commit. When it exceeds
    /// `SEQUENCE_INNER_TX_RETRY_BUDGET` the opcode returns
    /// `LimboError::Busy` directly instead of routing a phony
    /// `SQLITE_BUSY` halt through `op_halt`, which would mis-wrap it as
    /// a constraint error.
    sequence_inner_retry_count: u32,
    /// The time "now" means for the date and time functions during the
    /// current step. See `StatementClock`.
    pub(crate) current_time: Option<crate::WallClockInstant>,
    /// See `ScalarFuncContext::statement_times`.
    pub(crate) statement_times: Option<crate::dialect::StatementTimes>,
    #[cfg(feature = "json")]
    json_cache: JsonCacheCell,
    active_op_state: ActiveOpStateSlot,
    seek_state: OpSeekState,
    /// Metrics collected for the lifetime of this prepared statement.
    /// `vm_steps` and `insn_executed` leave out the instructions that the
    /// dispatch loop counted after the last `sync_step_counts`. Read them
    /// with `metrics()` or `with_metrics()`, or call `sync_step_counts`
    /// first.
    pub(crate) metrics: StatementMetrics,
    /// Live work counters of the MVCC cursors that this statement opens. Read them with
    /// `metrics()`. They are not in `metrics` itself.
    cursor_work: CursorWorkHandle,
    op_vacuum_state: VacuumOpState,
    /// State machine for committing view deltas with I/O handling
    view_delta_state: ViewDeltaApplyState,
    /// Parked state for Insn::PopulateMaterializedViews: the population
    /// statement currently being stepped, re-entrant across I/O yields.
    /// Boxed because few statements populate a materialized view.
    populate_matviews_state: Option<Box<PopulateMatViewsState>>,
    /// Marker which tells about auto transaction cleanup necessary for that connection in case of reset
    /// This is used when statement in auto-commit mode reseted after previous uncomplete execution - in which case we may need to rollback transaction started on previous attempt
    pub(crate) auto_txn_cleanup: TxnCleanup,
    /// The state of an EXPLAIN that also shows its subprograms. Only EXPLAIN uses it, and a
    /// prepared statement keeps its program state for as long as it exists, so the first
    /// EXPLAIN step makes it.
    explain_state: RwLock<Option<Box<ExplainState>>>,
    /// Scratch buffer for [Insn::HashDistinct] to avoid per-row allocations. It has the
    /// type of the probe keys of a hash table, because one function refills both.
    distinct_key_values: crate::alloc::Vec<Value>,
    /// The hash tables of the hash joins, keyed by hash table id. None until
    /// the first hash table is made, because most programs have none.
    hash_tables: Option<Box<FxHashMap<usize, HashTable>>>,
    /// TempFile handles for ephemeral cursors, keyed by cursor_id.
    /// Dropping removes the temp file from disk.
    ephemeral_temp_files: FxHashMap<usize, TempFile>,
    /// Attached pagers that have open savepoints for statement rollback.
    attached_savepoint_pagers: Vec<Arc<Pager>>,
    /// A FAIL-mode error ends the statement without reaching the normal
    /// Halt completion, but keeps the rows written before it. Keep the error
    /// here while those rows reach the materialized views, their index-method
    /// writes finish and, in autocommit mode, the transaction commits them.
    /// Each of these steps can wait for I/O (see
    /// `Program::finish_pending_fail`). Boxed, because few statements fail
    /// and an error is larger than a pointer.
    pending_fail_error: Option<Box<LimboError>>,
    /// True once the Halt opcode has started finishing the statement. The
    /// statement's outcome is decided at that point, so an interrupt request
    /// arriving during Halt's resumable work (staging index-method writes,
    /// committing the transaction) must not preempt it — it would replace
    /// the promised outcome and drop staged work. The connection-level flag
    /// stays set and clears once no root statement is active.
    halt_in_progress: bool,
    /// Pending CDC info to apply after the program completes successfully.
    /// Set by InitCdcVersion opcode, applied at Halt/Done so that if the
    /// transaction rolls back, the connection's CDC state remains unchanged.
    ///
    /// capture_data_changes has type `Option<CaptureDataChangesInfo>` (off mode is None)
    /// so, for pending_cdc_info we wrap it in one more Option<...> layer to represent if mode changed during program execution
    ///
    /// Boxed because only the statement of a CDC pragma sets it.
    pending_cdc_info: Option<Box<Option<CaptureDataChangesInfo>>>,
    /// Cached subprogram Statements keyed by the PC of the Program instruction.
    /// Avoids re-allocating ProgramState on each trigger/FK-action fire.
    /// None until the first subprogram runs, because most programs have
    /// none.
    subprogram_stmt_cache: Option<Box<FxHashMap<usize, crate::alloc::DynBox<Statement>>>>,
    /// Number of trigger and foreign key action programs that execute this
    /// program, one inside the other. It is 0 for the program of a statement.
    pub(crate) subprogram_depth: usize,
    /// RowSet objects stored by register index. None until the first RowSet
    /// instruction runs, because most programs have none.
    rowsets: Option<Box<FxHashMap<usize, RowSet>>>,
    /// The typed array loops, by the register that names each loop. None
    /// until the first loop starts, because only typed array statements have
    /// loops.
    dialect_array_loops: Option<Box<FxHashMap<usize, DialectArrayLoop>>>,
    // Cache of unused allocated Vecs
    spare_agg_payloads: Vec<crate::alloc::Vec<Value>>,
    /// Bloom filters stored by cursor ID for probabilistic set membership testing
    /// Used to avoid unnecessary seeks on ephemeral indexes and hash tables.
    /// None until the first bloom filter is made, because most programs have
    /// none.
    bloom_filters: Option<Box<FxHashMap<usize, BloomFilter>>>,
    /// The deferred foreign key violations when the statement started.
    /// When a statement subtransaction rolls back, the connection's deferred foreign key violations
    /// are reset to this value.
    fk_deferred_violations_when_stmt_started: crate::connection::DeferredFkViolations,
    /// Immediate foreign key violations tracked during the active statement.
    /// If non-empty at statement end, the statement subtransaction rolls back.
    fk_violations: StmtFkViolations,
    uses_subjournal: bool,
    /// Present while this statement is the writer of its connection.
    writing: Option<crate::connection::Writing>,
    /// Whether this statement is a BEGIN IMMEDIATE that uses the transaction
    /// of the active write statement, and so is not counted as a writer.
    joins_active_writer: bool,
    /// Present while this statement joins the active writer and waits for I/O.
    pub(crate) joining_begin_wait: Option<JoiningBeginWait>,
    /// Present after this statement has passed a `Transaction` instruction,
    /// while the connection counts it as a reader.
    reading: Option<crate::connection::Reading>,
    /// Write activity on the main database when this statement became an
    /// active write; abort() compares against it to tell whether the
    /// statement wrote anything before failing.
    write_baseline: WriteBaseline,
    /// Whether the transaction was READ ONLY when this statement started
    /// writing. The write opcodes reject database writes under it, the
    /// backstop behind the compile-time and sequence read-only checks. A
    /// statement already writing when the transaction turns read-only keeps
    /// its mode, as in PostgreSQL, which checks when a command starts.
    tx_read_only_at_start: bool,
    /// Whether begin_statement was called (savepoint + FK bookkeeping active).
    has_stmt_transaction: bool,
    pub(crate) n_change: AtomicI64,
    pub(crate) n_total_change: AtomicI64,
    /// The connection's MvStore handle, revalidated with one pointer compare
    /// per use instead of a full ArcSwap load (see `ProgramState::mv_store`).
    mv_store_cache: Option<arc_swap::Cache<MvStoreHandle, Option<Arc<MvStore>>>>,
    /// Set when `begin_fresh_mvcc_tx` succeeds for the first statement of a
    /// deferred explicit transaction (`Pending { .. }`). Holds (db_index,
    /// concurrent_flag). When the statement fails before returning any rows,
    /// the error path rolls back the MVCC tx and restores `Pending` so the
    /// snapshot is taken at the first SUCCESSFUL statement instead.
    pub(crate) pending_fresh_tx: Option<(usize, bool)>,
}

/// Lets an `arc_swap::Cache` follow the MvStore slot of a database.
struct MvStoreHandle(Arc<crate::Database>);

impl std::ops::Deref for MvStoreHandle {
    type Target = arc_swap::ArcSwapOption<MvStore>;

    fn deref(&self) -> &Self::Target {
        &self.0.mv_store
    }
}

impl std::fmt::Debug for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Program").finish()
    }
}

// See: https://github.com/tursodatabase/turso/issues/1552
// SAFETY: Rust cannot derive Send + Sync automatically mainly because of `Row` struct
// as it contains a `*const Register`.
// Program + Program State upholds Rust aliasing rules with `Row` by only giving out immutable references to
// the internal `result_row` and by invalidating the result row whenever the program is stepped.
unsafe impl Send for ProgramState {}
unsafe impl Sync for ProgramState {}
crate::assert::assert_send_sync!(ProgramState);

impl ProgramState {
    /// The start times of the statement and its transaction, fixed until the statement
    /// ends. See `ScalarFuncContext::statement_times`.
    fn times_of_statement(&mut self, connection: &Connection) -> crate::dialect::StatementTimes {
        *self.statement_times.get_or_insert_with(|| {
            crate::dialect::StatementTimes::new(connection.current_time_wall_clock(), connection)
        })
    }

    #[cfg(test)]
    pub fn new(max_registers: usize, max_cursors: usize) -> Self {
        Self::new_with_nan_policy(max_registers, max_cursors, NanPolicy::Null)
    }

    pub(crate) fn new_with_nan_policy(
        max_registers: usize,
        max_cursors: usize,
        nan_policy: NanPolicy,
    ) -> Self {
        let cursors: Vec<Option<Cursor>> = (0..max_cursors).map(|_| None).collect();
        let cursor_databases = smallvec::smallvec![None; max_cursors];
        let registers = registers::Registers::new(max_registers, nan_policy);
        Self {
            check_countdown: 1,
            countdown_synced: 1,
            unfinished_dispatches: 0,
            check_interval: MAX_CHECK_INTERVAL,
            io_completions: None,
            extension_state: crate::native_ext::ExtensionState::None,
            pc: 0,
            cursors,
            cursor_databases,
            index_methods: None,
            cursor_seqs: Vec::new(),
            registers,
            caller: None,
            pre_op_registers: None,
            result_row: None,
            last_compare: None,
            deferred_seeks: Vec::new(),
            ended_coroutine: vec![],
            once: SmallVec::<[u32; 4]>::new(),
            execution_state: ProgramExecutionState::Init,
            query_deadline: None,
            explicit_checkpoint_guard: None,
            parameters: Vec::new(),
            commit_state: CommitState::Ready,
            active_commit: None,
            sequence_inner_commit: None,
            sequence_inner_tx_pending: None,
            sequence_inner_retry_count: 0,
            current_time: None,
            statement_times: None,
            #[cfg(feature = "json")]
            json_cache: JsonCacheCell::new(),
            active_op_state: ActiveOpStateSlot::default(),
            seek_state: OpSeekState::Start,
            metrics: StatementMetrics::new(),
            cursor_work: new_cursor_work_handle(),
            distinct_key_values: crate::alloc::vec![],
            op_vacuum_state: VacuumOpState::None,
            view_delta_state: ViewDeltaApplyState::NotStarted,
            populate_matviews_state: None,
            auto_txn_cleanup: TxnCleanup::None,
            fk_deferred_violations_when_stmt_started: Default::default(),
            fk_violations: StmtFkViolations::default(),
            rowsets: None,
            dialect_array_loops: None,
            spare_agg_payloads: Vec::new(),
            bloom_filters: None,
            hash_tables: None,
            ephemeral_temp_files: FxHashMap::default(),
            uses_subjournal: false,
            writing: None,
            joins_active_writer: false,
            joining_begin_wait: None,
            reading: None,
            tx_read_only_at_start: false,
            write_baseline: WriteBaseline::None,
            has_stmt_transaction: false,
            attached_savepoint_pagers: Vec::new(),
            n_change: AtomicI64::new(0),
            n_total_change: AtomicI64::new(0),
            explain_state: RwLock::new(None),
            pending_fail_error: None,
            halt_in_progress: false,
            pending_cdc_info: None,
            subprogram_stmt_cache: None,
            subprogram_depth: 0,
            mv_store_cache: None,
            pending_fresh_tx: None,
        }
    }

    #[cfg(test)]
    fn set_register(&mut self, idx: usize, value: Register) {
        *self.registers.write(idx) = value;
    }

    #[cfg(test)]
    fn get_register(&self, idx: usize) -> &Register {
        &self.registers[idx]
    }

    pub fn column_count(&self) -> usize {
        self.registers.len()
    }

    pub fn column(&self, i: usize) -> Option<String> {
        Some(format!("{:?}", self.registers[i]))
    }

    /// Stops the statement at the next instruction it runs, after any IO it
    /// is waiting for finishes. SQLite makes the same check at the start of
    /// sqlite3VdbeExec. Does nothing once Halt has started finishing the
    /// statement (see `halt_in_progress`): a commit that has started finishes.
    pub(crate) fn interrupt(&mut self) {
        if self.halt_in_progress {
            return;
        }
        self.execution_state = ProgramExecutionState::Interrupting;
        // The countdown also counts the dispatched instructions, so they are
        // added to the metrics before the countdown changes.
        self.sync_step_counts();
        self.check_countdown = 1;
        self.countdown_synced = 1;
    }

    fn is_interrupted(&self) -> bool {
        matches!(self.execution_state, ProgramExecutionState::Interrupting)
    }

    pub fn bind_at(&mut self, index: NonZero<usize>, mut value: Value) -> Result<()> {
        self.registers.nan_policy().normalize(&mut value);
        let i = index.get() - 1;
        if i >= self.parameters.len() {
            self.parameters.resize(i + 1, Value::Null);
        }
        let slot = &mut self.parameters[i];
        match (slot, value) {
            (Value::Null, Value::Null) => {}
            (Value::Numeric(Numeric::Integer(existing)), Value::Numeric(Numeric::Integer(new))) => {
                *existing = new
            }
            (Value::Numeric(Numeric::Float(existing)), Value::Numeric(Numeric::Float(new))) => {
                *existing = new
            }
            (Value::Text(existing), Value::Text(new)) => existing.do_extend(&new)?,
            (Value::Blob(existing), Value::Blob(new)) => existing.do_extend(&new)?,
            (slot, value) => *slot = value,
        }
        Ok(())
    }

    /// Lends `registers`, the registers of the program that runs this program
    /// as a subprogram, to this program for one step. `param_registers` has
    /// the caller register of each parameter of this program.
    pub(crate) fn lend_caller_registers(
        &mut self,
        registers: registers::Registers,
        param_registers: crate::sync::Arc<[usize]>,
    ) {
        turso_assert!(
            self.caller.is_none(),
            "a subprogram already holds the registers of its caller"
        );
        self.caller = Some(CallerRegisters {
            registers,
            param_registers,
        });
    }

    /// Gives back the registers that [Self::lend_caller_registers] lent.
    pub(crate) fn take_caller_registers(&mut self) -> registers::Registers {
        self.caller
            .take()
            .expect("the caller lent its registers for this step")
            .registers
    }

    pub(crate) fn clear_bindings(&mut self) {
        self.parameters.clear();
    }

    pub(crate) fn get_parameter(&self, index: NonZero<usize>) -> Value {
        let i = index.get() - 1;
        self.parameters.get(i).cloned().unwrap_or(Value::Null)
    }

    /// Makes the registers and the cursor slots of a statement in normal mode
    /// that has none, at its first step. When the statement has them already,
    /// as in the later steps and runs, this does nothing.
    pub(crate) fn make_registers_and_cursors(&mut self, max_registers: usize, max_cursors: usize) {
        if self.registers.len() < max_registers {
            turso_assert!(
                self.registers.is_empty(),
                "a statement makes its registers once, before it runs"
            );
            self.registers = registers::Registers::new(max_registers, self.registers.nan_policy());
        }
        if self.cursors.len() < max_cursors {
            turso_assert!(
                self.cursors.is_empty(),
                "a statement makes its cursor slots once, before it runs"
            );
            self.cursors = (0..max_cursors).map(|_| None).collect();
            self.cursor_databases = smallvec::smallvec![None; max_cursors];
        }
    }

    /// Whether a commit in progress can belong to this statement: its own
    /// commit, the commit of the transaction `nextval()` opens, or the commit
    /// of a statement that `PRAGMA journal_mode` runs to set up MVCC.
    pub(crate) fn has_active_commit(&self) -> bool {
        self.sequence_inner_commit.is_some()
            || !matches!(self.commit_state, CommitState::Ready)
            || matches!(self.active_op_state.state, ActiveOpState::JournalMode(_))
    }

    pub fn reset(
        &mut self,
        connection: &Connection,
        max_registers: Option<usize>,
        max_cursors: Option<usize>,
    ) {
        turso_assert!(
            self.reading.is_none(),
            "resetting a statement still counted as an active reader"
        );
        turso_assert!(
            self.caller.is_none(),
            "resetting a subprogram that holds the registers of its caller"
        );
        self.io_completions = None;
        self.extension_state = crate::native_ext::ExtensionState::None;
        self.pc = 0;

        if let Some(max_cursors) = max_cursors {
            self.cursors.resize_with(max_cursors, || None);
            self.cursor_databases.resize(max_cursors, None);
            if let Some(index_methods) = self.index_methods.as_deref_mut() {
                if !index_methods.contexts.is_empty() {
                    index_methods.contexts.resize_with(max_cursors, || None);
                }
            }
            if !self.cursor_seqs.is_empty() {
                self.cursor_seqs.resize(max_cursors, 0);
            }
            if !self.deferred_seeks.is_empty() {
                self.deferred_seeks.resize(max_cursors, None);
            }
        }
        self.result_row = None;
        if let Some(max_registers) = max_registers {
            // The previous result row was cleared, so its pointers are no longer used.
            self.registers.resize(max_registers);
        }
        // reset cursors as they can have cached information which will be no longer relevant on next program execution
        self.cursor_databases.fill(None);
        for (cursor_id, cursor) in self.cursors.iter_mut().enumerate() {
            let context = self
                .index_methods
                .as_deref_mut()
                .and_then(|index_methods| index_methods.contexts.get_mut(cursor_id))
                .and_then(Option::take);
            if let (Some(Cursor::IndexMethod(cursor)), Some(context)) =
                (cursor.as_mut(), context.as_ref())
            {
                cursor.close(context);
            }
            match cursor.take() {
                Some(Cursor::BTree(cursor, ..)) => {
                    crate::storage::btree::CursorTrait::recycle(cursor)
                }
                Some(Cursor::Dyn(cursor, ..)) => cursor.recycle(),
                _ => {}
            }
        }
        if let Some(index_methods) = self.index_methods.as_deref_mut() {
            for (mut cursor, context) in index_methods.closed_cursors.drain(..) {
                cursor.close(&context);
            }
            index_methods.restart_finalization();
        }
        self.registers.clear(..);
        self.last_compare = None;
        self.deferred_seeks.iter_mut().for_each(|s| *s = None);
        self.ended_coroutine.clear();
        self.once.clear();
        self.execution_state = ProgramExecutionState::Init;
        self.query_deadline = None;
        self.explicit_checkpoint_guard = None;
        self.current_time = None;
        self.statement_times = None;
        #[cfg(feature = "json")]
        self.json_cache.clear();

        // A caller can reset or drop a statement after an MVCC auto-checkpoint
        // has yielded I/O. Waiting for that I/O does not step the nested
        // CheckpointStateMachine again, so release its checkpoint lock before
        // replacing commit_state with Ready.
        self.commit_state.cleanup_mvcc_checkpoint_state();
        self.active_op_state.clear();
        self.seek_state = OpSeekState::Start;
        self.commit_state = CommitState::Ready;
        self.active_commit = None;
        // Drop any in-flight sequence inner-tx commit-state-machine. If
        // it was mid-step the inner mv_tx has already been swapped back
        // (we handle that on every code path inside
        // `op_sequence_commit_inner_tx`) so dropping the state machine
        // here only releases its references.
        self.sequence_inner_commit = None;
        self.op_vacuum_state = VacuumOpState::None;
        self.view_delta_state = ViewDeltaApplyState::NotStarted;
        self.populate_matviews_state = None;
        self.auto_txn_cleanup = TxnCleanup::None;
        self.fk_violations.clear();
        self.fk_deferred_violations_when_stmt_started = Default::default();
        if let Some(rowsets) = self.rowsets.as_deref_mut() {
            rowsets.clear();
        }
        if let Some(dialect_array_loops) = self.dialect_array_loops.as_deref_mut() {
            dialect_array_loops.clear();
        }
        if let Some(bloom_filters) = self.bloom_filters.as_deref_mut() {
            bloom_filters.clear();
        }
        if let Some(hash_tables) = self.hash_tables.as_deref_mut() {
            hash_tables.clear();
        }
        if !self.ephemeral_temp_files.is_empty() {
            self.ephemeral_temp_files.clear();
        }
        self.uses_subjournal = false;
        self.end_write(connection);
        self.tx_read_only_at_start = false;
        self.write_baseline = WriteBaseline::None;
        self.has_stmt_transaction = false;
        self.distinct_key_values.clear();
        self.attached_savepoint_pagers.clear();
        *self.n_change.get_mut() = 0;
        *self.n_total_change.get_mut() = 0;
        // reset has exclusive access, so no lock or atomic store is needed.
        if let Some(explain_state) = self.explain_state.get_mut() {
            explain_state.clear();
        }
        self.pending_fail_error = None;
        self.halt_in_progress = false;
        self.pending_cdc_info = None;
        if let Some(subprogram_stmt_cache) = self.subprogram_stmt_cache.as_deref_mut() {
            subprogram_stmt_cache.clear();
        }
        self.pending_fresh_tx = None;
    }

    /// The sequence counter of cursor `cursor_id`. The first call makes a
    /// counter for each cursor of the program.
    fn cursor_seq_mut(&mut self, cursor_id: CursorID) -> &mut i64 {
        if self.cursor_seqs.is_empty() {
            self.cursor_seqs.resize(self.cursors.len(), 0);
        }
        self.cursor_seqs
            .get_mut(cursor_id)
            .expect("cursor_id should be valid")
    }

    /// The DeferredSeek that waits on the table cursor `cursor_id`.
    #[inline]
    fn deferred_seek(&self, cursor_id: CursorID) -> Option<&DeferredSeekState> {
        self.deferred_seeks.get(cursor_id).and_then(Option::as_ref)
    }

    /// Removes the DeferredSeek that waits on the table cursor `cursor_id`.
    #[inline]
    fn take_deferred_seek(&mut self, cursor_id: CursorID) -> Option<DeferredSeekState> {
        self.deferred_seeks
            .get_mut(cursor_id)
            .and_then(Option::take)
    }

    /// Records a DeferredSeek on the table cursor `cursor_id`. The first call
    /// makes an entry for each cursor of the program.
    fn set_deferred_seek(&mut self, cursor_id: CursorID, seek: DeferredSeekState) {
        if self.deferred_seeks.is_empty() {
            self.deferred_seeks.resize(self.cursors.len(), None);
        }
        self.deferred_seeks[cursor_id] = Some(seek);
    }

    /// The context of the index-method cursor `cursor_id`.
    #[inline]
    fn index_method_context(
        &self,
        cursor_id: CursorID,
    ) -> Option<&std::sync::Arc<crate::index_method::IndexMethodContext>> {
        self.index_methods
            .as_deref()?
            .contexts
            .get(cursor_id)
            .and_then(Option::as_ref)
    }

    /// Removes the context of the index-method cursor `cursor_id`.
    #[inline]
    fn take_index_method_context(
        &mut self,
        cursor_id: CursorID,
    ) -> Option<std::sync::Arc<crate::index_method::IndexMethodContext>> {
        self.index_methods
            .as_deref_mut()?
            .contexts
            .get_mut(cursor_id)
            .and_then(Option::take)
    }

    /// Keeps `context` for the index-method cursor `cursor_id`. The first call
    /// makes an entry for each cursor of the program.
    fn set_index_method_context(
        &mut self,
        cursor_id: CursorID,
        context: std::sync::Arc<crate::index_method::IndexMethodContext>,
    ) {
        let cursor_count = self.cursors.len();
        let contexts = &mut self.index_methods_mut().contexts;
        if contexts.is_empty() {
            contexts.resize_with(cursor_count, || None);
        }
        contexts[cursor_id] = Some(context);
    }

    /// The state of the index methods of the statement. Makes it if the
    /// statement has none.
    fn index_methods_mut(&mut self) -> &mut IndexMethodState {
        self.index_methods.get_or_insert_with(Box::default)
    }

    /// The connection no longer counts this statement as a reader. The next
    /// `Transaction` instruction counts it again.
    pub(crate) fn end_read(&mut self, connection: &Connection) {
        if let Some(reading) = self.reading.take() {
            reading.end(connection);
        }
    }

    /// The connection no longer counts this statement as its writer, or this
    /// statement no longer uses the transaction of the writer.
    pub(crate) fn end_write(&mut self, connection: &Connection) {
        if let Some(writing) = self.writing.take() {
            writing.end(connection);
        }
        self.joins_active_writer = false;
        self.joining_begin_wait = None;
    }

    /// This BEGIN IMMEDIATE no longer uses the transaction of the active write
    /// statement. That transaction can end before the next step, so BEGIN then
    /// starts again and locks each database.
    fn leave_active_writer(&mut self) {
        self.joins_active_writer = false;
        self.joining_begin_wait = None;
        self.active_op_state.clear();
        self.pc = 0;
    }

    /// Returns true while this statement is the writer of its connection.
    fn is_writing(&self) -> bool {
        self.writing.is_some()
    }

    /// Returns true if this statement is the writer of its connection and has
    /// passed a `Transaction` instruction of a database that it writes.
    pub(crate) fn can_have_written(&self) -> bool {
        self.writing
            .as_ref()
            .is_some_and(|writing| writing.can_have_written)
    }

    fn record_statement_change(&self) {
        bump_change_count(&self.n_change);
        bump_change_count(&self.n_total_change);
    }

    fn record_statement_changes(&self, count: i64) {
        add_to_change_count(&self.n_change, count);
        add_to_change_count(&self.n_total_change, count);
    }

    fn record_total_change(&self) {
        bump_change_count(&self.n_total_change);
    }

    /// Whether this statement may finish the implicit autocommit transaction
    /// now, including re-entry while its commit is in progress.
    #[inline(always)]
    /// `self_counted` is true while this statement is still included in
    /// `Connection::n_active_root_statements`. It is false when a statement
    /// that already finished (released on Done or on its step error) is being
    /// reset or dropped — then every counted statement is a *sibling*, and
    /// treating the count as "just me" would make teardown finish or roll
    /// back a transaction a suspended sibling is still using (e.g. a COMMIT
    /// parked inside its post-commit auto-checkpoint).
    fn can_autocommit_now(&mut self, connection: &Connection, self_counted: bool) -> bool {
        let is_already_committing = !matches!(self.commit_state, CommitState::Ready);
        if is_already_committing {
            return true;
        }
        if connection.n_active_commits.load(Ordering::SeqCst) > 0 {
            // Another statement is committing the transaction. It is not
            // counted in `n_active_writes` any more. This statement cannot
            // step now, but the caller can reset or drop it.
            return false;
        }
        let connection_is_writing = connection.is_writing();
        if self.can_have_written() {
            turso_assert!(
                connection_is_writing,
                "active writer state without an active writer count"
            );
        }
        if self.mv_store(connection).is_some() {
            // MVCC keeps one tx id on the connection. A writer waits for
            // sibling readers, and a reader waits for sibling readers/writers.
            // The last active statement also ends an attached MVCC
            // transaction that is open in autocommit mode, like the rule for
            // attached pagers below. A statement can leave one open: when the
            // begin on the main database fails, the begin on the attached
            // database has already run, and a sibling statement that is still
            // active keeps the abort from ending the transaction.
            let ends_txn = self.auto_txn_cleanup == TxnCleanup::RollbackTxn
                || (connection.get_auto_commit() && connection.next_attached_mv_tx().is_some());
            return ends_txn
                && connection.n_active_root_statements.load(Ordering::SeqCst)
                    == i32::from(self_counted)
                && (self.can_have_written() || !connection_is_writing);
        }
        if self.auto_txn_cleanup == TxnCleanup::RollbackTxn && self.can_have_written() {
            // Pager/WAL writers can finish while sibling readers remain
            // active, like SQLite commits when the halting statement is the
            // only writer (the nVdbeWrite check in sqlite3VdbeHalt). The
            // readers keep their cursors and release them when they finish.
            return true;
        }
        // Non-main pagers keep their transaction state on the pager itself,
        // like SQLite keeps it on the Btree handle (Btree.inTrans), and the
        // transaction is shared by every statement on the connection.
        let attached_txn_open = || {
            connection.with_all_attached_pagers_with_index(|pagers| {
                pagers
                    .iter()
                    .any(|(_, pager)| pager.holds_read_lock() || pager.holds_write_lock())
            })
        };
        if connection.n_active_root_statements.load(Ordering::SeqCst) > i32::from(self_counted) {
            // Readers can finish while sibling readers remain active, but a
            // shared attached transaction may only be finished by the last
            // active statement, like SQLite's btreeEndTransaction keeps the
            // transaction open while db->nVdbeRead > 1.
            return self.auto_txn_cleanup == TxnCleanup::RollbackTxn
                && !connection_is_writing
                && !attached_txn_open();
        }
        // This is the last active statement: finish its own transaction, or
        // a transaction a deferring sibling left behind — SQLite's
        // vdbeCommit visits every database on halt, so leftovers are closed
        // even by a statement that never started a transaction itself. While
        // the schema is reloaded, an open main transaction is not a leftover:
        // the reload keeps it open for its next statement.
        if connection_is_writing {
            return false;
        }
        self.auto_txn_cleanup == TxnCleanup::RollbackTxn
            || (connection.get_auto_commit()
                && ((!connection.get_tx_state().no_btree_tx_open()
                    && !connection.schema_reparse_in_progress())
                    || attached_txn_open()))
    }

    /// The MvStore this statement runs against: the same answer as
    /// `Connection::mv_store`, but a full ArcSwap load (thread-local debt
    /// slot, ~50 instructions) only when the slot changed since the last
    /// call. The MVCC bootstrap connection never uses the store.
    #[inline(always)]
    fn mv_store(&mut self, connection: &Connection) -> Option<&Arc<MvStore>> {
        if connection.is_mvcc_bootstrap_connection() {
            return None;
        }
        self.db_mv_store(connection).as_ref()
    }

    /// The MvStore of the database, whether or not this connection is the
    /// MVCC bootstrap connection: the same answer as `Database::get_mv_store`.
    #[inline(always)]
    pub(crate) fn db_mv_store(&mut self, connection: &Connection) -> &Option<Arc<MvStore>> {
        let cache = self
            .mv_store_cache
            .get_or_insert_with(|| arc_swap::Cache::new(MvStoreHandle(connection.db.clone())));
        debug_assert!(
            std::ptr::eq(cache.arc_swap(), &connection.db.mv_store),
            "statement state used with a connection on another database"
        );
        cache.load()
    }

    #[inline]
    fn record_rows_read(&mut self, count: u64) {
        self.metrics.rows_read = self.metrics.rows_read.wrapping_add(count);
    }

    #[inline]
    fn record_rows_written(&mut self, count: u64) {
        self.metrics.rows_written = self.metrics.rows_written.wrapping_add(count);
    }

    /// Parks the completion an instruction waits for and answers the result
    /// the instruction returns for it. The dispatch loop takes the
    /// completion back with [`Self::take_suspended_io`] before it decides
    /// whether the statement yields to the caller.
    #[inline]
    fn suspend_on_io(&mut self, io: IOCompletions) -> InsnFunctionStepResult {
        turso_debug_assert!(
            self.io_completions.is_none(),
            "an instruction reported IO while a completion was already parked"
        );
        self.io_completions = Some(io);
        InsnFunctionStepResult::IO
    }

    /// The instruction result of a state machine step: `Done` when it
    /// finished, `IO` with the completion parked when it waits.
    fn done_or_suspend<T>(&mut self, result: IOResultOr<T>) -> execute::InsnResult {
        match result {
            Ok(IOResult::Done(_)) => Ok(InsnFunctionStepResult::Done),
            Ok(IOResult::IO(io)) => Ok(self.suspend_on_io(io)),
            Err(err) => Err(err),
        }
    }

    /// The completion the instruction that just returned `IO` parked.
    pub(crate) fn take_suspended_io(&mut self) -> IOCompletions {
        self.io_completions
            .take()
            .expect("an instruction that reports IO leaves its completion in the state")
    }

    /// Runs `f` on the metrics of this statement including its active
    /// subprogram, without copying them when there is no active subprogram.
    pub(crate) fn with_metrics<R>(&self, f: impl FnOnce(&StatementMetrics) -> R) -> R {
        let has_active_subprogram = matches!(
            self.active_op_state.program_ref(),
            Some(OpProgramState::Step { .. })
        );
        if has_active_subprogram
            || self.has_pending_counts()
            || !cursor_work(&self.cursor_work).is_zero()
        {
            f(&self.metrics())
        } else {
            f(&self.metrics)
        }
    }

    pub(crate) fn metrics(&self) -> StatementMetrics {
        let mut metrics = self.metrics.clone();
        self.pending_counts().add_to(&mut metrics);
        metrics
            .cursor_work
            .merge(&cursor_work(&self.cursor_work).get());
        if let Some(OpProgramState::Step { statement, .. }) = self.active_op_state.program_ref() {
            metrics.merge(&statement.metrics());
        }
        metrics
    }

    pub(crate) fn reset_metrics(&mut self) {
        self.sync_step_counts();
        self.metrics.reset();
        cursor_work(&self.cursor_work).reset();
        if let Some(OpProgramState::Step { statement, .. }) = self.active_op_state.program_mut() {
            statement.reset_metrics();
        }
    }

    pub(crate) fn reset_stmt_status(&mut self, counter: crate::statement::StatementStatusCounter) {
        self.sync_step_counts();
        match counter {
            crate::statement::StatementStatusCounter::FullscanStep => {
                self.metrics.fullscan_steps = 0
            }
            crate::statement::StatementStatusCounter::Sort => self.metrics.sort_operations = 0,
            crate::statement::StatementStatusCounter::VmStep => self.metrics.insn_executed = 0,
            crate::statement::StatementStatusCounter::Reprepare => self.metrics.reprepares = 0,
            crate::statement::StatementStatusCounter::Run => self.metrics.runs = 0,
            crate::statement::StatementStatusCounter::RowsRead => self.metrics.rows_read = 0,
            crate::statement::StatementStatusCounter::RowsWritten => self.metrics.rows_written = 0,
        }
        if let Some(OpProgramState::Step { statement, .. }) = self.active_op_state.program_mut() {
            statement.reset_stmt_status(counter);
        }
    }

    /// Moves the counts that the dispatch loop keeps out of `metrics` into
    /// `metrics`. For each instruction, the dispatch loop takes a step of
    /// `check_countdown` only. The readers of the metrics add these counts
    /// (see [Self::metrics]), and the code that changes the metrics or the
    /// countdown moves them first.
    fn sync_step_counts(&mut self) {
        if self.has_pending_counts() {
            self.pending_counts().add_to(&mut self.metrics);
            self.countdown_synced = self.check_countdown;
            self.unfinished_dispatches = 0;
        }
    }

    fn has_pending_counts(&self) -> bool {
        self.countdown_synced != self.check_countdown || self.unfinished_dispatches != 0
    }

    /// The counts that are not yet in `self.metrics`.
    fn pending_counts(&self) -> PendingCounts {
        PendingCounts {
            dispatched: self.countdown_synced.wrapping_sub(self.check_countdown),
            unfinished: self.unfinished_dispatches,
        }
    }

    pub fn get_cursor(&mut self, cursor_id: CursorID) -> &mut Cursor {
        self.cursors
            .get_mut(cursor_id)
            .unwrap_or_else(|| panic!("cursor id {cursor_id} out of bounds"))
            .as_mut()
            .unwrap_or_else(|| panic!("cursor id {cursor_id} is None"))
    }

    /// Close all virtual table cursors owned by this program.
    ///
    /// A virtual table cursor can own a nested helper statement on the same
    /// connection (e.g. `PragmaVirtualTableCursor` runs `PRAGMA ...` via
    /// `Connection::prepare_internal`), and that helper holds the
    /// connection's nested-statement guard until it is dropped. Both
    /// `commit_txn` and `abort` consult `Connection::is_nested_stmt()` to
    /// decide whether the current statement owns top-level transaction
    /// finalization, so the helpers must be dropped first — otherwise a root
    /// statement that scanned a pragma virtual table misclassifies itself as
    /// nested, skips ending its implicit read transaction, and subsequent
    /// writes on the connection never auto-commit (issue #7466).
    fn close_virtual_table_cursors(&mut self) {
        for slot in self.cursors.iter_mut() {
            if matches!(slot, Some(Cursor::Virtual(_))) {
                *slot = None;
            }
        }
    }

    /// Begin a statement subtransaction.
    ///
    /// Creates a savepoint on the main DB's MvStore (or pager for WAL mode),
    /// and snapshots FK violation counters for potential statement rollback.
    /// Attached DB savepoints are opened per-DB in `op_transaction_inner`
    /// when each DB's Transaction opcode is executed.
    ///
    /// Pager/MVCC savepoints are only opened for write statements inside an
    /// explicit transaction. In autocommit mode, a statement abort is a
    /// transaction abort, so savepoints are unnecessary.
    fn begin_statement(
        &mut self,
        connection: &Connection,
        pager: &Arc<Pager>,
        write: bool,
    ) -> IOResultOr<()> {
        let in_explicit_txn = !connection.auto_commit.load(Ordering::SeqCst);
        if write && in_explicit_txn {
            // Check if MVCC is active - if so, use MVCC savepoints instead of pager savepoints
            if let Some(mv_store) = connection.mv_store().as_ref() {
                if let Some(tx_id) = connection.get_mv_tx_id() {
                    mv_store.begin_savepoint(tx_id);
                }
            } else {
                // Non-MVCC mode: use pager savepoints
                let db_size = return_if_io!(pager.with_header(|header| header.database_size.get()));
                pager.open_subjournal()?;
                pager.try_use_subjournal()?;
                let result = pager.open_savepoint(db_size);
                if result.is_err() {
                    pager.stop_use_subjournal();
                }
                result?;
                self.uses_subjournal = true;
            }
        }

        self.has_stmt_transaction = true;

        // Store the deferred foreign key violations at the start of the statement.
        // This is used to ensure that if an interactive transaction had deferred FK violations and a statement subtransaction rolls back,
        // the deferred FK violations are not lost.
        self.fk_deferred_violations_when_stmt_started = connection.deferred_fk_violations();
        // Reset immediate foreign key violations for this statement. If any
        // remain when the statement completes, the statement rolls back.
        self.fk_violations.clear();
        Ok(IOResult::Done(()))
    }

    /// End a statement subtransaction.
    ///
    /// Mirrors SQLite's vdbeCloseStatement (vdbeaux.c:3203-3248). Pager/MVCC
    /// savepoint management and FK violation counter restoration are independent
    /// concerns: pager savepoints may be skipped (e.g. autocommit optimization)
    /// while FK bookkeeping still needs cleanup.
    fn end_statement(
        &mut self,
        connection: &Connection,
        pager: &Arc<Pager>,
        end_statement: EndStatement,
    ) -> Result<()> {
        let ends_write_statement = self.can_have_written();
        self.end_write(connection);
        // A write statement that keeps its changes must have applied them to
        // the materialized views first (see
        // `Program::maintain_views_for_kept_changes`). Everything left in the
        // transaction change log after this point would be applied later,
        // by some other statement. The check is one atomic load.
        if ends_write_statement && end_statement == EndStatement::ReleaseSavepoint {
            turso_assert!(
                connection.transaction_changes.is_empty(),
                "write statement kept changes that never reached its materialized views"
            );
        }
        // If begin_statement was never called, no savepoint/FK cleanup needed.
        if !self.has_stmt_transaction {
            return Ok(());
        }
        self.has_stmt_transaction = false;

        // The change log was empty when this write statement started (see
        // `Program::maintain_views_for_kept_changes`), so everything in it now
        // was captured by this statement. Rolling the statement back therefore
        // discards the whole log, together with the btree writes it mirrors.
        if ends_write_statement
            && end_statement == EndStatement::RollbackSavepoint
            && !connection.transaction_changes.is_empty()
        {
            connection.transaction_changes.clear();
        }

        // Drain attached pagers upfront so we can clean them up regardless of path.
        let attached_pagers: Vec<Arc<Pager>> = self.attached_savepoint_pagers.drain(..).collect();
        let result = match end_statement {
            EndStatement::ReleaseSavepoint => {
                if let Some(mv_store) = connection.mv_store().as_ref() {
                    if let Some(tx_id) = connection.get_mv_tx_id() {
                        mv_store.release_savepoint(tx_id);
                    }
                    connection.for_each_attached_mv_tx(|db_id, tx_id| {
                        if let Some(attached_mv) = connection.mv_store_for_db(db_id) {
                            attached_mv.release_savepoint(tx_id);
                        }
                    });
                    for p in &attached_pagers {
                        p.release_savepoint()?;
                    }
                    Ok(())
                } else if self.uses_subjournal || !attached_pagers.is_empty() {
                    if self.uses_subjournal {
                        pager.release_savepoint()?;
                    }
                    for p in &attached_pagers {
                        p.release_savepoint()?;
                    }
                    Ok(())
                } else {
                    Ok(())
                }
            }
            EndStatement::RollbackSavepoint => {
                // Rollback pager/MVCC savepoint if one was opened.
                let pager_err = if let Some(mv_store) = connection.mv_store().as_ref() {
                    let mut err = None;
                    if let Some(tx_id) = connection.get_mv_tx_id() {
                        if let Err(e) = mv_store.rollback_first_savepoint(tx_id) {
                            err = Some(e);
                        }
                    }
                    connection.for_each_attached_mv_tx(|db_id, tx_id| {
                        if let Some(attached_mv) = connection.mv_store_for_db(db_id) {
                            if let Err(e) = attached_mv.rollback_first_savepoint(tx_id) {
                                if err.is_none() {
                                    err = Some(e);
                                }
                            }
                        }
                    });
                    for p in &attached_pagers {
                        if let Err(e) = p.rollback_to_newest_savepoint() {
                            if err.is_none() {
                                err = Some(e);
                            }
                        }
                    }
                    err
                } else if self.uses_subjournal {
                    match pager.rollback_to_newest_savepoint() {
                        Ok(_) => {
                            let mut err = None;
                            for p in &attached_pagers {
                                if let Err(e) = p.rollback_to_newest_savepoint() {
                                    err = Some(e);
                                    break;
                                }
                            }
                            err
                        }
                        Err(e) => Some(e),
                    }
                } else if !attached_pagers.is_empty() {
                    let mut err = None;
                    for p in &attached_pagers {
                        if let Err(e) = p.rollback_to_newest_savepoint() {
                            err = Some(e);
                        }
                    }
                    err
                } else {
                    None
                };

                // Always restore FK violation counters on statement rollback,
                // regardless of whether a pager savepoint was opened.
                // Mirrors SQLite's vdbeCloseStatement (vdbeaux.c:3243-3246).
                connection
                    .restore_deferred_fk_violations(self.fk_deferred_violations_when_stmt_started);

                match pager_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                }
            }
        };
        if self.uses_subjournal {
            pager.stop_use_subjournal();
            self.uses_subjournal = false;
        }
        for p in &attached_pagers {
            p.stop_use_subjournal();
        }
        result
    }

    /// Gets or creates a bloom filter for the given cursor ID.
    fn get_or_create_bloom_filter(&mut self, cursor_id: usize) -> &mut BloomFilter {
        self.bloom_filters
            .get_or_insert_with(Box::default)
            .entry(cursor_id)
            .or_default()
    }

    /// Gets an existing bloom filter for the given cursor ID.
    fn get_bloom_filter(&self, cursor_id: usize) -> Option<&BloomFilter> {
        self.bloom_filters.as_deref()?.get(&cursor_id)
    }

    /// Gets a mutable reference to an existing bloom filter for the given cursor ID.
    fn get_bloom_filter_mut(&mut self, cursor_id: usize) -> Option<&mut BloomFilter> {
        self.bloom_filters.as_deref_mut()?.get_mut(&cursor_id)
    }

    fn get_fk_immediate_violations_during_stmt(&self) -> isize {
        self.fk_violations.count()
    }

    fn immediate_foreign_key_error(&self) -> Option<LimboError> {
        self.fk_violations.pending_error()
    }

    /// Sets the statement's immediate FK violation state.
    pub(crate) fn set_fk_immediate_violations(&mut self, violations: StmtFkViolations) {
        self.fk_violations = violations;
    }

    /// Resets the statement's immediate FK violation state to empty.
    fn clear_fk_immediate_violations(&mut self) {
        self.fk_violations.clear();
    }

    /// Keeps the RESTRICT violation that `FkRestrict` found in place of the
    /// kept one, if PostgreSQL checks it first (see
    /// [StmtFkViolations::record_restrict]). The end of the statement reports
    /// it (see [StmtFkViolations::pending_error]).
    fn record_fk_restrict(&mut self, error: LimboError) {
        self.fk_violations
            .record_restrict(error, self.subprogram_depth);
    }

    /// Whether PostgreSQL checks the kept RESTRICT violation before one that
    /// this program finds now and before the FK actions that this program
    /// starts: the kept one comes from a program at the same or a smaller
    /// subprogram depth.
    fn kept_fk_restrict_comes_first(&self) -> bool {
        self.fk_violations
            .restrict_violation
            .as_ref()
            .is_some_and(|restrict| restrict.subprogram_depth <= self.subprogram_depth)
    }

    /// Takes the statement's immediate FK violation state, resetting it to empty.
    pub(crate) fn take_fk_immediate_violations(&mut self) -> StmtFkViolations {
        std::mem::take(&mut self.fk_violations)
    }

    /// Applies an immediate `FkCounter` count. For a violation that becomes
    /// the first open one and names its key, `build_error` builds its error.
    fn count_fk_immediate(
        &mut self,
        count: &FkCount,
        build_error: impl FnOnce(&ProgramState, &ConstraintInfo) -> LimboError,
    ) {
        match count {
            FkCount::Violation { info } => {
                // `build_error` reads the registers of this state, so the FK
                // state is out of it while the closure runs.
                let mut violations = std::mem::take(&mut self.fk_violations);
                violations.count_violation(|| info.as_deref().map(|info| build_error(self, info)));
                self.fk_violations = violations;
            }
            FkCount::PendingAction => self.fk_violations.count_pending_action(),
            FkCount::Repair => self.fk_violations.repair(),
        }
    }
}

/// Immediate foreign key violation state for a single statement.
///
/// Tracks the count of open violations (`FkCounter`), the earliest counted
/// violation error when it is known, and the `RESTRICT` violation that
/// `FkRestrict` keeps.
///
/// FIXME(pg-triggers): the state keeps one total count, not each open key.
/// After a repair while other counts stay open, it no longer knows which
/// violation is first, and the error has no key. PostgreSQL names the first
/// violation that is still open, for example the NO ACTION key of row 1 when
/// row 2 repairs its own CASCADE count and row 3 breaks a RESTRICT key. A
/// record of each open key would replace `OpenFkViolation::Unknown`.
#[derive(Clone, Default)]
pub(crate) struct StmtFkViolations {
    /// Net count of open immediate FK violations (and pending CASCADE,
    /// SET NULL, or SET DEFAULT action counts that have not yet run).
    count: isize,
    /// Earliest non-action violation among the currently open counts.
    open_violation: OpenFkViolation,
    /// RESTRICT violation that `FkRestrict` kept, the one that PostgreSQL
    /// checks first (see [Self::record_restrict]).
    /// Boxed, as the error of [OpenFkViolation::First], because few
    /// statements have one.
    restrict_violation: Option<Box<PendingFkRestrictViolation>>,
}

#[derive(Clone, Default)]
enum OpenFkViolation {
    /// No non-action violation has been counted since `count` was last zero.
    #[default]
    None,
    /// The first non-action violation since `count` was last zero, with no
    /// decrement since to make its identity uncertain.
    First(Box<LimboError>),
    /// A non-action violation was counted while `count` remained positive,
    /// but its exact key is unknown (another count was already open, or a
    /// decrement made it uncertain which violation remains open).
    Unknown,
}

#[derive(Clone)]
struct PendingFkRestrictViolation {
    error: LimboError,
    /// True if a non-action violation was already open when this RESTRICT
    /// fired and `count` has not returned to zero since.
    preceded_by_violation: bool,
    /// Subprogram depth of the program that kept the violation.
    subprogram_depth: usize,
}

impl StmtFkViolations {
    fn count(&self) -> isize {
        self.count
    }

    fn clear(&mut self) {
        self.count = 0;
        self.open_violation = OpenFkViolation::None;
        self.restrict_violation = None;
    }

    /// Counts a violation. When no count is open, it is the first open
    /// violation, and `first_error` builds the error that names it.
    fn count_violation(&mut self, first_error: impl FnOnce() -> Option<LimboError>) {
        if self.count == 0 {
            self.open_violation = match first_error() {
                Some(err) => OpenFkViolation::First(Box::new(err)),
                None => OpenFkViolation::Unknown,
            };
        } else if matches!(self.open_violation, OpenFkViolation::None) {
            self.open_violation = OpenFkViolation::Unknown;
        }
        self.count += 1;
    }

    /// Counts a child row that the action of its key changes later in the
    /// statement.
    fn count_pending_action(&mut self) {
        self.count += 1;
    }

    /// Takes back one count.
    fn repair(&mut self) {
        assert!(
            self.count > 0,
            "an FK repair runs only after FkIfZero found the statement counter open"
        );
        self.count -= 1;

        if self.count == 0 {
            self.open_violation = OpenFkViolation::None;
            if let Some(restrict) = &mut self.restrict_violation {
                restrict.preceded_by_violation = false;
            }
        } else if matches!(self.open_violation, OpenFkViolation::First(_)) {
            // The counter is a total, so a decrement may repair the violation
            // whose info is kept. Report no key rather than one that a later
            // row added.
            self.open_violation = OpenFkViolation::Unknown;
        }
    }

    /// Keeps the RESTRICT violation that a program at `subprogram_depth`
    /// found. PostgreSQL puts the RESTRICT checks of the rows that an FK
    /// action changes at the end of its trigger queue, so it checks a
    /// violation of a smaller depth first, and the first one of the same
    /// depth. The caller does not call this when the kept violation comes
    /// first.
    fn record_restrict(&mut self, error: LimboError, subprogram_depth: usize) {
        assert!(
            self.restrict_violation
                .as_ref()
                .is_none_or(|restrict| restrict.subprogram_depth > subprogram_depth),
            "FkRestrict replaces only a RESTRICT violation of a larger depth"
        );
        self.restrict_violation = Some(Box::new(PendingFkRestrictViolation {
            error,
            preceded_by_violation: !matches!(self.open_violation, OpenFkViolation::None),
            subprogram_depth,
        }));
    }

    fn pending_error(&self) -> Option<LimboError> {
        let has_open_count = self.count > 0;
        match (has_open_count, &self.restrict_violation) {
            (false, None) => None,
            (false, Some(restrict)) => Some(restrict.error.clone()),
            (true, Some(restrict)) if !restrict.preceded_by_violation => {
                Some(restrict.error.clone())
            }
            (true, _) => Some(match &self.open_violation {
                OpenFkViolation::First(err) => LimboError::clone(err),
                OpenFkViolation::None | OpenFkViolation::Unknown => {
                    LimboError::ForeignKeyConstraint("FOREIGN KEY constraint failed".to_string())
                }
            }),
        }
    }
}

/// The counts of a [ProgramState] that are not yet in its metrics (see
/// [ProgramState::sync_step_counts]).
#[derive(Clone, Copy)]
struct PendingCounts {
    /// Instructions dispatched.
    dispatched: u64,
    /// The dispatched instructions that did not finish.
    unfinished: u64,
}

impl PendingCounts {
    fn add_to(self, metrics: &mut StatementMetrics) {
        metrics.vm_steps = metrics.vm_steps.wrapping_add(self.dispatched);
        metrics.insn_executed = metrics
            .insn_executed
            .wrapping_add(self.dispatched.wrapping_sub(self.unfinished));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Action to take at the end of a statement subtransaction.
enum EndStatement {
    /// Release (commit) the savepoint -- effectively removing the savepoint as it is no longer needed for undo purposes.
    ReleaseSavepoint,
    /// Rollback (abort) to the newest savepoint: read pages from the subjournal and restore them to the page cache.
    /// This is used to undo the changes made by the statement.
    RollbackSavepoint,
}

impl Register {
    #[inline]
    pub fn get_value(&self) -> &Value {
        match self {
            Register::Value(v) => v,
            _ => self.get_value_of_other(),
        }
    }

    /// The value of a register that holds no plain value: a record reads as
    /// its blob, anything else is a bug. Kept out of line so that
    /// `get_value` inlines as a tag check.
    #[cold]
    #[inline(never)]
    fn get_value_of_other(&self) -> &Value {
        match self {
            Register::Record(r) => {
                turso_assert!(!r.is_invalidated());
                r.as_blob_value()
            }
            _ => panic!("register holds unexpected value: {self:?}"),
        }
    }
}

#[macro_export]
macro_rules! must_be_btree_cursor {
    ($cursor_id:expr, $cursor_ref:expr, $state:expr, $insn_name:expr) => {{
        let (_, cursor_type) = $cursor_ref.get($cursor_id).unwrap();
        if matches!(
            cursor_type,
            CursorType::BTreeTable(_)
                | CursorType::BTreeIndex(_)
                | CursorType::MaterializedView(_, _)
        ) {
            $crate::get_cursor!($state, $cursor_id)
        } else {
            panic!("{} on unexpected cursor", $insn_name)
        }
    }};
}

/// Macro is necessary to help the borrow checker see we are only accessing state.cursor field
/// and nothing else
#[macro_export]
macro_rules! get_cursor {
    ($state:expr, $cursor_id:expr) => {
        $state
            .cursors
            .get_mut($cursor_id)
            .unwrap_or_else(|| panic!("cursor id {} out of bounds", $cursor_id))
            .as_mut()
            .unwrap_or_else(|| panic!("cursor id {} is None", $cursor_id))
    };
}

/// Tracks the state of explain mode execution, including which subprograms need to be processed.
#[derive(Default)]
struct ExplainState {
    /// Subprograms queued for explain output, processed after the parent program finishes.
    pending: std::collections::VecDeque<Arc<PreparedProgram>>,
    /// Prepared subprograms that have already been queued for explain output.
    ///
    /// Recursive foreign-key action programs can contain a `Program` instruction
    /// that calls the same prepared program again. Without this set, EXPLAIN
    /// keeps printing the same subprogram forever.
    queued_subprograms: std::collections::HashSet<usize>,
    /// The subprogram currently being explained, if any.
    current: Option<Arc<PreparedProgram>>,
}

impl ExplainState {
    /// Queue a subprogram for EXPLAIN output if this statement has not queued it before.
    fn queue_subprogram_once(&mut self, subprogram: Arc<PreparedProgram>) {
        let subprogram_id = Arc::as_ptr(&subprogram) as usize;
        if self.queued_subprograms.insert(subprogram_id) {
            self.pending.push_back(subprogram);
        }
    }

    fn clear(&mut self) {
        // optimization to skip the drop glue
        if self.pending.is_empty() && self.queued_subprograms.is_empty() && self.current.is_none() {
            return;
        }
        *self = Self::default();
    }
}

#[derive(Debug, Clone)]
pub struct PreparedProgram {
    pub(crate) max_registers: usize,
    pub insns: Vec<Insn>,
    pub cursor_ref: Vec<(Option<CursorKey>, CursorType)>,
    pub(crate) explain: ExplainInfo,
    pub parameters: crate::parameters::Parameters,
    pub(crate) change_cnt_on: bool,
    /// Flag that detect if the sqlite statement will directly manipulate the database file.\
    /// mirrors: <https://sqlite.org/c3ref/stmt_readonly.html>.
    readonly: bool,
    /// Whether the program reads or writes a database file, like SQLite's
    /// `Vdbe.bIsReader`.
    pub(crate) reads_database_file: bool,
    pub(crate) result_columns: Vec<ResultSetColumn>,
    /// What `Statement::get_column_type_info` reports for each result column.
    /// None when no types were worked out for the statement.
    pub(crate) result_column_types: Option<Vec<Option<crate::statement::ColumnTypeInfo>>>,
    pub(crate) table_references: TableReferences,
    pub sql: String,
    /// The statement is ANALYZE, so its completion refreshes the in-memory
    /// planner statistics. Decided once here instead of by scanning the SQL
    /// text on every completion.
    pub(crate) refreshes_analyze_stats: bool,
    /// Whether the statement needs to be wrapped in a statement subtransaction
    /// when run as part of an interactive (non-autocommit) transaction.
    /// See `crate::vdbe::builder::ProgramBuilder::is_multi_write` and [crate::vdbe::builder::ProgramBuilder::may_abort] for more details.
    pub needs_stmt_subtransactions: CopiedAtomicBool,
    /// Whether the statement may write more than one row; see
    /// `crate::vdbe::builder::ProgramBuilder::is_multi_write`.
    is_multi_write: bool,
    /// Whether the errors of the statement's constraints leave out the
    /// values of the row or key that broke them; see
    /// `crate::vdbe::builder::ProgramBuilderFlags::hides_constraint_values`.
    hides_constraint_values: bool,
    /// Whether the statement checks constraints against the rows that a table
    /// already has. See
    /// `crate::vdbe::builder::ProgramBuilderFlags::checks_existing_rows`.
    checks_existing_rows: bool,
    /// If this Program is a trigger subprogram, a ref to the trigger is stored here.
    pub(crate) trigger: Option<Arc<Trigger>>,
    /// Whether this program is a subprogram (trigger or FK action) that runs within a parent statement.
    is_subprogram: bool,
    /// Whether the schema this program was translated against has any
    /// materialized views. Lets `op_insert`/`op_delete` skip change-log
    /// routing entirely for ordinary databases. A schema change always bumps
    /// the schema cookie, which forces this program to be reprepared (see
    /// `CheckSchemaCookie` in `core/vdbe/execute.rs`) before it can observe a
    /// materialized view that didn't exist when it was built, so the flag
    /// can't go stale while this program is running.
    has_materialized_views: bool,
    pub(crate) prepare_context: PrepareContext,
    /// The custom collations of the connection that prepared the program. The
    /// program keeps them alive because its `CollationSeq::Custom` values
    /// call their callbacks.
    pub custom_collations: Vec<Arc<crate::function::ExternalCollation>>,
    /// Set of attached database indices that need write transactions.
    pub(crate) write_databases: BitSet,
    /// Set of attached database indices that need read transactions.
    pub(crate) read_databases: BitSet,
    /// Whether the program frees a b-tree (`Insn::Destroy`) or the storage of an
    /// index method (`Insn::IndexMethodDestroy`), as DROP TABLE and DROP INDEX do.
    destroys_btree: bool,
    /// When the statement and its transaction started, read while this program was compiled.
    /// `'now'::timestamptz` became this time. None when no constant used it.
    pub(crate) statement_times_at_compile: Option<crate::dialect::StatementTimes>,
}

/// An [AtomicBool] that a clone copies. [PreparedProgram] derives `Clone`,
/// which an `AtomicBool` does not implement. Thus the flag of each program
/// does not need an `Arc` and its allocation.
#[derive(Debug)]
pub struct CopiedAtomicBool(AtomicBool);

impl CopiedAtomicBool {
    pub(crate) fn new(value: bool) -> Self {
        Self(AtomicBool::new(value))
    }
}

impl Clone for CopiedAtomicBool {
    fn clone(&self) -> Self {
        Self::new(self.0.load(Ordering::Relaxed))
    }
}

impl Deref for CopiedAtomicBool {
    type Target = AtomicBool;

    fn deref(&self) -> &AtomicBool {
        &self.0
    }
}

#[derive(Clone)]
pub struct Program {
    pub(crate) prepared: Arc<PreparedProgram>,
}

/// Captures connection settings at statement preparation time for cache invalidation.
///
/// This struct is used to detect when a cached prepared statement needs to be recompiled
/// because relevant connection settings have changed. When `matches_connection()` returns
/// false, the statement will be automatically reprepared before execution.
///
/// # Adding New Fields
///
/// A new boolean setting of `Connection` that affects statement compilation is a
/// `CompiledFlag`, because its setter increments the generation. A setting of
/// another type must call `bump_prepare_context_generation()` in its setter, so
/// that prepared statements know they need to be reprepared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareContext {
    /// Identity check: the prepared statement must belong to the same database.
    database_ptr: usize,
    /// Generation counter snapshot taken at prepare time. Compared against the
    /// connection's current generation to detect setting changes (pragmas,
    /// attach/detach, extension registration, etc.) without rebuilding the full
    /// context on every step.
    generation: u64,
}

impl PrepareContext {
    fn from_connection(connection: &Connection) -> Self {
        Self {
            database_ptr: connection.database_ptr(),
            generation: connection.prepare_context_generation(),
        }
    }

    #[inline]
    pub(crate) fn matches_connection(&self, connection: &Connection) -> bool {
        self.database_ptr == connection.database_ptr()
            && self.generation == connection.prepare_context_generation()
    }
}

impl PreparedProgram {
    pub fn is_compatible_with(&self, connection: &Connection) -> bool {
        self.prepare_context.matches_connection(connection)
    }

    #[inline]
    pub const fn is_readonly(&self) -> bool {
        self.readonly
    }
}

/// Whether [`Program::abort_with_policy`] derives the rollback behavior from
/// the error or unconditionally rolls back the whole transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AbortPolicy {
    FromError,
    ForceRollback,
}

impl Program {
    #[inline]
    pub fn prepared(&self) -> &Arc<PreparedProgram> {
        &self.prepared
    }

    pub fn from_prepared(prepared: Arc<PreparedProgram>) -> Self {
        Self { prepared }
    }

    #[inline]
    pub fn is_readonly(&self) -> bool {
        self.prepared().is_readonly()
    }
}

impl Program {
    // `prev_steps` is the vm_steps value at the previous consultation, so the
    // progress handler sees every crossed multiple of its interval.
    #[inline]
    fn maybe_request_interrupt<I>(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        io: &I,
        prev_steps: u64,
    ) -> bool
    where
        I: crate::IO + ?Sized,
    {
        // Once Halt has started finishing the statement, its outcome is
        // decided; an interrupt (or deadline, or progress handler) must not
        // preempt the remaining resumable finalization work. A request that
        // arrived before Halt began still interrupts as usual.
        if state.halt_in_progress && !state.is_interrupted() {
            return false;
        }
        let connection_interrupt = connection.is_interrupted();
        let hit_query_deadline = state
            .query_deadline
            .is_some_and(|deadline| io.current_time_monotonic() >= deadline);
        let progress_interrupt =
            connection.should_interrupt_for_progress(prev_steps, state.metrics.vm_steps);
        if connection_interrupt || hit_query_deadline || progress_interrupt {
            state.interrupt();
        }
        state.is_interrupted()
    }

    #[turso_macros::trace_stack]
    #[inline(always)]
    pub fn step(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        query_mode: QueryMode,
        waker: Option<&Waker>,
    ) -> Result<StepResult, Box<LimboError>> {
        if let QueryMode::Normal = query_mode {
            return self.normal_step(state, connection, pager, waker).into();
        }
        state.execution_state = ProgramExecutionState::Running;
        let result = self.explain_step_for_mode(state, connection, pager, query_mode);
        match &result {
            Ok(StepResult::Done) => {
                state.execution_state = ProgramExecutionState::Done;
            }
            Ok(StepResult::Interrupt) => {
                state.execution_state = ProgramExecutionState::Interrupted;
            }
            Err(_) => {
                state.execution_state = ProgramExecutionState::Failed;
            }
            _ => {}
        }
        result
    }

    #[inline(never)]
    fn explain_step_for_mode(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        query_mode: QueryMode,
    ) -> Result<StepResult, Box<LimboError>> {
        // The explain steps read and add to `metrics.vm_steps` directly.
        state.sync_step_counts();
        match query_mode {
            QueryMode::Normal => unreachable!("normal queries do not step through explain"),
            QueryMode::Explain => self.explain_step(state, connection, pager),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Text,
            } => self.explain_query_plan_step(state, connection, pager),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Json,
            } => self.explain_query_plan_json_step(state, connection, pager),
        }
    }

    fn explain_step(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Result<StepResult, Box<LimboError>> {
        turso_debug_assert!(state.column_count() == EXPLAIN_COLUMNS.len());
        if connection.is_closed() {
            let tx_state = connection.get_tx_state();
            if let TransactionState::Write { .. } = tx_state {
                pager.rollback_tx(connection);
            }
            return Err(LimboError::InternalError("Connection closed".to_string()).into());
        }

        if self.maybe_request_interrupt(
            state,
            connection,
            pager.io.as_ref(),
            state.metrics.vm_steps.saturating_sub(1),
        ) {
            return Ok(StepResult::Interrupt);
        }

        state.metrics.vm_steps = state.metrics.vm_steps.wrapping_add(1);

        let mut explain_state = state.explain_state.write();
        let explain_state = explain_state.get_or_insert_with(Box::default);

        // Advance to the next subprogram if the current one is finished
        loop {
            if let Some(ref current) = explain_state.current {
                if (state.pc as usize) < current.insns.len() {
                    break;
                }
            } else if (state.pc as usize) < self.insns.len() {
                break;
            }
            // Current program is done, pop next subprogram from queue
            if let Some(next) = explain_state.pending.pop_front() {
                explain_state.current = Some(next);
                state.pc = 0;
            } else {
                explain_state.current = None;
                return Ok(StepResult::Done);
            }
        }

        let pc = state.pc as usize;

        // Explain the current instruction from the active program.
        // We collect subprograms separately to avoid borrow conflicts with explain_state.
        let (row, subprogram) = if let Some(ref current) = explain_state.current {
            let insn = &current.insns[pc];
            let sub = if let Insn::Program {
                program: subprogram,
                ..
            } = insn
            {
                Some(subprogram.prepared_program()?)
            } else {
                None
            };
            let comment = current.explain.comment_at(state.pc);
            (insn_to_row_with_comment(current, insn, comment), sub)
        } else {
            let insn = &self.insns[pc];
            let sub = if let Insn::Program {
                program: subprogram,
                ..
            } = insn
            {
                Some(subprogram.prepared_program()?)
            } else {
                None
            };
            let comment = self.explain.comment_at(state.pc);
            (insn_to_row_with_comment(self, insn, comment), sub)
        };
        if let Some(sub) = subprogram {
            explain_state.queue_subprogram_once(sub);
        }
        let (opcode, p1, p2, p3, p4, p5, comment) = row;

        state.registers.set_int(0, state.pc as i64);
        state.registers.set_value(1, Value::from_text(opcode));
        state.registers.set_int(2, p1);
        state.registers.set_int(3, p2);
        state.registers.set_int(4, p3);
        state.registers.set_value(5, p4);
        state.registers.set_int(6, p5);
        state.registers.set_value(7, Value::from_text(comment));
        state.result_row = Some(Row {
            values: &state.registers[0] as *const Register,
            count: EXPLAIN_COLUMNS.len(),
        });
        state.pc += 1;
        Ok(StepResult::Row)
    }

    fn explain_query_plan_step(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Result<StepResult, Box<LimboError>> {
        turso_debug_assert!(state.column_count() == EXPLAIN_QUERY_PLAN_COLUMNS.len());
        loop {
            if connection.is_closed() {
                // Connection is closed for whatever reason, rollback the transaction.
                let state = connection.get_tx_state();
                if let TransactionState::Write { .. } = state {
                    pager.rollback_tx(connection);
                }
                return Err(LimboError::InternalError("Connection closed".to_string()).into());
            }

            if self.maybe_request_interrupt(
                state,
                connection,
                pager.io.as_ref(),
                state.metrics.vm_steps.saturating_sub(1),
            ) {
                return Ok(StepResult::Interrupt);
            }

            // FIXME: do we need this?
            state.metrics.vm_steps = state.metrics.vm_steps.wrapping_add(1);

            if state.pc as usize >= self.insns.len() {
                return Ok(StepResult::Done);
            }

            let Insn::Explain { p1, p2, detail } = &self.insns[state.pc as usize] else {
                state.pc += 1;
                continue;
            };

            state.registers.set_int(0, *p1 as i64);
            *state.registers.write(1) =
                Register::Value(Value::from_i64(p2.as_ref().map(|p| *p).unwrap_or(0) as i64));
            state.registers.set_int(2, 0);
            state
                .registers
                .set_value(3, Value::from_text(detail.to_string()));
            state.result_row = Some(Row {
                values: &state.registers[0] as *const Register,
                count: EXPLAIN_QUERY_PLAN_COLUMNS.len(),
            });
            state.pc += 1;
            return Ok(StepResult::Row);
        }
    }

    /// Step function of `EXPLAIN QUERY PLAN FORMAT=JSON`: emit the whole plan
    /// as a single row holding one JSON document, then finish.
    fn explain_query_plan_json_step(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Result<StepResult, Box<LimboError>> {
        turso_debug_assert!(state.column_count() == EXPLAIN_QUERY_PLAN_JSON_COLUMNS.len());
        if connection.is_closed() {
            // Connection is closed for whatever reason, rollback the transaction.
            let tx_state = connection.get_tx_state();
            if let TransactionState::Write { .. } = tx_state {
                pager.rollback_tx(connection);
            }
            return Err(LimboError::InternalError("Connection closed".to_string()).into());
        }
        if self.maybe_request_interrupt(
            state,
            connection,
            pager.io.as_ref(),
            state.metrics.vm_steps.saturating_sub(1),
        ) {
            return Ok(StepResult::Interrupt);
        }
        // The single row has already been returned when pc is non-zero.
        if state.pc != 0 {
            return Ok(StepResult::Done);
        }
        state.registers.set_value(
            0,
            Value::from_text(crate::translate::eqp::program_plan_json(self)),
        );
        state.result_row = Some(Row {
            values: &state.registers[0] as *const Register,
            count: EXPLAIN_QUERY_PLAN_JSON_COLUMNS.len(),
        });
        state.pc = 1;
        Ok(StepResult::Row)
    }

    /// `PRAGMA vdbe_trace`: prints the registers the previous opcode changed
    /// and the opcode about to run.
    #[inline(never)]
    fn trace_registers(&self, state: &mut ProgramState, insn: &Insn, vdbe_trace: bool) {
        if !vdbe_trace {
            return;
        }
        let snapshots: Box<[_]> = state
            .registers
            .iter()
            .map(|register| format!("{register:?}"))
            .collect();
        // Diff registers from PREVIOUS opcode
        // The last opcode (Halt) won't have its diff printed, but Halt
        // doesn't write to any registers
        if let Some(old) = state.pre_op_registers.take() {
            for (i, (old_reg, new_reg)) in old.iter().zip(snapshots.iter()).enumerate() {
                if old_reg != new_reg {
                    match &state.registers[i] {
                        Register::Value(v) => eprintln!("R[{i}] = {v}"),
                        Register::Aggregate(_) => eprintln!("R[{i}] = <aggregate>"),
                        Register::Record(_) => eprintln!("R[{i}] = <record>"),
                    }
                }
            }
        }

        // Print CURRENT opcode
        if matches!(insn, Insn::Init { .. }) {
            eprintln!("VDBE Trace:");
        }
        eprintln!(
            "{}",
            explain::insn_to_str(
                self,
                state.pc,
                insn,
                String::new(),
                self.explain.comment_at(state.pc)
            )
        );
        // Snapshot for next iteration
        state.pre_op_registers = Some(snapshots);
    }

    /// Step in [QueryMode::Normal]
    #[inline(always)]
    pub(crate) fn normal_step(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        waker: Option<&Waker>,
    ) -> ProgramStep {
        // An interrupt requested between two steps stays pending until the
        // next instruction checks it.
        if !state.is_interrupted() {
            state.execution_state = ProgramExecutionState::Running;
        }
        let enable_tracing = tracing::enabled!(tracing::Level::TRACE);
        let vdbe_trace = connection.get_vdbe_trace();
        let result = if enable_tracing || vdbe_trace {
            dispatch_loop_traced(
                self,
                state,
                connection,
                pager,
                waker,
                enable_tracing,
                vdbe_trace,
            )
        } else {
            dispatch_loop::<false>(self, state, connection, pager, waker, false, false)
        };
        match &result {
            ProgramStep::Row => {}
            ProgramStep::Done => {
                crate::native_ext::close_cursors(&mut state.cursors);
                state.execution_state = ProgramExecutionState::Done;
                // The metrics of a statement are read when it is done (see
                // Statement::step), so they are synced one time here, and
                // not for each row.
                state.sync_step_counts();
            }
            ProgramStep::Interrupt => {
                state.execution_state = ProgramExecutionState::Interrupted;
            }
            ProgramStep::Error(_) => {
                state.execution_state = ProgramExecutionState::Failed;
            }
            _ => {}
        }
        if !matches!(result, ProgramStep::IO | ProgramStep::Yield) {
            state.current_time = None;
        }
        return result;

        #[inline(never)]
        fn dispatch_loop_traced(
            program: &Program,
            state: &mut ProgramState,
            connection: &Arc<Connection>,
            pager: &Arc<Pager>,
            waker: Option<&Waker>,
            enable_tracing: bool,
            vdbe_trace: bool,
        ) -> ProgramStep {
            dispatch_loop::<true>(
                program,
                state,
                connection,
                pager,
                waker,
                enable_tracing,
                vdbe_trace,
            )
        }

        #[inline(always)]
        fn dispatch_loop<const TRACE: bool>(
            program: &Program,
            state: &mut ProgramState,
            connection: &Arc<Connection>,
            pager: &Arc<Pager>,
            waker: Option<&Waker>,
            enable_tracing: bool,
            vdbe_trace: bool,
        ) -> ProgramStep {
            // Reborrow the instruction list once: reloading it through `program`
            // every iteration defeats LLVM's hoisting because the opcode call
            // below is opaque to it.
            let insns = program.insns.as_slice();
            // Invalidate the previous result row once per step call: rows are only
            // handed out between step calls, and ResultRow returns immediately
            // after setting a fresh one.
            let _ = state.result_row.take();
            // The outer loop runs once per step call and is re-entered only when an
            // instruction completed its IO inline; the inner loop dispatches
            // instructions without re-inspecting the completion slot every time.
            'io_check: loop {
                if state.io_completions.is_some() {
                    if let Some(result) = program.finish_pending_io(state, connection, pager, waker)
                    {
                        return result;
                    }
                }
                if state.pending_fail_error.is_some() {
                    match program.finish_pending_fail(state, connection, pager, waker) {
                        Some(result) => return result,
                        None => continue 'io_check,
                    }
                }
                loop {
                    // This step of the countdown also counts the instruction
                    // as a VM step (see ProgramState::sync_step_counts).
                    state.check_countdown = state.check_countdown.wrapping_sub(1);
                    if state.check_countdown == 0 {
                        if let Some(result) = program.periodic_checks(state, connection, pager) {
                            return result;
                        }
                        // periodic_checks reloaded the countdown and synced
                        // the metrics without this instruction, which runs
                        // now without a countdown step of its own.
                        state.countdown_synced = state.countdown_synced.wrapping_add(1);
                    }

                    let insn = &insns[state.pc as usize];
                    if TRACE {
                        program.trace_step(state, insn, enable_tracing, vdbe_trace);
                    }

                    // The opcodes that run once per row of a scan are matched here
                    // so LLVM inlines them into the loop, and each one tests its
                    // own result right after its body, where the result is a
                    // constant: tested after a shared merge point, the constant
                    // reaches the compare through a phi and stays a runtime test.
                    // Every other opcode goes through the function table.
                    // A finished instruction needs no metrics write: the
                    // countdown step counted it.
                    macro_rules! step_inline {
                        ($op:path) => {
                            match $op(program, state, insn, connection, pager) {
                                Ok(InsnFunctionStepResult::Step) => continue,
                                Ok(InsnFunctionStepResult::Row) => return ProgramStep::Row,
                                other => other,
                            }
                        };
                    }
                    let result = match insn {
                        Insn::Next { .. } => step_inline!(execute::op_next),
                        Insn::ResultRow { .. } => step_inline!(execute::op_result_row),
                        Insn::Column { .. } => step_inline!(execute::op_column),
                        Insn::ColumnRange { .. } => step_inline!(execute::op_column_range),
                        Insn::RowId { .. } => step_inline!(execute::op_row_id),
                        Insn::Prev { .. } => step_inline!(execute::op_prev),
                        Insn::Eq { .. } => step_inline!(execute::op_eq),
                        Insn::Ne { .. } => step_inline!(execute::op_ne),
                        Insn::Lt { .. } => step_inline!(execute::op_lt),
                        Insn::Le { .. } => step_inline!(execute::op_le),
                        Insn::Gt { .. } => step_inline!(execute::op_gt),
                        Insn::Ge { .. } => step_inline!(execute::op_ge),
                        Insn::If { .. } => step_inline!(execute::op_if),
                        Insn::IfNot { .. } => step_inline!(execute::op_if_not),
                        Insn::Goto { .. } => step_inline!(execute::op_goto),
                        Insn::Gosub { .. } => step_inline!(execute::op_gosub),
                        Insn::Return { .. } => step_inline!(execute::op_return),
                        Insn::Integer { .. } => step_inline!(execute::op_integer),
                        _ => insn.to_function()(program, state, insn, connection, pager),
                    };
                    // The two outcomes of every row are tested here, one compare
                    // each; the rest settles out of line.
                    if let Ok(InsnFunctionStepResult::Step) = result {
                        // Instruction completed, moving to next
                        continue;
                    }
                    if let Ok(InsnFunctionStepResult::Row) = result {
                        // Instruction completed (ResultRow already incremented PC)
                        return ProgramStep::Row;
                    }
                    match dispatch_cold(program, state, connection, pager, waker, result) {
                        Some(result) => return result,
                        None => continue 'io_check,
                    }
                }
            }

            #[inline(never)]
            fn dispatch_cold(
                program: &Program,
                state: &mut ProgramState,
                connection: &Arc<Connection>,
                pager: &Arc<Pager>,
                waker: Option<&Waker>,
                result: execute::InsnResult,
            ) -> Option<ProgramStep> {
                match result {
                    Ok(InsnFunctionStepResult::Done) => {
                        // Instruction completed execution
                        state.auto_txn_cleanup = TxnCleanup::None;
                        Some(ProgramStep::Done)
                    }
                    Ok(InsnFunctionStepResult::IO) => {
                        // The instruction runs again when its IO is done.
                        state.unfinished_dispatches += 1;
                        let io = state.take_suspended_io();
                        program.park_on_io(state, io, waker)
                    }
                    Ok(InsnFunctionStepResult::Interrupt) => {
                        state.unfinished_dispatches += 1;
                        state.interrupt();
                        program.interrupted_during_step(state, connection, pager)
                    }
                    Err(boxed_err) => {
                        state.unfinished_dispatches += 1;
                        program.fail_step(state, connection, pager, *boxed_err)
                    }
                    Ok(InsnFunctionStepResult::Step) | Ok(InsnFunctionStepResult::Row) => {
                        unreachable!("the dispatch loop settles steps and rows itself")
                    }
                }
            }
        }
    }

    /// The IO an instruction waited for, seen at the top of the dispatch
    /// loop: still pending, failed, or finished. None means the loop goes
    /// on with the instruction that waited.
    #[inline(never)]
    fn finish_pending_io(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        waker: Option<&Waker>,
    ) -> Option<ProgramStep> {
        let io = state
            .io_completions
            .as_ref()
            .expect("the caller checked the completion slot");
        if !io.finished() {
            io.set_waker(waker);
            return Some(ProgramStep::IO);
        }
        if let Some(err) = io.get_error() {
            if pager.is_checkpointing() {
                // Wrap IO errors that occurred during checkpointing in CheckpointFailed error,
                // so that abort() knows not to try to rollback the transaction, because the transaction
                // is already durable in the WAL and hence committed.
                // This also lets the simulator know that it should shadow the results of the query because
                // the write itself succeeded.
                let checkpoint_err = LimboError::CheckpointFailed(err.to_string());
                tracing::error!("Checkpoint failed: {checkpoint_err}");
                if let Err(abort_err) =
                    self.abort(connection, pager, Some(&checkpoint_err), state, true)
                {
                    tracing::error!(
                        "Abort also failed during checkpoint error handling: {abort_err}"
                    );
                }
                pager.cleanup_after_checkpoint_failure();
                return Some(ProgramStep::Error(checkpoint_err.into()));
            }
            let err = err.into();
            if let Err(abort_err) = self.abort(connection, pager, Some(&err), state, true) {
                tracing::error!("Abort failed during error handling: {abort_err}");
            }
            return Some(ProgramStep::Error(err.into()));
        }
        state.io_completions = None;
        None
    }

    /// A FAIL-mode error (ON CONFLICT FAIL, or RAISE(FAIL) in a trigger)
    /// ended the statement before the normal Halt completion. FAIL keeps
    /// changes made by earlier rows, so they must reach the materialized
    /// views and their index-method writes must finish before the statement
    /// savepoint is released. In autocommit mode the transaction then
    /// commits them. Every step can wait for IO. The loop then calls this
    /// function again, and the steps that are done do nothing the second
    /// time. None means the IO finished inline and the loop starts over.
    /// A foreign key violation replaces the FAIL error and keeps nothing.
    #[cold]
    #[inline(never)]
    fn finish_pending_fail(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        waker: Option<&Waker>,
    ) -> Option<ProgramStep> {
        let fail_error = state
            .pending_fail_error
            .take()
            .expect("the caller checked the pending error");
        // While the commit waits for IO, `commit_state` is not `Ready`, so
        // this is true again when the loop calls this function again.
        let can_autocommit_now = state.can_autocommit_now(connection, true);
        // FAIL does not apply to foreign key violations. As in SQLite
        // (sqlite3VdbeHalt), a statement that leaves an immediate violation,
        // or an autocommit statement that leaves a deferred violation, fails
        // with the foreign key error, and its changes roll back as for ABORT.
        if connection.foreign_keys_enabled() {
            let fk_error = if let Some(err) = state.immediate_foreign_key_error() {
                Some(err)
            } else if can_autocommit_now && connection.deferred_fk_violations().total() > 0 {
                Some(LimboError::ForeignKeyConstraint(
                    "FOREIGN KEY constraint failed".to_string(),
                ))
            } else {
                None
            };
            if let Some(fk_error) = fk_error {
                return self.fail_step(state, connection, pager, fk_error);
            }
        }
        let prepared = match self.maintain_views_for_kept_changes(state, connection, pager) {
            Ok(IOResult::Done(())) => execute::index_method_stage_statement_all(state),
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Err(err) => Err(Box::new(err)),
        };
        match prepared {
            Ok(IOResult::Done(())) => {}
            Ok(IOResult::IO(io)) => {
                state.pending_fail_error = Some(fail_error);
                return self.park_on_io(state, io, waker);
            }
            Err(prepare_error) => {
                // FAIL may keep earlier base-table rows only when every
                // dependent materialized view was maintained and every
                // matching index-method write was staged successfully.
                // Once either fails, committing those rows would leave the
                // table out of sync with its views or indexes. A FAIL
                // statement usually has no statement journal to undo just
                // its own rows, so roll back the whole transaction while
                // returning the real preparation error to the caller.
                if let Err(abort_err) = self.abort_with_policy(
                    connection,
                    pager,
                    Some(&prepare_error),
                    state,
                    true,
                    AbortPolicy::ForceRollback,
                ) {
                    tracing::error!(
                        "Abort also failed after FAIL index-method preparation: \
                         {abort_err}"
                    );
                }
                return Some(ProgramStep::Error(prepare_error));
            }
        }
        if can_autocommit_now {
            match self.commit_kept_changes(state, connection, pager) {
                Ok(IOResult::Done(())) => {}
                Ok(IOResult::IO(io)) => {
                    state.pending_fail_error = Some(fail_error);
                    return self.park_on_io(state, io, waker);
                }
                Err(commit_error) => {
                    // The same as when the commit of a Halt fails: a busy
                    // commit runs again on the next step, and any other
                    // error replaces the FAIL error and ends the statement.
                    let step = self.fail_step(state, connection, pager, *commit_error);
                    turso_assert!(step.is_some(), "a commit error is not a FAIL error");
                    if matches!(step, Some(ProgramStep::Busy)) {
                        state.pending_fail_error = Some(fail_error);
                    }
                    return step;
                }
            }
        }
        if let Err(abort_err) = self.abort(connection, pager, Some(&*fail_error), state, true) {
            tracing::error!("Abort failed after keeping the FAIL changes: {abort_err}");
        }
        Some(ProgramStep::Error(fail_error))
    }

    /// Commits the autocommit transaction of a statement that keeps its
    /// changes: a statement that succeeds (see `execute::halt`), or one that
    /// a FAIL error ends (see `finish_pending_fail`). Every step can wait
    /// for IO. The caller then calls this function again, and the steps that
    /// are done do nothing the second time.
    fn commit_kept_changes(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> IOResultOr<()> {
        execute::vtab_commit_all(connection)?;
        return_if_io!(execute::index_method_stage_statement_all(state));
        state.end_statement(connection, pager, EndStatement::ReleaseSavepoint)?;
        // Sequence backing-table compaction and sqlite_sequence sync are
        // emitted as straight-line bytecode inside the nextval / advance_past
        // / setval translators (`core/translate/sequence.rs`,
        // `core/translate/expr/functions.rs`). By the time we reach the
        // commit the backing tables are already single-row and
        // `sqlite_sequence` is already in sync, so the commit does not invoke
        // a sequence flush — keeping the commit within the vdbe async
        // contract.
        let mv_store = state.mv_store(connection).cloned();
        return_if_io!(self.commit_txn(connection, pager, state, mv_store.as_ref(), false));
        execute::index_method_on_transaction_committed_all(state, connection);
        // Apply deferred CDC state and reset CDC txn ID after successful commit
        if let Some(cdc_info) = state.pending_cdc_info.take() {
            connection.set_capture_data_changes_info(*cdc_info);
        }
        connection.set_cdc_transaction_id(-1);
        Ok(IOResult::Done(()))
    }

    #[inline(never)]
    fn periodic_checks(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Option<ProgramStep> {
        // The countdown step that reached zero is the one of the instruction
        // at pc, which has not run yet: the metrics that the checks read
        // leave it out, as the progress handler expects.
        state.countdown_synced = state.countdown_synced.wrapping_sub(1);
        state.sync_step_counts();
        let progress_ops = connection.progress_ops();
        state.check_interval = if progress_ops == 0 || progress_ops >= MAX_CHECK_INTERVAL {
            MAX_CHECK_INTERVAL
        } else {
            progress_ops
        };
        state.check_countdown = state.check_interval;
        state.countdown_synced = state.check_countdown;
        if connection.is_closed() {
            return Some(ProgramStep::Error(
                self.closed_during_step(connection, pager),
            ));
        }
        // With no interrupt requested, no deadline and no progress handler
        // there is nothing to look at; the full test stays out of this
        // function so it is a leaf.
        let quiet = !state.is_interrupted()
            && !connection.is_interrupted()
            && state.query_deadline.is_none()
            && progress_ops == 0;
        if quiet {
            return None;
        }
        self.periodic_interrupt_checks(state, connection, pager)
    }

    #[inline(never)]
    fn periodic_interrupt_checks(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Option<ProgramStep> {
        let prev_steps = state.metrics.vm_steps.saturating_sub(state.check_interval);
        if self.maybe_request_interrupt(state, connection, pager.io.as_ref(), prev_steps) {
            return self.interrupted_during_step(state, connection, pager);
        }
        None
    }

    #[cold]
    #[inline(never)]
    fn closed_during_step(
        &self,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Box<LimboError> {
        // Connection is closed for whatever reason, rollback the transaction.
        if let TransactionState::Write { .. } = connection.get_tx_state() {
            pager.rollback_tx(connection);
        }
        LimboError::InternalError("Connection closed".to_string()).into()
    }

    #[cold]
    #[inline(never)]
    fn interrupted_during_step(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Option<ProgramStep> {
        Some(match self.abort(connection, pager, None, state, true) {
            Ok(()) => ProgramStep::Interrupt,
            Err(err) => ProgramStep::Error(err.into()),
        })
    }

    #[inline(never)]
    fn trace_step(
        &self,
        state: &mut ProgramState,
        insn: &Insn,
        enable_tracing: bool,
        vdbe_trace: bool,
    ) {
        if enable_tracing {
            trace_insn(self, state.pc as InsnReference, insn);
            crate::stack::trace_remaining("program_step:opcode");
        }
        self.trace_registers(state, insn, vdbe_trace);
    }

    /// An instruction, or the finish of a FAIL error, that waits for IO: the
    /// statement parks on it and resumes the same work, unless the IO is an
    /// explicit yield. None means the IO already finished and the loop
    /// starts over to observe its outcome.
    #[inline(never)]
    fn park_on_io(
        &self,
        state: &mut ProgramState,
        io: IOCompletions,
        waker: Option<&Waker>,
    ) -> Option<ProgramStep> {
        io.set_waker(waker);
        if io.is_explicit_yield() {
            // Yield: return control to the cooperative scheduler so
            // other connections can make progress (e.g. release a
            // contended lock). Don't store in io_completions —
            // yields aren't pending I/O, so the instruction will
            // simply re-execute on the next step.
            return Some(ProgramStep::Yield);
        }
        let finished = io.finished();
        state.io_completions = Some(io);
        if !finished {
            return Some(ProgramStep::IO);
        }
        None
    }

    /// An instruction that failed: a busy error retries at the same PC, a
    /// FAIL error is staged for the loop to finish (None), and every other
    /// error aborts the statement.
    #[cold]
    #[inline(never)]
    fn fail_step(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        err: LimboError,
    ) -> Option<ProgramStep> {
        match err.into_structured_constraint() {
            LimboError::Busy => Some(ProgramStep::Busy),
            LimboError::BusySnapshot
                if matches!(
                    connection.transaction_state.get(),
                    TransactionState::None | TransactionState::Pending { .. }
                ) =>
            {
                Some(ProgramStep::Busy)
            }
            err if err.error_action() == ErrorAction::Fail => {
                state.pending_fail_error = Some(Box::new(err));
                None
            }
            err => {
                if let Err(abort_err) = self.abort(connection, pager, Some(&err), state, true) {
                    tracing::error!("Abort failed during error handling: {abort_err}");
                }
                Some(ProgramStep::Error(err.into()))
            }
        }
    }

    /// Apply and consume the transaction change log, resetting the resumable
    /// state once the batch is complete.
    ///
    /// Write statements that keep their changes call this (through
    /// `maintain_views_for_kept_changes`) before releasing their statement
    /// savepoint. Consequently the view btree and every hidden
    /// operator integral advance in the same transaction as the base-table
    /// write. Commit calls it as well to consume any batch left by an unusual
    /// execution path.
    fn apply_pending_view_deltas(
        &self,
        state: &mut ProgramState,
        rollback: bool,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Result<IOResult<()>> {
        // Most statements have no changes for views, and the runner makes a tracing span.
        if matches!(state.view_delta_state, ViewDeltaApplyState::NotStarted)
            && connection.transaction_changes.is_empty()
        {
            return Ok(IOResult::Done(()));
        }
        match step_view_delta_batch(connection, &mut state.view_delta_state, rollback, pager)? {
            IOResult::IO(io) => Ok(IOResult::IO(io)),
            IOResult::Done(()) => {
                state.view_delta_state = ViewDeltaApplyState::NotStarted;
                Ok(IOResult::Done(()))
            }
        }
    }

    /// Apply the changes a finishing write statement keeps to the
    /// materialized views, before its statement savepoint is released.
    ///
    /// Every path on which a write statement ends and keeps its changes runs
    /// this first: the normal Halt, and a FAIL-mode error (ON CONFLICT FAIL
    /// or RAISE(FAIL)), which keeps the rows written before the error. So the
    /// transaction change log is empty whenever no write statement is
    /// running. That lets a statement rollback discard the whole log, and
    /// lets a named savepoint ignore it. Statements that captured nothing
    /// (no materialized view reads what they wrote) stop at the emptiness
    /// check.
    fn maintain_views_for_kept_changes(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
    ) -> Result<IOResult<()>> {
        if !state.can_have_written() || connection.transaction_changes.is_empty() {
            return Ok(IOResult::Done(()));
        }
        self.apply_pending_view_deltas(state, false, connection, pager)
    }

    fn commit_txn(
        &self,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        program_state: &mut ProgramState,
        mv_store: Option<&Arc<MvStore>>,
        rollback: bool,
    ) -> IOResultOr<()> {
        if !rollback {
            turso_assert!(
                !matches!(
                    program_state.sequence_inner_tx_pending.as_ref(),
                    Some(pending) if pending.saved_outer.is_some()
                ),
                "cannot commit while a sequence inner tx has a saved outer user tx"
            );
        }

        // Apply any view deltas not already consumed at statement completion.
        match self.apply_pending_view_deltas(program_state, rollback, connection, pager)? {
            IOResult::IO(io) => return Ok(IOResult::IO(io)),
            IOResult::Done(_) => {}
        }
        // Drop virtual table cursors before the `is_nested_stmt()` check
        // below: a pragma virtual table cursor owns a nested helper statement
        // whose guard would otherwise make this top-level statement classify
        // itself as nested and skip transaction finalization entirely.
        program_state.close_virtual_table_cursors();
        let tx_state = connection.get_tx_state();
        if tx_state == TransactionState::None
            && matches!(program_state.commit_state, CommitState::Ready)
        {
            // No main transaction and no in-progress commit — check whether
            // any attached/temp database still has an active transaction before
            // bailing out. Defer these checks to here so the common case
            // (active main transaction) doesn't pay for the lock reads.
            let has_attached_mv_tx = connection.next_attached_mv_tx().is_some();
            let has_attached_wal_tx = connection.with_all_attached_pagers_with_index(|pagers| {
                pagers.iter().any(|(_, pager)| pager.holds_read_lock())
            });
            if !has_attached_mv_tx && !has_attached_wal_tx {
                return Ok(IOResult::Done(()));
            }
        }
        if connection.is_nested_stmt() {
            // We don't want to commit on nested statements. Let parent handle it.
            return Ok(IOResult::Done(()));
        }
        let res = if let Some(mv_store) = mv_store {
            self.commit_txn_mvcc(connection, pager, program_state, mv_store, rollback)
        } else {
            self.commit_txn_wal(connection, pager, program_state, rollback)
        };
        program_state.active_commit =
            matches!(res, Ok(IOResult::IO(_))).then(|| ActiveCommit::new(connection.clone()));
        let res = res?;
        if !res.is_io() {
            if self.change_cnt_on {
                connection.set_changes(program_state.n_change.load(Ordering::SeqCst));
                connection.add_total_changes(program_state.n_total_change.load(Ordering::SeqCst));
            }
            let transaction_finished = connection.auto_commit.load(Ordering::SeqCst)
                && connection.get_tx_state() == TransactionState::None;
            if transaction_finished {
                // Finalize the in-memory TEMP schema only when the outer
                // transaction actually finishes. Updating the committed temp
                // snapshot after every statement inside an explicit
                // transaction would make a later full ROLLBACK restore
                // uncommitted temp DDL.
                if rollback {
                    connection.rollback_temp_schema();
                } else {
                    connection.commit_temp_schema();
                }
            }
        }
        Ok(res)
    }

    /// Like SQLite's `sqlite3VdbeHalt`, `PRAGMA defer_foreign_keys` turns off
    /// when a statement that reads a database file ends and no transaction is
    /// left open. That covers COMMIT, ROLLBACK, autocommit statements, and
    /// statements such as `PRAGMA journal_mode` or EXPLAIN that start no
    /// transaction.
    pub(crate) fn reset_defer_foreign_keys_after_statement(&self, connection: &Connection) {
        if self.reads_database_file
            && !connection.is_nested_stmt()
            && connection.auto_commit.load(Ordering::SeqCst)
            && connection.get_tx_state() == TransactionState::None
        {
            connection.set_defer_foreign_keys(false);
        }
    }

    fn commit_txn_wal(
        &self,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        program_state: &mut ProgramState,
        rollback: bool,
    ) -> IOResultOr<()> {
        let auto_commit = connection.auto_commit.load(Ordering::SeqCst);
        let tx_state = connection.get_tx_state();
        tracing::debug!(
            "Halt auto_commit {}, commit_state={:?}, tx_state={:?}",
            auto_commit,
            program_state.commit_state,
            tx_state,
        );
        if matches!(program_state.commit_state, CommitState::Committing) {
            // Normally a resumed commit still has an open write transaction.
            // The exception is the post-commit auto-checkpoint: commit_tx has
            // already committed the WAL, released the locks and cleared the
            // transaction state, and only the checkpoint is still in flight,
            // so the state is None.
            turso_assert!(
                matches!(
                    tx_state,
                    TransactionState::Write { .. } | TransactionState::None
                ),
                "invalid state for write commit step: {tx_state:?}"
            );
            self.step_end_write_txn(pager, connection, program_state, rollback)
        } else if matches!(program_state.commit_state, CommitState::CommittingAttached) {
            // Re-entry after IO yield from attached pager commit.
            match self.end_attached_write_txns(connection, rollback)? {
                IOResult::Done(_) => {
                    program_state.commit_state = CommitState::Ready;
                    if pager.holds_read_lock() {
                        pager.end_read_tx();
                    }
                    self.end_attached_read_txns(connection);
                    Ok(IOResult::Done(()))
                }
                IOResult::IO(io) => Ok(IOResult::IO(io)),
            }
        } else if auto_commit {
            match tx_state {
                TransactionState::Write { .. } => {
                    self.step_end_write_txn(pager, connection, program_state, rollback)
                }
                // `PendingUpgrade`: the caller resets a write statement while
                // a BEGIN IMMEDIATE that uses its transaction waits to lock
                // the main database. Only the read transaction is open there.
                TransactionState::Read | TransactionState::PendingUpgrade { .. } => {
                    connection.set_tx_state(TransactionState::None);
                    // Commit any attached write transactions that were opened
                    // independently of the main connection's transaction state.
                    // (e.g., UPDATE aux0.t SET ... only needs Read on main DB
                    // but holds a write lock on the attached pager.)
                    program_state.commit_state = CommitState::CommittingAttached;
                    return_if_io!(self.end_attached_write_txns(connection, rollback));
                    program_state.commit_state = CommitState::Ready;
                    pager.end_read_tx();
                    self.end_attached_read_txns(connection);
                    Ok(IOResult::Done(()))
                }
                TransactionState::None | TransactionState::Pending { .. } => {
                    connection.set_tx_state(TransactionState::None);
                    program_state.commit_state = CommitState::CommittingAttached;
                    return_if_io!(self.end_attached_write_txns(connection, rollback));
                    program_state.commit_state = CommitState::Ready;
                    self.end_attached_read_txns(connection);
                    Ok(IOResult::Done(()))
                }
            }
        } else {
            Ok(IOResult::Done(()))
        }
    }

    /// Commit MVCC transactions across all databases in a multi-phase protocol:
    ///
    /// 1. **Main DB MVCC** — commit the main database's MvStore transaction.
    /// 2. **Attached MVCC** — commit each attached database's MvStore transaction.
    /// 3. **Attached WAL** — flush dirty pages on attached databases that use WAL
    ///    (e.g. :memory: attached while main is MVCC).
    ///
    /// **IMPORTANT**: This multi-phase commit is NOT atomic across databases.
    /// A crash between phases can leave the main and attached databases in
    /// inconsistent states (main committed, some attached DBs not committed).
    /// This matches SQLite's WAL mode behavior — cross-file atomicity only
    /// exists in legacy rollback journal mode, which we do not support.
    fn commit_txn_mvcc(
        &self,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        program_state: &mut ProgramState,
        mv_store: &Arc<MvStore>,
        rollback: bool,
    ) -> IOResultOr<()> {
        let conn = connection.clone();
        let auto_commit = conn.auto_commit.load(Ordering::SeqCst);
        if !auto_commit {
            return Ok(IOResult::Done(()));
        }

        // Phase 1: Commit main DB MVCC transaction
        if matches!(program_state.commit_state, CommitState::Ready) {
            if let Some(tx_id) = conn.get_mv_tx_id() {
                let state_machine = mv_store.commit_tx(tx_id, &conn, crate::MAIN_DB_ID)?;
                program_state.commit_state = CommitState::CommittingMvcc { state_machine };
            } else {
                conn.set_tx_state(TransactionState::None);
            }
        }

        if matches!(
            program_state.commit_state,
            CommitState::CommittingMvcc { .. }
        ) {
            let CommitState::CommittingMvcc { state_machine } = &mut program_state.commit_state
            else {
                unreachable!()
            };
            match self.step_end_mvcc_txn(state_machine, mv_store)? {
                IOResult::Done(_) => {
                    assert!(state_machine.is_finalized());
                    conn.end_committed_main_mvcc_tx(pager);
                    program_state.commit_state = CommitState::Ready;
                    // Fall through to attached phase
                }
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }

        // Phase 2: Commit MVCC transactions on attached databases
        // Resume an in-progress attached MVCC commit
        if matches!(
            program_state.commit_state,
            CommitState::CommittingAttachedMvcc { .. }
        ) {
            let (step_result, db_id) = {
                let CommitState::CommittingAttachedMvcc {
                    state_machine,
                    db_id,
                    mv_store: ref attached_mv,
                } = &mut program_state.commit_state
                else {
                    unreachable!()
                };
                (state_machine.step(attached_mv)?, *db_id)
            };
            match step_result {
                IOResult::Done(_) => {
                    let attached_pager = conn
                        .get_pager_from_database_index(&db_id)
                        .expect("attached MVCC transaction should always have a pager");
                    conn.publish_database_schema(db_id);
                    conn.set_mv_tx_for_db(db_id, None);
                    attached_pager.end_read_tx();
                    // Fall through to look for more
                }
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }

        // Start/continue committing remaining attached MVCC transactions
        loop {
            let Some((db_id, tx_id, _mode)) = conn.next_attached_mv_tx() else {
                break;
            };
            let Some(attached_mv_store) = conn.mv_store_for_db(db_id) else {
                conn.set_mv_tx_for_db(db_id, None);
                continue;
            };
            let mut state_machine = match attached_mv_store.commit_tx(tx_id, &conn, db_id) {
                Ok(sm) => sm,
                Err(e) => {
                    tracing::error!(
                        db_id,
                        "attached DB commit failed after main DB already committed; \
                         cross-database state is inconsistent: {e}"
                    );
                    // Rollback remaining uncommitted attached MVCC transactions
                    // so they don't block checkpointing until connection close.
                    conn.rollback_attached_mvcc_txs(true);
                    return Err(e.into());
                }
            };
            match state_machine.step(&attached_mv_store)? {
                IOResult::Done(_) => {
                    let attached_pager = conn
                        .get_pager_from_database_index(&db_id)
                        .expect("attached MVCC transaction should always have a pager");
                    conn.publish_database_schema(db_id);
                    conn.set_mv_tx_for_db(db_id, None);
                    attached_pager.end_read_tx();
                    continue;
                }
                IOResult::IO(io) => {
                    program_state.commit_state = CommitState::CommittingAttachedMvcc {
                        state_machine,
                        db_id,
                        mv_store: attached_mv_store,
                    };
                    return Ok(IOResult::IO(io));
                }
            }
        }

        // Phase 3: Commit WAL transactions on attached databases that don't use MVCC.
        // When the main DB uses MVCC, we route through commit_txn_mvcc, but attached
        // DBs may use WAL mode and need their dirty pages committed via the WAL path.
        if matches!(program_state.commit_state, CommitState::CommittingAttached) {
            // Re-entry after IO yield from attached WAL pager commit.
            match self.end_attached_write_txns(&conn, rollback)? {
                IOResult::Done(_) => {
                    program_state.commit_state = CommitState::Ready;
                    self.end_attached_read_txns(&conn);
                    return Ok(IOResult::Done(()));
                }
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }

        match self.end_attached_write_txns(&conn, rollback)? {
            IOResult::Done(_) => {}
            IOResult::IO(io) => {
                program_state.commit_state = CommitState::CommittingAttached;
                return Ok(IOResult::IO(io));
            }
        }
        self.end_attached_read_txns(&conn);

        program_state.commit_state = CommitState::Ready;
        Ok(IOResult::Done(()))
    }

    #[instrument(skip(self, pager, connection, program_state), level = Level::DEBUG)]
    fn step_end_write_txn(
        &self,
        pager: &Arc<Pager>,
        connection: &Connection,
        program_state: &mut ProgramState,
        rollback: bool,
    ) -> IOResultOr<()> {
        let commit_state = &mut program_state.commit_state;
        if matches!(commit_state, CommitState::CommittingAttached) {
            // Resume committing attached pagers after IO yield.
            match self.end_attached_write_txns(connection, rollback)? {
                IOResult::Done(_) => {
                    *commit_state = CommitState::Ready;
                }
                IOResult::IO(io) => {
                    return Ok(IOResult::IO(io));
                }
            }
            // Release read locks on attached pagers that only had read transactions
            // (end_attached_write_txns only handles pagers with write locks).
            self.end_attached_read_txns(connection);
            return Ok(IOResult::Done(()));
        }
        // Set before the first call: a commit that fails at once must roll back
        // like one that fails after it waited for I/O (see `can_autocommit_now`).
        *commit_state = CommitState::Committing;
        let txn_finish_result = if !rollback {
            pager.commit_tx(connection, connection.get_sync_mode(), true)
        } else {
            pager.rollback_tx(connection);
            Ok(IOResult::Done(()))
        };
        tracing::debug!("txn_finish_result: {:?}", txn_finish_result);
        match txn_finish_result? {
            IOResult::Done(_) => {
                // Main pager commit done, now commit attached database pagers
                match self.end_attached_write_txns(connection, rollback)? {
                    IOResult::Done(_) => {
                        *commit_state = CommitState::Ready;
                    }
                    IOResult::IO(io) => {
                        *commit_state = CommitState::CommittingAttached;
                        return Ok(IOResult::IO(io));
                    }
                }
            }
            IOResult::IO(io) => {
                tracing::trace!("Cacheflush IO");
                return Ok(IOResult::IO(io));
            }
        }
        // Release read locks on attached pagers that only had read transactions
        // (end_attached_write_txns only handles pagers with write locks).
        self.end_attached_read_txns(connection);
        Ok(IOResult::Done(()))
    }

    /// End write transactions on all attached databases that hold write locks.
    /// Iterates ALL attached pagers (not just the current program's write_databases)
    /// because in explicit transactions, the COMMIT statement's program may differ
    /// from the statement that acquired the attached write lock.
    /// On IO yield, already-committed pagers are skipped on re-entry via holds_write_lock().
    fn end_attached_write_txns(&self, connection: &Connection, rollback: bool) -> IOResultOr<()> {
        connection.with_all_attached_pagers_with_index(|pagers| {
            for (db_id, attached_pager) in pagers {
                let db_id = *db_id;
                // MVCC-enabled attached DBs are committed in commit_txn_mvcc phase 2
                if connection.mv_store_for_db(db_id).is_some() {
                    continue;
                }
                if !attached_pager.holds_write_lock() {
                    continue;
                }
                if !rollback {
                    // Commit dirty pages to WAL, then end write+read transactions.
                    // We disable auto-checkpoint and avoid pager.commit_tx() since
                    // the checkpoint logic can leave read locks held.
                    match attached_pager.commit_wal(
                        WalAutoActions::empty(),
                        connection.get_wal_autocheckpoint(),
                        connection.get_sync_mode_for_database(db_id)?,
                        connection.get_data_sync_retry(),
                    ) {
                        Ok(IOResult::Done(_)) => {}
                        Ok(IOResult::IO(io)) => {
                            // IO pending — return so the caller can yield and re-enter.
                            // commit_wal tracks its own internal state, so calling
                            // it again on re-entry will resume correctly.
                            return Ok(IOResult::IO(io));
                        }
                        Err(e) => return Err(e),
                    }
                    // WAL commit succeeded — publish the connection-local schema
                    // changes to the shared Database so other connections can see them.
                    connection.publish_database_schema(db_id);
                    attached_pager.end_write_tx();
                    attached_pager.end_read_tx();
                    attached_pager.commit_wal_end();
                } else {
                    // Discard any local schema changes on rollback
                    connection.database_schemas().write().remove(&db_id);
                    attached_pager.rollback_attached();
                }
            }
            Ok(IOResult::Done(()))
        })
    }

    /// End read transactions on all attached databases that had transactions started.
    fn end_attached_read_txns(&self, connection: &Connection) {
        connection.with_all_attached_pagers_with_index(|pagers| {
            pagers.iter().for_each(|(db_id, attached_pager)| {
                if connection.mv_store_for_db(*db_id).is_some() {
                    // MVCC-enabled attached DBs don't use WAL read transactions, so skip.
                    return;
                }
                if attached_pager.holds_write_lock() {
                    // Attached pager has a write lock, so its read transaction was ended by end_attached_write_txns: skip.
                    return;
                }
                if attached_pager.holds_read_lock() {
                    attached_pager.end_read_tx();
                }
            });
        })
    }

    #[instrument(skip(self, commit_state, mv_store), level = Level::DEBUG)]
    fn step_end_mvcc_txn(
        &self,
        commit_state: &mut StateMachine<Box<MvccCommitStateMachine>>,
        mv_store: &Arc<MvStore>,
    ) -> IOResultOr<()> {
        commit_state.step(mv_store)
    }

    /// Aborts the program due to various conditions (explicit error, interrupt or reset of unfinished statement) by rolling back the transaction
    /// This method is no-op if program was already finished (either aborted or executed to completion)
    /// Returns an error if cleanup operations (savepoint rollback/release) fail.
    /// `self_counted` is true while this statement is still included in
    /// `Connection::n_active_root_statements` (aborts during `step`).
    /// Statement teardown passes its actual counted state: a statement that
    /// already finished was released on Done or on its step error, so the
    /// counted statements are all siblings (see
    /// `ProgramState::can_autocommit_now`).
    pub fn abort(
        &self,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        err: Option<&LimboError>,
        state: &mut ProgramState,
        self_counted: bool,
    ) -> Result<()> {
        self.abort_with_policy(
            connection,
            pager,
            err,
            state,
            self_counted,
            AbortPolicy::FromError,
        )
    }

    fn abort_with_policy(
        &self,
        connection: &Arc<Connection>,
        pager: &Arc<Pager>,
        err: Option<&LimboError>,
        state: &mut ProgramState,
        self_counted: bool,
        policy: AbortPolicy,
    ) -> Result<()> {
        fn capture_abort_error(
            abort_error: &mut Option<LimboError>,
            err: LimboError,
            context: &str,
        ) {
            tracing::error!("{context}: {err}");
            if abort_error.is_none() {
                *abort_error = Some(err);
            }
        }

        /// Whether this failed statement, which has no statement savepoint,
        /// forces the whole transaction to roll back. Ordinary runtime errors
        /// (overflow, type errors, constraint checks, ...) are raised before
        /// such a statement writes anything, so the transaction survives
        /// them. The listed errors can strike mid-write, leaving partial
        /// writes only a full rollback can undo; an I/O error rolls back even
        /// from a read-only statement, because it may have hit a cache spill
        /// of pages dirtied by earlier statements in the transaction. The
        /// caller makes an exception for a read-only statement while other
        /// statements use the transaction. SQLite
        /// applies the same rules to its "special errors" (sqlite3VdbeHalt),
        /// with one deliberate difference: an interrupted statement that has
        /// a statement savepoint is undone by the savepoint and keeps the
        /// transaction here, where SQLite's interrupts bypass the statement
        /// journal and roll back everything. Interrupts normally surface as
        /// a clean stop rather than as this error, and the dropped-writer
        /// poison rule applies instead.
        fn error_forces_txn_rollback(err: &LimboError, unfinished_writer: bool) -> bool {
            match err {
                LimboError::CompletionError(_) => true,
                LimboError::DatabaseFull
                | LimboError::OutOfMemory
                | LimboError::CacheError(_)
                | LimboError::Corrupt(_)
                | LimboError::Interrupt => unfinished_writer,
                _ => false,
            }
        }

        let mut abort_error: Option<LimboError> = None;
        if let Err(err) = execute::abort_active_subprogram(connection, state, err) {
            capture_abort_error(&mut abort_error, err, "Failed to abort active subprogram");
        }
        state.extension_state = crate::native_ext::ExtensionState::None;
        crate::native_ext::abort_aggregates(&mut state.registers.write(..));
        state.explicit_checkpoint_guard = None;
        // PRAGMA journal_mode owns its MVCC checkpoint in active_op_state rather
        // than commit_state. Clean it before transaction abort logic inspects
        // pager checkpoint state or reset drops the opcode state.
        if let Err(err) = state.active_op_state.cleanup_journal_mode_checkpoint() {
            capture_abort_error(
                &mut abort_error,
                err,
                "Failed to clean up journal-mode checkpoint during abort",
            );
        }
        // MVCC auto-checkpoint is owned by commit_state, not by normal_step().
        // If its yielded I/O fails, normal_step sees the error before
        // CommitStateMachine::Checkpoint gets another step, so the checkpoint
        // state machine cannot run its own error cleanup. abort() is the first
        // statement cleanup path that still owns that commit_state.
        state.commit_state.cleanup_mvcc_checkpoint_state();
        // If a CommitStateMachine was non-terminal when the program was
        // aborted — Statement dropped mid-IO yield, or `?` propagated a Busy
        // out of BeginCommitLogicalLog / SyncLogicalLog — release the locks
        // it acquired (`pager_commit_lock`, `exclusive_tx`) and roll back the
        // orphan tx. Without this the tx stays in `Preparing`, the next op on
        // this connection trips a `turso_assert_eq!(Active)`, and any other
        // writer parks forever on the leaked `pager_commit_lock`. The
        // following err-match's no-rollback arms (Busy / TxError / etc.)
        // would otherwise skip this cleanup.
        state.commit_state.cleanup_abandoned_mvcc_commit(connection);

        // ParseSchema owns a nested helper statement on this connection and
        // stores `auto_commit=false` for its duration. If the program aborts
        // while that state is live (error mid-schema-row), release it here:
        // restore the saved auto_commit and drop the inner statement so its
        // nested guard is released BEFORE the `is_nested_stmt()` check below.
        // Otherwise this top-level statement misclassifies itself as nested,
        // skips transaction rollback, and leaks the DDL's exclusive MVCC tx
        // (and the cleared auto_commit) into subsequent statements — which
        // then appear to succeed without ever committing.
        if let Some(inner) = state.active_op_state.take_parse_schema_if_active() {
            connection
                .auto_commit
                .store(inner.previous_auto_commit(), Ordering::SeqCst);
            drop(inner);
        }

        // VACUUM (and VACUUM INTO) state can own internal helper statements whose drop path
        // releases nested guards. Clean it before checking whether this program
        // is itself nested; otherwise abort could skip top-level cleanup.
        if let Err(err) = execute::cleanup_vacuum_state(connection, state) {
            capture_abort_error(
                &mut abort_error,
                err,
                "Failed to clean up VACUUM state during abort",
            );
        }

        // Virtual table cursors (pragma table-valued functions) also own
        // nested helper statements whose drop releases nested guards. Drop
        // them before the `is_nested_stmt()` check below for the same reason.
        state.close_virtual_table_cursors();
        // RAISE(IGNORE) rolls nothing back — halt() already staged the
        // trigger's index-method writes and the kept rows keep their index
        // entries — so it must not discard staged index-method work here.
        // FAIL errors likewise keep the changes made before the error:
        // `finish_pending_fail` staged their index-method writes before
        // abort() was called (and, on the autocommit path, already
        // committed them), so discarding cursor state here would deliver a
        // rollback outcome for work that is kept.
        let keeps_prior_changes = match (policy, err) {
            (AbortPolicy::ForceRollback, _) => false,
            (AbortPolicy::FromError, Some(LimboError::RaiseIgnore)) => true,
            (AbortPolicy::FromError, Some(error)) => error.error_action() == ErrorAction::Fail,
            (AbortPolicy::FromError, None) => false,
        };
        if (err.is_some() || state.execution_state.is_running()) && !keeps_prior_changes {
            execute::index_method_abort_statement_all(state);
        }

        // Only end trigger execution if the subprogram was actually running.
        // Cached (pooled) statements may be dropped after their trigger execution
        // was already ended by op_program; calling end again would pop the wrong
        // entry from the executing_triggers stack.
        if self.is_trigger_subprogram() && state.execution_state.is_running() {
            connection.executing_triggers.pop();
        }
        // Roll back any in-flight autonomous sequence inner-tx and restore
        // the connection's `mv_tx` slot to the saved outer tx BEFORE the
        // statement-savepoint rollback path runs below. Without this, the
        // savepoint rollback below reads `connection.get_mv_tx_id()` and
        // gets the now-dead inner tx id — there is no savepoint on the
        // inner tx, so the outer tx's statement-level changes (rows
        // inserted before the failing nextval) never get rolled back.
        // Roll back the statement-level MVCC savepoint on the OUTER tx
        // before any downstream cleanup re-targets `connection.mv_tx`.
        // The savepoint was opened by `begin_statement` against the outer
        // tx; if a `SequenceBeginInnerTx` swap happened mid-statement the
        // connection's `mv_tx` slot now points at the (failed) inner tx,
        // and `end_statement`'s `rollback_first_savepoint` would walk the
        // wrong tx — leaving the outer tx's pre-error writes durable on
        // commit. Use `saved_outer` from the pending inner-tx record to
        // pick the right tx id, run the savepoint rollback explicitly,
        // and let the existing `Statement::cleanup_orphaned_seq_inner_tx`
        // (called from `Statement::step` after this abort returns)
        // perform the inner-tx rollback + mv_tx restoration.
        if err.is_some() && !pager.is_checkpointing() {
            if let Some(pending) = state.sequence_inner_tx_pending.as_ref() {
                if let Some((outer_tx_id, _)) = pending.saved_outer {
                    if let Some(mv_store) = connection.mv_store_for_db(pending.db) {
                        if let Err(e) = mv_store.rollback_first_savepoint(outer_tx_id) {
                            tracing::error!(
                                "Failed to rollback outer-tx savepoint after sequence \
                                 inner-tx aborted: {e}"
                            );
                        }
                    }
                }
            }
        }
        // Errors from nested statements are handled by the parent statement.
        if !connection.is_nested_stmt() && !self.is_trigger_subprogram() {
            state.pending_fresh_tx = None;
            let inside_explicit_transaction = !connection.get_auto_commit();
            let other_statements_active =
                connection.n_active_root_statements.load(Ordering::SeqCst)
                    > i32::from(self_counted);
            if state.is_writing() && !state.can_have_written() {
                // The statement ended before it could write. It is no sibling
                // writer that must keep the transaction.
                state.end_write(connection);
                if !inside_explicit_transaction && other_statements_active {
                    connection.end_unused_wal_write_txns();
                }
            }
            let unfinished_statement_reset_or_drop =
                err.is_none() && state.execution_state.is_running();
            let unfinished_writer = state.can_have_written();
            if inside_explicit_transaction
                && !unfinished_writer
                && state.auto_txn_cleanup == TxnCleanup::RollbackTxn
            {
                // A SELECT opened the transaction in autocommit mode, and then
                // a BEGIN or a SAVEPOINT took it over. Only its COMMIT or
                // ROLLBACK, or an error that rolls it back, can end it now.
                state.auto_txn_cleanup = TxnCleanup::None;
            }
            let can_rollback_just_this_statement =
                state.auto_txn_cleanup == TxnCleanup::RollbackSavepoint;

            let poison_tx = unfinished_statement_reset_or_drop
                && inside_explicit_transaction
                && unfinished_writer
                && !can_rollback_just_this_statement;
            if poison_tx {
                // Example: BEGIN; UPDATE rows SET ... writes one row, then
                // returns IO before reaching Done. If the caller drops that
                // statement, we cannot pretend COMMIT is still safe: there is
                // no statement savepoint to undo only the partial UPDATE.
                connection.mark_tx_poisoned();
                // The transaction can no longer commit. Drop the unfinished
                // writer's view changes too, so the change log stays empty
                // while no write statement runs (see
                // `maintain_views_for_kept_changes`).
                if !connection.transaction_changes.is_empty() {
                    connection.transaction_changes.clear();
                }
            }

            let can_autocommit_now = state.can_autocommit_now(connection, self_counted);
            let is_mvcc = state.mv_store(connection).is_some();
            let changed_shared_mvcc_auto_txn = !can_autocommit_now
                && state.auto_txn_cleanup == TxnCleanup::RollbackTxn
                && state.n_change.load(Ordering::SeqCst) > 0;
            if changed_shared_mvcc_auto_txn {
                turso_assert!(
                    is_mvcc,
                    "shared autocommit transaction needed full rollback outside MVCC"
                );
                // A writer changed rows in an MVCC autocommit transaction, but
                // a sibling reader is still holding that transaction open. The
                // writer had no statement savepoint, so the only safe cleanup
                // is rolling back the whole MVCC transaction.
            }
            // A statement that does not write leaves the transaction to the
            // other statements that use it: a writer would lose its changes
            // and still report success, and a reader would lose its snapshot.
            // In autocommit mode the last of them ends the transaction. This
            // is safe after a failed cache spill, because the pager keeps the
            // failed write and `commit_wal` then returns its error.
            let others_use_transaction = !unfinished_writer
                && matches!(state.commit_state, CommitState::Ready)
                && if inside_explicit_transaction {
                    connection.is_writing()
                } else {
                    other_statements_active
                };
            let ends_transaction = can_autocommit_now && !others_use_transaction;
            let must_rollback_tx_if_needed = ends_transaction || changed_shared_mvcc_auto_txn;
            if err.is_some() && !pager.is_checkpointing() {
                // A FAIL error keeps the changes made before it, so it keeps
                // the statement savepoint. Every other error (and a forced
                // rollback) rolls the statement back.
                if policy == AbortPolicy::ForceRollback
                    || !err.is_some_and(|err| err.error_action() == ErrorAction::Fail)
                {
                    if let Err(end_stmt_err) =
                        state.end_statement(connection, pager, EndStatement::RollbackSavepoint)
                    {
                        capture_abort_error(
                            &mut abort_error,
                            end_stmt_err,
                            "Failed to rollback statement savepoint during abort",
                        );
                    }
                }
            }

            match err {
                // A constraint error, a foreign key violation or a RAISE
                // error does what its action says (see
                // LimboError::error_action), and a forced rollback does
                // ROLLBACK whatever the error is:
                // - ROLLBACK: roll back the transaction, also outside
                //   autocommit mode
                // - FAIL: keep the changes and the transaction
                // - ABORT: the statement was rolled back above; roll back
                //   the transaction in autocommit mode
                // This arm comes first, so that a forced rollback of a
                // Busy or TxError error also rolls back.
                Some(error)
                    if policy == AbortPolicy::ForceRollback
                        || error.is_constraint_failure()
                        || error.is_foreign_key_constraint()
                        || matches!(error, LimboError::Raise(..)) =>
                {
                    let action = match policy {
                        AbortPolicy::ForceRollback => ErrorAction::Rollback,
                        AbortPolicy::FromError => error.error_action(),
                    };

                    match action {
                        ErrorAction::Rollback => {
                            self.rollback_current_txn(connection, pager);
                            // All deferred FK violations are undone by the
                            // full rollback.
                            connection.clear_deferred_fk_violations();
                        }
                        ErrorAction::Fail => {
                            // FAIL: Don't rollback the transaction.
                            // Changes made before the error persist. In
                            // autocommit mode `finish_pending_fail` already
                            // released the savepoint and committed them.
                            if let Err(end_stmt_err) = state.end_statement(
                                connection,
                                pager,
                                EndStatement::ReleaseSavepoint,
                            ) {
                                capture_abort_error(
                                    &mut abort_error,
                                    end_stmt_err,
                                    "Failed to release statement savepoint during abort",
                                );
                            }

                            // The fresh MVCC tx opened for the first
                            // statement of a Pending explicit tx is now
                            // adopted — FAIL keeps changes in the tx. Clear
                            // it so rollback_pending_fresh_tx_if_needed
                            // does not undo it after abort() returns.
                            state.pending_fresh_tx = None;
                        }
                        ErrorAction::Abort => {
                            if must_rollback_tx_if_needed {
                                self.rollback_current_txn(connection, pager);
                            }
                        }
                    }

                    let last_change = match action {
                        ErrorAction::Fail => state.n_change.load(Ordering::SeqCst),
                        ErrorAction::Abort | ErrorAction::Rollback => 0,
                    };
                    connection.set_changes(last_change);

                    // The rows FAIL keeps also count in total_changes(). An
                    // autocommit statement added them when it committed;
                    // one inside an open transaction adds them here.
                    if action == ErrorAction::Fail && !can_autocommit_now {
                        connection
                            .add_total_changes(state.n_total_change.swap(0, Ordering::SeqCst));
                    }
                }
                // Transaction errors, e.g. trying to start a nested
                // transaction, do not cause a rollback.
                Some(LimboError::TxError(_) | LimboError::UndefinedSavepoint { .. }) => {}
                // Table locked errors, e.g. trying to checkpoint in an
                // interactive transaction, do not cause a rollback.
                Some(LimboError::TableLocked) => {}
                // Busy errors do not cause a rollback.
                Some(LimboError::Busy) => {}
                // Same-connection "SQL statements in progress" rejections
                // do not cause a rollback either: the rejected operation
                // was refused before it touched any transaction or
                // savepoint state, and the in-progress statement it
                // collided with must keep running unharmed.
                Some(LimboError::StatementsInProgress(_)) => {}
                // BusySnapshot errors do not cause a rollback either - user
                // must rollback explicitly. BusySnapshot is distinct from
                // Busy in that a busy_timeout or handler should not be used
                // because it will not help - the snapshot is permanently
                // stale and rollback is the only way out for this poor
                // transaction.
                Some(LimboError::BusySnapshot) => {}
                // Schema updated errors do not cause a rollback; the
                // statement will be reprepared and retried, and the caller
                // is expected to handle transaction cleanup explicitly if
                // needed.
                Some(LimboError::SchemaUpdated) => {}
                Some(
                    LimboError::WriteWriteConflict
                    | LimboError::SchemaConflict
                    | LimboError::CommitDependencyAborted,
                ) => {
                    // These MVCC errors mean the current transaction cannot
                    // commit. Roll it back even if this statement opened a
                    // statement savepoint, as DDL does.
                    if let Err(err) = self.rollback_pending_sequence_outer_tx(state, connection) {
                        capture_abort_error(
                            &mut abort_error,
                            err,
                            "Failed to rollback saved outer transaction after sequence conflict",
                        );
                    }

                    self.rollback_current_txn(connection, pager);
                    connection.set_changes(0);
                }
                Some(LimboError::RaiseIgnore) => {
                    tracing::error!(
                        "BUG: RaiseIgnore reached abort() - should be caught by op_program"
                    );
                    debug_assert!(
                        false,
                        "RaiseIgnore should be caught by op_program, not reach abort"
                    );
                }
                _ => match state.auto_txn_cleanup {
                    TxnCleanup::RollbackTxn => {
                        if must_rollback_tx_if_needed {
                            self.rollback_current_txn(connection, pager);
                        }
                    }
                    TxnCleanup::RollbackSavepoint => {
                        // An I/O error invalidates more than the failing
                        // statement — it may have hit a spill of pages
                        // other statements dirtied — so the statement
                        // savepoint is not enough: roll back the whole
                        // transaction, like SQLite on SQLITE_IOERR.
                        let io_error = matches!(err, Some(LimboError::CompletionError(_)));

                        if can_autocommit_now || io_error {
                            self.rollback_current_txn(connection, pager);
                        } else if err.is_none() && !pager.is_checkpointing() {
                            if let Err(end_stmt_err) = state.end_statement(
                                connection,
                                pager,
                                EndStatement::RollbackSavepoint,
                            ) {
                                capture_abort_error(
                                    &mut abort_error,
                                    end_stmt_err,
                                    "Failed to rollback statement savepoint during abort",
                                );
                            }
                        }
                    }
                    TxnCleanup::None => {
                        // An ordinary error, or a clean drop (err == None),
                        // keeps the transaction. A single-row writer raises
                        // ordinary errors before it writes its row; a
                        // multi-row statement that the analysis in
                        // translate/stmt_journal.rs left without a
                        // statement savepoint keeps the rows written before
                        // the error, like SQLite, which opens no statement
                        // journal for statements its may-abort analysis
                        // clears. A dropped unfinished writer was poisoned
                        // above and the caller must ROLLBACK explicitly.
                        let forces_rollback = !others_use_transaction
                            && err.is_some_and(|err| {
                                error_forces_txn_rollback(err, unfinished_writer)
                            });
                        // A single-row writer must not have written
                        // anything when an ordinary error is raised. A
                        // violation means a statement shape whose
                        // expressions run after the write is missing from
                        // the savepoint analysis — like RETURNING or
                        // materialized-view maintenance were — or an error
                        // is missing from error_forces_txn_rollback: fail
                        // loudly in debug builds, and roll the transaction
                        // back rather than keep the row. SQLite asserts the
                        // same invariant (sqlite3VdbeAssertAbortable).
                        let wrote_without_savepoint = !can_autocommit_now
                            && unfinished_writer
                            && !self.is_multi_write
                            && err.is_some()
                            && !forces_rollback
                            && {
                                let baseline = state.write_baseline;
                                let mv_store = state.mv_store(connection).cloned();
                                baseline.advanced(mv_store.as_deref(), connection, pager)
                            };

                        if wrote_without_savepoint {
                            tracing::error!(
                                "statement wrote, then failed without a \
                                 statement savepoint: {err:?}"
                            );
                            debug_assert!(
                                false,
                                "statement wrote, then failed without a \
                                 statement savepoint: {err:?}"
                            );
                        }

                        if ends_transaction || forces_rollback || wrote_without_savepoint {
                            self.rollback_current_txn(connection, pager);
                        }
                    }
                },
            }
            // The statement ended while it waited for its write transaction
            // (see `op_transaction_inner`), and its transaction stays open.
            // Nothing else changes the state back, and no COMMIT can run in
            // it. Only the read transaction is open.
            if matches!(
                state.active_op_state.state,
                ActiveOpState::Transaction(OpTransactionState::Start)
            ) && matches!(
                connection.get_tx_state(),
                TransactionState::PendingUpgrade { .. }
            ) {
                connection.set_tx_state(TransactionState::Read);
            }
            if (must_rollback_tx_if_needed || inside_explicit_transaction)
                && !keeps_prior_changes
                && connection.get_auto_commit()
            {
                if let Err(err) = execute::vtab_rollback_all(connection) {
                    capture_abort_error(
                        &mut abort_error,
                        err,
                        "Failed to rollback virtual tables during abort",
                    );
                }
            }
        }
        if state.uses_subjournal {
            pager.stop_use_subjournal();
            state.uses_subjournal = false;
        }
        state.auto_txn_cleanup = TxnCleanup::None;
        // A statement that failed in its commit is not reset yet, and the
        // other statements of the connection must not wait for its reset.
        state.commit_state = CommitState::Ready;
        state.active_commit = None;
        if state.joins_active_writer {
            // An interrupted BEGIN IMMEDIATE is not reset yet either.
            state.leave_active_writer();
        }
        if let Some(err) = abort_error {
            return Err(err);
        }
        Ok(())
    }

    fn rollback_current_txn(&self, connection: &Arc<Connection>, pager: &Arc<Pager>) {
        connection.rollback_current_txn_state(pager, true);
        connection.set_cdc_transaction_id(-1);
    }

    /// MVCC sequence operations run in a separate inner tx, which temporarily
    /// replaces the connection's `mv_tx` slot. If a transaction-level conflict
    /// happens while that swap is active, the user transaction lives only in
    /// `saved_outer`, not in `connection.mv_tx`. Roll it back here and clear
    /// `saved_outer` so later statement cleanup cannot restore a transaction
    /// that has already been aborted.
    fn rollback_pending_sequence_outer_tx(
        &self,
        state: &mut ProgramState,
        connection: &Arc<Connection>,
    ) -> Result<()> {
        let Some(pending) = state.sequence_inner_tx_pending.as_mut() else {
            return Ok(());
        };
        let db = pending.db;
        let (outer_tx_id, _) = pending.saved_outer.take().ok_or_else(|| {
            LimboError::InternalError(
                "sequence conflict rollback had pending inner transaction without saved outer \
                 transaction"
                    .to_string(),
            )
        })?;
        let mv_store = connection.mv_store_for_db(db).ok_or_else(|| {
            LimboError::InternalError(
                "sequence inner transaction has no MV store during conflict rollback".to_string(),
            )
        })?;
        let pager = connection.get_pager_from_database_index(&db)?;
        if !mv_store.is_tx_rollbackable(outer_tx_id) {
            return Err(LimboError::InternalError(format!(
                "saved sequence outer transaction {outer_tx_id} is not rollbackable during \
                 conflict rollback"
            )));
        }
        mv_store.rollback_tx(outer_tx_id, pager, connection, db);
        // `rollback_tx` clears the connection's MVCC tx slot for this db. The caller's
        // generic rollback then has no current tx to inspect, so it will not flip
        // autocommit for us.
        connection.auto_commit.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn is_trigger_subprogram(&self) -> bool {
        self.trigger.is_some() || self.is_subprogram
    }
}

impl Deref for Program {
    type Target = PreparedProgram;

    fn deref(&self) -> &PreparedProgram {
        &self.prepared
    }
}

#[inline(always)]
fn bump_change_count(count: &AtomicI64) {
    add_to_change_count(count, 1);
}

#[inline(always)]
fn add_to_change_count(count: &AtomicI64, amount: i64) {
    count.store(
        count.load(Ordering::Relaxed).wrapping_add(amount),
        Ordering::Relaxed,
    );
}

pub(crate) fn registers_to_ref_values<'a>(
    registers: &'a [Register],
) -> impl ExactSizeIterator<Item = ValueRef<'a>> + Clone {
    registers.iter().map(|reg| reg.get_value().as_ref())
}

#[instrument(skip(program), level = Level::DEBUG)]
fn trace_insn(program: &Program, addr: InsnReference, insn: &Insn) {
    tracing::trace!(
        "\n{}",
        explain::insn_to_str(
            program,
            addr,
            insn,
            String::new(),
            program.explain.comment_at(addr)
        )
    );
}

pub trait FromValueRow<'a> {
    fn from_value(value: &'a Value) -> Result<Self>
    where
        Self: Sized + 'a;
}

impl<'a> FromValueRow<'a> for i64 {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Numeric(Numeric::Integer(i)) => Ok(*i),
            _ => Err(LimboError::ConversionError("Expected integer value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for f64 {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Numeric(Numeric::Float(f)) => Ok(f64::from(*f)),
            _ => Err(LimboError::ConversionError("Expected integer value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for String {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Text(s) => Ok(s.as_str().to_string()),
            _ => Err(LimboError::ConversionError("Expected text value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for &'a str {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Text(s) => Ok(s.as_str()),
            _ => Err(LimboError::ConversionError("Expected text value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for &'a Value {
    fn from_value(value: &'a Value) -> Result<Self> {
        Ok(value)
    }
}

impl Row {
    pub fn get<'a, T: FromValueRow<'a> + 'a>(&'a self, idx: usize) -> Result<T> {
        let value = unsafe {
            self.values
                .add(idx)
                .as_ref()
                .expect("row value pointer should be valid")
        };
        let value = match value {
            Register::Value(value) => value,
            _ => unreachable!("a row should be formed of values only"),
        };
        T::from_value(value)
    }

    pub fn get_value(&self, idx: usize) -> &Value {
        let value = unsafe {
            self.values
                .add(idx)
                .as_ref()
                .expect("row value pointer should be valid")
        };
        match value {
            Register::Value(value) => value,
            _ => unreachable!("a row should be formed of values only"),
        }
    }

    pub fn get_values(&self) -> impl Iterator<Item = &Value> {
        let values = unsafe { std::slice::from_raw_parts(self.values, self.count) };
        // This should be ownedvalues
        // TODO: add check for this
        values.iter().map(|v| v.get_value())
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/// Extension trait for `ValueIterator` that allows writing directly to a `Register`
/// without allocating intermediate `ValueRef` values.
trait ValueIteratorExt {
    /// Skips `n` elements and writes the value directly to the register.
    /// Returns `Some(Ok(()))` on success, `Some(Err(...))` on parse error,
    /// or `None` if there are fewer than `n+1` elements. A NaN follows
    /// `nan_policy`.
    fn nth_into_register(
        &mut self,
        n: usize,
        dest: &mut Register,
        nan_policy: NanPolicy,
    ) -> Option<Result<()>>;

    /// Skips `skip` elements, then decodes one value into each register of `dests` in order.
    /// Returns the number of registers filled, which is less than `dests.len()` when the record
    /// has fewer elements; registers past the returned count are left untouched. A NaN follows
    /// `nan_policy`.
    fn decode_into_registers_after(
        &mut self,
        skip: usize,
        dests: &mut [Register],
        nan_policy: NanPolicy,
    ) -> Result<usize>;
}

impl<'a> ValueIteratorExt for crate::types::ValueIterator<'a> {
    #[inline(always)]
    fn nth_into_register(
        &mut self,
        n: usize,
        dest: &mut Register,
        nan_policy: NanPolicy,
    ) -> Option<Result<()>> {
        let mut header = self.header_section_ref();
        let mut data = self.data_section_ref();

        if let Err(e) = skip_serial_types(&mut header, &mut data, n) {
            return Some(Err(e));
        }
        if header.is_empty() {
            return None;
        }

        let serial_type = match read_serial_type(&mut header) {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        // Update iterator state
        self.set_header_section(header);
        let result = decode_serial_type_into_register(serial_type, &mut data, dest, nan_policy);
        self.set_data_section(data);
        Some(result)
    }

    /// The header and data positions live in locals for the whole range and
    /// go back into the iterator once at the end: written back per column,
    /// they cost four stores for every value of every row.
    #[inline(always)]
    fn decode_into_registers_after(
        &mut self,
        skip: usize,
        dests: &mut [Register],
        nan_policy: NanPolicy,
    ) -> Result<usize> {
        let mut header = self.header_section_ref();
        let mut data = self.data_section_ref();
        skip_serial_types(&mut header, &mut data, skip)?;
        let mut decoded = 0;
        for dest in dests.iter_mut() {
            if header.is_empty() {
                break;
            }
            let serial_type = read_serial_type(&mut header)?;
            decode_serial_type_into_register(serial_type, &mut data, dest, nan_policy)?;
            decoded += 1;
        }
        self.set_header_section(header);
        self.set_data_section(data);
        Ok(decoded)
    }
}

/// Advance `header` and `data` past `n` serial types, stopping early if the header is shorter than
/// expected.
///
/// If the header is short, returns `Ok(())` with an empty `header`.
#[inline(always)]
fn skip_serial_types(header: &mut &[u8], data: &mut &[u8], n: usize) -> Result<()> {
    use crate::types::get_serial_type_size;
    let mut data_sum = 0;
    for _ in 0..n {
        if header.is_empty() {
            break;
        }
        let serial_type = read_serial_type(header)?;
        data_sum += get_serial_type_size(serial_type)?;
    }
    if data_sum > data.len() {
        return Err(LimboError::Corrupt(
            "Data section too small for indicated serial type size".into(),
        ));
    }
    *data = &data[data_sum..];
    Ok(())
}

/// Reads the serial type at the front of `header` and moves past it.
#[inline(always)]
fn read_serial_type(header: &mut &[u8]) -> Result<u64> {
    let bytes = *header;
    if let Some((first, rest)) = bytes.split_first() {
        if *first < 0x80 {
            *header = rest;
            return Ok(u64::from(*first));
        }
    }
    let (serial_type, rest) = split_varint(bytes)?;
    *header = rest;
    Ok(serial_type)
}

/// The type of the value that the record `payload` stores in `column`, read
/// from its serial type, or `None` when the record has fewer columns.
fn record_column_type(payload: &[u8], column: usize) -> Result<Option<crate::types::ValueType>> {
    let mut header = crate::types::ValueIterator::new(payload)?.header_section_ref();
    for _ in 0..column {
        if header.is_empty() {
            return Ok(None);
        }
        read_serial_type(&mut header)?;
    }
    if header.is_empty() {
        return Ok(None);
    }
    use crate::types::{SerialType, SerialTypeKind, ValueType};
    // Serial type 7 is a REAL even when its bits are a NaN, which reads as NULL.
    let value_type = match SerialType::try_from(read_serial_type(&mut header)?)?.kind() {
        SerialTypeKind::Null => ValueType::Null,
        SerialTypeKind::I8
        | SerialTypeKind::I16
        | SerialTypeKind::I24
        | SerialTypeKind::I32
        | SerialTypeKind::I48
        | SerialTypeKind::I64
        | SerialTypeKind::ConstInt0
        | SerialTypeKind::ConstInt1 => ValueType::Integer,
        SerialTypeKind::F64 => ValueType::Float,
        SerialTypeKind::Text => ValueType::Text,
        SerialTypeKind::Blob => ValueType::Blob,
    };
    Ok(Some(value_type))
}

/// Puts a TEXT value in a register that does not hold text yet.
#[cold]
#[inline(never)]
fn start_text_register(dest: &mut Register, text_data: &[u8]) -> Result<()> {
    use crate::types::Text;
    let text_str = crate::storage::sqlite3_ondisk::read_text(text_data)?;
    dest.set_text(Text::new(text_str.to_string()))
}

/// Puts a BLOB value in a register that does not hold a blob yet.
#[cold]
#[inline(never)]
fn start_blob_register(dest: &mut Register, blob_data: &[u8]) -> Result<()> {
    crate::with_value_blob_allocation_site!(RecordDecode, {
        let blob = crate::types::value_blob_from_slice(blob_data)?;
        dest.set_blob(blob)
    })
}

/// Decodes the value of `serial_type` at the front of `data` into `dest`
/// and moves `data` past it. A NaN follows `nan_policy`.
#[inline(always)]
fn decode_serial_type_into_register(
    serial_type: u64,
    data: &mut &[u8],
    dest: &mut Register,
    nan_policy: NanPolicy,
) -> Result<()> {
    use crate::types::Extendable;
    match serial_type {
        // NULL
        0 => {
            dest.set_null();
        }
        // I8
        1 => {
            if unlikely(data.is_empty()) {
                return Err(LimboError::Corrupt("Invalid 1-byte int".into()));
            }
            dest.set_int(data[0] as i8 as i64);
            *data = &data[1..];
        }
        // I16
        2 => {
            if unlikely(data.len() < 2) {
                return Err(LimboError::Corrupt("Invalid 2-byte int".into()));
            }
            dest.set_int(i16::from_be_bytes([data[0], data[1]]) as i64);
            *data = &data[2..];
        }
        // I24
        3 => {
            if unlikely(data.len() < 3) {
                return Err(LimboError::Corrupt("Invalid 3-byte int".into()));
            }
            let sign_extension = if data[0] <= 0x7F { 0 } else { 0xFF };
            dest.set_int(i32::from_be_bytes([sign_extension, data[0], data[1], data[2]]) as i64);
            *data = &data[3..];
        }
        // I32
        4 => {
            if unlikely(data.len() < 4) {
                return Err(LimboError::Corrupt("Invalid 4-byte int".into()));
            }
            dest.set_int(i32::from_be_bytes([data[0], data[1], data[2], data[3]]) as i64);
            *data = &data[4..];
        }
        // I48
        5 => {
            if unlikely(data.len() < 6) {
                return Err(LimboError::Corrupt("Invalid 6-byte int".into()));
            }
            let sign_extension = if data[0] <= 0x7F { 0 } else { 0xFF };
            dest.set_int(i64::from_be_bytes([
                sign_extension,
                sign_extension,
                data[0],
                data[1],
                data[2],
                data[3],
                data[4],
                data[5],
            ]));
            *data = &data[6..];
        }
        // I64
        6 => {
            if unlikely(data.len() < 8) {
                return Err(LimboError::Corrupt("Invalid 8-byte int".into()));
            }
            dest.set_int(i64::from_be_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]));
            *data = &data[8..];
        }
        // F64
        7 => {
            if unlikely(data.len() < 8) {
                return Err(LimboError::Corrupt("Invalid 8-byte float".into()));
            }
            match crate::Double::from_record_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]) {
                // Only this type gives a NaN. Where NaN is not a value, it is
                // NULL here, as NanPolicy::normalize makes it.
                Some(real) if !(real.is_nan() && nan_policy == NanPolicy::Null) => {
                    dest.set_float(real)
                }
                _ => dest.set_null(),
            }
            *data = &data[8..];
        }
        // CONST_INT0
        8 => {
            dest.set_int(0);
        }
        // CONST_INT1
        9 => {
            dest.set_int(1);
        }
        // Reserved
        10 | 11 => {
            mark_unlikely();
            return Err(LimboError::Corrupt(format!(
                "Reserved serial type: {serial_type}"
            )));
        }
        // BLOB (n >= 12 && n & 1 == 0)
        n if n >= 12 && n & 1 == 0 => crate::with_value_blob_allocation_site!(RecordDecode, {
            let content_size = ((n - 12) / 2) as usize;
            if unlikely(data.len() < content_size) {
                return Err(LimboError::Corrupt("Invalid Blob value".into()));
            }
            let blob_data = &data[..content_size];
            match dest {
                Register::Value(Value::Blob(existing_blob)) => {
                    existing_blob.do_extend(&blob_data)?;
                }
                _ => start_blob_register(dest, blob_data)?,
            }
            *data = &data[content_size..];
        }),
        // TEXT (n >= 13 && n & 1 == 1)
        n if n >= 13 && n & 1 == 1 => {
            let content_size = ((n - 13) / 2) as usize;
            if unlikely(data.len() < content_size) {
                return Err(LimboError::Corrupt("Invalid Text value".into()));
            }
            let text_data = &data[..content_size];
            match dest {
                Register::Value(Value::Text(existing_text)) => {
                    existing_text.replace_with_bytes(text_data)?;
                }
                _ => start_text_register(dest, text_data)?,
            }
            *data = &data[content_size..];
        }
        _ => {
            mark_unlikely();
            return Err(LimboError::Corrupt(format!(
                "Invalid serial type: {serial_type}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::panic::{catch_unwind, AssertUnwindSafe};

    #[test]
    fn change_count_increment_matches_atomic_wraparound() {
        let expected = AtomicI64::new(i64::MAX);
        expected.fetch_add(1, Ordering::Relaxed);
        let expected = expected.load(Ordering::Relaxed);

        let actual = AtomicI64::new(i64::MAX);
        bump_change_count(&actual);

        assert_eq!(actual.load(Ordering::Relaxed), expected);
    }

    #[test]
    fn program_step_conversion_preserves_error_allocation() {
        let err = Box::new(LimboError::InternalError("test error".into()));
        let original = std::ptr::from_ref(err.as_ref());
        let result: Result<StepResult, Box<LimboError>> = ProgramStep::Error(err).into();
        let returned = result.unwrap_err();
        assert_eq!(std::ptr::from_ref(returned.as_ref()), original);
        assert!(matches!(*returned, LimboError::InternalError(ref msg) if msg == "test error"));
    }

    #[test]
    fn active_opcode_helpers_initialize_defaults() {
        let mut state = ProgramState::new(1, 0);

        assert!(matches!(state.active_op_state.state, ActiveOpState::None));
        assert!(matches!(
            state.active_op_state.column(),
            OpColumnState::Start
        ));
        state.active_op_state.clear();
        assert!(state.active_op_state.parse_schema().is_none());
    }

    /// Builds a record payload holding one TEXT value of `value`.
    fn one_text_record(value: &[u8]) -> Vec<u8> {
        use crate::storage::sqlite3_ondisk::write_varint_to_vec;
        let mut header_body = Vec::new();
        write_varint_to_vec(13 + 2 * value.len() as u64, &mut header_body);
        let mut payload = Vec::new();
        write_varint_to_vec(header_body.len() as u64 + 1, &mut payload);
        payload.extend_from_slice(&header_body);
        payload.extend_from_slice(value);
        payload
    }

    fn decode_one_text(payload: &[u8], destination: &mut Register) -> Result<()> {
        let mut iterator = crate::types::ValueIterator::new(payload)?;
        iterator
            .nth_into_register(0, destination, NanPolicy::Null)
            .expect("record contains one value")
    }

    fn register_text(destination: &Register) -> &str {
        match destination {
            Register::Value(Value::Text(text)) => text.as_str(),
            other => panic!("expected text, got {other:?}"),
        }
    }

    #[test]
    fn text_decode_into_a_reused_register_keeps_every_length() {
        let mut destination = Register::Value(Value::Null);
        // Grow the buffer first so later values take the reuse path.
        let long: Vec<u8> = (0..80usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&long), &mut destination).unwrap();
        assert_eq!(register_text(&destination).len(), 80);

        for len in 0..=80usize {
            let value: Vec<u8> = (0..len).map(|i| b'A' + (i % 26) as u8).collect();
            decode_one_text(&one_text_record(&value), &mut destination).unwrap();
            assert_eq!(
                register_text(&destination).as_bytes(),
                value.as_slice(),
                "length {len}"
            );
        }
    }

    #[test]
    fn text_decode_into_a_reused_register_keeps_multibyte_utf8() {
        let mut destination = Register::Value(Value::Null);
        let long: Vec<u8> = (0..80usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&long), &mut destination).unwrap();

        for value in [
            "é",
            "héllo",
            "日本語",
            "\u{1F600}",
            "aé",
            "ααααααααα",
            "ααααααααααααααααααααααααααααααααααα",
        ] {
            decode_one_text(&one_text_record(value.as_bytes()), &mut destination).unwrap();
            assert_eq!(register_text(&destination), value);
        }
    }

    #[test]
    fn text_decode_reads_a_serial_type_that_needs_two_varint_bytes() {
        let mut destination = Register::Value(Value::Null);
        let value: Vec<u8> = (0..200usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&value), &mut destination).unwrap();
        assert_eq!(register_text(&destination).as_bytes(), value.as_slice());

        decode_one_text(&one_text_record(b"short"), &mut destination).unwrap();
        assert_eq!(register_text(&destination), "short");
    }

    #[test]
    fn text_decode_rejects_invalid_utf8_and_leaves_the_register_usable() {
        let mut destination = Register::Value(Value::Null);
        let long: Vec<u8> = (0..80usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&long), &mut destination).unwrap();

        let short_invalid = [0xff, 0xfe];
        let long_invalid = [0xff; 20];
        for invalid in [&short_invalid[..], &long_invalid[..]] {
            let result = decode_one_text(&one_text_record(invalid), &mut destination);
            assert!(
                matches!(
                    result,
                    Err(LimboError::Corrupt(ref message))
                        if message == "TEXT value contains invalid UTF-8"
                ),
                "unexpected result: {result:?}"
            );
            let _ = register_text(&destination);
        }
        decode_one_text(&one_text_record(b"ok"), &mut destination).unwrap();
        assert_eq!(register_text(&destination), "ok");
    }

    #[test]
    fn nth_into_register_rejects_invalid_utf8_text() {
        let payload = [2, 15, 0xff];
        let mut iterator = crate::types::ValueIterator::new(&payload).unwrap();
        let mut destination = Register::Value(Value::Null);

        let result = iterator
            .nth_into_register(0, &mut destination, NanPolicy::Null)
            .expect("record contains one value");

        assert!(
            matches!(
                result,
                Err(LimboError::Corrupt(ref message))
                    if message == "TEXT value contains invalid UTF-8"
            ),
            "unexpected result: {result:?}"
        );
    }

    #[test]
    fn active_opcode_helpers_reject_mismatched_resumes() {
        let mut state = ProgramState::new(1, 0);
        *state.active_op_state.column() = OpColumnState::GetColumn;

        let panic = catch_unwind(AssertUnwindSafe(|| {
            let _ = state.active_op_state.parse_schema();
        }));
        assert!(panic.is_err(), "mismatched opcode resume should panic");
    }

    #[test]
    fn seek_state_is_independent_from_active_opcode_slot() {
        let mut state = ProgramState::new(1, 0);

        *state.active_op_state.insert() = OpInsertState {
            sub_state: OpInsertSubState::Seek,
            route: None,
            old_record: None,
            is_noop_update: false,
        };
        state.seek_state = OpSeekState::MoveLast;

        assert!(matches!(
            state.active_op_state.insert().sub_state,
            OpInsertSubState::Seek
        ));
        assert!(matches!(state.seek_state, OpSeekState::MoveLast));
    }

    #[test]
    fn register_try_clone_copies_values_and_records() {
        let record_values = [Value::from_i64(1), Value::build_text("record payload")];
        let registers = [
            Register::Value(Value::build_text("value")),
            Register::Record(
                ImmutableRecord::from_values(&record_values, record_values.len()).unwrap(),
            ),
        ];

        for source in registers {
            assert_eq!(source.try_clone().unwrap(), source);
        }
    }

    #[test]
    fn register_try_clone_from_reuses_matching_allocations() {
        use crate::types::Text;

        let src = Register::Value(Value::Text(Text::new(String::from("short"))));
        let mut dst = Register::Value(Value::Text(Text::new(String::from(
            "a destination string with plenty of capacity",
        ))));
        let ptr = match &dst {
            Register::Value(Value::Text(t)) => t.as_str().as_ptr(),
            _ => unreachable!(),
        };
        dst.try_clone_from(&src).unwrap();
        assert_eq!(dst, src);
        match &dst {
            Register::Value(Value::Text(t)) => assert_eq!(t.as_str().as_ptr(), ptr),
            _ => unreachable!(),
        }

        let src_values = [Value::from_i64(1), Value::build_text("record payload")];
        let src =
            Register::Record(ImmutableRecord::from_values(&src_values, src_values.len()).unwrap());
        let large_values = [Value::build_text(
            "a much longer record payload that dwarfs the source record",
        )];
        let mut dst = Register::Record(
            ImmutableRecord::from_values(&large_values, large_values.len()).unwrap(),
        );
        let ptr = match &dst {
            Register::Record(record) => record.get_payload().as_ptr(),
            _ => unreachable!(),
        };
        dst.try_clone_from(&src).unwrap();
        assert_eq!(dst, src);
        match &dst {
            Register::Record(record) => assert_eq!(record.get_payload().as_ptr(), ptr),
            _ => unreachable!(),
        }
    }

    #[test]
    fn register_take_buf_recycles_record_allocations() {
        let values = [Value::build_text("some record payload")];
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
        let capacity = record.as_blob().capacity();
        let ptr = record.get_payload().as_ptr();

        let mut register = Register::Record(record);
        let rebuilt = ImmutableRecord::build(&values, register.take_buf()).unwrap();
        assert!(register.is_null());
        assert_eq!(rebuilt.as_blob().capacity(), capacity);
        assert_eq!(rebuilt.get_payload().as_ptr(), ptr);
    }

    #[test]
    fn register_try_clone_value_from_reuses_value_slot() {
        let value = Value::build_text(String::from("payload"));
        let mut register = Register::Value(Value::build_text(String::from(
            "existing buffer with plenty of capacity to reuse",
        )));
        let ptr = match &register {
            Register::Value(Value::Text(text)) => text.as_str().as_ptr(),
            _ => unreachable!(),
        };

        register.try_clone_value_from(&value).unwrap();
        assert_eq!(register, Register::Value(value));
        match &register {
            Register::Value(Value::Text(text)) => assert_eq!(text.as_str().as_ptr(), ptr),
            _ => unreachable!(),
        }
    }
}

/// Shuttle tests for validating the `unsafe impl Send + Sync for ProgramState` safety claims.
///
/// The safety claims are:
/// 1. `Row` contains a `*const Register` pointing into `ProgramState.registers`
/// 2. Only immutable references (`&Row`) are given out via `result_row.as_ref()`
/// 3. `result_row` is invalidated (via `.take()`) at the start of each step iteration
///
/// These tests verify that the implementation correctly upholds these invariants
/// under concurrent access patterns.

#[cfg(all(shuttle, test))]
mod shuttle_tests {
    use super::*;
    use crate::sync::Arc;
    use crate::thread;
    use crate::types::Value;

    /// Creates a minimal ProgramState for testing.
    fn create_test_state(num_registers: usize, num_cursors: usize) -> ProgramState {
        ProgramState::new(num_registers, num_cursors)
    }

    /// Test that ProgramState can be safely sent between threads.
    /// This validates the `unsafe impl Send for ProgramState` claim.
    #[test]
    fn shuttle_program_state_send() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Write some data to registers
                state.registers.set_int(0, 42);
                state.registers.set_text(1, Text::new("test".to_string()));

                // Send state to another thread
                let handle = thread::spawn(move || {
                    // Verify data is intact after send
                    assert!(matches!(
                        &state.registers[0],
                        Register::Value(Value::Numeric(Numeric::Integer(42)))
                    ));
                    if let Register::Value(Value::Text(t)) = &state.registers[1] {
                        assert_eq!(t.as_str(), "test");
                    } else {
                        panic!("Expected text value");
                    }

                    // Modify in new thread
                    state.registers.set_int(2, 100);
                    state
                });

                let state = handle.join().unwrap();
                assert!(matches!(
                    &state.registers[2],
                    Register::Value(Value::Numeric(Numeric::Integer(100)))
                ));
            },
            1000,
        );
    }

    /// Test that ProgramState with a set result_row can be safely sent.
    /// The Row contains a raw pointer that must remain valid after the send.
    #[test]
    fn shuttle_program_state_send_with_row() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Set up registers with test data
                state.registers.set_int(0, 1);
                state.registers.set_int(1, 2);
                state.registers.set_int(2, 3);

                // Create a result_row pointing to registers
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 3,
                });

                // Send to another thread - the pointer must remain valid
                // because it points to memory owned by state (the registers Vec)
                let handle = thread::spawn(move || {
                    // The row pointer should still be valid because registers moved with state
                    if let Some(row) = &state.result_row {
                        assert_eq!(row.len(), 3);
                        // Read through the pointer - this validates the pointer is still valid
                        let val = row.get::<i64>(0).unwrap();
                        assert_eq!(val, 1);
                        let val = row.get::<i64>(1).unwrap();
                        assert_eq!(val, 2);
                        let val = row.get::<i64>(2).unwrap();
                        assert_eq!(val, 3);
                    } else {
                        panic!("Expected result_row to be set");
                    }
                    state
                });

                let _ = handle.join().unwrap();
            },
            1000,
        );
    }

    /// Test concurrent reads of result_row through shared reference.
    /// This validates the `unsafe impl Sync for ProgramState` claim for read access.
    #[test]
    fn shuttle_program_state_sync_concurrent_reads() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Set up registers
                state.registers.set_int(0, 42);
                state.registers.set_int(1, 43);

                // Create result_row
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 2,
                });

                let state = Arc::new(state);
                let state2 = Arc::clone(&state);
                let state3 = Arc::clone(&state);

                // Multiple threads reading concurrently
                let h1 = thread::spawn(move || {
                    if let Some(row) = &state.result_row {
                        let val = row.get::<i64>(0).unwrap();
                        assert_eq!(val, 42);
                    }
                });

                let h2 = thread::spawn(move || {
                    if let Some(row) = &state2.result_row {
                        let val = row.get::<i64>(1).unwrap();
                        assert_eq!(val, 43);
                    }
                });

                let h3 = thread::spawn(move || {
                    if let Some(row) = &state3.result_row {
                        assert_eq!(row.len(), 2);
                    }
                });

                h1.join().unwrap();
                h2.join().unwrap();
                h3.join().unwrap();
            },
            1000,
        );
    }

    /// Test that Row values read through the pointer are consistent.
    /// Multiple threads reading the same row values should see the same data.
    #[test]
    fn shuttle_row_pointer_consistency() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Set up registers with distinct values
                for i in 0..5 {
                    state.registers.set_int(i, i as i64 * 10);
                }

                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 5,
                });

                let state = Arc::new(state);
                let mut handles = vec![];

                for _ in 0..4 {
                    let state_clone = Arc::clone(&state);
                    let h = thread::spawn(move || {
                        if let Some(row) = &state_clone.result_row {
                            // All threads should see the same values
                            for i in 0..5 {
                                let val = row.get::<i64>(i).unwrap();
                                assert_eq!(val, i as i64 * 10);
                            }
                        }
                    });
                    handles.push(h);
                }

                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }

    /// Test the result_row invalidation pattern.
    /// When result_row is taken (invalidated), concurrent reads should not see stale data.
    /// This simulates the pattern used in `normal_step()` where `result_row.take()` is called.
    #[test]
    fn shuttle_result_row_invalidation() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                state.registers.set_int(0, 100);
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 1,
                });

                // Simulate the invalidation pattern from normal_step
                // In real code, this requires &mut self, so there's no concurrent access
                let taken_row = state.result_row.take();

                // After take(), result_row should be None
                assert!(state.result_row.is_none());

                // The taken row still holds valid data (until dropped)
                if let Some(row) = taken_row {
                    let val = row.get::<i64>(0).unwrap();
                    assert_eq!(val, 100);
                }
            },
            1000,
        );
    }

    /// Test register modification after row invalidation.
    /// This validates that modifying registers after take() is safe.
    #[test]
    fn shuttle_register_modification_after_invalidation() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                state.registers.set_int(0, 1);
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 1,
                });

                // Invalidate row (simulating what normal_step does)
                let _ = state.result_row.take();

                // Now safe to modify registers
                state.registers.set_int(0, 999);

                // Create new row pointing to modified registers
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 1,
                });

                // New row should see new value
                if let Some(row) = &state.result_row {
                    let val = row.get::<i64>(0).unwrap();
                    assert_eq!(val, 999);
                }
            },
            1000,
        );
    }

    /// Test sequential send-receive pattern (simulating async task scheduling).
    /// ProgramState is moved between threads in a producer-consumer pattern.
    #[test]
    fn shuttle_sequential_thread_transfer() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);
                state.registers.set_int(0, 0);

                // Thread 1: increment
                let h1 = thread::spawn(move || {
                    if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                        &state.registers[0]
                    {
                        state.registers.set_int(0, v + 1);
                    }
                    state
                });

                let mut state = h1.join().unwrap();

                // Thread 2: increment
                let h2 = thread::spawn(move || {
                    if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                        &state.registers[0]
                    {
                        state.registers.set_int(0, v + 1);
                    }
                    state
                });

                let mut state = h2.join().unwrap();

                // Thread 3: increment
                let h3 = thread::spawn(move || {
                    if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                        &state.registers[0]
                    {
                        state.registers.set_int(0, v + 1);
                    }
                    state
                });

                let state = h3.join().unwrap();

                // Final value should be 3
                assert!(matches!(
                    &state.registers[0],
                    Register::Value(Value::Numeric(Numeric::Integer(3)))
                ));
            },
            1000,
        );
    }

    /// Test that ProgramState can be wrapped in Arc for shared ownership.
    /// This is the typical pattern for concurrent database operations.
    #[test]
    fn shuttle_arc_wrapped_state() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Initialize with test data
                for i in 0..5 {
                    state.registers.set_int(i, i as i64);
                }

                let state = Arc::new(state);
                let mut handles = vec![];

                // Multiple threads reading registers through Arc
                for thread_id in 0u8..4 {
                    let state_clone = Arc::clone(&state);
                    let h = thread::spawn(move || {
                        // Each thread reads all registers
                        for i in 0..5 {
                            if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                                &state_clone.registers[i]
                            {
                                assert_eq!(*v, i as i64);
                            }
                        }
                        thread_id
                    });
                    handles.push(h);
                }

                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }

    /// Test Row::get_values iterator under concurrent access.
    #[test]
    fn shuttle_row_get_values_concurrent() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                state.registers.set_int(0, 10);
                state.registers.set_int(1, 20);
                state.registers.set_int(2, 30);

                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 3,
                });

                let state = Arc::new(state);
                let state2 = Arc::clone(&state);

                let h1 = thread::spawn(move || {
                    if let Some(row) = &state.result_row {
                        let values: Vec<_> = row.get_values().collect();
                        assert_eq!(values.len(), 3);
                    }
                });

                let h2 = thread::spawn(move || {
                    if let Some(row) = &state2.result_row {
                        let mut sum = 0i64;
                        for val in row.get_values() {
                            if let Value::Numeric(Numeric::Integer(i)) = val {
                                sum += i;
                            }
                        }
                        assert_eq!(sum, 60); // 10 + 20 + 30
                    }
                });

                h1.join().unwrap();
                h2.join().unwrap();
            },
            1000,
        );
    }

    /// Stress test: Many threads reading from shared ProgramState.
    #[test]
    fn shuttle_stress_concurrent_reads() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(20, 2);

                // Fill registers with identifiable data
                for i in 0..20 {
                    state.registers.set_int(i, i as i64 * 100);
                }

                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 20,
                });

                let state = Arc::new(state);
                let mut handles = vec![];

                for thread_id in 0..6u8 {
                    let state_clone = Arc::clone(&state);
                    let h = thread::spawn(move || {
                        // Each thread reads different parts
                        let start = (thread_id as usize * 3) % 20;
                        if let Some(row) = &state_clone.result_row {
                            for i in 0..3 {
                                let idx = (start + i) % row.len();
                                let val = row.get::<i64>(idx).unwrap();
                                assert_eq!(val, idx as i64 * 100);
                            }
                        }
                        thread_id
                    });
                    handles.push(h);
                }

                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }
}
