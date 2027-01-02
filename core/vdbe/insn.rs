use std::num::{NonZero, NonZeroUsize};

/// Convert a usize to u32 for instruction fields (registers, counts).
/// Panics if the value exceeds u32::MAX, which would require an impossible
/// four-billion-register program; u16 was too small for real queries (e.g. a
/// handful of CTEs at the 2000-column limit already exceed 65535 registers).
#[inline]
pub fn to_u32(v: usize) -> u32 {
    v.try_into().expect("value exceeds u32::MAX")
}

use super::{execute, BranchOffset, CursorID, FuncCtx, InsnFunction, PageIdx};
use crate::ast::{Name, SortOrder};
use crate::function::AccumulatorFunc;
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::stored_text::StoredDefinition;
use crate::{
    schema::{BTreeTable, CheckConstraint, Column, ForeignKey, Index, Sequence, UniqueSet},
    storage::{pager::CreateBTreeFlags, wal::CheckpointMode},
    sync::{Arc, OnceLock, Weak},
    translate::{collate::CollationSeq, emitter::TransactionMode, plan::BitSet},
    types::KeyInfo,
    vdbe::affinity::Affinity,
    PreparedProgram, Value,
};
use compact_str::CompactString;
use strum::EnumCount;
use strum_macros::{EnumDiscriminants, FromRepr, VariantArray};
use turso_macros::Description;

/// What `Insn::Halt` does when it stops a statement with an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HaltAction {
    /// Raise the error of the halt with this action (see
    /// `LimboError::error_action`). A failed constraint keeps the action in
    /// its violation. Every other error can only abort.
    Error(crate::error::ErrorAction),
    /// `RAISE(ABORT | FAIL | ROLLBACK)`: raise a `LimboError::Raise` with
    /// this action.
    Raise(crate::error::ErrorAction),
    /// `RAISE(IGNORE)`: skip the row that fired the trigger.
    Ignore,
}

impl HaltAction {
    /// The action of a halt that raises a plain error, or no error.
    pub const ABORT: Self = Self::Error(crate::error::ErrorAction::Abort);
}

impl std::fmt::Display for HaltAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Error(action) => write!(f, "{action}"),
            Self::Raise(action) => write!(f, "RAISE({action})"),
            Self::Ignore => f.write_str("RAISE(IGNORE)"),
        }
    }
}

/// The program run by an `Insn::Program` instruction.
///
/// Most callers already have a finished trigger or foreign-key action program.
/// Recursive foreign-key actions and trigger bodies are different: while
/// compiling one action program or trigger body, the generated SQL can need to
/// emit a call back to that same program before it has finished compiling.
#[derive(Debug, Clone)]
pub enum Subprogram {
    /// A finished trigger or foreign-key action program.
    PreparedProgram(Arc<PreparedProgram>),
    /// A recursive foreign-key action program or trigger body that is still
    /// being compiled.
    ///
    /// Example: `t(id PRIMARY KEY, parent REFERENCES t(id) ON DELETE CASCADE)`.
    /// The action that deletes child rows from `t` can itself delete more rows
    /// from `t`, so it must call the same action program that is being built.
    /// A trigger body that writes the table of its trigger calls itself in the
    /// same way, but that call does not run (see `op_program`).
    /// The slot is filled after compilation finishes. The stored reference is
    /// weak so the finished program does not own itself.
    Pending(Arc<OnceLock<Weak<PreparedProgram>>>),
}

impl Subprogram {
    /// Return the finished program that `Insn::Program` should run.
    ///
    /// `Pending` must have been filled during compilation before execution
    /// reaches the instruction. If it has not been filled, compilation emitted
    /// a recursive call without connecting it to the finished program.
    pub(super) fn prepared_program(&self) -> crate::Result<Arc<PreparedProgram>> {
        match self {
            Self::PreparedProgram(program) => Ok(program.clone()),
            Self::Pending(program) => program.get().and_then(Weak::upgrade).ok_or_else(|| {
                crate::LimboError::InternalError("recursive subprogram was not resolved".into())
            }),
        }
    }
}

/// Flags provided to comparison instructions (e.g. Eq, Ne) which determine behavior related to NULL values.
#[derive(Clone, Copy, Debug, Default)]
pub struct CmpInsFlags(u8);

impl CmpInsFlags {
    const NULL_EQ: u8 = 0x80;
    const JUMP_IF_NULL: u8 = 0x10;
    const AFFINITY_MASK: u8 = 0x47;

    fn has(&self, flag: u8) -> bool {
        (self.0 & flag) != 0
    }

    pub(crate) fn null_eq(mut self) -> Self {
        self.0 |= CmpInsFlags::NULL_EQ;
        self
    }

    pub fn jump_if_null(mut self) -> Self {
        self.0 |= CmpInsFlags::JUMP_IF_NULL;
        self
    }

    pub(super) fn has_jump_if_null(&self) -> bool {
        self.has(CmpInsFlags::JUMP_IF_NULL)
    }

    pub(crate) fn has_nulleq(&self) -> bool {
        self.has(CmpInsFlags::NULL_EQ)
    }

    pub(crate) fn with_affinity(mut self, affinity: Affinity) -> Self {
        let aff_code = affinity.as_char_code();
        self.0 = (self.0 & !Self::AFFINITY_MASK) | aff_code;
        self
    }

    pub(super) fn get_affinity(&self) -> Affinity {
        let aff_code = self.0 & Self::AFFINITY_MASK;
        Affinity::from_char_code(aff_code)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct IdxInsertFlags(pub u8);
impl IdxInsertFlags {
    /// SeekEnd put the cursor after the last entry of the index, and the key
    /// is larger than every key of the index, so the insert does not seek.
    pub(super) const APPEND: u8 = 0x01;
    pub(super) const NCHANGE: u8 = 0x02; // Increment the change counter
    pub(super) const USE_SEEK: u8 = 0x04; // Skip seek if last one was same key
    pub(super) const NO_OP_DUPLICATE: u8 = 0x08; // Do not error on duplicate key
    pub fn new() -> Self {
        IdxInsertFlags(0)
    }
    pub fn has(&self, flag: u8) -> bool {
        (self.0 & flag) != 0
    }
    pub fn append(mut self, append: bool) -> Self {
        if append {
            self.0 |= IdxInsertFlags::APPEND;
        } else {
            self.0 &= !IdxInsertFlags::APPEND;
        }
        self
    }
    pub(crate) fn use_seek(mut self, seek: bool) -> Self {
        if seek {
            self.0 |= IdxInsertFlags::USE_SEEK;
        } else {
            self.0 &= !IdxInsertFlags::USE_SEEK;
        }
        self
    }
    pub(crate) fn nchange(mut self, change: bool) -> Self {
        if change {
            self.0 |= IdxInsertFlags::NCHANGE;
        } else {
            self.0 &= !IdxInsertFlags::NCHANGE;
        }
        self
    }
    /// If this is set, we will not error on duplicate key.
    /// This is a bit of a hack we use to make ephemeral indexes for UNION work --
    /// instead we should allow overwriting index interior cells, which we currently don't;
    /// this should (and will) be fixed in a future PR.
    pub(crate) fn no_op_duplicate(mut self) -> Self {
        self.0 |= IdxInsertFlags::NO_OP_DUPLICATE;
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct InsertFlags(pub u8);

impl InsertFlags {
    pub(super) const UPDATE_ROWID_CHANGE: u8 = 0x01; // Flag indicating this is part of an UPDATE statement where the row's rowid is changed
    pub(crate) const REQUIRE_SEEK: u8 = 0x02; // Flag indicating that a seek is required to insert the row
    pub(super) const EPHEMERAL_TABLE_INSERT: u8 = 0x04; // Flag indicating that this is an insert into an ephemeral table
    pub(super) const SET_LAST_ROWID: u8 = 0x08; // Flag indicating that this insert sets last_insert_rowid(). As in SQLite, only INSERT sets it
    pub(crate) const SKIP_STATEMENT_CHANGE_COUNT: u8 = 0x10; // Flag indicating that changes() must not count this insert
    pub(super) const SKIP_ALL_CHANGE_COUNTS: u8 = 0x20; // Flag indicating that neither changes() nor total_changes() must count this insert

    pub fn new() -> Self {
        InsertFlags(0)
    }

    pub fn has(&self, flag: u8) -> bool {
        (self.0 & flag) != 0
    }

    pub fn require_seek(mut self) -> Self {
        self.0 |= InsertFlags::REQUIRE_SEEK;
        self
    }

    pub(crate) fn update_rowid_change(mut self) -> Self {
        self.0 |= InsertFlags::UPDATE_ROWID_CHANGE;
        self
    }

    pub(crate) fn is_ephemeral_table_insert(mut self) -> Self {
        self.0 |= InsertFlags::EPHEMERAL_TABLE_INSERT;
        self
    }

    pub(crate) fn set_last_rowid(mut self) -> Self {
        self.0 |= InsertFlags::SET_LAST_ROWID;
        self
    }

    pub(crate) fn skip_statement_change_count(mut self) -> Self {
        self.0 |= InsertFlags::SKIP_STATEMENT_CHANGE_COUNT;
        self
    }

    pub fn skip_all_change_counts(mut self) -> Self {
        self.0 |= InsertFlags::SKIP_ALL_CHANGE_COUNTS;
        self
    }
}

#[derive(Clone, Copy, Debug)]
pub enum RegisterOrLiteral<T: Copy + std::fmt::Display> {
    Register(usize),
    Literal(T),
}

#[derive(Debug, Clone, Copy)]
pub enum SavepointOp {
    Begin,
    Release,
    RollbackTo,
}

impl From<PageIdx> for RegisterOrLiteral<PageIdx> {
    fn from(value: PageIdx) -> Self {
        RegisterOrLiteral::Literal(value)
    }
}

impl<T: Copy + std::fmt::Display> std::fmt::Display for RegisterOrLiteral<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Literal(lit) => lit.fmt(f),
            Self::Register(reg) => reg.fmt(f),
        }
    }
}

/// Data for HashBuild instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct HashBuildData {
    pub cursor_id: CursorID,
    pub(crate) key_start_reg: usize,
    pub(crate) num_keys: usize,
    pub(crate) hash_table_id: usize,
    pub(crate) mem_budget: usize,
    pub(crate) collations: Vec<CollationSeq>,
    /// Starting register for payload columns to store in the hash entry.
    /// When Some: payload_start_reg..payload_start_reg+num_payload-1 contain values to cache.
    pub(crate) payload_start_reg: Option<usize>,
    /// Number of payload columns to read
    pub(crate) num_payload: usize,
    /// Whether to track which entries are matched (for FULL OUTER JOIN).
    pub(crate) track_matched: bool,
    /// Where to jump when a row does not fit `mem_budget`. With a target, the
    /// hash table does not spill to disk: the program closes it and reads the
    /// rows in a different way. `None` lets the hash table spill.
    pub(crate) pc_if_over_budget: Option<BranchOffset>,
}

/// Where an entry of a hash table has the value of a column of a cursor that
/// reads its row from the hash table ([Insn::HashRowCursors]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HashRowColumn {
    /// The rowid of the entry.
    Rowid,
    /// The column at this position of the record of the entry.
    Record(u32),
}

/// Data for HashRowCursors instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct HashRowCursorsData {
    pub(crate) hash_table_id: usize,
    /// Each cursor with the place of each of its columns in an entry. `None`
    /// is a table cursor: the record of an entry has the columns of the
    /// table at their positions.
    pub(crate) cursors: Vec<(CursorID, Option<Arc<[HashRowColumn]>>)>,
}

/// When a statement builds the hash table of a hash search
/// ([Insn::HashSearchDecide]).
///
/// The statement searches the table with its other access first. It adds
/// the cost that these searches have above the cost of the same number of
/// searches of the hash table, and it builds the hash table when the sum has
/// reached the cost of the build. From then on, a search of the hash table
/// replaces each search with the other access.
///
/// This is the rule of the ski rental problem: rent until the rent that is
/// paid is the price, then buy. The statement then pays at most two times
/// the cost of the best choice that knows the number of searches, whatever
/// that number is. Thus the moment of the build does not depend on the
/// estimate of the rows of the tables before. The rule is a decision of
/// this implementation, and its text was not read from a source.
///
/// The statement measures the two parts of the cost of a search of a B-tree
/// that the optimizer cannot estimate well, with counts of the cursors of
/// the other access:
///
/// - The pages that a cursor read from outside the page cache
///   (`BTreeCursor::page_reads`). They are few when the B-tree is in the
///   page cache, and when the statement searches for keys in the order of
///   the B-tree.
/// - The searches of a cursor that started at the root page
///   (`BTreeCursor::root_searches`). A search for a key of the leaf page
///   that the cursor is on does not start there and costs much less. The
///   cursor of the table does one search for each row that an index search
///   gives, also for a row that fails a condition of the table. The hash
///   table has only the rows that pass these conditions.
///
/// The costs have the unit of the cost model of the optimizer, times
/// [HashSearchBuildRule::COST_UNIT].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashSearchBuildRule {
    /// The cost of the build: the scan of the table and the insert of each
    /// row.
    pub(crate) build_cost: u64,
    /// The part of the cost of one search with the other access that the
    /// statement does not measure: the rows of a scan of the table. It is 0
    /// for a search of a B-tree.
    pub(crate) other_search_cost: u64,
    /// The cost of one search of the hash table, with its rows.
    pub(crate) hash_search_cost: u64,
    /// The cost of one page that a cursor of the other access reads from
    /// outside the page cache.
    pub(crate) page_read_cost: u64,
    /// The cost of one search of a cursor of the other access that starts at
    /// the root page.
    pub(crate) root_search_cost: u64,
}

impl HashSearchBuildRule {
    /// The number that a cost of 1.0 of the cost model has in a rule.
    pub(crate) const COST_UNIT: f64 = 1e6;

    /// The statement looks at the counts of the cursors one time for this
    /// number of searches. The check costs about as much as one search of a
    /// hash table, so it adds less than 2% to the cheapest searches, and the
    /// build comes at most this number of searches late.
    const SEARCHES_BETWEEN_CHECKS: u64 = 64;

    /// The cost that `searches` searches with the other access had above
    /// the same number of searches of the hash table, when the cursors of
    /// the other access read `page_reads` pages from outside the page cache
    /// and started `root_searches` searches at the root page.
    fn cost_above_hash_searches(&self, searches: u64, page_reads: u64, root_searches: u64) -> u64 {
        searches
            .saturating_mul(self.other_search_cost)
            .saturating_add(page_reads.saturating_mul(self.page_read_cost))
            .saturating_add(root_searches.saturating_mul(self.root_search_cost))
            .saturating_sub(searches.saturating_mul(self.hash_search_cost))
    }

    /// The number of searches that the statement runs with the other access
    /// before it looks at the counts again, after `searches` searches with
    /// the counts `page_reads` and `root_searches`. `None` when the cost of
    /// these searches has reached the cost of the build.
    pub(super) fn searches_to_next_check(
        &self,
        searches: u64,
        page_reads: u64,
        root_searches: u64,
    ) -> Option<u64> {
        let cost = self.cost_above_hash_searches(searches, page_reads, root_searches);
        let remaining = self.build_cost.checked_sub(cost).filter(|cost| *cost > 0)?;
        Some(
            match self.other_search_cost.saturating_sub(self.hash_search_cost) {
                0 => Self::SEARCHES_BETWEEN_CHECKS,
                // The part of the cost that the statement does not measure
                // reaches the cost of the build after this number of
                // searches.
                search_cost => remaining
                    .div_ceil(search_cost)
                    .min(Self::SEARCHES_BETWEEN_CHECKS),
            },
        )
    }
}

/// Data for HashSearchDecide instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct HashSearchDecideData {
    /// The register that is not 0 when the hash table is built.
    pub(crate) use_hash_reg: usize,
    /// The register that counts down the searches to the next run of the
    /// instruction.
    pub(crate) countdown_reg: usize,
    /// The register with the number of searches that the statement ran or
    /// started with the other access.
    pub(crate) searches_reg: usize,
    /// The cursors of the other access of the table.
    pub(crate) cursors: Vec<CursorID>,
    pub(crate) rule: HashSearchBuildRule,
    /// Where to jump when the hash table is built.
    pub(crate) pc_if_hash: BranchOffset,
    /// Where to jump when the statement searches with the other access.
    pub(crate) pc_if_other: BranchOffset,
}

/// Key columns of a seek that use `IS` instead of `=`, so NULL may match in
/// them. Most seeks have no such columns, so the empty mask is a null pointer
/// and only IS-seeks allocate (boxed to keep Insn small).
///
/// Build it from a `BitSet` via `From`; that keeps the invariant that the
/// inner option is `None` exactly when the mask is empty.
#[derive(Debug, Clone, Default)]
pub struct NullMatchingMask(Option<Box<BitSet>>);

impl NullMatchingMask {
    /// Returns true if key column `idx` uses `IS`, so NULL may match in it.
    pub fn get(&self, idx: usize) -> bool {
        self.0.as_ref().is_some_and(|mask| mask.get(idx))
    }

    /// Returns true if no key column uses `IS`.
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }
}

impl From<BitSet> for NullMatchingMask {
    fn from(mask: BitSet) -> Self {
        Self((!mask.is_empty()).then(|| Box::new(mask)))
    }
}

/// Data for RenameTable instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct RenameTableData {
    pub db: usize,
    pub(crate) namespace: NamespaceId,
    pub from: String,
    pub to: String,
}

/// Data for SequenceComputeNext instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct SequenceComputeNextData {
    pub db: usize,
    pub(crate) namespace: NamespaceId,
    pub(crate) seq_name: String,
    pub(crate) in_value_reg: usize,
    pub(crate) in_is_called_reg: usize,
    pub(crate) was_empty_reg: usize,
    pub(crate) out_value_reg: usize,
}

/// Data for DropColumn instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct DropColumnData {
    pub db: usize,
    pub(crate) namespace: NamespaceId,
    pub table: String,
    pub(crate) column_index: usize,
    /// What the dialect stores for the table without the column
    /// ([`crate::schema::BTreeTable::stored_definition`]).
    pub(crate) stored_definition: StoredDefinition,
}

/// Data for SetColumn instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct SetColumnData {
    pub db: usize,
    pub(crate) namespace: NamespaceId,
    pub table: String,
    /// The position of `column`. A new column goes after the last one.
    pub(crate) column_index: usize,
    pub column: Column,
    pub(crate) check_constraints: Vec<CheckConstraint>,
    pub(crate) foreign_keys: Vec<Arc<ForeignKey>>,
    /// What the dialect stores for the table with the column
    /// ([`crate::schema::BTreeTable::stored_definition`]).
    pub(crate) stored_definition: StoredDefinition,
}

/// Data for AddConstraint instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct AddConstraintData {
    pub db: usize,
    pub(crate) namespace: NamespaceId,
    pub table: String,
    /// The UNIQUE sets, foreign keys and CHECK constraints of the table with
    /// the added constraint, as a load of the new table SQL reads them.
    pub(crate) unique_sets: crate::alloc::Vec<UniqueSet>,
    pub(crate) foreign_keys: crate::alloc::Vec<Arc<ForeignKey>>,
    pub(crate) check_constraints: crate::alloc::Vec<CheckConstraint>,
    /// The automatic index of an added UNIQUE constraint, without its root
    /// page, and the register that has the root page.
    pub(crate) automatic_index: Option<(Arc<Index>, usize)>,
    /// What the dialect stores for the table with the constraint
    /// ([`crate::schema::BTreeTable::stored_definition`]).
    pub(crate) stored_definition: StoredDefinition,
}

/// Data for AlterColumn instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct AlterColumnData {
    pub db: usize,
    pub(crate) namespace: NamespaceId,
    pub table: String,
    pub(crate) column_index: usize,
    pub(crate) definition: crate::ast::ColumnDefinition,
    pub(crate) rename: bool,
    pub(crate) rewritten_triggers: Vec<(NamespaceRef, String, String)>,
    pub(crate) renamed_index_methods:
        Vec<(String, Arc<dyn crate::index_method::IndexMethodAttachment>)>,
}

/// Data for IntegrityCk instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct IntegrityCkData {
    pub db: usize,
    pub(crate) max_errors: usize,
    pub(crate) roots: Vec<i64>,
    pub(crate) dropped_roots: Vec<i64>,
    pub(crate) message_register: usize,
}

/// Data for AddSequence instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct AddSequenceData {
    pub db: usize,
    pub(crate) namespace: NamespaceId,
    /// The sequence to add to the schema of `namespace`.
    pub sequence: Sequence,
}

/// Data for SorterOpen instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct SorterOpenData {
    pub cursor_id: CursorID, // P1
    pub columns: usize,      // P2
    /// Combined order, collation, and nulls ordering per column.
    pub(crate) order_collations_nulls:
        crate::alloc::Vec<(SortOrder, CollationSeq, Option<crate::ast::NullsOrder>)>,
}

/// Data for AggStep instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct AggStepData {
    pub(crate) acc_reg: usize,
    pub col: usize,
    /// The register of the second argument of the aggregate: the delimiter of group_concat, the
    /// value of a JSON object, or the fraction of a percentile.
    pub(crate) delimiter: usize,
    pub func: AccumulatorFunc,
    /// The collation MIN, MAX, mode and percentile compare the argument with.
    /// BINARY for the aggregates that do not compare values.
    pub collation: CollationSeq,
    /// For MIN and MAX: a register that the step sets to 1 when the row keeps
    /// the minimum or maximum of an earlier row, and to 0 otherwise. Bare
    /// columns of the query take their values from the rows where it is 0,
    /// as SQLite's OP_CollSeq register does. None for the other aggregates.
    pub(crate) minmax_keeps_best_reg: Option<usize>,
}

/// Which of SUM, TOTAL, or AVG an `IvmSumFinalize` instruction computes. The
/// three share one linear state (see `IvmSumData`); only the finalize step
/// tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmSumKind {
    Sum,
    Total,
    Avg,
}

/// Incremental-view state for SUM/TOTAL/AVG (boxed to keep Insn small).
///
/// A materialized view must equal a fresh evaluation of its defining SELECT
/// over the table's current rows, so this state combines by plain addition,
/// with no sticky flag that survives a retraction it should not. A row is
/// added `weight` times: its z-set weight, negative for a retraction. See
/// "Divergences from DBSP" in docs/ivm-vdbe-rewrite-writeup.md.
///
/// Fields:
/// - `int_wrapped`/`int_wrap_count`: the exact sum of every live INTEGER (or
///   integer-valued TEXT) contribution, stored as `int_wrapped + int_wrap_count
///   * 2^64` so an i64 overflow is still exactly undone by a later retraction.
/// - `float_sum`/`float_err`: the Kahan-Babuska-Neumaier running sum of every
///   live non-integer contribution (REAL, or TEXT/BLOB that sum() treats as
///   approximate).
/// - `non_int_count`: count of live non-integer contributions; decides
///   whether SUM's result is INTEGER or REAL.
/// - `non_null_count`: count of live non-NULL contributions; decides the
///   empty-group result and AVG's divisor.
#[derive(Debug, Clone)]
pub struct IvmSumData {
    pub(crate) arg_reg: usize,
    /// The row's z-set weight: an integer, negative for a retraction.
    pub(crate) weight_reg: usize,
    pub(crate) int_wrapped_reg: usize,
    pub(crate) int_wrap_count_reg: usize,
    pub(crate) float_sum_reg: usize,
    pub(crate) float_err_reg: usize,
    pub(crate) non_int_count_reg: usize,
    pub(crate) non_null_count_reg: usize,
}

/// Data for the `IvmSumFinalize` instruction (boxed to keep Insn small): the
/// same state fields as `IvmSumData`, minus the row's argument and weight,
/// plus which function to compute and where to write the result.
#[derive(Debug, Clone)]
pub struct IvmSumFinalizeData {
    pub kind: IvmSumKind,
    pub(crate) int_wrapped_reg: usize,
    pub(crate) int_wrap_count_reg: usize,
    pub(crate) float_sum_reg: usize,
    pub(crate) float_err_reg: usize,
    pub(crate) non_int_count_reg: usize,
    pub(crate) non_null_count_reg: usize,
    pub(crate) dest_reg: usize,
}

/// Data for HashDistinct instruction (boxed to keep Insn small).
#[derive(Debug, Clone)]
pub struct HashDistinctData {
    pub(crate) hash_table_id: usize,
    pub(crate) key_start_reg: usize,
    pub(crate) num_keys: usize,
    pub(crate) collations: Vec<CollationSeq>,
    pub(crate) target_pc: BranchOffset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClearBtreeCount {
    Nothing,
    RowsWritten,
    ChangesAndRowsWritten,
}

#[derive(Debug, Clone)]
pub struct ConstraintInfo {
    pub kind: crate::ConstraintKind,
    pub(crate) constraint_name: Option<String>,
    pub(crate) index: Option<Arc<Index>>,
    /// The table of the constraint. A [Name] keeps a name of up to 24 bytes
    /// inline.
    pub(crate) table_name: Name,
    /// The columns of the constraint. Most constraints have one column, so
    /// the list keeps one name inline.
    pub(crate) column_names: smallvec::SmallVec<[Name; 1]>,
    /// The registers of the values that the error reports. A register index
    /// fits in 32 bits, so a key or a row of up to four columns fits inline,
    /// in the size of a list of two `usize` indices.
    pub(crate) violation_regs: smallvec::SmallVec<[u32; 4]>,
    /// Whether `violation_regs` hold the whole row, which PostgreSQL shows
    /// as "Failing row contains", and not the key of `column_names`. The
    /// names of the columns of the row are not kept: only the translation
    /// reads them, see `emit_typed_constraint_values_output`.
    pub(crate) row_values: bool,
    /// The side of the foreign key, for a foreign key constraint. It is
    /// boxed, because few constraints are foreign keys, and inline it makes
    /// each constraint 48 bytes larger.
    pub(crate) foreign_key: Option<Box<crate::ForeignKeyViolation>>,
}

impl ConstraintInfo {
    /// The violation names the table by its mangled name, so that a dialect with
    /// namespaces can find it.
    pub(crate) fn primary_key<'a>(
        namespace: crate::namespace::NamespaceId,
        table: &str,
        name: Option<String>,
        cols: impl IntoIterator<Item = &'a str>,
        regs: impl IntoIterator<Item = usize>,
    ) -> Self {
        Self {
            kind: crate::ConstraintKind::PrimaryKey,
            constraint_name: name,
            index: None,
            table_name: Name::exact_str(&crate::namespace::mangle_name(namespace, table)),
            column_names: cols.into_iter().map(Name::exact_str).collect(),
            violation_regs: Self::violation_regs(regs),
            row_values: false,
            foreign_key: None,
        }
    }

    /// Collects the registers of the values that a constraint error reports.
    pub(crate) fn violation_regs(
        regs: impl IntoIterator<Item = usize>,
    ) -> smallvec::SmallVec<[u32; 4]> {
        regs.into_iter()
            .map(|reg| u32::try_from(reg).expect("a register index fits in 32 bits"))
            .collect()
    }

    /// As [Self::primary_key].
    pub(crate) fn unique_index(
        namespace: crate::namespace::NamespaceId,
        table: &BTreeTable,
        index: &Arc<Index>,
        regs: impl IntoIterator<Item = usize>,
    ) -> Self {
        let kind = if table.is_primary_key_index(index) {
            crate::ConstraintKind::PrimaryKey
        } else {
            crate::ConstraintKind::Unique
        };
        Self {
            kind,
            constraint_name: index.constraint_name().map(str::to_owned),
            index: Some(index.clone()),
            table_name: Name::exact_str(&crate::namespace::mangle_name(
                namespace,
                &table.name.rules().key(table.name.as_str()),
            )),
            column_names: index
                .columns
                .iter()
                .map(|col| Name::exact_str(&col.name))
                .collect(),
            violation_regs: Self::violation_regs(regs),
            row_values: false,
            foreign_key: None,
        }
    }

    pub(crate) fn not_null(table: &str, col: &str) -> Self {
        Self {
            kind: crate::ConstraintKind::NotNull,
            constraint_name: None,
            index: None,
            table_name: Name::exact_str(table),
            column_names: smallvec::smallvec![Name::exact_str(col)],
            violation_regs: smallvec::SmallVec::new(),
            row_values: false,
            foreign_key: None,
        }
    }

    /// A CHECK constraint, with the registers of the whole row.
    pub fn check(table: &str, name: Option<String>, regs: impl IntoIterator<Item = usize>) -> Self {
        let violation_regs = Self::violation_regs(regs);
        Self {
            kind: crate::ConstraintKind::Check,
            constraint_name: name,
            index: None,
            table_name: Name::exact_str(table),
            column_names: smallvec::SmallVec::new(),
            row_values: !violation_regs.is_empty(),
            violation_regs,
            foreign_key: None,
        }
    }

    /// A child row references a key that no row of `parent_table` has.
    pub(crate) fn fk<'a>(
        child_table: &str,
        name: Option<String>,
        cols: impl IntoIterator<Item = &'a str>,
        regs: impl IntoIterator<Item = usize>,
        parent_table: String,
    ) -> Self {
        Self {
            kind: crate::ConstraintKind::ForeignKey,
            constraint_name: name,
            index: None,
            table_name: Name::exact_str(child_table),
            column_names: cols.into_iter().map(Name::exact_str).collect(),
            violation_regs: Self::violation_regs(regs),
            row_values: false,
            foreign_key: Some(Box::new(crate::ForeignKeyViolation::MissingParent {
                parent_table,
            })),
        }
    }
}

/// What an `FkCounter` instruction counts.
#[derive(Debug, Clone)]
pub enum FkCount {
    /// Adds one for a child row without its parent, or for a removed parent
    /// key that a child row still references. Unless a later step takes the
    /// count back, the end of the statement (or COMMIT, for a deferred key)
    /// fails. `info` names the key when the error can report it.
    Violation { info: Option<Box<ConstraintInfo>> },
    /// Adds one for a child row that the CASCADE, SET NULL or SET DEFAULT
    /// action of its key changes later in the statement. The action takes the
    /// count back, so the end of the statement does not report it.
    PendingAction,
    /// Takes back one count, for a violation that a step repairs.
    Repair,
}

impl FkCount {
    /// The change to the counter.
    pub(super) fn delta(&self) -> isize {
        match self {
            Self::Violation { .. } | Self::PendingAction => 1,
            Self::Repair => -1,
        }
    }
}

/// The counter that an `FkCounter` or `FkIfZero` instruction uses. The
/// statement chooses it from the kind of the key and from `PRAGMA
/// defer_foreign_keys` when it is prepared, and a change of the pragma
/// prepares the statement again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FkCounterKind {
    /// The counter of the statement, for an immediate key while the pragma is
    /// OFF. The end of the statement fails while it is above zero.
    Statement,
    /// A counter of the transaction. COMMIT fails while the sum of the two
    /// counters of the transaction is above zero.
    Transaction(DeferredFkCounter),
}

/// A foreign key counter of the transaction.
///
/// A decrement changes only the counter of its key, and its guard reads only
/// that counter. So a repair of one kind of key cannot take back a violation
/// of the other kind. SQLite (3.54) counts all violations in its second
/// counter while the pragma is ON, so in SQLite a statement that removes a
/// row that no statement counted can take back the count of a deferred key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeferredFkCounter {
    /// For DEFERRABLE INITIALLY DEFERRED keys, also while the pragma is ON.
    /// SQLite's `nDeferredCons`.
    DeferredKeys,
    /// For immediate keys whose check `PRAGMA defer_foreign_keys` defers to
    /// COMMIT. SQLite calls these deferred immediate constraints
    /// (`nDeferredImmCons`), but SQLite also counts deferred keys there while
    /// the pragma is ON.
    ImmediateKeys,
}

// The opcodes the dispatch loop matches directly come first.
#[repr(u8)]
#[derive(Description, Debug, Clone, EnumDiscriminants)]
#[strum_discriminants(vis(pub(crate)))]
#[strum_discriminants(derive(VariantArray, EnumCount, FromRepr))]
#[strum_discriminants(name(InsnVariants))]
pub enum Insn {
    /// Advance the cursor to the next row.
    Next {
        cursor_id: CursorID,
        pc_if_next: BranchOffset,
        /// True when this step is part of a full table scan (a loop over the
        /// whole table with no index or rowid constraint). Only these steps
        /// count toward SQLITE_STMTSTATUS_FULLSCAN_STEP, matching SQLite,
        /// which tags the opcode with P5 at codegen time.
        fullscan: bool,
        is_index: bool,
    },

    /// Emit a row of results.
    ResultRow {
        start_reg: usize, // P1
        count: usize,     // P2
    },

    /// Read a column from the current row of the cursor.
    Column {
        cursor_id: CursorID,
        column: usize,
        dest: usize,
        default: Option<Value>,
    },

    /// Read `defaults.len()` consecutive columns starting at `start_column` from the current row
    /// of the cursor into consecutive registers starting at `dest`.
    ColumnRange {
        cursor_id: CursorID,
        start_column: usize,
        dest: usize,
        // this can't be a SmallVec because it would make the enum too large.
        defaults: Vec<Option<Value>>,
    },

    /// Read the rowid of the current row.
    RowId {
        cursor_id: CursorID,
        dest: usize,
    },

    Prev {
        cursor_id: CursorID,
        pc_if_prev: BranchOffset,
        /// See [Insn::Next::fullscan].
        fullscan: bool,
        /// See [Insn::Next::is_index].
        is_index: bool,
    },
    /// Compare two registers and jump to the given PC if they are equal.
    Eq {
        lhs: usize,
        rhs: usize,
        target_pc: BranchOffset,
        /// CmpInsFlags are nulleq (null = null) or jump_if_null.
        ///
        /// jump_if_null jumps if either of the operands is null. Used for "jump when false" logic.
        /// Eg. "SELECT * FROM users WHERE id = NULL" becomes:
        /// <JUMP TO NEXT ROW IF id != NULL>
        /// Without the jump_if_null flag it would not jump because the logical comparison "id != NULL" is never true.
        /// This flag indicates that if either is null we should still jump.
        flags: CmpInsFlags,
        collation: CollationSeq,
    },
    /// Compare two registers and jump to the given PC if they are not equal.
    Ne {
        lhs: usize,
        rhs: usize,
        target_pc: BranchOffset,
        /// CmpInsFlags are nulleq (null = null) or jump_if_null.
        ///
        /// jump_if_null jumps if either of the operands is null. Used for "jump when false" logic.
        flags: CmpInsFlags,
        collation: CollationSeq,
    },
    /// Compare two registers and jump to the given PC if the left-hand side is less than the right-hand side.
    Lt {
        lhs: usize,
        rhs: usize,
        target_pc: BranchOffset,
        /// jump_if_null: Jump if either of the operands is null. Used for "jump when false" logic.
        flags: CmpInsFlags,
        collation: CollationSeq,
    },
    Le {
        lhs: usize,
        rhs: usize,
        target_pc: BranchOffset,
        /// jump_if_null: Jump if either of the operands is null. Used for "jump when false" logic.
        flags: CmpInsFlags,
        collation: CollationSeq,
    },
    /// Compare two registers and jump to the given PC if the left-hand side is greater than the right-hand side.
    Gt {
        lhs: usize,
        rhs: usize,
        target_pc: BranchOffset,
        /// jump_if_null: Jump if either of the operands is null. Used for "jump when false" logic.
        flags: CmpInsFlags,
        collation: CollationSeq,
    },
    /// Compare two registers and jump to the given PC if the left-hand side is greater than or equal to the right-hand side.
    Ge {
        lhs: usize,
        rhs: usize,
        target_pc: BranchOffset,
        /// jump_if_null: Jump if either of the operands is null. Used for "jump when false" logic.
        flags: CmpInsFlags,
        collation: CollationSeq,
    },
    /// Jump to target_pc if r\[reg\] != 0 or (r\[reg\] == NULL && r\[jump_if_null\] != 0)
    If {
        reg: usize,              // P1
        target_pc: BranchOffset, // P2
        /// P3. If r\[reg\] is null, jump iff r\[jump_if_null\] != 0
        jump_if_null: bool,
    },
    /// Jump to target_pc if r\[reg\] != 0 or (r\[reg\] == NULL && r\[jump_if_null\] != 0)
    IfNot {
        reg: usize,              // P1
        target_pc: BranchOffset, // P2
        /// P3. If r\[reg\] is null, jump iff r\[jump_if_null\] != 0
        jump_if_null: bool,
    },
    /// Branch to the given PC.
    Goto {
        target_pc: BranchOffset,
    },
    /// Stores the current program counter into register 'return_reg' then jumps to address target_pc.
    Gosub {
        target_pc: BranchOffset,
        return_reg: usize,
    },
    /// Returns to the program counter stored in register 'return_reg'.
    /// If can_fallthrough is true, fall through to the next instruction
    /// if return_reg does not contain an integer value. Otherwise raise an error.
    Return {
        return_reg: usize,
        can_fallthrough: bool,
    },
    /// Write an integer value into a register.
    Integer {
        value: i64,
        dest: usize,
    },

    /// Initialize the program state and jump to the given PC.
    Init {
        target_pc: BranchOffset,
    },
    /// Write a NULL into register dest. If dest_end is Some, then also write NULL into register dest_end and every register in between dest and dest_end. If dest_end is not set, then only register dest is set to NULL.
    Null {
        dest: usize,
        dest_end: Option<usize>,
    },
    /// Mark the beginning of a subroutine tha can be entered in-line. This opcode is identical to Null
    /// it has a different name only to make the byte code easier to read and verify
    BeginSubrtn {
        dest: usize,
        dest_end: Option<usize>,
    },
    /// Move the cursor P1 to a null row. Any Column operations that occur while the cursor is on the null row will always write a NULL.
    NullRow {
        cursor_id: CursorID,
    },
    /// If the cursor is on a null row, write NULL to `dest` and jump.
    /// This instruction does nothing for an unopened cursor.
    IfNullRow {
        cursor_id: CursorID,
        target_pc: BranchOffset,
        dest: usize,
    },
    /// Add two registers and store the result in a third register.
    Add {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Subtract rhs from lhs and store in dest
    Subtract {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Multiply two registers and store the result in a third register.
    Multiply {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Updates the value of register dest_reg to the maximum of its current
    /// value and the value in src_reg.
    ///
    ///    - dest_reg = max(int(dest_reg), int(src_reg))
    ///
    /// Both registers are converted to integers before the comparison.
    MemMax {
        dest_reg: usize, // P1
        src_reg: usize,  // P2
    },
    /// Divide lhs by rhs and store the result in a third register.
    Divide {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Compare two vectors of registers in reg(P1)..reg(P1+P3-1) (call this vector "A") and in reg(P2)..reg(P2+P3-1) ("B"). Save the result of the comparison for use by the next Jump instruct.
    Compare {
        start_reg_a: usize,
        start_reg_b: usize,
        count: usize,
        key_info: Vec<KeyInfo>,
    },
    /// Place the result of rhs bitwise AND lhs in third register.
    BitAnd {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Place the result of rhs bitwise OR lhs in third register.
    BitOr {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Place the result of bitwise NOT register P1 in dest register.
    BitNot {
        reg: usize,
        dest: usize,
    },
    /// Checkpoint the database (applying wal file content to database file).
    Checkpoint {
        database: usize,                 // checkpoint database P1
        checkpoint_mode: CheckpointMode, // P2 checkpoint mode
        dest: usize,                     // P3 checkpoint result
    },
    /// Divide lhs by rhs and place the remainder in dest register.
    Remainder {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Jump to the instruction at address P1, P2, or P3 depending on whether in the most recent Compare instruction the P1 vector was less than, equal to, or greater than the P2 vector, respectively.
    Jump {
        target_pc_lt: BranchOffset,
        target_pc_eq: BranchOffset,
        target_pc_gt: BranchOffset,
    },
    /// Move the P3 values in register P1..P1+P3-1 over into registers P2..P2+P3-1. Registers P1..P1+P3-1 are left holding a NULL. It is an error for register ranges P1..P1+P3-1 and P2..P2+P3-1 to overlap. It is an error for P3 to be less than 1.
    Move {
        source_reg: usize,
        dest_reg: usize,
        count: usize,
    },
    /// If the given register is a positive integer, decrement it by decrement_by and jump to the given PC.
    IfPos {
        reg: usize,
        target_pc: BranchOffset,
        decrement_by: usize,
    },
    /// If the given register is not NULL, jump to the given PC.
    NotNull {
        reg: usize,
        target_pc: BranchOffset,
    },
    /// Compute a hash on num_keys registers starting with `r[key_reg]`. Check to see if that hash
    /// is found in the bloom filter associated with the cursor/hash_table. If it is not present
    /// then jump to target_pc. Otherwise fall through.
    /// False negatives are harmless. It is always safe to fall through, even if the value is
    /// in the bloom filter. A false negative causes more CPU cycles to be used, but it should
    /// still yield the correct answer. However, an incorrect answer may well arise from a
    /// false positive - if the jump is taken when it should fall through.
    Filter {
        cursor_id: CursorID,
        /// Jump target if bloom filter says "definitely not present"
        target_pc: BranchOffset,
        /// Start register containing the key(s) to check
        key_reg: usize,
        /// Number of key registers to hash together
        num_keys: usize,
    },
    /// Compute a hash on num_keys registers starting with `r[key_reg]` and add that hash to
    /// the bloom filter associated with the cursor/hash_table.
    FilterAdd {
        cursor_id: CursorID,
        key_reg: usize,
        num_keys: usize,
    },
    // Compare two registers and jump to the given PC if the left-hand side is less than or equal to the right-hand side.
    /// Open a cursor for reading.
    OpenRead {
        cursor_id: CursorID,
        root_page: PageIdx,
        db: usize,
    },

    /// Open a cursor for a virtual table.
    VOpen {
        cursor_id: CursorID,
    },

    /// Create a new virtual table.
    VCreate {
        module_name: usize, // P1: Name of the module that contains the virtual table implementation
        table_name: usize,  // P2: Name of the virtual table
        args_reg: Option<usize>,
    },

    /// Initialize the position of the virtual table cursor.
    VFilter {
        cursor_id: CursorID,
        pc_if_empty: BranchOffset,
        arg_count: usize,
        args_reg: usize,
        idx_str: Option<usize>,
        idx_num: usize,
    },

    /// Read a column from the current row of the virtual table cursor.
    VColumn {
        cursor_id: CursorID,
        column: usize,
        dest: usize,
    },

    /// `VUpdate`: Virtual Table Insert/Update/Delete Instruction
    VUpdate {
        cursor_id: usize,     // P1: Virtual table cursor number
        arg_count: usize,     // P2: Number of arguments in argv[]
        start_reg: usize,     // P3: Start register for argv[]
        conflict_action: u16, // P4: Conflict resolution flags
    },

    /// Advance the virtual table cursor to the next row.
    /// TODO: async
    VNext {
        cursor_id: CursorID,
        pc_if_next: BranchOffset,
    },

    /// P4 is the name of a virtual table in database P1. Call the xDestroy method of that table.
    VDestroy {
        /// Name of a virtual table being destroyed
        table_name: String,
        ///  The database within which this virtual table needs to be destroyed (P1).
        db: usize,
    },
    VBegin {
        /// The database within which this virtual table transaction needs to begin (P1).
        cursor_id: CursorID,
    },
    VRename {
        /// The database within which this virtual table needs to be renamed (P1).
        cursor_id: CursorID,
        /// New name of the virtual table (P2).
        new_name_reg: usize,
    },

    /// Open a cursor for a pseudo-table that contains a single row.
    OpenPseudo {
        cursor_id: CursorID,
        content_reg: usize,
        num_fields: usize,
    },

    /// Rewind the cursor to the beginning of the B-Tree.
    Rewind {
        cursor_id: CursorID,
        pc_if_empty: BranchOffset,
    },

    Last {
        cursor_id: CursorID,
        pc_if_empty: BranchOffset,
    },

    /// Jump if the value is NULL or has type `value_type`. The value is the
    /// one in `reg`, except when `column` names a cursor and a record column
    /// that the cursor's current row stores: then the serial type in the
    /// record header gives the type, as in SQLite's OP_IsType. A NaN REAL
    /// reads into a register as NULL, so only the header shows it is a REAL.
    IsType {
        reg: usize,
        column: Option<(CursorID, usize)>,
        target_pc: BranchOffset,
        value_type: crate::types::ValueType,
    },

    TypeCheck {
        start_reg: usize, // P1
        count: usize,     // P2
        /// Check generated columns after their values have been computed.
        check_generated: bool, // P3
        table_reference: Arc<BTreeTable>, // P4
    },

    /// Read `registers[amount]` bytes at `registers[offset]` within column `column`
    /// of the cursor's current table row into `dest` (as a blob), following overflow
    /// pages. The VDBE backing for sqlite3_blob_read: byte-level payload access
    /// without materializing the whole value. Stores NULL into `dest` when the
    /// handle expired (the row was written after the cursor pinned it): expiry is a
    /// per-operation failure in SQLite (SQLITE_ABORT), not a program abort, so the
    /// paused blob program and its transaction must stay alive.
    BlobRead {
        cursor: CursorID,
        column: usize,
        offset: usize,
        amount: usize,
        dest: usize,
    },
    /// Write the blob in `src` at `registers[offset]` within column `column` of the
    /// cursor's current table row, in place across the local page and overflow chain.
    /// The VDBE backing for sqlite3_blob_write; cannot change the value's size.
    /// Stores 1 into `dest` on success, or NULL when the handle expired (see
    /// BlobRead) — expiry must not abort the program, because writes made before it
    /// belong to the paused program's transaction and must survive to commit.
    BlobWrite {
        cursor: CursorID,
        column: usize,
        offset: usize,
        src: usize,
        dest: usize,
    },
    /// Store the byte length of column `column` of the cursor's current table row
    /// into `dest`, erroring unless the value is byte-addressable (TEXT or BLOB).
    /// The VDBE backing for sqlite3_blob_open's length and type validation, run by
    /// the same program that holds the row's cursor so the answer cannot go stale.
    BlobLen {
        cursor: CursorID,
        column: usize,
        dest: usize,
    },
    // Make a record and write it to destination register.
    MakeRecord {
        start_reg: u32, // P1
        count: u32,     // P2
        dest_reg: u32,  // P3
        /// The name of the index of the record, for EXPLAIN. Most names are
        /// short, so the name is kept inline.
        index_name: Option<CompactString>,
        /// One affinity character for each column. Most tables have few
        /// columns, so the string is kept inline.
        affinity_str: Option<CompactString>,
    },

    /// Halt the program.
    Halt {
        constraint_info: Option<Box<ConstraintInfo>>,
        err_code: usize,
        /// Most descriptions are short, such as the `table.column` of a
        /// constraint, so the text is kept inline.
        description: CompactString,
        /// What the halt does with its error. A halt without an error
        /// (`err_code` 0) only reads it for `RAISE(IGNORE)`.
        on_error: HaltAction,
        /// If set, read the error description from this register instead of
        /// the static `description` field (used by RAISE with expression messages).
        description_reg: Option<u32>,
    },

    /// Halt the program if P3 is null.
    HaltIfNull {
        constraint_info: Option<Box<ConstraintInfo>>,
        target_reg: usize, // P3
        /// The `table.column` of the constraint. Most are short, so the text
        /// is kept inline.
        description: CompactString, // p4
        err_code: usize,   // p1
        /// The action of the NOT NULL error (see `LimboError::error_action`).
        on_error: crate::error::ErrorAction, // p2
    },

    /// Fail the statement because a row it writes fails a condition of a
    /// row-level security policy.
    RowSecurityViolation {
        denial: Box<crate::security::permission::PermissionDenied>,
    },

    /// Fail the statement if the role that runs it does not have every
    /// privilege that the statement needs on a relation. The statement runs
    /// this each time it starts, after its transactions start.
    CheckPermissions {
        relation: Box<crate::security::permission::RelationPermissions>,
    },

    /// Fail the statement with [crate::LimboError::NotSupported], because
    /// it needs what Turso cannot do as its dialect requires.
    NotSupported {
        message: String,
    },

    /// Start a transaction.
    Transaction {
        db: usize,                // p1
        tx_mode: TransactionMode, // p2
        schema_cookie: u32,       // p3
    },

    /// Set database auto-commit mode and potentially rollback.
    /// On BEGIN (`auto_commit: false`), `concurrent` records that the
    /// transaction was started with BEGIN CONCURRENT: like BEGIN DEFERRED
    /// it opens nothing by itself, and the first statement materializes
    /// the MVCC transaction in concurrent mode.
    AutoCommit {
        auto_commit: bool,
        rollback: bool,
        concurrent: bool,
        /// True when this AutoCommit starts a READ ONLY transaction (auto_commit=false).
        /// Ignored for commit/rollback (auto_commit=true).
        read_only: bool,
    },

    /// Execute a named savepoint operation.
    Savepoint {
        op: SavepointOp,
        name: String,
    },

    /// Invoke a trigger or foreign-key action subprogram.
    ///
    /// According to SQLite documentation (<https://sqlite.org/opcode.html>):
    /// "The Program opcode invokes the trigger subprogram. The Program instruction
    /// allocates and initializes a fresh register set for each invocation of the
    /// subprogram, so subprograms can be reentrant and recursive. The Param opcode
    /// is used by subprograms to access content in registers of the calling bytecode program."
    Program {
        /// For each parameter of the subprogram, the parent register that
        /// holds its value. The parent lends its registers to the subprogram
        /// for each step, and the [Insn::Param] opcodes of the subprogram
        /// read its parameters there.
        param_registers: Arc<[usize]>,
        program: Subprogram,
        /// Jump target when RAISE(IGNORE) fires in the subprogram.
        /// Points to the "skip this row" address in the parent program.
        ignore_jump_target: BranchOffset,
    },

    /// Copy the current VM change counter to the connection-level counters, then reset it.
    /// SQLite emits this between trigger-body DML statements so `changes()` and
    /// `total_changes()` observe the just-completed statement without leaking into the next one.
    ResetCount,

    /// Expire the prepared statements of the connection, as SQLite's
    /// `OP_Expire` with P1 = 0 does. A statement that was prepared before
    /// prepares again before its next run. A PRAGMA that changes a compiled
    /// flag of the connection runs it.
    Expire,

    /// Write the number of rows the current statement has changed so far into a register.
    /// Emitted at the end of INSERT/UPDATE/DELETE programs when PRAGMA count_changes is on,
    /// followed by a ResultRow that returns the count to the caller.
    ChangeCount {
        dest: usize,
    },

    /// Write a float value into a register
    Real {
        value: f64,
        dest: usize,
    },

    /// If register holds an integer, transform it to a float
    RealAffinity {
        register: usize,
    },

    // Write a string value into a register.
    String8 {
        value: String,
        dest: usize,
    },

    /// Write a blob value into a register.
    Blob {
        value: crate::ValueBlob,
        dest: usize,
    },

    /// Read a complete row of data from the current cursor and write it to the destination register.
    RowData {
        cursor_id: CursorID,
        dest: usize,
    },

    /// Read the rowid of the current row from an index cursor.
    IdxRowId {
        cursor_id: CursorID,
        dest: usize,
    },

    /// Seek to a rowid in the cursor. If not found, jump to the given PC. Otherwise, continue to the next instruction.
    SeekRowid {
        cursor_id: CursorID,
        src_reg: usize,
        target_pc: BranchOffset,
    },
    SeekEnd {
        cursor_id: CursorID,
    },

    /// P1 is an open index cursor and P3 is a cursor on the corresponding table. This opcode does a deferred seek of the P3 table cursor to the row that corresponds to the current row of P1.
    /// This is a deferred seek. Nothing actually happens until the cursor is used to read a record. That way, if no reads occur, no unnecessary I/O happens.
    DeferredSeek {
        index_cursor_id: CursorID,
        table_cursor_id: CursorID,
    },

    /// Complete a pending DeferredSeek before a write that can use only index values.
    FinishSeek {
        cursor_id: CursorID,
    },

    /// If cursor_id refers to an SQL table (B-Tree that uses integer keys), use the value in start_reg as the key.
    /// If cursor_id refers to an SQL index, then start_reg is the first in an array of num_regs registers that are used as an unpacked index key.
    /// Seek to the first index entry that is greater than or equal to the given key. If not found, jump to the given PC. Otherwise, continue to the next instruction.
    SeekGE {
        is_index: bool,
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
        eq_only: bool,
        /// Key columns that use `IS` instead of `=`. NULL may match in these
        /// columns, so the seek must not stop when their key value is NULL.
        null_matching_mask: NullMatchingMask,
    },

    /// If cursor_id refers to an SQL table (B-Tree that uses integer keys), use the value in start_reg as the key.
    /// If cursor_id refers to an SQL index, then start_reg is the first in an array of num_regs registers that are used as an unpacked index key.
    /// Seek to the first index entry that is greater than the given key. If not found, jump to the given PC. Otherwise, continue to the next instruction.
    SeekGT {
        is_index: bool,
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
    },

    /// cursor_id is a cursor pointing to a B-Tree index that uses integer keys, this op writes the value obtained from MakeRecord into the index.
    /// P3 + P4 are for the original column values that make up that key in unpacked (pre-serialized) form.
    /// If P5 has the OPFLAG_APPEND bit set, the cursor is after the last entry (see [Insn::SeekEnd]) and the key goes there.
    /// OPFLAG_NCHANGE bit set, then the change counter is incremented by this instruction. If the OPFLAG_NCHANGE bit is clear, then the change counter is unchanged
    IdxInsert {
        cursor_id: CursorID,
        record_reg: usize, // P2 the register containing the record to insert
        unpacked_start: Option<usize>, // P3 the index of the first register for the unpacked key
        unpacked_count: Option<u32>, // P4 # of unpacked values in the key in P2
        flags: IdxInsertFlags, // TODO: optimization
    },

    /// The P4 register values beginning with P3 form an unpacked index key that omits the PRIMARY KEY. Compare this key value against the index that P1 is currently pointing to, ignoring the PRIMARY KEY or ROWID fields at the end.
    /// If the P1 index entry is greater or equal than the key value then jump to P2. Otherwise fall through to the next instruction.
    // If cursor_id refers to an SQL table (B-Tree that uses integer keys), use the value in start_reg as the key.
    // If cursor_id refers to an SQL index, then start_reg is the first in an array of num_regs registers that are used as an unpacked index key.
    // Seek to the first index entry that is less than or equal to the given key. If not found, jump to the given PC. Otherwise, continue to the next instruction.
    SeekLE {
        is_index: bool,
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
        eq_only: bool,
        /// Key columns that use `IS` instead of `=`. NULL may match in these
        /// columns, so the seek must not stop when their key value is NULL.
        null_matching_mask: NullMatchingMask,
    },

    // If cursor_id refers to an SQL table (B-Tree that uses integer keys), use the value in start_reg as the key.
    // If cursor_id refers to an SQL index, then start_reg is the first in an array of num_regs registers that are used as an unpacked index key.
    // Seek to the first index entry that is less than the given key. If not found, jump to the given PC. Otherwise, continue to the next instruction.
    SeekLT {
        is_index: bool,
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
    },

    // The P4 register values beginning with P3 form an unpacked index key that omits the PRIMARY KEY. Compare this key value against the index that P1 is currently pointing to, ignoring the PRIMARY KEY or ROWID fields at the end.
    // If the P1 index entry is greater or equal than the key value then jump to P2. Otherwise fall through to the next instruction.
    IdxGE {
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
    },

    /// The P4 register values beginning with P3 form an unpacked index key that omits the PRIMARY KEY. Compare this key value against the index that P1 is currently pointing to, ignoring the PRIMARY KEY or ROWID fields at the end.
    /// If the P1 index entry is greater than the key value then jump to P2. Otherwise fall through to the next instruction.
    IdxGT {
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
    },

    /// The P4 register values beginning with P3 form an unpacked index key that omits the PRIMARY KEY. Compare this key value against the index that P1 is currently pointing to, ignoring the PRIMARY KEY or ROWID fields at the end.
    /// If the P1 index entry is lesser or equal than the key value then jump to P2. Otherwise fall through to the next instruction.
    IdxLE {
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
    },

    /// The P4 register values beginning with P3 form an unpacked index key that omits the PRIMARY KEY. Compare this key value against the index that P1 is currently pointing to, ignoring the PRIMARY KEY or ROWID fields at the end.
    /// If the P1 index entry is lesser than the key value then jump to P2. Otherwise fall through to the next instruction.
    IdxLT {
        cursor_id: CursorID,
        start_reg: usize,
        num_regs: usize,
        target_pc: BranchOffset,
    },

    /// Decrement the given register and jump to the given PC if the result is zero.
    DecrJumpZero {
        reg: usize,
        target_pc: BranchOffset,
    },

    AggStep {
        data: Box<AggStepData>,
    },

    /// Mirror-image of AggStep: fires when a row crosses the frame-start
    /// cursor on its way out of the frame. The runtime arm undoes the
    /// matching xStep — sum subtracts, count decrements, position
    /// counters advance.
    AggInverse {
        acc_reg: usize,
        col: usize,
        delimiter: usize,
        func: AccumulatorFunc,
        /// Set to 1 when a dialect aggregate cannot take the row out
        /// ([crate::dialect::AggregateState::remove]). None for the engine's own functions,
        /// which always can.
        restart_reg: Option<NonZeroUsize>,
    },

    AggFinal {
        register: usize,
        func: AccumulatorFunc,
        collation: Option<CollationSeq>,
        /// The first register of the direct arguments of a dialect aggregate with WITHIN GROUP.
        /// Example: `0.5` in `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)`.
        /// `DialectAggregate::direct_count` is the number of registers. None when it is 0.
        direct_args_reg: Option<NonZeroUsize>,
    },

    /// Similar to AggFinal, but instead of writing the result back into the
    /// accumulator register, it stores the result in a separate destination
    /// register.
    AggValue {
        acc_reg: usize,
        dest_reg: usize,
        func: AccumulatorFunc,
        collation: Option<CollationSeq>,
    },

    /// Add `arg_reg`'s row, `weight_reg` times, to a materialized view's
    /// SUM/TOTAL/AVG state. A negative weight retracts the row. See
    /// `IvmSumData`.
    IvmSumStep {
        data: Box<IvmSumData>,
    },

    /// Compute SUM, TOTAL, or AVG's current result from the state registers
    /// `IvmSumStep` maintains, into `dest_reg`. See
    /// `IvmSumFinalizeData`.
    IvmSumFinalize {
        data: Box<IvmSumFinalizeData>,
    },

    /// Open a sorter.
    SorterOpen {
        data: Box<SorterOpenData>,
    },

    /// Insert a row into the sorter.
    SorterInsert {
        cursor_id: CursorID,
        record_reg: usize,
    },

    /// `cursor_id` is a sorter cursor. This instruction compares a prefix of the record blob in register `sorted_record_reg`
    /// against a prefix of the entry that the sorter cursor currently points to.
    /// Only the first `num_regs` fields of `sorted_record_reg` and the sorter record are compared.
    /// Fall through to next instruction if the two records compare equal to each other.
    /// Jump to `pc_when_nonequal` if they are different.
    SorterCompare {
        cursor_id: CursorID,
        pc_when_nonequal: BranchOffset,
        sorted_record_reg: usize,
        num_regs: usize,
    },

    /// Sort the rows in the sorter.
    SorterSort {
        cursor_id: CursorID,
        pc_if_empty: BranchOffset,
    },

    /// Retrieve the next row from the sorter.
    SorterData {
        cursor_id: CursorID,  // P1
        dest_reg: usize,      // P2
        pseudo_cursor: usize, // P3
    },

    /// Advance to the next row in the sorter.
    SorterNext {
        cursor_id: CursorID,
        pc_if_next: BranchOffset,
    },

    /// Insert the integer value held by register P2 into a RowSet object held in register P1.
    /// An assertion fails if P2 is not an integer.
    RowSetAdd {
        rowset_reg: usize, // P1 - register holding RowSet
        value_reg: usize,  // P2 - register holding integer value to add
    },

    /// Extract the smallest value from the RowSet object in P1 and put that value into register P3.
    /// Or, if RowSet object P1 is initially empty, leave P3 unchanged and jump to instruction P2.
    RowSetRead {
        rowset_reg: usize,         // P1 - register holding RowSet
        pc_if_empty: BranchOffset, // P2 - jump target if empty
        dest_reg: usize,           // P3 - register to store smallest value
    },

    /// Register P3 is assumed to hold a 64-bit integer value. If register P1 contains a RowSet object
    /// and that RowSet object contains the value held in P3, jump to register P2. Otherwise, insert
    /// the integer in P3 into the RowSet and continue on to the next opcode.
    /// P4 is the batch identifier (0 for first set, -1 for final set, >0 for other sets).
    RowSetTest {
        rowset_reg: usize,         // P1 - register holding RowSet
        pc_if_found: BranchOffset, // P2 - jump target if value found
        value_reg: usize,          // P3 - register holding integer value to test/insert
        batch: i32,                // P4 - batch identifier
    },

    /// Function
    Function {
        constant_mask: i32, // P1
        start_reg: u32,     // P2, start of argument registers
        dest: u32,          // P3
        func: FuncCtx,      // P4
    },

    /// Cast register P1 to affinity P2 and store in register P1
    Cast {
        reg: usize,
        affinity: Affinity,
    },

    InitCoroutine {
        yield_reg: usize,
        jump_on_definition: BranchOffset,
        start_offset: BranchOffset,
    },

    EndCoroutine {
        yield_reg: usize,
    },

    Yield {
        yield_reg: usize,
        end_offset: BranchOffset,
        /// For coroutine body yields (end_offset == 0): the start register of the
        /// output columns and how many there are.  op_yield uses these to strip
        /// the JSON subtype so that it does not survive the subquery boundary,
        /// mirroring SQLite's OP_Copy P5=0x0002 behaviour.
        /// Set to 0/0 for parent-side (non-body) yields.
        subtype_clear_start_reg: usize,
        subtype_clear_count: usize,
    },

    Insert {
        cursor: CursorID,
        key_reg: usize,    // Must be int.
        record_reg: usize, // Blob of record data.
        flag: InsertFlags, // Flags used by insert, for now not used.
        /// The name of the table, for error messages and EXPLAIN. Most names
        /// are short, so the name is kept inline.
        table_name: CompactString,
    },

    Int64 {
        _p1: usize,     //  unused
        out_reg: usize, // the output register
        _p3: usize,     // unused
        value: i64,     //  the value being written into the output register
    },

    Delete {
        cursor_id: CursorID,
        /// The name of the table, for error messages and EXPLAIN. Most names
        /// are short, so the name is kept inline.
        table_name: CompactString,
        /// Whether the DELETE is part of an UPDATE statement. If so, it doesn't count towards the change counter.
        is_part_of_update: bool,
    },

    /// If P5 is not zero, then raise an SQLITE_CORRUPT_INDEX error if no matching index entry
    /// is found. This happens when running an UPDATE or DELETE statement and the index entry to
    /// be updated or deleted is not found. For some uses of IdxDelete (example: the EXCEPT operator)
    /// it does not matter that no matching entry is found. For those cases, P5 is zero.
    IdxDelete {
        start_reg: usize,
        num_regs: usize,
        cursor_id: CursorID,
        raise_error_if_no_matching_entry: bool, // P5
    },

    NewRowid {
        cursor: CursorID,        // P1
        rowid_reg: usize,        // P2  Destination register to store the new rowid
        prev_largest_reg: usize, // P3 Previous largest rowid in the table (Not used for now)
    },

    MustBeInt {
        reg: usize,
        target_pc: Option<BranchOffset>,
    },

    /// Write the subtype of src_reg to dest_reg as an integer.
    /// Values without a subtype produce zero; JSON text produces 74.
    GetSubtype {
        src_reg: usize,
        dest_reg: usize,
    },

    /// Read a supported integer subtype from subtype_reg and apply it to the
    /// text value in dest_reg without changing its contents. Non-text values
    /// are unchanged. Zero clears the subtype; 74 marks JSON when enabled.
    SetSubtype {
        subtype_reg: usize,
        dest_reg: usize,
    },

    SoftNull {
        reg: usize,
    },

    /// If P4==0 then register P3 holds a blob constructed by [MakeRecord](https://sqlite.org/opcode.html#MakeRecord).
    /// If P4>0 then register P3 is the first of P4 registers that form an unpacked record.
    ///
    /// Cursor P1 is on an index btree. If the record identified by P3 and P4 contains any NULL value, jump immediately
    /// to P2. If all terms of the record are not-NULL then a check is done to determine if any row in the P1 index
    /// btree has a matching key prefix. If there are no matches, jump immediately to P2. If there is a match, fall
    /// through and leave the P1 cursor pointing to the matching row.\
    ///
    /// This opcode is similar to [NotFound](https://sqlite.org/opcode.html#NotFound) with the exceptions that the
    /// branch is always taken if any part of the search key input is NULL.
    NoConflict {
        cursor_id: CursorID,     // P1 index cursor
        target_pc: BranchOffset, // P2 jump target
        record_reg: usize,
        num_regs: usize,
    },

    NotExists {
        cursor: CursorID,
        rowid_reg: usize,
        target_pc: BranchOffset,
    },

    OffsetLimit {
        limit_reg: usize,
        combined_reg: usize,
        offset_reg: usize,
    },

    OpenWrite {
        cursor_id: CursorID,
        root_page: RegisterOrLiteral<PageIdx>,
        db: usize,
    },

    /// Make a copy of register src..src+extra_amount into dst..dst+extra_amount.
    Copy {
        src_reg: usize,
        dst_reg: usize,
        /// 0 extra_amount means we include src_reg, dst_reg..=dst_reg+amount = src_reg..=src_reg+amount
        extra_amount: usize,
    },

    /// Allocate a new b-tree.
    CreateBtree {
        /// Allocate b-tree in main database if zero or in temp database if non-zero (P1).
        db: usize,
        /// The root page of the new b-tree (P2).
        root: usize,
        /// Flags (P3).
        flags: CreateBTreeFlags,
    },

    /// Create custom index method (calls [crate::index_method::IndexMethodCursor::create] under the hood)
    IndexMethodCreate {
        db: usize,
        cursor_id: CursorID,
    },
    /// Destroy custom index method (calls [crate::index_method::IndexMethodCursor::destroy] under the hood)
    IndexMethodDestroy {
        db: usize,
        cursor_id: CursorID,
    },
    /// Optimize custom index method (calls [crate::index_method::IndexMethodCursor::optimize] under the hood)
    IndexMethodOptimize {
        db: usize,
        cursor_id: CursorID,
    },
    /// Query custom index method (call [crate::index_method::IndexMethodCursor::query_start] under the hood)
    IndexMethodQuery {
        db: usize,
        cursor_id: CursorID,
        start_reg: usize,
        count_reg: usize,
        pc_if_empty: BranchOffset,
    },

    /// Delete all contents from a persistent table or index b-tree while keeping its root page.
    ClearBtree {
        db: usize,
        root: i64,
        /// What the removed entries count toward. Whole-table DELETE counts every B-tree's
        /// entries as written rows and the table's rows as changes. REINDEX counts nothing.
        count: ClearBtreeCount,
    },

    /// Deletes an entire database table or index whose root page in the database file is given by P1.
    Destroy {
        /// The database index (0 = main, 1 = temp, 2+ = attached)
        db: usize,
        /// The root page of the table/index to destroy
        root: i64,
        /// Register to store the former value of any moved root page (for AUTOVACUUM)
        former_root_reg: usize,
        /// Whether this is a temporary table (1) or main database table (0)
        is_temp: usize,
    },

    /// Deletes all contents from the ephemeral table that the cursor points to.
    ///
    /// In Turso, we do not currently distinguish strictly between ephemeral
    /// and standard tables at the type level. Therefore, it is the caller’s
    /// responsibility to ensure that `ResetSorter` is applied only to ephemeral
    /// tables.
    ///
    /// SQLite also supports sorter cursors, but this is not yet implemented in Turso.
    ResetSorter {
        cursor_id: CursorID,
    },

    ///  Drop a table
    DropTable {
        ///  The database within which this b-tree needs to be dropped (P1).
        db: usize,
        /// The namespace of the table being dropped.
        namespace: NamespaceId,
        ///  unused register p2
        _p2: usize,
        ///  unused register p3
        _p3: usize,
        //  The name of the table being dropped
        table_name: String,
    },
    DropView {
        /// The database within which this view needs to be dropped
        db: usize,
        /// The namespace of the view being dropped.
        namespace: NamespaceId,
        /// The name of the view being dropped
        view_name: String,
    },
    DropIndex {
        ///  The database within which this index needs to be dropped (P1).
        db: usize,
        /// The namespace of the index being dropped.
        namespace: NamespaceId,
        //  The name of the index being dropped
        index: Arc<Index>,
    },
    /// Drop a trigger
    DropTrigger {
        /// The database within which this trigger needs to be dropped (P1).
        db: usize,
        /// The namespace of the trigger being dropped.
        namespace: NamespaceId,
        /// The name of the trigger being dropped
        trigger_name: String,
    },
    /// Add a fully-configured sequence to the in-memory schema.
    /// Emitted by CREATE SEQUENCE after ParseSchema has added the backing table.
    AddSequence {
        data: Box<AddSequenceData>,
    },
    /// Drop a sequence from the in-memory schema
    DropSequence {
        /// The database within which this sequence needs to be dropped
        db: usize,
        /// The namespace of the sequence being dropped.
        namespace: NamespaceId,
        /// The name of the sequence being dropped
        seq_name: String,
    },
    /// Name a namespace in the in-memory schema, after CREATE SCHEMA
    /// stored its row.
    AddNamespace {
        /// The database the namespace is stored in
        db: usize,
        /// The register that holds the id of the namespace being created.
        /// The catalog of the dialect gives the id while the statement
        /// runs.
        namespace_reg: usize,
        /// The name of the namespace
        name: String,
    },
    /// Forget a namespace in the in-memory schema, after DROP SCHEMA
    /// deleted its row.
    DropNamespace {
        /// The database the namespace is stored in
        db: usize,
        /// The namespace being dropped
        namespace: NamespaceId,
    },
    /// Begin the autonomous inner transaction that wraps a sequence
    /// read-modify-write. The translator emits this immediately before
    /// the cursor-based RMW bytecode and pairs it with a matching
    /// `SequenceCommitInnerTx`.
    ///
    /// Path selection happens here at runtime:
    ///
    /// * Skipped — when MVCC is not in use for `db`, OR the connection's
    ///   current outer tx is exclusive (autocommit Write, BEGIN, BEGIN
    ///   IMMEDIATE, BEGIN DEFERRED). The cursor RMW that follows runs
    ///   inline in the outer tx. The matching `SequenceCommitInnerTx`
    ///   is a no-op. Under exclusive no other writer can race, so
    ///   in-tx rollback unburning the value is acceptable per Turso's
    ///   relaxed-burnt-value contract.
    /// * Wrapped — outer is Concurrent or autocommit Read or none.
    ///   Begins a fresh Concurrent inner tx via `mv_store.begin_tx`,
    ///   saves the outer's `(tx_id, mode)`, and swaps the connection's
    ///   mv_tx for `db` to the inner. The cursor RMW runs against the
    ///   inner. `SequenceCommitInnerTx` then commits the inner
    ///   independently of the outer's eventual fate.
    ///
    /// Outputs:
    /// * `path_kind_reg` — Integer(0)=Skipped, Integer(1)=Wrapped.
    /// * `saved_outer_reg` — opaque snapshot of the prior mv_tx for
    ///   `db`. Format is private to the begin/commit pair; consumers
    ///   must not interpret it. `Null` when Skipped.
    SequenceBeginInnerTx {
        db: usize,
        path_kind_reg: usize,
        saved_outer_reg: usize,
        /// The inner tx only reads: it also begins on a read-only
        /// connection, and the matching commit rolls it back.
        read_only: bool,
    },
    /// Commit the autonomous inner transaction started by a matching
    /// `SequenceBeginInnerTx`. Multi-step: drives the inner's
    /// `CommitStateMachine` one step per opcode call, yielding
    /// `InsnFunctionStepResult::IO` to the VDBE driver when the
    /// state machine needs IO (mirrors `op_auto_commit`'s drive of
    /// the outer commit).
    ///
    /// On terminal outcomes the opcode advances the pc by 1 and writes
    /// `status_reg`:
    /// * `0 (Ok)` — commit completed (or path was Skipped).
    /// * `1 (ConflictRetry)` — commit hit
    ///   `WriteWriteConflict`/`BusySnapshot`/`Conflict`. Inner tx
    ///   rolled back. The translator emits a conditional jump back to
    ///   the retry-top label after this opcode so the RMW restarts
    ///   under a fresh inner tx.
    ///
    /// Other errors propagate up unchanged.
    SequenceCommitInnerTx {
        db: usize,
        path_kind_reg: usize,
        saved_outer_reg: usize,
        status_reg: usize,
        read_only: bool,
    },
    /// Compute the next value of a sequence from the just-read watermark row.
    /// Pure synchronous arithmetic — no I/O. The caller (translator) emits
    /// cursor seek + Column reads to load the watermark into `in_value_reg`
    /// and `in_is_called_reg`; this opcode applies the start/inc/min/max/cycle
    /// logic to produce the next value into `out_value_reg`. If
    /// `was_empty_reg` (set by caller via IsNull-style branching) indicates
    /// the backing table is empty, the next value is `start_value`. Returns
    /// `LimboError::SequenceExhausted` on overflow when `cycle` is false.
    SequenceComputeNext {
        data: Box<SequenceComputeNextData>,
    },
    /// Record this connection's currval for the sequence `seq_name` of
    /// database `db` after a successful nextval/setval. Pure synchronous
    /// register operation.
    SetSequenceCurrval {
        db: usize,
        namespace: NamespaceId,
        seq_name: String,
        value_reg: usize,
    },
    /// Publish sequence allocation metadata for sync watermarks after a
    /// successful sequence RMW commit.
    SequenceTrackAllocation {
        db: usize,
        namespace: NamespaceId,
        seq_name: String,
        value_reg: usize,
    },
    /// Register an in-flight sequence allocation against the *outer*
    /// transaction *before* the inner-tx RMW commit publishes the new
    /// boundary. Emitted ahead of `SequenceCommitInnerTx` so the active
    /// allocation is visible to `sequence_watermark_experimental()` the
    /// instant another connection can observe (and advance past) this
    /// value. See `op_sequence_register_allocation` for the race this
    /// closes.
    SequenceRegisterAllocation {
        db: usize,
        namespace: NamespaceId,
        seq_name: String,
        value_reg: usize,
        /// Register holding the encoded saved outer mv_tx (the blob written
        /// by `SequenceBeginInnerTx`). Empty blob means "no outer tx".
        saved_outer_reg: usize,
    },
    /// Make the change `apply` to the dialect's state in the in-memory
    /// schema of database `db`, after the statement wrote the same change to
    /// the dialect's own tables. `value_regs` name the registers whose
    /// values `apply` gets, such as the id a created relation was stored
    /// under. `bound_expressions` says whether stored expressions are bound again.
    CatalogApply {
        db: usize,
        apply: Arc<dyn crate::dialect::CatalogApply>,
        value_regs: Vec<usize>,
        bound_expressions: crate::dialect::BoundExpressions,
    },

    /// Close a cursor.
    Close {
        cursor_id: CursorID,
    },

    /// Check if the register is null.
    IsNull {
        /// Source register (P1).
        reg: usize,

        /// Jump to this PC if the register is null (P2).
        target_pc: BranchOffset,
    },

    ParseSchema {
        db: usize,
        where_clause: Option<String>,
        /// The database containing the table used by an unqualified TEMP trigger.
        ///
        /// SQLite can look through every attached database while rebuilding a
        /// trigger. Turso's schema reader handles one schema at a time, so it
        /// cannot repeat the lookup already done by CREATE TRIGGER. The SQL in
        /// temp.sqlite_schema only says `ON table`, not which database supplied
        /// `table`. CREATE TRIGGER passes the answer here so ParseSchema can keep
        /// it on the in-memory trigger. Every other ParseSchema use leaves this
        /// as `None`.
        trigger_target_database_id: Option<usize>,
    },

    /// Populate all materialized views after schema parsing
    /// The cursors parameter contains a mapping of view names to cursor IDs that have been
    /// opened to the view's btree for writing the materialized data
    PopulateMaterializedViews {
        /// Mapping of view name to cursor_id for writing to the view's btree
        cursors: Vec<(String, usize)>,
    },

    /// Place the result of lhs >> rhs in dest register.
    ShiftRight {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },

    /// Place the result of lhs << rhs in dest register.
    ShiftLeft {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },

    /// Add immediate value to register and force integer conversion.
    /// Add the constant P2 to the value in register P1. The result is always an integer.
    /// To force any register to be an integer, just add 0.
    AddImm {
        register: usize, // P1: target register
        value: i64,      // P2: immediate value to add
    },

    /// Get parameter variable.
    Variable {
        index: NonZero<usize>,
        dest: usize,
    },
    /// Copy into register `dest` the value of parameter `index` of a
    /// subprogram: the register of its caller at position `index` of the
    /// `param_registers` of the calling [Insn::Program]. A trigger reads its
    /// NEW and OLD columns with this opcode, and a foreign key action reads
    /// the keys of the parent row.
    Param {
        index: NonZero<usize>,
        dest: usize,
    },
    /// Move the value of register `src` into parameter `index` of a
    /// subprogram: the register of its caller that [Insn::Param] reads.
    /// Register `src` holds NULL after the move. A BEFORE trigger sets a
    /// column of NEW with this opcode.
    SetParam {
        index: NonZero<usize>,
        src: usize,
    },
    /// If either register is null put null else put 0
    ZeroOrNull {
        /// Source register (P1).
        rg1: usize,
        rg2: usize,
        dest: usize,
    },
    /// Interpret the value in reg as boolean and store its compliment in destination
    Not {
        reg: usize,
        dest: usize,
    },
    /// Interpret the value in register `reg` as a boolean and store in `dest`.
    /// Used to implement IS TRUE, IS FALSE, IS NOT TRUE, IS NOT FALSE.
    ///
    /// A value is considered "true" if it is a non-zero number.
    /// Strings, blobs, and zero are "false". NULL is handled specially.
    ///
    /// - If reg is NULL, store `null_value` in dest
    /// - Otherwise, store 1 if the value is a non-zero number, 0 otherwise
    /// - If `invert` is true, invert the result (0↔1)
    IsTrue {
        reg: usize,
        dest: usize,
        /// Value to store if input is NULL (0 or 1)
        null_value: bool,
        /// Whether to invert the result
        invert: bool,
    },
    /// Concatenates the `rhs` and `lhs` values and stores the result in the third register.
    Concat {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Take the logical AND of the values in registers P1 and P2 and write the result into register P3.
    And {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Take the logical OR of the values in register P1 and P2 and store the answer in register P3.
    Or {
        lhs: usize,
        rhs: usize,
        dest: usize,
    },
    /// Do nothing. Continue downward to the next opcode.
    Noop,
    /// Write the current number of pages in database P1 to memory cell P2.
    PageCount {
        db: usize,
        dest: usize,
    },
    /// Read cookie number P3 from database P1 and write it into register P2
    ReadCookie {
        db: usize,
        dest: usize,
        cookie: Cookie,
    },
    /// Write the value in register P3 into cookie number P2 of database P1.
    /// If P2 is the SCHEMA_VERSION cookie (cookie number 1) then the internal schema version is set to P3-P5
    SetCookie {
        db: usize,
        cookie: Cookie,
        value: i32,
        p5: u16,
    },
    /// Open a new cursor P1 to a transient table.
    OpenEphemeral {
        cursor_id: usize,
        is_table: bool,
    },
    /// Works the same as OpenEphemeral, name just distinguishes its use; used for transient indexes in joins.
    OpenAutoindex {
        cursor_id: usize,
    },
    /// Opens a new cursor that points to the same table as the original.
    /// In SQLite, this is restricted to cursors opened by `OpenEphemeral`
    /// (i.e., ephemeral tables), and only ephemeral cursors may be duplicated.
    /// In Turso, we currently do not strictly distinguish between ephemeral
    /// and standard tables at the type level. Therefore, it is the caller’s
    /// responsibility to ensure that `OpenDup` is applied only to ephemeral
    /// cursors.
    OpenDup {
        new_cursor_id: CursorID,
        original_cursor_id: CursorID,
    },
    /// Fall through to the next instruction on the first invocation, otherwise jump to target_pc
    Once {
        target_pc_when_reentered: BranchOffset,
    },
    /// Forget that any [Insn::Once] between this instruction and `region_end`
    /// has already run. Trigger bodies are inlined and re-executed once per
    /// affected row, so their run-once blocks (uncorrelated subqueries,
    /// hash/ephemeral builds) must re-run each firing instead of reusing a
    /// value cached during an earlier firing. Emitted at the start of each
    /// trigger firing, this restores the fresh once-state that SQLite gets from
    /// a per-invocation trigger sub-program.
    ResetOnce {
        region_end: BranchOffset,
    },
    /// Search for a record in the index cursor.
    /// If any entry for which the key is a prefix exists, jump to target_pc.
    /// Otherwise, continue to the next instruction.
    Found {
        cursor_id: CursorID,
        target_pc: BranchOffset,
        record_reg: usize,
        num_regs: usize,
    },
    /// Search for record in the index cusor, if any entry for which the key is a prefix exists
    /// is a no-op, otherwise go to target_pc
    /// Example =>
    /// For a index key (1,2,3):
    /// NotFound((1,2,3)) => No-op
    /// NotFound((1,2)) => No-op
    /// NotFound((2,2, 1)) => Jump
    NotFound {
        cursor_id: CursorID,
        target_pc: BranchOffset,
        record_reg: usize,
        num_regs: usize,
    },
    /// Apply affinities to a range of registers. Affinities must have the same size of count
    Affinity {
        start_reg: usize,
        count: NonZeroUsize,
        /// One affinity character for each register. Most affinity strings
        /// are short, so the string is kept inline.
        affinities: CompactString,
    },

    /// Store the number of entries (an integer value) in the table or index opened by cursor P1 in register P2.
    ///
    /// If P3==0, then an exact count is obtained, which involves visiting every btree page of the table.
    /// But if P3 is non-zero, an estimate is returned based on the current cursor position.
    Count {
        cursor_id: CursorID,
        target_reg: usize,
        exact: bool,
    },

    /// Perform low-level btree/freelist structural integrity checks.
    /// Writes NULL to `message_register` when no structural problem is found,
    /// otherwise writes a textual error summary.
    /// Higher-level semantic checks (row/index consistency, constraints, etc.)
    /// are emitted as normal VDBE bytecode in translation.
    ///
    /// In passive MVCC mode, `dropped_roots` lists checkpointed objects dropped before the next
    /// checkpoint; execute walks them after live roots and skips pages already accounted for.
    IntegrityCk {
        data: Box<IntegrityCkData>,
    },
    RenameTable {
        data: Box<RenameTableData>,
    },
    DropColumn {
        data: Box<DropColumnData>,
    },
    SetColumn {
        data: Box<SetColumnData>,
    },
    AlterColumn {
        data: Box<AlterColumnData>,
    },
    /// Add a constraint to a table of the in-memory schema. For a UNIQUE
    /// constraint, also add its automatic index. The statement stores the
    /// constraint and the index before this instruction.
    AddConstraint {
        data: Box<AddConstraintData>,
    },
    /// Try to set the maximum page count for database P1 to the value in P3.
    /// Do not let the maximum page count fall below the current page count and
    /// do not change the maximum page count value if P3==0.
    /// Store the maximum page count after the change in register P2.
    MaxPgcnt {
        db: usize,      // P1: database index
        dest: usize,    // P2: output register
        new_max: usize, // P3: new maximum page count (0 = just return current)
    },
    /// Get or set the journal mode for database P1.
    /// If P3 is not null, it contains the new journal mode string.
    /// Store the resulting journal mode in register P2.
    JournalMode {
        db: usize,                // P1: database index
        dest: usize,              // P2: output register for result
        new_mode: Option<String>, // P3: new journal mode (if setting)
    },
    IfNeg {
        reg: usize,
        target_pc: BranchOffset,
    },

    /// Find the next available sequence number for cursor P1. Write the sequence number into register P2.
    /// The sequence number on the cursor is incremented after this instruction.
    Sequence {
        cursor_id: CursorID,
        target_reg: usize,
    },

    /// P1 is a sorter cursor. If the sequence counter is currently zero, jump to P2. Regardless of whether or not the jump is taken, increment the the sequence value.
    SequenceTest {
        cursor_id: CursorID,
        target_pc: BranchOffset,
        value_reg: usize,
    },

    // OP_Explain
    Explain {
        p1: usize,                                     // P1: address of instruction
        p2: Option<usize>,                             // P2: address of parent explain instruction
        detail: Box<crate::translate::eqp::EqpDetail>, // P4: structured plan that `Display`s to the detail text
    },
    // Add one to a foreign key counter, or take one back (P1 is +1 or -1).
    // P2 names the counter: 0 is the statement counter, 1 is the counter of
    // deferred keys and 2 is the counter of immediate keys that `PRAGMA
    // defer_foreign_keys` defers.
    FkCounter {
        count: FkCount,
        counter: FkCounterKind,
    },
    // Jump to P1 if the foreign key counter that P2 names (as for FkCounter)
    // is zero. Otherwise, fall through to the next instruction.
    FkIfZero {
        counter: FkCounterKind,
        target_pc: BranchOffset,
    },
    // Check if there are any unresolved foreign key constraint violations.
    // If P1 is zero, check the statement constraint-counter (immediate FK violations).
    // If P1 is non-zero, check the counters of the transaction (deferred FK violations).
    // If violations exist, throw SQLITE_CONSTRAINT_FOREIGNKEY.
    FkCheck {
        deferred: bool,
    },
    /// Keeps the first immediate RESTRICT foreign key violation of the
    /// statement. The end of the statement reports it unless an earlier
    /// violation is still open.
    FkRestrict {
        constraint_info: Option<Box<ConstraintInfo>>,
    },

    /// Build a hash table from a cursor for hash join.
    HashBuild {
        data: Box<HashBuildData>,
    },

    /// Makes each cursor of `data` read its row from the hash table of `data`
    /// and not from its B-tree: the row is the entry that the last HashProbe
    /// or HashNext of the hash table found. The payload of an entry is one
    /// record with the columns of the table at their positions.
    ///
    /// Column, ColumnRange, RowId and IdxRowId read such a cursor. NullRow
    /// gives it a row of NULLs until the next HashProbe or HashNext that
    /// finds an entry, and IfNullRow tests for that row. Next and Prev find
    /// no row: HashNext gives the next row. HashClose gives the cursors back
    /// to their B-trees.
    HashRowCursors {
        data: Box<HashRowCursorsData>,
    },

    /// Decides how the statement searches the table of a hash search for the
    /// current row of the tables before. The program runs the instruction
    /// when the count of `countdown_reg` is at 0.
    ///
    /// If the hash table is built, jumps to `pc_if_hash`. Else, it computes
    /// the cost of the searches that ran with the other access from their
    /// number in `searches_reg` and from the counts of the cursors. If that
    /// cost has reached the cost of the build ([HashSearchBuildRule]), falls
    /// through to the build. Else, sets `countdown_reg` for the searches to
    /// the next run of the instruction and jumps to `pc_if_other`.
    HashSearchDecide {
        data: Box<HashSearchDecideData>,
    },

    /// Deduplicate using a hash table. Jumps to target_pc if duplicate found.
    HashDistinct {
        data: Box<HashDistinctData>,
    },

    /// Finalize the hash table build phase. Transitions the hash table from Building to Probing state.
    /// Should be called after the HashBuild loop completes.
    HashBuildFinalize {
        hash_table_id: usize,
    },

    /// Probe a hash table for matches.
    /// Extract probe keys from registers key_start_reg..key_start_reg+num_keys-1,
    /// hash them, and look up matches in the hash table stored in hash_table_reg.
    /// For each match, load the build-side rowid into dest_reg and continue.
    /// If payload columns were stored during build, they are written to
    /// payload_dest_reg..payload_dest_reg+num_payload-1.
    /// If no matches, jump to target_pc.
    HashProbe {
        hash_table_id: u32,
        key_start_reg: u32,
        num_keys: u32,
        dest_reg: u32,
        /// Jump here when the probe has no matching build row.
        target_pc: BranchOffset,
        /// Jump here when the probe row is stored for grace processing.
        deferred_target_pc: BranchOffset,
        /// Starting register to write payload columns from hash entry.
        payload_dest_reg: Option<u32>,
        /// Number of payload columns expected
        num_payload: u32,
        /// Register containing probe-side rowid for grace hash join buffering.
        /// When Some and target partition is on disk, buffer the probe row
        /// instead of loading the partition on demand.
        /// When None, this instruction is running inside grace processing and
        /// the build partition must already be loaded.
        probe_rowid_reg: Option<u32>,
    },

    /// Advance to next matching row in hash table bucket.
    /// Used for handling hash collisions and duplicate keys.
    /// If another match is found, store rowid in dest_reg (and payload in payload_dest_reg if set).
    /// If no more matches, jump to target_pc. A hash table that does not exist has no rows:
    /// its build put no row into it.
    HashNext {
        hash_table_id: usize,
        dest_reg: usize,
        target_pc: BranchOffset,
        /// Starting register to write payload columns from hash entry, if we are caching payload.
        payload_dest_reg: Option<usize>,
        /// Number of payload columns expected
        num_payload: usize,
    },

    /// Free hash table resources.
    /// Closes the hash table referenced by hash_table_id and releases memory.
    HashClose {
        hash_table_id: usize,
    },

    /// Clear hash table entries without releasing the table itself.
    HashClear {
        hash_table_id: usize,
    },

    /// Start the scan of the column statistics of a table, for ANALYZE with
    /// the option `column_stats_full_scan`, and remove the column statistics
    /// of the table from the schema of the connection. A statement has one
    /// such scan at a time: this instruction drops the scan before it.
    ColumnStatsInit {
        scan: Box<crate::column_stats::ColumnStatsScanSpec>,
    },

    /// Give a row to the scan of the column statistics. The registers from
    /// `start_reg` have the value of each column of the scan.
    ColumnStatsStep {
        start_reg: usize,
    },

    /// Write the stored value of the statistics of the column at position
    /// `column` of the scan into `dest`, or NULL if the scan got no row, and
    /// put the statistics into the schema of the connection. The first of
    /// these instructions after a scan makes the statistics of each column.
    ColumnStatsGet {
        column: usize,
        dest: usize,
    },

    /// After the scan of ColumnStatsInit and ColumnStatsStep: put the stored
    /// row sample of the table of the scan into `dest`, or NULL if the table
    /// gets no row sample, and put the row sample into the schema of the
    /// connection.
    RowSampleGet {
        dest: usize,
    },

    /// Mark the current hash table match entry as "matched" (for FULL OUTER JOIN).
    HashMarkMatched {
        hash_table_id: usize,
    },

    /// Start a probe pass over an already built hash table.
    /// The build side is built once (under `Once`) but probed again every time
    /// the join runs inside an outer loop or a correlated subquery, so this
    /// drops what the previous pass left behind: buffered and spilled probe
    /// rows, grace progress, loaded build partitions and the matched marks.
    HashProbeInit {
        hash_table_id: usize,
    },

    /// Begin scanning unmatched entries in the hash table (for FULL OUTER JOIN).
    /// Writes the first unmatched entry's rowid to dest_reg and payload to payload_dest_reg.
    /// If no unmatched entries exist, jumps to target_pc.
    HashScanUnmatched {
        hash_table_id: usize,
        dest_reg: usize,
        target_pc: BranchOffset,
        payload_dest_reg: Option<usize>,
        num_payload: usize,
    },

    /// Advance to the next unmatched entry in the hash table (for FULL OUTER JOIN).
    /// If another unmatched entry is found, writes rowid to dest_reg and payload to payload_dest_reg.
    /// If no more unmatched entries, jumps to target_pc.
    HashNextUnmatched {
        hash_table_id: usize,
        dest_reg: usize,
        target_pc: BranchOffset,
        payload_dest_reg: Option<usize>,
        num_payload: usize,
    },

    /// Initialize grace hash join processing after the probe cursor is exhausted.
    /// Finalizes probe-side spills and calls grace_begin.
    /// Jumps to target_pc if no spilling occurred or no partitions to process.
    HashGraceInit {
        hash_table_id: u32,
        target_pc: BranchOffset,
    },

    /// Load the current grace partition's build side from disk.
    /// Also loads the first probe chunk. Jumps to target_pc when all partitions done.
    HashGraceLoadPartition {
        hash_table_id: u32,
        target_pc: BranchOffset,
    },

    /// Advance to next probe entry in the current grace partition.
    /// Writes probe keys to key_start_reg..key_start_reg+num_keys-1 and probe rowid to probe_rowid_dest.
    /// Jumps to target_pc when probe entries exhausted.
    HashGraceNextProbe {
        hash_table_id: u32,
        key_start_reg: u32,
        num_keys: u32,
        probe_rowid_dest: u32,
        target_pc: BranchOffset,
    },

    /// Evict current grace partition and advance to the next one.
    /// Jumps to target_pc when all partitions are processed.
    HashGraceAdvancePartition {
        hash_table_id: u32,
        target_pc: BranchOffset,
    },

    /// VACUUM INTO - create a compacted copy of the database at the specified path.
    /// This copies all schema and data from the current database to a new file.
    VacuumInto {
        /// Database name to vacuum
        schema_name: String,
        /// Register holding the destination file path for the vacuumed database
        dest_reg: usize,
    },

    /// In-place VACUUM - compact the database (by writing to a temporary location and then copying
    /// back)
    Vacuum {
        /// Database index to vacuum (0 = main)
        db: usize,
    },

    /// Ensure turso_cdc_version table exists and insert/replace a version row,
    /// then enable CDC on the connection. Runs nested SQL at VDBE execution time
    /// (same pattern as ParseSchema). CDC is enabled after version table operations
    /// so those operations are not captured.
    ///
    /// A dedicated opcode is needed because the PRAGMA SET handler may create the
    /// CDC table (via translate_create_table) and then needs to insert data into
    /// turso_cdc_version — which requires a schema change followed by DML against
    /// the new table. This is hard to express in a single translation plan since
    /// plans are compiled against a fixed schema, so the version table operations
    /// are deferred to execution time via this opcode.
    InitCdcVersion {
        cdc_table_name: String,
        version: crate::CdcVersion,
        cdc_mode: String,
    },

    /// Calls typed dialect code on the registers from `start_reg`, one for each argument, and
    /// writes the result to `dest`. A strict call with a NULL argument writes NULL without calling
    /// the code.
    DialectCall {
        call: Arc<crate::dialect::DialectCall>,
        start_reg: usize,
        dest: usize,
    },

    /// Starts a loop over the elements of the non-NULL array in `array_reg`, using the dialect's
    /// code. `loop_reg` names the loop.
    DialectArrayOpen {
        array: Arc<crate::dialect::DialectArray>,
        array_reg: usize,
        loop_reg: usize,
    },

    /// Writes the next element of loop `loop_reg` to `dest`, or jumps to `target_pc_when_done`.
    DialectArrayNext {
        loop_reg: usize,
        dest: usize,
        target_pc_when_done: BranchOffset,
    },

    /// Adds `value_reg` as the next element of the array that loop `loop_reg` builds.
    DialectArrayPush {
        loop_reg: usize,
        value_reg: usize,
    },

    /// Ends loop `loop_reg`. The dialect's code builds an array from the added elements, with the
    /// dimensions of the array in `source_reg`, and writes it to `dest`.
    DialectArrayClose {
        array: Arc<crate::dialect::DialectArray>,
        loop_reg: usize,
        source_reg: usize,
        dest: usize,
    },
}

const fn get_insn_virtual_table() -> [InsnFunction; InsnVariants::COUNT] {
    let mut result: [InsnFunction; InsnVariants::COUNT] = [execute::op_init; InsnVariants::COUNT];

    let mut insn = 0;
    while insn < InsnVariants::COUNT {
        result[insn] = InsnVariants::from_repr(insn as u8)
            .expect("insn index should be valid within COUNT")
            .to_function();
        insn += 1;
    }

    result
}

const INSN_VTABLE: [InsnFunction; InsnVariants::COUNT] = get_insn_virtual_table();

impl InsnVariants {
    // This function is used for testing
    #[allow(dead_code)]
    #[inline(always)]
    const fn to_function_fast(self) -> InsnFunction {
        INSN_VTABLE[self as usize]
    }

    // This function is used for generating `INSN_VTABLE`.
    // We need to keep this function to make sure we implement all opcodes
    const fn to_function(self) -> InsnFunction {
        match self {
            InsnVariants::Init => execute::op_init,
            InsnVariants::Null => execute::op_null,
            InsnVariants::BeginSubrtn => execute::op_null,
            InsnVariants::NullRow => execute::op_null_row,
            InsnVariants::IfNullRow => execute::op_if_null_row,
            InsnVariants::Add => execute::op_add,
            InsnVariants::Subtract => execute::op_subtract,
            InsnVariants::Multiply => execute::op_multiply,
            InsnVariants::Divide => execute::op_divide,
            InsnVariants::DropIndex => execute::op_drop_index,
            InsnVariants::Compare => execute::op_compare,
            InsnVariants::BitAnd => execute::op_bit_and,
            InsnVariants::BitOr => execute::op_bit_or,
            InsnVariants::BitNot => execute::op_bit_not,
            InsnVariants::Checkpoint => execute::op_checkpoint,
            InsnVariants::Remainder => execute::op_remainder,
            InsnVariants::Jump => execute::op_jump,
            InsnVariants::Move => execute::op_move,
            InsnVariants::IfPos => execute::op_if_pos,
            InsnVariants::NotNull => execute::op_not_null,
            InsnVariants::Eq => execute::op_eq,
            InsnVariants::Ne => execute::op_ne,
            InsnVariants::Lt => execute::op_lt,
            InsnVariants::Le => execute::op_le,
            InsnVariants::Gt => execute::op_gt,
            InsnVariants::Ge => execute::op_ge,
            InsnVariants::If => execute::op_if,
            InsnVariants::IfNot => execute::op_if_not,
            InsnVariants::OpenRead => execute::op_open_read,
            InsnVariants::VOpen => execute::op_vopen,
            InsnVariants::VCreate => execute::op_vcreate,
            InsnVariants::VFilter => execute::op_vfilter,
            InsnVariants::VColumn => execute::op_vcolumn,
            InsnVariants::VUpdate => execute::op_vupdate,
            InsnVariants::VNext => execute::op_vnext,
            InsnVariants::VDestroy => execute::op_vdestroy,
            InsnVariants::OpenPseudo => execute::op_open_pseudo,
            InsnVariants::Rewind => execute::op_rewind,
            InsnVariants::Last => execute::op_last,
            InsnVariants::Column => execute::op_column,
            InsnVariants::ColumnRange => execute::op_column_range,
            InsnVariants::IsType => execute::op_is_type,
            InsnVariants::TypeCheck => execute::op_type_check,
            InsnVariants::BlobRead => execute::op_blob_read,
            InsnVariants::BlobWrite => execute::op_blob_write,
            InsnVariants::BlobLen => execute::op_blob_len,
            InsnVariants::MakeRecord => execute::op_make_record,
            InsnVariants::ResultRow => execute::op_result_row,
            InsnVariants::Next => execute::op_next,
            InsnVariants::Prev => execute::op_prev,
            InsnVariants::Halt => execute::op_halt,
            InsnVariants::HaltIfNull => execute::op_halt_if_null,
            InsnVariants::RowSecurityViolation => execute::op_row_security_violation,
            InsnVariants::CheckPermissions => execute::op_check_permissions,
            InsnVariants::NotSupported => execute::op_not_supported,
            InsnVariants::Transaction => execute::op_transaction,
            InsnVariants::AutoCommit => execute::op_auto_commit,
            InsnVariants::Savepoint => execute::op_savepoint,
            InsnVariants::Goto => execute::op_goto,
            InsnVariants::Gosub => execute::op_gosub,
            InsnVariants::Return => execute::op_return,
            InsnVariants::Integer => execute::op_integer,
            InsnVariants::Program => execute::op_program,
            InsnVariants::ResetCount => execute::op_reset_count,
            InsnVariants::Expire => execute::op_expire,
            InsnVariants::ChangeCount => execute::op_change_count,
            InsnVariants::Real => execute::op_real,
            InsnVariants::RealAffinity => execute::op_real_affinity,
            InsnVariants::String8 => execute::op_string8,
            InsnVariants::Blob => execute::op_blob,
            InsnVariants::RowData => execute::op_row_data,
            InsnVariants::RowId => execute::op_row_id,
            InsnVariants::IdxRowId => execute::op_idx_row_id,
            InsnVariants::SeekRowid => execute::op_seek_rowid,
            InsnVariants::DeferredSeek => execute::op_deferred_seek,
            InsnVariants::FinishSeek => execute::op_finish_seek,
            InsnVariants::SeekGE
            | InsnVariants::SeekGT
            | InsnVariants::SeekLE
            | InsnVariants::SeekLT => execute::op_seek,
            InsnVariants::SeekEnd => execute::op_seek_end,
            InsnVariants::IdxGE => execute::op_idx_ge,
            InsnVariants::IdxGT => execute::op_idx_gt,
            InsnVariants::IdxLE => execute::op_idx_le,
            InsnVariants::IdxLT => execute::op_idx_lt,
            InsnVariants::DecrJumpZero => execute::op_decr_jump_zero,
            InsnVariants::AggStep => execute::op_agg_step,
            InsnVariants::AggInverse => execute::op_agg_inverse,
            InsnVariants::AggFinal | InsnVariants::AggValue => execute::op_agg_final,
            InsnVariants::IvmSumStep => execute::op_ivm_sum_step,
            InsnVariants::IvmSumFinalize => execute::op_ivm_sum_finalize,
            InsnVariants::SorterOpen => execute::op_sorter_open,
            InsnVariants::SorterInsert => execute::op_sorter_insert,
            InsnVariants::SorterSort => execute::op_sorter_sort,
            InsnVariants::SorterData => execute::op_sorter_data,
            InsnVariants::SorterNext => execute::op_sorter_next,
            InsnVariants::SorterCompare => execute::op_sorter_compare,
            InsnVariants::RowSetAdd => execute::op_rowset_add,
            InsnVariants::RowSetRead => execute::op_rowset_read,
            InsnVariants::RowSetTest => execute::op_rowset_test,
            InsnVariants::Function => execute::op_function,
            InsnVariants::Cast => execute::op_cast,
            InsnVariants::InitCoroutine => execute::op_init_coroutine,
            InsnVariants::EndCoroutine => execute::op_end_coroutine,
            InsnVariants::Yield => execute::op_yield,
            InsnVariants::Insert => execute::op_insert,
            InsnVariants::Int64 => execute::op_int_64,
            InsnVariants::IdxInsert => execute::op_idx_insert,
            InsnVariants::Delete => execute::op_delete,
            InsnVariants::NewRowid => execute::op_new_rowid,
            InsnVariants::MustBeInt => execute::op_must_be_int,
            InsnVariants::GetSubtype => execute::op_get_subtype,
            InsnVariants::SetSubtype => execute::op_set_subtype,
            InsnVariants::SoftNull => execute::op_soft_null,
            InsnVariants::NoConflict => execute::op_no_conflict,
            InsnVariants::NotExists => execute::op_not_exists,
            InsnVariants::OffsetLimit => execute::op_offset_limit,
            InsnVariants::OpenWrite => execute::op_open_write,
            InsnVariants::Copy => execute::op_copy,
            InsnVariants::CreateBtree => execute::op_create_btree,
            InsnVariants::IndexMethodCreate => execute::op_index_method_run,
            InsnVariants::IndexMethodDestroy => execute::op_index_method_run,
            InsnVariants::IndexMethodOptimize => execute::op_index_method_run,
            InsnVariants::IndexMethodQuery => execute::op_index_method_query,
            InsnVariants::ClearBtree => execute::op_clear_btree,
            InsnVariants::Destroy => execute::op_destroy,
            InsnVariants::ResetSorter => execute::op_reset_sorter,
            InsnVariants::DropTable => execute::op_drop_table,
            InsnVariants::DropTrigger => execute::op_drop_trigger,
            InsnVariants::AddSequence => execute::op_add_sequence,
            InsnVariants::DropSequence => execute::op_drop_sequence,
            InsnVariants::AddNamespace => execute::op_add_namespace,
            InsnVariants::DropNamespace => execute::op_drop_namespace,
            InsnVariants::SequenceComputeNext => execute::op_sequence_compute_next,
            InsnVariants::SetSequenceCurrval => execute::op_set_sequence_currval,
            InsnVariants::SequenceTrackAllocation => execute::op_sequence_track_allocation,
            InsnVariants::SequenceRegisterAllocation => execute::op_sequence_register_allocation,
            InsnVariants::SequenceBeginInnerTx => execute::op_sequence_begin_inner_tx,
            InsnVariants::SequenceCommitInnerTx => execute::op_sequence_commit_inner_tx,
            InsnVariants::CatalogApply => execute::op_catalog_apply,
            InsnVariants::DropView => execute::op_drop_view,
            InsnVariants::Close => execute::op_close,
            InsnVariants::IsNull => execute::op_is_null,
            InsnVariants::ParseSchema => execute::op_parse_schema,
            InsnVariants::PopulateMaterializedViews => execute::op_populate_materialized_views,
            InsnVariants::ShiftRight => execute::op_shift_right,
            InsnVariants::ShiftLeft => execute::op_shift_left,
            InsnVariants::AddImm => execute::op_add_imm,
            InsnVariants::Variable => execute::op_variable,
            InsnVariants::Param => execute::op_param,
            InsnVariants::SetParam => execute::op_set_param,
            InsnVariants::ZeroOrNull => execute::op_zero_or_null,
            InsnVariants::Not => execute::op_not,
            InsnVariants::IsTrue => execute::op_is_true,
            InsnVariants::Concat => execute::op_concat,
            InsnVariants::And => execute::op_and,
            InsnVariants::Or => execute::op_or,
            InsnVariants::Noop => execute::op_noop,
            InsnVariants::PageCount => execute::op_page_count,
            InsnVariants::ReadCookie => execute::op_read_cookie,
            InsnVariants::SetCookie => execute::op_set_cookie,
            InsnVariants::OpenEphemeral | InsnVariants::OpenAutoindex => execute::op_open_ephemeral,
            InsnVariants::Once => execute::op_once,
            InsnVariants::ResetOnce => execute::op_reset_once,
            InsnVariants::Found | InsnVariants::NotFound => execute::op_found,
            InsnVariants::Affinity => execute::op_affinity,
            InsnVariants::IdxDelete => execute::op_idx_delete,
            InsnVariants::Count => execute::op_count,
            InsnVariants::IntegrityCk => execute::op_integrity_check,
            InsnVariants::RenameTable => execute::op_rename_table,
            InsnVariants::DropColumn => execute::op_drop_column,
            InsnVariants::SetColumn => execute::op_set_column,
            InsnVariants::AlterColumn => execute::op_alter_column,
            InsnVariants::AddConstraint => execute::op_add_constraint,
            InsnVariants::MaxPgcnt => execute::op_max_pgcnt,
            InsnVariants::JournalMode => execute::op_journal_mode,
            InsnVariants::IfNeg => execute::op_if_neg,
            InsnVariants::Explain => execute::op_noop,
            InsnVariants::OpenDup => execute::op_open_dup,
            InsnVariants::MemMax => execute::op_mem_max,
            InsnVariants::Sequence => execute::op_sequence,
            InsnVariants::SequenceTest => execute::op_sequence_test,
            InsnVariants::FkCounter => execute::op_fk_counter,
            InsnVariants::FkIfZero => execute::op_fk_if_zero,
            InsnVariants::FkCheck => execute::op_fk_check,
            InsnVariants::FkRestrict => execute::op_fk_restrict,
            InsnVariants::VBegin => execute::op_vbegin,
            InsnVariants::VRename => execute::op_vrename,
            InsnVariants::FilterAdd => execute::op_filter_add,
            InsnVariants::Filter => execute::op_filter,
            InsnVariants::HashBuild => execute::op_hash_build,
            InsnVariants::HashDistinct => execute::op_hash_distinct,
            InsnVariants::HashRowCursors => execute::op_hash_row_cursors,
            InsnVariants::HashSearchDecide => execute::op_hash_search_decide,
            InsnVariants::HashBuildFinalize => execute::op_hash_build_finalize,
            InsnVariants::HashProbe => execute::op_hash_probe,
            InsnVariants::HashNext => execute::op_hash_next,
            InsnVariants::HashClose => execute::op_hash_close,
            InsnVariants::ColumnStatsInit => execute::op_column_stats_init,
            InsnVariants::ColumnStatsStep => execute::op_column_stats_step,
            InsnVariants::ColumnStatsGet => execute::op_column_stats_get,
            InsnVariants::RowSampleGet => execute::op_row_sample_get,
            InsnVariants::HashClear => execute::op_hash_clear,
            InsnVariants::HashMarkMatched => execute::op_hash_mark_matched,
            InsnVariants::HashProbeInit => execute::op_hash_probe_init,
            InsnVariants::HashScanUnmatched => execute::op_hash_scan_unmatched,
            InsnVariants::HashNextUnmatched => execute::op_hash_next_unmatched,
            InsnVariants::HashGraceInit => execute::op_hash_grace_init,
            InsnVariants::HashGraceLoadPartition => execute::op_hash_grace_load_partition,
            InsnVariants::HashGraceNextProbe => execute::op_hash_grace_next_probe,
            InsnVariants::HashGraceAdvancePartition => execute::op_hash_grace_advance_partition,
            InsnVariants::VacuumInto => execute::op_vacuum_into,
            InsnVariants::Vacuum => execute::op_vacuum,
            InsnVariants::InitCdcVersion => execute::op_init_cdc_version,
            InsnVariants::DialectCall => execute::op_dialect_call,
            InsnVariants::DialectArrayOpen => execute::op_dialect_array_open,
            InsnVariants::DialectArrayNext => execute::op_dialect_array_next,
            InsnVariants::DialectArrayPush => execute::op_dialect_array_push,
            InsnVariants::DialectArrayClose => execute::op_dialect_array_close,
        }
    }
}

impl Insn {
    /// The collations this instruction compares values with.
    #[cfg(feature = "test_helper")]
    pub(crate) fn collations(&self) -> Vec<CollationSeq> {
        match self {
            Insn::Eq { collation, .. }
            | Insn::Ne { collation, .. }
            | Insn::Lt { collation, .. }
            | Insn::Le { collation, .. }
            | Insn::Gt { collation, .. }
            | Insn::Ge { collation, .. } => vec![collation.clone()],
            Insn::Compare { key_info, .. } => {
                key_info.iter().map(|key| key.collation.clone()).collect()
            }
            Insn::SorterOpen { data } => data
                .order_collations_nulls
                .iter()
                .map(|(_, collation, _)| collation.clone())
                .collect(),
            Insn::AggStep { data } => vec![data.collation.clone()],
            Insn::AggFinal { collation, .. } | Insn::AggValue { collation, .. } => {
                collation.iter().cloned().collect()
            }
            Insn::HashBuild { data } => data.collations.clone(),
            Insn::HashDistinct { data } => data.collations.clone(),
            Insn::Function { func, .. } => vec![func.collation.clone()],
            _ => Vec::new(),
        }
    }

    // SAFETY: If the enumeration specifies a primitive representation,
    // then the discriminant may be reliably accessed via unsafe pointer casting
    #[inline(always)]
    const fn discriminant(&self) -> u8 {
        unsafe { *(self as *const Self as *const u8) }
    }

    #[inline(always)]
    pub(super) const fn to_function(&self) -> InsnFunction {
        // dont use this because its still using match
        // InsnVariants::from(self).to_function_fast()
        INSN_VTABLE[self.discriminant() as usize]
    }

    /// Returns true if this opcode cannot directly modify persistent database
    /// contents. This is used to compute PreparedProgram::readonly, mirroring
    /// SQLite's sqlite3_stmt_readonly() classification over compiled bytecode.
    /// Row writes such as Insert and Delete are not listed: writing a table
    /// needs a write Transaction, and the same opcodes also fill ephemeral
    /// tables, as in a recursive CTE.
    pub(super) fn is_readonly(&self) -> bool {
        match self {
            Self::Checkpoint { .. }
            | Self::VCreate { .. }
            | Self::VUpdate { .. }
            | Self::VDestroy { .. }
            | Self::VRename { .. }
            | Self::Transaction {
                tx_mode: TransactionMode::Write | TransactionMode::Concurrent,
                ..
            }
            | Self::CreateBtree { .. }
            | Self::IndexMethodCreate { .. }
            | Self::IndexMethodDestroy { .. }
            | Self::IndexMethodOptimize { .. }
            | Self::ClearBtree { .. }
            | Self::Destroy { .. }
            | Self::DropTable { .. }
            | Self::DropView { .. }
            | Self::DropIndex { .. }
            | Self::DropTrigger { .. }
            | Self::AddSequence { .. }
            | Self::DropSequence { .. }
            | Self::AddNamespace { .. }
            | Self::DropNamespace { .. }
            | Self::SequenceComputeNext { .. }
            | Self::SetSequenceCurrval { .. }
            | Self::SequenceTrackAllocation { .. }
            | Self::SequenceRegisterAllocation { .. }
            | Self::SequenceBeginInnerTx { .. }
            | Self::SequenceCommitInnerTx { .. }
            | Self::CatalogApply { .. }
            | Self::ParseSchema { .. }
            | Self::PopulateMaterializedViews { .. }
            | Self::SetCookie { .. }
            | Self::RenameTable { .. }
            | Self::DropColumn { .. }
            | Self::SetColumn { .. }
            | Self::AlterColumn { .. }
            | Self::AddConstraint { .. }
            | Self::JournalMode { .. }
            | Self::Vacuum { .. } => false,
            Self::MaxPgcnt { new_max, .. } => *new_max == 0,
            // A recursive foreign-key action or trigger body is treated as writable while it's
            // still being compiled; only fully-prepared subprograms can declare themselves
            // read-only.
            Self::Program { program, .. } => match program {
                Subprogram::PreparedProgram(p) => p.is_readonly(),
                Subprogram::Pending(_) => false,
            },
            _ => true,
        }
    }

    /// Returns true if this opcode reads or writes a database file. These are
    /// the opcodes that set SQLite's `Vdbe.bIsReader`.
    pub(super) fn reads_database_file(&self) -> bool {
        matches!(
            self,
            Self::Transaction { .. }
                | Self::AutoCommit { .. }
                | Self::Savepoint { .. }
                | Self::Checkpoint { .. }
                | Self::JournalMode { .. }
                | Self::Vacuum { .. }
                | Self::VacuumInto { .. }
        )
    }
}

// TODO: Add remaining cookies.
#[derive(Description, Debug, Clone, Copy)]
pub enum Cookie {
    /// The number of free pages.
    FreePageCount = 0,
    /// The schema cookie.
    SchemaVersion = 1,
    /// The schema format number. Supported schema formats are 1, 2, 3, and 4.
    DatabaseFormat = 2,
    /// Default page cache size.
    DefaultPageCacheSize = 3,
    /// The page number of the largest root b-tree page when in auto-vacuum or incremental-vacuum modes, or zero otherwise.
    LargestRootPageNumber = 4,
    /// The database text encoding. A value of 1 means UTF-8. A value of 2 means UTF-16le. A value of 3 means UTF-16be.
    DatabaseTextEncoding = 5,
    /// The "user version" as read and set by the user_version pragma.
    UserVersion = 6,
    /// The auto-vacuum mode setting.
    IncrementalVacuum = 7,
    /// The application ID as set by the application_id pragma.
    ApplicationId = 8,
    /// The page size, as read by the page_size pragma.
    PageSize = 9,
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_insn_size_does_not_grow() {
        // Interpreter dispatch is sensitive to instruction size. Widening a
        // variant past the current largest one silently degrades every query;
        // grow this bound only deliberately.
        assert!(
            std::mem::size_of::<super::Insn>() <= 64,
            "Insn grew to {} bytes",
            std::mem::size_of::<super::Insn>()
        );
    }

    #[test]
    fn test_register_size_does_not_grow() {
        // Every statement allocates a contiguous slice of Registers; keeping
        // rare variants boxed keeps the register file dense in L1 cache.
        assert!(
            std::mem::size_of::<crate::vdbe::Register>() <= 40,
            "Register grew to {} bytes",
            std::mem::size_of::<crate::vdbe::Register>()
        );
    }
}

#[cfg(test)]
mod error_size_tests {
    /// `LimboError` rides in the `Result` of every opcode call and every
    /// cursor operation, so its size is copied around once per executed
    /// instruction. A fat new variant (see the boxed `LexerError`) silently
    /// taxes the whole hot path.
    #[test]
    fn limbo_error_stays_small() {
        assert!(std::mem::size_of::<crate::LimboError>() <= 40);
        // The niche-packed boxed-error result returns in registers; anything
        // past 16 bytes goes back through memory on every executed insn.
        assert!(std::mem::size_of::<super::execute::InsnResult>() <= 16);
    }
}

#[cfg(test)]
mod hash_search_build_rule_tests {
    use super::HashSearchBuildRule;

    /// The rule of a table that the other access reads with searches of a
    /// B-tree.
    const SEARCH: HashSearchBuildRule = HashSearchBuildRule {
        build_cost: 1_000_000,
        other_search_cost: 0,
        hash_search_cost: 100,
        page_read_cost: 500,
        root_search_cost: 300,
    };

    #[test]
    fn searches_on_the_current_leaf_page_and_in_the_page_cache_never_build() {
        // No page read and no search from the root: the searches cost less
        // than searches of the hash table.
        for searches in [0, 1, 64, 1_000_000_000] {
            assert_eq!(SEARCH.searches_to_next_check(searches, 0, 0), Some(64));
        }
    }

    #[test]
    fn page_reads_build_when_they_have_cost_as_much_as_the_build() {
        // 2,000 page reads cost 1,000,000. 1,000 searches of the hash table
        // cost 100,000, so the build needs 200 page reads more.
        assert_eq!(SEARCH.searches_to_next_check(1_000, 2_000, 0), Some(64));
        assert_eq!(SEARCH.searches_to_next_check(1_000, 2_199, 0), Some(64));
        assert_eq!(SEARCH.searches_to_next_check(1_000, 2_200, 0), None);
    }

    #[test]
    fn searches_from_the_root_page_build_when_they_cost_more_than_hash_searches() {
        // One search from the root for each search: each search costs 200
        // more than a search of the hash table.
        assert_eq!(SEARCH.searches_to_next_check(4_999, 0, 4_999), Some(64));
        assert_eq!(SEARCH.searches_to_next_check(5_000, 0, 5_000), None);
        // An index search that gives 10 rows does 11 searches from the root:
        // one of the index, and one of the table for each row.
        assert_eq!(SEARCH.searches_to_next_check(312, 0, 312 * 11), Some(64));
        assert_eq!(SEARCH.searches_to_next_check(313, 0, 313 * 11), None);
    }

    #[test]
    fn a_scan_builds_after_the_searches_that_cost_as_much_as_the_build() {
        let scan = HashSearchBuildRule {
            other_search_cost: 300_100,
            ..SEARCH
        };
        // Each scan costs 300,000 more than a search of the hash table.
        assert_eq!(scan.searches_to_next_check(0, 0, 0), Some(4));
        assert_eq!(scan.searches_to_next_check(3, 0, 0), Some(1));
        assert_eq!(scan.searches_to_next_check(4, 0, 0), None);
    }

    #[test]
    fn a_rule_without_build_cost_builds_for_the_first_search() {
        let rule = HashSearchBuildRule {
            build_cost: 0,
            ..SEARCH
        };
        assert_eq!(rule.searches_to_next_check(0, 0, 0), None);
    }
}
