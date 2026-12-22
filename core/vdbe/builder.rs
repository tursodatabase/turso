use crate::{alloc, turso_assert, turso_assert_eq, types::AsValueRef, Result, Value, ValueRef};
use compact_str::CompactString;

use crate::ast::{self, ResolveType, SortOrder, TableInternalId};
use rustc_hash::FxHashMap as HashMap;
use std::ops::Range;
use tracing::{instrument, Level};

use crate::{
    index_method::IndexMethodAttachment,
    parameters::Parameters,
    schema::{BTreeTable, Column, ColumnLayout, Index, PseudoCursorType, Schema, Table, Trigger},
    translate::{
        collate::CollationSeq,
        emitter::{MaterializedColumnRef, Resolver, TransactionMode},
        plan::{ColumnMask, NameSource, ResultSetColumn, TableReferences},
    },
    Arc, CaptureDataChangesInfo, Connection, VirtualTable,
};

// Keep distinct hash-table ids far from table internal ids to avoid collisions.
const HASH_TABLE_ID_BASE: usize = 1 << 30;

#[derive(Default)]
pub struct TableRefIdCounter {
    next_free: ast::TableInternalId,
}

impl TableRefIdCounter {
    pub fn new() -> Self {
        Self {
            next_free: TableInternalId::default(),
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> ast::TableInternalId {
        let id = self.next_free;
        self.next_free += 1;
        id
    }
}

use super::{
    affinity::{apply_integer_affinity, Affinity},
    explain::ExplainInfo,
    BranchOffset, CursorID, Insn, InsnReference, PrepareContext, PreparedProgram, Program,
};
use crate::translate::eqp::{EqpCteMaterialization, EqpDetail};
use crate::translate::plan::BitSet;
use std::num::NonZeroUsize;

/// Identifies the table source that a cursor reads.
/// A temporary cursor can share this key. A cursor override selects that cursor.
#[derive(Debug, Clone)]
pub struct CursorKey {
    /// The table reference that the cursor is associated with.
    /// We cannot use e.g. the table query identifier (e.g. 'users' or 'u')
    /// because it might be ambiguous, e.g. this silly example:
    /// `SELECT * FROM t WHERE EXISTS (SELECT * from t)` <-- two different cursors, which 't' should we use as key?
    ///  TableInternalIds are unique within a program, since there is one id per table reference.
    table_reference_id: TableInternalId,
    /// The index, in case of an index cursor.
    /// The table reference and index identify one logical index read.
    pub index: Option<Arc<Index>>,
    /// Whether this cursor is an special case build cursor.
    is_build: bool,
}

impl CursorKey {
    pub fn table(table_reference_id: TableInternalId) -> Self {
        Self {
            table_reference_id,
            index: None,
            is_build: false,
        }
    }

    pub fn index(table_reference_id: TableInternalId, index: Arc<Index>) -> Self {
        Self {
            table_reference_id,
            index: Some(index),
            is_build: false,
        }
    }

    /// Create a cursor key for hash join build operations.
    /// This creates a separate cursor from the regular table cursor.
    pub(crate) fn hash_build(table_reference_id: TableInternalId) -> Self {
        Self {
            table_reference_id,
            index: None,
            is_build: true,
        }
    }

    fn equals(&self, other: &CursorKey) -> bool {
        if self.table_reference_id != other.table_reference_id {
            return false;
        }
        if self.is_build != other.is_build {
            return false;
        }
        match (self.index.as_ref(), other.index.as_ref()) {
            (Some(self_index), Some(other_index)) => self_index.name.is(other_index.name.as_str()),
            (None, None) => true,
            _ => false,
        }
    }
}

/// Context for resolving `Expr::Column` that has a `TableInternalId::SELF_TABLE` placeholder.
#[derive(Clone)]
pub(crate) enum SelfTableContext {
    ForSelect {
        table_ref_id: TableInternalId,
        referenced_tables: TableReferences,
    },
    ForDML {
        dml_ctx: DmlColumnContext,
        table: Arc<BTreeTable>,
    },
}

#[derive(Clone)]
enum DmlColumnRegisters {
    // Used to compute column registers lazily
    Layout {
        base_reg: usize,
        rowid_reg: usize,
        layout: ColumnLayout,
    },
    Indexed {
        /// The register of each column. The registers of a table of up to 8
        /// columns are inline, so that the context of most writes makes no
        /// allocation.
        column_regs: smallvec::SmallVec<[usize; 8]>,
        rowid_reg: Option<usize>,
    },
}

/// Which form the registers of a row being written hold. A custom-type column
/// holds either the value the user wrote or the value ENCODE produced.
#[derive(Clone, Debug)]
pub enum DmlRowForm {
    /// Every column holds the user's value, as before ENCODE in INSERT.
    UserFacing,
    /// Every column holds the stored value, as after ENCODE or when read from
    /// the table.
    Stored,
    /// UPDATE before ENCODE: the SET columns hold the user's values and the
    /// other columns hold the stored values read from the table.
    StoredExceptUpdated(ColumnMask),
}

impl DmlRowForm {
    /// Whether column `col_idx` holds the value ENCODE stored rather than the
    /// user's value.
    fn holds_stored_value(&self, col_idx: usize) -> bool {
        match self {
            DmlRowForm::UserFacing => false,
            DmlRowForm::Stored => true,
            DmlRowForm::StoredExceptUpdated(updated) => !updated.get(col_idx),
        }
    }
}

#[derive(Clone)]
pub struct DmlColumnContext {
    registers: DmlColumnRegisters,
    rowid_alias_col: Option<usize>,
    form: DmlRowForm,
}

impl DmlColumnContext {
    pub fn layout(
        columns: &[Column],
        base_reg: usize,
        rowid_reg: usize,
        layout: ColumnLayout,
        form: DmlRowForm,
    ) -> Self {
        let rowid_alias_col = columns.iter().position(|c| c.is_rowid_alias());

        Self {
            registers: DmlColumnRegisters::Layout {
                base_reg,
                rowid_reg,
                layout,
            },
            rowid_alias_col,
            form,
        }
    }

    pub(crate) fn from_column_reg_mapping<'a>(
        pairs: impl Iterator<Item = (&'a Column, usize)>,
        rowid_reg: Option<usize>,
        form: DmlRowForm,
    ) -> Self {
        let mut rowid_alias_col = None;
        let mut column_regs = smallvec::SmallVec::new();
        for (idx, (col, reg)) in pairs.enumerate() {
            column_regs.push(reg);
            if col.is_rowid_alias() {
                rowid_alias_col = Some(idx);
            }
        }
        Self {
            registers: DmlColumnRegisters::Indexed {
                column_regs,
                rowid_reg,
            },
            rowid_alias_col,
            form,
        }
    }

    /// The same registers after a step such as ENCODE changed their form.
    pub(crate) fn with_form(&self, form: DmlRowForm) -> Self {
        Self {
            form,
            ..self.clone()
        }
    }

    /// Whether the register of column `col_idx` holds the value ENCODE
    /// stored rather than the user's value. A virtual generated column
    /// follows the row's form like any other column: in a row of stored
    /// values, its expression's value is ENCODEd too.
    pub(crate) fn holds_stored_value(&self, col_idx: usize) -> bool {
        self.rowid_alias_col != Some(col_idx) && self.form.holds_stored_value(col_idx)
    }

    pub(crate) fn to_column_reg(&self, col_idx: usize) -> usize {
        match &self.registers {
            DmlColumnRegisters::Layout {
                base_reg,
                rowid_reg,
                layout,
            } => {
                if self.rowid_alias_col == Some(col_idx) {
                    *rowid_reg
                } else {
                    layout.to_register(*base_reg, col_idx)
                }
            }
            DmlColumnRegisters::Indexed { column_regs, .. } => column_regs[col_idx],
        }
    }

    /// The register of the row's rowid, when the statement gave one.
    pub(crate) fn rowid_reg(&self) -> Option<usize> {
        match &self.registers {
            DmlColumnRegisters::Layout { rowid_reg, .. } => Some(*rowid_reg),
            DmlColumnRegisters::Indexed { rowid_reg, .. } => *rowid_reg,
        }
    }
}

enum BuilderQueryMode {
    Normal,
    Explain,
    ExplainQueryPlan {
        format: ast::EqpFormat,
        current_parent_idx: Option<usize>,
    },
}

impl BuilderQueryMode {
    const fn new(query_mode: QueryMode) -> Self {
        match query_mode {
            QueryMode::Normal => Self::Normal,
            QueryMode::Explain => Self::Explain,
            QueryMode::ExplainQueryPlan { format } => Self::ExplainQueryPlan {
                format,
                current_parent_idx: None,
            },
        }
    }

    const fn query_mode(&self) -> QueryMode {
        match self {
            Self::Normal => QueryMode::Normal,
            Self::Explain => QueryMode::Explain,
            Self::ExplainQueryPlan { format, .. } => {
                QueryMode::ExplainQueryPlan { format: *format }
            }
        }
    }

    const fn is_explain_query_plan(&self) -> bool {
        matches!(self, Self::ExplainQueryPlan { .. })
    }
}

pub struct ProgramBuilder {
    /// A span of instructions from (offset_start_inclusive, offset_end_exclusive),
    /// that are deemed to be compile-time constant and can be hoisted out of loops
    /// so that they get evaluated only once at the start of the program.
    /// The list keeps four spans inline: a statement with a few parameters or
    /// literals, such as a one-row INSERT, then needs no allocation for it.
    constant_spans: smallvec::SmallVec<[(usize, usize); 4]>,
    /// Constant expressions that `resolve_expr` moved to the init section, with
    /// the register that holds the value of each. An equal constant reads that
    /// register instead of loading the value again, as SQLite's
    /// `sqlite3ExprCodeRunJustOnce()` does.
    reusable_constants: Vec<(ast::Expr, usize)>,
    /// The number of [Self::constants_in_place_start] calls that
    /// [Self::constant_spans_invalidate_after] has not ended. While it is not
    /// zero, a constant stays where it is emitted, so its register cannot be
    /// reused.
    constants_in_place_depth: usize,
    /// How many expressions hold the expression that is compiled now, in
    /// the expression that it is a part of. See [Self::compile_nested_expr].
    expr_depth: usize,
    /// Cursors that are referenced by the program. Indexed by [CursorKey].
    /// Certain types of cursors do not need a [CursorKey] (e.g. temp tables, sorter),
    /// because they never need to use [ProgramBuilder::resolve_cursor_id] to find it
    /// again. Hence, the key is optional.
    pub cursor_ref: Vec<(Option<CursorKey>, CursorType)>,
    /// A vector where index=label number, value=resolved offset. Resolved in build().
    /// For each allocated label, the offset of the instruction emitted *just
    /// before* the label's logical "next-insn" anchor. The label resolves to
    /// `anchor_offset + 1` so it tracks whichever instruction ends up at that
    /// position, even after `emit_constant_insns` reorders the program.
    /// Only `set_label_anchor` writes an anchor, so that `max_label_anchor`
    /// stays correct.
    label_to_resolved_offset: Vec<Option<InsnReference>>,
    /// The largest anchor in `label_to_resolved_offset`. While instructions
    /// are emitted, a label is only anchored to the last instruction or to the
    /// anchor of another label, so no anchor is past the last instruction, and
    /// a label targets the next instruction exactly when this anchor is the
    /// last instruction.
    max_label_anchor: Option<InsnReference>,
    explain: ExplainInfo,
    pub parameters: Parameters,
    pub(crate) result_columns: Vec<ResultSetColumn>,
    /// What `Statement::get_column_type_info` reports for each result column.
    /// None when no types were worked out for the statement.
    pub(crate) result_column_types: Option<Vec<Option<crate::statement::ColumnTypeInfo>>>,
    /// The result columns of each SELECT of a compound query, which give the type of each column
    /// together. Empty for a query that is not compound.
    pub(crate) result_column_branches: Vec<Vec<ResultSetColumn>>,
    /// For each result column that is an array, how ResultRow writes it as text. Empty when no
    /// column is an array.
    pub(crate) result_array_decode: Vec<Option<Option<crate::types::TextOutput>>>,
    /// Bytecode instructions emitted so far.
    pub(crate) insns: Vec<Insn>,
    /// Registry of materialized CTEs, keyed by cte_id.
    /// Used to share materialized data across multiple CTE references via OpenDup.
    materialized_ctes: HashMap<usize, MaterializedCteInfo>,
    /// Maps table internal_id to result_columns_start_reg for FROM clause subqueries.
    /// Used when nested subqueries need to reference columns from outer query subqueries.
    subquery_result_regs: HashMap<TableInternalId, usize>,
    /// The maps that only some programs fill. None until the first insert:
    /// see [BuilderMaps].
    maps: Option<Box<BuilderMaps>>,
    /// If this ProgramBuilder is building trigger subprogram, a ref to the trigger is stored here.
    pub(crate) trigger: Option<Arc<Trigger>>,
    pub(crate) table_reference_counter: TableRefIdCounter,
    capture_data_changes_info: Option<CaptureDataChangesInfo>,
    /// Whether the main database uses MVCC journal mode, set once at translation time from the connection.
    mvcc_enabled: bool,
    /// The rules that compare the names of schema objects, columns and scopes in the statement.
    ident_rules: &'static dyn crate::schema::ident::IdentRules,
    // TODO: when we support multiple dbs, this should be a write mask to track which DBs need to be written
    txn_mode: TransactionMode,
    /// Set of database IDs that need write transactions (for attached databases).
    write_databases: BitSet,
    /// Set of attached database IDs that need read transactions.
    read_databases: BitSet,
    /// Temporary cursor mappings for code that reads a source through a second cursor.
    /// A later mapping takes priority, which permits nested translation scopes.
    cursor_overrides: Vec<(CursorKey, CursorID)>,
    /// The mode in which the query is being executed.
    mode: BuilderQueryMode,
    pub flags: ProgramBuilderFlags,
    /// True once any `Insn::Function` or `Insn::TypeConversion` has been
    /// emitted. See [`Self::may_abort`].
    emitted_function_call: bool,
    /// True once code that may raise an ABORT was emitted. See
    /// [`Self::mark_may_abort`].
    emitted_abort: bool,
    next_free_register: usize,
    free_register_ranges: Vec<Range<usize>>,
    next_free_cursor_id: usize,
    free_cursor_ids: Vec<usize>,
    /// The first unknown collation that the key of a cursor's b-tree compares
    /// with. A b-tree compares keys without the statement, so it cannot look
    /// the collation up (see [crate::translate::collate::TextCollation::Unknown]).
    unknown_key_collation: Option<CollationSeq>,
    next_hash_table_id: usize,
    pub(crate) table_references: TableReferences,
    /// Current parsing nesting level
    nested_level: usize,
    init_label: BranchOffset,
    start_offset: BranchOffset,
    pub(crate) reg_result_cols_start: Option<usize>,
    /// When set, all triggers fired from this program should use this conflict
    /// resolution. This is used in UPSERT DO UPDATE context to ensure nested
    /// trigger's OR IGNORE/REPLACE clauses don't suppress errors.
    pub(crate) trigger_conflict_override: Option<ResolveType>,
    /// Counter for CTE identity tracking. Each CTE definition gets a unique ID
    /// so that multiple references to the same CTE can share materialized data.
    pub(crate) next_cte_id: usize,
    /// Counter for subquery numbering in EXPLAIN QUERY PLAN output.
    next_subquery_eqp_id: usize,
    /// Write-context for union-typed columns: tells `union_value('tag', val)`
    /// which union TypeDef to resolve the tag against.
    ///
    /// Unlike read-path functions (`union_tag(col)`, `union_extract(col, 'tag')`)
    /// which resolve the union type from the column expression they operate on,
    /// `union_value()` constructs a *new* value — the SQL syntax doesn't reference
    /// the target column, so the type must come from the INSERT/UPDATE/UPSERT context.
    ///
    /// Only [Self::with_target_union_type] changes it.
    target_union_type: Option<Arc<crate::schema::TypeDef>>,
    /// Whether the schema this program was translated against has any
    /// materialized views at all, set once by `epilogue()`. A schema change
    /// bumps the schema cookie, which forces a reprepare (see
    /// `PreparedProgram::has_materialized_views`), so this can't go stale
    /// while the built program runs.
    has_materialized_views: bool,
    /// The privileges on relations that the statement checks each time it
    /// starts to run. The epilogue emits an instruction for each of them.
    required_permissions: Vec<crate::security::permission::RelationPermissions>,
    /// Nesting level of this program: 0 for the program of a statement, and one
    /// more than the level of the parent program for a trigger or foreign key
    /// action program.
    subprogram_depth: usize,
    /// The register that a [ast::Typed::CaseTest] node reads: the operand of
    /// the CASE, or the element of the array cast, that is compiled now.
    pub(crate) case_test_register: Option<usize>,
    /// The domains whose CHECK constraints are compiled now, innermost last, each with the
    /// register of the value it tests. [ast::Typed::CoerceToDomainValue] reads the last one.
    pub(crate) open_domains: Vec<(ast::TypeId, usize)>,
}

/// The maps of a builder that only some programs fill: the hash joins, the
/// expressions of custom types and the attached databases use them. Each
/// prepare makes a builder, and most programs fill none of these maps, so a
/// builder makes them at the first insert.
#[derive(Default)]
struct BuilderMaps {
    /// Maps identifier names to registers for custom type encode expressions.
    /// When set, `Expr::Id("value")` resolves to the register holding the input value,
    /// and type parameter names resolve to registers holding their concrete values.
    id_register_overrides: HashMap<String, usize>,
    /// Hash join build signatures keyed by hash table id.
    hash_build_signatures: HashMap<usize, HashBuildSignature>,
    /// Hash tables to keep open across subplans (e.g. materialization).
    hash_tables_to_keep_open: BitSet,
    /// Schema cookies for attached databases at prepare time. The main
    /// database is not in it: its cookie comes from the schema.
    write_database_cookies: HashMap<usize, u32>,
    /// Schema cookies for attached databases opened for reading. The main
    /// database is not in it: its cookie comes from the schema.
    read_database_cookies: HashMap<usize, u32>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(transparent)]
pub struct ProgramBuilderFlags(u16);

impl ProgramBuilderFlags {
    const ROLLBACK: u16 = 1 << 0;
    const IS_MULTI_WRITE: u16 = 1 << 1;
    const MAY_ABORT: u16 = 1 << 2;
    const READONLY: u16 = 1 << 3;
    const IS_SUBPROGRAM: u16 = 1 << 4;
    const SUPPRESS_COLUMN_DEFAULT: u16 = 1 << 7;
    const SKIP_EXPRESSION_INDEX_VALUES: u16 = 1 << 8;
    const READS_STORED_VALUES: u16 = 1 << 9;
    const WRITES_STORED_VALUES: u16 = 1 << 10;
    const HIDES_CONSTRAINT_VALUES: u16 = 1 << 11;
    const READS_DATABASE_FILE: u16 = 1 << 12;
    const CHECKS_EXISTING_ROWS: u16 = 1 << 13;
    const DELETES_ROWS_OF_DROPPED_TABLE: u16 = 1 << 14;
    const SKIPS_INDEXES_OF_DROPPED_TABLE: u16 = 1 << 15;

    const fn new(is_subprogram: bool) -> Self {
        let mut new = Self(0);
        new.set_is_multi_write(true);
        new.set_may_abort(true);
        new.set_readonly(true);
        new.set_is_subprogram(is_subprogram);
        new.set_is_multi_write(true);
        new.set_may_abort(true);
        new
    }

    #[inline]
    const fn get(self, bit: u16) -> bool {
        (self.0 & bit) != 0
    }

    #[inline]
    const fn set(&mut self, bit: u16, value: bool) {
        if value {
            self.0 |= bit;
        } else {
            self.0 &= !bit;
        }
    }

    #[inline]
    const fn rollback(self) -> bool {
        self.get(Self::ROLLBACK)
    }
    #[inline]
    const fn set_rollback(&mut self, v: bool) {
        self.set(Self::ROLLBACK, v)
    }

    #[inline]
    /// Mirrors SQLite's isMultiWrite: true if the statement may modify/insert multiple rows.
    /// If a non-autocommit transaction can modify multiple rows, statement subjournaling is always
    /// required for proper cleanup on abort. If only one row can be modified, then journaling is not
    /// necessary because on abort there is nothing to clean up.
    /// Defaults to true for safety; specific translate paths (e.g., single-row INSERT) set false.
    const fn is_multi_write(self) -> bool {
        self.get(Self::IS_MULTI_WRITE)
    }
    #[inline]
    const fn set_is_multi_write(&mut self, v: bool) {
        self.set(Self::IS_MULTI_WRITE, v)
    }

    #[inline]
    /// Mirrors SQLite's mayAbort: true if the statement may throw an ABORT exception.
    /// This flag is used in combination with is_multi_write to determine if statement subjournaling is required.
    /// Defaults to true for safety; specific translate paths (e.g., INSERT with no constraints) set false.
    const fn may_abort(self) -> bool {
        self.get(Self::MAY_ABORT)
    }
    #[inline]
    const fn set_may_abort(&mut self, v: bool) {
        self.set(Self::MAY_ABORT, v)
    }

    #[inline]
    /// True until the builder emits an opcode that may directly modify persistent
    /// database contents, mirroring sqlite3_stmt_readonly() classification over
    /// compiled bytecode.
    const fn readonly(self) -> bool {
        self.get(Self::READONLY)
    }
    #[inline]
    const fn set_readonly(&mut self, v: bool) {
        self.set(Self::READONLY, v)
    }

    #[inline]
    /// Whether the builder emitted an opcode that reads or writes a database
    /// file, mirroring SQLite's `Vdbe.bIsReader`.
    const fn reads_database_file(self) -> bool {
        self.get(Self::READS_DATABASE_FILE)
    }
    #[inline]
    const fn set_reads_database_file(&mut self, v: bool) {
        self.set(Self::READS_DATABASE_FILE, v)
    }

    #[inline]
    /// Whether the builder is emitting the DELETE of the rows of a table that
    /// DROP TABLE runs when foreign keys are on, like SQLite's
    /// `Parse.disableTriggers`. Trigger and foreign key action programs have
    /// their own builders, so their statements do not see the flag.
    pub(crate) const fn deletes_rows_of_dropped_table(self) -> bool {
        self.get(Self::DELETES_ROWS_OF_DROPPED_TABLE)
    }
    #[inline]
    const fn set_deletes_rows_of_dropped_table(&mut self, v: bool) {
        self.set(Self::DELETES_ROWS_OF_DROPPED_TABLE, v)
    }

    #[inline]
    /// Whether the DELETE that DROP TABLE runs (see
    /// [Self::deletes_rows_of_dropped_table]) writes no index of the table,
    /// because no program reads the indexes before DROP TABLE destroys them
    /// (see [DroppedTableIndexes]).
    pub(crate) const fn skips_indexes_of_dropped_table(self) -> bool {
        self.get(Self::SKIPS_INDEXES_OF_DROPPED_TABLE)
    }

    #[inline]
    const fn set_skips_indexes_of_dropped_table(&mut self, v: bool) {
        self.set(Self::SKIPS_INDEXES_OF_DROPPED_TABLE, v)
    }

    #[inline]
    /// Whether this is a subprogram (trigger or FK action). Subprograms skip Transaction instructions.
    pub(crate) const fn is_subprogram(self) -> bool {
        self.get(Self::IS_SUBPROGRAM)
    }
    #[inline]
    const fn set_is_subprogram(&mut self, v: bool) {
        self.set(Self::IS_SUBPROGRAM, v)
    }

    #[inline]
    /// When set, an array result stays a record blob instead of becoming
    /// display text. Engine-internal statements (e.g. VACUUM's table copy)
    /// write these values back to storage as they are.
    pub(crate) const fn reads_stored_values(self) -> bool {
        self.get(Self::READS_STORED_VALUES)
    }
    #[inline]
    pub(crate) const fn set_reads_stored_values(&mut self, v: bool) {
        self.set(Self::READS_STORED_VALUES, v)
    }

    #[inline]
    /// When set, the errors of the statement's constraints do not show the
    /// values of the row that broke them. Set for a statement that writes a
    /// table for a role that may not read it.
    const fn hides_constraint_values(self) -> bool {
        self.get(Self::HIDES_CONSTRAINT_VALUES)
    }
    #[inline]
    pub(crate) const fn set_hides_constraint_values(&mut self, v: bool) {
        self.set(Self::HIDES_CONSTRAINT_VALUES, v)
    }

    #[inline]
    /// If this flag is true, the statement checks constraints against the rows
    /// that a table already has. ALTER TABLE ADD CONSTRAINT, CREATE INDEX and
    /// REINDEX do this. Such a statement writes no new row, so a row that
    /// breaks a constraint was in the table before the statement.
    const fn checks_existing_rows(self) -> bool {
        self.get(Self::CHECKS_EXISTING_ROWS)
    }
    #[inline]
    pub(crate) const fn set_checks_existing_rows(&mut self, v: bool) {
        self.set(Self::CHECKS_EXISTING_ROWS, v)
    }

    #[inline]
    /// When set, the values INSERT and UPDATE write to custom-type columns
    /// are already stored values, so they are written without ENCODE. Set
    /// for statements that copy rows, such as VACUUM's table copy and an
    /// ON UPDATE CASCADE action.
    pub(crate) const fn writes_stored_values(self) -> bool {
        self.get(Self::WRITES_STORED_VALUES)
    }
    #[inline]
    pub(crate) const fn set_writes_stored_values(&mut self, v: bool) {
        self.set(Self::WRITES_STORED_VALUES, v)
    }

    #[inline]
    /// When true, the next `emit_column` call will not bake the default value
    /// into the Column instruction. Used for custom type columns where the default
    /// needs to be encoded before use.
    const fn suppress_column_default(self) -> bool {
        self.get(Self::SUPPRESS_COLUMN_DEFAULT)
    }
    #[inline]
    pub(crate) const fn set_suppress_column_default(&mut self, v: bool) {
        self.set(Self::SUPPRESS_COLUMN_DEFAULT, v)
    }

    /// Whether expression translation must ignore selected expression indexes.
    pub(crate) const fn skip_expression_index_values(self) -> bool {
        self.get(Self::SKIP_EXPRESSION_INDEX_VALUES)
    }

    /// Set this while an `IfNullRow` fallback computes the original expression,
    /// as SQLite clears `pIdxEpr`, so the same index match does not recur.
    pub(crate) const fn set_skip_expression_index_values(&mut self, value: bool) {
        self.set(Self::SKIP_EXPRESSION_INDEX_VALUES, value)
    }
}

/// Whether a program can read the indexes of a table while the DELETE that
/// DROP TABLE runs deletes the rows of the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DroppedTableIndexes {
    /// A program can read the indexes, so the DELETE writes them.
    MayBeRead,
    /// No program reads the indexes before DROP TABLE destroys them, so the
    /// DELETE does not write them.
    Unread,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Signature of a hash build to allow reuse when inputs are unchanged.
/// TODO: this is very heavy... we might consider hashing instead of storing full data.
pub(crate) struct HashBuildSignature {
    /// WHERE term indices used as hash join keys.
    pub(crate) join_key_indices: Vec<usize>,
    /// Build-table columns stored as payload.
    pub(crate) payload_refs: Vec<MaterializedColumnRef>,
    /// Affinity string applied to join keys.
    pub(crate) key_affinities: CompactString,
    /// Whether a bloom filter is enabled for this build.
    pub(crate) use_bloom_filter: bool,
    /// Rowid input cursor when the build side is materialized.
    pub(crate) materialized_input_cursor: Option<CursorID>,
}

/// Information about a materialized CTE, used for sharing data across multiple references.
#[derive(Debug, Clone)]
pub struct MaterializedCteInfo {
    /// The ephemeral table cursor holding materialized CTE data.
    pub cursor_id: CursorID,
    /// The table definition, needed for allocating dup cursors with the same CursorType.
    pub table: Arc<BTreeTable>,
    /// Number of result columns.
    pub(crate) num_columns: usize,
    /// Subroutine that fills the table the first time it runs. A later reference
    /// calls it before `OpenDup`, because the first reference can be on a path
    /// that never runs. A CTE that reads an outer row is never shared, so each of
    /// its references fills its own table.
    pub(crate) fill_subroutine: Subroutine,
}

#[derive(Debug, Clone, Copy)]
pub struct Subroutine {
    pub label: BranchOffset,
    pub(crate) return_reg: usize,
}

#[derive(Debug, Clone)]
pub enum CursorType {
    BTreeTable(Arc<BTreeTable>),
    BTreeIndex(Arc<Index>),
    IndexMethod(Arc<dyn IndexMethodAttachment>),
    Pseudo(PseudoCursorType),
    Sorter,
    VirtualTable(Arc<VirtualTable>),
    MaterializedView(
        Arc<BTreeTable>,
        Arc<crate::sync::Mutex<crate::incremental::view::IncrementalView>>,
    ),
    /// Read-only cursor over the transaction's captured delta for one base
    /// table of a materialized view. Rows are the base columns plus a
    /// trailing weight column; opened by maintenance programs at commit time.
    ViewDelta {
        view_name: String,
        table: Arc<BTreeTable>,
    },
}

impl CursorType {
    pub const fn is_index(&self) -> bool {
        matches!(self, CursorType::BTreeIndex(_))
    }

    pub(super) fn get_explain_description(&self) -> String {
        let out = match self {
            CursorType::BTreeTable(btree_table) => {
                let mut col_count = btree_table.columns().len();
                if btree_table.get_rowid_alias_column().is_none() {
                    col_count += 1;
                }
                Some((
                    col_count,
                    btree_table
                        .columns()
                        .iter()
                        .map(|col| {
                            if let Some(coll) = col.text_collation() {
                                format!("{coll}")
                            } else {
                                "B".to_string()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(","),
                ))
            }
            CursorType::BTreeIndex(index) => {
                let mut col_count = index.columns.len();
                if index.has_rowid {
                    col_count += 1;
                }
                Some((
                    col_count,
                    index
                        .columns
                        .iter()
                        .map(|col| {
                            let sign = match col.order {
                                SortOrder::Asc => "",
                                SortOrder::Desc => "-",
                            };
                            if col.collation == CollationSeq::BINARY {
                                format!("{sign}B")
                            } else {
                                format!("{sign}{}", col.collation)
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(","),
                ))
            }
            _ => None,
        };

        out.map_or(String::new(), |(col_count, collations)| {
            format!("k({col_count},{collations})")
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Copy)]
pub enum QueryMode {
    Normal,
    Explain,
    ExplainQueryPlan { format: ast::EqpFormat },
}

impl QueryMode {
    pub const fn new(cmd: &ast::Cmd) -> Self {
        match cmd {
            ast::Cmd::ExplainQueryPlan { format, .. } => {
                QueryMode::ExplainQueryPlan { format: *format }
            }
            ast::Cmd::Explain(_) => QueryMode::Explain,
            ast::Cmd::Stmt(_) => QueryMode::Normal,
        }
    }
}

pub struct ProgramBuilderOpts {
    pub num_cursors: usize,
    pub(crate) approx_num_insns: usize,
    pub(crate) approx_num_labels: usize,
}

impl ProgramBuilderOpts {
    pub const fn new(
        num_cursors: usize,
        approx_num_insns: usize,
        approx_num_labels: usize,
    ) -> Self {
        Self {
            num_cursors,
            approx_num_insns,
            approx_num_labels,
        }
    }
}

/// Use this macro to emit an OP_Explain instruction.
/// Please use this macro instead of calling emit_explain() directly,
/// because we want to avoid building the `EqpDetail` if we are not in explain mode.
#[macro_export]
macro_rules! emit_explain {
    ($builder:expr, $push:expr, $detail:expr) => {
        if let $crate::QueryMode::ExplainQueryPlan { .. } = $builder.get_query_mode() {
            $builder.emit_explain_should_not_be_called_directly($push, $detail);
        }
    };
}

impl ProgramBuilder {
    /// Run a nested emission scope without leaking its result-column register base
    /// into the surrounding builder state.
    pub(crate) fn with_scoped_result_cols_start<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let saved = self.reg_result_cols_start;
        let result = f(self);
        self.reg_result_cols_start = saved;
        result
    }

    pub fn new(
        query_mode: QueryMode,
        ident_rules: &'static dyn crate::schema::ident::IdentRules,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
    ) -> Self {
        ProgramBuilder::_new(
            query_mode,
            ident_rules,
            capture_data_changes_info,
            opts,
            None,
            false,
            false,
            0,
        )
    }
    /// Create a ProgramBuilder for a trigger subprogram. `mvcc_enabled` must match the
    /// parent program's `is_mvcc_enabled()`: a trigger runs inside the same transaction
    /// as its parent statement, so code emitted for it (e.g. CDC change id allocation)
    /// must take the same MVCC-aware or MVCC-unaware path the parent takes.
    ///
    /// `subprogram_depth` is the nesting level of the trigger program: one more
    /// than the level of the program that fires the trigger.
    pub(crate) fn new_for_trigger(
        query_mode: QueryMode,
        ident_rules: &'static dyn crate::schema::ident::IdentRules,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
        trigger: Arc<Trigger>,
        mvcc_enabled: bool,
        subprogram_depth: usize,
    ) -> Self {
        ProgramBuilder::_new(
            query_mode,
            ident_rules,
            capture_data_changes_info,
            opts,
            Some(trigger),
            true,
            mvcc_enabled,
            subprogram_depth,
        )
    }
    /// Create a ProgramBuilder for a subprogram (FK actions, etc.) that runs within
    /// an existing transaction and doesn't emit Transaction instructions.
    ///
    /// `mvcc_enabled` must match the parent program's `is_mvcc_enabled()`: the
    /// subprogram runs inside the same transaction as its parent statement, so code
    /// emitted for it (e.g. CDC change id allocation) must take the same MVCC-aware
    /// or MVCC-unaware path the parent takes.
    ///
    /// `subprogram_depth` is the nesting level of the subprogram: one more than the
    /// level of the program that executes it, or 0 for a program that no other
    /// program executes.
    pub(crate) fn new_for_subprogram(
        query_mode: QueryMode,
        ident_rules: &'static dyn crate::schema::ident::IdentRules,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
        mvcc_enabled: bool,
        subprogram_depth: usize,
    ) -> Self {
        ProgramBuilder::_new(
            query_mode,
            ident_rules,
            capture_data_changes_info,
            opts,
            None,
            true,
            mvcc_enabled,
            subprogram_depth,
        )
    }

    #[turso_macros::trace_stack]
    #[expect(clippy::too_many_arguments)]
    fn _new(
        query_mode: QueryMode,
        ident_rules: &'static dyn crate::schema::ident::IdentRules,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
        trigger: Option<Arc<Trigger>>,
        is_subprogram: bool,
        mvcc_enabled: bool,
        subprogram_depth: usize,
    ) -> Self {
        Self {
            table_reference_counter: TableRefIdCounter::new(),
            next_free_register: 1,
            free_register_ranges: Vec::new(),
            next_free_cursor_id: 0,
            free_cursor_ids: Vec::new(),
            unknown_key_collation: None,
            next_hash_table_id: HASH_TABLE_ID_BASE,
            insns: take_spare(
                SPARE_INSNS.with(std::cell::Cell::take),
                opts.approx_num_insns,
            ),
            cursor_ref: Vec::with_capacity(opts.num_cursors),
            constant_spans: smallvec::SmallVec::new(),
            reusable_constants: Vec::new(),
            constants_in_place_depth: 0,
            expr_depth: 0,
            label_to_resolved_offset: take_spare(
                SPARE_LABELS.with(std::cell::Cell::take),
                opts.approx_num_labels,
            ),
            max_label_anchor: None,
            explain: ExplainInfo::default(),
            parameters: Parameters::new(),
            result_columns: Vec::new(),
            result_column_types: None,
            result_array_decode: Vec::new(),
            result_column_branches: Vec::new(),
            table_references: TableReferences::new(vec![], vec![]),
            nested_level: 0,
            // These labels will be filled when `prologue()` is called
            init_label: BranchOffset::Placeholder,
            start_offset: BranchOffset::Placeholder,
            capture_data_changes_info,
            mvcc_enabled,
            ident_rules,
            txn_mode: TransactionMode::None,
            write_databases: BitSet::default(),
            read_databases: BitSet::default(),
            mode: BuilderQueryMode::new(query_mode),
            reg_result_cols_start: None,
            flags: ProgramBuilderFlags::new(is_subprogram),
            emitted_function_call: false,
            emitted_abort: false,
            trigger,
            trigger_conflict_override: None,
            cursor_overrides: Vec::new(),
            next_cte_id: 0,
            materialized_ctes: HashMap::default(),
            subquery_result_regs: HashMap::default(),
            maps: None,
            next_subquery_eqp_id: 1,
            target_union_type: None,
            has_materialized_views: false,
            required_permissions: Vec::new(),
            subprogram_depth,
            case_test_register: None,
            open_domains: Vec::new(),
        }
    }

    pub(crate) const fn next_subquery_eqp_id(&mut self) -> usize {
        let id = self.next_subquery_eqp_id;
        self.next_subquery_eqp_id += 1;
        id
    }

    pub(crate) const fn alloc_hash_table_id(&mut self) -> usize {
        let id = self.next_hash_table_id;
        self.next_hash_table_id = self
            .next_hash_table_id
            .checked_add(1)
            .expect("hash table id overflow");
        id
    }

    pub(crate) fn binding(&mut self) -> crate::translate::bind::BindContext<'_> {
        crate::translate::bind::BindContext::new(
            self.ident_rules,
            &mut self.table_reference_counter,
            &mut self.next_cte_id,
            self.trigger.is_some(),
        )
    }

    /// Check if a CTE has already been materialized.
    /// Returns the materialization info if the CTE cursor can be shared via OpenDup.
    pub(crate) fn get_materialized_cte(&self, cte_id: usize) -> Option<&MaterializedCteInfo> {
        self.materialized_ctes.get(&cte_id)
    }

    /// Register a materialized CTE so that subsequent references can share it via OpenDup.
    pub(crate) fn register_materialized_cte(&mut self, cte_id: usize, info: MaterializedCteInfo) {
        self.materialized_ctes.insert(cte_id, info);
    }

    /// The union type that `union_value()` resolves its tags against.
    pub(crate) fn target_union_type(&self) -> Option<&Arc<crate::schema::TypeDef>> {
        self.target_union_type.as_ref()
    }

    /// Runs `f` while `union_value()` resolves its tags against the type named
    /// `type_name` in `schema`. If that type is not a union type, `union_value()`
    /// fails in `f`. After `f`, also when `f` fails, the earlier type applies
    /// again, because a nested `union_value()` is in an expression that can
    /// still use the outer type.
    pub(crate) fn with_target_union_type<T>(
        &mut self,
        schema: &Schema,
        type_name: &str,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let union_type = schema
            .get_type_def_unchecked(type_name)
            .filter(|td| td.is_union())
            .cloned();
        let earlier = std::mem::replace(&mut self.target_union_type, union_type);
        let result = f(self);
        self.target_union_type = earlier;
        result
    }

    /// Set the trigger conflict override. When set, all triggers fired from this program
    /// should use this conflict resolution instead of their own OR clauses.
    pub(crate) const fn set_trigger_conflict_override(&mut self, resolve_type: ResolveType) {
        self.trigger_conflict_override = Some(resolve_type);
    }

    /// Returns true if the given hash table id should be kept open across subplans.
    pub(crate) fn should_keep_hash_table_open(&self, hash_table_id: usize) -> bool {
        self.maps
            .as_deref()
            .is_some_and(|maps| maps.hash_tables_to_keep_open.get(hash_table_id))
    }

    /// Set the set of hash tables to keep open across subplans.
    pub(crate) fn set_hash_tables_to_keep_open(&mut self, tables: &BitSet) {
        self.maps_mut().hash_tables_to_keep_open.clone_from(tables);
    }

    /// Reset the set of hash tables to keep open.
    pub(crate) fn clear_hash_tables_to_keep_open(&mut self) {
        if let Some(maps) = self.maps.as_deref_mut() {
            maps.hash_tables_to_keep_open = BitSet::default();
        }
    }

    /// Returns true if the given hash build signature matches the recorded one for the given hash table id.
    pub(crate) fn hash_build_signature_matches(
        &self,
        hash_table_id: usize,
        signature: &HashBuildSignature,
    ) -> bool {
        self.maps
            .as_deref()
            .and_then(|maps| maps.hash_build_signatures.get(&hash_table_id))
            .is_some_and(|existing| existing == signature)
    }

    /// Returns true if there is a recorded hash build signature for the given hash table id.
    pub(crate) fn has_hash_build_signature(&self, hash_table_id: usize) -> bool {
        self.maps
            .as_deref()
            .is_some_and(|maps| maps.hash_build_signatures.contains_key(&hash_table_id))
    }

    /// Insert or update the hash build signature for the given hash table id.
    pub(crate) fn record_hash_build_signature(
        &mut self,
        hash_table_id: usize,
        signature: HashBuildSignature,
    ) {
        self.maps_mut()
            .hash_build_signatures
            .insert(hash_table_id, signature);
    }

    /// Clear the hash build signature for the given hash table id.
    pub(crate) fn clear_hash_build_signature(&mut self, hash_table_id: usize) {
        if let Some(maps) = self.maps.as_deref_mut() {
            maps.hash_build_signatures.remove(&hash_table_id);
        }
    }

    /// Store the result_columns_start_reg for a FROM clause subquery by its internal_id.
    /// Used so nested subqueries can access columns from outer query subqueries.
    pub(crate) fn set_subquery_result_reg(
        &mut self,
        internal_id: TableInternalId,
        result_reg: usize,
    ) {
        self.subquery_result_regs.insert(internal_id, result_reg);
    }

    /// Look up the result_columns_start_reg for a FROM clause subquery by its internal_id.
    /// Returns None if the subquery hasn't been emitted yet.
    pub(crate) fn get_subquery_result_reg(&self, internal_id: TableInternalId) -> Option<usize> {
        self.subquery_result_regs.get(&internal_id).copied()
    }

    /// The register that `name` resolves to in a custom type expression, if
    /// [Self::set_id_register_override] set one.
    pub(crate) fn id_register_override(&self, name: &str) -> Option<usize> {
        self.maps
            .as_deref()?
            .id_register_overrides
            .get(name)
            .copied()
    }

    /// Makes `name` resolve to `reg` in the custom type expressions that the
    /// builder translates until [Self::clear_id_register_overrides]. For
    /// example, `value` resolves to the register of the input value.
    pub(crate) fn set_id_register_override(&mut self, name: String, reg: usize) {
        self.maps_mut().id_register_overrides.insert(name, reg);
    }

    /// Ends the overrides that [Self::set_id_register_override] set.
    pub(crate) fn clear_id_register_overrides(&mut self) {
        if let Some(maps) = self.maps.as_deref_mut() {
            maps.id_register_overrides.clear();
        }
    }

    /// The rare maps, made if the builder has none, for an insert.
    fn maps_mut(&mut self) -> &mut BuilderMaps {
        self.maps.get_or_insert_with(Box::default)
    }

    /// Mark that this statement may modify/insert multiple rows (mirrors SQLite's sqlite3MultiWrite).
    /// When false, statement journals are skipped since single-write statements are atomic.
    pub(crate) const fn set_multi_write(&mut self, is_multi_write: bool) {
        self.flags.set_is_multi_write(is_multi_write);
    }

    /// Mark that this statement may throw an ABORT exception (mirrors SQLite's sqlite3MayAbort).
    pub(crate) const fn set_may_abort(&mut self, may_abort: bool) {
        self.flags.set_may_abort(may_abort);
    }

    /// True if this statement may throw an ABORT exception. Combines the
    /// translate paths' constraint analysis with emission taint: any emitted
    /// function call can raise at runtime, like SQLite's
    /// sqlite3VdbeAddFunctionCall() → sqlite3MayAbort(), and so can the code
    /// that [`Self::mark_may_abort`] records. The taint is a separate
    /// monotonic bit (not folded into the flag) because the analysis assigns
    /// the flag mid-translation and would clobber it.
    pub(crate) const fn may_abort(&self) -> bool {
        self.flags.may_abort() || self.emitted_function_call || self.emitted_abort
    }

    /// Record that code emitted into this program may raise an ABORT: a call
    /// to a trigger subprogram whose body may abort, or a function such as
    /// `nextval()` that compiles to custom bytecode instead of `Insn::Function`.
    /// `emit_insn` records the halts that raise an error by itself (see
    /// [`Self::halt_may_abort`]). Mirrors the sqlite3MayAbort() calls that
    /// SQLite makes while it codes these, which set the flag on the top-level
    /// statement.
    pub(crate) const fn mark_may_abort(&mut self) {
        self.emitted_abort = true;
    }

    pub(crate) const fn capture_data_changes_info(&self) -> &Option<CaptureDataChangesInfo> {
        &self.capture_data_changes_info
    }

    /// Nesting level of this program: 0 for the program of a statement, and one
    /// more than the level of the parent program for a trigger or foreign key
    /// action program.
    pub(crate) const fn subprogram_depth(&self) -> usize {
        self.subprogram_depth
    }

    /// Whether the main database uses MVCC journal mode. See `Self::mvcc_enabled`.
    pub(crate) const fn is_mvcc_enabled(&self) -> bool {
        self.mvcc_enabled
    }

    pub(crate) fn ident_rules(&self) -> &'static dyn crate::schema::ident::IdentRules {
        self.ident_rules
    }

    pub(crate) fn set_mvcc_enabled(&mut self, enabled: bool) {
        self.mvcc_enabled = enabled;
    }

    /// Whether this program has already emitted a call to a trigger or FK action
    /// subprogram (an `Insn::Program`). Used to tell whether a trigger or FK action fired
    /// during the statement, which may have captured a CDC row even when this program's own
    /// target table was not captured (e.g. a TEMP table).
    pub(crate) fn has_emitted_program_call(&self) -> bool {
        self.insns
            .iter()
            .any(|insn| matches!(insn, Insn::Program { .. }))
    }

    pub fn extend(&mut self, opts: &ProgramBuilderOpts) {
        let needed = self.insns.len() + opts.approx_num_insns;
        if needed > self.insns.capacity() {
            // At least double the capacity, as `Vec::reserve` does. Round up
            // to a power of two, as `reserve_insns` does, so that an estimate
            // that is a little too small often needs no doubling. Each
            // doubling copies all the instructions.
            self.move_insns_to_capacity(needed.next_power_of_two().max(2 * self.insns.capacity()));
        }
        self.cursor_ref.reserve(opts.num_cursors);
        self.label_to_resolved_offset
            .reserve(opts.approx_num_labels);
    }

    /// Make room for at least `additional` more instructions. The capacity
    /// grows to a power of two, as repeated doubling of the `Vec` would make
    /// it, but the instructions are copied only once.
    pub(crate) fn reserve_insns(&mut self, additional: usize) {
        let needed = self.insns.len() + additional;
        if needed > self.insns.capacity() {
            self.move_insns_to_capacity(needed.next_power_of_two());
        }
    }

    /// Move the instructions to a new allocation for `capacity` instructions.
    /// `Vec::reserve` calls `realloc`, which copies all of the old allocation,
    /// because it does not know which part of it holds instructions. When a
    /// statement reserves its estimate, only a few of the 32 instructions that
    /// the builder starts with are in use.
    fn move_insns_to_capacity(&mut self, capacity: usize) {
        let mut insns = Vec::with_capacity(capacity);
        insns.append(&mut self.insns);
        self.insns = insns;
    }

    /// Start a new constant span. The next instruction to be emitted will be the first
    /// instruction in the span.
    pub(crate) fn constant_span_start(&mut self) -> usize {
        let span = self.constant_spans.len();
        let start = self.insns.len();
        self.constant_spans.push((start, usize::MAX));
        span
    }

    /// End the current constant span. The last instruction that was emitted is the last
    /// instruction in the span.
    pub(crate) fn constant_span_end(&mut self, span_idx: usize) {
        let span = &mut self.constant_spans[span_idx];
        if span.1 == usize::MAX {
            span.1 = self.insns.len().saturating_sub(1);
        }
    }

    /// End all constant spans that are currently open. This is used to handle edge cases
    /// where we think a parent expression is constant, but we decide during the evaluation
    /// of one of its children that it is not.
    pub(crate) fn constant_span_end_all(&mut self) {
        for span in self.constant_spans.iter_mut() {
            if span.1 == usize::MAX {
                span.1 = self.insns.len().saturating_sub(1);
            }
        }
    }

    /// Moves the instructions that `emit` emits to the end of the program,
    /// where Init jumps before the first row is read, so they run once per
    /// statement. Unlike a constant expression, they do not have to be
    /// constant: `random()` emitted here is called once and every row sees
    /// the same value. They must not read a cursor, because none is open yet.
    pub(crate) fn emit_once_per_statement<T>(
        &mut self,
        emit: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        turso_assert!(
            !self.constant_span_is_open(),
            "code that runs once per statement is emitted outside constant code"
        );
        let first_span_of_emit = self.constant_spans.len();
        let first_insn = self.insns.len();
        // The code that `emit` emits can branch, so a constant inside it is
        // not always loaded, and its register cannot be reused.
        self.constants_in_place_depth += 1;
        let result = emit(self);
        self.constants_in_place_depth -= 1;
        let result = result?;
        // One span over everything `emit` emitted replaces the spans of the
        // constant expressions inside it.
        self.constant_spans.truncate(first_span_of_emit);
        if self.insns.len() > first_insn {
            self.constant_spans.push((first_insn, self.insns.len() - 1));
        }
        Ok(result)
    }

    /// Runs `compile`, which compiles one expression, one level deeper in
    /// the expression that is compiled now.
    pub(crate) fn compile_nested_expr<T>(
        &mut self,
        compile: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        self.expr_depth += 1;
        let result = compile(self);
        self.expr_depth -= 1;
        result
    }

    /// How many expressions hold the expression that is compiled now, in
    /// the expression that it is a part of. The top of an expression has 0.
    pub(crate) fn depth_of_compiled_expr(&self) -> usize {
        self.expr_depth.saturating_sub(1)
    }

    /// Check if there is a constant span that is currently open.
    pub(crate) fn constant_span_is_open(&self) -> bool {
        self.constant_spans
            .last()
            .is_some_and(|(_, end)| *end == usize::MAX)
    }

    /// Get the index of the next constant span.
    pub(crate) fn constant_spans_next_idx(&self) -> usize {
        self.constant_spans.len()
    }

    /// Starts code whose constant expressions stay where they are emitted,
    /// and returns the index of the next constant span. The code ends with
    /// [Self::constant_spans_invalidate_after] called with that index.
    pub(crate) fn constants_in_place_start(&mut self) -> usize {
        self.constants_in_place_depth += 1;
        self.constant_spans.len()
    }

    /// Invalidate all constant spans after the given index. This is used when we want to
    /// be sure that constant optimization is never used for translating a given expression.
    /// See `crate::translate::expr::translate_expr_no_constant_opt()` for more details.
    pub(crate) fn constant_spans_invalidate_after(&mut self, idx: usize) {
        self.constants_in_place_depth -= 1;
        self.constant_spans.truncate(idx);
    }

    /// Whether constant expressions stay where they are emitted, see
    /// [Self::constants_in_place_start].
    pub(crate) const fn constants_in_place(&self) -> bool {
        self.constants_in_place_depth > 0
    }

    /// Whether the register of a constant can be given to an equal constant.
    /// A subprogram does not move its constants to an init section (see
    /// [Self::epilogue]), and [Self::constants_in_place_start] keeps them
    /// where they are emitted, so in both a constant is not loaded before
    /// every instruction that would read its register.
    fn constants_are_reusable(&self) -> bool {
        !self.flags.is_subprogram() && self.constants_in_place_depth == 0
    }

    /// The register of a constant equal to `expr` that
    /// [Self::add_reusable_constant] recorded.
    pub(crate) fn reusable_constant_register(&self, expr: &ast::Expr) -> Option<usize> {
        if !self.constants_are_reusable() {
            return None;
        }
        self.reusable_constants
            .iter()
            .find(|(constant, _)| constant == expr)
            .map(|(_, reg)| *reg)
    }

    /// Records that `reg` holds the value of the constant `expr`, which the
    /// instructions from the start of the constant span `span_idx` to the last
    /// instruction load. It records nothing unless all of those instructions
    /// are in that span: only then do they move to the init section, which
    /// runs before any instruction that can read `reg`.
    pub(crate) fn add_reusable_constant(&mut self, expr: &ast::Expr, reg: usize, span_idx: usize) {
        if !self.constants_are_reusable() || self.constant_spans.len() != span_idx + 1 {
            return;
        }
        let (start, end) = self.constant_spans[span_idx];
        if start <= end && end + 1 == self.insns.len() {
            self.reusable_constants.push((expr.clone(), reg));
        }
    }

    pub fn alloc_register(&mut self) -> usize {
        self.alloc_registers(1)
    }

    pub fn alloc_registers(&mut self, amount: usize) -> usize {
        if amount == 0 {
            return self.next_free_register;
        }
        if let Some(index) = self
            .free_register_ranges
            .iter()
            .position(|range| range.len() >= amount)
        {
            let reg = self.free_register_ranges[index].start;
            self.free_register_ranges[index].start += amount;
            if self.free_register_ranges[index].is_empty() {
                self.free_register_ranges.remove(index);
            }
            return reg;
        }
        let reg = self.next_free_register;
        self.next_free_register += amount;
        reg
    }

    /// Allow later code to use registers that a removed plan had reserved.
    pub(crate) fn release_registers(&mut self, start: usize, amount: usize) {
        if amount == 0 {
            return;
        }
        let end = start.checked_add(amount).expect("register range overflow");
        turso_assert!(start > 0 && end <= self.next_free_register);
        self.free_register_ranges.push(start..end);
        self.free_register_ranges
            .sort_unstable_by_key(|range| range.start);

        let mut merged: Vec<Range<usize>> = Vec::with_capacity(self.free_register_ranges.len());
        for range in self.free_register_ranges.drain(..) {
            if let Some(last) = merged.last_mut() {
                turso_assert!(last.end <= range.start, "register range released twice");
                if last.end == range.start {
                    last.end = range.end;
                    continue;
                }
            }
            merged.push(range);
        }
        self.free_register_ranges = merged;

        while self
            .free_register_ranges
            .last()
            .is_some_and(|range| range.end == self.next_free_register)
        {
            let range = self
                .free_register_ranges
                .pop()
                .expect("last register range was present");
            self.next_free_register = range.start;
        }
    }

    /// Returns the next register that will be allocated by alloc_register/alloc_registers.
    pub const fn peek_next_register(&self) -> usize {
        self.next_free_register
    }

    pub(crate) fn alloc_registers_and_init_w_null(&mut self, amount: usize) -> usize {
        let reg = self.alloc_registers(amount);
        self.emit_insn(Insn::Null {
            dest: reg,
            dest_end: if amount == 1 {
                None
            } else {
                Some(reg + amount - 1)
            },
        });
        reg
    }

    pub(crate) fn alloc_cursor_id_keyed(
        &mut self,
        key: CursorKey,
        cursor_type: CursorType,
    ) -> usize {
        turso_assert!(
            !self
                .cursor_ref
                .iter()
                .any(|(k, _)| k.as_ref().is_some_and(|k| k.equals(&key))),
            "duplicate cursor key"
        );
        self._alloc_cursor_id(Some(key), cursor_type)
    }

    pub(crate) fn alloc_cursor_id_keyed_if_not_exists(
        &mut self,
        key: CursorKey,
        cursor_type: CursorType,
    ) -> usize {
        if let Some(cursor_id) = self.resolve_cursor_id_safe(&key) {
            cursor_id
        } else {
            self._alloc_cursor_id(Some(key), cursor_type)
        }
    }

    /// allocate proper cursor for the given index (either [CursorType::BTreeIndex] or [CursorType::IndexMethod])
    pub fn alloc_cursor_index(
        &mut self,
        key: Option<CursorKey>,
        index: &Arc<Index>,
    ) -> crate::Result<usize> {
        tracing::debug!("alloc cursor: {:?} {:?}", key, index.index_method.is_some());
        let module = index.index_method.as_ref();
        if let Some(m) = module {
            if !m.definition().backing_btree {
                return Ok(self._alloc_cursor_id(key, CursorType::IndexMethod(m.clone())));
            }
        }
        Ok(self._alloc_cursor_id(key, CursorType::BTreeIndex(index.clone())))
    }

    pub(crate) fn alloc_cursor_index_if_not_exists(
        &mut self,
        key: CursorKey,
        index: &Arc<Index>,
    ) -> crate::Result<usize> {
        if let Some(cursor_id) = self.resolve_cursor_id_safe(&key) {
            Ok(cursor_id)
        } else {
            self.alloc_cursor_index(Some(key), index)
        }
    }

    pub fn alloc_cursor_id(&mut self, cursor_type: CursorType) -> usize {
        self._alloc_cursor_id(None, cursor_type)
    }

    fn _alloc_cursor_id(&mut self, key: Option<CursorKey>, cursor_type: CursorType) -> usize {
        if self.unknown_key_collation.is_none() {
            self.unknown_key_collation = unknown_key_collation(&cursor_type);
        }
        if let Some(cursor) = self.free_cursor_ids.pop() {
            self.cursor_ref[cursor] = (key, cursor_type);
            return cursor;
        }
        let cursor = self.next_free_cursor_id;
        self.next_free_cursor_id += 1;
        self.cursor_ref.push((key, cursor_type));
        turso_assert_eq!(self.cursor_ref.len(), self.next_free_cursor_id);
        cursor
    }

    /// Allow later code to use a cursor that a removed plan had reserved.
    pub(crate) fn release_cursor_id(&mut self, cursor_id: usize) {
        turso_assert!(cursor_id < self.next_free_cursor_id);
        turso_assert!(!self.free_cursor_ids.contains(&cursor_id));

        if cursor_id + 1 == self.next_free_cursor_id {
            self.cursor_ref.pop();
            self.next_free_cursor_id -= 1;
            while let Some(index) = self
                .free_cursor_ids
                .iter()
                .position(|id| *id + 1 == self.next_free_cursor_id)
            {
                self.free_cursor_ids.remove(index);
                self.cursor_ref.pop();
                self.next_free_cursor_id -= 1;
            }
            return;
        }

        self.free_cursor_ids.push(cursor_id);
        self.free_cursor_ids
            .sort_unstable_by(|left, right| right.cmp(left));
    }

    pub fn add_pragma_result_column(&mut self, col_name: String) {
        // TODO figure out a better type definition for ResultSetColumn
        // or invent another way to set pragma result columns
        let expr = ast::Expr::Id(ast::Name::empty());
        self.result_columns.push(ResultSetColumn {
            expr,
            alias: Some(col_name.into()),
            implicit_column_name: None,
            written_name: None,
            contains_aggregates: false,
            values_type: None,
            value_type: None,
            name_source: NameSource::Expression,
        });
    }

    #[instrument(skip(self), level = Level::DEBUG)]
    pub fn emit_insn(&mut self, insn: Insn) {
        // This seemingly empty trace here is needed so that a function span is emmited with it
        tracing::trace!("");
        self.flags
            .set_readonly(self.flags.readonly() & insn.is_readonly());
        self.flags
            .set_reads_database_file(self.flags.reads_database_file() | insn.reads_database_file());
        // Any function can raise at runtime, and so can the conversion of a
        // type; see Self::may_abort.
        if matches!(insn, Insn::Function { .. } | Insn::TypeConversion { .. }) {
            self.emitted_function_call = true;
        }

        match &insn {
            Insn::Halt {
                err_code, on_error, ..
            } if Self::halt_may_abort(*err_code, *on_error) => {
                self.emitted_abort = true;
            }
            Insn::HaltIfNull {
                err_code, on_error, ..
            } if Self::halt_may_abort(
                *err_code,
                crate::vdbe::insn::HaltAction::Error(*on_error),
            ) =>
            {
                self.emitted_abort = true;
            }
            Insn::FkRestrict { .. } => {
                self.emitted_abort = true;
            }
            _ => {}
        }
        if let Insn::Column {
            cursor_id,
            column,
            dest,
            default,
        } = insn
        {
            self.emit_column_maybe_fused(cursor_id, column, dest, default);
            return;
        }
        self.insns.push(insn);
    }

    /// Whether a Halt or HaltIfNull with these operands raises an error that
    /// undoes the statement (ABORT), so the statement needs a savepoint.
    /// SQLite calls sqlite3MayAbort() for each halt it codes with OE_Abort:
    /// constraint halts (sqlite3HaltConstraint), window frame and nth_value
    /// argument checks (window.c windowCheckValue), and RAISE(ABORT).
    /// SQLITE_FULL (AUTOINCREMENT out of rowids) is left out: SQLite raises
    /// it from OP_NewRowid without sqlite3MayAbort(), and without a statement
    /// journal it rolls back the transaction.
    fn halt_may_abort(err_code: usize, on_error: crate::vdbe::insn::HaltAction) -> bool {
        use crate::{error::ErrorAction, vdbe::insn::HaltAction};
        if err_code == 0 || err_code == crate::error::SQLITE_FULL {
            return false;
        }

        match on_error {
            HaltAction::Error(action) | HaltAction::Raise(action) => action == ErrorAction::Abort,
            HaltAction::Ignore => false,
        }
    }

    /// Emit a deferred table seek when the index can identify a table row.
    pub(crate) fn emit_deferred_seek(
        &mut self,
        index_cursor_id: CursorID,
        table_cursor_id: CursorID,
    ) {
        let cursor_type = self.get_cursor_type(index_cursor_id);
        // A rowid-free index cannot identify a base-table row. Such a plan must
        // read all required values from the index. SQLite emits no DeferredSeek.
        if matches!(cursor_type, Some(CursorType::BTreeIndex(index)) if !index.has_rowid) {
            return;
        }
        turso_assert!(
            matches!(
                cursor_type,
                Some(CursorType::BTreeIndex(_) | CursorType::IndexMethod(_))
            ),
            "a deferred seek requires an index cursor"
        );
        self.emit_insn(Insn::DeferredSeek {
            index_cursor_id,
            table_cursor_id,
        });
    }

    /// Emits a `Column` or `ColumnRange` opcode, fusing it into an immediately preceding `Column`
    /// or `ColumnRange` on the same cursor when both the column index and the destination register
    /// are exactly consecutive and no label is set to target the current opcode.
    fn emit_column_maybe_fused(
        &mut self,
        cursor_id: CursorID,
        column: usize,
        dest: usize,
        default: Option<Value>,
    ) {
        if self.column_run_fusable(cursor_id) && !self.label_targets_next_insn() {
            if let Some(prev_insn) = self.insns.last_mut() {
                match prev_insn {
                    Insn::Column {
                        cursor_id: prev_cursor,
                        column: prev_column,
                        dest: prev_dest,
                        default: prev_default,
                    } if *prev_cursor == cursor_id
                        && column == *prev_column + 1
                        && dest == *prev_dest + 1 =>
                    {
                        let defaults = vec![prev_default.take(), default];
                        *prev_insn = Insn::ColumnRange {
                            cursor_id,
                            start_column: *prev_column,
                            dest: *prev_dest,
                            defaults,
                        };
                        return;
                    }
                    Insn::ColumnRange {
                        cursor_id: prev_cursor,
                        start_column,
                        dest: prev_dest,
                        defaults,
                    } if *prev_cursor == cursor_id
                        && column == *start_column + defaults.len()
                        && dest == *prev_dest + defaults.len() =>
                    {
                        defaults.push(default);
                        return;
                    }
                    _ => {}
                }
            }
        }

        self.insns.push(Insn::Column {
            cursor_id,
            column,
            dest,
            default,
        });
    }

    fn column_run_fusable(&self, cursor_id: CursorID) -> bool {
        self.cursor_ref
            .get(cursor_id)
            .map(|(_, cursor_type)| cursor_type.accepts_column_range_fusing())
            .unwrap_or(false)
    }

    fn label_targets_next_insn(&self) -> bool {
        let Some(last) = self.insns.len().checked_sub(1) else {
            return false;
        };
        let last = last as u32;
        let targets = self.max_label_anchor == Some(last);
        crate::turso_debug_assert!(
            targets == self.label_to_resolved_offset.contains(&Some(last)),
            "the largest label anchor gives another answer than the labels"
        );
        targets
    }

    /// Emit an instruction that should not start or extend a constant span on its own.
    /// If a parent constant span is already open, the instruction is emitted normally
    /// within that span (the parent's `is_constant` classification takes precedence).
    #[instrument(skip(self), level = Level::DEBUG)]
    pub(crate) fn emit_no_constant_insn(&mut self, insn: Insn) {
        if !self.constant_span_is_open() {
            self.constant_span_end_all();
        }
        self.emit_insn(insn);
    }

    pub(crate) fn close_cursors(&mut self, cursors: &[CursorID]) {
        for cursor in cursors {
            self.emit_insn(Insn::Close { cursor_id: *cursor });
        }
    }

    pub(crate) fn emit_string8(&mut self, value: String, dest: usize) {
        self.emit_insn(Insn::String8 { value, dest });
    }

    pub fn emit_string8_new_reg(&mut self, value: String) -> usize {
        let dest = self.alloc_register();
        self.emit_insn(Insn::String8 { value, dest });
        dest
    }

    pub fn emit_int(&mut self, value: i64, dest: usize) {
        self.emit_insn(Insn::Integer { value, dest });
    }

    pub(crate) fn emit_bool(&mut self, value: bool, dest: usize) {
        self.emit_insn(Insn::Integer {
            value: if value { 1 } else { 0 },
            dest,
        });
    }

    pub(crate) fn emit_null(&mut self, dest: usize, dest_end: Option<usize>) {
        self.emit_insn(Insn::Null { dest, dest_end });
    }

    pub fn emit_result_row(&mut self, start_reg: usize, count: usize) {
        self.emit_insn(Insn::ResultRow { start_reg, count });
    }

    fn emit_halt(&mut self, rollback: bool) {
        self.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: 0,
            description: if rollback {
                CompactString::const_new("rollback")
            } else {
                CompactString::default()
            },
            on_error: crate::vdbe::insn::HaltAction::ABORT,
            description_reg: None,
        });
    }

    pub fn emit_halt_err(&mut self, err_code: usize, description: CompactString) {
        self.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code,
            description,
            on_error: crate::vdbe::insn::HaltAction::ABORT,
            description_reg: None,
        });
    }

    pub(crate) fn add_comment(&mut self, insn_index: BranchOffset, comment: &'static str) {
        if let BuilderQueryMode::Explain | BuilderQueryMode::ExplainQueryPlan { .. } = self.mode {
            self.explain
                .add_comment(insn_index.as_offset_int(), comment);
        }
    }

    pub const fn get_query_mode(&self) -> QueryMode {
        self.mode.query_mode()
    }

    /// Prefer calling the emit_explain! macro instead.
    pub fn emit_explain_should_not_be_called_directly(&mut self, push: bool, detail: EqpDetail) {
        let BuilderQueryMode::ExplainQueryPlan {
            current_parent_idx, ..
        } = self.mode
        else {
            return;
        };
        self.emit_insn(Insn::Explain {
            p1: self.insns.len(),
            p2: current_parent_idx,
            detail: Box::new(detail),
        });
        if push {
            let emitted = self.insns.len() - 1;
            *self.current_parent_idx_mut() = Some(emitted);
        }
    }

    /// Runs `emit`, which fills the table of a FROM clause subquery or CTE,
    /// under a `MATERIALIZE <name>` step of the query plan. For a CTE, the
    /// plan steps of the body are also listed in `cte_materializations`.
    pub(crate) fn with_materialization_eqp<T>(
        &mut self,
        cte_id: Option<usize>,
        name: &str,
        emit: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        emit_explain!(
            self,
            true,
            EqpDetail::Materialize {
                cte_id,
                name: name.to_string(),
            }
        );
        let insns_start = self.insns.len();
        let emitted = emit(self)?;
        self.pop_current_parent_explain();
        if let (Some(cte_id), true) = (cte_id, self.mode.is_explain_query_plan()) {
            let node_ids: Vec<usize> = (insns_start..self.insns.len())
                .filter(|&i| matches!(self.insns[i], Insn::Explain { .. }))
                .collect();
            if !node_ids.is_empty() {
                self.explain.add_cte_materialization(EqpCteMaterialization {
                    cte_id,
                    name: name.to_string(),
                    node_ids,
                });
            }
        }
        Ok(emitted)
    }

    pub(crate) fn pop_current_parent_explain(&mut self) {
        let BuilderQueryMode::ExplainQueryPlan {
            current_parent_idx: Some(current),
            ..
        } = self.mode
        else {
            return;
        };
        let Insn::Explain { p2, .. } = &self.insns[current] else {
            unreachable!("current_parent_idx must point to an Explain insn");
        };
        let grandparent = *p2;
        *self.current_parent_idx_mut() = grandparent;
    }

    /// Panics if `self.mode` is not `ExplainQueryPlan`.
    fn current_parent_idx_mut(&mut self) -> &mut Option<usize> {
        match &mut self.mode {
            BuilderQueryMode::ExplainQueryPlan {
                current_parent_idx, ..
            } => current_parent_idx,
            BuilderQueryMode::Normal | BuilderQueryMode::Explain => {
                unreachable!("caller must check EXPLAIN QUERY PLAN mode first")
            }
        }
    }

    pub(crate) fn mark_last_insn_constant(&mut self) {
        if self.constant_span_is_open() {
            // no need to mark this insn as constant as the surrounding parent expression is already constant
            return;
        }

        let prev = self.insns.len().saturating_sub(1);
        self.constant_spans.push((prev, prev));
    }

    fn emit_constant_insns(&mut self) {
        // Move compile-time constant instructions to the end of the program,
        // where they are executed once after Init jumps to it.

        // Stable partition: non-constant instructions first, then constant.
        // `extract_if` takes the constant instructions out and moves the other
        // instructions back in the same buffer, so the instructions before the
        // first constant one stay where they are, and no second buffer for
        // the whole program is necessary.
        // Each walk over the spans is O(n + m), where n = number of
        // instructions and m = number of constant spans.
        let len = self.insns.len();
        let spans = &self.constant_spans;
        // Spans can overlap, so their lengths do not give the number of
        // constant instructions. The first walk counts them, so that the
        // second walk knows the final position of each constant instruction.
        let mut span_idx = 0;
        let num_non_constant = (0..len)
            .filter(|&idx| !Self::insn_is_constant(spans, &mut span_idx, idx))
            .count();
        // Most programs have a few constant instructions and less than 64
        // instructions, so the two lists stay on the stack.
        let mut constant: smallvec::SmallVec<[Insn; 4]> =
            smallvec::SmallVec::with_capacity(len - num_non_constant);
        let mut old_to_new: smallvec::SmallVec<[usize; 64]> = smallvec::smallvec![0usize; len];
        let mut span_idx = 0;
        let mut old_idx = 0;
        let mut non_const_pos = 0;
        let mut const_pos = num_non_constant;
        constant.extend(self.insns.extract_if(.., |_| {
            let idx = old_idx;
            old_idx += 1;
            let is_constant = Self::insn_is_constant(spans, &mut span_idx, idx);
            let new_pos = if is_constant {
                &mut const_pos
            } else {
                &mut non_const_pos
            };
            old_to_new[idx] = *new_pos;
            *new_pos += 1;
            is_constant
        }));
        crate::turso_debug_assert!(
            non_const_pos == num_non_constant && const_pos == len,
            "both walks over the constant spans must classify each instruction the same way"
        );

        // One more slot for the `Goto` that `epilogue` emits after the constant
        // instructions. Without it, a full buffer doubles for that push.
        self.insns.reserve_exact(constant.len() + 1);
        self.insns.extend(constant);

        // A remapped anchor can be smaller than before, so the largest anchor
        // is found again.
        self.max_label_anchor = None;
        for label_index in 0..self.label_to_resolved_offset.len() {
            if let Some(old_offset) = self.label_to_resolved_offset[label_index] {
                let new_offset = old_to_new[old_offset as usize] as InsnReference;
                self.set_label_anchor(label_index, new_offset);
            }
        }

        self.explain.remap_insn_indices(&old_to_new);

        if self.mode.is_explain_query_plan() {
            for i in 0..self.insns.len() {
                let Insn::Explain { p2, .. } = &self.insns[i] else {
                    continue;
                };

                let new_p2 = p2.map(|old| old_to_new[old]);

                let Insn::Explain { p1, p2, .. } = &mut self.insns[i] else {
                    unreachable!();
                };

                *p1 = i;
                *p2 = new_p2;
            }

            let current_parent_idx = self.current_parent_idx_mut();
            *current_parent_idx = current_parent_idx.map(|old| old_to_new[old]);
        }
    }

    /// Tells if the instruction at `idx` is in a constant span. `span_idx` is
    /// a cursor into the sorted `spans` that only moves forward, so the calls
    /// must give each `idx` in increasing order, starting with `span_idx` at 0.
    fn insn_is_constant(spans: &[(usize, usize)], span_idx: &mut usize, idx: usize) -> bool {
        while *span_idx < spans.len() && spans[*span_idx].1 < idx {
            *span_idx += 1;
        }
        *span_idx < spans.len() && spans[*span_idx].0 <= idx
    }

    pub const fn offset(&self) -> BranchOffset {
        BranchOffset::Offset(self.insns.len() as InsnReference)
    }

    pub fn allocate_label(&mut self) -> BranchOffset {
        let label_n = self.label_to_resolved_offset.len();
        self.label_to_resolved_offset.push(None);
        BranchOffset::Label(label_n as u32)
    }

    /// Resolve a label to whatever instruction follows the one that was
    /// last emitted.
    ///
    /// Use this when your use case is: "the program should jump to whatever instruction
    /// follows the one that was previously emitted", and you don't care exactly
    /// which instruction that is. Examples include "the start of a loop", or
    /// "after the loop ends".
    ///
    /// It is important to handle those cases this way, because the precise
    /// instruction that follows any given instruction might change due to
    /// reordering the emitted instructions.
    #[inline]
    pub fn preassign_label_to_next_insn(&mut self, label: BranchOffset) {
        let BranchOffset::Label(label_number) = label else {
            unreachable!("preassign_label_to_next_insn requires a Label, got {label:?}");
        };
        let anchor = self.offset().as_offset_int().saturating_sub(1);
        self.set_label_anchor(label_number as usize, anchor);
    }

    /// Resolve `dest` so that it ends up pointing at the same final offset as
    /// `anchor`. `anchor` must already be preassigned. Use when several labels
    /// have to target the same logical program point but the point was
    /// anchored earlier (or in a different function) and
    /// `preassign_label_to_next_insn` cannot be called again at that moment.
    ///
    /// Using this helper (instead of capturing a raw `BranchOffset::Offset`
    /// from `program.offset()` and passing it to multiple resolutions) keeps
    /// all the linked labels correctly remapped when `emit_constant_insns`
    /// hoists compile-time constants — raw offsets don't get remapped, but
    /// label resolutions do.
    #[inline]
    pub(crate) fn link_label_to_other_label(&mut self, dest: BranchOffset, anchor: BranchOffset) {
        let BranchOffset::Label(dest_n) = dest else {
            unreachable!("link_label_to_other_label dest must be a Label, got {dest:?}");
        };
        let BranchOffset::Label(anchor_n) = anchor else {
            unreachable!("link_label_to_other_label anchor must be a Label, got {anchor:?}");
        };
        let resolution = self.label_to_resolved_offset[anchor_n as usize]
            .expect("anchor label must already be preassigned/resolved");
        self.set_label_anchor(dest_n as usize, resolution);
    }

    /// Anchor the label with index `label_index` at the instruction offset
    /// `anchor`, and keep `max_label_anchor` the largest anchor.
    #[inline]
    fn set_label_anchor(&mut self, label_index: usize, anchor: InsnReference) {
        self.label_to_resolved_offset[label_index] = Some(anchor);
        self.max_label_anchor = self.max_label_anchor.max(Some(anchor));
    }

    /// Resolve unresolved labels to a specific offset in the instruction list.
    ///
    /// This function scans all instructions and resolves any labels to their corresponding offsets.
    /// It ensures that all labels are resolved correctly and updates the target program counter (PC)
    /// of each instruction that references a label.
    fn resolve_labels(&mut self) -> crate::Result<()> {
        let resolve = |pc: &mut BranchOffset, insn_name: &str| -> crate::Result<()> {
            if let BranchOffset::Label(label) = pc {
                let Some(Some(anchor)) = self.label_to_resolved_offset.get(*label as usize) else {
                    crate::bail_corrupt_error!(
                        "Reference to undefined or unresolved label in {insn_name}: {label}"
                    );
                };
                *pc = BranchOffset::Offset(anchor + 1);
            }
            Ok(())
        };
        for insn in self.insns.iter_mut() {
            match insn {
                Insn::Init { target_pc } => {
                    resolve(target_pc, "Init")?;
                }
                Insn::Eq {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Eq")?;
                }
                Insn::Ne {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Ne")?;
                }
                Insn::Lt {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Lt")?;
                }
                Insn::Le {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Le")?;
                }
                Insn::Gt {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Gt")?;
                }
                Insn::Ge {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Ge")?;
                }
                Insn::If {
                    reg: _reg,
                    target_pc,
                    jump_if_null: _,
                } => {
                    resolve(target_pc, "If")?;
                }
                Insn::IfNot {
                    reg: _reg,
                    target_pc,
                    jump_if_null: _,
                } => {
                    resolve(target_pc, "IfNot")?;
                }
                Insn::Rewind { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "Rewind")?;
                }
                Insn::Last { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "Last")?;
                }
                Insn::Goto { target_pc } => {
                    resolve(target_pc, "Goto")?;
                }
                Insn::DecrJumpZero {
                    reg: _reg,
                    target_pc,
                } => {
                    resolve(target_pc, "DecrJumpZero")?;
                }
                Insn::SorterNext {
                    cursor_id: _cursor_id,
                    pc_if_next,
                } => {
                    resolve(pc_if_next, "SorterNext")?;
                }
                Insn::SorterSort { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "SorterSort")?;
                }
                Insn::SorterCompare {
                    pc_when_nonequal: target_pc,
                    ..
                } => {
                    resolve(target_pc, "SorterCompare")?;
                }
                Insn::NotNull {
                    reg: _reg,
                    target_pc,
                } => {
                    resolve(target_pc, "NotNull")?;
                }
                Insn::IsType { target_pc, .. } => {
                    resolve(target_pc, "IsType")?;
                }
                Insn::IfNullRow { target_pc, .. } => {
                    resolve(target_pc, "IfNullRow")?;
                }
                Insn::ColumnHasField { target_pc, .. } => {
                    resolve(target_pc, "ColumnHasField")?;
                }
                Insn::IfPos { target_pc, .. } => {
                    resolve(target_pc, "IfPos")?;
                }
                Insn::IfNeg { target_pc, .. } => {
                    resolve(target_pc, "IfNeg")?;
                }
                Insn::Next { pc_if_next, .. } => {
                    resolve(pc_if_next, "Next")?;
                }
                Insn::Once {
                    target_pc_when_reentered,
                    ..
                } => {
                    resolve(target_pc_when_reentered, "Once")?;
                }
                Insn::ResetOnce { region_end, .. } => {
                    resolve(region_end, "ResetOnce")?;
                }
                Insn::Prev { pc_if_prev, .. } => {
                    resolve(pc_if_prev, "Prev")?;
                }
                Insn::InitCoroutine {
                    yield_reg: _,
                    jump_on_definition,
                    start_offset,
                } => {
                    resolve(jump_on_definition, "InitCoroutine")?;
                    resolve(start_offset, "InitCoroutine")?;
                }
                Insn::NotExists {
                    cursor: _,
                    rowid_reg: _,
                    target_pc,
                } => {
                    resolve(target_pc, "NotExists")?;
                }
                Insn::MustBeInt {
                    target_pc: Some(target_pc),
                    ..
                } => {
                    resolve(target_pc, "MustBeInt")?;
                }
                Insn::Yield {
                    yield_reg: _,
                    end_offset,
                    subtype_clear_start_reg: _,
                    subtype_clear_count: _,
                } => {
                    resolve(end_offset, "Yield")?;
                }
                Insn::SeekRowid { target_pc, .. } => {
                    resolve(target_pc, "SeekRowid")?;
                }
                Insn::Gosub { target_pc, .. } => {
                    resolve(target_pc, "Gosub")?;
                }
                Insn::Jump {
                    target_pc_eq,
                    target_pc_lt,
                    target_pc_gt,
                } => {
                    resolve(target_pc_eq, "Jump")?;
                    resolve(target_pc_lt, "Jump")?;
                    resolve(target_pc_gt, "Jump")?;
                }
                Insn::SeekGE { target_pc, .. } => resolve(target_pc, "SeekGE")?,
                Insn::SeekGT { target_pc, .. } => resolve(target_pc, "SeekGT")?,
                Insn::SeekLE { target_pc, .. } => resolve(target_pc, "SeekLE")?,
                Insn::SeekLT { target_pc, .. } => resolve(target_pc, "SeekLT")?,
                Insn::IdxGE { target_pc, .. } => resolve(target_pc, "IdxGE")?,
                Insn::IdxLE { target_pc, .. } => resolve(target_pc, "IdxLE")?,
                Insn::IdxGT { target_pc, .. } => resolve(target_pc, "IdxGT")?,
                Insn::IdxLT { target_pc, .. } => resolve(target_pc, "IdxLT")?,
                Insn::IndexMethodQuery { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "IndexMethodQuery")?;
                }
                Insn::IsNull { reg: _, target_pc } => resolve(target_pc, "IsNull")?,
                Insn::VNext { pc_if_next, .. } => resolve(pc_if_next, "VNext")?,
                Insn::VFilter { pc_if_empty, .. } => resolve(pc_if_empty, "VFilter")?,
                Insn::RowSetRead { pc_if_empty, .. } => resolve(pc_if_empty, "RowSetRead")?,
                Insn::RowSetTest { pc_if_found, .. } => resolve(pc_if_found, "RowSetTest")?,
                Insn::NoConflict { target_pc, .. } => resolve(target_pc, "NoConflict")?,
                Insn::Found { target_pc, .. } => resolve(target_pc, "Found")?,
                Insn::NotFound { target_pc, .. } => resolve(target_pc, "NotFound")?,
                Insn::FkIfZero { target_pc, .. } => resolve(target_pc, "FkIfZero")?,
                Insn::Filter { target_pc, .. } => resolve(target_pc, "Filter")?,
                Insn::HashProbe {
                    target_pc,
                    deferred_target_pc,
                    ..
                } => {
                    resolve(target_pc, "HashProbe")?;
                    resolve(deferred_target_pc, "HashProbe")?;
                }
                Insn::HashNext { target_pc, .. } => resolve(target_pc, "HashNext")?,
                Insn::HashDistinct { data } => resolve(&mut data.target_pc, "HashDistinct")?,
                Insn::HashScanUnmatched { target_pc, .. } => {
                    resolve(target_pc, "HashScanUnmatched")?
                }
                Insn::HashNextUnmatched { target_pc, .. } => {
                    resolve(target_pc, "HashNextUnmatched")?
                }
                Insn::HashGraceInit { target_pc, .. } => resolve(target_pc, "HashGraceInit")?,
                Insn::HashGraceLoadPartition { target_pc, .. } => {
                    resolve(target_pc, "HashGraceLoadPartition")?
                }
                Insn::HashGraceNextProbe { target_pc, .. } => {
                    resolve(target_pc, "HashGraceNextProbe")?
                }
                Insn::HashGraceAdvancePartition { target_pc, .. } => {
                    resolve(target_pc, "HashGraceAdvancePartition")?
                }
                Insn::Program {
                    ignore_jump_target, ..
                } => resolve(ignore_jump_target, "Program")?,
                Insn::DialectArrayNext {
                    target_pc_when_done,
                    ..
                } => resolve(target_pc_when_done, "DialectArrayNext")?,
                _ => {}
            }
        }
        self.label_to_resolved_offset.clear();
        self.max_label_anchor = None;
        Ok(())
    }

    /// Use a different table cursor until [`Self::clear_table_cursor_override`] removes it.
    pub(crate) fn set_table_cursor_override(
        &mut self,
        table_ref_id: TableInternalId,
        cursor_id: CursorID,
    ) {
        self.cursor_overrides
            .push((CursorKey::table(table_ref_id), cursor_id));
    }

    /// Remove the newest table-cursor mapping for this table reference.
    pub(crate) fn clear_table_cursor_override(&mut self, table_ref_id: TableInternalId) {
        let key = CursorKey::table(table_ref_id);
        if let Some(position) = self
            .cursor_overrides
            .iter()
            .rposition(|(candidate, _)| candidate.equals(&key))
        {
            self.cursor_overrides.remove(position);
        }
    }

    /// Clear all cursor overrides.
    pub fn clear_all_cursor_overrides(&mut self) {
        self.cursor_overrides.clear();
    }

    /// Return true if this table reference has a temporary table cursor.
    pub(crate) fn has_table_cursor_override(&self, table_ref_id: TableInternalId) -> bool {
        let key = CursorKey::table(table_ref_id);
        self.cursor_overrides
            .iter()
            .any(|(candidate, _)| candidate.equals(&key))
    }

    /// Emit code with temporary cursor mappings, then restore the prior mappings.
    /// The mappings are also restored when code generation returns an error.
    pub(crate) fn with_cursor_overrides<T>(
        &mut self,
        overrides: &[(CursorKey, CursorID)],
        emit: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let previous_overrides = self.cursor_overrides.clone();
        self.cursor_overrides.extend_from_slice(overrides);
        let result = emit(self);
        self.cursor_overrides = previous_overrides;
        result
    }

    // translate [CursorKey] to cursor id
    pub(crate) fn resolve_cursor_id_safe(&self, key: &CursorKey) -> Option<CursorID> {
        if let Some((_, cursor_id)) = self
            .cursor_overrides
            .iter()
            .rev()
            .find(|(candidate, _)| candidate.equals(key))
        {
            return Some(*cursor_id);
        }
        self.cursor_ref
            .iter()
            .position(|(k, _)| k.as_ref().is_some_and(|k| k.equals(key)))
    }

    pub(crate) fn resolve_cursor_id(&self, key: &CursorKey) -> CursorID {
        self.resolve_cursor_id_safe(key)
            .unwrap_or_else(|| panic!("Cursor not found: {key:?}"))
    }

    /// Resolve the first allocated index cursor for a given table reference.
    /// This method exists due to a limitation of our translation system where
    /// a subquery that references an outer query table cannot know whether a
    /// table cursor, index cursor, or both were opened for that table reference.
    /// Hence: currently we first try to resolve a table cursor, and if that fails,
    /// we resolve an index cursor via this method.
    pub(crate) fn resolve_any_index_cursor_id_for_table(
        &self,
        table_ref_id: TableInternalId,
    ) -> CursorID {
        self.resolve_any_index_cursor_id_for_table_safe(table_ref_id)
            .unwrap_or_else(|| panic!("No index cursor found for table {table_ref_id}"))
    }

    pub(crate) fn resolve_any_index_cursor_id_for_table_safe(
        &self,
        table_ref_id: TableInternalId,
    ) -> Option<CursorID> {
        self.cursor_ref.iter().position(|(k, _)| {
            k.as_ref()
                .is_some_and(|k| k.table_reference_id == table_ref_id && k.index.is_some())
        })
    }

    /// Resolve the [Index] that a given cursor is associated with.
    pub(crate) fn resolve_index_for_cursor_id(&self, cursor_id: CursorID) -> Arc<Index> {
        let cursor_ref = &self
            .cursor_ref
            .get(cursor_id)
            .unwrap_or_else(|| panic!("Cursor not found: {cursor_id}"))
            .1;
        let CursorType::BTreeIndex(index) = cursor_ref else {
            panic!("Cursor is not an index: {cursor_id}");
        };
        index.clone()
    }

    /// Get the [CursorType] of a given cursor.
    pub(crate) fn get_cursor_type(&self, cursor_id: CursorID) -> Option<&CursorType> {
        self.cursor_ref
            .get(cursor_id)
            .map(|(_, cursor_type)| cursor_type)
    }

    #[inline]
    pub(crate) fn nested<T>(&mut self, body: impl FnOnce(&mut Self) -> T) -> T {
        self.incr_nesting();
        let res = body(self);
        self.decr_nesting();
        res
    }

    /// Runs `body` with [ProgramBuilderFlags::deletes_rows_of_dropped_table]
    /// set, and with [ProgramBuilderFlags::skips_indexes_of_dropped_table]
    /// set when `indexes` is [DroppedTableIndexes::Unread]. Restores the
    /// previous values afterward.
    pub(crate) fn with_deletes_rows_of_dropped_table<T>(
        &mut self,
        indexes: DroppedTableIndexes,
        body: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let prev_deletes = self.flags.deletes_rows_of_dropped_table();
        let prev_skips = self.flags.skips_indexes_of_dropped_table();
        self.flags.set_deletes_rows_of_dropped_table(true);
        self.flags
            .set_skips_indexes_of_dropped_table(match indexes {
                DroppedTableIndexes::MayBeRead => false,
                DroppedTableIndexes::Unread => true,
            });
        let res = body(self);
        self.flags.set_deletes_rows_of_dropped_table(prev_deletes);
        self.flags.set_skips_indexes_of_dropped_table(prev_skips);
        res
    }

    #[inline]
    const fn incr_nesting(&mut self) {
        self.nested_level += 1;
    }

    #[inline]
    const fn decr_nesting(&mut self) {
        self.nested_level -= 1;
    }

    /// Returns true if we are inside a nested subquery context.
    #[inline]
    pub(crate) const fn is_nested(&self) -> bool {
        self.nested_level > 0
    }

    /// Initialize the program with basic setup and return initial metadata and labels
    pub fn prologue(&mut self) {
        if self.flags.is_subprogram() {
            // Subprograms (triggers, FK actions) don't need Transaction - they run within parent's tx
            self.init_label = self.allocate_label();
            self.emit_insn(Insn::Init {
                target_pc: self.init_label,
            });
            self.preassign_label_to_next_insn(self.init_label);
            self.start_offset = self.offset();
            return;
        }
        if self.nested_level == 0 {
            self.init_label = self.allocate_label();

            self.emit_insn(Insn::Init {
                target_pc: self.init_label,
            });

            self.start_offset = self.offset();
        }
    }

    /// Tries to mirror: <https://github.com/sqlite/sqlite/blob/e77e589a35862f6ac9c4141cfd1beb2844b84c61/src/build.c#L5379>
    pub fn begin_write_operation(&mut self) -> Result<(), alloc::TryReserveError> {
        self.txn_mode = TransactionMode::Write;
        self.write_databases.set(crate::MAIN_DB_ID)
    }

    /// Starts a write on `database_id`. Returns the schema cookie of the database
    /// at prepare time. The `Transaction` instruction of the epilogue compares
    /// this cookie with the cookie in the database file.
    pub(crate) fn begin_write_on_database(
        &mut self,
        database_id: usize,
        resolver: &Resolver,
    ) -> Result<u32, alloc::TryReserveError> {
        let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
        self.txn_mode = TransactionMode::Write;
        self.write_databases.set(database_id)?;
        // The epilogue reads the cookie of the main database from its schema.
        if database_id != crate::MAIN_DB_ID {
            self.maps_mut()
                .write_database_cookies
                .insert(database_id, schema_cookie);
        }
        Ok(schema_cookie)
    }

    pub(crate) fn begin_read_operation(&mut self) -> Result<(), alloc::TryReserveError> {
        // Just override the transaction mode when it is None
        if matches!(self.txn_mode, TransactionMode::None) {
            self.txn_mode = TransactionMode::Read;
        }
        self.read_databases.set(crate::MAIN_DB_ID)
    }

    /// Starts a read on `database_id`. The epilogue then emits a `Transaction`
    /// instruction for the pager of this database, so that the read gets a WAL
    /// read lock. Returns the schema cookie of the database at prepare time,
    /// which that instruction compares with the cookie in the database file.
    pub(crate) fn begin_read_on_database(
        &mut self,
        database_id: usize,
        resolver: &Resolver,
    ) -> Result<u32, alloc::TryReserveError> {
        let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
        if matches!(self.txn_mode, TransactionMode::None) {
            self.txn_mode = TransactionMode::Read;
        }
        self.read_databases.set(database_id)?;
        // The epilogue reads the cookie of the main database from its schema.
        if database_id != crate::MAIN_DB_ID {
            self.maps_mut()
                .read_database_cookies
                .insert(database_id, schema_cookie);
        }
        Ok(schema_cookie)
    }

    pub(crate) const fn begin_concurrent_operation(&mut self) {
        self.txn_mode = TransactionMode::Concurrent;
    }

    /// Indicates the rollback behvaiour for the halt instruction in epilogue
    pub(crate) const fn rollback(&mut self) {
        self.flags.set_rollback(true);
    }

    /// Makes the program check `relations` each time it starts to run.
    pub(crate) fn require_permissions(
        &mut self,
        relations: Vec<crate::security::permission::RelationPermissions>,
    ) {
        self.required_permissions = relations;
    }

    /// Clean up and finalize the program, resolving any remaining labels
    /// Note that although these are the final instructions, typically an SQLite
    /// query will jump to the Transaction instruction via init_label.
    pub fn epilogue(&mut self, schema: &Schema) {
        self.has_materialized_views = schema.has_materialized_views();
        if self.flags.is_subprogram() {
            // Subprograms (triggers, FK actions) just emit Halt without Transaction
            let description = if self.trigger.is_some() {
                "trigger"
            } else {
                "fk action"
            };
            self.emit_insn(Insn::Halt {
                constraint_info: None,
                err_code: 0,
                description: description.into(),
                on_error: crate::vdbe::insn::HaltAction::ABORT,
                description_reg: None,
            });
            return;
        }
        if self.nested_level == 0 {
            // "rollback" flag is used to determine if halt should rollback the transaction.
            self.emit_halt(self.flags.rollback());
            self.preassign_label_to_next_insn(self.init_label);

            if !matches!(self.txn_mode, TransactionMode::None) {
                let write_dbs = self.write_databases.clone();
                for db_id in &write_dbs {
                    let schema_cookie = if db_id == crate::MAIN_DB_ID {
                        schema.schema_version
                    } else {
                        self.maps
                            .as_deref()
                            .and_then(|maps| maps.write_database_cookies.get(&db_id))
                            .copied()
                            .unwrap_or(0)
                    };
                    self.emit_insn(Insn::Transaction {
                        db: db_id,
                        tx_mode: self.txn_mode,
                        schema_cookie,
                    });
                }
                // Emit Transaction for each non-main database that only needs a read
                // (skip databases already covered by write_databases)
                let read_dbs = self.read_databases.clone();
                for db_id in &read_dbs {
                    if !write_dbs.get(db_id) {
                        let schema_cookie = if db_id == crate::MAIN_DB_ID {
                            schema.schema_version
                        } else {
                            self.maps
                                .as_deref()
                                .and_then(|maps| maps.read_database_cookies.get(&db_id))
                                .copied()
                                .unwrap_or(0)
                        };
                        self.emit_insn(Insn::Transaction {
                            db: db_id,
                            tx_mode: TransactionMode::Read,
                            schema_cookie,
                        });
                    }
                }
            }

            // The checks read the roles and the privileges, so they run
            // after the transactions start, when the statement sees the
            // schema that it runs with.
            for relation in std::mem::take(&mut self.required_permissions) {
                self.emit_insn(Insn::CheckPermissions {
                    relation: Box::new(relation),
                });
            }

            if !self.constant_spans.is_empty() {
                self.emit_constant_insns();
            }
            self.emit_insn(Insn::Goto {
                target_pc: self.start_offset,
            });
        }
    }

    /// Checks whether `table` or any of its indices has been opened in the program
    pub(crate) fn is_table_open(&self, table: &Table) -> bool {
        self.table_references.contains_table(table)
    }

    /// Returns true if the cursor is backed by a table or index B-tree.
    pub(crate) fn cursor_is_btree(&self, cursor_id: CursorID) -> bool {
        matches!(
            self.cursor_ref[cursor_id].1,
            CursorType::BTreeTable(_) | CursorType::BTreeIndex(_)
        )
    }

    /// Returns the BTreeTable for the given cursor, if it is a BTreeTable cursor.
    pub(crate) fn btree_table_from_cursor(&self, cursor_id: CursorID) -> Option<&Arc<BTreeTable>> {
        match &self.cursor_ref[cursor_id].1 {
            CursorType::BTreeTable(t) => Some(t),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn cursor_loop<R>(
        &mut self,
        cursor_id: CursorID,
        f: impl FnOnce(&mut ProgramBuilder, usize) -> R,
    ) -> R {
        let loop_start = self.allocate_label();
        let loop_end = self.allocate_label();

        self.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: loop_end,
        });
        self.preassign_label_to_next_insn(loop_start);

        let rowid = self.alloc_register();

        self.emit_insn(Insn::RowId {
            cursor_id,
            dest: rowid,
        });

        self.emit_insn(Insn::IsNull {
            reg: rowid,
            target_pc: loop_end,
        });

        let result = f(self, rowid);

        self.emit_insn(Insn::Next {
            cursor_id,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        self.preassign_label_to_next_insn(loop_end);
        result
    }

    pub fn emit_column_or_rowid(&mut self, cursor_id: CursorID, column: usize, out: usize) {
        let (_, cursor_type) = self.cursor_ref.get(cursor_id).expect("cursor_id is valid");
        if let CursorType::BTreeTable(btree) = cursor_type {
            let column_def = btree
                .columns()
                .get(column)
                .expect("column index out of bounds");
            if column_def.is_rowid_alias() {
                // Consume the suppress_column_default flag so it doesn't
                // leak to the next column (emit_column normally consumes it).
                self.flags.set_suppress_column_default(false);
                self.emit_insn(Insn::RowId {
                    cursor_id,
                    dest: out,
                });
            } else {
                self.emit_column(cursor_id, column, out);
            }
        } else {
            self.emit_column(cursor_id, column, out);
        }
    }

    /// Emit a ColumnHasField instruction that jumps to `target_pc` if the
    /// cursor's record has a field at the given logical column index.
    /// Also jumps on a NULL row (the unmatched side of a LEFT JOIN), so the
    /// column stays NULL. Falls through if the record is short (ALTER TABLE
    /// ADD COLUMN).
    pub(crate) fn emit_column_has_field(
        &mut self,
        cursor_id: CursorID,
        column: usize,
        target_pc: BranchOffset,
    ) {
        let (_, cursor_type) = self.cursor_ref.get(cursor_id).expect("cursor_id is valid");
        let physical_column = match cursor_type {
            CursorType::BTreeTable(btree) => btree.logical_to_physical_column(column),
            _ => column,
        };
        self.emit_insn(Insn::ColumnHasField {
            cursor_id,
            column: physical_column,
            target_pc,
        });
    }

    /// Emit an Affinity instruction for a single register with the given column affinity.
    pub(crate) fn emit_column_affinity(&mut self, register: usize, affinity: Affinity) {
        if matches!(affinity, Affinity::Blob | Affinity::None) {
            return;
        }
        self.emit_insn(Insn::Affinity {
            start_reg: register,
            count: NonZeroUsize::MIN,
            affinities: std::iter::once(affinity.aff_mask()).collect(),
        });
    }

    fn emit_column(&mut self, cursor_id: CursorID, column: usize, out: usize) {
        let (_, cursor_type) = self.cursor_ref.get(cursor_id).expect("cursor_id is valid");

        if let CursorType::BTreeTable(btree) = cursor_type {
            let column_def = btree
                .columns()
                .get(column)
                .expect("column index out of bounds");
            turso_assert!(
                !column_def.is_virtual_generated(),
                "emit_column called with virtual generated column index",
                {"column_index": column}
            );
        }

        let physical_column = match cursor_type {
            CursorType::BTreeTable(btree) => btree.logical_to_physical_column(column),
            _ => column,
        };

        let default = 'value: {
            let default = match cursor_type {
                CursorType::BTreeTable(btree) => &btree.columns()[column].default,
                CursorType::BTreeIndex(index) => &index.columns[column].default,
                CursorType::MaterializedView(btree, _) => &btree.columns()[column].default,
                _ => break 'value None,
            };

            let Some(ref default_expr) = default else {
                break 'value None;
            };

            // Try to constant-fold the default expression into a Value for the
            // Column instruction. Non-constant defaults (e.g. DEFAULT (ABS(-5)))
            // can't be folded and yield None here — that's correct: they are
            // evaluated at INSERT time via translate_expr. The Column default
            // only matters for pre-existing rows after ALTER TABLE ADD COLUMN,
            // and ALTER TABLE already validates that the default is constant.
            let mut value = match crate::translate::alter::eval_constant_default_value(default_expr)
            {
                Ok(v) => v,
                Err(_) => break 'value None,
            };

            // Apply column affinity to the default value, matching SQLite's
            // sqlite3ColumnDefault which calls sqlite3ValueFromExpr with
            // pCol->affinity. This ensures e.g. ALTER TABLE ADD COLUMN c TEXT
            // DEFAULT 0 returns text "0" rather than integer 0 for pre-existing rows.
            let affinity = match cursor_type {
                CursorType::BTreeTable(btree) => btree.columns()[column].affinity(),
                CursorType::MaterializedView(btree, _) => btree.columns()[column].affinity(),
                _ => Affinity::Blob,
            };
            if let Some(converted) = affinity.convert(&value) {
                value = match converted {
                    either::Either::Left(ValueRef::Numeric(numeric)) => Value::from(numeric),
                    either::Either::Left(_) => {
                        unreachable!("affinity conversion returned an unexpected borrowed value")
                    }
                    either::Either::Right(val) => val,
                };
            }

            if matches!(affinity, Affinity::Integer | Affinity::Numeric) {
                if let Some(ValueRef::Numeric(integer)) =
                    apply_integer_affinity(value.as_value_ref())
                {
                    value = Value::from(integer);
                }
            }

            Some(value)
        };

        let default = if self.flags.suppress_column_default() {
            self.flags.set_suppress_column_default(false);
            None
        } else {
            default
        };

        self.emit_insn(Insn::Column {
            cursor_id,
            column: physical_column,
            dest: out,
            default,
        });
    }

    pub(super) fn build_prepared_program(
        mut self,
        prepare_context: PrepareContext,
        custom_collations: Vec<Arc<crate::function::ExternalCollation>>,
        change_cnt_on: bool,
        sql: &str,
    ) -> crate::Result<PreparedProgram> {
        self.resolve_labels()?;
        // The labels are resolved, so the next builder of this thread can use
        // the emptied label list.
        keep_spare(
            std::mem::take(&mut self.label_to_resolved_offset),
            MAX_SPARE_LABELS,
            |list| SPARE_LABELS.with(|spare| spare.set(list)),
        );

        // Fill in the is_index field on Next and Prev, now that we know all cursor types
        for insn in self.insns.iter_mut() {
            if let Insn::Next {
                cursor_id,
                is_index,
                ..
            }
            | Insn::Prev {
                cursor_id,
                is_index,
                ..
            } = insn
            {
                *is_index = self
                    .cursor_ref
                    .get(*cursor_id)
                    .is_some_and(|(_, cursor_type)| cursor_type.is_index());
            }
        }

        // The estimates of the translation reserve room for more instructions
        // than most programs have. A prepared program can stay in a statement
        // cache for a long time, so it keeps no room that it does not use. A
        // program of up to 128 instructions (8 KiB) gets a list of its exact
        // size, and the list of the builder, emptied, is the spare list of
        // the next builder of this thread. Thus a prepare allocates the list
        // of its program one time, and not the list of the builder too. A
        // larger list shrinks with a `realloc` if it uses at least half of
        // its block. glibc shrinks the block in place. mimalloc keeps the
        // block when the list uses at least half of it, and else copies the
        // list into a smaller block: the copy of such a list made the
        // prepare of large queries 5% slower.
        let insns_len = self.insns.len();
        if insns_len <= 128 {
            let mut insns = Vec::with_capacity(insns_len);
            insns.append(&mut self.insns);
            keep_spare(
                std::mem::replace(&mut self.insns, insns),
                MAX_SPARE_INSNS,
                |list| SPARE_INSNS.with(|spare| spare.set(list)),
            );
        } else if self.insns.capacity() <= 2 * insns_len {
            self.insns.shrink_to_fit();
        }

        self.explain.build_ephemeral_cursors(&self.insns)?;
        let destroys_btree = self
            .insns
            .iter()
            .any(|insn| matches!(insn, Insn::Destroy { .. } | Insn::IndexMethodDestroy { .. }));

        // Mirrors SQLite's: usesStmtJournal = isMultiWrite && mayAbort
        // Statement journals are only needed when a statement writes multiple rows AND could
        // abort midway (e.g. constraint violation). Single-row writes are atomic and don't
        // need statement-level rollback. Both flags default to true; specific translate paths
        // (e.g., single-row INSERT) set is_multi_write=false to opt out.
        let needs_stmt_subtransactions = matches!(self.txn_mode, TransactionMode::Write)
            && self.flags.is_multi_write()
            && self.may_abort();

        let prepared = PreparedProgram {
            max_registers: self.next_free_register,
            insns: self.insns,
            cursor_ref: self.cursor_ref,
            explain: self.explain,
            parameters: self.parameters,
            change_cnt_on,
            readonly: self.flags.readonly(),
            reads_database_file: self.flags.reads_database_file(),
            // At run time, only the metadata of the result columns reads the
            // tables (see Statement::get_column_name), so a program without
            // result columns, such as an INSERT without RETURNING, keeps none.
            table_references: if self.result_columns.is_empty() {
                TableReferences::new_empty()
            } else {
                self.table_references
            },
            result_columns: self.result_columns,
            result_column_types: self.result_column_types,
            result_array_decode: self.result_array_decode,
            sql: sql.to_string(),
            refreshes_analyze_stats: sql
                .trim_start()
                .as_bytes()
                .get(..7)
                .is_some_and(|head| head.eq_ignore_ascii_case(b"ANALYZE")),
            needs_stmt_subtransactions: crate::vdbe::CopiedAtomicBool::new(
                needs_stmt_subtransactions,
            ),
            is_multi_write: self.flags.is_multi_write(),
            hides_constraint_values: self.flags.hides_constraint_values(),
            checks_existing_rows: self.flags.checks_existing_rows(),
            trigger: self.trigger.take(),
            is_subprogram: self.flags.is_subprogram(),
            has_materialized_views: self.has_materialized_views,
            prepare_context,
            custom_collations,
            write_databases: self.write_databases,
            read_databases: self.read_databases,
            destroys_btree,
        };
        Ok(prepared)
    }

    #[turso_macros::trace_stack]
    pub fn build(
        self,
        connection: &Connection,
        change_cnt_on: bool,
        sql: &str,
    ) -> crate::Result<Program> {
        if let Some(collation) = self.unknown_key_collation {
            let name = collation.name();
            if connection.syms.read().resolve_collation(&name).is_some() {
                crate::bail_parse_error!(
                    "custom collations are not supported in indexes or WITHOUT ROWID tables"
                );
            }
            crate::bail_parse_error!("no such collation sequence: {name}");
        }
        for insn in &self.insns {
            assert_no_unknown_collations(insn);
        }
        let prepare_context = PrepareContext::from_connection(connection);
        let prepared = self.build_prepared_program(
            prepare_context,
            connection.custom_collations(),
            change_cnt_on,
            sql,
        )?;
        Ok(Program::from_prepared(Arc::new(prepared)))
    }
}

fn unknown_key_collation(cursor_type: &CursorType) -> Option<CollationSeq> {
    match cursor_type {
        CursorType::BTreeIndex(index) => index.unknown_collation(),
        // A table SQLite wrote is ordered by the PRIMARY KEY collation, so it
        // cannot be written while that collation is unknown either.
        CursorType::BTreeTable(table) if !table.has_rowid => table
            .without_rowid_key_collations()
            .chain(table.primary_key_constraint_collations())
            .find(|collation| collation.is_unknown()),
        _ => None,
    }
}

/// Translation looks up every unknown collation a statement compares with
/// (see [crate::translate::collate::TextCollation::Unknown]), so one left in
/// an instruction is a bug that would panic when the instruction compares.
fn assert_no_unknown_collations(insn: &Insn) {
    insn.for_each_collation(|collation| {
        turso_assert!(
            !collation.is_unknown(),
            "the statement did not look up collation {collation}"
        );
    });
}

/// The largest spare instruction list that a thread keeps: 256 instructions
/// (16 KiB).
const MAX_SPARE_INSNS: usize = 256;

/// The largest spare label list that a thread keeps: 256 labels (2 KiB).
const MAX_SPARE_LABELS: usize = 256;

crate::thread::thread_local! {
    /// The instruction list of the last program of up to 128 instructions
    /// that a builder of this thread built, emptied, for the next builder.
    /// See [ProgramBuilder::build_prepared_program].
    static SPARE_INSNS: std::cell::Cell<Vec<Insn>> = const { std::cell::Cell::new(Vec::new()) };
    /// The label list of the last builder of this thread that built its
    /// program, emptied, for the next builder.
    static SPARE_LABELS: std::cell::Cell<Vec<Option<InsnReference>>> =
        const { std::cell::Cell::new(Vec::new()) };
}

/// An empty list with room for at least `capacity` items. It is `spare`, a
/// spare list of this thread, if that list has room enough.
fn take_spare<T>(spare: Vec<T>, capacity: usize) -> Vec<T> {
    if spare.capacity() >= capacity {
        spare
    } else {
        Vec::with_capacity(capacity)
    }
}

/// Gives `spare`, which is empty, to `keep`, which keeps it as a spare list
/// or map of this thread, unless it has room for more than `max` items.
pub(crate) fn keep_spare<S: Spare>(spare: S, max: usize, keep: impl FnOnce(S)) {
    turso_assert!(spare.is_empty(), "a spare list or map is empty");
    if spare.room() <= max {
        keep(spare);
    }
}

/// A list or a map that a thread keeps, emptied, for its next user.
pub(crate) trait Spare {
    /// The number of items that it has room for.
    fn room(&self) -> usize;
    fn is_empty(&self) -> bool;
}

impl<T> Spare for Vec<T> {
    fn room(&self) -> usize {
        self.capacity()
    }

    fn is_empty(&self) -> bool {
        Vec::is_empty(self)
    }
}

impl<K, V, S> Spare for std::collections::HashMap<K, V, S> {
    fn room(&self) -> usize {
        self.capacity()
    }

    fn is_empty(&self) -> bool {
        std::collections::HashMap::is_empty(self)
    }
}

pub(super) trait CursorTypeExt {
    fn accepts_column_range_fusing(&self) -> bool;
}

impl CursorTypeExt for CursorType {
    fn accepts_column_range_fusing(&self) -> bool {
        matches!(
            self,
            CursorType::BTreeTable(_)
                | CursorType::BTreeIndex(_)
                | CursorType::Pseudo(_)
                | CursorType::Sorter
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_override_scope_restores_prior_mapping_after_error() {
        let mut builder = ProgramBuilder::new(
            QueryMode::Normal,
            crate::schema::ident::SqliteIdentRules::get(),
            None,
            ProgramBuilderOpts::new(3, 0, 0),
        );
        let table_id = TableInternalId::default();
        let table_key = CursorKey::table(table_id);
        let main_cursor = builder.alloc_cursor_id_keyed(table_key.clone(), CursorType::Sorter);
        let outer_cursor = builder.alloc_cursor_id(CursorType::Sorter);
        builder.set_table_cursor_override(table_id, outer_cursor);

        let inner_cursor = builder.alloc_cursor_id(CursorType::Sorter);
        let result: Result<()> =
            builder.with_cursor_overrides(&[(table_key.clone(), inner_cursor)], |builder| {
                assert_eq!(builder.resolve_cursor_id(&table_key), inner_cursor);
                Err(crate::LimboError::InternalError(
                    "expected test error".into(),
                ))
            });

        assert!(result.is_err());
        assert_eq!(builder.resolve_cursor_id(&table_key), outer_cursor);
        builder.clear_table_cursor_override(table_id);
        assert_eq!(builder.resolve_cursor_id(&table_key), main_cursor);
    }
}
