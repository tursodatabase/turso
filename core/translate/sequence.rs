// Sequence bytecode translation.
//
// See the persistence design comment on `Sequence` in core/schema.rs.
// Key invariant: every nextval() must INSERT a row into the backing table
// (`__turso_internal_seq_<name>`). This makes MVCC allocations conflict-free.
//
// Compaction and `sqlite_sequence` synchronization are emitted INLINE
// here at translate time — they are NOT performed at commit time by a
// vdbe handler issuing nested `prepare_internal()` calls, which would
// drive `pager.io.step()` synchronously and break the vdbe async
// contract (the outer `Statement::step()` must return
// `StepResult::IO` rather than blocking).

use crate::dialect::{
    AccessStatement, CatalogCmd, CmdContext, CmdOrigin, CreateSequence, DropSequence, NewOwner,
    OwnerColumn,
};
use crate::translate::collate::CollationSeq;
use std::sync::Arc;

use crate::ast;
use crate::bail_parse_error;
use crate::namespace::{NamespaceId, NamespaceRef, MANGLED_NAME_PREFIX};
use crate::schema::{
    BTreeTable, Sequence, AUTOINCREMENT_SEQ_PREFIX, SEQ_BACKING_TABLE_PREFIX,
    SQLITE_SEQUENCE_TABLE_NAME,
};
use crate::storage::pager::CreateBTreeFlags;
use crate::translate::emitter::Resolver;
use crate::translate::expr::functions::{names_mangled_sequence, qualify_sequence_argument};
use crate::translate::expr::{walk_expr_mut, WalkControl};
use crate::translate::schema;
use crate::translate::schema::{
    emit_delete_sequence_backing_table_row, emit_schema_entry, open_sqlite_schema_for_write,
    SchemaEntryType,
};
use crate::util::{escape_sql_string_literal, normalize_ident, rewrite_select_expressions};
use crate::vdbe::builder::{CursorType, ProgramBuilder};
use crate::vdbe::insn::{
    to_u32, AddSequenceData, CmpInsFlags, Cookie, InsertFlags, Insn, RegisterOrLiteral,
};
use crate::Connection;
use crate::Result;

pub fn sequence_backing_table_name(seq_name: &str) -> String {
    String::from(SEQ_BACKING_TABLE_PREFIX) + seq_name
}

pub fn sequence_backing_table_sql(seq_name: &str) -> String {
    let escaped_table_name = sequence_backing_table_name(seq_name).replace('"', "\"\"");
    // INTEGER PRIMARY KEY makes `value` the rowid alias: nextval inserts are
    // keyed by the sequence value itself (no synthetic rowid) and the inline
    // compaction emitted by `emit_backing_table_compaction` collapses each
    // backing table down to a single watermark row via DELETE-all + INSERT.
    format!(
        "CREATE TABLE \"{escaped_table_name}\"(\
         value INTEGER PRIMARY KEY,\
         is_called INTEGER,\
         start INTEGER,\
         inc INTEGER,\
         min INTEGER,\
         max INTEGER,\
         cycle INTEGER)"
    )
}

/// Emit bytecode to create the backing table of the sequence that CREATE
/// TABLE makes for an AUTOINCREMENT column (B-tree + sqlite_schema entry +
/// initial row + ParseSchema). It is an engine table, so its sqlite_schema
/// row is written here. The sqlite_schema cursor must already be open for
/// writing.
#[expect(clippy::too_many_arguments)]
pub fn emit_sequence_backing_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    sqlite_schema_cursor_id: usize,
    seq_name: &str,
    start: i64,
    increment: i64,
    min_value: i64,
    max_value: i64,
    cycle: bool,
) -> Result<()> {
    let backing_table_name = sequence_backing_table_name(seq_name);
    let table_root_reg = emit_create_sequence_btree(program, database_id);
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        None,
        SchemaEntryType::Table,
        &backing_table_name,
        &backing_table_name,
        table_root_reg,
        Some(sequence_backing_table_sql(seq_name)),
    )?;
    emit_sequence_initial_row(
        program,
        resolver,
        database_id,
        seq_name,
        table_root_reg,
        start,
        increment,
        min_value,
        max_value,
        cycle,
    )
}

/// Emits the creation of the B-tree of a sequence's backing table. Returns
/// the register that holds its root page.
fn emit_create_sequence_btree(program: &mut ProgramBuilder, database_id: usize) -> usize {
    let table_root_reg = program.alloc_register();
    program.emit_insn(Insn::CreateBtree {
        db: database_id,
        root: table_root_reg,
        flags: CreateBTreeFlags::new_table(),
    });
    table_root_reg
}

/// Inserts the initial row into the new backing table of sequence
/// `seq_name`, whose root page is in `table_root_reg`, and emits the
/// ParseSchema that reads the table's `sqlite_schema` row.
#[expect(clippy::too_many_arguments)]
fn emit_sequence_initial_row(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    seq_name: &str,
    table_root_reg: usize,
    start: i64,
    increment: i64,
    min_value: i64,
    max_value: i64,
    cycle: bool,
) -> Result<()> {
    let backing_table_name = sequence_backing_table_name(seq_name);
    let sql = sequence_backing_table_sql(seq_name);

    // Open the newly-created table by its root page register and insert the initial row.
    let seq_btree = Arc::new(BTreeTable::from_stored_sql(
        resolver.catalog.dialect.as_ref(),
        &sql,
        0,
        false,
    )?);
    let seq_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(seq_btree));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: seq_cursor_id,
        root_page: RegisterOrLiteral::Register(table_root_reg),
        db: database_id,
    });

    let base_reg = program.alloc_registers(7);
    program.emit_insn(Insn::Integer {
        dest: base_reg,
        value: start,
    });
    program.emit_insn(Insn::Integer {
        dest: base_reg + 1,
        value: 0, // is_called = false
    });
    program.emit_insn(Insn::Integer {
        dest: base_reg + 2,
        value: start,
    });
    program.emit_insn(Insn::Integer {
        dest: base_reg + 3,
        value: increment,
    });
    program.emit_insn(Insn::Integer {
        dest: base_reg + 4,
        value: min_value,
    });
    program.emit_insn(Insn::Integer {
        dest: base_reg + 5,
        value: max_value,
    });
    program.emit_insn(Insn::Integer {
        dest: base_reg + 6,
        value: if cycle { 1 } else { 0 },
    });

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(base_reg),
        count: 7,
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    // value is INTEGER PRIMARY KEY (= rowid alias), so use start value as key.
    program.emit_insn(Insn::Insert {
        cursor: seq_cursor_id,
        key_reg: base_reg, // base_reg holds the start value
        record_reg,
        flag: InsertFlags::new().require_seek().skip_all_change_counts(),
        table_name: seq_name.to_string(),
    });

    program.emit_insn(Insn::Close {
        cursor_id: seq_cursor_id,
    });

    // ParseSchema to add the backing table to Schema.tables
    let escaped = escape_sql_string_literal(&backing_table_name);
    program.emit_insn(Insn::ParseSchema {
        db: database_id,
        where_clause: Some(format!("name = '{escaped}'")),
        trigger_target_database_id: None,
    });

    Ok(())
}

/// Emit bytecode that reads the current watermark of a sequence's backing
/// table from disk, computes the next value, INSERTs a new watermark row,
/// and leaves the next value in `target_register`.
///
/// This is the disk-only implementation that replaces in-memory atomic CAS.
/// Used by both `translate_sequence_function` (user nextval) and the
/// AUTOINCREMENT MVCC rowid-generation path. The caller must arrange any
/// surrounding transaction setup (`begin_write_on_database`).
///
/// The seq descriptor's `start/inc/min/max/cycle` are baked into the
/// bytecode as `Insn::Integer` literals — they are immutable schema and
/// reading them back from the row would be wasteful.
pub fn emit_disk_read_nextval(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    seq_name: &str,
    seq: &Sequence,
    target_register: usize,
) -> Result<()> {
    let database_id = namespace.database_id;
    let mangled_seq_name = resolver.mangle_name(namespace, seq_name);
    let backing_table_name = sequence_backing_table_name(&mangled_seq_name);
    let backing_table = resolver
        .with_schema(database_id, |s| {
            s.get_btree_table(NamespaceId::ROOT, &backing_table_name)
        })
        .ok_or_else(|| {
            crate::LimboError::InternalError(format!(
                "missing backing table for sequence \"{seq_name}\""
            ))
        })?;
    let root_page = backing_table.root_page;
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(backing_table));

    // Inner-tx wrap state, shared by Begin/Commit. See
    // Insn::SequenceBeginInnerTx doc for the path-kind / saved-outer
    // semantics. Conflict-driven retries loop back to retry_top_label
    // unconditionally; the retry budget lives inside
    // `op_sequence_commit_inner_tx` (via `ProgramState::
    // sequence_inner_retry_count`) so a degenerate conflict pattern
    // surfaces as `LimboError::Busy` rather than a misclassified halt.
    let path_kind_reg = program.alloc_register();
    let saved_outer_reg = program.alloc_register();
    let status_reg = program.alloc_register();

    let retry_top_label = program.allocate_label();
    program.preassign_label_to_next_insn(retry_top_label);

    program.emit_insn(Insn::SequenceBeginInnerTx {
        db: database_id,
        path_kind_reg,
        saved_outer_reg,
    });

    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page: RegisterOrLiteral::Literal(root_page),
        db: database_id,
    });

    let col_base = program.alloc_registers(7);
    let was_empty_reg = program.alloc_register();
    let have_row_label = program.allocate_label();
    let empty_label = program.allocate_label();

    program.emit_insn(Insn::Integer {
        dest: was_empty_reg,
        value: 0,
    });
    if seq.increment_by >= 0 {
        program.emit_insn(Insn::Last {
            cursor_id,
            pc_if_empty: empty_label,
        });
    } else {
        program.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: empty_label,
        });
    }
    program.emit_column_or_rowid(cursor_id, 0, col_base);
    program.emit_column_or_rowid(cursor_id, 1, col_base + 1);
    program.emit_insn(Insn::Goto {
        target_pc: have_row_label,
    });
    program.preassign_label_to_next_insn(empty_label);
    program.emit_insn(Insn::Integer {
        dest: was_empty_reg,
        value: 1,
    });
    program.preassign_label_to_next_insn(have_row_label);

    program.emit_insn(Insn::SequenceComputeNext {
        data: Box::new(crate::vdbe::insn::SequenceComputeNextData {
            db: database_id,
            namespace: namespace.id,
            seq_name: seq_name.to_string(),
            in_value_reg: col_base,
            in_is_called_reg: col_base + 1,
            was_empty_reg,
            out_value_reg: target_register,
        }),
    });

    program.emit_insn(Insn::Copy {
        src_reg: target_register,
        dst_reg: col_base,
        extra_amount: 0,
    });
    program.emit_insn(Insn::Integer {
        dest: col_base + 1,
        value: 1,
    });
    emit_sequence_descriptor_literals(program, seq, col_base + 2);

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(col_base),
        count: 7,
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::Insert {
        cursor: cursor_id,
        key_reg: target_register,
        record_reg,
        flag: InsertFlags::new().require_seek().skip_all_change_counts(),
        table_name: seq_name.to_string(),
    });

    // Inline backing-table compaction has two distinct cases:
    //
    //   * CYCLE: load-bearing for wrap-correctness. After a wrap the
    //     new value re-enters a range whose rows the backing table
    //     still holds, so Last/Rewind can pick up the *old* row
    //     rather than the wrapped one. Compaction must run on every
    //     nextval regardless of path. The contention this creates
    //     under MVCC concurrent is fundamental to CYCLE semantics
    //     (every wrap is a logical "advance the shared pointer" that
    //     PG also serializes); the inner-tx retry budget absorbs it.
    //
    //   * Non-CYCLE: bookkeeping only. Every nextval produces a *new*
    //     value, and `value INTEGER PRIMARY KEY` guarantees the row
    //     lands on a distinct B-tree key. The watermark is
    //     recoverable from Last/Rewind regardless of how many
    //     historical rows sit in the table. We therefore gate the
    //     compaction loop on `path_kind_reg`:
    //
    //       - SKIPPED path (0) — WAL single-writer OR MVCC exclusive
    //         outer tx. No concurrent allocator can race the prior-
    //         watermark row, so the original WW-on-shared-row
    //         argument doesn't apply. Compact inline so the backing
    //         table stays at one row per sequence instead of
    //         accumulating one row per nextval forever. Especially
    //         important in WAL/rollback mode, where there is no
    //         checkpoint-time `SeqCompactDriver` and a long-running
    //         workload would otherwise bloat the DB without bound.
    //
    //       - WRAPPED path (1) — MVCC autocommit or BEGIN CONCURRENT.
    //         Skip compaction; deleting the shared prior-watermark
    //         row would produce avoidable WW conflicts on the hot
    //         path. The MVCC checkpoint's `SeqCompactDriver`
    //         reclaims the rows asynchronously.
    //
    // The "MVCC concurrent stays conflict-free" half of this contract
    // is enforced by `test_nextval_no_inner_tx_retry_on_concurrent_mvcc`.
    if seq.cycle {
        emit_backing_table_compaction(program, cursor_id, seq_name, target_register);
    } else {
        let skip_compact_label = program.allocate_label();
        // If path_kind_reg is truthy (== SEQ_PATH_WRAPPED), jump past
        // the compaction loop; fall through and compact otherwise.
        program.emit_insn(Insn::If {
            reg: path_kind_reg,
            target_pc: skip_compact_label,
            jump_if_null: false,
        });
        emit_backing_table_compaction(program, cursor_id, seq_name, target_register);
        program.preassign_label_to_next_insn(skip_compact_label);
    }

    program.emit_insn(Insn::Close { cursor_id });

    // For AUTOINCREMENT-backing sequences, mirror the watermark into
    // `sqlite_sequence` in the same autonomous inner tx so SQLite-
    // compatibility readers see the current high-water mark without
    // needing a checkpoint. Under MVCC this serializes concurrent
    // AUTOINCREMENT inserts to the same table through the
    // `sqlite_sequence` row; the existing inner-tx retry budget in
    // `op_sequence_commit_inner_tx` absorbs the WW-conflicts.
    emit_autoincrement_sqlite_sequence_sync(
        program,
        resolver,
        database_id,
        &mangled_seq_name,
        target_register,
    )?;

    // Register the active allocation against the outer tx *before* the inner
    // tx commits and makes this value observable to other connections. This
    // closes the race where another allocator could advance the watermark past
    // a value whose row the outer tx still holds uncommitted. See
    // `op_sequence_register_allocation`.
    program.emit_insn(Insn::SequenceRegisterAllocation {
        db: database_id,
        namespace: namespace.id,
        seq_name: seq_name.to_string(),
        value_reg: target_register,
        saved_outer_reg,
    });

    program.emit_insn(Insn::SequenceCommitInnerTx {
        db: database_id,
        path_kind_reg,
        saved_outer_reg,
        status_reg,
    });

    // status_reg: 0 = Ok, 1 = ConflictRetry. If conflict, loop back to
    // retry_top unconditionally — `op_sequence_commit_inner_tx` returns
    // `LimboError::Busy` directly when its internal retry counter is
    // exhausted, so the translator no longer needs a per-program
    // counter register or a trailing Halt.
    let after_retry_label = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg: status_reg,
        target_pc: after_retry_label,
        jump_if_null: false,
    });
    program.emit_insn(Insn::Goto {
        target_pc: retry_top_label,
    });
    program.preassign_label_to_next_insn(after_retry_label);

    program.emit_insn(Insn::SequenceTrackAllocation {
        db: database_id,
        namespace: namespace.id,
        seq_name: seq_name.to_string(),
        value_reg: target_register,
    });

    program.emit_insn(Insn::SetSequenceCurrval {
        db: database_id,
        namespace: namespace.id,
        seq_name: seq_name.to_string(),
        value_reg: target_register,
    });

    Ok(())
}

/// Emit bytecode that makes the sequence's next id come after `value_reg`.
/// Used for AUTOINCREMENT when an INSERT supplies an explicit rowid, so that
/// later generated ids never reuse it. Mirrors `Sequence::advance_past`, but
/// on the backing table.
///
/// The backing table's last row is `(value, is_called)`. The next id is
/// `value` when is_called is 0 (not handed out yet) and the id after `value`
/// when is_called is 1. If the explicit rowid is the next id or later, this
/// writes a row `(rowid, is_called = 1)`; otherwise it does nothing.
pub fn emit_disk_advance_past(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    seq_name: &str,
    seq: &Sequence,
    value_reg: usize,
) -> Result<()> {
    let database_id = namespace.database_id;
    let mangled_seq_name = resolver.mangle_name(namespace, seq_name);
    let backing_table_name = sequence_backing_table_name(&mangled_seq_name);
    let backing_table = resolver
        .with_schema(database_id, |s| {
            s.get_btree_table(NamespaceId::ROOT, &backing_table_name)
        })
        .ok_or_else(|| {
            crate::LimboError::InternalError(format!(
                "missing backing table for sequence \"{seq_name}\""
            ))
        })?;
    let root_page = backing_table.root_page;
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(backing_table));

    // Retry budget for conflict-driven loops lives in
    // `op_sequence_commit_inner_tx` (see `ProgramState::
    // sequence_inner_retry_count`) so a Busy bail surfaces as
    // `LimboError::Busy` rather than a misclassified halt.
    let path_kind_reg = program.alloc_register();
    let saved_outer_reg = program.alloc_register();
    let status_reg = program.alloc_register();

    let retry_top_label = program.allocate_label();
    program.preassign_label_to_next_insn(retry_top_label);

    program.emit_insn(Insn::SequenceBeginInnerTx {
        db: database_id,
        path_kind_reg,
        saved_outer_reg,
    });

    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page: RegisterOrLiteral::Literal(root_page),
        db: database_id,
    });

    let done_seek_label = program.allocate_label();
    let do_advance_label = program.allocate_label();
    let col_value_reg = program.alloc_register();

    // Direction-aware seek to the current watermark row. If the backing
    // table is empty, we always advance.
    if seq.increment_by >= 0 {
        program.emit_insn(Insn::Last {
            cursor_id,
            pc_if_empty: do_advance_label,
        });
    } else {
        program.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: do_advance_label,
        });
    }
    program.emit_column_or_rowid(cursor_id, 0, col_value_reg);
    let col_is_called_reg = program.alloc_register();
    program.emit_column_or_rowid(cursor_id, 1, col_is_called_reg);

    // Advance when the explicit rowid is the next id or later. For an
    // ascending sequence:
    //
    //   rowid < value                    -> the rowid is behind; do nothing
    //   rowid > value                    -> advance
    //   rowid = value, is_called = 1     -> value is already used; do nothing
    //   rowid = value, is_called = 0     -> value is the next id; advance
    //
    // The last case is a new table: its row is (1, is_called = 0). Without
    // it, an explicit rowid 1 left the next id at 1, and the next generated
    // id replaced that row. A descending sequence uses the same rule with
    // the comparisons reversed.
    if seq.increment_by >= 0 {
        program.emit_insn(Insn::Lt {
            lhs: value_reg,
            rhs: col_value_reg,
            target_pc: done_seek_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::Gt {
            lhs: value_reg,
            rhs: col_value_reg,
            target_pc: do_advance_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
    } else {
        program.emit_insn(Insn::Gt {
            lhs: value_reg,
            rhs: col_value_reg,
            target_pc: done_seek_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::Lt {
            lhs: value_reg,
            rhs: col_value_reg,
            target_pc: do_advance_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
    }
    program.emit_insn(Insn::If {
        reg: col_is_called_reg,
        target_pc: done_seek_label,
        jump_if_null: false,
    });

    program.preassign_label_to_next_insn(do_advance_label);

    let col_base = program.alloc_registers(7);
    program.emit_insn(Insn::Copy {
        src_reg: value_reg,
        dst_reg: col_base,
        extra_amount: 0,
    });
    program.emit_insn(Insn::Integer {
        dest: col_base + 1,
        value: 1,
    });
    emit_sequence_descriptor_literals(program, seq, col_base + 2);

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(col_base),
        count: 7,
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::Insert {
        cursor: cursor_id,
        key_reg: value_reg,
        record_reg,
        flag: InsertFlags::new().require_seek().skip_all_change_counts(),
        table_name: seq_name.to_string(),
    });
    program.emit_insn(Insn::SetSequenceCurrval {
        db: database_id,
        namespace: namespace.id,
        seq_name: seq_name.to_string(),
        value_reg,
    });
    // Inline compaction is gated the same way as the nextval path —
    // see the long comment in `emit_disk_read_nextval` for the
    // SKIPPED-vs-WRAPPED contract. `advance_past` is only emitted for
    // AUTOINCREMENT (its call sites are gated on `mv_store_for_db`),
    // and AUTOINCREMENT sequences are never CYCLE, so the CYCLE arm
    // here is unreachable today. The non-CYCLE arm fires in the
    // narrow case of an explicit-rowid INSERT inside `BEGIN ... COMMIT`
    // (MVCC exclusive → SKIPPED path) and is otherwise skipped on the
    // WRAPPED path. Keeping symmetry with the nextval gate avoids a
    // bookkeeping divergence between the two emit paths.
    if seq.cycle {
        emit_backing_table_compaction(program, cursor_id, seq_name, value_reg);
    } else {
        let skip_compact_label = program.allocate_label();
        program.emit_insn(Insn::If {
            reg: path_kind_reg,
            target_pc: skip_compact_label,
            jump_if_null: false,
        });
        emit_backing_table_compaction(program, cursor_id, seq_name, value_reg);
        program.preassign_label_to_next_insn(skip_compact_label);
    }

    // Mirror the watermark into `sqlite_sequence` ONLY when the
    // advance branch actually fired. If `value_reg` does not advance the
    // watermark we fall through to `done_seek_label` without
    // updating the backing table — emitting the sync after the label
    // would clobber `sqlite_sequence.seq` with a *lower* value than the
    // engine's actual watermark, regressing the SQLite-compatibility
    // row even though the engine's autoinc state is unchanged. Repro
    // covered by `mvcc-autoinc-explicit-low-rowid-preserves-sqlite-sequence`
    // in `sqlite/conformance/turso-sqltests/mvcc_sequence.sqltest`.
    emit_autoincrement_sqlite_sequence_sync(
        program,
        resolver,
        database_id,
        &mangled_seq_name,
        value_reg,
    )?;

    program.preassign_label_to_next_insn(done_seek_label);
    program.emit_insn(Insn::Close { cursor_id });

    program.emit_insn(Insn::SequenceCommitInnerTx {
        db: database_id,
        path_kind_reg,
        saved_outer_reg,
        status_reg,
    });

    let after_retry_label = program.allocate_label();
    program.emit_insn(Insn::IfNot {
        reg: status_reg,
        target_pc: after_retry_label,
        jump_if_null: false,
    });
    program.emit_insn(Insn::Goto {
        target_pc: retry_top_label,
    });
    program.preassign_label_to_next_insn(after_retry_label);

    Ok(())
}

/// Emit a scan-and-delete loop over a sequence backing table that
/// keeps only the row whose `value` (== rowid, since `value` is the
/// table's `INTEGER PRIMARY KEY`) equals `keep_value_reg`. Runs every
/// time nextval / advance_past inserts a new watermark row, so the
/// backing table stays at exactly one row across the run.
///
/// Replaces the legacy commit-time compaction that ran via
/// `prepare_internal()` from inside a vdbe handler. Keeping the loop
/// here (in bytecode emitted at prepare time) preserves the vdbe async
/// contract — every page read is a normal `StepResult::IO` yield, not
/// a synchronous `pager.io.step()` drive.
pub(crate) fn emit_backing_table_compaction(
    program: &mut ProgramBuilder,
    cursor_id: usize,
    seq_name: &str,
    keep_value_reg: usize,
) {
    let skip_label = program.allocate_label();
    let loop_top_label = program.allocate_label();
    let skip_delete_label = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id,
        pc_if_empty: skip_label,
    });
    program.preassign_label_to_next_insn(loop_top_label);
    let row_value_reg = program.alloc_register();
    program.emit_column_or_rowid(cursor_id, 0, row_value_reg);
    program.emit_insn(Insn::Eq {
        lhs: row_value_reg,
        rhs: keep_value_reg,
        target_pc: skip_delete_label,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_insn(Insn::Delete {
        cursor_id,
        table_name: seq_name.to_string(),
        // Sequence compaction is internal bookkeeping, not a SQL row change.
        is_part_of_update: true,
    });
    program.preassign_label_to_next_insn(skip_delete_label);
    program.emit_insn(Insn::Next {
        cursor_id,
        pc_if_next: loop_top_label,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(skip_label);
}

/// Emit bytecode that mirrors a sequence watermark into the
/// `sqlite_sequence` row keyed by `autoinc_table_name`. Used by
/// nextval / advance_past / setval for `_autoincrement_*` sequences,
/// so that SQLite-compatibility readers of `sqlite_sequence` always
/// see the current high-water mark without waiting for a checkpoint.
///
/// Under MVCC the caller's autonomous inner tx wraps this write
/// together with the backing-table insert; two concurrent
/// AUTOINCREMENT inserts to the same table will WW-conflict on the
/// `sqlite_sequence` row and serialize via the existing
/// `sequence_inner_retry_count` budget. That matches SQLite's
/// single-writer AUTOINCREMENT semantics and is the price of moving
/// the sync out of the (vdbe-violating) commit-time helper.
///
/// Returns `Ok(false)` and emits nothing if the `sqlite_sequence`
/// table does not exist in this database — the schema-bootstrap path
/// in `translate/schema/mod.rs` creates it lazily on first need; until
/// then no AUTOINCREMENT activity is possible so there is nothing to
/// sync.
pub(crate) fn emit_sqlite_sequence_sync(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    autoinc_table_name: &str,
    normalized_table_name: &str,
    value_reg: usize,
) -> Result<bool> {
    let Some(sseq_table) = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)
    }) else {
        return Ok(false);
    };
    emit_sqlite_sequence_row_write_of_table(
        program,
        sseq_table,
        database_id,
        autoinc_table_name,
        normalized_table_name,
        value_reg,
    );
    Ok(true)
}

/// Emits the bytecode that scans the `sqlite_sequence` cursor
/// `seq_cursor_id` for the row named by `name_reg` and leaves its `seq`
/// in `value_reg`, zero when there is no such row, and its rowid in
/// `rowid_reg`, NULL when there is none.
///
/// `name_reg` has the table name as CREATE TABLE wrote it. An older Turso
/// version wrote the row with the normalized name, so the scan also takes a
/// row named by `normalized_name_reg`. It is `None` when the two names are
/// the same. `name_reg` gets the name as the row stores it. A row with
/// another spelling is not a row of the table, as in SQLite.
pub fn emit_sqlite_sequence_row_read(
    program: &mut ProgramBuilder,
    seq_cursor_id: usize,
    name_reg: usize,
    normalized_name_reg: Option<usize>,
    value_reg: usize,
    rowid_reg: usize,
) {
    program.emit_insn(Insn::Integer {
        dest: value_reg,
        value: 0,
    });
    program.emit_insn(Insn::Null {
        dest: rowid_reg,
        dest_end: None,
    });

    let loop_start_label = program.allocate_label();
    let loop_end_label = program.allocate_label();
    let next_label = program.allocate_label();

    program.emit_insn(Insn::Rewind {
        cursor_id: seq_cursor_id,
        pc_if_empty: loop_end_label,
    });
    program.preassign_label_to_next_insn(loop_start_label);

    let name_col_reg = program.alloc_register();
    program.emit_column_or_rowid(seq_cursor_id, 0, name_col_reg);
    let found_label = program.allocate_label();
    if let Some(normalized_name_reg) = normalized_name_reg {
        program.emit_insn(Insn::Eq {
            lhs: name_col_reg,
            rhs: normalized_name_reg,
            target_pc: found_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
    }
    program.emit_insn(Insn::Ne {
        lhs: name_reg,
        rhs: name_col_reg,
        target_pc: next_label,
        flags: CmpInsFlags::default().jump_if_null(),
        collation: CollationSeq::for_internal_values(),
    });
    program.preassign_label_to_next_insn(found_label);
    program.emit_insn(Insn::Copy {
        src_reg: name_col_reg,
        dst_reg: name_reg,
        extra_amount: 0,
    });

    program.emit_column_or_rowid(seq_cursor_id, 1, value_reg);
    // SQLite emits AddImm r[seq], 0 here. OP_AddImm always leaves an integer.
    program.emit_insn(Insn::AddImm {
        register: value_reg,
        value: 0,
    });
    program.emit_insn(Insn::RowId {
        cursor_id: seq_cursor_id,
        dest: rowid_reg,
    });
    program.emit_insn(Insn::Goto {
        target_pc: loop_end_label,
    });

    program.preassign_label_to_next_insn(next_label);
    program.emit_insn(Insn::Next {
        cursor_id: seq_cursor_id,
        pc_if_next: loop_start_label,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(loop_end_label);
}

/// Emits the bytecode that makes `value_reg` the `seq` of the
/// `sqlite_sequence` row named `name`, by deleting the rows of that name
/// and inserting one. `sseq_table` is the `sqlite_sequence` table of
/// database `database_id`. The write counts neither for `changes()` nor
/// for `last_insert_rowid()`.
pub fn emit_sqlite_sequence_row_write(
    program: &mut ProgramBuilder,
    sseq_table: Arc<BTreeTable>,
    database_id: usize,
    name: &str,
    value_reg: usize,
) {
    emit_sqlite_sequence_row_write_of_table(
        program,
        sseq_table,
        database_id,
        name,
        name,
        value_reg,
    );
}

/// As [`emit_sqlite_sequence_row_write`], for the row of an AUTOINCREMENT
/// table. `name` is the table name as CREATE TABLE wrote it. The write also
/// deletes the rows named `normalized_name`, which older Turso versions
/// wrote.
fn emit_sqlite_sequence_row_write_of_table(
    program: &mut ProgramBuilder,
    sseq_table: Arc<BTreeTable>,
    database_id: usize,
    name: &str,
    normalized_name: &str,
    value_reg: usize,
) {
    let sseq_root = sseq_table.root_page;
    let sseq_cursor = program.alloc_cursor_id(CursorType::BTreeTable(sseq_table));

    program.emit_insn(Insn::OpenWrite {
        cursor_id: sseq_cursor,
        root_page: RegisterOrLiteral::Literal(sseq_root),
        db: database_id,
    });

    let name_reg = program.emit_string8_new_reg(name.to_string());

    // Delete every existing row matching `name` or `normalized_name`.
    let insert_label = program.allocate_label();
    let loop_top_label = program.allocate_label();
    let skip_delete_label = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: sseq_cursor,
        pc_if_empty: insert_label,
    });
    program.preassign_label_to_next_insn(loop_top_label);
    let col_name_reg = program.alloc_register();
    program.emit_column_or_rowid(sseq_cursor, 0, col_name_reg);
    let delete_label = program.allocate_label();
    crate::translate::emitter::emit_jump_if_other_spelling(
        program,
        col_name_reg,
        normalized_name,
        name,
        delete_label,
    );
    program.emit_insn(Insn::Ne {
        lhs: col_name_reg,
        rhs: name_reg,
        target_pc: skip_delete_label,
        flags: CmpInsFlags::default().jump_if_null(),
        collation: CollationSeq::for_internal_values(),
    });
    program.preassign_label_to_next_insn(delete_label);
    program.emit_insn(Insn::Delete {
        cursor_id: sseq_cursor,
        table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
        // sqlite_sequence maintenance is excluded from changes().
        is_part_of_update: true,
    });
    program.preassign_label_to_next_insn(skip_delete_label);
    program.emit_insn(Insn::Next {
        cursor_id: sseq_cursor,
        pc_if_next: loop_top_label,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(insert_label);

    // Insert the new (name, seq) row with an auto-allocated rowid.
    let col_base = program.alloc_registers(2);
    program.emit_insn(Insn::Copy {
        src_reg: name_reg,
        dst_reg: col_base,
        extra_amount: 0,
    });
    program.emit_insn(Insn::Copy {
        src_reg: value_reg,
        dst_reg: col_base + 1,
        extra_amount: 0,
    });
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(col_base),
        count: to_u32(2),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: sseq_cursor,
        rowid_reg,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Insert {
        cursor: sseq_cursor,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new().require_seek().skip_all_change_counts(),
        table_name: SQLITE_SEQUENCE_TABLE_NAME.to_string(),
    });
    program.emit_insn(Insn::Close {
        cursor_id: sseq_cursor,
    });
}

/// If `seq` is an AUTOINCREMENT-backing sequence (its name begins with
/// `__turso_internal_autoincrement_`), emit `sqlite_sequence` sync
/// bytecode for the underlying table. No-op for user-defined
/// sequences. Centralizes the "is this an AUTOINCREMENT seq?" check
/// so the three call sites (nextval / advance_past / setval) stay
/// uniform.
pub(crate) fn emit_autoincrement_sqlite_sequence_sync(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    seq_name: &str,
    value_reg: usize,
) -> Result<()> {
    let Some(table_name) = seq_name.strip_prefix(AUTOINCREMENT_SEQ_PREFIX) else {
        return Ok(());
    };
    // The row of sqlite_sequence has the table name as the CREATE TABLE
    // statement wrote it, as in SQLite. The name of the sequence has the
    // normalized name.
    let written_table_name = resolver
        .with_schema(database_id, |s| s.written_table_row_name(table_name))
        .unwrap_or_else(|| table_name.to_string());
    emit_sqlite_sequence_sync(
        program,
        resolver,
        database_id,
        &written_table_name,
        table_name,
        value_reg,
    )?;
    Ok(())
}

/// Emit five `Insn::Integer` literals — start, increment, min, max, cycle —
/// to populate the immutable suffix of a backing-table row. Shared between
/// `emit_disk_read_nextval`, `emit_disk_advance_past`, and the setval
/// emitter in `translate/expr/functions.rs`.
pub(crate) fn emit_sequence_descriptor_literals(
    program: &mut ProgramBuilder,
    seq: &Sequence,
    dest_base: usize,
) {
    program.emit_insn(Insn::Integer {
        dest: dest_base,
        value: seq.start_value,
    });
    program.emit_insn(Insn::Integer {
        dest: dest_base + 1,
        value: seq.increment_by,
    });
    program.emit_insn(Insn::Integer {
        dest: dest_base + 2,
        value: seq.min_value,
    });
    program.emit_insn(Insn::Integer {
        dest: dest_base + 3,
        value: seq.max_value,
    });
    program.emit_insn(Insn::Integer {
        dest: dest_base + 4,
        value: if seq.cycle { 1 } else { 0 },
    });
}

/// Translate CREATE SEQUENCE into bytecode that persists the definition in sqlite_schema.
#[expect(clippy::too_many_arguments)]
pub fn translate_create_sequence(
    seq_name: &ast::QualifiedName,
    if_not_exists: bool,
    start: &Option<i64>,
    increment: &Option<i64>,
    min_value: &Option<i64>,
    max_value: &Option<i64>,
    cycle: bool,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    let namespace = resolver.resolve_namespace_for_create(seq_name)?;
    let database_id = namespace.database_id;
    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;

    let normalized_name = normalize_ident(resolver.schema().ident_rules(), seq_name.name.as_str());
    let mangled_seq_name = resolver.mangle_name(namespace, &normalized_name);

    // `__turso_internal_autoincrement_<table>` is reserved for the
    // implicit sequences CREATE TABLE ... AUTOINCREMENT installs.
    // `emit_autoincrement_sqlite_sequence_sync` classifies any
    // sequence whose name starts with that prefix as
    // AUTOINCREMENT-backing and mirrors its watermark into
    // `sqlite_sequence` keyed on the suffix. A user-created sequence
    // in that namespace would therefore be able to write arbitrary
    // rows into `sqlite_sequence` for an attacker-chosen table name —
    // persistent SQLite-compatibility metadata corruption. Reject the
    // namespace at CREATE time. Covered by
    // `create-sequence-rejects-autoincrement-internal-prefix` in
    // `sqlite/conformance/turso-sqltests/sequence.sqltest`.
    if normalized_name.starts_with(AUTOINCREMENT_SEQ_PREFIX) {
        bail_parse_error!(
            "sequence name \"{}\" is reserved for internal AUTOINCREMENT use",
            normalized_name
        );
    }

    // A sequence of a namespace is stored under its mangled name, so a name
    // like that would be read as a sequence of another namespace. The other
    // reserved prefixes are for tables: a sequence's backing table has a
    // prefix of its own, so they cannot collide.
    if resolver.catalog.dialect.supports_namespaces()
        && normalized_name.starts_with(MANGLED_NAME_PREFIX)
        && !connection.is_nested_stmt()
    {
        bail_parse_error!(
            "Object name reserved for internal use: {}",
            seq_name.name.as_str()
        );
    }

    if schema::relation_name_is_taken(resolver, namespace, &normalized_name, if_not_exists)? {
        return Ok(());
    }
    // Check if sequence already exists
    let exists = resolver.with_schema(database_id, |s| {
        s.get_sequence(namespace.id, &normalized_name).is_some()
    });
    if exists {
        if if_not_exists {
            return Ok(());
        }
        bail_parse_error!("sequence \"{}\" already exists", normalized_name);
    }

    // Validate parameters early (gives immediate error instead of deferred)
    let seq = Sequence::new(
        normalized_name.clone(),
        *start,
        *increment,
        *min_value,
        *max_value,
        cycle,
    )?;

    let cmd_context = CmdContext::new(connection, resolver, database_id);
    // The statement has always opened sqlite_schema before it creates the
    // B-tree. A catalog that writes a row for the sequence finds the cursor
    // open.
    cmd_context.sqlite_schema_cursor(program);
    let root_reg = emit_create_sequence_btree(program, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateSequence(CreateSequence {
            namespace: namespace.id,
            name: &normalized_name,
            root_reg,
        }),
    )?;
    emit_sequence_initial_row(
        program,
        resolver,
        database_id,
        &mangled_seq_name,
        root_reg,
        seq.start_value,
        seq.increment_by,
        seq.min_value,
        seq.max_value,
        seq.cycle,
    )?;

    // Add the fully-configured Sequence to the in-memory schema
    program.emit_insn(Insn::AddSequence {
        data: Box::new(AddSequenceData {
            db: database_id,
            namespace: namespace.id,
            name: normalized_name,
            start: seq.start_value,
            increment: seq.increment_by,
            min_value: seq.min_value,
            max_value: seq.max_value,
            cycle: seq.cycle,
        }),
    });

    // Bump schema version so other connections detect the change
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: schema_cookie as i32 + 1,
        p5: 0,
    });

    Ok(())
}

/// Emit the cursor / sqlite_schema-delete / Destroy / DropSequence bytecode
/// for removing a single sequence from `database_id` whose `sqlite_schema`
/// row the dialect's catalog does not delete. Callers must wrap this
/// with their own `begin_write_on_database` + `SetCookie` (so that callers
/// dropping several schema objects in one statement — e.g. `DROP TABLE` on an
/// AUTOINCREMENT table cleaning up its implicit sequence — share a single
/// schema-cookie bump).
///
/// Returns `Ok(true)` when the sequence existed and cleanup bytecode was
/// emitted; `Ok(false)` when the sequence (or its backing table) is absent,
/// so the caller can decide whether that's a no-op or an error.
pub(crate) fn emit_drop_sequence_cleanup(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    seq_name: &str,
) -> Result<bool> {
    let Some(root_page) = sequence_backing_table_root_page(resolver, namespace, seq_name) else {
        return Ok(false);
    };
    let sqlite_schema_cursor_id =
        open_sqlite_schema_for_write(program, resolver, namespace.database_id);
    emit_delete_sequence_backing_table_row(
        program,
        sqlite_schema_cursor_id,
        sequence_backing_table_name(&resolver.mangle_name(namespace, seq_name)),
    );
    emit_destroy_sequence(program, namespace, seq_name, root_page);
    Ok(true)
}

/// The root page of the backing table of sequence `seq_name` of
/// `namespace`. None when the sequence or its backing table is missing.
fn sequence_backing_table_root_page(
    resolver: &Resolver,
    namespace: NamespaceRef,
    seq_name: &str,
) -> Option<i64> {
    let backing_table_name =
        sequence_backing_table_name(&resolver.mangle_name(namespace, seq_name));
    resolver.with_schema(namespace.database_id, |s| {
        s.get_sequence(namespace.id, seq_name)?;
        Some(
            s.get_btree_table(NamespaceId::ROOT, &backing_table_name)?
                .root_page,
        )
    })
}

/// Destroys the B-tree of the backing table of sequence `seq_name`, whose
/// root page is `root_page`, and removes the sequence from the schema in
/// memory.
fn emit_destroy_sequence(
    program: &mut ProgramBuilder,
    namespace: NamespaceRef,
    seq_name: &str,
    root_page: i64,
) {
    let former_root_reg = program.alloc_register();
    program.emit_insn(Insn::Destroy {
        db: namespace.database_id,
        root: root_page,
        former_root_reg,
        is_temp: 0,
    });

    // Remove from the in-memory schema (sequences + tables maps)
    program.emit_insn(Insn::DropSequence {
        db: namespace.database_id,
        namespace: namespace.id,
        seq_name: seq_name.to_string(),
    });
}

/// Translate DROP SEQUENCE into bytecode that removes the definition from sqlite_schema.
pub fn translate_drop_sequence(
    seq_name: &ast::QualifiedName,
    if_exists: bool,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    let normalized_name = normalize_ident(resolver.schema().ident_rules(), seq_name.name.as_str());
    let Some(namespace) = sequence_namespace(seq_name, resolver)? else {
        if if_exists {
            return Ok(());
        }
        bail_parse_error!("sequence \"{}\" does not exist", normalized_name);
    };
    if let Some(usage) = schema::find_object_using_sequence(
        resolver,
        connection,
        namespace,
        std::slice::from_ref(&normalized_name),
        schema::DroppedWithSequences::Nothing,
    )? {
        return Err(crate::LimboError::dependent_objects(
            format!(
                "sequence {}",
                resolver.with_schema(namespace.database_id, |schema| {
                    connection.dialect().relation_name_in_messages(
                        connection,
                        schema,
                        namespace.id,
                        &normalized_name,
                    )
                })
            ),
            vec![usage],
        ));
    }
    let database_id = namespace.database_id;
    let schema_cookie = resolver.with_schema(database_id, |s| s.schema_version);
    program.begin_write_on_database(database_id, schema_cookie)?;

    let dropped = emit_drop_sequence(program, resolver, connection, namespace, &normalized_name)?;
    if !dropped {
        if if_exists {
            return Ok(());
        }
        bail_parse_error!("sequence \"{}\" does not exist", normalized_name);
    }

    // Bump schema version so other connections detect the change
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: schema_cookie as i32 + 1,
        p5: 0,
    });

    Ok(())
}

/// Emits the removal of sequence `seq_name` of `namespace` from the schema
/// and from the dialect's catalog. Returns false, emitting nothing,
/// when the sequence does not exist.
pub(crate) fn emit_drop_sequence(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    namespace: NamespaceRef,
    seq_name: &str,
) -> Result<bool> {
    let Some(root_page) = sequence_backing_table_root_page(resolver, namespace, seq_name) else {
        return Ok(false);
    };
    let cmd_context = CmdContext::new(connection, resolver, namespace.database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::DropSequence(DropSequence {
            namespace: namespace.id,
            name: seq_name,
        }),
    )?;
    emit_destroy_sequence(program, namespace, seq_name, root_page);
    Ok(true)
}

/// Qualifies each sequence, and each SQL function of the dialect,
/// named without a schema in the expressions that `stmt` stores in the
/// schema with the schema it resolves to now, so the expressions keep that
/// sequence or function after the search path changes. Returns whether a
/// name was qualified.
pub(crate) fn bind_names_in_stored_expressions(
    stmt: &mut ast::Stmt,
    resolver: &Resolver,
) -> Result<bool> {
    match stmt {
        ast::Stmt::CreateTable { body, .. } => bind_sequence_names_in_table_body(body, resolver),
        ast::Stmt::AlterTable(alter) => match &mut alter.body {
            ast::AlterTableBody::AddColumn(column)
            | ast::AlterTableBody::AlterColumn { new: column, .. } => {
                bind_sequence_names_in_column_constraints(&mut column.constraints, resolver)
            }
            ast::AlterTableBody::AddConstraint(ast::NamedTableConstraint {
                constraint: ast::TableConstraint::Check { expr, .. },
                ..
            }) => bind_sequence_names(expr, resolver),
            ast::AlterTableBody::RenameTo(_)
            | ast::AlterTableBody::RenameColumn { .. }
            | ast::AlterTableBody::DropColumn(_)
            | ast::AlterTableBody::AddConstraint(_)
            | ast::AlterTableBody::OwnerTo { .. }
            | ast::AlterTableBody::EnableRowSecurity
            | ast::AlterTableBody::DisableRowSecurity => Ok(false),
        },
        ast::Stmt::CreateView { select, .. } | ast::Stmt::CreateMaterializedView { select, .. } => {
            bind_sequence_names_in_select(select, resolver)
        }
        ast::Stmt::CreatePolicy(policy) => {
            let mut bound = false;
            for expr in [&mut policy.using_expr, &mut policy.check_expr]
                .into_iter()
                .flatten()
            {
                bound |= bind_sequence_names(expr, resolver)?;
            }
            Ok(bound)
        }
        ast::Stmt::Analyze { .. }
        | ast::Stmt::Attach { .. }
        | ast::Stmt::Begin { .. }
        | ast::Stmt::Commit { .. }
        | ast::Stmt::CreateIndex { .. }
        | ast::Stmt::CreateTrigger { .. }
        | ast::Stmt::CreateVirtualTable(_)
        | ast::Stmt::CreateType { .. }
        | ast::Stmt::CreateRole { .. }
        | ast::Stmt::DropRole { .. }
        | ast::Stmt::CreateFunction { .. }
        | ast::Stmt::DropFunction { .. }
        | ast::Stmt::Grant(_)
        | ast::Stmt::CreateDomain { .. }
        | ast::Stmt::Delete { .. }
        | ast::Stmt::Detach { .. }
        | ast::Stmt::DropIndex { .. }
        | ast::Stmt::DropTable { .. }
        | ast::Stmt::DropTrigger { .. }
        | ast::Stmt::DropView { .. }
        | ast::Stmt::AlterType { .. }
        | ast::Stmt::DropType { .. }
        | ast::Stmt::DropDomain { .. }
        | ast::Stmt::Insert { .. }
        | ast::Stmt::Pragma { .. }
        | ast::Stmt::Reindex { .. }
        | ast::Stmt::Release { .. }
        | ast::Stmt::Rollback { .. }
        | ast::Stmt::Savepoint { .. }
        | ast::Stmt::Select(_)
        | ast::Stmt::Update(_)
        | ast::Stmt::Vacuum { .. }
        | ast::Stmt::Optimize { .. }
        | ast::Stmt::CreateSequence { .. }
        | ast::Stmt::DropSequence { .. }
        | ast::Stmt::AlterSequenceOwnedBy { .. }
        | ast::Stmt::CreateSchema { .. }
        | ast::Stmt::DropSchema { .. }
        | ast::Stmt::DropPolicy { .. } => Ok(false),
    }
}

fn bind_sequence_names_in_table_body(
    body: &mut ast::CreateTableBody,
    resolver: &Resolver,
) -> Result<bool> {
    match body {
        ast::CreateTableBody::ColumnsAndConstraints {
            columns,
            constraints,
            ..
        } => {
            let mut bound = false;
            for column in columns {
                bound |=
                    bind_sequence_names_in_column_constraints(&mut column.constraints, resolver)?;
            }
            for constraint in constraints {
                match &mut constraint.constraint {
                    ast::TableConstraint::Check { expr, .. } => {
                        bound |= bind_sequence_names(expr, resolver)?;
                    }
                    ast::TableConstraint::PrimaryKey { .. }
                    | ast::TableConstraint::Unique { .. }
                    | ast::TableConstraint::ForeignKey { .. } => {}
                }
            }
            Ok(bound)
        }
        ast::CreateTableBody::AsSelect(_) => Ok(false),
    }
}

fn bind_sequence_names_in_column_constraints(
    constraints: &mut [ast::NamedColumnConstraint],
    resolver: &Resolver,
) -> Result<bool> {
    let mut bound = false;
    for constraint in constraints {
        match &mut constraint.constraint {
            ast::ColumnConstraint::Default(expr) | ast::ColumnConstraint::Check { expr, .. } => {
                bound |= bind_sequence_names(expr, resolver)?;
            }
            ast::ColumnConstraint::PrimaryKey { .. }
            | ast::ColumnConstraint::NotNull { .. }
            | ast::ColumnConstraint::Unique(_)
            | ast::ColumnConstraint::Collate { .. }
            | ast::ColumnConstraint::ForeignKey { .. }
            | ast::ColumnConstraint::Generated { .. }
            | ast::ColumnConstraint::Identity(_) => {}
        }
    }
    Ok(bound)
}

fn bind_sequence_names(expr: &mut ast::Expr, resolver: &Resolver) -> Result<bool> {
    let mut bound = false;
    walk_expr_mut(expr, &mut |expr: &mut ast::Expr| {
        bound |= bind_sequence_call(expr, resolver);
        bound |= bind_function_name(expr, resolver)?;
        if let ast::Expr::Subquery(select)
        | ast::Expr::Exists(select)
        | ast::Expr::InSelect { rhs: select, .. } = expr
        {
            bound |= bind_sequence_names_in_select(select, resolver)?;
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(bound)
}

fn bind_sequence_names_in_select(select: &mut ast::Select, resolver: &Resolver) -> Result<bool> {
    let mut bound = false;
    rewrite_select_expressions(select, &mut |expr: &mut ast::Expr| {
        bound |= bind_sequence_call(expr, resolver);
        bound |= bind_function_name(expr, resolver)?;
        if let ast::Expr::Subquery(select)
        | ast::Expr::Exists(select)
        | ast::Expr::InSelect { rhs: select, .. } = expr
        {
            bound |= bind_sequence_names_in_select(select, resolver)?;
        }
        Ok(())
    })?;
    Ok(bound)
}

/// Gives the call `expr` of an SQL function the namespace
/// that the dialect stores for it. Returns whether the name changed.
fn bind_function_name(expr: &mut ast::Expr, resolver: &Resolver) -> Result<bool> {
    let ast::Expr::FunctionCall { name, args, .. } = expr else {
        return Ok(false);
    };
    let Some(namespace) = resolver
        .catalog
        .stored_function_namespace(name, args.len())?
    else {
        return Ok(false);
    };
    name.namespace = Some(Box::new(namespace));
    Ok(true)
}

fn bind_sequence_call(expr: &mut ast::Expr, resolver: &Resolver) -> bool {
    let ast::Expr::FunctionCall { name, args, .. } = expr else {
        return false;
    };
    if !name.unqualified().is_some_and(is_sequence_function) {
        return false;
    }
    // A sequence named by its mangled name is bound to its namespace already.
    if names_mangled_sequence(args, resolver) {
        return false;
    }
    let Some(qualified_args) = qualify_sequence_argument(args, resolver) else {
        return false;
    };
    *args = qualified_args.into_vec();
    true
}

/// The namespace of sequence `seq_name`: the one its qualifier names, or
/// the first of the search path that has a sequence of the name. None when
/// no namespace has the sequence; an error when the qualifier names no
/// namespace.
pub(crate) fn sequence_namespace(
    seq_name: &ast::QualifiedName,
    resolver: &Resolver,
) -> Result<Option<NamespaceRef>> {
    let normalized_name = normalize_ident(resolver.schema().ident_rules(), seq_name.name.as_str());
    let namespace = if seq_name.namespace.is_some() {
        resolver.resolve_namespace(seq_name)?
    } else {
        match resolver.find_existing_sequence(&normalized_name) {
            Some(namespace) => namespace,
            None => return Ok(None),
        }
    };
    let exists = resolver.with_schema(namespace.database_id, |schema| {
        schema
            .get_sequence(namespace.id, &normalized_name)
            .is_some()
    });
    Ok(exists.then_some(namespace))
}

/// Translates `ALTER SEQUENCE name OWNED BY table.column`, or `OWNED BY
/// NONE`: the dialect records which table the sequence belongs to in its
/// own schema state, as PostgreSQL does for a `serial` column's sequence.
/// The table must be in the sequence's namespace, have the column, and have
/// the sequence's owner.
pub fn translate_alter_sequence_owned_by(
    seq_name: &ast::QualifiedName,
    owner: Option<&(ast::QualifiedName, ast::Name)>,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    let normalized_name = normalize_ident(resolver.schema().ident_rules(), seq_name.name.as_str());
    let Some(namespace) = sequence_namespace(seq_name, resolver)? else {
        bail_parse_error!("sequence \"{normalized_name}\" does not exist");
    };
    if is_identity_sequence(resolver, namespace, &normalized_name) {
        bail_parse_error!("cannot change ownership of identity sequence");
    }
    let owner_column = match owner {
        Some((table_name, column)) => {
            let normalized_table =
                normalize_ident(resolver.schema().ident_rules(), table_name.name.as_str());
            // The lookup names a namespace even when no table has the name,
            // so the table is looked up there before the namespace is trusted.
            let table_namespace = resolver.find_existing_table(table_name)?;
            let table = table_namespace.and_then(|table_namespace| {
                resolver.with_schema(table_namespace.database_id, |schema| {
                    schema.get_btree_table(table_namespace.id, &normalized_table)
                })
            });
            let (Some(table_namespace), Some(table)) = (table_namespace, table) else {
                bail_parse_error!("relation \"{normalized_table}\" does not exist");
            };
            if table_namespace.database_id != namespace.database_id
                || table_namespace.id != namespace.id
            {
                bail_parse_error!("sequence must be in same schema as table it is linked to");
            }
            let Some(column_name) = table
                .get_column(column.as_str())
                .and_then(|(_, column)| column.name.clone())
            else {
                bail_parse_error!(
                    "column \"{}\" of relation \"{normalized_table}\" does not exist",
                    column.as_str()
                );
            };
            let dialect = &resolver.catalog.dialect;
            let (sequence_owner, table_owner) =
                resolver.with_schema(namespace.database_id, |schema| {
                    (
                        dialect.relation_owner(schema, namespace.id, &normalized_name),
                        dialect.relation_owner(schema, namespace.id, &normalized_table),
                    )
                });
            if sequence_owner.is_some() && table_owner.is_some() && sequence_owner != table_owner {
                bail_parse_error!("sequence must have same owner as table it is linked to");
            }
            Some(OwnerColumn {
                table: normalized_table,
                column: column_name,
            })
        }
        None => None,
    };
    let cmd_context = CmdContext::new(connection, resolver, namespace.database_id);
    resolver.catalog.dialect.catalog().emit_access(
        program,
        &cmd_context,
        &AccessStatement::ChangeOwner {
            namespace: namespace.id,
            name: &normalized_name,
            owner: &NewOwner::Column(owner_column),
        },
    )?;
    // A catalog stores the owner column only for a user's statement about
    // a sequence of the main database. Any other statement stored nothing,
    // so it changes no schema.
    if cmd_context.origin == CmdOrigin::Engine || namespace.database_id != crate::MAIN_DB_ID {
        return Ok(());
    }
    let schema_cookie = resolver.with_schema(crate::MAIN_DB_ID, |s| s.schema_version);
    program.begin_write_on_database(crate::MAIN_DB_ID, schema_cookie)?;
    schema::emit_schema_cookie(resolver, program);
    Ok(())
}

fn is_identity_sequence(resolver: &Resolver, namespace: NamespaceRef, sequence: &str) -> bool {
    let dialect = &resolver.catalog.dialect;
    resolver.with_schema(namespace.database_id, |schema| {
        schema
            .tables(namespace.id)
            .filter_map(|table| table.btree())
            .any(|table| {
                table.columns().iter().any(|column| {
                    column.identity.is_some()
                        && column.name.as_deref().is_some_and(|column_name| {
                            dialect
                                .owned_sequences(
                                    schema,
                                    namespace.id,
                                    &table.name.key(),
                                    Some(column_name),
                                )
                                .iter()
                                .any(|owned| owned == sequence)
                        })
                })
            })
    })
}

/// The namespace and bare name of the sequence `name` names: `schema.name`,
/// the mangled name of a sequence of a namespace, or a bare name found on
/// the search path. None when the schema or the sequence does not exist.
pub(crate) fn resolve_sequence_name(
    name: &str,
    resolver: &Resolver,
) -> Option<(NamespaceRef, String)> {
    let rules = resolver.schema().ident_rules();
    let names = rules.names_in_text(name)?;
    if let [schema_name, bare_name] = names.as_slice() {
        let namespace = resolver.namespace_named(&normalize_ident(rules, schema_name))?;
        let bare_name = normalize_ident(rules, bare_name);
        return resolver
            .with_schema(namespace.database_id, |schema| {
                schema.get_sequence(namespace.id, &bare_name).is_some()
            })
            .then_some((namespace, bare_name));
    }
    let [bare_name] = names.as_slice() else {
        return None;
    };
    let bare_name = normalize_ident(rules, bare_name);
    resolver
        .sequence_of_mangled_name(&bare_name)
        .or_else(|| Some((resolver.find_existing_sequence(&bare_name)?, bare_name)))
}

/// The namespace and bare name of the sequence that `expr` calls `nextval`,
/// `currval` or `setval` on, when that sequence exists.
pub(crate) fn sequence_called_by(
    expr: &ast::Expr,
    resolver: &Resolver,
) -> Option<(NamespaceRef, String)> {
    let ast::Expr::FunctionCall { name, args, .. } = expr else {
        return None;
    };
    if !name.unqualified().is_some_and(is_sequence_function) {
        return None;
    }
    let ast::Expr::Literal(ast::Literal::String(text)) = args.first()?.as_ref() else {
        return None;
    };
    resolve_sequence_name(&crate::util::dequote(text), resolver)
}

pub(crate) fn is_sequence_function(name: &str) -> bool {
    name.eq_ignore_ascii_case("nextval")
        || name.eq_ignore_ascii_case("currval")
        || name.eq_ignore_ascii_case("setval")
}
