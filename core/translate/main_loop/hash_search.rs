//! The loop of a table with a hash search ([HashSearch]).
//!
//! The program of the loop, for a table `t`:
//!
//! ```text
//!             (before the loops of the plan, one time: use_hash = 0 ; countdown = 0)
//! start:      IfPos countdown -> other (countdown = countdown - 1)
//!             HashSearchDecide (hash table built -> probe;
//!                               searches have cost less than the build -> other)
//!             OpenRead build cursor ; Rewind -> build_end
//! build_row:  terms of the build (not true -> build_next)
//!             keys, record of the used columns
//!             HashBuild (larger than the memory budget -> too_large)
//! build_next: Next -> build_row
//! build_end:  HashBuildFinalize ; HashRowCursors ; use_hash = 1
//! probe:      keys of the row of the tables before
//!             HashProbe (no row -> loop_end)
//! hash_row:   terms that the other access makes true (not true -> hash_next)
//!             Goto body
//! too_large:  HashClose ; countdown = the largest number
//! other:      start of the other access of t (no row -> loop_end)
//! other_row:  terms that the hash table makes true (not true -> next)
//! body:       the conditions and the loops of the later tables
//! next:       advance of the other access (-> other_row)
//!             IfNot use_hash -> loop_end
//! hash_next:  HashNext (no row -> loop_end) ; Goto hash_row
//! loop_end:
//! ```
//!
//! The body is the body of a loop without a hash search: it reads the rowid
//! and the columns of `t` from the cursors of the other access. After the
//! build, HashRowCursors makes these cursors read the entry that a search of
//! the hash table found, and the advance of the other access finds no row.
//! Thus a row of the other access runs the instructions that it runs without
//! a hash search, and no more. A search with the other access runs one
//! instruction more (IfPos), and HashSearchDecide runs one time for some
//! tens of searches ([crate::vdbe::insn::HashSearchBuildRule]).
//!
//! The build runs at most one time: after it, `use_hash` is 1, or
//! `countdown` does not come down to 0 again.
//!
//! When the other access is a search of the rowid, and the rowid is a key of
//! the hash table, each search gives one row at most. Then the loop has no
//! code after `next`.

use super::*;
use crate::translate::expr_context::ExprContext;
use crate::translate::plan::HashSearch;
use crate::vdbe::insn::{HashRowColumn, HashRowCursorsData, HashSearchDecideData};
use compact_str::CompactString;

/// The registers that keep the state of a hash search from one search to
/// the next.
#[derive(Debug, Clone, Copy)]
pub(in crate::translate) struct HashSearchRegisters {
    /// The register that is 1 while the statement reads the table from the
    /// hash table, and 0 before the build and after a build that was larger
    /// than the memory budget.
    use_hash: usize,
    /// The register that counts down the searches to the next
    /// HashSearchDecide.
    countdown: usize,
    /// The register with the number of searches with the other access.
    searches: usize,
}

impl HashSearchRegisters {
    fn all(self) -> [usize; 3] {
        [self.use_hash, self.countdown, self.searches]
    }
}

/// What the close of the loop of a table with a hash search needs from the
/// open of the loop.
#[derive(Debug, Clone, Copy)]
pub(in crate::translate) struct HashSearchMetadata {
    hash_table_id: usize,
    registers: HashSearchRegisters,
    /// The register that gets the rowid of each entry that a search finds.
    rowid_reg: usize,
    /// The first check of a row that the hash table gave.
    hash_row: BranchOffset,
    /// The read of the next row of the hash table.
    hash_next: BranchOffset,
    /// The first check of a row that the other access gave.
    other_row: BranchOffset,
    /// Each search gives one row at most, with the other access and with the
    /// hash table. Then `hash_next` is the end of the loop.
    one_row_at_most: bool,
}

/// Emit the start values of the state of the hash search of a table, before
/// the loops of the plan of the table.
///
/// The program runs this code one time. A plan in a subquery runs its loops
/// one time for each row of the outer query, and the hash table and its
/// state stay from one run to the next. The first search runs
/// HashSearchDecide, which sets the count of the searches to its next run.
pub(super) fn init_hash_search(program: &mut ProgramBuilder) -> HashSearchRegisters {
    let registers = HashSearchRegisters {
        use_hash: program.alloc_register(),
        countdown: program.alloc_register(),
        searches: program.alloc_register(),
    };
    let after = program.allocate_label();
    program.emit_insn(Insn::Once {
        target_pc_when_reentered: after,
    });
    for reg in registers.all() {
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: reg,
        });
    }
    program.preassign_label_to_next_insn(after);
    registers
}

/// Emit the start of the loop of `table`, which has `hash_search`: the start
/// of the other access, the build of the hash table, and the search for the
/// current row of the tables before.
///
/// The read of a row continues at the conditions of the loop, which the
/// caller emits.
#[expect(clippy::too_many_arguments)]
pub(super) fn open_hash_search_loop(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    table_references: &TableReferences,
    predicates: &[WhereTerm],
    table: &JoinedTable,
    hash_search: &HashSearch,
    joined_table_index: usize,
    cursors: TableReadCursors,
    labels: LoopLabels,
) -> Result<()> {
    let btree = table
        .btree()
        .expect("the optimizer selects a hash search only for a B-tree table");
    let hash_table_id = program.hash_join_table_id(table.internal_id);
    // The build reads each row of the table. The other access of the table
    // can read an index only, so the build has a cursor of its own.
    let build_cursor_id = program.alloc_cursor_id_keyed_if_not_exists(
        CursorKey::hash_build(table.internal_id),
        CursorType::BTreeTable(btree.clone()),
    );
    let context = ExprContext::new(Some(table_references), &t_ctx.resolver);
    let key_uses = hash_search
        .keys
        .iter()
        .map(|key| key.hash_use(predicates, &context))
        .collect::<Result<Vec<_>>>()?;
    let num_keys = key_uses.len();
    let key_count = std::num::NonZeroUsize::new(num_keys)
        .expect("the optimizer selects a hash search only with a key");
    let mut key_affinities = CompactString::default();
    for key_use in &key_uses {
        key_affinities.push(key_use.affinity.aff_mask());
    }
    let registers = t_ctx.meta_hash_search_registers[joined_table_index]
        .expect("the setup of the loops gives a hash search its registers");
    let HashSearchRegisters {
        use_hash: use_hash_reg,
        countdown: countdown_reg,
        searches: searches_reg,
    } = registers;
    let rowid_reg = program.alloc_register();

    let probe = program.allocate_label();
    let other = program.allocate_label();
    program.emit_insn(Insn::IfPos {
        reg: countdown_reg,
        target_pc: other,
        decrement_by: 1,
    });
    program.emit_insn(Insn::HashSearchDecide {
        data: Box::new(HashSearchDecideData {
            use_hash_reg,
            countdown_reg,
            searches_reg,
            cursors: cursors
                .table_cursor_id
                .into_iter()
                .chain(cursors.index_cursor_id)
                .collect(),
            rule: hash_search.build_rule,
            pc_if_hash: probe,
            pc_if_other: other,
        }),
    });

    // The build. The hash table has each row of the table that passes the
    // terms of the build, so it does not depend on the rows of the tables
    // before. The payload of an entry is one record with the layout of a
    // record of the table: the used columns at their positions, and NULL for
    // each other column. Thus a read of a column of the table cursor finds
    // the column at the same position in the entry.
    let build_row = program.allocate_label();
    let build_next = program.allocate_label();
    let build_end = program.allocate_label();
    let too_large = program.allocate_label();
    let stored_columns = btree
        .columns()
        .iter()
        .filter(|column| !column.is_virtual_generated())
        .count();
    let record_start_reg = program.alloc_registers(stored_columns);
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::Null {
        dest: record_start_reg,
        dest_end: Some(record_start_reg + stored_columns - 1),
    });
    program.emit_insn(Insn::OpenRead {
        cursor_id: build_cursor_id,
        root_page: btree.root_page,
        db: table.namespace.database_id,
    });
    program.emit_insn(Insn::Rewind {
        cursor_id: build_cursor_id,
        pc_if_empty: build_end,
    });
    program.set_table_cursor_override(table.internal_id, build_cursor_id);
    program.preassign_label_to_next_insn(build_row);
    super::conditions::emit_where_terms(
        program,
        table_references,
        hash_search
            .prefilter
            .iter()
            .map(|position| &predicates[*position]),
        build_next,
        || true,
        &t_ctx.resolver,
    )?;
    let build_key_reg = program.alloc_registers(num_keys);
    for (position, key_use) in key_uses.iter().enumerate() {
        translate_expr(
            program,
            Some(table_references),
            &key_use.build_key,
            build_key_reg + position,
            &t_ctx.resolver,
        )?;
    }
    program.emit_insn(Insn::Affinity {
        start_reg: build_key_reg,
        count: key_count,
        affinities: key_affinities.clone(),
    });
    for column in table.col_used_mask.iter() {
        // A record of the table has NULL for the rowid alias. The rowid of
        // an entry is apart from its record.
        if btree.columns()[column].is_rowid_alias() {
            continue;
        }
        program.emit_column_or_rowid(
            build_cursor_id,
            column,
            record_start_reg + btree.logical_to_physical_column(column),
        );
    }
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(record_start_reg),
        count: to_u32(stored_columns),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::HashBuild {
        data: Box::new(HashBuildData {
            cursor_id: build_cursor_id,
            key_start_reg: build_key_reg,
            num_keys,
            hash_table_id,
            mem_budget: hash_search.mem_budget,
            collations: key_uses
                .iter()
                .map(|key_use| key_use.collation.clone())
                .collect(),
            payload_start_reg: Some(record_reg),
            num_payload: 1,
            track_matched: false,
            pc_if_over_budget: Some(too_large),
        }),
    });
    program.preassign_label_to_next_insn(build_next);
    program.emit_insn(Insn::Next {
        cursor_id: build_cursor_id,
        pc_if_next: build_row,
        fullscan: false,
        is_index: false,
    });
    program.clear_table_cursor_override(table.internal_id);
    program.preassign_label_to_next_insn(build_end);
    program.emit_insn(Insn::HashBuildFinalize { hash_table_id });
    program.emit_insn(Insn::HashRowCursors {
        data: Box::new(HashRowCursorsData {
            hash_table_id,
            cursors: hash_row_cursors(table, cursors),
        }),
    });
    program.emit_insn(Insn::Integer {
        value: 1,
        dest: use_hash_reg,
    });

    // A search of the rowid gives one row at most. A search of the hash
    // table does too when the rowid is one of its keys, because the entries
    // have different rowids. Then the loop reads no next row, and a row of
    // the other access runs one instruction less.
    let one_row_at_most = matches!(table.op, Operation::Search(Search::RowidEq { .. }))
        && hash_search.keys.iter().any(|key| {
            let build_key = key.get_build_expr(predicates);
            matches!(build_key, Expr::RowId { table: id, .. } if *id == table.internal_id)
                || matches!(
                    build_key,
                    Expr::Column { table: id, is_rowid_alias: true, .. } if *id == table.internal_id
                )
        });
    let hash_row = program.allocate_label();
    let hash_next = if one_row_at_most {
        labels.loop_end
    } else {
        program.allocate_label()
    };
    let other_row = program.allocate_label();
    let body = program.allocate_label();

    // The search of the hash table.
    program.preassign_label_to_next_insn(probe);
    let probe_key_reg = program.alloc_registers(num_keys);
    for (position, key_use) in key_uses.iter().enumerate() {
        translate_expr(
            program,
            Some(table_references),
            &key_use.probe_key,
            probe_key_reg + position,
            &t_ctx.resolver,
        )?;
    }
    program.emit_insn(Insn::Affinity {
        start_reg: probe_key_reg,
        count: key_count,
        affinities: key_affinities,
    });
    program.emit_insn(Insn::HashProbe {
        hash_table_id: to_u32(hash_table_id),
        key_start_reg: to_u32(probe_key_reg),
        num_keys: to_u32(num_keys),
        dest_reg: to_u32(rowid_reg),
        target_pc: labels.loop_end,
        deferred_target_pc: labels.loop_end,
        // The cursors of the table read the entry.
        payload_dest_reg: None,
        num_payload: 0,
        // The hash table does not spill, so no search waits for a partition.
        probe_rowid_reg: None,
    });
    // The body does not test the terms that the other access makes true, so
    // a row of the hash table passes them here. Equal keys do not prove each
    // key term ([HashUse::exact]), so such a term is one of them.
    program.preassign_label_to_next_insn(hash_row);
    super::conditions::emit_where_terms(
        program,
        table_references,
        hash_search
            .keys
            .iter()
            .zip(&key_uses)
            .filter(|(_, key_use)| !key_use.exact)
            .map(|(key, _)| key.where_clause_idx)
            .chain(hash_search.hash_checks.iter().copied())
            .map(|position| &predicates[position]),
        hash_next,
        || true,
        &t_ctx.resolver,
    )?;
    program.emit_insn(Insn::Goto { target_pc: body });

    // The hash table does not fit its memory budget. The statement reads the
    // table with its other access from here on: the count of the searches to
    // the next HashSearchDecide does not come down to 0 again.
    program.preassign_label_to_next_insn(too_large);
    program.emit_insn(Insn::HashClose { hash_table_id });
    program.emit_insn(Insn::Integer {
        value: i64::MAX,
        dest: countdown_reg,
    });

    // The other access. The body does not test the terms that the hash table
    // makes true, so a row of the other access passes them here. This code
    // comes last, so that such a row goes on to the body with no jump.
    program.preassign_label_to_next_insn(other);
    emit_table_read_start(
        program,
        t_ctx,
        table_references,
        table,
        &table.op,
        joined_table_index,
        cursors,
        LoopLabels {
            loop_start: other_row,
            loop_end: labels.loop_end,
            next: labels.next,
        },
    )?;
    super::conditions::emit_where_terms(
        program,
        table_references,
        hash_search
            .other_checks
            .iter()
            .map(|position| &predicates[*position]),
        labels.next,
        || true,
        &t_ctx.resolver,
    )?;
    program.preassign_label_to_next_insn(body);
    program.preassign_label_to_next_insn(labels.loop_start);

    t_ctx.meta_hash_searches[joined_table_index] = Some(HashSearchMetadata {
        hash_table_id,
        registers,
        rowid_reg,
        hash_row,
        hash_next,
        other_row,
        one_row_at_most,
    });
    Ok(())
}

/// Emit the end of the loop of `table`, which [open_hash_search_loop]
/// started: the read of the next row of the other access or of the hash
/// table. The caller puts the labels `next` and `loop_end` of the loop
/// before and after this code.
pub(super) fn close_hash_search_loop(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    table: &JoinedTable,
    table_index: usize,
    cursors: TableReadCursors,
    loop_end: BranchOffset,
) {
    let HashSearchMetadata {
        hash_table_id,
        registers,
        rowid_reg,
        hash_row,
        hash_next,
        other_row,
        one_row_at_most,
    } = t_ctx.meta_hash_searches[table_index]
        .expect("the open of a loop with a hash search keeps its metadata");
    if one_row_at_most {
        return;
    }
    let use_hash_reg = registers.use_hash;
    // The advance of the other access comes first, so that a row of the other
    // access runs no more instructions than in a loop without a hash search.
    // It finds no row when its cursor reads the hash table.
    emit_table_read_advance(
        program,
        t_ctx,
        table,
        &table.op,
        table_index,
        cursors,
        other_row,
    );
    program.emit_insn(Insn::IfNot {
        reg: use_hash_reg,
        target_pc: loop_end,
        jump_if_null: true,
    });
    program.preassign_label_to_next_insn(hash_next);
    program.emit_insn(Insn::HashNext {
        hash_table_id,
        dest_reg: rowid_reg,
        target_pc: loop_end,
        payload_dest_reg: None,
        num_payload: 0,
    });
    program.emit_insn(Insn::Goto {
        target_pc: hash_row,
    });
}

/// Emit the end of the hash search of a table, after the loops of the
/// statement: the hash table goes away, and the cursors of the table read
/// their B-trees again. The registers get their start values, so that the
/// loop starts with the other access if the statement runs it again.
pub(super) fn end_hash_search(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx,
    table_index: usize,
) {
    let HashSearchMetadata {
        hash_table_id,
        registers,
        ..
    } = t_ctx.meta_hash_searches[table_index]
        .expect("the open of a loop with a hash search keeps its metadata");
    program.emit_insn(Insn::HashClose { hash_table_id });
    for reg in registers.all() {
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: reg,
        });
    }
}

/// The cursors of the other access of `table`, each with the place of its
/// columns in an entry of the hash table.
///
/// The table cursor has the layout of the record of an entry. A column of
/// the index cursor is a column of the table, or the rowid.
fn hash_row_cursors(
    table: &JoinedTable,
    cursors: TableReadCursors,
) -> Vec<(CursorID, Option<Arc<[HashRowColumn]>>)> {
    let btree = table
        .btree()
        .expect("the optimizer selects a hash search only for a B-tree table");
    let mut result = Vec::new();
    if let Some(table_cursor_id) = cursors.table_cursor_id {
        result.push((table_cursor_id, None));
    }
    if let (Some(index_cursor_id), Some(index)) = (cursors.index_cursor_id, table.op.index()) {
        let columns = index
            .columns
            .iter()
            .map(|column| {
                if btree.columns()[column.pos_in_table].is_rowid_alias() {
                    HashRowColumn::Rowid
                } else {
                    HashRowColumn::Record(to_u32(
                        btree.logical_to_physical_column(column.pos_in_table),
                    ))
                }
            })
            // The rowid comes after the columns of an index.
            .chain(std::iter::once(HashRowColumn::Rowid))
            .collect();
        result.push((index_cursor_id, Some(columns)));
    }
    result
}
