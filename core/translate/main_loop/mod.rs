use crate::ast::{Expr, SortOrder, SubqueryType, TableInternalId};

use super::{
    aggregation::{emit_aggregate_step, AggArgumentSource, BareColumnRowCheck},
    emitter::{
        InSeekMetadata, MaterializedBuildInputMode, MaterializedColumnRef, OperationMode, Resolver,
        TranslateCtx, UpdateRowSource,
    },
    expr::{
        emit_stored_column, expr_references_subquery_id, translate_condition_expr, translate_expr,
        translate_expr_no_constant_opt, walk_expr, walk_expr_mut, ConditionMetadata,
        NoConstantOptReason, WalkControl,
    },
    group_by::{group_by_agg_phase, GroupByMetadata, GroupByRowSource},
    optimizer::Optimizable,
    order_by::sorter_insert,
    plan::{
        Aggregate, DistinctCtx, Distinctness, EvalAt, HashJoinOp, HashJoinType, InSeekSource,
        IterationDirection, JoinOrderMember, JoinedTable, MultiIndexBranchAccess, MultiIndexScanOp,
        NonFromClauseSubquery, Operation, QueryDestination, Scan, Search, SeekDef, SeekKey,
        SeekKeyComponent, SelectPlan, SetOperation, SubqueryEvalPhase, SubqueryState,
        TableReferences, UnmatchedRightRowsPlan, WhereTerm,
    },
};
use crate::{
    emit_explain,
    schema::{Index, IndexColumn, Table},
    translate::{
        collate::CollationSeq,
        emitter::{prepare_cdc_if_necessary, HashCtx},
        planner::{expr_reads_an_outer_query, table_mask_from_expr, TableMask},
        result_row::emit_select_result,
    },
    turso_assert, turso_assert_eq,
    types::SeekOp,
    vdbe::{
        affinity::{self, Affinity},
        builder::{CursorKey, CursorType, HashBuildSignature, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, HashBuildData, IdxInsertFlags, Insn},
        BranchOffset, CursorID,
    },
    Result,
};
use std::{borrow::Cow, collections::HashSet, ops::Range, sync::Arc};
use turso_macros::turso_assert_some;

mod body;
mod close;
mod conditions;
mod hash;
mod in_seek;
mod init;
mod multi_index;
mod open;
mod seek;

use body::emit_unmatched_row_conditions_and_loop;
pub(crate) use body::LoopBodyEmitter;
pub(super) use close::emit_null_rows;
pub(crate) use close::CloseLoop;
use close::{emit_autoindex, AutoIndexResult};
use in_seek::{
    emit_in_seek_end, emit_in_seek_key, emit_in_seek_start, emit_in_values_loop_start,
    open_in_seek_source_cursor,
};
pub(crate) use init::{init_distinct, InitLoop};
use multi_index::emit_multi_index_scan_loop;
pub(crate) use open::OpenLoop;
use seek::{InValuesSkip, SeekEmitter};

#[derive(Debug)]
pub(super) struct LeftJoinMetadata {
    reg_match_flag: usize,
    label_match_flag_set_true: BranchOffset,
    label_match_flag_check_value: BranchOffset,
}

#[derive(Debug, Clone)]
/// State shared by the main join loop and the unmatched-right-row pass.
pub(super) struct RightJoinMetadata {
    /// Ephemeral index that stores the key of each matched right-side row.
    matched_rows_cursor_id: CursorID,
    /// First register of the current right-side row's key.
    key_start_reg: usize,
    /// Primary key column positions of a WITHOUT ROWID right table. The key
    /// is these columns, or the rowid when this is `None`.
    primary_key_columns: Option<Vec<usize>>,
    /// Return-address register for the shared result-row subroutine.
    return_reg: usize,
    /// Entry label for the result-row subroutine.
    body_label: BranchOffset,
    /// Label that returns from the result-row subroutine to the main loop.
    return_label: BranchOffset,
}

impl RightJoinMetadata {
    fn key_len(&self) -> usize {
        self.primary_key_columns.as_ref().map_or(1, Vec::len)
    }
}

#[derive(Debug)]
pub(super) struct SemiAntiJoinMetadata {
    label_body: BranchOffset,
    label_next_outer: BranchOffset,
    outer_table_idx: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct LoopLabels {
    loop_start: BranchOffset,
    pub next: BranchOffset,
    loop_end: BranchOffset,
}

impl LoopLabels {
    pub fn new(program: &mut ProgramBuilder) -> Self {
        Self {
            loop_start: program.allocate_label(),
            next: program.allocate_label(),
            loop_end: program.allocate_label(),
        }
    }
}

/// The table whose next row a semi-join or an anti-join continues with. The
/// semi-joins and anti-joins before it have no rows of their own, except a hash
/// anti-join: it gives the rows without a match to the later loops in a
/// subroutine, and its next row comes after the return.
fn find_non_semi_anti_ancestor(
    join_order: &[JoinOrderMember],
    tables: &[JoinedTable],
    join_idx: usize,
) -> usize {
    assert!(join_idx > 0, "semi/anti-join cannot be the first table");
    let mut idx = join_idx - 1;
    while idx > 0 {
        let prev = &tables[join_order[idx].original_idx];
        if prev.op.is_hash_anti_join()
            || !prev
                .join_info
                .as_ref()
                .is_some_and(|ji| ji.is_semi_or_anti())
        {
            break;
        }
        idx -= 1;
    }
    join_order[idx].original_idx
}
