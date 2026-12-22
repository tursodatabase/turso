use crate::alloc::{TursoIteratorExt, TursoTryWithCapacityExt, TursoVecExt};
use crate::ast::{CompoundOperator, Expr, SortOrder};
use crate::dialect::{KeyRequirement, LimitOffsetEvaluation};
use crate::schema::ident::Ident;
use crate::schema::{Index, IndexColumn, PseudoCursorType};
use crate::sync::Arc;
use crate::translate::collate::{
    check_compound_column_types, compound_column_collation, dialect_key_collation, CollationSeq,
};
use crate::translate::emitter::{
    emit_limit_counter, emit_offset_counter, emit_typed_counters,
    select::{emit_materialized_build_inputs, emit_query},
    LimitCtx, Resolver, TranslateCtx,
};
use crate::translate::eqp::{EqpCompoundOp, EqpDetail, EqpSortMethod};
use crate::translate::order_by::sorter_insert;
use crate::translate::plan::{
    CompoundOrderByKey, EvalAt, Plan, QueryDestination, ResultSetColumn, SelectPlan, SubqueryOrigin,
};
use crate::translate::result_row::{emit_columns_to_destination, emit_offset};
use crate::translate::subquery::emit_non_from_clause_subqueries_for_eval_at;
use crate::vdbe::builder::{CursorType, ProgramBuilder};
use crate::vdbe::insn::{Insn, SorterOpenData};
use crate::vdbe::{BranchOffset, CursorID};
use crate::{emit_explain, turso_assert, LimboError};
use tracing::instrument;

use tracing::Level;

/// Emits bytecode for a compound SELECT statement (UNION, INTERSECT, EXCEPT, UNION ALL).
/// Returns the result column start register when in coroutine mode (for CTE subqueries),
/// or None for top-level queries.
///
/// This function is on the stack one time for each level of nested compound
/// subqueries. The work before and after the emission of the SELECTs is in
/// functions that are not inlined, so that their values are not in this frame
/// while the SELECTs are emitted.
#[instrument(skip_all, level = Level::DEBUG)]
pub(super) fn emit_program_for_compound_select(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: &mut Plan,
) -> crate::Result<Option<usize>> {
    let emission = prepare_compound_select(program, resolver, plan)?;
    let Plan::CompoundSelect {
        left, right_most, ..
    } = plan
    else {
        unreachable!()
    };

    program.with_scoped_result_cols_start(|program| {
        emit_compound_select(
            program,
            left,
            right_most,
            &emission.right_most_ctx.resolver,
            &emission.collations,
            emission.compound_limit.as_ref(),
            emission.reg_result_cols_start,
        )
    })?;
    finish_compound_select(program, plan, emission)
}

/// The values that [emit_program_for_compound_select] makes before it emits
/// the SELECTs of a compound query, and reads after them.
struct CompoundSelectEmission<'a> {
    order_by: Option<Vec<CompoundOrderByKey>>,
    right_most_ctx: Box<TranslateCtx<'a>>,
    /// The LIMIT and OFFSET that the SELECTs apply, if the compound query has
    /// no ORDER BY.
    compound_limit: Option<CompoundLimit>,
    /// The destination of the compound query. With ORDER BY, the SELECTs
    /// write to a collection index, and the sorted rows go to this
    /// destination.
    real_query_destination: QueryDestination,
    num_result_cols: usize,
    collations: Vec<CollationSeq>,
    collection_cursor: Option<CursorID>,
    collection_index: Option<Arc<Index>>,
    reg_result_cols_start: Option<usize>,
    leftmost_result_columns: Vec<ResultSetColumn>,
}

/// Prepares the emission of the SELECTs of a compound query: the LIMIT and
/// OFFSET counters, the destination of the SELECTs, and the result registers.
#[inline(never)]
fn prepare_compound_select<'a>(
    program: &mut ProgramBuilder,
    resolver: &Resolver<'a>,
    plan: &mut Plan,
) -> crate::Result<Box<CompoundSelectEmission<'a>>> {
    let Plan::CompoundSelect {
        left,
        right_most,
        limit,
        offset,
        order_by,
    } = plan
    else {
        crate::bail_parse_error!("expected compound select plan");
    };
    let has_order_by = order_by.is_some();
    let order_by_owned = order_by.clone();
    let right_most_ctx = TranslateCtx::new_boxed(
        program,
        resolver.fork_with_expr_cache(),
        right_most.table_references.joined_tables().len(),
        false,
    );

    emit_non_from_clause_subqueries_for_eval_at(
        program,
        &right_most_ctx.resolver,
        &mut right_most.non_from_clause_subqueries,
        &[],
        None,
        EvalAt::BeforeLoop,
        |subquery| matches!(subquery.origin, SubqueryOrigin::SelectLimitOffset),
    )?;

    // The terms share the counters of the LIMIT and OFFSET, because the LIMIT and OFFSET
    // apply to the entire compound select, not just a single term. With ORDER BY, they
    // apply to the sorted rows instead.
    turso_assert!(
        limit.is_some() || offset.is_none(),
        "a compound SELECT has an OFFSET without a LIMIT"
    );
    let compound_limit = match limit {
        Some(limit) if !has_order_by => Some(CompoundLimit::emit_counters(
            program,
            limit.clone(),
            offset.clone(),
            &right_most.query_destination,
            &right_most_ctx.resolver,
        )?),
        _ => None,
    };

    let real_query_destination = right_most.query_destination.clone();
    let num_result_cols = right_most.result_columns.len();
    // Only ORDER BY and the operators that remove rows compare the rows of the
    // SELECTs. A compound of UNION ALL alone needs no collation, so like SQLite
    // it can read a column whose collation the connection has not registered.
    let compares_rows = has_order_by
        || left
            .iter()
            .any(|(_, operator)| !matches!(operator, CompoundOperator::UnionAll));
    // Typed columns use dialect types. Without a typer, SQLite's rules apply.
    let collations = match crate::translate::plan::result_value_types(&right_most.result_columns) {
        Some(types) => typed_compound_keys(left, &types, order_by_owned.as_deref(), resolver)?,
        None => {
            resolver
                .typing
                .assert_no_untyped_result_columns(&right_most.result_columns);
            if compares_rows {
                compound_collations(left, right_most, resolver)?
            } else {
                check_compound_types(left, right_most, resolver)?;
                Vec::new()
            }
        }
    };

    // When ORDER BY is present, redirect compound output to a collection index,
    // then sort and emit to the real destination afterwards.
    let (query_destination, collection_cursor, collection_index) = if has_order_by {
        let (cursor_id, index) = create_collection_index(program, right_most, &collations)?;
        let dest = QueryDestination::EphemeralIndex {
            cursor_id,
            index: index.clone(),
            affinity_str: None,
            is_delete: false,
        };
        (dest, Some(cursor_id), Some(index))
    } else {
        (real_query_destination.clone(), None, None)
    };

    // Allocate registers for result columns when we need to hold values before emitting.
    let reg_result_cols_start = match &query_destination {
        QueryDestination::CoroutineYield { .. }
        | QueryDestination::EphemeralTable { .. }
        | QueryDestination::RecursiveCteQueue { .. }
        | QueryDestination::EphemeralIndex { .. } => Some(program.alloc_registers(num_result_cols)),
        QueryDestination::ResultRows
        | QueryDestination::ExistsSubqueryResult { .. }
        | QueryDestination::RowValueSubqueryResult { .. }
        | QueryDestination::ArraySubqueryResult { .. } => None,
        other => {
            return Err(LimboError::InternalError(format!(
                "Unexpected query destination: {other:?} for compound select"
            )));
        }
    };

    emit_explain!(program, true, EqpDetail::Compound);

    // The compound query's result columns are the leftmost subselect's result columns
    // (per SQLite semantics). Save them so we can install them on `program` after
    // `emit_compound_select` finishes — emission of nested subqueries (e.g. IN-subqueries)
    // calls `emit_program_for_select`, which clobbers `program.result_columns`.
    let leftmost_result_columns = left[0].0.result_columns.clone();

    // These must also be set because we make the decision to start a transaction based on whether
    // any tables are actually touched by the query. Previously this only used the rightmost subselect's
    // table references, but that breaks down with e.g. "SELECT * FROM t UNION VALUES(1)" where VALUES(1)
    // does not have any table references and we would erroneously not start a transaction.
    for (plan, _) in left.iter() {
        program
            .table_references
            .extend(plan.table_references.clone());
    }
    program
        .table_references
        .extend(right_most.table_references.clone());

    // When ORDER BY is present, update all subselect destinations in the Plan
    // to write to the collection index instead of ResultRows.
    if has_order_by {
        set_select_plan_destination(plan, &query_destination);
    }
    Ok(Box::new(CompoundSelectEmission {
        order_by: order_by_owned,
        right_most_ctx,
        compound_limit,
        real_query_destination,
        num_result_cols,
        collations,
        collection_cursor,
        collection_index,
        reg_result_cols_start,
        leftmost_result_columns,
    }))
}

/// Sorts the rows of a compound query that has ORDER BY, and sets the result
/// columns of the program, after the SELECTs of the query are emitted.
#[inline(never)]
fn finish_compound_select(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    emission: Box<CompoundSelectEmission>,
) -> crate::Result<Option<usize>> {
    let CompoundSelectEmission {
        order_by: order_by_owned,
        right_most_ctx,
        real_query_destination,
        num_result_cols,
        collection_cursor,
        collection_index,
        reg_result_cols_start,
        leftmost_result_columns,
        ..
    } = *emission;
    let Plan::CompoundSelect {
        left,
        right_most,
        limit,
        offset,
        ..
    } = plan
    else {
        unreachable!()
    };
    program.pop_current_parent_explain();

    // Install the compound query's result columns. Emission of nested subqueries above may
    // have overwritten `program.result_columns` (each `emit_program_for_select` call sets
    // it to the inner plan's result columns). Restore to the leftmost subselect's columns
    // so `column_count`/column metadata reflect the compound query, and so that the
    // ORDER BY emitter below sees the correct columns.
    program.result_columns = leftmost_result_columns;
    if matches!(real_query_destination, QueryDestination::ResultRows) {
        program.result_column_branches = left
            .iter()
            .map(|(branch, _)| branch)
            .chain(std::iter::once(&**right_most))
            .map(|branch| branch.result_columns.clone())
            .collect();
    }

    // When ORDER BY is present, sort the collected results and emit to the real destination.
    if let (Some(order_by), Some(collection_cursor_id), Some(collection_idx)) =
        (order_by_owned, collection_cursor, collection_index)
    {
        let result_reg = emit_compound_order_by(
            program,
            &order_by,
            collection_cursor_id,
            &collection_idx,
            num_result_cols,
            limit.clone(),
            offset.clone(),
            &real_query_destination,
            &right_most_ctx,
        )?;
        program.reg_result_cols_start = result_reg;
    } else {
        program.reg_result_cols_start = reg_result_cols_start;
    }

    // Emission redirects subplan destinations to internal collection/dedupe
    // indexes. The compound plan's externally visible destination is
    // right_most's, and callers read it after emission (e.g. the scan opener
    // locating a coroutine's yield register), so put the real one back.
    right_most.query_destination = real_query_destination;

    Ok(program.reg_result_cols_start)
}

/// What a compound operator emits after the term on its right.
enum CompoundArmRows {
    /// UNION ALL: the right term writes its rows to the destination of the operator.
    UnionAll,
    /// UNION or EXCEPT: both terms write to the index of `cursor_id`. `destination` is
    /// where the rows of the index go afterwards, or None when the index is the
    /// destination of the operator itself.
    Dedupe {
        cursor_id: usize,
        index: Arc<Index>,
        destination: Option<QueryDestination>,
    },
    /// INTERSECT: the left terms write to the index of `left_cursor_id`, the right term
    /// to the index of `right_cursor_id`, and the rows found in both go to `destination`.
    Intersect {
        left_cursor_id: usize,
        left_index: Arc<Index>,
        right_cursor_id: usize,
        destination: QueryDestination,
    },
}

/// A compound operator whose right term is emitted after all the terms on its left.
struct CompoundArm<'a> {
    op: EqpCompoundOp,
    /// The label after the bytecode of the operator.
    end_label: BranchOffset,
    /// The LIMIT and OFFSET that apply to the rows of the operator.
    limit: Option<&'a CompoundLimit>,
    rows: CompoundArmRows,
}

// Emits bytecode for a compound SELECT statement. The first term is emitted first, and it can
// read a subquery that is itself a compound SELECT. A recursion with one call per term would emit
// that subquery below one stack frame per term of this compound, so the depth of the stack would
// be the sum of the term counts of the nested compounds. Thus a first loop sets the destinations
// of the operators from the last to the first, the first term is emitted, and a second loop emits
// the right term of each operator from the first to the last.
fn emit_compound_select(
    program: &mut ProgramBuilder,
    left: &mut [(SelectPlan, CompoundOperator)],
    right_most: &mut SelectPlan,
    resolver: &Resolver,
    collations: &[CollationSeq],
    mut limit: Option<&CompoundLimit>,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<()> {
    let arms = prepare_compound_arms(program, left, right_most, collations, &mut limit)?;

    let first_term_end = program.allocate_label();
    if let Some(limit) = limit {
        limit.emit_jump_if_reached(program, first_term_end, false);
    }
    let first_term = match left.first_mut() {
        Some((first_term, _)) => first_term,
        None => &mut *right_most,
    };
    emit_compound_term(
        program,
        first_term,
        EqpCompoundOp::LeftMost,
        resolver,
        limit,
        reg_result_cols_start,
    )?;
    program.preassign_label_to_next_insn(first_term_end);

    emit_compound_right_terms(
        program,
        left,
        right_most,
        arms,
        resolver,
        reg_result_cols_start,
    )?;

    Ok(())
}

/// Sets the destinations of the operators of a compound SELECT, from the last
/// to the first, and makes the arm of each operator.
///
/// [emit_compound_select] is on the stack one time for each level of nested
/// compound SELECTs. This function is not inlined, so that its values are not
/// in that frame while the first term is emitted.
#[inline(never)]
fn prepare_compound_arms<'a>(
    program: &mut ProgramBuilder,
    left: &mut [(SelectPlan, CompoundOperator)],
    right_most: &mut SelectPlan,
    collations: &[CollationSeq],
    limit: &mut Option<&'a CompoundLimit>,
) -> crate::Result<crate::alloc::Vec<CompoundArm<'a>>> {
    let mut arms = crate::alloc::Vec::try_with_capacity_ext(left.len())?;
    for term_idx in (1..=left.len()).rev() {
        let end_label = program.allocate_label();
        if let Some(limit) = *limit {
            limit.emit_jump_if_reached(program, end_label, false);
        }
        let (terms_before, terms_after) = left.split_at_mut(term_idx);
        let (plan, operator) = &mut terms_before[term_idx - 1];
        let right = match terms_after.first_mut() {
            Some((right, _)) => right,
            None => &mut *right_most,
        };
        let (op, rows) = match operator {
            CompoundOperator::UnionAll => {
                if matches!(
                    right.query_destination,
                    QueryDestination::EphemeralIndex { .. }
                        | QueryDestination::CoroutineYield { .. }
                        | QueryDestination::EphemeralTable { .. }
                        | QueryDestination::RecursiveCteQueue { .. }
                ) {
                    plan.query_destination = right.query_destination.clone();
                }
                (EqpCompoundOp::UnionAll, CompoundArmRows::UnionAll)
            }
            CompoundOperator::Union => {
                let union_destination = right.query_destination.clone();
                let affinity_str = match &union_destination {
                    QueryDestination::EphemeralIndex { affinity_str, .. } => affinity_str.clone(),
                    _ => None,
                };
                let reused_index =
                    destination_index_for_dedupe(&union_destination, collations, limit.is_some());
                let new_dedupe_index = reused_index.is_none();
                let (cursor_id, index) = match reused_index {
                    Some(index) => index,
                    None => create_dedupe_index(program, right, collations)?,
                };
                for term in [&mut *plan, &mut *right] {
                    term.query_destination = QueryDestination::EphemeralIndex {
                        cursor_id,
                        index: index.clone(),
                        affinity_str: affinity_str.clone(),
                        is_delete: false,
                    };
                }
                let rows = CompoundArmRows::Dedupe {
                    cursor_id,
                    index,
                    destination: new_dedupe_index.then_some(union_destination),
                };
                (EqpCompoundOp::Union, rows)
            }
            CompoundOperator::Intersect => {
                // For nested compound selects (e.g., A INTERSECT B UNION C), the outer UNION
                // sets right.query_destination to its dedupe_index. We need to capture
                // this BEFORE we overwrite it with our own indexes for the intersection.
                let intersect_destination = right.query_destination.clone();

                let (left_cursor_id, left_index) = create_dedupe_index(program, right, collations)?;
                plan.query_destination = QueryDestination::EphemeralIndex {
                    cursor_id: left_cursor_id,
                    index: left_index.clone(),
                    affinity_str: None,
                    is_delete: false,
                };

                let (right_cursor_id, right_index) =
                    create_dedupe_index(program, right, collations)?;
                right.query_destination = QueryDestination::EphemeralIndex {
                    cursor_id: right_cursor_id,
                    index: right_index,
                    affinity_str: None,
                    is_delete: false,
                };
                let rows = CompoundArmRows::Intersect {
                    left_cursor_id,
                    left_index,
                    right_cursor_id,
                    destination: intersect_destination,
                };
                (EqpCompoundOp::Intersect, rows)
            }
            CompoundOperator::Except => {
                let except_destination = right.query_destination.clone();
                let reused_index =
                    destination_index_for_dedupe(&except_destination, collations, limit.is_some());
                let new_index = reused_index.is_none();
                let (cursor_id, index) = match reused_index {
                    Some(index) => index,
                    None => create_dedupe_index(program, right, collations)?,
                };
                plan.query_destination = QueryDestination::EphemeralIndex {
                    cursor_id,
                    index: index.clone(),
                    affinity_str: None,
                    is_delete: false,
                };
                right.query_destination = QueryDestination::EphemeralIndex {
                    cursor_id,
                    index: index.clone(),
                    affinity_str: None,
                    is_delete: true,
                };
                let rows = CompoundArmRows::Dedupe {
                    cursor_id,
                    index,
                    destination: new_index.then_some(except_destination),
                };
                (EqpCompoundOp::Except, rows)
            }
        };
        arms.try_push(CompoundArm {
            op,
            end_label,
            limit: *limit,
            rows,
        })?;
        // Only UNION ALL passes its LIMIT and OFFSET to the terms on its left. The other
        // operators apply them when they read their rows from their index.
        if op != EqpCompoundOp::UnionAll {
            *limit = None;
        }
    }

    Ok(arms)
}

/// Emits the right term of each operator of a compound SELECT, from the first
/// to the last. This function is not inlined, so that its values are not in
/// the frame of [emit_compound_select] while the first term is emitted.
#[inline(never)]
fn emit_compound_right_terms(
    program: &mut ProgramBuilder,
    left: &mut [(SelectPlan, CompoundOperator)],
    right_most: &mut SelectPlan,
    arms: crate::alloc::Vec<CompoundArm>,
    resolver: &Resolver,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<()> {
    for (term_idx, arm) in (1..).zip(arms.into_iter().rev()) {
        let right = match left.get_mut(term_idx) {
            Some((right, _)) => right,
            None => &mut *right_most,
        };
        match arm.rows {
            CompoundArmRows::UnionAll => {
                let label_next_select = program.allocate_label();
                if let Some(limit) = arm.limit {
                    limit.emit_jump_if_reached(program, label_next_select, true);
                }
                emit_compound_term(
                    program,
                    right,
                    arm.op,
                    resolver,
                    arm.limit,
                    reg_result_cols_start,
                )?;
                program.preassign_label_to_next_insn(label_next_select);
            }
            CompoundArmRows::Dedupe {
                cursor_id,
                index,
                destination,
            } => {
                emit_compound_term(
                    program,
                    right,
                    arm.op,
                    resolver,
                    None,
                    reg_result_cols_start,
                )?;
                if let Some(destination) = destination {
                    read_deduplicated_union_or_except_rows(
                        program,
                        cursor_id,
                        &index,
                        arm.limit,
                        reg_result_cols_start,
                        &destination,
                    )?;
                }
            }
            CompoundArmRows::Intersect {
                left_cursor_id,
                left_index,
                right_cursor_id,
                destination,
            } => {
                emit_compound_term(
                    program,
                    right,
                    arm.op,
                    resolver,
                    None,
                    reg_result_cols_start,
                )?;
                read_intersect_rows(
                    program,
                    left_cursor_id,
                    &left_index,
                    right_cursor_id,
                    arm.limit,
                    reg_result_cols_start,
                    &destination,
                )?;
            }
        }
        program.preassign_label_to_next_insn(arm.end_label);
    }

    Ok(())
}

/// Emits the query of one term of a compound SELECT. `limit` is the LIMIT and OFFSET of the
/// compound when the term applies them itself.
fn emit_compound_term(
    program: &mut ProgramBuilder,
    term: &mut SelectPlan,
    op: EqpCompoundOp,
    resolver: &Resolver,
    limit: Option<&CompoundLimit>,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<()> {
    let mut term_ctx =
        prepare_compound_term(program, term, op, resolver, limit, reg_result_cols_start)?;
    emit_query(program, term, &mut term_ctx)?;
    program.pop_current_parent_explain();
    Ok(())
}

/// Makes the context to emit one term of a compound SELECT, and emits what
/// comes before its query.
///
/// [emit_compound_term] is on the stack one time for each level of nested
/// compound SELECTs. This function is not inlined, so that the forked
/// [Resolver] and the other values that it makes are not in that frame while
/// the term is emitted.
#[inline(never)]
fn prepare_compound_term<'a>(
    program: &mut ProgramBuilder,
    term: &mut SelectPlan,
    op: EqpCompoundOp,
    resolver: &Resolver<'a>,
    limit: Option<&CompoundLimit>,
    reg_result_cols_start: Option<usize>,
) -> crate::Result<Box<TranslateCtx<'a>>> {
    let mut term_ctx = TranslateCtx::new_boxed(
        program,
        resolver.fork_with_expr_cache(),
        term.table_references.joined_tables().len(),
        false,
    );
    term_ctx.reg_result_cols_start = reg_result_cols_start;
    if let Some(limit) = limit {
        limit.apply_to_term(term, &mut term_ctx);
    }
    emit_explain!(
        program,
        true,
        EqpDetail::CompoundArm {
            op,
            temp_btree: !matches!(op, EqpCompoundOp::UnionAll | EqpCompoundOp::LeftMost),
        }
    );
    term_ctx.materialized_build_inputs =
        emit_materialized_build_inputs(program, &term_ctx.resolver, term)?;
    Ok(term_ctx)
}

/// Returns the destination's index when the compound can remove duplicates in it
/// directly: the index of an enclosing UNION or EXCEPT of the same compound, or the
/// ephemeral index of an IN whose key collations are the compound's. An index that
/// compares with other collations would merge or keep the wrong rows. An operator with a
/// LIMIT or OFFSET never writes into the destination's index, because it applies them while
/// it reads its rows from its own index into the destination.
fn destination_index_for_dedupe(
    destination: &QueryDestination,
    collations: &[CollationSeq],
    has_limit_or_offset: bool,
) -> Option<(usize, Arc<Index>)> {
    if has_limit_or_offset {
        return None;
    }
    match destination {
        QueryDestination::EphemeralIndex {
            cursor_id, index, ..
        } if !index.has_rowid
            && index
                .columns
                .iter()
                .map(|c| &c.collation)
                .eq(collations.iter()) =>
        {
            Some((*cursor_id, index.clone()))
        }
        _ => None,
    }
}

// Creates an ephemeral index that will be used to deduplicate the results of any sub-selects
// A typed dialect can call two different rows equal, and PostgreSQL keeps the first, so the index
// is unique for such keys. Example: `SELECT 1.0 UNION SELECT 1.00` returns 1.0.
fn create_dedupe_index(
    program: &mut ProgramBuilder,
    right_select: &SelectPlan,
    collations: &[CollationSeq],
) -> crate::Result<(usize, Arc<Index>)> {
    let mut dedupe_columns =
        crate::alloc::Vec::try_with_capacity_ext(right_select.result_columns.len())?;
    for (i, c) in right_select.result_columns.iter().enumerate() {
        let name = c
            .name(&right_select.table_references)
            .map(|n| n.to_string())
            .unwrap_or_default();
        dedupe_columns.try_push(IndexColumn::new(name, i, collations[i].clone()))?;
    }

    let dedupe_index = Arc::new(Index {
        columns: dedupe_columns,
        name: Ident::internal("compound_dedupe".to_string()),
        root_page: 0,
        ephemeral: true,
        table_name: String::new(),
        unique: collations
            .iter()
            .any(|collation| matches!(collation, CollationSeq::Dialect(_))),
        has_rowid: false,
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint_name: None,
        bound: None,
    });
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeIndex(dedupe_index.clone()));
    program.emit_insn(Insn::OpenEphemeral {
        cursor_id,
        is_table: false,
    });
    Ok((cursor_id, dedupe_index))
}

/// Emits the bytecode for reading deduplicated rows from the ephemeral index created for
/// UNION or EXCEPT operators.
fn read_deduplicated_union_or_except_rows(
    program: &mut ProgramBuilder,
    dedupe_cursor_id: usize,
    dedupe_index: &Index,
    limit: Option<&CompoundLimit>,
    reg_result_cols_start: Option<usize>,
    query_destination: &QueryDestination,
) -> crate::Result<()> {
    let label_close = program.allocate_label();
    let label_dedupe_next = program.allocate_label();
    let label_dedupe_loop_start = program.allocate_label();
    // When in coroutine mode or emitting to index/table, use the pre-allocated result column registers.
    // Otherwise, allocate new registers for reading from the dedupe index.
    let dedupe_cols_start_reg = reg_result_cols_start
        .unwrap_or_else(|| program.alloc_registers(dedupe_index.columns.len()));
    program.emit_insn(Insn::Rewind {
        cursor_id: dedupe_cursor_id,
        pc_if_empty: label_dedupe_next,
    });
    program.preassign_label_to_next_insn(label_dedupe_loop_start);
    if let Some(limit) = limit {
        limit.emit_offset_skip(program, label_dedupe_next);
    }
    for col_idx in 0..dedupe_index.columns.len() {
        program.emit_insn(Insn::Column {
            cursor_id: dedupe_cursor_id,
            column: col_idx,
            dest: dedupe_cols_start_reg + col_idx,
            default: None,
        });
    }
    emit_columns_to_destination(
        program,
        query_destination,
        dedupe_cols_start_reg,
        dedupe_index.columns.len(),
    )?;

    if let Some(limit) = limit {
        limit.emit_limit_decrement(program, label_close);
    }
    program.preassign_label_to_next_insn(label_dedupe_next);
    program.emit_insn(Insn::Next {
        cursor_id: dedupe_cursor_id,
        pc_if_next: label_dedupe_loop_start,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(label_close);
    program.emit_insn(Insn::Close {
        cursor_id: dedupe_cursor_id,
    });
    Ok(())
}

/// Emits the bytecode for reading rows from the intersection of two cursors.
fn read_intersect_rows(
    program: &mut ProgramBuilder,
    left_cursor_id: usize,
    index: &Index,
    right_cursor_id: usize,
    limit: Option<&CompoundLimit>,
    reg_result_cols_start: Option<usize>,
    query_destination: &QueryDestination,
) -> crate::Result<()> {
    let label_close = program.allocate_label();
    let label_loop_start = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: left_cursor_id,
        pc_if_empty: label_close,
    });

    program.preassign_label_to_next_insn(label_loop_start);
    let row_content_reg = program.alloc_register();
    program.emit_insn(Insn::RowData {
        cursor_id: left_cursor_id,
        dest: row_content_reg,
    });
    let label_next = program.allocate_label();
    program.emit_insn(Insn::NotFound {
        cursor_id: right_cursor_id,
        target_pc: label_next,
        record_reg: row_content_reg,
        num_regs: 0,
    });
    if let Some(limit) = limit {
        limit.emit_offset_skip(program, label_next);
    }
    let column_count = index.columns.len();
    // When in coroutine mode, use the pre-allocated result column registers.
    // Otherwise, allocate new registers for reading from the index.
    let cols_start_reg =
        reg_result_cols_start.unwrap_or_else(|| program.alloc_registers(column_count));
    for i in 0..column_count {
        program.emit_insn(Insn::Column {
            cursor_id: left_cursor_id,
            column: i,
            dest: cols_start_reg + i,
            default: None,
        });
    }

    emit_columns_to_destination(program, query_destination, cols_start_reg, column_count)?;

    if let Some(limit) = limit {
        limit.emit_limit_decrement(program, label_close);
    }
    program.preassign_label_to_next_insn(label_next);
    program.emit_insn(Insn::Next {
        cursor_id: left_cursor_id,
        pc_if_next: label_loop_start,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(label_close);
    program.emit_insn(Insn::Close {
        cursor_id: right_cursor_id,
    });
    program.emit_insn(Insn::Close {
        cursor_id: left_cursor_id,
    });
    Ok(())
}

/// Sets where a SELECT plan writes its rows, including each query in a compound SELECT.
pub(super) fn set_select_plan_destination(plan: &mut Plan, destination: &QueryDestination) {
    match plan {
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (subplan, _) in left.iter_mut() {
                subplan.query_destination = destination.clone();
            }
            right_most.query_destination = destination.clone();
        }
        Plan::Select(select_plan) => {
            select_plan.query_destination = destination.clone();
        }
        Plan::RecursiveCte(plan) => plan.query_destination = destination.clone(),
        Plan::Delete(_) | Plan::Update(_) => {
            unreachable!("only SELECT plans have query destinations")
        }
    }
}

/// Creates an ephemeral index for collecting all compound select results.
/// Uses `has_rowid=true` to allow duplicate entries (needed for UNION ALL).
fn create_collection_index(
    program: &mut ProgramBuilder,
    right_select: &SelectPlan,
    collations: &[CollationSeq],
) -> crate::Result<(usize, Arc<Index>)> {
    let mut columns = crate::alloc::Vec::try_with_capacity_ext(right_select.result_columns.len())?;
    for (i, c) in right_select.result_columns.iter().enumerate() {
        let name = c
            .name(&right_select.table_references)
            .map(|n| n.to_string())
            .unwrap_or_default();
        columns.try_push(IndexColumn::new(name, i, collations[i].clone()))?;
    }

    let index = Arc::new(Index {
        columns,
        name: Ident::internal("compound_collection".to_string()),
        root_page: 0,
        ephemeral: true,
        table_name: String::new(),
        unique: false,
        has_rowid: true, // Allow duplicates for UNION ALL
        where_clause: None,
        prefilter: None,
        index_method: None,
        on_conflict: None,
        constraint_name: None,
        bound: None,
    });
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeIndex(index.clone()));
    program.emit_insn(Insn::OpenEphemeral {
        cursor_id,
        is_table: false,
    });
    Ok((cursor_id, index))
}

/// [compound_collations] for a typed dialect. Each column has one type in every arm.
/// ORDER BY columns use the type's order, and duplicate removal uses its equality.
fn typed_compound_keys(
    left: &[(SelectPlan, CompoundOperator)],
    types: &[crate::ast::ValueType],
    order_by: Option<&[CompoundOrderByKey]>,
    resolver: &Resolver,
) -> crate::Result<Vec<CollationSeq>> {
    let removes_duplicates = left
        .iter()
        .any(|(_, operator)| *operator != CompoundOperator::UnionAll);
    let typer = resolver.catalog.typer();
    types
        .iter()
        .enumerate()
        .map(|(column, ty)| {
            let sorts = order_by.is_some_and(|keys| keys.iter().any(|key| key.0 == column));
            let need = if sorts {
                KeyRequirement::Order
            } else if removes_duplicates {
                KeyRequirement::Equality
            } else {
                // No instruction compares rows by this column, so its type needs no equality.
                // UNION ALL accepts a json column. With ORDER BY, only the sorter orders the rows.
                return Ok(CollationSeq::BINARY);
            };
            dialect_key_collation(typer, *ty, need)
        })
        .collect()
}

/// The collation of each compound result column. Every ephemeral index of the
/// compound, including those of nested arms, uses it, as SQLite's
/// multiSelectCollSeq does.
fn compound_collations(
    left: &[(SelectPlan, CompoundOperator)],
    right_most: &SelectPlan,
    resolver: &Resolver,
) -> crate::Result<Vec<CollationSeq>> {
    let arms: Vec<&SelectPlan> = left
        .iter()
        .map(|(select, _)| select)
        .chain([right_most])
        .collect();
    (0..right_most.result_columns.len())
        .map(|column| compound_column_collation(&arms, column, resolver))
        .collect()
}

/// Checks that the values of each result column of a compound SELECT compare,
/// for a compound SELECT that needs no collation (see [compound_collations]).
fn check_compound_types(
    left: &[(SelectPlan, CompoundOperator)],
    right_most: &SelectPlan,
    resolver: &Resolver,
) -> crate::Result<()> {
    let arms: Vec<&SelectPlan> = left
        .iter()
        .map(|(select, _)| select)
        .chain([right_most])
        .collect();
    (0..right_most.result_columns.len())
        .try_for_each(|column| check_compound_column_types(&arms, column, resolver))
}

/// Emits bytecode for sorting compound select results and outputting them.
/// Reads from the collection index, inserts into a Sorter with ORDER BY keys,
/// then reads sorted rows and emits to the real destination with LIMIT/OFFSET.
#[expect(clippy::too_many_arguments)]
fn emit_compound_order_by(
    program: &mut ProgramBuilder,
    order_by: &[CompoundOrderByKey],
    collection_cursor_id: usize,
    collection_index: &Index,
    num_result_cols: usize,
    limit: Option<Box<Expr>>,
    offset: Option<Box<Expr>>,
    real_destination: &QueryDestination,
    right_most_ctx: &TranslateCtx,
) -> crate::Result<Option<usize>> {
    // Open a Sorter with ORDER BY specifications.
    // Sorter layout: [sort_key_0, sort_key_1, ..., result_col_0, result_col_1, ...]
    // Sort keys that match result columns are deduplicated.

    // Build sort key collations and orders.
    // We append a sequence number as an extra sort key after the ORDER BY columns
    // to break ties by insertion order, matching SQLite's merge-based compound SELECT
    // which naturally outputs left-arm rows before right-arm rows for equal keys.
    let order_collations_nulls: crate::alloc::Vec<(
        SortOrder,
        CollationSeq,
        Option<crate::ast::NullsOrder>,
    )> = order_by
        .iter()
        .map(|(col_idx, order, nulls, explicit_collation)| {
            let collation = explicit_collation
                .clone()
                .unwrap_or_else(|| collection_index.columns[*col_idx].collation.clone());
            (*order, collation, *nulls)
        })
        // Sequence tie-breaker: preserves insertion order for rows with equal ORDER BY keys
        .chain(std::iter::once((
            SortOrder::Asc,
            CollationSeq::BINARY,
            None,
        )))
        .try_collect()?;

    // Compute deduplication remappings: which result columns share a sort key slot.
    // The sorter layout is: [order_by_keys..., sequence, non-dedup data cols...]
    let seq_slot = order_by.len();
    let data_start = order_by.len() + 1; // data columns start after ORDER BY keys + sequence
    let mut non_dedup_count = 0;
    let remappings: crate::alloc::Vec<(usize, bool)> = (0..num_result_cols)
        .map(|col_idx| {
            if let Some((sort_key_idx, _)) = order_by
                .iter()
                .enumerate()
                .find(|(_, (ob_col, _, _, _))| *ob_col == col_idx)
            {
                // This result column is also a sort key - deduplicate.
                (sort_key_idx, true)
            } else {
                let mapping = (data_start + non_dedup_count, false);
                non_dedup_count += 1;
                mapping
            }
        })
        .try_collect()?;
    let sorter_column_count = order_by.len() + 1 + non_dedup_count;

    let sort_cursor = program.alloc_cursor_id(CursorType::Sorter);
    program.emit_insn(Insn::SorterOpen {
        data: Box::new(SorterOpenData {
            cursor_id: sort_cursor,
            columns: order_collations_nulls.len(),
            order_collations_nulls,
        }),
    });

    // Read from collection index and insert into Sorter
    let label_sorter_done = program.allocate_label();
    let label_sorter_loop = program.allocate_label();
    // Allocate registers for result columns + the sequence column from the collection
    let read_regs = program.alloc_registers(num_result_cols + 1);
    let seq_reg = read_regs + num_result_cols;

    program.emit_insn(Insn::Rewind {
        cursor_id: collection_cursor_id,
        pc_if_empty: label_sorter_done,
    });
    program.preassign_label_to_next_insn(label_sorter_loop);

    // Read all result columns from collection index
    for col_idx in 0..num_result_cols {
        program.emit_insn(Insn::Column {
            cursor_id: collection_cursor_id,
            column: col_idx,
            dest: read_regs + col_idx,
            default: None,
        });
    }
    // Read the sequence column (appended after result columns in the collection index)
    program.emit_insn(Insn::Column {
        cursor_id: collection_cursor_id,
        column: num_result_cols,
        dest: seq_reg,
        default: None,
    });

    // Build sorter record: [sort_keys..., sequence, non-dedup result cols...]
    let sorter_regs = program.alloc_registers(sorter_column_count);
    // First emit sort keys
    for (sort_key_idx, (col_idx, _, _, _)) in order_by.iter().enumerate() {
        program.emit_insn(Insn::Copy {
            src_reg: read_regs + col_idx,
            dst_reg: sorter_regs + sort_key_idx,
            extra_amount: 0,
        });
    }
    // Then emit sequence number for tie-breaking
    program.emit_insn(Insn::Copy {
        src_reg: seq_reg,
        dst_reg: sorter_regs + seq_slot,
        extra_amount: 0,
    });
    // Then emit non-deduplicated result columns
    let mut sorter_data_idx = data_start;
    for (col_idx, &(_sorter_idx, deduplicated)) in
        remappings.iter().enumerate().take(num_result_cols)
    {
        if !deduplicated {
            program.emit_insn(Insn::Copy {
                src_reg: read_regs + col_idx,
                dst_reg: sorter_regs + sorter_data_idx,
                extra_amount: 0,
            });
            sorter_data_idx += 1;
        }
    }

    let reg_sorter_data = program.alloc_register();
    sorter_insert(
        program,
        sorter_regs,
        sorter_column_count,
        sort_cursor,
        reg_sorter_data,
    );

    program.emit_insn(Insn::Next {
        cursor_id: collection_cursor_id,
        pc_if_next: label_sorter_loop,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(label_sorter_done);
    program.emit_insn(Insn::Close {
        cursor_id: collection_cursor_id,
    });

    // Now emit LIMIT/OFFSET for the sorted output
    let limit = limit
        .map(|limit| {
            CompoundLimit::emit_counters(
                program,
                limit,
                offset,
                real_destination,
                &right_most_ctx.resolver,
            )
        })
        .transpose()?;

    // Sort and emit results
    emit_explain!(
        program,
        false,
        EqpDetail::OrderBy {
            method: EqpSortMethod::Sorter,
        }
    );

    let pseudo_cursor = program.alloc_cursor_id(CursorType::Pseudo(PseudoCursorType {
        column_count: sorter_column_count,
    }));
    program.emit_insn(Insn::OpenPseudo {
        cursor_id: pseudo_cursor,
        content_reg: reg_sorter_data,
        num_fields: sorter_column_count,
    });

    let sort_loop_start = program.allocate_label();
    let sort_loop_next = program.allocate_label();
    let sort_loop_end = program.allocate_label();

    // Skip output entirely if LIMIT is 0
    if let Some(limit) = &limit {
        limit.emit_jump_if_reached(program, sort_loop_end, false);
    }

    program.emit_insn(Insn::SorterSort {
        cursor_id: sort_cursor,
        pc_if_empty: sort_loop_end,
    });

    program.preassign_label_to_next_insn(sort_loop_start);

    // Apply OFFSET
    if let Some(limit) = &limit {
        limit.emit_offset_skip(program, sort_loop_next);
    }

    program.emit_insn(Insn::SorterData {
        cursor_id: sort_cursor,
        dest_reg: reg_sorter_data,
        pseudo_cursor,
    });

    // Read result columns from the pseudo cursor, remapping from sorter order to SELECT order
    let result_start_reg = program.alloc_registers(num_result_cols);
    for (col_idx, &(sorter_idx, _deduplicated)) in
        remappings.iter().enumerate().take(num_result_cols)
    {
        program.emit_column_or_rowid(pseudo_cursor, sorter_idx, result_start_reg + col_idx);
    }

    // Emit to real destination
    emit_columns_to_destination(program, real_destination, result_start_reg, num_result_cols)?;

    // Apply LIMIT
    if let Some(limit) = &limit {
        limit.emit_limit_decrement(program, sort_loop_end);
    }

    program.preassign_label_to_next_insn(sort_loop_next);
    program.emit_insn(Insn::SorterNext {
        cursor_id: sort_cursor,
        pc_if_next: sort_loop_start,
    });
    program.preassign_label_to_next_insn(sort_loop_end);

    Ok(Some(result_start_reg))
}

/// The LIMIT and OFFSET of a compound SELECT, and the registers of their
/// counters. Without ORDER BY, the terms and the operators that apply the
/// LIMIT and OFFSET share these counters, which the compound sets one time.
/// With ORDER BY, the loop that reads the sorted rows applies them.
struct CompoundLimit {
    limit: Box<Expr>,
    reg_limit: usize,
    /// The OFFSET and the register of its counter.
    offset: Option<(Box<Expr>, usize)>,
}

impl CompoundLimit {
    /// Emits the bytecode that sets the LIMIT and OFFSET counters.
    fn emit_counters(
        program: &mut ProgramBuilder,
        limit: Box<Expr>,
        offset: Option<Box<Expr>>,
        destination: &QueryDestination,
        resolver: &Resolver,
    ) -> crate::Result<Self> {
        let reg_limit = program.alloc_register();
        let offset = match resolver.catalog.dialect.limit_offset_evaluation() {
            LimitOffsetEvaluation::ByDialect => {
                let counter = emit_typed_counters(
                    program,
                    &limit,
                    reg_limit,
                    offset.as_deref(),
                    destination,
                    resolver,
                )?;
                offset.zip(counter.map(|counter| counter.offset))
            }
            LimitOffsetEvaluation::MustBeInteger => {
                emit_limit_counter(program, &limit, reg_limit, resolver)?;
                match offset {
                    Some(offset) => {
                        let reg_offset = program.alloc_register();
                        emit_offset_counter(program, &offset, reg_offset, reg_limit, resolver)?;
                        Some((offset, reg_offset))
                    }
                    None => None,
                }
            }
        };
        Ok(Self {
            limit,
            reg_limit,
            offset,
        })
    }

    /// Emits a jump to `target` if the LIMIT counter is zero, because then the
    /// compound has all its rows. `jump_if_null` is the operand of `IfNot`.
    fn emit_jump_if_reached(
        &self,
        program: &mut ProgramBuilder,
        target: BranchOffset,
        jump_if_null: bool,
    ) {
        program.emit_insn(Insn::IfNot {
            reg: self.reg_limit,
            target_pc: target,
            jump_if_null,
        });
    }

    /// Makes a term apply the LIMIT and OFFSET with the counters of the compound.
    fn apply_to_term(&self, term: &mut SelectPlan, term_ctx: &mut TranslateCtx) {
        term_ctx.limit_ctx = Some(LimitCtx::new_shared(self.reg_limit));
        term.limit = Some(self.limit.clone());
        if let Some((offset, reg_offset)) = &self.offset {
            term.offset = Some(offset.clone());
            term_ctx.reg_offset = Some(*reg_offset);
        }
    }

    /// Emits a jump to `target` that skips a row while the OFFSET counter is
    /// more than zero, and decrements the counter.
    fn emit_offset_skip(&self, program: &mut ProgramBuilder, target: BranchOffset) {
        let reg_offset = self.offset.as_ref().map(|(_, reg_offset)| *reg_offset);
        emit_offset(program, target, reg_offset);
    }

    /// Emits the decrement of the LIMIT counter after a row, and a jump to
    /// `target` when the counter gets to zero.
    fn emit_limit_decrement(&self, program: &mut ProgramBuilder, target: BranchOffset) {
        program.emit_insn(Insn::DecrJumpZero {
            reg: self.reg_limit,
            target_pc: target,
        });
    }
}
