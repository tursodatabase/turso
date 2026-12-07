use super::*;
use crate::translate::{
    plan::IndexMethodQuery, planner::determine_where_to_eval_term,
    subquery::emit_non_from_clause_subquery,
};

fn condition_references_subquery(expr: &Expr, subqueries: &[NonFromClauseSubquery]) -> bool {
    if subqueries.is_empty() {
        return false;
    }
    // emit_conditions calls this function for each term at each loop. One walk
    // that compares each subquery result with all subqueries costs less than
    // one walk for each subquery.
    let mut found = false;
    let _ = walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        if let Expr::SubqueryResult { subquery_id, .. } = e {
            if subqueries.iter().any(|s| s.internal_id == *subquery_id) {
                found = true;
                return Ok(WalkControl::SkipChildren);
            }
        }
        Ok(WalkControl::Continue)
    });
    found
}

/// What the condition emitter needs to know about the WHERE terms at each
/// loop of a join order. [place_terms] finds it once for all the loops.
pub(super) struct TermPlacements {
    /// One [TermPlacement] for each term.
    terms: Vec<TermPlacement>,
    /// Whether a table has an index method that can evaluate a term (see
    /// [crate::translate::optimizer::plan_index_method_predicate]). It is
    /// found when the first term is emitted: a term that a seek uses is not
    /// emitted, and then no table needs to be looked up.
    any_index_method: std::cell::OnceCell<bool>,
}

/// The place of one WHERE term.
#[derive(Clone, Copy)]
struct TermPlacement {
    /// Whether the term reads the result of a subquery of the query.
    references_subquery: bool,
    /// The loop that evaluates a term that reads no subquery, or `None` when
    /// the term is consumed or cannot be placed. The emitter places a term
    /// that reads a subquery at each loop, because the subqueries are
    /// evaluated between the loops.
    eval_at: Option<EvalAt>,
}

/// Place each term of `predicates`, as [WhereTerm::should_eval_at_loop] does
/// at each loop. A term that reads no subquery has the same place at each
/// loop, so each loop reads it from the result.
pub(super) fn place_terms(
    predicates: &[WhereTerm],
    join_order: &[JoinOrderMember],
    subqueries: &[NonFromClauseSubquery],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> TermPlacements {
    let terms = predicates
        .iter()
        .map(|term| {
            let references_subquery = condition_references_subquery(&term.expr, subqueries);
            let eval_at = if term.consumed || references_subquery {
                None
            } else {
                determine_where_to_eval_term(
                    term,
                    join_order,
                    subqueries,
                    Some(table_references),
                    resolver,
                )
                .ok()
            };
            TermPlacement {
                references_subquery,
                eval_at,
            }
        })
        .collect();
    TermPlacements {
        terms,
        any_index_method: std::cell::OnceCell::new(),
    }
}

/// Emit correlated subqueries at the loop that checks their conditions.
///
/// A RIGHT JOIN can move a WHERE condition past the subquery's first possible
/// loop. The subquery must move with the condition so its input cursors are valid.
#[expect(clippy::too_many_arguments)]
fn emit_correlated_subqueries(
    program: &mut ProgramBuilder,
    resolver: &Resolver<'_>,
    table_references: &TableReferences,
    join_order: &[JoinOrderMember],
    join_index: usize,
    predicates: &[WhereTerm],
    subqueries: &mut [NonFromClauseSubquery],
    from_outer_join: bool,
) -> Result<()> {
    let mut subqueries_to_emit = Vec::new();
    for (subquery_index, subquery) in subqueries.iter().enumerate() {
        if subquery.has_been_evaluated()
            || !subquery.correlated
            || !matches!(subquery.eval_phase, SubqueryEvalPhase::BeforeLoop)
        {
            continue;
        }

        let mut conditions = predicates
            .iter()
            .filter(|condition| {
                !condition.consumed
                    && condition.origin.is_outer_join() == from_outer_join
                    && expr_references_subquery_id(&condition.expr, subquery.internal_id)
            })
            .peekable();
        if conditions.peek().is_some() {
            if conditions.any(|condition| {
                condition.should_eval_at_loop(
                    join_index,
                    join_order,
                    subqueries,
                    Some(table_references),
                    resolver,
                )
            }) {
                subqueries_to_emit.push(subquery_index);
            }
            continue;
        }

        // The non-outer pass also emits correlated subqueries used outside
        // predicates, such as a subquery in the result list.
        if !from_outer_join
            && subquery.get_eval_at(join_order, Some(table_references))? == EvalAt::Loop(join_index)
        {
            subqueries_to_emit.push(subquery_index);
        }
    }

    for subquery_index in subqueries_to_emit {
        let subquery = &mut subqueries[subquery_index];
        let subquery_plan = subquery.consume_plan(EvalAt::Loop(join_index));
        let subroutine = emit_non_from_clause_subquery(
            program,
            resolver,
            *subquery_plan,
            &subquery.query_type,
            true,
        )?;
        subquery.set_subroutine(subroutine);
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SubqueryRefFilter {
    WithoutSubqueryRefs,
    WithSubqueryRefs,
}

/// `placements` are the [place_terms] of `predicates`.
#[expect(clippy::too_many_arguments)]
fn emit_conditions(
    program: &mut ProgramBuilder,
    t_ctx: &TranslateCtx<'_>,
    table_references: &TableReferences,
    join_order: &[JoinOrderMember],
    predicates: &[WhereTerm],
    placements: &TermPlacements,
    join_index: usize,
    next: BranchOffset,
    from_outer_join: bool,
    subqueries: &[NonFromClauseSubquery],
    subquery_ref_filter: SubqueryRefFilter,
) -> Result<()> {
    turso_assert_eq!(placements.terms.len(), predicates.len());
    let prefiltered_terms = hash_build_prefilter_where_terms(
        t_ctx,
        table_references,
        join_order,
        predicates,
        subqueries,
        join_index,
    )?;
    for cond in predicates
        .iter()
        .zip(&placements.terms)
        .enumerate()
        .filter(|(cond_idx, _)| !prefiltered_terms.contains(cond_idx))
        .map(|(_, term)| term)
        .filter(|(cond, _)| cond.origin.is_outer_join() == from_outer_join)
        // Each loop calls this function twice, once for each filter, and a
        // term passes the filter of only one of the two calls.
        .filter(|(_, placement)| match subquery_ref_filter {
            SubqueryRefFilter::WithoutSubqueryRefs => !placement.references_subquery,
            SubqueryRefFilter::WithSubqueryRefs => placement.references_subquery,
        })
        .filter(|(cond, placement)| {
            if placement.references_subquery {
                cond.should_eval_at_loop(
                    join_index,
                    join_order,
                    subqueries,
                    Some(table_references),
                    &t_ctx.resolver,
                )
            } else {
                placement.eval_at == Some(EvalAt::Loop(join_index))
            }
        })
        .map(|(cond, _)| cond)
    {
        let any_index_method = *placements.any_index_method.get_or_init(|| {
            crate::translate::optimizer::any_table_has_index_method(
                table_references,
                &t_ctx.resolver,
            )
        });
        emit_where_term(
            program,
            table_references,
            cond,
            next,
            any_index_method,
            &t_ctx.resolver,
        )?;
    }

    Ok(())
}

/// Emit `term`. `any_index_method` is false when no table has an index method
/// that can evaluate the term, and then the term is emitted as an expression.
pub(super) fn emit_where_term(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    term: &WhereTerm,
    next: BranchOffset,
    any_index_method: bool,
    resolver: &Resolver,
) -> Result<()> {
    let index_method_predicate = if any_index_method {
        crate::translate::optimizer::plan_index_method_predicate(term, table_references, resolver)
    } else {
        None
    };
    let Some((table, query)) = index_method_predicate else {
        let matched = program.allocate_label();
        translate_condition_expr(
            program,
            table_references,
            &term.expr,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: matched,
                jump_target_when_false: next,
                jump_target_when_null: next,
            },
            resolver,
        )?;
        program.preassign_label_to_next_insn(matched);
        return Ok(());
    };

    emit_index_method_predicate(program, table_references, table, &query, next, resolver)
}

fn emit_index_method_predicate(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    table: &JoinedTable,
    query: &IndexMethodQuery,
    next: BranchOffset,
    resolver: &Resolver,
) -> Result<()> {
    let matched = program.allocate_label();
    emit_explain!(
        program,
        false,
        crate::translate::eqp::EqpDetail::IndexMethod {
            method: query
                .index
                .index_method
                .as_ref()
                .unwrap()
                .definition()
                .method_name
                .to_string(),
            estimate: None,
        }
    );
    let cursor_id = program.alloc_cursor_index(None, &query.index)?;
    let opened = program.allocate_label();
    program.emit_insn(Insn::Once {
        target_pc_when_reentered: opened,
    });
    program.emit_insn(Insn::OpenRead {
        cursor_id,
        root_page: query.index.root_page,
        db: table.namespace.database_id,
    });
    program.preassign_label_to_next_insn(opened);

    let rowid_reg = program.alloc_register();
    translate_expr(
        program,
        Some(table_references),
        &Expr::RowId {
            database: None,
            table: table.internal_id,
        },
        rowid_reg,
        resolver,
    )?;
    program.emit_insn(Insn::IsNull {
        reg: rowid_reg,
        target_pc: next,
    });
    let start_reg = program.alloc_registers(query.arguments.len() + 1);
    program.emit_int(query.pattern_idx as i64, start_reg);
    for (i, argument) in query.arguments.iter().enumerate() {
        translate_expr(
            program,
            Some(table_references),
            argument,
            start_reg + i + 1,
            resolver,
        )?;
    }
    program.emit_insn(Insn::IndexMethodQuery {
        db: table.namespace.database_id,
        cursor_id,
        start_reg,
        count_reg: query.arguments.len() + 1,
        pc_if_empty: next,
    });
    let result_rowid = program.alloc_register();
    let search_next = program.allocate_label();
    program.preassign_label_to_next_insn(search_next);
    program.emit_insn(Insn::IdxRowId {
        cursor_id,
        dest: result_rowid,
    });
    program.emit_insn(Insn::Eq {
        lhs: rowid_reg,
        rhs: result_rowid,
        target_pc: matched,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_insn(Insn::Next {
        cursor_id,
        pc_if_next: search_next,
        fullscan: false,
        is_index: false,
    });
    program.emit_insn(Insn::Goto { target_pc: next });
    program.preassign_label_to_next_insn(matched);
    Ok(())
}

/// Where-clause indices already applied while building the hash table this
/// loop probes. Empty for loops that do not probe a hash table.
pub(super) fn hash_build_prefilter_where_terms(
    t_ctx: &TranslateCtx<'_>,
    table_references: &TableReferences,
    join_order: &[JoinOrderMember],
    predicates: &[WhereTerm],
    subqueries: &[NonFromClauseSubquery],
    join_index: usize,
) -> Result<Vec<usize>> {
    let table = &table_references.joined_tables()[join_order[join_index].original_idx];
    let Operation::HashJoin(hash_join_op) = &table.op else {
        return Ok(Vec::new());
    };
    let uses_materialized_keys_and_payload = t_ctx
        .materialized_build_inputs
        .get(&hash_join_op.build_table_idx)
        .is_some_and(|input| !input.requires_build_table());
    super::hash::build_prefilter_where_terms(
        predicates,
        table_references,
        subqueries,
        hash_join_op,
        uses_materialized_keys_and_payload,
    )
}

/// Per-loop predicate emission.
///
/// Conditions that reference subquery results cannot be emitted until their
/// correlated subqueries have run, so emission proceeds in three ordered steps.
pub(super) struct LoopConditionEmitter<'a, 'ctx> {
    program: &'a mut ProgramBuilder,
    t_ctx: &'a TranslateCtx<'ctx>,
    table_references: &'a TableReferences,
    join_order: &'a [JoinOrderMember],
    predicates: &'a [WhereTerm],
    /// The [place_terms] of `predicates`.
    placements: &'a TermPlacements,
    join_index: usize,
    condition_fail_target: BranchOffset,
    from_outer_join: bool,
    subqueries: &'a mut [NonFromClauseSubquery],
}

impl<'a, 'ctx> LoopConditionEmitter<'a, 'ctx> {
    #[expect(clippy::too_many_arguments)]
    pub(super) const fn new(
        program: &'a mut ProgramBuilder,
        t_ctx: &'a TranslateCtx<'ctx>,
        table_references: &'a TableReferences,
        join_order: &'a [JoinOrderMember],
        predicates: &'a [WhereTerm],
        placements: &'a TermPlacements,
        join_index: usize,
        condition_fail_target: BranchOffset,
        from_outer_join: bool,
        subqueries: &'a mut [NonFromClauseSubquery],
    ) -> Self {
        Self {
            program,
            t_ctx,
            table_references,
            join_order,
            predicates,
            placements,
            join_index,
            condition_fail_target,
            from_outer_join,
            subqueries,
        }
    }

    /// Emit predicates that do not depend on subquery result registers.
    fn emit_early_conditions(&mut self) -> Result<()> {
        emit_conditions(
            self.program,
            self.t_ctx,
            self.table_references,
            self.join_order,
            self.predicates,
            self.placements,
            self.join_index,
            self.condition_fail_target,
            self.from_outer_join,
            self.subqueries,
            SubqueryRefFilter::WithoutSubqueryRefs,
        )
    }

    /// Materialize correlated subqueries that become valid at this loop depth.
    fn emit_correlated_subqueries(&mut self) -> Result<()> {
        emit_correlated_subqueries(
            self.program,
            &self.t_ctx.resolver,
            self.table_references,
            self.join_order,
            self.join_index,
            self.predicates,
            self.subqueries,
            self.from_outer_join,
        )
    }

    /// Emit predicates that read registers populated by correlated subqueries.
    fn emit_late_conditions(&mut self) -> Result<()> {
        emit_conditions(
            self.program,
            self.t_ctx,
            self.table_references,
            self.join_order,
            self.predicates,
            self.placements,
            self.join_index,
            self.condition_fail_target,
            self.from_outer_join,
            self.subqueries,
            SubqueryRefFilter::WithSubqueryRefs,
        )
    }

    pub(super) fn emit(mut self) -> Result<()> {
        self.emit_early_conditions()?;
        self.emit_correlated_subqueries()?;
        self.emit_late_conditions()
    }
}
