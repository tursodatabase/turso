use super::*;
use crate::translate::{
    expr::{resolve_expr, shared_operand},
    plan::IndexMethodQuery,
    planner::determine_where_to_eval_term,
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

/// The WHERE terms of a join order, and what the condition emitter needs to
/// know about them at each loop. [place_terms] finds it once for all the
/// loops.
pub(super) struct TermPlacements<'a> {
    table_references: &'a TableReferences,
    join_order: &'a [JoinOrderMember],
    predicates: &'a [WhereTerm],
    /// One [TermPlacement] for each term of `predicates`. The list keeps the
    /// term of a query with one term, such as a lookup by key, inline.
    terms: smallvec::SmallVec<[TermPlacement; 1]>,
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
pub(super) fn place_terms<'a>(
    predicates: &'a [WhereTerm],
    join_order: &'a [JoinOrderMember],
    subqueries: &[NonFromClauseSubquery],
    table_references: &'a TableReferences,
    resolver: &Resolver,
) -> TermPlacements<'a> {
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
        table_references,
        join_order,
        predicates,
        terms,
        any_index_method: std::cell::OnceCell::new(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SubqueryRefFilter {
    WithoutSubqueryRefs,
    WithSubqueryRefs,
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
    /// The WHERE terms and the [place_terms] of each term.
    placements: &'a TermPlacements<'a>,
    join_index: usize,
    condition_fail_target: BranchOffset,
    from_outer_join: bool,
    subqueries: &'a mut [NonFromClauseSubquery],
}

impl<'a, 'ctx> LoopConditionEmitter<'a, 'ctx> {
    pub(super) const fn new(
        program: &'a mut ProgramBuilder,
        t_ctx: &'a TranslateCtx<'ctx>,
        placements: &'a TermPlacements<'a>,
        join_index: usize,
        condition_fail_target: BranchOffset,
        from_outer_join: bool,
        subqueries: &'a mut [NonFromClauseSubquery],
    ) -> Self {
        Self {
            program,
            t_ctx,
            placements,
            join_index,
            condition_fail_target,
            from_outer_join,
            subqueries,
        }
    }

    pub(super) fn emit(mut self) -> Result<()> {
        self.emit_early_conditions()?;
        self.emit_correlated_subqueries()?;
        self.emit_late_conditions()
    }

    /// Emit predicates that do not depend on subquery result registers.
    fn emit_early_conditions(&mut self) -> Result<()> {
        self.emit_conditions(SubqueryRefFilter::WithoutSubqueryRefs)
    }

    /// Materialize correlated subqueries that become valid at this loop depth.
    ///
    /// A RIGHT JOIN can move a WHERE condition past the subquery's first possible
    /// loop. The subquery must move with the condition so its input cursors are valid.
    fn emit_correlated_subqueries(&mut self) -> Result<()> {
        let placements = self.placements;
        let resolver = &self.t_ctx.resolver;
        let mut subqueries_to_emit = Vec::new();
        for (subquery_index, subquery) in self.subqueries.iter().enumerate() {
            if subquery.has_been_evaluated()
                || !subquery.correlated
                || !matches!(subquery.eval_phase, SubqueryEvalPhase::BeforeLoop)
            {
                continue;
            }

            let mut conditions = placements
                .predicates
                .iter()
                .filter(|condition| {
                    !condition.consumed
                        && condition.origin.is_outer_join() == self.from_outer_join
                        && expr_references_subquery_id(&condition.expr, subquery.internal_id)
                })
                .peekable();
            if conditions.peek().is_some() {
                if conditions.any(|condition| {
                    condition.should_eval_at_loop(
                        self.join_index,
                        placements.join_order,
                        self.subqueries,
                        Some(placements.table_references),
                        resolver,
                    )
                }) {
                    subqueries_to_emit.push(subquery_index);
                }
                continue;
            }

            // The non-outer pass also emits correlated subqueries used outside
            // predicates, such as a subquery in the result list.
            if !self.from_outer_join
                && subquery.get_eval_at(placements.join_order, Some(placements.table_references))?
                    == EvalAt::Loop(self.join_index)
            {
                subqueries_to_emit.push(subquery_index);
            }
        }

        for subquery_index in subqueries_to_emit {
            let subquery = &mut self.subqueries[subquery_index];
            let subquery_plan = subquery.consume_plan(EvalAt::Loop(self.join_index));
            let subroutine = emit_non_from_clause_subquery(
                self.program,
                resolver,
                *subquery_plan,
                &subquery.query_type,
                true,
            )?;
            subquery.set_subroutine(subroutine);
        }
        Ok(())
    }

    /// Emit predicates that read registers populated by correlated subqueries.
    fn emit_late_conditions(&mut self) -> Result<()> {
        self.emit_conditions(SubqueryRefFilter::WithSubqueryRefs)
    }

    /// Emit the conditions of this loop that `subquery_ref_filter` selects.
    fn emit_conditions(&mut self, subquery_ref_filter: SubqueryRefFilter) -> Result<()> {
        let placements = self.placements;
        let resolver = &self.t_ctx.resolver;
        let prefiltered_terms = hash_build_prefilter_where_terms(
            self.t_ctx,
            placements.table_references,
            placements.join_order,
            placements.predicates,
            self.subqueries,
            self.join_index,
        )?;
        let mut conditions = placements
            .predicates
            .iter()
            .zip(&placements.terms)
            .enumerate()
            .filter(|(cond_idx, _)| !prefiltered_terms.contains(cond_idx))
            .map(|(_, term)| term)
            .filter(|(cond, _)| cond.origin.is_outer_join() == self.from_outer_join)
            // Each loop calls this function twice, once for each filter, and a
            // term passes the filter of only one of the two calls.
            .filter(|(_, placement)| match subquery_ref_filter {
                SubqueryRefFilter::WithoutSubqueryRefs => !placement.references_subquery,
                SubqueryRefFilter::WithSubqueryRefs => placement.references_subquery,
            })
            .filter(|(cond, placement)| {
                if placement.references_subquery {
                    cond.should_eval_at_loop(
                        self.join_index,
                        placements.join_order,
                        self.subqueries,
                        Some(placements.table_references),
                        resolver,
                    )
                } else {
                    placement.eval_at == Some(EvalAt::Loop(self.join_index))
                }
            })
            .map(|(cond, _)| cond)
            .peekable();
        // The resolver that has the registers of the shared operands.
        let mut resolver_with_operands: Option<Resolver> = None;
        while let Some(cond) = conditions.next() {
            let any_index_method = *placements.any_index_method.get_or_init(|| {
                crate::translate::optimizer::any_table_has_index_method(
                    placements.table_references,
                    resolver,
                )
            });
            let operand = match conditions.peek() {
                Some(next) if !any_index_method => shared_operand(
                    &cond.expr,
                    &next.expr,
                    resolver_with_operands.as_ref().unwrap_or(resolver),
                )?,
                _ => None,
            };
            if let Some(operand) = operand {
                let resolver =
                    resolver_with_operands.get_or_insert_with(|| resolver.fork_with_expr_cache());
                let register = resolve_expr(
                    self.program,
                    Some(placements.table_references),
                    operand,
                    resolver,
                )?;
                resolver.enable_expr_to_reg_cache();
                resolver.cache_expr_reg(Cow::Owned(operand.clone()), register);
            }
            emit_where_term(
                self.program,
                placements.table_references,
                cond,
                self.condition_fail_target,
                any_index_method,
                resolver_with_operands.as_ref().unwrap_or(resolver),
            )?;
        }

        Ok(())
    }
}
