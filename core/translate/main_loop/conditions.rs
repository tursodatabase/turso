use super::*;
use crate::translate::{
    expr::{translate_terms, ComputedOperand},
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
    /// One entry for each subquery of the query: the loop and pass that
    /// evaluate a correlated subquery, or `None` when the loops do not
    /// evaluate it. See [place_correlated_subquery].
    subquery_loops: smallvec::SmallVec<[Option<SubqueryLoop>; 1]>,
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

/// The place in the loops where a correlated subquery is evaluated.
#[derive(Clone, Copy, PartialEq, Eq)]
struct SubqueryLoop {
    join_index: usize,
    /// Whether the pass of the outer-join ON terms evaluates the subquery.
    /// At each loop, that pass comes before the pass of the other terms.
    from_outer_join: bool,
}

impl SubqueryLoop {
    /// The order in which the loops and passes are emitted.
    fn emit_order(&self) -> (usize, bool) {
        (self.join_index, !self.from_outer_join)
    }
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
) -> Result<TermPlacements<'a>> {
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
    let subquery_loops = subqueries
        .iter()
        .map(|subquery| {
            place_correlated_subquery(
                subquery,
                predicates,
                join_order,
                subqueries,
                table_references,
                resolver,
            )
        })
        .collect::<Result<_>>()?;
    Ok(TermPlacements {
        table_references,
        join_order,
        predicates,
        terms,
        subquery_loops,
        any_index_method: std::cell::OnceCell::new(),
    })
}

/// Find the loop and pass that evaluate `subquery`, or `None` if it is not
/// correlated or not evaluated in the loops. It is the first place, in the
/// order of emission, where a term that reads its result is evaluated. A
/// subquery that the non-outer terms do not read runs in its first possible
/// loop, so that the result list and other expressions can read it. In a
/// query with a RIGHT or FULL JOIN, only the terms place the subquery:
/// [crate::translate::subquery::assign_select_subquery_eval_phases] moves the
/// other subqueries that run once per row to the row body.
///
/// The unmatched-rows pass of a RIGHT or FULL JOIN enters the row body at the
/// right table's loop and skips the loops before it. A subquery that the ON
/// term of a later join reads must run with that term, so that the pass runs
/// it again with the left tables set to NULL. Thus, in such a query, the terms
/// of both passes place the subquery, and a subquery in a seek key runs in the
/// loop just before the seek.
fn place_correlated_subquery(
    subquery: &NonFromClauseSubquery,
    predicates: &[WhereTerm],
    join_order: &[JoinOrderMember],
    subqueries: &[NonFromClauseSubquery],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<Option<SubqueryLoop>> {
    if subquery.has_been_evaluated()
        || !subquery.correlated
        || !matches!(subquery.eval_phase, SubqueryEvalPhase::BeforeLoop)
    {
        return Ok(None);
    }
    let first_loop = subquery.get_eval_at(join_order, Some(table_references))?;
    let has_right_or_full_join = table_references.has_right_or_full_join();
    let mut read_by_non_outer_term = false;
    let mut places = Vec::new();
    for term in predicates
        .iter()
        .filter(|term| expr_references_subquery_id(&term.expr, subquery.internal_id))
    {
        let from_outer_join = term.origin.is_outer_join();
        // A consumed term is not evaluated. If it became a seek key, the
        // access method of its table reads the subquery (see below).
        if term.consumed {
            read_by_non_outer_term |= has_right_or_full_join;
            continue;
        }
        read_by_non_outer_term |= has_right_or_full_join || !from_outer_join;
        if let Ok(EvalAt::Loop(join_index)) = determine_where_to_eval_term(
            term,
            join_order,
            subqueries,
            Some(table_references),
            resolver,
        ) {
            places.push(SubqueryLoop {
                join_index,
                from_outer_join,
            });
        }
    }
    if let (true, EvalAt::Loop(first_join_index)) = (has_right_or_full_join, first_loop) {
        // The access method reads the subquery when the loop of its table
        // starts, so the subquery runs in the loop just before.
        if let Some(seek_loop) = join_order.iter().position(|member| {
            operation_reads_subquery(
                &table_references.joined_tables()[member.original_idx].op,
                subquery,
            )
        }) {
            places.push(SubqueryLoop {
                join_index: seek_loop.saturating_sub(1).max(first_join_index),
                from_outer_join: false,
            });
        }
    }
    if let (true, EvalAt::Loop(join_index)) = (
        !read_by_non_outer_term || (has_right_or_full_join && places.is_empty()),
        first_loop,
    ) {
        // In such a query, assign_select_subquery_eval_phases gave a subquery
        // that no term reads a phase in the row body. A consumed term that is
        // not a seek key, such as a term that is always true, reads nothing.
        turso_assert!(
            !has_right_or_full_join || read_by_non_outer_term,
            "a correlated subquery that no term reads runs in the row body of a RIGHT or FULL JOIN"
        );
        places.push(SubqueryLoop {
            join_index,
            from_outer_join: false,
        });
    }
    Ok(places.into_iter().min_by_key(SubqueryLoop::emit_order))
}

/// Whether the access method `operation` reads the result of `subquery` when
/// the loop of its table starts, for example in a seek key.
fn operation_reads_subquery(operation: &Operation, subquery: &NonFromClauseSubquery) -> bool {
    let reads_expr = |expr: &Expr| expr_references_subquery_id(expr, subquery.internal_id);
    let reads_source = |source: &InSeekSource| match source {
        InSeekSource::LiteralList { values, .. } => values.iter().any(reads_expr),
        // An IN search stores only the result cursor of its subquery.
        InSeekSource::Subquery { cursor_id } => matches!(
            &subquery.query_type,
            SubqueryType::In { cursor_id: subquery_cursor, .. } if subquery_cursor == cursor_id
        ),
    };
    operation
        .loop_start_inputs()
        .into_iter()
        .any(|input| match input {
            LoopStartInput::Expr(expr) => reads_expr(expr),
            LoopStartInput::InSource(source) => reads_source(source),
        })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SubqueryRefFilter {
    WithoutSubqueryRefs,
    WithSubqueryRefs,
}

/// Emit `terms` in order. The first term that is not true jumps to `next`.
/// `any_index_method` is false when no table has an index method that can
/// evaluate a term, and then the terms are emitted as expressions.
pub(super) fn emit_where_terms<'t>(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    terms: impl Iterator<Item = &'t WhereTerm>,
    next: BranchOffset,
    any_index_method: impl Fn() -> bool,
    resolver: &Resolver,
) -> Result<()> {
    translate_terms(
        terms,
        |term| &term.expr,
        resolver,
        |term, resolver| {
            let any_index_method = any_index_method();
            emit_where_term(
                program,
                table_references,
                term,
                next,
                any_index_method,
                resolver,
            )
        },
    )
}

/// Emit `term`. Returns the operand that the expression always computes, as
/// [translate_jump_if_not_true()] does.
fn emit_where_term<'t>(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    term: &'t WhereTerm,
    next: BranchOffset,
    any_index_method: bool,
    resolver: &Resolver,
) -> Result<Option<ComputedOperand<'t>>> {
    let index_method_predicate = if any_index_method {
        crate::translate::optimizer::plan_index_method_predicate(term, table_references, resolver)
    } else {
        None
    };
    let Some((table, query)) = index_method_predicate else {
        return translate_jump_if_not_true(
            program,
            Some(table_references),
            &term.expr,
            ConditionKind::Clause,
            next,
            resolver,
        );
    };

    emit_index_method_predicate(program, table_references, table, &query, next, resolver)?;
    Ok(None)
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

    /// Materialize the correlated subqueries that [place_terms] put at this
    /// loop and pass.
    fn emit_correlated_subqueries(&mut self) -> Result<()> {
        let placements = self.placements;
        let resolver = &self.t_ctx.resolver;
        let here = Some(SubqueryLoop {
            join_index: self.join_index,
            from_outer_join: self.from_outer_join,
        });
        let subqueries_to_emit: Vec<usize> = placements
            .subquery_loops
            .iter()
            .enumerate()
            .filter(|(_, subquery_loop)| **subquery_loop == here)
            .map(|(subquery_index, _)| subquery_index)
            .collect();
        for subquery_index in subqueries_to_emit {
            let subquery = &mut self.subqueries[subquery_index];
            turso_assert!(
                !subquery.has_been_evaluated(),
                "place_terms gives each correlated subquery one loop"
            );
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
        let conditions = placements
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
            .map(|(cond, _)| cond);
        emit_where_terms(
            self.program,
            placements.table_references,
            conditions,
            self.condition_fail_target,
            || {
                *placements.any_index_method.get_or_init(|| {
                    crate::translate::optimizer::any_table_has_index_method(
                        placements.table_references,
                        resolver,
                    )
                })
            },
            resolver,
        )
    }
}
